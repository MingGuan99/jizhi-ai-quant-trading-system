"""条件单持久化逻辑 — 从 conditional_orders.py 抽出（C-05 第 1 步拆分）

包含 ConditionalOrderManager 的 DB 恢复、持久化写入、终态清理等方法，
以裸函数 + manager 透传风格实现（不搬移状态字段定义、不引入新锁）。

Phase 7（NT 迁移，2026-08-21）：OCO / Bracket 的恢复与清理切片已随机制
删除，恢复面仅保留 TrailingStop / SimpleConditionalOrder(TIME_AT)。

抽取的方法:
  - _restore_from_db (启动时从 SQLite 恢复 active 条件单)
  - _publish_update (写穿持久化 + IPC 推送)
  - _cleanup_terminal_orders (终态清理)
  - _cleanup_failed_orders (FAILED 延迟归档清理)
  - _maybe_cleanup_terminal_orders (定时触发入口)
"""

from __future__ import annotations

import logging
from typing import Any

from my_trader_pkg.common.clock import clock

from my_trader_pkg.conditional.conditional_shared import (
    _PENDING_COID_SENTINEL,
    ConditionalOrderStatus,
    ConditionalOrderType,
    SimpleConditionalOrder,
    TrailingStop,
)

logger = logging.getLogger(__name__)

# MS-B-13：批量写积压告警阈值（两倍 max_batch_size=50）。正常瞬态 ≤50（20ms
# 轮空 / 满批即时 flush）；持续 ≥100 说明 flush 连续失败、记录被 P1-26 保留
# 在 pending 等待重试 —— 此时不得再对调用方报「持久化成功」。
_PERSIST_BACKLOG_ALERT_THRESHOLD = 100


def _alert_conditional_degraded(title: str, message: str) -> None:
    """条件单降级告警（R10-A-4 / R10-A-5，2026-09-22 第十轮复核）。

    恢复失败与白名单跳过此前只有日志（R4-08 / P1-02 的日志+审计设计）—— 客户机上
    无人看见，与同仓 EOD dump 缺失（R2F-405 有 send_alert）形成待遇不对称：
    trailing stop 恢复失败 = 持仓失去止损保护，却只有翻日志才能发现。
    告警通道故障不得影响恢复主链路（try/except 吞掉，与 EOD 缺失告警同语义）。
    """
    try:
        from my_trader_pkg.adapters.alert_notifier import send_alert

        send_alert(title=title, message=message, level="warning", category="conditional")
    except Exception:
        logger.debug("条件单降级告警投递失败 (non-fatal)", exc_info=True)


def restore_from_db(mgr: Any) -> None:
    """从 conditional_orders 表恢复 active Trailing/Simple.

    启动时由 ConditionalOrderManager.__init__ 调用。
    Phase 7（NT 迁移）：OCO/Bracket 残留 DB 行不再恢复（机制已删除，
    命中即告警跳过），仅恢复 TrailingStop 与 SimpleConditionalOrder。
    """
    from my_trader_pkg.engine.persistence import ConditionalOrderRepo

    try:
        rows = ConditionalOrderRepo.load_active()
    except Exception as e:
        logger.warning(f"ConditionalOrderManager 恢复失败: {e}")
        # R4-08 FIX: DB 异常时记录审计日志，区分"空恢复"与"恢复失败"
        try:
            mgr._audit(
                "RESTORE_DB_FAILED", "", "SYSTEM", "", extra={"error": str(e), "recovered": 0}
            )
        except Exception as audit_err:
            # audit v11 P1: 审计日志写入失败至少记录到 logger, 不静默丢弃
            logger.warning(f"审计日志写入失败 (恢复失败场景): {audit_err}")
        # R10-A-4（2026-09-22 第十轮复核）：DB 级恢复失败（整表读不出）此前只有
        # warning + 审计文件，客户机无人可见 —— 这是最严重的一档（全部条件单未恢复，
        # 持仓无止损保护），必须主动告警。
        _alert_conditional_degraded(
            title="条件单恢复失败（数据库不可读）",
            message=(
                f"从 state_db 读取活动条件单失败：{e}。本次启动**未恢复任何条件单**，"
                f"存量止损/止盈保护不生效，请立即排查数据库并人工核对持仓。"
            ),
        )
        return
    if not rows:
        return
    type_status_map = {s.value: s for s in ConditionalOrderStatus}

    def _map_ledger_status(raw: str, raw_type: str) -> Any:
        mapped = type_status_map.get(raw)
        if mapped is not None:
            return mapped
        if raw in {"PENDING_PERSIST", "ARMED"}:
            return ConditionalOrderStatus.ACTIVE
        if raw == "LIVE":
            if raw_type == ConditionalOrderType.TRAILING_STOP.value:
                return ConditionalOrderStatus.TRAILING
            return ConditionalOrderStatus.ACTIVE
        return None

    recovery_failures: list[dict[str, Any]] = []  # P1-02: 汇总所有恢复失败
    _skipped_time_at_no_trigger: int = 0  # TIME_AT 缺 trigger_time 跳过数
    # R10-A-5（2026-09-22 第十轮复核）：白名单跳过汇总 —— 此前逐条 WARNING 后静默，
    # 被跳过的行在 DB 里仍是 active 却永不加载/永不评估，客户只能靠翻日志发现。
    _skipped_whitelist: list[str] = []  # 形如 "cid@instrument"（明细有界 20）
    _skipped_whitelist_total = 0  # 总数（不受明细截断影响，告警/汇总按它报数）
    for row in rows:
        try:
            t = row.get("type")
            cid = row.get("id")
            if not cid:
                continue

            # 新账本词汇（ConditionalLedger service.py 写入）: ORPHAN=恢复对账失败
            # 须人工处理, TERMINAL=已终态。旧引擎恢复不消费 —— 尤其不得映射为
            # FAILED（FAILED 会被 cleanup_failed_orders 按保留期删行，审计记录蒸发）。
            _early_status = str(row.get("status") or "")
            if _early_status in {"ORPHAN", "TERMINAL"}:
                logger.debug(
                    "条件单恢复跳过账本状态 %s 行（保留原样供人工/账本侧处理）: %s",
                    _early_status,
                    cid,
                )
                continue

            # 标的准入白名单校验：恢复时过滤掉不在当前订阅列表的条件单
            # （例如测试残留的 600000.SH 不会被恢复到实盘环境）。
            _allowed = getattr(mgr, "_allowed_instrument_ids", None)
            if _allowed is not None:
                _inst = row.get("instrument_id", "")
                if _inst and _inst not in _allowed:
                    logger.warning(
                        "条件单恢复 %s: 标的 %r 不在当前订阅白名单中，跳过恢复 | white_list=%s",
                        cid,
                        _inst,
                        sorted(_allowed),
                    )
                    if len(_skipped_whitelist) < 20:  # 明细有界，防刷屏
                        _skipped_whitelist.append(f"{cid}@{_inst}")
                    # 24h 审计清偿（2026-09-22）：总数单独计 —— 明细列表有界(20)，
                    # 修前汇总/告警用 len(明细) 报数，跳过 >20 条时把风险敞口低报成 20。
                    _skipped_whitelist_total += 1
                    continue

            obj: Any
            if t == ConditionalOrderType.TRAILING_STOP.value:
                obj = TrailingStop(
                    id=cid,
                    instrument_id=row.get("instrument_id", ""),
                    side=row.get("side", "LONG"),
                    quantity=int(row.get("quantity", 0)),
                    trail_distance=float(row.get("trail_distance", 0.0)),
                    trail_pct=row.get("trail_pct"),
                    activation_price=row.get("activation_price"),
                    current_stop_price=row.get("current_stop_price"),
                    extreme_price=row.get("extreme_price"),
                    stop_client_order_id=row.get("stop_client_order_id"),
                    position_client_order_id=row.get("position_client_order_id"),
                    strategy_id=row.get("strategy_id", ""),
                    notes=row.get("notes", ""),
                    created_at_ns=int(row.get("created_at_ns", 0)),
                    updated_at_ns=int(row.get("updated_at_ns", 0)),
                )
                _raw_status = row.get("status", "")
                obj.status = _map_ledger_status(_raw_status, str(t or ""))
                if obj.status is None:
                    # AUDIT-06 FIX: 非法状态值记录 WARNING 并标记为 FAILED 而非静默回退
                    logger.warning("条件单恢复 %s: 未知状态 %r，标记为 FAILED", cid, _raw_status)
                    obj.status = ConditionalOrderStatus.FAILED
                if (
                    obj.status
                    in (
                        ConditionalOrderStatus.TRAILING,
                        ConditionalOrderStatus.TRIGGERING,
                        ConditionalOrderStatus.TRIGGERED,
                    )
                    and obj.current_stop_price is None
                ):
                    logger.warning(
                        "TrailingStop %s: 状态=%s 但 current_stop_price=None，重置为 ACTIVE",
                        cid,
                        obj.status,
                    )
                    obj.status = ConditionalOrderStatus.ACTIVE
                # R-09 FIX: TRIGGERING 状态恢复 — 无 stop_client_order_id 则重置为 ACTIVE
                # 也检测 _PENDING_COID_SENTINEL（进程在原子抢占后崩溃），按"无真实订单"处理
                if obj.status == ConditionalOrderStatus.TRIGGERING and (
                    not obj.stop_client_order_id
                    or obj.stop_client_order_id == _PENDING_COID_SENTINEL
                ):
                    logger.warning(
                        "TrailingStop %s: TRIGGERING 但 stop_client_order_id=%s，重置为 ACTIVE",
                        cid,
                        repr(obj.stop_client_order_id),
                    )
                    obj.status = ConditionalOrderStatus.ACTIVE
                mgr._trailing_stops[cid] = obj
            elif t == ConditionalOrderType.SIMPLE.value:
                now_sec = clock.wall_sec()
                expire_at = row.get("expire_at")
                if expire_at is not None and now_sec >= float(expire_at):
                    logger.info("SimpleConditionalOrder %s: 恢复时已过期，跳过", cid)
                    continue
                _trigger_time = row.get("trigger_time")
                if row.get("trigger_type") == "TIME_AT" and not _trigger_time:
                    _skipped_time_at_no_trigger += 1
                    continue
                obj = SimpleConditionalOrder(
                    id=cid,
                    instrument_id=row.get("instrument_id", ""),
                    trigger_type=row.get("trigger_type", ""),
                    trigger_price=row.get("trigger_price"),
                    trigger_time=_trigger_time,
                    action=row.get("action", ""),
                    side=row.get("side", "BUY"),
                    quantity=int(row.get("quantity", 0)),
                    price=row.get("price"),
                    expire_at=row.get("expire_at"),
                    triggered_at_ns=int(row.get("triggered_at_ns", 0)),
                    error_message=row.get("error_message"),
                    client_order_id=row.get("client_order_id"),
                    strategy_id=row.get("strategy_id", ""),
                    notes=row.get("notes", ""),
                    created_at_ns=int(row.get("created_at_ns", 0)),
                    updated_at_ns=int(row.get("updated_at_ns", 0)),
                )
                _raw_status = row.get("status", "")
                obj.status = _map_ledger_status(_raw_status, str(t or ""))
                if obj.status is None:
                    # AUDIT-06 FIX: 非法状态值记录 WARNING 并标记为 FAILED 而非静默回退
                    logger.warning("条件单恢复 %s: 未知状态 %r，标记为 FAILED", cid, _raw_status)
                    obj.status = ConditionalOrderStatus.FAILED
                if obj.status == ConditionalOrderStatus.TRIGGERING and not obj.client_order_id:
                    logger.warning(
                        "SimpleConditionalOrder %s: TRIGGERING 但无 client_order_id，"
                        "重置为 ACTIVE 重新监听",
                        cid,
                    )
                    obj.status = ConditionalOrderStatus.ACTIVE
                    obj.triggered_at_ns = 0
                mgr._simple_orders[cid] = obj
            elif isinstance(t, str) and t.startswith("SIMPLE_"):
                now_sec = clock.wall_sec()
                expire_at = row.get("expire_at")
                if expire_at is not None and now_sec >= float(expire_at):
                    logger.info(
                        "SimpleConditionalOrder %s (legacy type=%r): 恢复时已过期，跳过",
                        cid,
                        t,
                    )
                    continue
                _trigger_time = row.get("trigger_time")
                if row.get("trigger_type") == "TIME_AT" and not _trigger_time:
                    _skipped_time_at_no_trigger += 1
                    continue
                obj = SimpleConditionalOrder(
                    id=cid,
                    instrument_id=row.get("instrument_id", ""),
                    trigger_type=row.get("trigger_type", ""),
                    trigger_price=row.get("trigger_price"),
                    trigger_time=_trigger_time,
                    action=row.get("action", ""),
                    side=row.get("side", "BUY"),
                    quantity=int(row.get("quantity", 0)),
                    price=row.get("price"),
                    expire_at=row.get("expire_at"),
                    triggered_at_ns=int(row.get("triggered_at_ns", 0)),
                    error_message=row.get("error_message"),
                    client_order_id=row.get("client_order_id"),
                    strategy_id=row.get("strategy_id", ""),
                    notes=row.get("notes", ""),
                    created_at_ns=int(row.get("created_at_ns", 0)),
                    updated_at_ns=int(row.get("updated_at_ns", 0)),
                )
                _raw_status = row.get("status", "")
                obj.status = _map_ledger_status(_raw_status, str(t or ""))
                if obj.status is None:
                    logger.warning(
                        "条件单恢复 %s (legacy type=%r): 未知状态 %r，标记为 FAILED",
                        cid,
                        t,
                        _raw_status,
                    )
                    obj.status = ConditionalOrderStatus.FAILED
                if obj.status == ConditionalOrderStatus.TRIGGERING and not obj.client_order_id:
                    logger.warning(
                        "SimpleConditionalOrder %s (legacy type=%r): "
                        "TRIGGERING 但无 client_order_id，重置为 ACTIVE 重新监听",
                        cid,
                        t,
                    )
                    obj.status = ConditionalOrderStatus.ACTIVE
                    obj.triggered_at_ns = 0
                mgr._simple_orders[cid] = obj
            else:
                logger.warning("条件单恢复 %r: 未知 type=%r", cid, t)
        except Exception as e:
            logger.warning(f"条件单恢复 {row.get('id')!r} 失败: {e}")
            recovery_failures.append(
                {  # P1-02: 记录恢复失败详情
                    "id": row.get("id"),
                    "type": row.get("type"),
                    "error": str(e),
                }
            )
    logger.info(
        "ConditionalOrderManager 已从 DB 恢复: Trailing=%d Simple=%d",
        len(mgr._trailing_stops),
        len(mgr._simple_orders),
    )
    if _skipped_time_at_no_trigger:
        logger.info(
            "恢复期间跳过 %d 条 trigger_time 为空的 TIME_AT 条件单（崩溃窗口残留，无法恢复）",
            _skipped_time_at_no_trigger,
        )
    # R10-A-5（2026-09-22）：白名单跳过汇总 + 主动告警 —— 这些行在 DB 仍是 active，
    # 却因标的不在当前订阅集而永不加载（止损保护静默失效），必须让运维可见。
    # 24h 审计清偿（2026-09-22）：报数用总数（明细列表有界 20，len(明细) 会把
    # >20 条的风险敞口低报成 20）；明细仍只列前 20 条防刷屏。
    if _skipped_whitelist_total:
        logger.warning(
            "条件单恢复白名单跳过汇总: %d 条（DB 仍为 active 但本进程不评估）"
            "（明细最多列 20 条）: %s",
            _skipped_whitelist_total,
            _skipped_whitelist,
        )
        _alert_conditional_degraded(
            title="条件单因白名单跳过恢复",
            message=(
                f"{_skipped_whitelist_total} 条条件单标的不在当前订阅白名单，已跳过恢复"
                f"（DB 仍为 active 但不评估，止损保护静默失效；明细最多列 20 条）："
                f"{_skipped_whitelist}。若非预期，请核对引擎标的配置与持仓。"
            ),
        )
    # P1-02 FIX: 汇总恢复失败 —— 单个 condition 失败仅 warning，
    # 但若失败数量超过阈值则升格为 ERROR，避免静默降级启动
    if recovery_failures:
        failure_count = len(recovery_failures)
        if failure_count >= max(5, len(rows) * 0.1):  # ≥5 条 或 >10% 时 alarm
            logger.error(
                "条件单恢复失败汇总: %d/%d 条失败 (可能数据库损坏或 schema 变更): %s",
                failure_count,
                len(rows),
                recovery_failures[:10],
            )
            _alert_conditional_degraded(
                title="条件单恢复失败（批量）",
                message=(
                    f"{failure_count}/{len(rows)} 条条件单恢复失败（可能数据库损坏或 schema "
                    f"变更）：{recovery_failures[:5]}。失败的止损单不会生效，请尽快核对。"
                ),
            )
        else:
            logger.warning(
                "条件单恢复部分失败: %d/%d 条失败: %s",
                failure_count,
                len(rows),
                recovery_failures[:5],
            )
    # P2-14 FIX: 恢复后初始化 _version 和 _prev_status
    # ConditionalOrderBase 构造期已保证 _version=0 / _prev_status=None，
    # 但恢复的对象代表已走过状态转换的实例，故覆盖 _version=1 / _prev_status=status。
    for d in (mgr._trailing_stops, mgr._simple_orders):
        for obj in d.values():
            obj._version = 1
            obj._prev_status = obj.status
    # P0-04: 恢复后重建 instrument_id 索引
    for trail in mgr._trailing_stops.values():
        mgr._index_add_trail(trail)
    for simple in mgr._simple_orders.values():
        mgr._index_add_simple(simple)
    # C-06 FIX: 恢复后重建 coid 反向索引，避免 on_order_event 走 O(N) fallback
    for trail in mgr._trailing_stops.values():
        if trail.stop_client_order_id:
            mgr._coid_index_add(trail.stop_client_order_id, trail.id, "TRAILING_STOP")
    for simple in mgr._simple_orders.values():
        if simple.client_order_id:
            mgr._coid_index_add(simple.client_order_id, simple.id, "SIMPLE")


def publish_update(mgr: Any, obj: Any) -> None:
    """写穿持久化 + IPC 推送（裸函数 + manager 透传）.

    每次条件单状态变更时调用：
    1. 调用 obj.to_wire() 序列化
    2. 写入 ConditionalOrderRepo.upsert
    3. 通过 event_bridge 推送到 IPC

    C-04 FIX: to_wire 失败时使用降级 wire，确保状态不丢失。
    C-05 FIX: 持久化失败时不推送 IPC，避免状态不一致。
    """
    from my_trader_pkg.engine.persistence import ConditionalOrderRepo

    # C-04 FIX: to_wire 失败时使用降级 wire
    wire = None
    try:
        wire = obj.to_wire()
    except Exception as e:
        logger.error(
            "条件单 to_wire 失败(严重): %s, obj_id=%s, status=%s",
            e,
            getattr(obj, "id", "?"),
            getattr(obj, "status", "?"),
        )
        # 降级：使用最小字段集构建 wire，确保至少记录 ID 和状态
        _type = getattr(obj, "type", None)
        _status = getattr(obj, "status", None)
        wire = {
            "id": getattr(obj, "id", "UNKNOWN"),
            "type": _type.value if _type is not None else "UNKNOWN",
            "status": _status.value if _status is not None else "UNKNOWN",
            "instrument_id": getattr(obj, "instrument_id", ""),
            "strategy_id": getattr(obj, "strategy_id", ""),
            "_degraded": True,  # 标记为降级数据
        }

    if wire is None:
        logger.error("条件单 publish_update: wire 为 None，跳过")
        return

    # C-05 FIX: 持久化失败时不推送 IPC
    persist_ok = False
    try:
        existing = ConditionalOrderRepo.load_by_id(str(wire.get("id") or "")) or {}
        if not existing:
            ConditionalOrderRepo.upsert(
                {
                    "id": wire["id"],
                    "type": wire["type"],
                    "status": wire["status"],
                    "symbol": wire.get("instrument_id", ""),
                    **wire,
                }
            )
        else:
            from my_trader_pkg.conditional.ledger import LEDGER_STATUSES
            from my_trader_pkg.conditional.ledger import LEDGER_TYPES

            merged = dict(existing)
            merged.update(wire)
            merged["id"] = wire["id"]
            merged["symbol"] = wire.get("instrument_id") or existing.get("symbol", "")
            merged["runtime_status"] = wire.get("status")
            ledger_status = existing.get("ledger_status") or existing.get("status")
            if existing.get("type") in LEDGER_TYPES:
                merged["type"] = existing["type"]
            if ledger_status in LEDGER_STATUSES:
                merged["ledger_status"] = ledger_status
                merged["status"] = ledger_status
            for key in ("spec", "pending_legs", "leg_coids", "notes"):
                if existing.get(key) not in (None, [], {}) and not merged.get(key):
                    merged[key] = existing[key]
            ConditionalOrderRepo.upsert(merged)
        persist_ok = True
    except Exception as e:
        logger.error("条件单持久化失败(严重): %s, wire_id=%s", e, wire.get("id"))
        # AUDIT-09 FIX: 递增持久化失败计数器，超过阈值告警
        mgr._metrics["persist_failures"] = mgr._metrics.get("persist_failures", 0) + 1
        if mgr._metrics["persist_failures"] % 10 == 1:
            logger.warning(
                "条件单持久化连续失败次数: %d (wire_id=%s)，请检查磁盘与数据库状态",
                mgr._metrics["persist_failures"],
                wire.get("id"),
            )
        # P1-01 FIX: 记录 _prev_status 供事后人工对账
        # 持久化失败意味着 DB 中的状态落后于内存，_prev_status 告知操作员
        # 该条件单的上一个状态是什么，方便手动修复
        obj_id = wire.get("id", "?")
        try:
            obj = mgr._trailing_stops.get(obj_id)
            if obj is None:
                obj = mgr._simple_orders.get(obj_id)
            if obj is not None:
                prev = getattr(obj, "_prev_status", None)
                if prev is not None:
                    logger.error(
                        "条件单持久化失败: id=%s prev_status=%s current_status=%s "
                        "(内存状态已提交但 DB 未同步，需人工对账)",
                        obj_id,
                        prev.value if hasattr(prev, "value") else str(prev),
                        wire.get("status", "?"),
                    )
        except Exception:
            logger.debug("持久化失败上下文补记失败按无前序状态继续: id=%r", obj_id, exc_info=True)
            pass
        # 将更新加入重试队列（如果管理器支持）
        if hasattr(mgr, "_enqueue_persist_retry"):
            try:
                mgr._enqueue_persist_retry(wire)
            except Exception as retry_err:
                logger.warning("持久化重试入队失败: %s", retry_err)

    # MS-B-13：upsert 走批量队列，enqueue 几乎不抛（内存追加）——persist_ok=True
    # 只代表「已入队」。底层 flush 失败时 P1-26 保留 pending 不抛，必须用积压量
    # 探测落盘是否持续失败：超阈值时不再报「持久化成功」（跳过 IPC 推送），并把
    # 失败计入 persist_failures 告警计数（原计数只在 upsert 抛异常时 +1，对
    # flush 失败恒 0，告警通道形同虚设）。
    if persist_ok:
        try:
            backlog = ConditionalOrderRepo.pending_count()
        except Exception:
            backlog = 0
        if isinstance(backlog, int) and backlog > _PERSIST_BACKLOG_ALERT_THRESHOLD:
            persist_ok = False
            mgr._metrics["persist_failures"] = mgr._metrics.get("persist_failures", 0) + 1
            logger.error(
                "条件单持久化积压 %d 条超过阈值（批量 flush 持续失败），跳过 IPC 推送: id=%s",
                backlog,
                wire.get("id"),
            )
            if mgr._metrics["persist_failures"] % 10 == 1:
                logger.warning(
                    "条件单持久化连续失败次数: %d (wire_id=%s)，请检查磁盘与数据库状态",
                    mgr._metrics["persist_failures"],
                    wire.get("id"),
                )

    # C-05 FIX: 仅在持久化成功时推送 IPC
    if not persist_ok:
        logger.warning("条件单持久化失败，跳过 IPC 推送: id=%s", wire.get("id"))
        return

    if mgr._event_bridge is None:
        return
    try:
        mgr._event_bridge.publish_conditional_update(wire)
    except Exception as e:
        # P0-A FIX: IPC 失败时尝试加入补偿队列（与原 _publish_update 行为对齐）
        logger.warning("条件单状态推送失败: %s", e)
        if hasattr(mgr, "_enqueue_ipc_retry"):
            try:
                mgr._enqueue_ipc_retry(wire)
            except Exception as retry_err:
                logger.warning("IPC补偿入队失败: %s", retry_err)


def maybe_cleanup_terminal_orders(mgr: Any) -> None:
    """定时触发入口：检查是否需要执行终态清理."""
    now = clock.wall_sec()
    if now - mgr._last_cleanup_time >= mgr._cleanup_interval:
        mgr._last_cleanup_time = now
        cleanup_terminal_orders(mgr)
        cleanup_failed_orders(mgr, now)
        try:
            cleanup_both_filled_orders(mgr, now)
        except Exception as e:
            logger.warning("BOTH_FILLED清理异常: %s", e)
        try:
            _fail_stale_cancelling_orders(mgr, now)
        except Exception as e:
            logger.warning("CANCELLING 看门狗执行异常: %s", e)


# MS-B-14：撤单确认超时阈值 —— 撤单指令发出后 5 分钟无 OrderCanceled 回报视为
# 卡死（正常通道确认在秒级；事件通道故障 / 柜台丢失回报才会撞此阈值）。
_CANCELLING_STALE_TIMEOUT_SEC = 300.0


def _fail_stale_cancelling_orders(mgr: Any, now: float) -> None:
    """CANCELLING 看门狗：撤单指令已发出但超时无确认 → 置 FAILED 可见失败.

    MS-B-14：对象停在 CANCELLING 仅靠 OrderCanceled 事件解除（
    process_trail_event / process_simple_event），事件通道故障或柜台丢失回报时
    会永久卡死且无告警。超时后置 FAILED（FAILED 不在自动清理集，需人工核对
    柜台挂单），fail-closed 不再谎报 CANCELLING。账本侧由 publish_update 同步。
    """
    from my_trader_pkg.conditional.conditional_shared import transition_status

    stale: list[Any] = []
    with mgr._lock:
        for obj in list(mgr._trailing_stops.values()):
            if obj.status == ConditionalOrderStatus.CANCELLING and obj.updated_at_ns > 0:
                age_sec = (now * 1_000_000_000 - obj.updated_at_ns) / 1_000_000_000.0
                if age_sec >= _CANCELLING_STALE_TIMEOUT_SEC:
                    stale.append(obj)
        for obj in list(mgr._simple_orders.values()):
            if obj.status == ConditionalOrderStatus.CANCELLING and obj.updated_at_ns > 0:
                age_sec = (now * 1_000_000_000 - obj.updated_at_ns) / 1_000_000_000.0
                if age_sec >= _CANCELLING_STALE_TIMEOUT_SEC:
                    stale.append(obj)
    for obj in stale:
        with mgr._lock:
            if obj.status == ConditionalOrderStatus.CANCELLING and transition_status(
                obj, ConditionalOrderStatus.FAILED, obj.id, "cancelling_watchdog_timeout"
            ):
                obj.error_message = "撤单确认超时（CANCELLING 看门狗），需人工核对柜台挂单"
                logger.error(
                    "条件单 %s: CANCELLING 超过 %.0fs 未确认，置 FAILED 需人工核对",
                    obj.id,
                    _CANCELLING_STALE_TIMEOUT_SEC,
                )
                mgr._publish_update(obj)
                mgr._update_metrics("failed")


def cleanup_terminal_orders(mgr: Any) -> None:
    """清理终态条件单（COMPLETED/CANCELED/EXPIRED/PARTIAL_FAILED）.

    C-12 FIX: 锁内仅收集待删除 ID，锁外执行 dict 过滤和 DB 删除。
    P2-B FIX: 同时清理 instrument 索引，防止索引膨胀。
    """
    from my_trader_pkg.engine.persistence import ConditionalOrderRepo

    from my_trader_pkg.conditional.conditional_shared import _CLEANUP_STATUSES

    with mgr._lock:
        trail_drop: list[str] = []
        simple_drop: list[str] = []
        # P2-B FIX: 收集待清理对象的 instrument_id，用于后续索引清理
        trail_instruments: list[str] = []
        simple_instruments: list[str] = []
        for k, v in list(mgr._trailing_stops.items()):
            if v.status in _CLEANUP_STATUSES:
                trail_drop.append(k)
                trail_instruments.append(v.instrument_id)
        for k, v in list(mgr._simple_orders.items()):
            if v.status in _CLEANUP_STATUSES:
                simple_drop.append(k)
                simple_instruments.append(v.instrument_id)
        for cid in trail_drop + simple_drop:
            mgr._coid_index_remove_conditional(cid)
        for k in trail_drop:
            mgr._trailing_stops.pop(k, None)
        for k in simple_drop:
            mgr._simple_orders.pop(k, None)
            mgr._time_trigger_ids.discard(k)

        # P2-B FIX: 清理 instrument 索引
        # R4-02 FIX: discard 后 pop 空条目，防止索引 dict 膨胀
        for i, k in zip(trail_instruments, trail_drop, strict=False):
            if i:
                idx = mgr._instrument_trail_index.get(i)
                if idx is not None:
                    idx.discard(k)
                    if not idx:
                        mgr._instrument_trail_index.pop(i, None)
        for i, k in zip(simple_instruments, simple_drop, strict=False):
            if i:
                idx = mgr._instrument_simple_index.get(i)
                if idx is not None:
                    idx.discard(k)
                    if not idx:
                        mgr._instrument_simple_index.pop(i, None)

    for cid in trail_drop + simple_drop:
        try:
            ConditionalOrderRepo.delete(cid)
        except Exception as e:
            logger.debug(f"条件单 DB 清理失败 ({cid}): {e}")


def _cleanup_index_for_object(mgr: Any, obj_id: str, obj_type: str, instrument_id: str) -> None:
    """清理与条件单对象关联的所有索引条目."""
    mgr._coid_index_remove_conditional(obj_id)
    if obj_type == "TrailingStop":
        mgr._index_remove_trail(obj_id, instrument_id)
    elif obj_type == "SimpleConditionalOrder":
        mgr._index_remove_simple(obj_id, instrument_id)
        mgr._time_trigger_ids.discard(obj_id)


def cleanup_failed_orders(mgr: Any, now_sec: float) -> None:
    """延迟清理 FAILED 终态条件单：归档完整数据后删除.

    FAILED 订单保留 mgr._failed_retention_sec 秒供事后分析；
    清理前写入完整 wire 数据的审计条目以便追溯。

    R4-01 FIX: 移除对象时同步清理 instrument index / coid index / time_trigger_ids.
    """
    from my_trader_pkg.engine.persistence import ConditionalOrderRepo

    to_archive: list[Any] = []
    with mgr._lock:
        for d in (mgr._trailing_stops, mgr._simple_orders):
            for k, v in list(d.items()):
                if v.status != ConditionalOrderStatus.FAILED:
                    continue
                updated = getattr(v, "updated_at_ns", 0)
                age_sec = (clock.wall_ns() - updated) / 1e9
                if age_sec >= mgr._failed_retention_sec:
                    to_archive.append((k, v, type(v).__name__))
                    d.pop(k, None)
                    _cleanup_index_for_object(
                        mgr,
                        k,
                        type(v).__name__,
                        getattr(v, "instrument_id", ""),
                    )
    for cid, obj, obj_type in to_archive:
        try:
            wire = obj.to_wire()
        except Exception:
            wire = {"id": cid, "error": "to_wire failed"}
        mgr._audit(
            "FAILED_ARCHIVED",
            cid,
            getattr(obj, "type", ConditionalOrderType.SIMPLE).value,
            getattr(obj, "instrument_id", ""),
            getattr(obj, "strategy_id", ""),
            extra={
                "archived_reason": "retention_expired",
                "archived_age_sec": (clock.wall_ns() - getattr(obj, "updated_at_ns", 0)) / 1e9,
                "full_wire": wire,
            },
        )
        try:
            ConditionalOrderRepo.delete(cid)
        except Exception as e:
            logger.debug(f"条件单 FAILED 清理 DB 删除失败 ({cid}): {e}")
        logger.info(
            "FAILED %s %s: 已归档并清理 (retention=%.0fs)",
            obj_type,
            cid,
            mgr._failed_retention_sec,
        )


def cleanup_both_filled_orders(mgr: Any, now_sec: float) -> None:
    """延迟清理 BOTH_FILLED 终态条件单（双成交竞态）.

    BOTH_FILLED 是极端竞态路径产物（双腿同时成交），默认保留 7 天
    供人工对账确认；超期后归档完整 wire 数据并删除。

    R4-01 FIX: 移除对象时同步清理 instrument index / coid index / time_trigger_ids.
    """
    from my_trader_pkg.engine.persistence import ConditionalOrderRepo

    to_archive: list[Any] = []
    with mgr._lock:
        for d in (mgr._trailing_stops, mgr._simple_orders):
            for k, v in list(d.items()):
                if v.status != ConditionalOrderStatus.BOTH_FILLED:
                    continue
                updated = getattr(v, "updated_at_ns", 0)
                age_sec = (clock.wall_ns() - updated) / 1e9
                if age_sec >= mgr._both_filled_retention_sec:
                    to_archive.append((k, v, type(v).__name__))
                    d.pop(k, None)
                    _cleanup_index_for_object(
                        mgr,
                        k,
                        type(v).__name__,
                        getattr(v, "instrument_id", ""),
                    )
    for cid, obj, obj_type in to_archive:
        try:
            wire = obj.to_wire()
        except Exception:
            wire = {"id": cid, "error": "to_wire failed"}
        mgr._audit(
            "BOTH_FILLED_ARCHIVED",
            cid,
            getattr(obj, "type", ConditionalOrderType.SIMPLE).value,
            getattr(obj, "instrument_id", ""),
            getattr(obj, "strategy_id", ""),
            extra={
                "archived_reason": "both_filled_retention_expired",
                "archived_age_sec": (clock.wall_ns() - getattr(obj, "updated_at_ns", 0)) / 1e9,
                "full_wire": wire,
            },
        )
        try:
            ConditionalOrderRepo.delete(cid)
        except Exception as e:
            logger.debug(f"条件单 BOTH_FILLED 清理 DB 删除失败 ({cid}): {e}")
        logger.info(
            "BOTH_FILLED %s %s: 已归档并清理 (retention=%.0fs)",
            obj_type,
            cid,
            mgr._both_filled_retention_sec,
        )
