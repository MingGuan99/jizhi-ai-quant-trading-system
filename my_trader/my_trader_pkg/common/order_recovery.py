"""通用崩溃恢复框架（venue-agnostic，P0-A A2，2026-08-09）.

从 ``adapters/huaxin/crash_recovery.py`` 抽出主体算法，抽象出柜台差异点为
注入式接口，使 HUAXIN / XTQUANT / CTP 共用同一套恢复逻辑：

- :class:`BrokerState` — 归一化语义状态（venue 无关）
- :class:`BrokerReport` — 归一化柜台订单回报（dict adapter 产出）
- :class:`RecoveryAdapter` — 注入接口协议：柜台查询 / 状态映射 /
  NT 事件发射 / 持久化，全部由各 venue 提供实现
- :func:`recover_after_restart` — 引擎重启后的崩溃恢复入口

设计原则
--------
- **华鑫行为零 diff**：本模块算法忠实复刻 Huaxin 既有逻辑（五岔分支、补发
  ACCEPTED 白名单、部成部撤、P0-002 三态查询、DLQ 兜底、coid 幂等补发），
  华鑫侧仅改薄封装委托本框架，行为不变。
- **幂等性**：所有 ``generate_order_*`` 以 client_order_id 为幂等键，重复
  调用不重复生成事件（NT 框架对重复事件静默丢弃）。
- **fail-closed**：柜台查询失败/不确定（``query_conclusive=False``）时绝不
  据未决订单做终态判定（P0-002），保持 pending 留待周期对账。

状态机（本地持久化）
--------------------
  SUBMITTING → SUBMITTED → ACCEPTED → PART_FILLED → FILLED
                           → CANCELED
                           → REJECTED
"""

from __future__ import annotations

import contextlib
import logging
import math
from dataclasses import dataclass
from enum import Enum
from typing import Any, Protocol, TypedDict, runtime_checkable

from .clock import clock
from my_trader_pkg.engine.persistence import BrokerOrderRepo

logger = logging.getLogger("hx.common.order_recovery")

# 本地持久化非终态集合（BrokerOrderRepo.load_active 的 status 白名单）
ACTIVE_PERSIST_STATES = frozenset({"SUBMITTING", "SUBMITTED", "ACCEPTED", "PART_FILLED"})

# 终态持久化集合（delete_terminal 清理用）
TERMINAL_PERSIST_STATES = frozenset({"FILLED", "CANCELED", "REJECTED"})


class BrokerState(str, Enum):
    """归一化语义状态（venue 无关）.

    映射关系（华鑫 TORA 编码 → 归一化）：
      CACHED / UNKNOWN / SEND_TRADE_ENGINE → SUBMITTING（尚未被柜台接受）
      ACCEPTED        → ACCEPTED
      PART_TRADED     → PART_FILLED
      ALL_TRADED      → FILLED
      PART_TRADE_CANCELED → PART_CANCELED（部成部撤）
      ALL_CANCELED    → CANCELED
      REJECTED        → REJECTED
    """

    SUBMITTING = "SUBMITTING"
    ACCEPTED = "ACCEPTED"
    PART_FILLED = "PART_FILLED"
    FILLED = "FILLED"
    PART_CANCELED = "PART_CANCELED"
    CANCELED = "CANCELED"
    REJECTED = "REJECTED"

    @property
    def is_terminal(self) -> bool:
        return self in TERMINAL_BROKER_STATES


TERMINAL_BROKER_STATES: frozenset[BrokerState] = frozenset(
    {
        BrokerState.FILLED,
        BrokerState.PART_CANCELED,
        BrokerState.CANCELED,
        BrokerState.REJECTED,
    }
)


class RecoveryResult(TypedDict):
    """崩溃恢复汇总结果（venue 无关，供调用方/审计使用）."""

    recovered: int
    still_pending: int
    rejected_stale: int
    errors: int
    details: list[dict]


# 补发 ACCEPTED 白名单：仅对"柜台事实证明曾被接受"的状态补 ACCEPTED。
# FILLED/CANCELED 类需先 ACCEPTED 才能让 NT 状态机后续 filled/canceled 合法；
# REJECTED 在 NT 可由 INITIALIZED 直接转入（无需 ACCEPTED 前置），故不补。
_ACCEPTED_BEFORE_FILL_STATES: frozenset[BrokerState] = frozenset(
    {
        BrokerState.ACCEPTED,
        BrokerState.PART_FILLED,
        BrokerState.FILLED,
        BrokerState.PART_CANCELED,
        BrokerState.CANCELED,
    }
)

# 需补发成交事件（replay fills）的状态
_REPLAY_FILLS_STATES: frozenset[BrokerState] = frozenset(
    {
        BrokerState.PART_FILLED,
        BrokerState.FILLED,
        BrokerState.PART_CANCELED,
    }
)

# 归一化状态 → 持久化状态
BROKER_STATE_TO_PERSIST: dict[BrokerState, str] = {
    BrokerState.SUBMITTING: "SUBMITTED",
    BrokerState.ACCEPTED: "ACCEPTED",
    BrokerState.PART_FILLED: "PART_FILLED",
    BrokerState.FILLED: "FILLED",
    BrokerState.PART_CANCELED: "CANCELED",
    BrokerState.CANCELED: "CANCELED",
    BrokerState.REJECTED: "REJECTED",
}


@dataclass
class BrokerReport:
    """归一化柜台订单回报（由各 venue 的 dict adapter 产出）."""

    client_order_id: str
    venue_order_id: str
    instrument_id: str
    exchange: str
    status: str  # 柜台原始状态码（供状态映射 / 日志）
    price: float
    quantity: int
    filled_quantity: int
    avg_fill_price: float
    side: str  # 'BUY' / 'SELL' / 'UNKNOWN'
    order_type: str
    error_msg: str
    ts_ns: int = 0
    # XT-31 (2026-08-16): 柜台委托编号（xtquant order_id ≠ venue_order_id 的
    # order_sysid）。回调反查 coid 用 order_id 键，恢复期须一并登记映射。
    broker_order_id: str = ""


@runtime_checkable
class RecoveryAdapter(Protocol):
    """恢复框架注入接口.

    每个 venue（HUAXIN / XTQUANT / CTP）提供一个实现，封装柜台差异：
    查询、状态映射、报告构造、NT 事件发射、持久化、client 内部状态。
    """

    venue: str

    # ---- 持久化（默认走 BrokerOrderRepo + venue 过滤，可覆写）----
    def load_active(self) -> list[dict[str, Any]]: ...
    def upsert(self, record: dict[str, Any]) -> bool: ...
    def delete_terminal(self) -> int: ...

    # ---- 柜台查询（BrokerOrderQuery）----
    async def query_single_order(
        self, record: dict[str, Any]
    ) -> tuple[bool, BrokerReport | None]: ...
    async def query_all_orders(self) -> tuple[bool, list[BrokerReport]]: ...

    # ---- 状态映射（status_mapper）----
    def parse_status(self, raw: str) -> BrokerState: ...
    def to_persist(self, state: BrokerState) -> str: ...

    # ---- NT 事件发射（client shim）----
    def generate_order_accepted(
        self,
        *,
        strategy_id: Any,
        instrument_id: Any,
        client_order_id: Any,
        venue_order_id: Any,
        ts_event: int,
    ) -> None: ...
    def generate_order_canceled(
        self,
        *,
        strategy_id: Any,
        instrument_id: Any,
        client_order_id: Any,
        venue_order_id: Any,
        ts_event: int,
    ) -> None: ...
    def generate_order_rejected(
        self,
        *,
        strategy_id: Any,
        instrument_id: Any,
        client_order_id: Any,
        reason: Any,
        ts_event: int,
    ) -> None: ...
    def generate_order_filled(
        self,
        *,
        strategy_id: Any,
        instrument_id: Any,
        client_order_id: Any,
        venue_order_id: Any,
        venue_position_id: Any,
        trade_id: Any,
        order_side: Any,
        order_type: Any,
        last_qty: Any,
        last_px: Any,
        quote_currency: Any,
        commission: Any,
        liquidity_side: Any,
        ts_event: int,
    ) -> None: ...

    def cleanup_order_state(self, coid: Any, vid: Any) -> None: ...
    def cache_order_status(self, coid: Any) -> Any | None: ...
    def mark_nt_synced(self, coid_str: str) -> None: ...
    def mark_nt_dlq(self, coid_str: str) -> None: ...
    def ensure_accepted_before_fill(
        self,
        *,
        strategy_id: Any,
        instrument_id: Any,
        client_order_id: Any,
        venue_order_id: Any,
        ts_event: int,
    ) -> bool: ...
    def enqueue_reconcile(self, coid_str: str) -> None: ...
    def notify_algo_on_fill(self, coid_str: str, qty: int, trade_id: str) -> None: ...
    def has_real_fill(self, coid_str: str) -> bool: ...
    def register_venue_mapping(self, coid: Any, vid: Any, metadata: dict[str, Any]) -> None: ...
    def record_processed_fill(self, coid_str: str, dedup_key: Any, ts_ns: int) -> None: ...
    def data_lock(self) -> Any: ...

    # ---- 指标 / 审计（可选）----
    def record_recovery_metric(self, name: str, value: Any = 1) -> None: ...


class _DefaultRepoMixin:
    """默认持久化实现：走 BrokerOrderRepo + venue 过滤（薄封装，可被覆写）."""

    venue: str

    def load_active(self) -> list[dict[str, Any]]:
        return BrokerOrderRepo.load_active(venue=self.venue)

    def upsert(self, record: dict[str, Any]) -> bool:
        # BS-E03：透传 repo 乐观 CAS 结果（False=ts_updated 期望未命中）
        return BrokerOrderRepo.upsert(record)

    def delete_terminal(self) -> int:
        return BrokerOrderRepo.delete_terminal(venue=self.venue)


async def recover_after_restart(adapter: RecoveryAdapter) -> RecoveryResult:
    """引擎重启后的崩溃恢复入口（venue-agnostic）.

    应在各 venue ``_connect()`` 登录成功、trader_client 就绪后调用.

    Returns:
        {
            "recovered": int,      # 成功恢复的订单数
            "still_pending": int,  # 仍为未决的订单数（需持续监控）
            "rejected_stale": int, # 超时标记为 REJECTED 的订单数
            "errors": int,         # 恢复过程中出错的订单数
            "details": [...],      # 每笔订单的恢复详情
        }
    """
    active_orders = adapter.load_active()
    if not active_orders:
        logger.info("[order_recovery] 无需要恢复的未决订单，跳过")
        return {
            "recovered": 0,
            "still_pending": 0,
            "rejected_stale": 0,
            "errors": 0,
            "details": [],
        }

    logger.warning(
        "[order_recovery] venue=%s 发现 %d 个未决订单，开始恢复...",
        adapter.venue,
        len(active_orders),
    )

    result: RecoveryResult = {
        "recovered": 0,
        "still_pending": 0,
        "rejected_stale": 0,
        "errors": 0,
        "details": [],
    }

    now_ms = int(clock.wall_sec() * 1000)

    for order_record in active_orders:
        coid_str = order_record["client_order_id"]
        try:
            detail = await _recover_single_order(adapter, order_record, now_ms)
            result["details"].append(detail)
            oc = detail["outcome"]
            if oc == "recovered":
                result["recovered"] += 1
            elif oc == "still_pending":
                result["still_pending"] += 1
            elif oc == "rejected_stale":
                result["rejected_stale"] += 1
            elif oc == "error":
                result["errors"] += 1
        except Exception as e:
            logger.error(
                "[order_recovery] 恢复订单 %s 时异常: %s",
                coid_str,
                e,
                exc_info=True,
            )
            result["errors"] += 1
            result["details"].append(
                {
                    "client_order_id": coid_str,
                    "outcome": "error",
                    "error": str(e),
                }
            )
            adapter.record_recovery_metric("recovery_errors")

    logger.info(
        "[order_recovery] 恢复完成: venue=%s recovered=%d, still_pending=%d, "
        "rejected_stale=%d, errors=%d",
        adapter.venue,
        result["recovered"],
        result["still_pending"],
        result["rejected_stale"],
        result["errors"],
    )

    # 清理该 venue 的终态记录
    try:
        deleted = adapter.delete_terminal()
        if deleted:
            logger.info("[order_recovery] 清理了 %d 条终态 broker_orders 记录", deleted)
    except Exception as e:
        logger.warning("[order_recovery] 清理终态记录失败（non-fatal）: %s", e)

    return result


async def _recover_single_order(
    adapter: RecoveryAdapter,
    record: dict,
    now_ms: int,
) -> dict:
    """恢复单笔订单.

    策略：
    1. SUBMITTING / SUBMITTED：查询柜台确认订单是否存在
    2. ACCEPTED / PART_FILLED：查询柜台获取最新状态，补发事件
    """

    query_conclusive, broker_report = await _query_broker_order(adapter, record)

    if broker_report is not None:
        return _handle_order_found(adapter, record, broker_report, now_ms)

    return _handle_order_not_found(adapter, record, now_ms, query_conclusive=query_conclusive)


async def _query_broker_order(
    adapter: RecoveryAdapter,
    record: dict,
) -> tuple[bool, BrokerReport | None]:
    """查询柜台获取订单最新状态.

    优先逐笔查询，失败/不可用则回退全量查询后匹配.

    P0-002：返回三态 ``(query_conclusive, report)``——
      - ``(True, report)``：查询成功且订单存在；
      - ``(True, None)``  ：查询成功且柜台确无此订单；
      - ``(False, None)`` ：查询失败/不确定.
    调用方在 ``query_conclusive`` 为 False 时不得据此对活跃订单做终态判定.
    """
    coid_str = record["client_order_id"]
    venue_order_id = record.get("venue_order_id") or ""

    # 尝试逐笔查询（如有 venue_order_id）
    if venue_order_id:
        try:
            qc, rpt = await adapter.query_single_order(record)
            if qc:
                return (qc, rpt) if rpt is not None else (qc, None)
            # 逐笔查询不确定 → 回退全量
        except Exception as e:
            logger.warning("[order_recovery] 逐笔查询 %s 失败: %s", coid_str, e)

    # 回退：全量查询
    try:
        query_conclusive, all_reports = await adapter.query_all_orders()
        for rpt in all_reports:
            if rpt.client_order_id == coid_str or (
                venue_order_id and rpt.venue_order_id == venue_order_id
            ):
                return (True, rpt)
        # 全量查询成功但未匹配 → 柜台确无此单 (conclusive ABSENT)；
        # 全量查询失败 → 不确定，不得据此判 REJECTED。
        return (query_conclusive, None)
    except Exception as e:
        logger.warning("[order_recovery] 全量查询 %s 失败: %s", coid_str, e)

    return (False, None)


def submitted_before_current_trading_day(record: dict) -> bool:
    """BS-S13（业务状态专项 20260928）: 记录提交日早于当前 A 股交易日.

    以 ``ts_submitted``（墙钟毫秒）换算 Asia/Shanghai 民用日期，与
    ``tz_utils.cn_trading_day()``（权威日界，``MT_TEST_NOW_CN`` 单源）比较。
    缺时间戳返回 False（按既有序列处理）；**解析异常上抛**——由恢复主循环的
    逐单兜底转 ``error`` 结果（fail-closed，不折叠成「非跨日」继续判死）。

    公开名（BS-V03，20260929）：跨日判定是**单源**，EPG 在途预占重建
    （``adapters/xtquant/xttrader_recovery._rebuild_epg_inflight_reserves``）
    复用本函数，禁止在适配层另写一份同语义比较。
    """
    ts_submitted = record.get("ts_submitted", 0)
    if not ts_submitted:
        return False
    from datetime import datetime

    from my_trader_pkg.common.tz_utils import CN_TZ, cn_trading_day

    submitted_day = datetime.fromtimestamp(int(ts_submitted) / 1000.0, tz=CN_TZ).date()
    return submitted_day < cn_trading_day()


def _handle_order_not_found(
    adapter: RecoveryAdapter,
    record: dict,
    now_ms: int,
    *,
    query_conclusive: bool = True,
) -> dict:
    """处理柜台未找到的订单.

    P0-002：``query_conclusive`` 为 False 表示柜台查询失败/不确定，此时不得
    对活跃订单做 REJECTED 终态判定——订单极可能仍在柜台挂单可成交。保持
    still_pending，留待下一周期对账。仅在查询确认柜台确无此单
    （query_conclusive=True）时才标 REJECTED。
    """
    coid_str = record["client_order_id"]
    local_status = record["status"]
    ts_submitted = record.get("ts_submitted", 0)
    # BS-E03：进入本函数时的库内版本基线（load_active 读时点）
    _ts_read_baseline = int(record.get("ts_updated", 0) or 0)

    age_seconds = (now_ms - ts_submitted) / 1000.0 if ts_submitted else 0

    if not query_conclusive:
        logger.warning(
            "[order_recovery] 订单 %s 柜台查询失败/不确定 (age=%.0fs, local=%s)，"
            "保持未决留待周期对账，不标记 REJECTED (P0-002)",
            coid_str,
            age_seconds,
            local_status,
        )
        return {
            "client_order_id": coid_str,
            "outcome": "still_pending",
            "local_status": local_status,
            "broker_status": None,
            "reason": f"柜台查询失败/不确定 (age={age_seconds:.0f}s)，留待对账确认",
        }

    # SUBMITTING 状态且时间较短：可能柜台还在处理中，标记为 still_pending
    if local_status == "SUBMITTING" and age_seconds < _submitting_expiry_seconds():
        logger.info(
            "[order_recovery] 订单 %s 状态 SUBMITTING 仅 %.0fs，保持未决",
            coid_str,
            age_seconds,
        )
        return {
            "client_order_id": coid_str,
            "outcome": "still_pending",
            "local_status": local_status,
            "broker_status": None,
            "reason": f"SUBMITTING 仅 {age_seconds:.0f}s，等待柜台确认",
        }

    # BS-S13（业务状态专项 20260928）: 跨日未决单不得被当日口径 conclusive 查空
    # 判死。柜台委托/成交查询均为「当日」范围（docs/xttrader.md 官方契约），
    # 昨日提交的 SUBMITTED/ACCEPTED 单在今日查询中必然缺位——但 A 股未决单
    # 日终由柜台失效，昨日部分成交的经济事实只能由 EOD 对账收敛。把「当日
    # 查无」折叠成 conclusive REJECTED 会误杀昨日未决（丢昨日成交补发面 +
    # 释放预占，I02/I03/I07 违反）。保持 still_pending 留待 EOD 对账。
    if submitted_before_current_trading_day(record):
        from my_trader_pkg.common.tz_utils import cn_trading_day as _cn_day

        logger.warning(
            "[order_recovery] 订单 %s 为跨日未决（提交于 %s，当前交易日 %s），"
            "当日口径查询不含昨日委托，不判 REJECTED，留待 EOD 对账 (S13)",
            coid_str,
            record.get("ts_submitted"),
            _cn_day(),
        )
        return {
            "client_order_id": coid_str,
            "outcome": "still_pending",
            "local_status": local_status,
            "broker_status": None,
            "reason": "跨日未决：柜台查询为当日口径不含昨日委托，留待 EOD 对账确认 (S13)",
        }

    # 已过期或 SUBMITTED/ACCEPTED 但柜台无记录 → 标记 REJECTED
    logger.warning(
        "[order_recovery] 订单 %s 在柜台未找到 (age=%.0fs, local=%s)，标记 REJECTED",
        coid_str,
        age_seconds,
        local_status,
    )

    if not _emit_rejected(adapter, record, age_seconds, local_status):
        # R2-R3-KREL-14：与 found 路径 KRELIAB-04 同不变式——补发失败不得写终态、
        # 不得清映射，留 pending + 对账重试。
        # R2-A（2026-09-30 清账）：found 路径失败分支是 mark_nt_dlq + enqueue_reconcile
        # 两件套（见 generate_order_accepted 失败分支 KRELIAB-04），本分支此前只
        # enqueue_reconcile 漏了 DLQ 标记 —— 补发失败的单既不写终态也无死信留痕，
        # 与「未发送即留痕」的 DLQ 契约不一致。补 mark_nt_dlq 对齐同型不变式。
        adapter.mark_nt_dlq(coid_str)
        adapter.enqueue_reconcile(coid_str)
        return {
            "client_order_id": coid_str,
            "outcome": "still_pending",
            "local_status": local_status,
            "broker_status": None,
            "reason": f"柜台未找到但补发 OrderRejected 失败 (age={age_seconds:.0f}s)，留待对账重试",
        }

    # 更新持久化（BS-E03 乐观 CAS：期望 ts=读时基线；被回调线程新鲜写抢先则
    # 不覆盖、留待对账 —— 恢复的跨 await 读-改-写不得覆盖更新鲜的柜台事实）
    record["status"] = "REJECTED"
    record["error_msg"] = f"崩溃恢复: 柜台未找到(age={age_seconds:.0f}s)"
    record["ts_updated"] = now_ms
    record["_expect_ts_updated"] = _ts_read_baseline
    if adapter.upsert(record) is False:
        adapter.enqueue_reconcile(coid_str)
        return {
            "client_order_id": coid_str,
            "outcome": "still_pending",
            "local_status": local_status,
            "broker_status": None,
            "reason": "写回 CAS 冲突（回调线程已更新），留待对账 (BS-E03)",
        }

    # 清理本地映射
    from nautilus_trader.model import ClientOrderId, VenueOrderId

    coid = ClientOrderId(coid_str)
    vid = VenueOrderId(record.get("venue_order_id") or f"RECOVER-REJ-{coid_str}")
    try:
        adapter.cleanup_order_state(coid, vid)
    except Exception as e:
        logger.warning("[order_recovery] cleanup_order_state 失败（non-fatal）: %s", e)

    adapter.record_recovery_metric("rejected_stale")
    return {
        "client_order_id": coid_str,
        "outcome": "rejected_stale",
        "local_status": local_status,
        "broker_status": None,
        "reason": f"柜台未找到 (age={age_seconds:.0f}s)",
    }


def _emit_rejected(
    adapter: RecoveryAdapter,
    record: dict,
    age_seconds: float,
    local_status: str,
) -> bool:
    """补发 OrderRejected（缺失 sid/iid 时 SAFE 跳过，不抛错）.

    Returns:
        True：已补发或无法补发（缺 sid/iid，调用方仍可写 REJECTED）；
        False：generate 失败，调用方不得写终态。DLQ 标记由调用方
        （_handle_order_not_found 的 R2-A 两件套 mark_nt_dlq + enqueue_reconcile）
        负责——本函数不标（24h 审计 2026-10-01：防与 caller 双重标记，
        每笔留两条相同 xtquant_recovery_dlq 审计事件；found 路径相反，
        DLQ 标记在各 emit 函数内部，caller 不再补标——两路径各自恰好一次）。
    """
    from nautilus_trader.model import ClientOrderId, InstrumentId, StrategyId

    sid_str = record.get("strategy_id", "")
    iid_str = record.get("instrument_id", "")
    sid = StrategyId(sid_str) if sid_str else None
    iid = None
    if iid_str:
        try:
            iid = InstrumentId.from_str(iid_str)
        except Exception:
            iid = None
    if not (sid and iid):
        return True
    coid = ClientOrderId(record["client_order_id"])
    ts_now = clock.wall_ns()
    emit_ok = False
    try:
        adapter.generate_order_rejected(
            strategy_id=sid,
            instrument_id=iid,
            client_order_id=coid,
            reason=f"崩溃恢复: 柜台未找到订单(age={age_seconds:.0f}s, local={local_status})",
            ts_event=ts_now,
        )
        emit_ok = True
    except Exception as e:
        logger.error("[order_recovery] generate_order_rejected 失败 (non-fatal): %s", e)
        # XF-005 / R2-R3-KREL-14：返回 False，调用方不得写 REJECTED 终态。
        # DLQ 标记由 caller（_handle_order_not_found 的 R2-A 两件套）统一负责——
        # 24h 审计 2026-10-01：此处若再标一次，每笔「柜台未找到 + 补发失败」
        # 留两条相同 xtquant_recovery_dlq 审计事件（对账统计翻倍）；对齐 found
        # 路径三个 emit 函数均不在内部标 DLQ 的形态。
        emit_ok = False
    if not emit_ok:
        return False
    return emit_ok


def _handle_order_found(
    adapter: RecoveryAdapter,
    record: dict,
    broker_report: BrokerReport,
    now_ms: int,
) -> dict:
    """处理柜台找到的订单，补发事件."""
    coid_str = record["client_order_id"]
    local_status = record["status"]
    broker_status = broker_report.status
    # BS-E03：进入本函数时的库内版本基线（load_active 读时点）
    record["_ts_read_baseline"] = int(record.get("ts_updated", 0) or 0)

    try:
        target_status = adapter.parse_status(broker_status)
    except ValueError:
        logger.error(
            "[order_recovery] 未知柜台状态 %s for %s",
            broker_status,
            coid_str,
        )
        adapter.record_recovery_metric("recovery_errors")
        return {
            "client_order_id": coid_str,
            "outcome": "error",
            "local_status": local_status,
            "broker_status": broker_status,
            "reason": f"未知柜台状态码: {broker_status}",
        }

    from nautilus_trader.model import ClientOrderId, InstrumentId, StrategyId

    sid_str = record.get("strategy_id", "")
    iid_str = record.get("instrument_id", "")
    sid = StrategyId(sid_str) if sid_str else None
    iid = None
    if iid_str:
        try:
            iid = InstrumentId.from_str(iid_str)
        except Exception:
            iid = None

    coid = ClientOrderId(coid_str)
    vid = _make_venue_order_id(broker_report, coid_str)
    ts_now = clock.wall_ns()

    # 注册 venue_order_id 映射 + 恢复 metadata
    try:
        adapter.register_venue_mapping(
            coid,
            vid,
            {
                "broker_order_id": getattr(broker_report, "broker_order_id", ""),
                "strategy_id": sid,
                "instrument_id": iid,
                "ts_submit_ns": record.get("ts_submitted", 0) * 1_000_000,
                "order_side": record.get("side", ""),
                "order_type": record.get("order_type", "LIMIT"),
                "original_price": record.get("price", 0.0),
                "original_quantity": record.get("total_qty", 0),
                "security_id": record.get("symbol", ""),
                "exchange": record.get("exchange", ""),
                "market_id": record.get("market_id", ""),
            },
        )
    except Exception as e:
        logger.warning(
            "[order_recovery] register_venue_mapping 失败（non-fatal） for %s: %s",
            coid_str,
            e,
        )

    # 1. 若 NT 订单尚未被接受，在补发 fill/cancel 前先补 ACCEPTED。
    #    白名单 _ACCEPTED_BEFORE_FILL_STATES：仅对曾被接受的终态补。
    #    判据：以 NT 订单实际 FSM 态为准（INITIALIZED 则补）。
    # R2-R2-KBUG-01：冷启动 Cache 为空时 generate_* 会被 ExecEngine 丢弃，
    # 不得计入 recovered、不得写终态（随后 delete_terminal 会清台账）。
    nt_order = adapter.cache_order_status(coid)
    if nt_order is None:
        logger.warning(
            "[order_recovery] 订单 %s NT cache 无该单，补发无法落地，"
            "保持未决不写终态 (R2-R2-KBUG-01)",
            coid_str,
        )
        return {
            "client_order_id": coid_str,
            "outcome": "still_pending",
            "local_status": local_status,
            "broker_status": broker_status,
            "reason": "NT cache 无该单，补发无法落地，留待建单后对账",
        }
    _nt_not_yet_accepted = _is_initialized(nt_order)
    if _nt_not_yet_accepted and target_status in _ACCEPTED_BEFORE_FILL_STATES and sid and iid:
        try:
            adapter.generate_order_accepted(
                strategy_id=sid,
                instrument_id=iid,
                client_order_id=coid,
                venue_order_id=vid,
                ts_event=ts_now,
            )
            logger.info(
                "[order_recovery] 补发 OrderAccepted: %s → %s",
                coid_str,
                broker_status,
            )
        except Exception as e:
            logger.error(
                "[order_recovery] generate_order_accepted 失败 for %s: %s",
                coid_str,
                e,
            )
            adapter.mark_nt_dlq(coid_str)
            adapter.enqueue_reconcile(coid_str)
            emit_failed = True
        else:
            emit_failed = False
    else:
        emit_failed = False

    # 2. 如果柜台有成交，补发 OrderFilled
    if target_status in _REPLAY_FILLS_STATES and not _replay_fills(
        adapter, record, broker_report, sid, iid, coid, vid, ts_now
    ):
        emit_failed = True

    # 3. 如果柜台是终态取消/拒绝，补发对应事件
    terminal_emit_ok = True
    if target_status == BrokerState.CANCELED:
        terminal_emit_ok = _emit_canceled(
            adapter, sid, iid, coid, vid, ts_now, coid_str, broker_report
        )
    elif target_status == BrokerState.PART_CANCELED:
        terminal_emit_ok = _emit_canceled(
            adapter, sid, iid, coid, vid, ts_now, coid_str, broker_report, partial=True
        )
    elif target_status == BrokerState.REJECTED:
        terminal_emit_ok = _emit_rejected_found(
            adapter, sid, iid, coid, ts_now, coid_str, broker_report
        )
    if not terminal_emit_ok:
        emit_failed = True

    # KRELIAB-04：任一补发失败不得写终态、不得 delete_terminal 清台账。
    if emit_failed:
        return {
            "client_order_id": coid_str,
            "outcome": "still_pending",
            "local_status": local_status,
            "broker_status": broker_status,
            "reason": "补发 NT 事件失败，保持未决不写终态，留待对账重试",
        }

    if target_status in (
        BrokerState.CANCELED,
        BrokerState.PART_CANCELED,
        BrokerState.REJECTED,
        BrokerState.FILLED,
    ):
        _safe_cleanup(adapter, coid, vid)

    # 4. 更新持久化状态（BS-E03 乐观 CAS，同 not-found 路径口径）
    new_persist_status = adapter.to_persist(target_status)
    record["status"] = new_persist_status
    record["venue_order_id"] = broker_report.venue_order_id or record.get("venue_order_id")
    record["filled_qty"] = broker_report.filled_quantity or 0
    record["avg_fill_price"] = broker_report.avg_fill_price or 0.0
    record["ts_updated"] = now_ms
    record["_expect_ts_updated"] = int(record.get("_ts_read_baseline", 0) or 0)
    if adapter.upsert(record) is False:
        adapter.enqueue_reconcile(str(coid))
        return {
            "client_order_id": str(coid),
            "outcome": "still_pending",
            "local_status": local_status,
            "broker_status": broker_status,
            "reason": "写回 CAS 冲突（回调线程已更新），留待对账 (BS-E03)",
        }

    adapter.record_recovery_metric("recovered")
    return {
        "client_order_id": coid_str,
        "outcome": "recovered",
        "local_status": local_status,
        "broker_status": broker_status,
        "new_local_status": new_persist_status,
        "reason": f"柜台状态 {broker_status}，已同步",
    }


def _make_venue_order_id(broker_report: BrokerReport, coid_str: str) -> Any:
    from nautilus_trader.model import VenueOrderId

    return VenueOrderId(broker_report.venue_order_id or f"RECOVER-{coid_str}")


def _safe_cleanup(adapter: RecoveryAdapter, coid: Any, vid: Any) -> None:
    try:
        adapter.cleanup_order_state(coid, vid)
    except Exception as e:
        logger.warning("[order_recovery] cleanup_order_state 失败（non-fatal）: %s", e)


def _emit_canceled(
    adapter: RecoveryAdapter,
    sid: Any,
    iid: Any,
    coid: Any,
    vid: Any,
    ts_now: int,
    coid_str: str,
    broker_report: BrokerReport,
    *,
    partial: bool = False,
) -> bool:
    if not (sid and iid):
        return True
    tag = " (部成部撤)" if partial else ""
    emit_ok = False
    try:
        adapter.generate_order_canceled(
            strategy_id=sid,
            instrument_id=iid,
            client_order_id=coid,
            venue_order_id=vid,
            ts_event=ts_now,
        )
        logger.info("[order_recovery] 补发 OrderCanceled%s: %s", tag, coid_str)
        emit_ok = True
    except Exception as e:
        logger.error("[order_recovery] generate_order_canceled 失败 for %s: %s", coid_str, e)
        adapter.mark_nt_dlq(coid_str)
        adapter.enqueue_reconcile(coid_str)
        emit_ok = False
    if not emit_ok:
        return False
    return emit_ok


def _emit_rejected_found(
    adapter: RecoveryAdapter,
    sid: Any,
    iid: Any,
    coid: Any,
    ts_now: int,
    coid_str: str,
    broker_report: BrokerReport,
) -> bool:
    if not (sid and iid):
        return True
    reason = broker_report.error_msg or "崩溃恢复: 订单被柜台拒绝"
    emit_ok = False
    try:
        adapter.generate_order_rejected(
            strategy_id=sid,
            instrument_id=iid,
            client_order_id=coid,
            reason=reason,
            ts_event=ts_now,
        )
        logger.info("[order_recovery] 补发 OrderRejected: %s", coid_str)
        emit_ok = True
    except Exception as e:
        logger.error("[order_recovery] generate_order_rejected 失败 for %s: %s", coid_str, e)
        adapter.mark_nt_dlq(coid_str)
        adapter.enqueue_reconcile(coid_str)
        emit_ok = False
    if not emit_ok:
        return False
    return emit_ok


def _replay_fills(
    adapter: RecoveryAdapter,
    record: dict[str, Any],
    broker_report: BrokerReport,
    sid: Any,
    iid: Any,
    coid: Any,
    vid: Any,
    ts_now: int,
) -> bool:
    """补发成交事件（coid 幂等：重复调用不重复生成）.

    Returns:
        True：无需补发或补发成功；False：emit 失败已入 DLQ，调用方不得写终态。
    """
    if not sid or not iid:
        return True

    filled_qty = broker_report.filled_quantity or 0
    fill_px_value = broker_report.avg_fill_price or broker_report.price or 0

    if not (filled_qty > 0 and math.isfinite(filled_qty)):
        return True
    # 选择逐笔确认协议的通道不得用合成累计成交冒充完整入账。
    # 从类型取可选能力，避免 MagicMock/鸭子默认真值意外开启协议。
    confirm_delivery = getattr(type(adapter), "confirm_trade_delivery", None)
    if callable(confirm_delivery):
        try:
            if confirm_delivery(adapter, coid, int(filled_qty)) is True:
                return True
        except Exception:
            logger.exception("[order_recovery] 逐笔成交确认失败: %s", coid)
        adapter.mark_nt_dlq(str(coid))
        adapter.enqueue_reconcile(str(coid))
        return False
    if not (fill_px_value > 0 and math.isfinite(fill_px_value)):
        fill_px_value = float(record.get("price", 0) or 0)
    if not (fill_px_value > 0 and math.isfinite(fill_px_value)):
        # R2-R3-KBUG-16：有成交量但无可用价（市价单委托价 0 + 柜台均价缺失）
        # 不得假装补发成功，否则 FILLED 写终态 + delete_terminal 清台账。
        logger.error(
            "[order_recovery] 订单 %s 有成交量 %s 但无可用成交价，不得写终态",
            coid,
            filled_qty,
        )
        adapter.mark_nt_dlq(str(coid))
        adapter.enqueue_reconcile(str(coid))
        return False

    already_filled = adapter.has_real_fill(str(coid))
    if not already_filled:
        already_filled = _has_crash_recover_fill(adapter, str(coid))

    # XF-009 修复（独立审计 2026-08-16）：差额补发。原「补发过即跳过」不支持增量
    # ——第一次恢复补发部成后柜台继续成交（推送断线丢失），再次恢复时 dedup 命中
    # 直接 return，增量成交永不补发（且持久化写总量，本地账与 NT 账漂移）。
    # NT cache 可得时按「柜台 filled_qty − NT 已记账 filled_qty」差额补发；
    # cache 不可得（纯单元 stub / 未恢复）时退回原幂等跳过语义，交周期对账兜底
    # ——宁可少补（对账会发现），不可多补（重复记账）。
    nt_filled_qty = _cache_filled_qty(adapter, coid)

    if nt_filled_qty is not None:
        fill_qty_to_emit = int(filled_qty) - nt_filled_qty
        if fill_qty_to_emit <= 0:
            logger.debug(
                "[order_recovery] 订单 %s 成交已全额记账（柜台=%d NT=%d），跳过",
                str(coid),
                int(filled_qty),
                nt_filled_qty,
            )
            return True
    else:
        fill_qty_to_emit = int(filled_qty)
        if already_filled:
            logger.debug("[order_recovery] 订单 %s 成交已处理，跳过重复生成", str(coid))
            return True

    # KBUG-02：trade_id 随差额区间变，二次增量不得复用同一键被 NT 静默吞掉。
    # 仍以 CRASH-RECOVER- 开头，避免下游按此前缀识别恢复补发时漏判。
    from_qty = int(nt_filled_qty) if nt_filled_qty is not None else 0
    to_qty = from_qty + int(fill_qty_to_emit)
    recon_trade_id = f"CRASH-RECOVER-{coid!s}-{from_qty}-{to_qty}"
    dedup_key = (str(coid), recon_trade_id)

    try:
        order_side = _parse_side(adapter, broker_report.side)
    except Exception:
        order_side = None
    try:
        order_type = _parse_order_type(adapter, broker_report.order_type)
    except Exception:
        order_type = None

    fill_emit_failed = False
    try:
        if not adapter.ensure_accepted_before_fill(
            strategy_id=sid,
            instrument_id=iid,
            client_order_id=coid,
            venue_order_id=vid,
            ts_event=ts_now,
        ):
            raise RuntimeError(f"order_recovery 补 ACCEPTED 失败，fill 入 DLQ 重试: coid={coid!s}")
        adapter.generate_order_filled(
            strategy_id=sid,
            instrument_id=iid,
            client_order_id=coid,
            venue_order_id=vid,
            venue_position_id=None,
            trade_id=_make_trade_id(recon_trade_id),
            order_side=order_side,
            order_type=order_type,
            # XF-009：按差额补发（NT 已记账部分不再重复发）
            last_qty=_make_qty(adapter, fill_qty_to_emit),
            last_px=_make_price(adapter, str(fill_px_value)),
            quote_currency=_cny_currency(adapter),
            commission=_make_commission(adapter, fill_qty_to_emit, fill_px_value),
            liquidity_side=_maker_side(),
            ts_event=ts_now,
        )
        # 默认可选核验：生产 NT Live 引擎 generate_order_filled 只入队，
        # emit 返回时 cache 尚未递增，同步核验会把每笔恢复补发误判未落地。
        # 仅测试夹具显式打开 verify_fill_landed_enabled 才核验。
        if getattr(adapter, "verify_fill_landed_enabled", False) and nt_filled_qty is not None:
            landed = _cache_filled_qty(adapter, coid)
            expected = nt_filled_qty + int(fill_qty_to_emit)
            if landed is not None and landed < expected:
                raise RuntimeError(
                    f"order_recovery fill 未落地: coid={coid!s} expected>={expected} got={landed}"
                )
        adapter.record_processed_fill(str(coid), dedup_key, ts_now)
        adapter.mark_nt_synced(str(coid))
        adapter.notify_algo_on_fill(str(coid), fill_qty_to_emit, recon_trade_id)
    except Exception as e:
        adapter.mark_nt_dlq(str(coid))
        adapter.enqueue_reconcile(str(coid))
        logger.error("[order_recovery] generate_order_filled 失败 for %s: %s", str(coid), e)
        fill_emit_failed = True
    return not fill_emit_failed


# ---------------------------------------------------------------------------
# 默认 NT 对象构造 helpers（venue-agnostic 兜底，可被 adapter 覆写）
# ---------------------------------------------------------------------------


def _submitting_expiry_seconds() -> float:
    try:
        from my_trader_pkg.configs import get_config as _cfg

        return _cfg().get_float("recovery.submitting_expiry_sec", 600.0)
    except Exception:
        return 600.0


def _is_initialized(nt_order: Any) -> bool:
    from nautilus_trader.model import OrderStatus

    return nt_order.status == OrderStatus.INITIALIZED


def _processed_fills(adapter: RecoveryAdapter) -> Any:
    """读取 adapter 的已处理成交集合（dedup 幂等）.

    默认从 adapter 透传——adapter 需暴露 ``processed_fills`` 属性（dict）。
    """
    return getattr(adapter, "processed_fills", {})


def _parse_side(adapter: RecoveryAdapter, side: str) -> Any:
    from nautilus_trader.model import OrderSide

    # P1 修复 (独立审计 2026-08-13): venue 可注入 side_builder 覆写默认回退。
    # 默认实现把未知方向静默归 BUY (fail-open): xtquant 柜台回报 order_type
    # 非 BUY/SELL 时 build_broker_report 产 "UNKNOWN", 崩溃恢复补发成交会把
    # 卖出单按买入 apply → 持仓方向反置。注入 hook 为纯增量 (无 hook 的 venue
    # 行为零 diff); 未知方向 venue 在 builder 内 raise → _replay_fills 捕获后
    # 落 DLQ (fail-closed, 对齐推送路径「未知 side 显式跳过」不变式)。
    builder = getattr(adapter, "side_builder", None)
    if builder is not None:
        return builder(side)
    if side == "BUY":
        return OrderSide.BUY
    if side == "SELL":
        return OrderSide.SELL
    return OrderSide.BUY


def _parse_order_type(adapter: RecoveryAdapter, order_type: str) -> Any:
    from nautilus_trader.model import OrderType

    if order_type == "MARKET":
        return OrderType.MARKET
    return OrderType.LIMIT


def _has_crash_recover_fill(adapter: RecoveryAdapter, coid_str: str) -> bool:
    """cache 不可得时的幂等：旧固定键或任一 CRASH-RECOVER-{coid}* 区间键已写则视为已补."""
    processed = _processed_fills(adapter)
    prefix = f"CRASH-RECOVER-{coid_str}"
    for key in processed:
        if not isinstance(key, tuple) or len(key) < 2:
            continue
        if str(key[0]) == coid_str and str(key[1]).startswith(prefix):
            return True
    return False


def _cache_filled_qty(adapter: RecoveryAdapter, coid: Any) -> int | None:
    """读 NT cache 已记账成交量；cache 不可得或字段非法时返回 None."""
    nt_order: Any = None
    cache_failed = False
    try:
        nt_order = adapter.cache_order_status(coid)
    except Exception:
        logger.warning("[order_recovery] cache_order_status 读取失败，成交量按未知处理: %s", coid)
        cache_failed = True
    if cache_failed:
        return None
    if nt_order is None:
        return None
    raw = getattr(nt_order, "filled_qty", None)
    if raw is None:
        return None
    qty: int | None = None
    parse_failed = False
    if hasattr(raw, "as_double"):
        try:
            qty = int(float(raw.as_double()))
        except (TypeError, ValueError):
            logger.warning("[order_recovery] filled_qty 解析失败，按未知处理: %s", coid)
            parse_failed = True
    else:
        try:
            qty = int(float(raw))
        except (TypeError, ValueError):
            try:
                qty = int(float(str(raw)))
            except (TypeError, ValueError):
                logger.warning("[order_recovery] filled_qty 字符串解析失败，按未知处理: %s", coid)
                parse_failed = True
    if parse_failed:
        return None
    return qty


def _make_trade_id(value: str) -> Any:
    from nautilus_trader.model import TradeId

    # P3 加固 (独立审计 2026-08-13): NT TradeId 上限 36 字符, 超长/非 ASCII
    # 直接构造抛 ValueError → _replay_fills 捕获落失败分支, 但 _handle_order_found
    # 随后仍把记录记账为 FILLED 并清映射 → 该成交**永久不可重试** (静默丢失)。
    # 此处确定性哈希压缩至 ≤36 字符: 内容仍由原 value 决定, 幂等语义不变
    # (dedup_key 用的是压缩前的 recon_trade_id 字符串, 不受影响)。
    raw = str(value)
    if len(raw) <= 36 and raw.isascii():
        return TradeId(raw)
    import hashlib

    digest = hashlib.md5(raw.encode("utf-8", errors="replace"), usedforsecurity=False).hexdigest()
    return TradeId(f"REC-{digest[:32]}")


def _make_qty(adapter: RecoveryAdapter, qty: int) -> Any:
    # venue adapter 可注入 qty_builder；默认用 NT 原生 Quantity。
    builder = getattr(adapter, "qty_builder", None)
    if builder is not None:
        return builder(qty)
    from nautilus_trader.model import Quantity

    return Quantity.from_str(str(int(qty)))


def _make_price(adapter: RecoveryAdapter, px_str: str) -> Any:
    # venue adapter 可注入 price_builder（如按合约精度定长格式化）；默认 NT 原生 Price。
    builder = getattr(adapter, "price_builder", None)
    if builder is not None:
        return builder(px_str)
    from nautilus_trader.model import Price

    return Price.from_str(px_str)


def _cny_currency(adapter: RecoveryAdapter) -> Any:
    # venue adapter 可注入 currency；默认 CNY。
    cur = getattr(adapter, "currency", None)
    if cur is not None:
        return cur
    from nautilus_trader.model import Currency

    CNY = Currency.from_str("CNY")

    return CNY


def _make_commission(adapter: RecoveryAdapter, filled_qty: int, px: float) -> Any:
    # venue adapter 可覆写 commission_builder（估算口径/税由 venue 决定）；
    # 默认按 0.00025 估算，v 为 0.0 避免 NT 报错。
    builder = getattr(adapter, "commission_builder", None)
    if builder is not None:
        return builder(filled_qty, px)
    from nautilus_trader.model import Money

    return Money(_estimate_commission_value(filled_qty, px), _cny_currency(adapter))


def _estimate_commission_value(filled_qty: int, px: float) -> float:
    # 默认估算口径：金额 * 万分之 2.5，最低 5 元（不完全等于华鑫口径，仅兜底）。
    # 实盘 venue 必须注入 commission_builder 以对齐其柜台真实费率。
    # E-01 收敛 (2026-08-13): 费率常量委托 configs.commission 权威源, 禁止硬编码.
    from my_trader_pkg.configs.commission import DEFAULT_COMMISSION_RATE, DEFAULT_MIN_COMMISSION

    amount = filled_qty * px
    return max(amount * DEFAULT_COMMISSION_RATE, DEFAULT_MIN_COMMISSION)


def _maker_side() -> Any:
    from nautilus_trader.model import LiquiditySide

    return LiquiditySide.MAKER
