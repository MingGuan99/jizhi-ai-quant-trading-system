"""xttrader 回调实现 —— 从 xttrader_client 提取的 _XtQuantCallback 类.

本模块依赖 xttrader_client 中的 helper 函数 (re-export 位于 helper 定义之后,
import 时 helper 已就绪, 无循环问题).
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import math
import threading
import time
from typing import TYPE_CHECKING, Any, Callable, cast

from my_trader_pkg.execution.execution_client_mixin import ExecutionClientMixin

from my_trader_pkg.adapters.xtquant import (
    xt_stock_code_to_nt_exchange_iid as _xt_stock_code_to_nt_iid_str,
)
from my_trader_pkg.adapters.xtquant.xtdata_converter import (
    _format_with_precision,
    _str_decimal_precision,
)
from my_trader_pkg.adapters.xtquant.xttrader_client import (
    _XTTRADER_CALLBACK_BASE,
    _cny_currency,
    _external_strategy_id,
    _inc_metric,
    _recover_client_order_id,
    _XtFundSnapshot,
)
from my_trader_pkg.adapters.xtquant.xttrader_converter import (
    FINAL_STATES,
    ORDER_CANCEL_SUCCEEDED,
    ORDER_JUNK,
    ORDER_PART_CANCEL,
    ORDER_PART_SUCC,
    ORDER_PARTSUCC_CANCEL,
    ORDER_REPORTED,
    ORDER_REPORTED_CANCEL,
    ORDER_SUCCEEDED,
    ORDER_UNREPORTED,
    ORDER_WAIT_REPORTING,
    STOCK_BUY,
    STOCK_SELL,
)

if TYPE_CHECKING:
    from my_trader_pkg.adapters.xtquant.xttrader_client import XtQuantLiveExecClient

logger = logging.getLogger(__name__)

# DQ-XTA-11: 成交后资金主动刷新节流间隔 (秒) —— 只读查询, 与心跳共用资源.
_POST_TRADE_FUND_REFRESH_INTERVAL_SEC = 1.0  # pragma: no mutate


class NtAcceptBeforeFillFailed(RuntimeError):
    """H2 审计修复（2026-09-17）: 补 ``OrderAccepted`` 失败 ⇒ 拒绝 emit fill。

    `ensure_nt_order_accepted_before_fill` 返回 False 表示补 ``generate_order_accepted``
    失败 —— 此时 NT 订单仍停在 ``INITIALIZED``。NT 状态机禁止
    ``INITIALIZED → FILLED``：``ExecutionEngine._apply_event_to_order`` 捕获
    ``InvalidStateTrigger`` 后仅记 WARN、``return True`` 继续（无异常、不入 DLQ、
    不重试）⇒ **柜台真实成交在 NT 侧静默丢失**，持仓 / PnL 失真（共享适配层审计 H2）。

    故成交主路径不再无条件 emit，而是抛本异常交由 ``_on_trade_safe`` 走既有 DLQ 通道
    （``retry_fn`` 重放 ``__on_trade_safe``；指数退避 + ``max_retries`` 上限），
    使这种「无法入账」变成**可观测 + 可重试**的失败，而非静默丢失。

    继承 ``RuntimeError`` 是刻意的：``_on_trade_safe`` 以 ``except Exception`` 捕获并
    入 DLQ（见该函数体），本异常必须落在那条通道内，且不得被任何内部宽捕吞掉。
    """


def _observe_trade_clock_skew(trade: Any) -> None:
    """订单回报侧时钟偏移采样（BUG-J2-5, J 组二轮审计 2026-08-17）。

    clock_skew docstring 承诺「每条订单回报全采」，但全仓 observe 调用点只有
    tick_diff_suppressor 的 quote 采样（每 100 条一次）——订单回报侧从未采样。
    以柜台成交时间 traded_time（真机坐实为秒级 epoch int）×1e9 观测；
    缺失/非法值跳过，异常只 debug 留痕，绝不干扰成交处理主路径。
    """
    try:
        traded_time = getattr(trade, "traded_time", None)
        if not traded_time or traded_time <= 0:
            return
        from my_trader_pkg.common.clock_skew import tracker

        tracker.observe(int(traded_time) * 1_000_000_000, source="trade")
    except Exception:
        logger.debug("[clock_skew] trade 采样失败", exc_info=True)


def _trade_day_prefix(ts_event_ns: int) -> str:
    """去重键交易日前缀：引擎权威时钟 ``ts_event``(epoch ns) → CN 日历日期。

    时序审计修复 (2026-08-13): 旧实现用 ``str(traded_time)[:8]`` 且注释误判
    ``traded_time`` 为 ``"YYYYMMDDHHMMSS"`` 字符串 —— 真机坐实它是**秒级 int
    epoch 秒**（``docs/miniqmt-real-machine-verification.md``: ``traded_time=
    1786338111``），旧前缀实为「每 100 秒翻页」的垃圾值，且与
    ``xttrader_reconcile.query_counterparty_trades`` 的 epoch 秒语义分叉
    （同语义双实现）。改用引擎权威时钟 ``ts_event`` 经 ``CN_TZ`` 换算真实
    交易日；时钟缺失 / 非法（≤0 / 非数值 / 溢出）回退 CN 当前日期。
    """
    try:
        _sec = float(ts_event_ns) / 1_000_000_000.0
        if _sec > 0:
            from datetime import datetime as _dt

            from my_trader_pkg.common.tz_utils import CN_TZ

            return _dt.fromtimestamp(_sec, tz=CN_TZ).strftime("%Y%m%d")
    except (TypeError, ValueError, OverflowError, OSError):
        logger.debug("交易日前缀时刻非法按回退当日日期: %r", ts_event_ns, exc_info=True)
        pass
    try:
        from my_trader_pkg.common.tz_utils import now_cn

        return now_cn().strftime("%Y%m%d")
    except Exception:  # pragma: no cover - tz_utils 为稳定叶子模块, 极端环境兜底
        return ""


def _client_account_key(client: Any) -> str:
    """exec client 归属账户键：引擎装配登记的 owning_account_id 优先，回退柜台账号.

    统一四处取用（成交/资产/组合快照/自成交观测钩子），读口集中一处
    （code_debt_private_getattr 按文件棘轮）。

    private_getattr 清偿 (2026-11-14): 两处三参私有读改读客户端公有只读属性
    ``owning_account_id`` / ``broker_account_id``（实现仍读同一私有槽，兜底空串
    与旧三参 getattr 一致）—— 鸭子替身缺公有属性时同样落到空串。
    """
    return str(getattr(client, "owning_account_id", "") or getattr(client, "broker_account_id", ""))


def _disconnect_diag_text(tick_age: float, has_tick: bool) -> str:
    """断连告警初判文案（R10-C-7 + 24h 审计 F-C-05 清偿，2026-09-22）。

    ``get_last_tick_age_seconds`` 对「从未收到 tick」返回 0.0 —— 与「1 秒内刚
    收到」同值。修前 ``0.0 <= age < 60`` 分支把「行情链路从未就绪/已断」误报成
    「行情仍在更新 → 断的是交易通道」，把排障方向指错。``has_tick`` 区分两形态；
    ``tick_age < 0`` 表示采样失败（不可判定）。
    """
    if tick_age < 0.0:
        return "行情状态不可判定 → 请检查本机网络与 MiniQMT 进程"
    if not has_tick:
        return "尚未收到任何行情 tick → 行情链路本身未就绪或已断，请检查 MiniQMT 登录与行情订阅"
    if tick_age < 60.0:
        return "行情仍在更新 → 断的是交易通道，请检查 MiniQMT 登录与柜台账号状态"
    return f"行情同时停止约 {tick_age:.0f}s → 优先检查本机网络与 MiniQMT 进程"


class _XtQuantCallback(_XTTRADER_CALLBACK_BASE):  # type: ignore[misc, valid-type]
    """xttrader 回调 → 跨线程安全派发 → NT 事件生成"""

    def __init__(self, client: XtQuantLiveExecClient):
        super().__init__()
        self._client = client
        # DQ-XTA-11: 成交后资金刷新的节流时间戳 (monotonic 秒, 0.0=未刷新过).
        self._last_post_trade_fund_refresh: float = 0.0
        self._pending_terminal_orders: dict[str, Any] = {}
        self._booked_trade_qty: dict[str, int] = {}
        # 峰值负载审计 PL-5 (2026-09-28): 终态成交缺口的重复评估计数 ——
        # 缺口 + 无在途投递连续出现（>=2）时升级 critical 告警。
        self._terminal_gap_signals: dict[str, int] = {}
        self._pending_trade_deliveries: dict[
            str, tuple[Any, Any, Any, dict[str, Any], list[Callable[[], None]]]
        ] = {}
        # SDK 重连会新建回调，但客户端的成交去重表仍在；入账确认和未完成
        # 阶段必须一起延续，否则重放被去重后永远无法补齐终态或后置动作。
        try:
            previous = client._xt_callback
        except AttributeError:
            previous = None
        if isinstance(previous, _XtQuantCallback):
            self._pending_terminal_orders = previous._pending_terminal_orders
            self._booked_trade_qty = previous._booked_trade_qty
            self._terminal_gap_signals = previous._terminal_gap_signals
            self._pending_trade_deliveries = previous._pending_trade_deliveries

    def _defer(self, fn: Callable[..., Any], *args: Any) -> None:
        if self._client._shutting_down:
            _inc_metric("xttrader_defer_dropped", "shutting_down")
            logger.warning(
                "xttrader _defer 因引擎关闭丢弃回调(关键事件可能丢失): fn=%s",
                getattr(fn, "__name__", fn),
            )
            return
        loop = self._client._loop
        try:
            loop.call_soon_threadsafe(fn, *args)
        except RuntimeError:
            _inc_metric("xttrader_defer_dropped", "runtime_error")
            logger.warning(
                "xttrader _defer 因事件循环关闭丢弃回调(关键事件可能丢失): fn=%s",
                getattr(fn, "__name__", fn),
            )

    def _clamp_ts_event(self, kind: str, iid_str: str, ts_event: int) -> int:
        """P2-12 (2026-08-11): per-instrument 交易回调时间戳单调钳位.

        与行情侧 ts_event 钳位（TS-1）同语义：回绕帧不丢弃，仅把时间戳前钳到
        已发最大值，防 NT 聚合/状态机按非单调时间轴错位回填。表跨重连保留
        （新 session 首批 SDK 重放旧帧仍被钳住）。
        """
        table = (
            getattr(self._client, "_last_order_ts_by_iid", None)
            if kind == "order"
            else getattr(self._client, "_last_trade_ts_by_iid", None)
        )
        if not isinstance(table, dict):
            return ts_event
        try:
            ts = int(ts_event)
        except (TypeError, ValueError):
            return ts_event
        prev = table.get(iid_str, 0)
        if ts < prev:
            # P3-B5 (2026-08-11): 钳位可观测性 —— 计数 + 节流告警（对齐
            # 行情侧 TS-1 告警；每 100 次打 1 条，防 SDK 重放刷屏）.
            client = self._client
            _warn_count = int(getattr(client, "_ts_clamp_warn_count", 0) or 0) + 1
            client._ts_clamp_warn_count = _warn_count
            _inc_metric("xttrader_ts_clamp_total", kind)
            if _warn_count % 100 == 1:
                logger.warning(
                    "xttrader 交易回调时间戳回绕已钳位: kind=%s iid=%s ts=%s prev=%s (#%d)",
                    kind,
                    iid_str,
                    ts,
                    prev,
                    _warn_count,
                )
            return prev
        table[iid_str] = ts
        return ts

    def _release_algo_pending(self, coid: Any) -> None:
        """P2-17 (2026-08-11, T17 闭环): 终态回报 → algo 在途计数减 1."""
        client = self._client
        algo = getattr(client, "_pending_algo_by_coid", None)
        if not isinstance(algo, dict):
            return
        # 锁纪律 P3 (锁分析报告 2026-08-15, N-3): pop 纳入 _state_lock，
        # 与 _register_algo_pending 的锁内写入配对，消除跨线程无锁读写。
        try:
            with client.with_data_lock():
                entry = algo.pop(str(coid), None)
        except Exception:
            logger.debug("xttrader _release_algo_pending 失败 (non-fatal)", exc_info=True)
            return
        if entry is None:
            return
        symbol, side = entry
        pc = getattr(client, "_pending_count_by_key", None)
        if not isinstance(pc, dict):
            return
        key = (str(symbol), "submit-limit-HX", str(side).upper().strip())
        try:
            with client.with_data_lock():
                cur = pc.get(key, 0)
                if cur > 0:
                    pc[key] = cur - 1
        except Exception:
            logger.debug("xttrader _release_algo_pending 失败 (non-fatal)", exc_info=True)

    def _resolve_instrument_id(self, coid: str, stock_code: str | None) -> Any | None:
        """H-01 修复 (audit/#275): 优先从 NT cache 拿 instrument_id 保 venue 一致."""
        from nautilus_trader.model import InstrumentId

        try:
            cached = self._client._cache.order(coid)
        except Exception:
            cached = None
        if cached is not None:
            cached_iid = getattr(cached, "instrument_id", None)
            if cached_iid is not None:
                return cached_iid
        _iid_str = _xt_stock_code_to_nt_iid_str(stock_code or "")
        if not _iid_str:
            return None
        try:
            return InstrumentId.from_str(_iid_str)
        except Exception:
            return None

    def on_stock_order(self, order: Any) -> None:
        self._defer(self.apply_order, order)

    def apply_order(self, order: Any) -> None:
        """A-6 公开契约：订单回报入 NT（生产/恢复路径只调此接口）."""
        self._on_order_safe(order)

    def apply_trade(self, trade: Any) -> None:
        """A-6 公开契约：成交回报入 NT."""
        self._on_trade_safe(trade)

    def apply_asset(self, asset: Any) -> None:
        """A-6 公开契约：资金回报入 NT / PortfolioAccess."""
        self._on_asset_safe(asset)

    def apply_position(self, position: Any) -> None:
        """A-6 公开契约：持仓回报入 NT."""
        self._on_position_safe(position)

    def apply_order_error(self, order_error: Any) -> None:
        """DQ-1 公开契约：拒单回报入 NT（DLQ 重试入口）."""
        self._on_order_error_safe(order_error)

    def apply_cancel_error(self, cancel_error: Any) -> None:
        """DQ-1 公开契约：拒撤回报入 NT（DLQ 重试入口）."""
        self._on_cancel_error_safe(cancel_error)

    def _release_epg_reserve(self, coid: Any, iid: Any) -> None:
        """已入账终态统一释放数量与投资限制预占。"""
        if iid is None or coid is None:
            return
        for attr, method in (
            ("_engine_position_guard", "release"),
            ("_investment_restriction_validator", "release_pending_buy"),
        ):
            guard = getattr(self._client, attr, None)
            if guard is not None:
                try:
                    getattr(guard, method)(str(iid), coid.value)
                except Exception as error:
                    logger.debug("xtquant 终态 %s 释放失败: %s", attr, error)

    def _durable_bridge(self) -> Any:
        """G2：返回候选装配安装的耐久交付桥；未安装返回 None（现行 v1 行为不变）。

        只认 ``DurableDeliveryBridge`` 真身：测试桩/MagicMock 的自动属性会被
        误判为已安装桥，Mock 返回值在 ``STAGES.index(record.stage)`` 处抛
        ValueError 打穿 ``__on_trade``（F6F7 回归实证，独立审计 2026-10-27）。
        """
        candidate = None
        try:
            # 动态属性：仅由 execution/delivery_bridge 候选装配安装，客户端类不声明；
            # 以 Any 视角读取，AttributeError 语义与直接访问一致（由下方兜住）。
            candidate = cast(Any, self._client)._durable_delivery_bridge
        except AttributeError as error:  # 未安装属正常路径
            logger.debug("xtquant 未安装耐久交付桥: %s", error)
        if candidate is None:
            return None
        from my_trader_pkg.execution.delivery_bridge import DurableDeliveryBridge

        if not isinstance(candidate, DurableDeliveryBridge):
            logger.debug(
                "xtquant _durable_delivery_bridge 类型非法(%s)，视为未安装",
                type(candidate).__name__,
            )
            return None
        return candidate

    def _durable_record_trade(
        self,
        *,
        trade: Any,
        iid: Any,
        side: str,
        quantity: int,
        price: Any,
        commission: Any,
        nt_trade_id: str,
    ) -> Any:
        """G2：在放行 NT 输出前把成交事实写耐久账本（SPEC §6.2/§6.4）。

        返回 ``FactRecord``（成功登记）、``None``（未安装桥/快照字段非法，按现行
        路径继续由后续守卫处理）或 ``False``（已在上一次 run 交付 / 指纹冲突，
        本 run 必须停止该笔 NT 输出）。
        """
        bridge = self._durable_bridge()
        if bridge is None:
            return None
        from my_trader_pkg.engine.execution_delivery_repo import STAGES
        from my_trader_pkg.execution.delivery_bridge import (
            DurableDeliveryConflict,
            DurableDeliveryUnavailable,
            build_trade_snapshot,
        )

        client = self._client
        venue = getattr(client, "venue", None)
        venue_text = str(getattr(venue, "value", venue) or "XTQUANT")
        account_type = str(
            getattr(getattr(client, "account_type", None), "value", None)
            or getattr(client, "account_type", None)
            or "CASH"
        ).rsplit(".", 1)[-1]
        conflict_reason = ""
        record: Any = None
        try:
            snapshot = build_trade_snapshot(
                account_id=_client_account_key(client),
                account_type=account_type,
                venue=venue_text,
                instrument_id=str(iid),
                side=side,
                quantity=quantity,
                price=price,
                traded_time=getattr(trade, "traded_time", None),
                broker_order_id=getattr(trade, "order_sysid", None)
                or getattr(trade, "order_id", ""),
                broker_trade_id=getattr(trade, "traded_id", None) or getattr(trade, "trade_id", ""),
                fees=commission,
            )
            record = bridge.record_inbound(snapshot, nt_trade_id=nt_trade_id)
        except DurableDeliveryConflict as error:
            # 同身份异指纹：事实已隔离，必须停止该笔 NT 输出并降级，不覆盖已有事实。
            conflict_reason = str(error)
        except DurableDeliveryUnavailable:
            # 事实未耐久 → 不放行 NT 输出；抛给 _on_trade_safe 的既有 DLQ 重试通道。
            _inc_metric("xttrader_durable_delivery_unavailable_total")
            raise
        except (TypeError, ValueError) as error:
            # TypeError = 接线层类型缺陷（如费用对象未归一）；ValueError = 协议违约帧
            # （缺 traded_id / 非法 traded_time 等——下游守卫只告警不拒收）。
            # 两者都拿不到耐久事实，按模块承诺「事实未耐久绝不放行 NT 输出」一律
            # fail-closed 交 DLQ（独立审计 2026-10-27 P2-1：原先 ValueError 帧返回
            # None 后主流程照常 generate_order_filled，启用态绕过耐久登记）。
            _inc_metric("xttrader_durable_delivery_snapshot_invalid_total")
            bridge.mark_degraded(f"trade_snapshot_invalid:{type(error).__name__}:{error}")
            raise DurableDeliveryUnavailable(
                f"成交快照字段非法（{type(error).__name__}），禁止放行 NT 输出: {error}"
            ) from error
        if conflict_reason:
            bridge.mark_degraded(f"trade_fact_conflict:{conflict_reason}")
            logger.critical(
                "xtquant 成交事实指纹冲突，已隔离并停止该笔 NT 输出: %s", conflict_reason
            )
            _inc_metric("xttrader_durable_delivery_conflict_total")
            return False
        if record.duplicate and STAGES.index(record.stage) >= STAGES.index("NT_ENQUEUED"):
            # 跨重启重放：上一次 run 已输出过该事实，新 run 只走官方对账恢复，不重发 fill。
            logger.warning(
                "xtquant 成交事实已在上一次 run 交付（stage=%s trade_id=%s），本 run 不重发 fill",
                record.stage,
                record.trade_id,
            )
            _inc_metric("xttrader_durable_delivery_replayed_total")
            return False
        return record

    def _durable_mark_nt_enqueued(self, record: Any) -> None:
        """G2：NT 输出（generate_order_filled）之后推进 ``NT_ENQUEUED``。"""
        bridge = self._durable_bridge()
        if bridge is None or record is None:
            return
        try:
            bridge.mark_nt_enqueued(record.fact_key)
        except Exception as error:  # 已输出 NT 事件，进程内不可回滚；降级交由确认服务/对账补齐
            bridge.mark_degraded(f"mark_nt_enqueued_failed:{type(error).__name__}:{error}")
            _inc_metric("xttrader_durable_delivery_stage_failed_total", "NT_ENQUEUED")
            logger.critical(
                "xtquant 耐久交付阶段推进失败(NT_ENQUEUED): fact_key=%s err=%s",
                getattr(record, "fact_key", "?"),
                error,
            )

    def _durable_confirm_delivery(self, *, trade_id: Any, payload: dict[str, Any]) -> None:
        """G2：NT 订单确认 + 经济覆盖 + PositionFeed receipt 后推进耐久阶段。

        只在 ``_resume_trade_delivery`` 已通过 NT cache 核对与 PositionFeed 全阶段
        之后调用；失败只降级告警，不回滚已完成的 NT/业务副作用。
        """
        bridge = self._durable_bridge()
        if bridge is None:
            return
        fact_key = bridge.fact_key_for_nt_trade_id(str(trade_id))
        if not fact_key:
            logger.warning(
                "xtquant 耐久交付未找到成交事实映射（trade_id=%s），阶段推进跳过", trade_id
            )
            _inc_metric("xttrader_durable_delivery_fact_missing_total")
            return
        try:
            bridge.mark_nt_order_confirmed(fact_key)
            # v1 可用的经济覆盖证据：NT cache 订单已含该 TradeId（_resume 已核对）
            # 且 PositionFeed 全部参与者阶段完成；更强基线覆盖由启动确认服务补证。
            bridge.mark_economic_coverage_confirmed(fact_key)
            bridge.record_participant(
                fact_key,
                "position_feed",
                payload=json.dumps(
                    {
                        "delivery_key": payload.get("delivery_key"),
                        "quantity": payload.get("quantity"),
                        "price": str(payload.get("price")),
                        "commission": str(payload.get("commission")),
                    },
                    ensure_ascii=False,
                    default=str,
                    allow_nan=False,
                ),
            )
            bridge.mark_participants_confirmed(fact_key)
            bridge.advance_after_participants(fact_key)
        except Exception as error:
            bridge.mark_degraded(f"confirm_delivery_failed:{type(error).__name__}:{error}")
            _inc_metric("xttrader_durable_delivery_stage_failed_total", "CONFIRM")
            logger.critical("xtquant 耐久交付确认阶段失败: trade_id=%s err=%s", trade_id, error)

    def _durable_startup_report(self) -> dict[str, Any]:
        """G2：启动核对摘要（供 readiness/诊断读取；不重发 fill）。"""
        bridge = self._durable_bridge()
        if bridge is None:
            return {"ok": True, "installed": False}
        report = bridge.startup_report()
        report["installed"] = True
        return report

    def _resume_trade_delivery(self, key: str) -> None:
        """NT、Feed 与后置阶段全部完成后累计释放量；成功阶段不重复执行。"""
        pending = self._pending_trade_deliveries.get(key)
        if pending is None:
            return
        coid, iid, trade_id, payload, post_steps = pending
        order = self._client._cache.order(coid)
        trade_ids = getattr(order, "trade_ids", None)
        if not isinstance(trade_ids, (list, tuple, set)) or trade_id not in trade_ids:
            raise RuntimeError(f"NT 尚未确认成交入账: {coid}/{trade_id}")
        from my_trader_pkg.position.position_feed import get_position_feed

        if get_position_feed().emit_trade(**payload) is not True:
            raise RuntimeError(f"PositionFeed 成交阶段未全部完成: {coid}/{trade_id}")
        while post_steps:
            post_steps[0]()
            post_steps.pop(0)
        # G2：NT 订单确认 + 经济覆盖 + PositionFeed receipt → 耐久阶段收口。
        self._durable_confirm_delivery(trade_id=trade_id, payload=payload)
        del self._pending_trade_deliveries[key]
        coid_key = str(coid)
        self._booked_trade_qty[coid_key] = (
            self._booked_trade_qty.get(coid_key, 0) + payload["quantity"]
        )
        terminal = self._pending_terminal_orders.pop(coid_key, None)
        self._terminal_gap_signals.pop(coid_key, None)
        if terminal is not None:
            self._on_order_safe(terminal)

    def confirm_trade_delivery(self, coid: Any, expected_quantity: int) -> bool:
        """恢复链只认真实逐笔成交已完成 NT 与 Feed 两阶段的累计量。"""
        key = str(coid)
        return self._booked_trade_qty.get(key, 0) >= expected_quantity and not any(
            str(delivery[0]) == key for delivery in self._pending_trade_deliveries.values()
        )

    def has_unsettled_position(self, instrument_id: str) -> bool:
        """终态累计量或逐笔入账尚未完成时，该标的仓位不能支持新下单决策。"""
        if any(
            str(delivery[1]) == instrument_id
            for delivery in tuple(self._pending_trade_deliveries.values())
        ):
            return True
        for coid, order in tuple(self._pending_terminal_orders.items()):
            iid = self._resolve_instrument_id(coid, order.stock_code)
            if iid is None or str(iid) == instrument_id:
                return True
        return False

    def _update_persist(self, coid: Any, status: str, **kwargs: Any) -> None:
        """P0-B B4: 回报更新持久化状态 + 终态删除 + 解除 uncertain 登记.

        委托 client（XtQuantRecoveryMixin.update_persisted_status）；getattr 兜底
        兼容未跑完整 __init__ 的测试替身。异常不阻断 NT 事件热路径（只留 debug）。
        """
        fn = getattr(self._client, "update_persisted_status", None)
        if callable(fn):
            with contextlib.suppress(Exception):
                fn(coid, status=status, **kwargs)

    def _record_order_status_journal(self, coid: Any, iid: Any, status: str) -> None:
        """R2F-402（2026-08-17）：订单状态变更写入 order_status 表（web /journal/orders 消费）.

        修复前 record_order_status 生产零写入方——order_status 表恒空、
        `/journal/orders` API 恒空返回。side/order_qty 从 NT cache 尽力补全
        （cache miss 留默认）。失败 non-fatal（debug），不阻断 NT 事件热路径。
        """
        try:
            from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

            side = ""
            qty = 0.0
            try:
                _co = self._client._cache.order(coid)
            except Exception:
                _co = None
            if _co is not None:
                _s = str(getattr(_co, "side", "") or "").upper()
                if "SELL" in _s:
                    side = "SELL"
                elif "BUY" in _s:
                    side = "BUY"
                try:
                    qty = float(getattr(_co, "quantity", 0) or 0)
                except (TypeError, ValueError):
                    qty = 0.0
            get_daily_journal().record_order_status(
                order_id=str(coid),
                status=status,
                instrument_id=str(iid) if iid is not None else "",
                side=side,
                order_qty=qty,
            )
        except Exception:
            logger.debug("xttrader record_order_status 写入失败 (non-fatal)", exc_info=True)

    def _is_market_order_coid(self, coid: Any) -> bool:
        """BUG-XTC-103（XTC 一轮 / XTCS-005）：coid 对应订单是否市价单.

        xtquant 市价单 = 五档即时成交剩余撤销（MARKET_*_CONVERT_5_CANCEL），
        涨停封板等五档内无对手量场景必然「秒撤」——策略收到 OrderCanceled
        而非成交，且无法与我方主动撤单区分。本判定用于把这类终态在审计
        流/指标里显式归因（禁止静默）。cache miss / 异常一律 False（非市价
        口径处理，语义保守）。
        """
        try:
            cached = self._client._cache.order(coid)
            if cached is None:
                return False
            return str(getattr(cached, "order_type", "")).upper().endswith("MARKET")
        except Exception:
            return False

    def _on_order_safe(self, order: Any) -> None:
        try:
            self.__on_order_safe(order)
        except Exception:
            logger.critical(
                "xttrader _on_order_safe 异常（NT 事件已丢失）: order_id=%s status=%s",
                getattr(order, "order_id", "?"),
                getattr(order, "order_status", "?"),
                exc_info=True,
            )
            _inc_metric("xttrader_nt_event_lost", "order")
            try:
                from my_trader_pkg.adapters.common.event_dlq import get_event_dlq

                get_event_dlq().enqueue(
                    event_type="xttrader_on_order_error",
                    client_order_id=str(getattr(order, "order_id", "")),
                    payload={
                        "order_id": str(getattr(order, "order_id", "")),
                        "order_status": str(getattr(order, "order_status", "")),
                    },
                    error="xttrader _on_order_safe exception",
                    # XT-05 (2026-08-16): 携带重试闭包 —— worker 弹出后重放事件
                    # （缺省 None 时 dispatch 按 missing_retry_fn 直接丢弃，P1-8 闭环空转）
                    retry_fn=lambda: self.__on_order_safe(order),  # DQF-1 绑真实现层
                )
            except Exception:
                logger.exception("写入 xttrader _on_order_safe 异常事件到 DLQ 失败")

    def __on_order_safe(self, order: Any) -> Any:
        if self._client._shutting_down:
            return

        _inc_metric("xttrader_callback_total", "order")

        status = order.order_status
        ts_event = self._client._clock.timestamp_ns()  # pragma: no mutate

        coid = _recover_client_order_id(
            self._client, order.order_id, getattr(order, "order_remark", None)
        )
        if coid is None:
            # 入站边界审计 #4 (2026-08-16): 同 trade 侧, 仅打点 + debug。
            _inc_metric("xttrader_coid_unresolved_total", "order")
            self._client._log.debug(
                "xtquant on_stock_order coid 还原失败(非本通道/order_id=0): oid=%r",
                getattr(order, "order_id", None),
            )
            return
        # XA-G1-01 (适配层审计 20260915): 回调还原 coid 后回填 order_id 映射 ——
        # submit RPC 超时分支刻意不登记映射(结果未知), 但订单实际入册时 REPORTED
        # 回调是映射重建的唯一同时点机会(周期对账只回放终态不重建映射、重连才
        # 重建): 不回填则该活单本地撤单不可达直至重连/收盘。幂等: 已有映射不
        # 覆盖(正常流 submit 已登记, order_id 语义相同); 反查表 setdefault 同理。
        _oid_cb = getattr(order, "order_id", None)
        if (
            isinstance(_oid_cb, int)
            and _oid_cb > 0
            # 盲审 note5: 终态单无需撤单映射 —— 恢复流程 pop 过的终态映射
            # 不复加(断连前小量泄漏); 活单(含部成部撤残余腿)照常回填。
            and status not in FINAL_STATES
        ):
            # 启动早期/轻量测试替身可能尚未创建映射表；回填是可选的
            # 恢复增强，不能因此让订单回调进入 DLQ。
            _oid_map = getattr(self._client, "_order_id_map", None)
            if isinstance(_oid_map, dict) and coid not in _oid_map:
                _oid_map[coid] = _oid_cb
                _rc_map = getattr(self._client, "_oid_to_coid", None)
                if isinstance(_rc_map, dict):
                    _rc_map.setdefault(str(_oid_cb), coid)
                logger.info(
                    "xtquant 回调回填 order_id 映射: coid=%s oid=%s (撤单可达性恢复)",
                    coid,
                    _oid_cb,
                )
        iid = self._resolve_instrument_id(coid, order.stock_code)
        if iid is None:
            self._client._log_invalid_stock_code(
                "on_stock_order", getattr(order, "stock_code", None), None
            )
            return
        # P2-12 (2026-08-11): 订单回调时间戳单调钳位（对齐行情侧 ts 钳位语义）.
        ts_event = self._clamp_ts_event("order", str(iid), ts_event)
        if status in FINAL_STATES:
            confirmed = getattr(order, "traded_volume", None)
            if status == ORDER_SUCCEEDED:
                confirmed = getattr(order, "order_volume", confirmed)
            previous = self._pending_terminal_orders.get(str(coid))
            if previous is not None:
                previous_qty = getattr(previous, "traded_volume", None)
                if getattr(previous, "order_status", None) == ORDER_SUCCEEDED:
                    previous_qty = getattr(previous, "order_volume", previous_qty)
                # 旧终态不能降低已确认累计量，完整回报则可解除此前的未知量。
                if (
                    isinstance(previous_qty, int)
                    and not isinstance(previous_qty, bool)
                    and previous_qty >= 0
                    and (
                        not isinstance(confirmed, int)
                        or isinstance(confirmed, bool)
                        or confirmed < previous_qty
                    )
                ):
                    return
            # 未给出累计成交量的终态不能证明零成交；等完整回报/对账重放。
            if (
                not isinstance(confirmed, int)
                or isinstance(confirmed, bool)
                or confirmed < 0
                or self._booked_trade_qty.get(str(coid), 0) < confirmed
            ):
                self._pending_terminal_orders[str(coid)] = order
                logger.warning(
                    "xtquant 终态等待成交入账: coid=%s confirmed=%s booked=%s",
                    coid,
                    confirmed,
                    self._booked_trade_qty.get(str(coid), 0),
                )
                # 峰值负载审计 PL-5 (2026-09-28): 缺口 + 无在途投递的**重复**评估
                # 升级 critical —— 首次挂起是正常竞态（fill 晚于终态到达）；二次
                # 及以上仍缺口且没有任何待投递成交，说明缺口无法由等待闭合
                # （合成 trade_id 碰撞被去重吞帧 / 柜台与本地不一致）。楔死方向
                # 保守（订单不终态、EPG/IRV 预扣不释放），但修前仅 warning 静默
                # 等待，无人工介入永远不解除 —— F-T2-1 危险区的显式暴露面。
                _coid_key = str(coid)
                _booked_now = self._booked_trade_qty.get(_coid_key, 0)
                _gap = (
                    confirmed - _booked_now
                    if isinstance(confirmed, int) and not isinstance(confirmed, bool)
                    else None
                )
                _has_pending_delivery = any(
                    str(_d[0]) == _coid_key for _d in self._pending_trade_deliveries.values()
                )
                if _gap is not None and _gap > 0 and not _has_pending_delivery:
                    _signals = self._terminal_gap_signals.get(_coid_key, 0) + 1
                    self._terminal_gap_signals[_coid_key] = _signals
                    if _signals >= 2:
                        _inc_metric("xttrader_terminal_gap_persistent_total")
                        logger.critical(
                            "xtquant 终态成交缺口无法闭合: coid=%s confirmed=%s "
                            "booked=%s gap=%s 且无在途成交投递 (第 %d 次评估) — "
                            "疑似合成 trade_id 碰撞被去重吞帧或柜台/本地不一致，"
                            "须 EOD 对账核实并人工介入",
                            coid,
                            confirmed,
                            _booked_now,
                            _gap,
                            _signals,
                        )
                return
            self._pending_terminal_orders.pop(str(coid), None)
            self._terminal_gap_signals.pop(str(coid), None)
        # P2-17 (2026-08-11, T17 闭环): 终态回报 → algo 在途计数减 1.
        if status in FINAL_STATES:
            self._release_algo_pending(coid)
        void = self._client._resolve_venue_order_id(coid, order.order_sysid, order.order_id)
        strategy_id = self._client._lookup_strategy(coid) or _external_strategy_id()

        if status == ORDER_REPORTED:
            # P1 移植 (2026-08-11): 首回报 accepted → 弹出提交时间戳并打 RTT.
            # killers 套件以假父包按文件路径加载本模块, xttrader_client 顶部
            # 导入会失败 → call-time try/except 优雅降级（RTT 属观测路径 fail-soft）.
            try:
                from my_trader_pkg.adapters.xtquant.xttrader_client import (
                    _record_xtquant_order_rtt,
                )

                _record_xtquant_order_rtt(self._client, str(coid), ts_event)
            except ImportError:
                logger.debug("RTT 采样函数导入失败按跳过观测: coid=%r", coid, exc_info=True)
                pass
            self._client.generate_order_accepted(
                strategy_id=strategy_id,
                instrument_id=iid,
                client_order_id=coid,
                venue_order_id=void,
                ts_event=ts_event,
            )
            # P0-B B4: 已申报 → 持久化 ACCEPTED（非终态，upsert 更新）。
            self._update_persist(coid, "ACCEPTED", venue_order_id=str(void))
            self._record_order_status_journal(coid, iid, "ACCEPTED")
            self._client._log.debug(
                f"xttrader on_stock_order accepted: status={status} coid={coid} void={void}"
            )
            try:
                from my_trader_pkg.common.dyn_audit import (
                    CAT_ORDER,
                    SEV_INFO,
                    get_dyn_audit_emitter,
                )

                get_dyn_audit_emitter().emit(
                    category=CAT_ORDER,
                    event="ORDER_ACCEPTED",
                    severity=SEV_INFO,
                    payload={
                        "coid": str(coid),
                        "inst": str(iid),
                        "void": str(void),
                        "venue": "xtquant",
                    },
                )
            except Exception:
                logger.debug("ORDER_ACCEPTED 审计发射失败按跳过: coid=%r", coid, exc_info=True)
                pass
            _epg = getattr(self._client, "_engine_position_guard", None)
            if _epg is not None:
                try:
                    _epg.mark_order_active(str(iid), coid.value)
                except Exception as _epg_e:
                    logger.debug(
                        "xtquant accepted epg.mark_order_active 失败 (non-fatal): %s",
                        _epg_e,
                    )
        elif status in (ORDER_PART_SUCC, ORDER_SUCCEEDED):
            logger.debug(
                "xttrader on_stock_order status=%s coid=%s — "
                "fill 事件由 on_stock_trade 独占, 此处不重复发",
                status,
                coid,
            )
            if status == ORDER_SUCCEEDED:
                # P0-B B4: 全成交 → 持久化终态 FILLED（delete + 解除 uncertain）。
                self._update_persist(coid, "FILLED")
                self._record_order_status_journal(coid, iid, "FILLED")
                self._release_epg_reserve(coid, iid)
        elif status == ORDER_JUNK:
            # XA-G2-02 (适配层审计 20260915): 透传柜台 status_msg(官方字段表
            # xttrader.md:523 「委托状态描述, 如废单原因」) —— 旧实现只回显状态码,
            # 策略侧 OrderRejected.reason 与运维都拿不到废单根因(资金不足/价格
            # 异常/席位限制), 须登 QMT 终端人工核对; 对齐同文件
            # __on_order_error_safe 携带 error_msg 的既有口径。
            _status_msg = str(getattr(order, "status_msg", "") or "").strip()
            _junk_reason = (
                f"xttrader 废单 (status={status}): {_status_msg}"
                if _status_msg
                else f"xttrader 废单 (status={status})"
            )
            self._client.generate_order_rejected(
                strategy_id=strategy_id,
                instrument_id=iid,
                client_order_id=coid,
                reason=_junk_reason,
                ts_event=ts_event,
            )
            self._client._log.info(
                f"xttrader on_stock_order junk: status={status} coid={coid} void={void}"
            )
            try:
                from my_trader_pkg.common.dyn_audit import (
                    CAT_ORDER,
                    SEV_WARN,
                    get_dyn_audit_emitter,
                )

                get_dyn_audit_emitter().emit(
                    category=CAT_ORDER,
                    event="ORDER_REJECTED",
                    severity=SEV_WARN,
                    payload={
                        "coid": str(coid),
                        "inst": str(iid),
                        "reason": "junk_order",
                        "venue": "xtquant",
                    },
                )
            except Exception:
                logger.debug("ORDER_REJECTED 审计发射失败按跳过: coid=%r", coid, exc_info=True)
                pass
            # P0-B B4: 废单 → 终态 REJECTED（删持久化记录 + 解除 uncertain 登记）。
            self._update_persist(coid, "REJECTED")
            self._record_order_status_journal(coid, iid, "REJECTED")
            self._release_epg_reserve(coid, iid)
        elif status == ORDER_PART_CANCEL:
            logger.debug(
                "xttrader on_stock_order ORDER_PART_CANCEL coid=%s — "
                "部分成交后剩余撤销, 已成交部分由 on_stock_trade 推 fill",
                coid,
            )
            # P0-B B4: 剩余撤销 → 终态 CANCELED（删持久化记录 + 解除 uncertain 登记）。
            self._client.generate_order_canceled(
                strategy_id=strategy_id,
                instrument_id=iid,
                client_order_id=coid,
                venue_order_id=void,
                ts_event=ts_event,
            )
            # C-T-02 (prelive 2026-08-10): 部分成交后剩余撤销是终态，必须同步
            # 清崩溃恢复持久化记录（此前仅 ORDER_CANCEL_SUCCEEDED 分支清理，
            # ORDER_PART_CANCEL 分支遗漏 → broker_orders 记录残留）。
            self._update_persist(coid, "CANCELED")
            self._record_order_status_journal(coid, iid, "CANCELED_PARTIAL")
            self._release_epg_reserve(coid, iid)
            # XT-40 (2026-08-16): 部成部撤补 dyn_audit 事件 —— 对齐 JUNK
            # (ORDER_REJECTED) / CANCEL_SUCCEEDED (ORDER_CANCELLED) 分支口径，
            # 审计流水此前缺部分撤销记录。
            # BUG-XTC-103：市价单的部成部撤 = 五档部分成交后剩余撤销，同步归因。
            _mkt_part = self._is_market_order_coid(coid)
            if _mkt_part:
                _inc_metric("xttrader_market_residual_cancel_total")
            try:
                from my_trader_pkg.common.dyn_audit import (
                    CAT_ORDER,
                    SEV_INFO,
                    SEV_WARN,
                    get_dyn_audit_emitter,
                )

                get_dyn_audit_emitter().emit(
                    category=CAT_ORDER,
                    event="ORDER_PART_CANCELLED",
                    severity=SEV_WARN if _mkt_part else SEV_INFO,
                    payload={
                        "coid": str(coid),
                        "inst": str(iid),
                        "void": str(void),
                        "venue": "xtquant",
                        "kind": "market_residual_cancel" if _mkt_part else "requested",
                    },
                )
            except Exception as e:
                logger.debug("xtquant ORDER_PART_CANCELLED dyn_audit 发射失败 (non-fatal): %s", e)
        elif status == ORDER_CANCEL_SUCCEEDED:
            self._client.generate_order_canceled(
                strategy_id=strategy_id,
                instrument_id=iid,
                client_order_id=coid,
                venue_order_id=void,
                ts_event=ts_event,
            )
            # P0-B B4: 撤单成功 → 终态 CANCELED（删持久化记录 + 解除 uncertain 登记）。
            self._update_persist(coid, "CANCELED")
            self._record_order_status_journal(coid, iid, "CANCELED")
            # BUG-XTC-103（XTC 一轮 / XTCS-005）：市价单的撤单终态 = 五档即时成交
            # 剩余撤销（本通道市价类型恒为 CONVERT_5_CANCEL）——涨停封板秒撤时
            # 策略收到 canceled 而非成交，须在审计流/指标显式归因，防「已撤可
            # 重试」误判循环（打板策略核心卡点）。限价单撤单维持原 INFO 口径。
            _mkt_residual = self._is_market_order_coid(coid)
            if _mkt_residual:
                _inc_metric("xttrader_market_residual_cancel_total")
                self._client._log.info(
                    "xttrader 市价单剩余撤销(五档剩撤): coid=%s inst=%s — "
                    "五档内无对手量，市价单按剩余撤销终结；策略侧为 OrderCanceled",
                    coid,
                    iid,
                )
            self._client._log.debug(
                f"xttrader on_stock_order canceled: status={status} coid={coid} void={void}"
            )
            try:
                from my_trader_pkg.common.dyn_audit import (
                    CAT_ORDER,
                    SEV_INFO,
                    SEV_WARN,
                    get_dyn_audit_emitter,
                )

                get_dyn_audit_emitter().emit(
                    category=CAT_ORDER,
                    event="ORDER_CANCELLED",
                    severity=SEV_WARN if _mkt_residual else SEV_INFO,
                    payload={
                        "coid": str(coid),
                        "inst": str(iid),
                        "void": str(void),
                        "venue": "xtquant",
                        "kind": "market_residual_cancel" if _mkt_residual else "requested",
                    },
                )
            except Exception:
                logger.debug("ORDER_CANCELLED 审计发射失败按跳过: coid=%r", coid, exc_info=True)
                pass
            try:
                from my_trader_pkg.execution.execution_quality import get_execution_quality_monitor

                get_execution_quality_monitor().on_cancel(str(iid), reason="cancel_succeeded")
            except Exception:
                logger.debug("撤单质量观测上报失败按跳过: inst=%r", iid, exc_info=True)
                pass
            self._release_epg_reserve(coid, iid)
        elif status in (
            ORDER_UNREPORTED,
            ORDER_WAIT_REPORTING,
            ORDER_REPORTED_CANCEL,
            ORDER_PARTSUCC_CANCEL,
        ):
            if status == ORDER_REPORTED_CANCEL:
                logger.info(
                    "xttrader on_stock_order 撤单已报送 status=%s coid=%s — "
                    "等待终态 (CANCEL_SUCCEEDED / PARTIAL_CANCEL)",
                    status,
                    coid,
                )
            else:
                logger.debug(
                    "xttrader on_stock_order 中间过渡态 status=%s coid=%s — "
                    "等待终态 (REPORTED / SUCCEEDED / CANCEL_SUCCEEDED)",
                    status,
                    coid,
                )
        else:
            # 入站边界审计 #5 (2026-08-16): 未识别状态补打点观测
            # (修前仅 warn 零计数; reconcile/恢复路径同场景 raise + metric)。
            _inc_metric("xttrader_order_status_unknown_total")
            logger.warning(
                "xttrader on_stock_order 未识别订单状态 status=%s coid=%s — "
                "SDK 可能升级新增状态, 请检查 xttrader_converter",
                status,
                coid,
            )
            # 第八轮 C1b-5: 补审计留痕（旧实现仅 metric+warn, 审计面零留痕;
            # 未知状态不产 NT 事件, 与 reconcile 路径同 fail-closed 口径）。
            try:
                self._client._write_audit(
                    "xtquant_unknown_order_status",
                    {"status": status, "coid": str(coid)},
                    False,
                    f"SDK 未识别订单状态 {status}",
                )
            except Exception as _audit_e:
                # 审计失败不得中断回调链 (BLE001 在本文件未启用, noqa 属多余抑制,
                # 24h 审计补查清偿 quality-ratchet python_noqa 按文件天花板违规)。
                logger.debug("xtquant 未知状态审计写入失败: %s", _audit_e)

    def on_stock_trade(self, trade: Any) -> None:
        self._defer(self.apply_trade, trade)

    def _on_trade_safe(self, trade: Any) -> None:
        try:
            self.__on_trade_safe(trade)
        except Exception:
            logger.critical(
                "xttrader _on_trade_safe 异常（NT 事件已丢失）: order_id=%s",
                getattr(trade, "order_id", "?"),
                exc_info=True,
            )
            _inc_metric("xttrader_nt_event_lost", "trade")
            try:
                from my_trader_pkg.adapters.common.event_dlq import get_event_dlq

                get_event_dlq().enqueue(
                    event_type="xttrader_on_trade_error",
                    client_order_id=str(getattr(trade, "order_id", "")),
                    payload={
                        "order_id": str(getattr(trade, "order_id", "")),
                        "trade_id": str(getattr(trade, "traded_id", "")),
                    },
                    error="xttrader _on_trade_safe exception",
                    retry_fn=lambda: self.__on_trade_safe(trade),  # XT-05 + DQF-1 绑真实现层
                )
            except Exception:
                logger.exception("写入 xttrader _on_trade_safe 异常事件到 DLQ 失败")

    def __on_trade_safe(self, trade: Any) -> Any:
        if self._client._shutting_down:
            return

        _inc_metric("xttrader_callback_total", "trade")
        # BUG-J2-5 (J 组二轮审计 2026-08-17): 订单回报侧时钟偏移采样全采
        _observe_trade_clock_skew(trade)

        from ._nt_compat import OrderSide
        from nautilus_trader.model import Price, Quantity

        _b12_trade_vol = getattr(trade, "traded_volume", 0)
        _b12_trade_px = getattr(trade, "traded_price", 0.0)
        _b12_trade_stock = getattr(trade, "stock_code", "")
        # 终审修复 (2026-08-08 F6): dyn_audit ORDER_FILLED 与 execution_quality
        # emit 原位于去重闸之前 —— 心跳重连后 step2 补发当日全部成交 (设计内
        # 高频场景) 时, 已处理过的成交会重复计一笔 (审计流水失真/质量指标虚高).
        # 两块 emit 下移至 _processed_trade_ids 去重 return 之后, 与 NT fill 同闸.

        coid = _recover_client_order_id(
            self._client, trade.order_id, getattr(trade, "order_remark", None)
        )
        if coid is None:
            # 入站边界审计 #4 (2026-08-16): 补观测 —— 修前零痕迹 return,
            # 非本通道单/order_id=0 属高频合法路径, 仅打点 + debug 不打 warning
            # (对比 on_order_error/on_cancel_error 同场景有 warning+audit)。
            _inc_metric("xttrader_coid_unresolved_total", "trade")
            self._client._log.debug(
                "xtquant on_stock_trade coid 还原失败(非本通道/order_id=0): oid=%r",
                getattr(trade, "order_id", None),
            )
            return
        iid = self._resolve_instrument_id(coid, getattr(trade, "stock_code", ""))
        if iid is None:
            self._client._log_invalid_stock_code(
                "on_stock_trade", getattr(trade, "stock_code", None), None
            )
            return

        ts_event = self._client._clock.timestamp_ns()  # pragma: no mutate
        # P2-12 (2026-08-11): 成交回调时间戳单调钳位.
        ts_event = self._clamp_ts_event("trade", str(iid), ts_event)
        void = self._client._resolve_venue_order_id(
            coid, getattr(trade, "order_sysid", None), trade.order_id
        )
        trade_id = self._resolve_trade_id(trade)

        if not (
            getattr(trade, "traded_id", None) or getattr(trade, "trade_id", None)
        ) and not getattr(trade, "traded_time", None):
            _inc_metric("xttrader_fill_synth_id_both_missing_total")
            logger.error(
                "xtquant live 成交双缺 traded_id+traded_time (order_id=%s vol=%s px=%s coid=%s) — "
                "兜底 trade_id 退化为 (vol,px), 同订单等量等价多笔可能被 NT 去重漏记 (F-T2-1, 仓位少计)。"
                "已打点 xttrader_fill_synth_id_both_missing_total; 请以当日 EOD 柜台对账核实持仓。",
                getattr(trade, "order_id", None),
                getattr(trade, "traded_volume", None),
                getattr(trade, "traded_price", None),
                coid,
            )

        order_side = None  # pragma: no mutate
        ot = getattr(trade, "order_type", None)  # pragma: no mutate
        if ot == STOCK_BUY:
            order_side = OrderSide.BUY  # pragma: no mutate
        elif ot == STOCK_SELL:
            order_side = OrderSide.SELL  # pragma: no mutate

        traded_volume = getattr(trade, "traded_volume", 0)  # pragma: no mutate
        traded_price = getattr(trade, "traded_price", 0.0)  # pragma: no mutate

        # 入站边界审计 P1-1 (2026-08-16): 实时回调路径补 <=0/非 int 拒收 ——
        # reconcile 同型路径已有该守卫 (_build_fill_report), 此前负/零量成交会
        # 透传 generate_order_filled 与成交流水。
        # 口径说明 (审计跟进 F-003): 本守卫比 reconcile 的 int() 归一更严 ——
        # xttype 定义 traded_volume 为 int, float 即协议违约帧, fail-close 拒收
        # (打点 + EOD 对账兜底) 优于静默截断; 两条路径拒收集是 reconcile 的超集。
        if (
            isinstance(traded_volume, bool)
            or not isinstance(traded_volume, int)
            or traded_volume <= 0
        ):
            _inc_metric("xttrader_fill_invalid_volume_total")
            logger.warning(
                "xtquant on_stock_trade 非法成交量(非正 int) 拒收: coid=%s vol=%r, "
                "跳过 fill 与流水 (EOD 对账兜底核实)",
                coid,
                traded_volume,
            )
            return
        try:
            last_qty = Quantity.from_int(traded_volume)  # pragma: no mutate
        except Exception:
            last_qty = None  # pragma: no mutate
        # 入站边界审计 P2-2 (2026-08-16): 成交价补显式 finite/正值守卫 ——
        # 修前 NaN 靠 Price.from_str 异常兜底 (零指标), 负价未被排除。
        last_px = None
        try:
            _px_f = float(traded_price)
            if not isinstance(traded_price, bool) and math.isfinite(_px_f) and _px_f > 0:
                last_px = Price.from_str(
                    _format_with_precision(_px_f, _str_decimal_precision(_px_f))
                )
        except (TypeError, ValueError):
            last_px = None
        if last_px is None:
            _inc_metric("xttrader_fill_invalid_price_total")

        commission = self._extract_trade_commission(trade)
        if commission is None:
            # 费用最终性 P0（2026-10-27）：0.0 无法区分「确为零费」与「未填充」，
            # 仅计数 + 告警，不改变既有 Money(0) / fees="0" 值语义。
            _inc_metric("xttrader_trade_commission_zero_total")
            logger.warning(
                "柜台 commission 缺失或为 0：仅计数（UNVERIFIED 状态由账本/桥按真值来源标定）"
            )

        from ._nt_compat import LiquiditySide
        from ._nt_compat import OrderType as _OT

        cached_order = self._client._cache.order(coid)
        _strategy = (
            cached_order.strategy_id
            if cached_order is not None
            else (self._client._lookup_strategy(coid) or _external_strategy_id())
        )

        _seen_tids = getattr(self._client, "_processed_trade_ids", None)
        # 终审修复 (2026-08-08 F7): 去重键带交易日前缀 —— 柜台成交编号多为按日
        # 序号, 进程跨交易日不重启时 T+1 新成交编号与昨日登记键碰撞, 旧实现
        # 会把真实新成交当重复回报静默丢弃 (持仓/现金失真).
        # 时序审计修复 (2026-08-13): 交易日前缀改从引擎权威时钟 ts_event 推导
        # (见 _trade_day_prefix), 不再依赖 traded_time —— 真机坐实它是秒级 int
        # epoch 秒, 旧 ``str(traded_time)[:8]`` 产出垃圾前缀且与 reconcile 路径
        # epoch 秒语义分叉. 跨日重放旧成交被 NT 状态机自然拒绝, 不伤资金正确性.
        _tid_key = f"{_trade_day_prefix(ts_event)}:{trade_id}"
        if _tid_key in self._pending_trade_deliveries or (
            isinstance(_seen_tids, dict) and _tid_key in _seen_tids
        ):
            self._resume_trade_delivery(_tid_key)
            self._client._log.debug(
                f"xttrader on_stock_trade 跳过重复成交 (trade_id={_tid_key} coid={coid} 已处理)"
            )
            return
        # 终审修复 (2026-08-08 F6): 去重闸后 emit —— 每笔唯一成交只计一次.
        # 入站边界审计 #3 (2026-08-16): 两块 emit 进一步下移至 fill 守卫
        # (last_qty/last_px/_fill_side 全过) 之后 —— 修前被守卫拒收的成交
        # 仍会先记入审计/质量流水, 观测失真.
        _order_type = cached_order.order_type if cached_order is not None else _OT.LIMIT
        _fill_side = (
            order_side
            if order_side is not None
            else (cached_order.side if cached_order is not None else None)
        )

        from nautilus_trader.model import Money

        _quote_ccy = _cny_currency()
        _fill_commission = commission if commission is not None else Money(0, _quote_ccy)

        if last_qty is not None and last_px is not None:
            if _fill_side is None:
                logger.error(
                    "xttrader 成交方向无法判定(order_type 非 STOCK_BUY/SELL 且 cache miss), "
                    "跳过 fill 构造防 order_side=None→TypeError: coid=%s",
                    coid,
                )
                return
            # #3 (2026-08-16): fill 守卫全过才 emit 审计/质量事件.
            # 观测链 side 必须与 _fill_side 同源（order_type 未知时走 cache.side）。
            _obs_side = "BUY" if _fill_side == OrderSide.BUY else "SELL"
            # G2（SPEC §6.2/§6.4）：事实先耐久、再放行 NT 输出。未安装桥 → 返回 None，
            # 现行路径零变化；DB 不可用/指纹冲突 → 不 emit fill。
            _durable_record = self._durable_record_trade(
                trade=trade,
                iid=iid,
                side=_obs_side,
                quantity=int(traded_volume),
                price=traded_price,
                commission=_fill_commission,
                nt_trade_id=str(trade_id),
            )
            if _durable_record is False:
                return
            try:
                from my_trader_pkg.common.dyn_audit import (
                    CAT_ORDER,
                    SEV_INFO,
                    get_dyn_audit_emitter,
                )

                get_dyn_audit_emitter().emit(
                    category=CAT_ORDER,
                    event="ORDER_FILLED",
                    severity=SEV_INFO,
                    payload={
                        "order_id": str(getattr(trade, "order_id", "")),
                        "stock": _b12_trade_stock,
                        "vol": _b12_trade_vol,
                        "px": _b12_trade_px,
                        "venue": "xtquant",
                        "side": _obs_side,
                    },
                )
            except Exception as _audit_e:
                # 观测路径隔离: emit 失败不得影响成交主链路 (B110 消除, 留 debug 痕).
                self._client._log.debug("xtquant ORDER_FILLED 审计 emit 失败(非致命): %s", _audit_e)
            try:
                from my_trader_pkg.execution.execution_quality import get_execution_quality_monitor

                get_execution_quality_monitor().on_fill(
                    instrument_id=_b12_trade_stock,
                    side=_obs_side,
                    limit_price=0.0,
                    fill_price=float(_b12_trade_px or 0),
                    quantity=int(_b12_trade_vol or 0),
                )
            except Exception as _eq_e:
                self._client._log.debug("xtquant execution_quality on_fill 失败(非致命): %s", _eq_e)
            from my_trader_pkg.adapters.common.execution_shared import (
                ensure_nt_order_accepted_before_fill,
            )

            # H2 FIX (2026-09-17，共享适配层审计 H2 / P2 收口):
            # 返回值必须消费 —— False（补 ACCEPTED 失败）时 NT 订单仍停在 INITIALIZED，
            # 此时继续 generate_order_filled 会被 NT `ExecutionEngine._apply_event_to_order`
            # 的 InvalidStateTrigger 分支**静默吞掉**（仅 WARN、不入 DLQ、不重试）⇒
            # 柜台真实成交在 NT 侧丢失、持仓/PnL 失真。改为抛错，交由 `_on_trade_safe`
            # 的既有 DLQ 通道（retry_fn 重放本函数；指数退避 + max_retries 上限）：
            # 把「静默丢失」变成「可观测（critical 日志 + xttrader_nt_event_lost 计数）+ 可重试」。
            # 重放时若订单已 ACCEPTED，helper 直接返回 True，fill 正常入账。
            # 注意：Raise 点必须早于去重键登记（下方 `_seen_tids[...] = None`），
            # 否则重放会被去重闸挡掉、成交永久丢失。
            if not ensure_nt_order_accepted_before_fill(
                self._client,
                strategy_id=_strategy,
                instrument_id=iid,
                client_order_id=coid,
                venue_order_id=void,
                ts_event=ts_event,
            ):
                raise NtAcceptBeforeFillFailed(
                    "补 OrderAccepted 失败，拒绝 emit fill（NT 订单仍在 INITIALIZED，"
                    "直接 emit 会被 InvalidStateTrigger 静默吞掉）"
                )
            # MS-B-01：去重键阻止重复生成 NT fill；待完成记录保留 Feed 与后置阶段。
            # 重投只恢复尚未成功的阶段，实际入账确认不能被去重键替代。
            if isinstance(_seen_tids, dict):
                _seen_tids[_tid_key] = None
                _max = getattr(self._client, "_PROCESSED_TRADE_IDS_MAX", 100_000)
                if len(_seen_tids) > _max:
                    # 峰值负载审计 PL-4 (2026-09-28): 超容先清「非本交易日」键，
                    # 日内 FIFO 只作最后兜底 —— 旧实现盲弹最旧键，当日成交超
                    # 10 万笔后最老键被驱逐，SDK 重连补发当日全部成交（设计内
                    # 高频场景，见 2026-08-08 F6 注释）时被驱逐段绕过去重闸
                    # 重复入账（违反「同成交重放只计一次」不变量）。跨日键永不
                    # 可能再命中（补发仅限当日；跨日重放由 NT 终态拒绝兜底，
                    # 见 2026-08-13 注释），先清跨日键让当日容量独享整个上限。
                    _day_prefix = _tid_key.split(":", 1)[0] + ":"
                    _stale = [k for k in _seen_tids if not k.startswith(_day_prefix)]
                    for _k in _stale:
                        _seen_tids.pop(_k, None)
                    if _stale:
                        logger.info(
                            "xtquant 成交去重表按交易日清出旧日键 %d 条 (剩余 %d)",
                            len(_stale),
                            len(_seen_tids),
                        )
                    # 日内兜底：全为当日键仍超容（>10 万笔/日极端洪峰）才驱逐。
                    # 驱逐即危险区（当日补发可重复入账），warning + metric 显式
                    # 暴露，不再静默弹键。
                    while len(_seen_tids) > _max:
                        _seen_tids.pop(next(iter(_seen_tids)), None)
                        _inc_metric("xttrader_trade_dedup_intra_day_evict_total")
                        logger.warning(
                            "xtquant 成交去重表日内超容驱逐最老键 (size=%d max=%d)"
                            " — 当日重连补发该键将绕过去重闸，EOD 对账必须核实",
                            len(_seen_tids),
                            _max,
                        )
            from decimal import Decimal as _Decimal

            payload = dict(
                instrument_id=str(iid),
                side=_obs_side,
                quantity=int(traded_volume),
                price=_Decimal(str(traded_price)),
                commission=_Decimal(str(_fill_commission.as_double())),
                trade_id=str(trade_id),
                order_id=coid.value,
                strategy_id=str(self._client._lookup_strategy(coid) or "CONV"),
                timestamp_ns=ts_event,
                account_id=_client_account_key(self._client),
                delivery_key=f"{_client_account_key(self._client)}:{coid}:{_tid_key}",
            )
            self._pending_trade_deliveries[_tid_key] = (
                coid,
                iid,
                trade_id,
                payload,
                self._post_trade_steps(
                    coid,
                    trade_id,
                    last_qty,
                    payload,
                    _b12_trade_stock,
                    str(getattr(trade, "order_id", "")),
                ),
            )
            self._client.generate_order_filled(
                strategy_id=_strategy,
                instrument_id=iid,
                client_order_id=coid,
                venue_order_id=void,
                venue_position_id=None,
                trade_id=trade_id,
                order_side=_fill_side,
                order_type=_order_type,
                last_qty=last_qty,
                last_px=last_px,
                quote_currency=_quote_ccy,
                commission=_fill_commission,
                liquidity_side=LiquiditySide.NO_LIQUIDITY_SIDE,
                ts_event=ts_event,
            )
            # G2：NT 输已发生，推进耐久阶段；后续确认由 _resume_trade_delivery 完成。
            self._durable_mark_nt_enqueued(_durable_record)
            self._resume_trade_delivery(_tid_key)
        else:
            logger.warning(
                "xtquant on_stock_trade last_qty/last_px 解析失败 coid=%s, "
                "跳过 generate_order_filled (EOD 对账兜底核实)",
                coid,
            )
        self._client._log.debug(
            f"xttrader on_stock_trade filled: coid={coid} void={void} "
            f"trade_id={trade_id} qty={last_qty} px={last_px} commission={commission}"
        )

    def _post_trade_steps(
        self,
        coid: Any,
        trade_id: Any,
        last_qty: Any,
        payload: dict[str, Any],
        stock_code: str,
        venue_order_id: str,
    ) -> list[Callable[[], None]]:
        """沿现有逐笔恢复记录保存后置阶段；成功后移除，重试只执行剩余阶段。"""

        def algo() -> None:
            ExecutionClientMixin.notify_algo_on_fill_if_set(
                self._client, coid.value, last_qty, trade_id
            )

        def observe_self_trade() -> None:
            try:
                from my_trader_pkg.risk.self_trade_detector import get_self_trade_detector

                get_self_trade_detector().on_fill(**observation)
            except Exception as error:
                self._client._log.debug("xtquant self_trade on_fill 失败(非致命): %s", error)

        def observe_wash_trade() -> None:
            try:
                from my_trader_pkg.risk.self_trade_detector import get_wash_trading_detector

                get_wash_trading_detector().on_fill(**observation)
            except Exception as error:
                self._client._log.debug("xtquant wash_trading on_fill 失败(非致命): %s", error)

        def after_hours() -> None:
            from my_trader_pkg.execution.after_hours_trading import notify_after_hours_fill

            notify_after_hours_fill(
                payload["account_id"],
                venue_order_id or coid.value,
                stock_code,
                float(payload["quantity"]),
            )

        def journal() -> None:
            from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

            get_daily_journal().record_trade(
                instrument_id=payload["instrument_id"],
                side=payload["side"],
                price=float(payload["price"]),
                quantity=float(payload["quantity"]),
                commission=float(payload["commission"]),
                trade_id=str(trade_id),
                order_id=str(coid),
                ts_event=payload["timestamp_ns"],
            )

        observation = dict(
            account_id=payload["account_id"],
            instrument_id=stock_code,
            side=payload["side"],
            price=float(payload["price"]),
            quantity=payload["quantity"],
            ts=float(payload["timestamp_ns"]) / 1_000_000_000.0,
            order_id=venue_order_id,
        )
        return [
            algo,
            observe_self_trade,
            observe_wash_trade,
            after_hours,
            journal,
            self._maybe_refresh_funds_after_trade,
        ]

    def _maybe_refresh_funds_after_trade(self) -> None:
        """DQ-XTA-11: 成交后节流主动查询柜台资金 (fire-and-forget).

        2026-08-20 审计追修: 客户端内部状态直访 + AttributeError 守卫,
        不用三参私有 getattr (质量棘轮 private_getattr 只减不增)。
        """
        _now = time.monotonic()
        _prev: float
        try:
            _prev = self._last_post_trade_fund_refresh
        except AttributeError:
            _prev = 0.0
        if _now - _prev < _POST_TRADE_FUND_REFRESH_INTERVAL_SEC:
            return
        self._last_post_trade_fund_refresh = _now
        _client = self._client
        try:
            _loop = _client._loop
        except AttributeError:
            return
        if _loop is None or _loop.is_closed():
            return

        async def _refresh() -> None:
            import asyncio

            try:
                _trader = _client._xt_trader
                _pool = _client._xt_hb_pool
            except AttributeError:
                return
            if _trader is None or _pool is None:
                return
            try:
                from xtquant.xttype import StockAccount

                _acc = StockAccount(_client._account_id, "STOCK")
                _asset = await asyncio.wait_for(
                    _loop.run_in_executor(_pool, _trader.query_stock_asset, _acc),
                    timeout=5.0,
                )
                if _asset is not None:
                    try:
                        _cb = _client._xt_callback
                    except AttributeError:
                        _cb = None
                    if _cb is not None:
                        _cb.apply_asset(_asset)
            except Exception as _e:
                logger.debug("xtquant 成交后资金主动刷新失败 (non-fatal): %s", _e)

        import asyncio as _aio

        # 回调在 SDK 线程执行 (本线程无运行中事件循环), 必须跨线程投递;
        # ensure_future 在非循环线程会 RuntimeError (DQ-XTA-11 审计修复)。
        # DQ-XTA-11 追修 (24h 审计 2026-08-21): 检查与投递之间 loop 可能已
        # 关闭 (关停窗口 TOCTOU) —— run_coroutine_threadsafe 同步抛
        # RuntimeError 不得逃逸进 _on_trade_safe 制造假「NT 事件已丢失」
        # CRITICAL 与 DLQ 重投; fire-and-forget 自吞并关闭协程。
        _refresh_coro = _refresh()
        try:
            _aio.run_coroutine_threadsafe(_refresh_coro, _loop)
        except RuntimeError as _submit_e:
            _refresh_coro.close()
            logger.debug("xtquant 成交后资金刷新投递失败 (loop 关闭竞态, non-fatal): %s", _submit_e)

    @staticmethod
    def _resolve_trade_id(trade: Any) -> Any:
        """R3-5: 解析成交的 NT TradeId (确定性内容键).

        （第八轮 C1b-5: 删死形参 ts_event —— 内容键刻意不含时钟, 函数体从未引用。）
        """
        from nautilus_trader.model import TradeId

        raw = getattr(trade, "traded_id", None) or getattr(trade, "trade_id", None)
        if raw:
            raw_s = str(raw)
            if raw_s.isascii():
                return TradeId(raw_s)
            logger.warning("xtquant 成交编号含非 ASCII (%r) → 落确定性兜底键防进程 abort", raw)
        oid = getattr(trade, "order_id", None) or ""
        vol = getattr(trade, "traded_volume", 0) or 0
        px = getattr(trade, "traded_price", 0.0) or 0.0
        tt = getattr(trade, "traded_time", "") or ""
        logger.warning(
            "xtquant 成交缺 traded_id (order_id=%s vol=%s px=%s traded_time=%s) — 用确定性兜底 id, "
            "请 EOD 对账核实该笔成交",
            oid,
            vol,
            px,
            tt,
        )
        _digest = hashlib.md5(
            f"{vol}|{px}|{tt}".encode("utf-8", errors="replace"), usedforsecurity=False
        ).hexdigest()[:10]
        _candidate = f"XT-{oid}-{_digest}"
        if len(_candidate) > 36 or not _candidate.isascii():
            _fp = hashlib.md5(
                f"{oid}|{vol}|{px}|{tt}".encode("utf-8", errors="replace"), usedforsecurity=False
            ).hexdigest()[:16]
            _candidate = f"XT-{_fp}"
        return TradeId(_candidate)

    @staticmethod
    def _extract_trade_commission(trade: Any) -> Any:
        """L-07: 把 xttrader trade 对象中的费用字段汇总为单个 Money(CNY)."""
        try:
            from nautilus_trader.model import Currency, Money

            CNY = Currency.from_str("CNY")
        except ImportError:
            return None

        total = 0.0
        for field_name in (
            "commission",
            "charge",
            "fee",
            "transfer_fee",
            "stamp_tax",
            "stamp_duty",
            "tax",
        ):
            try:
                v = getattr(trade, field_name, 0.0) or 0.0
                total += float(v)
            except (TypeError, ValueError):
                logger.debug("费用字段转换失败按跳过该字段: %r", field_name, exc_info=True)
                continue
        if total <= 0:
            return None
        try:
            return Money(total, CNY)
        except Exception as e:
            logger.debug("xttrader commission 构造 Money 失败 (total=%s): %s", total, e)
            return None

    def on_stock_asset(self, asset: Any) -> None:
        self._defer(self.apply_asset, asset)

    def _on_asset_safe(self, asset: Any) -> None:
        try:
            self.__on_asset_safe(asset)
        except Exception:
            logger.critical(
                "xttrader _on_asset_safe 异常（NT 事件已丢失）: account_id=%s",
                getattr(asset, "account_id", "?"),
                exc_info=True,
            )
            _inc_metric("xttrader_nt_event_lost", "asset")
            try:
                from my_trader_pkg.adapters.common.event_dlq import get_event_dlq

                get_event_dlq().enqueue(
                    event_type="xttrader_on_asset_error",
                    client_order_id="",
                    payload={
                        "account_id": _client_account_key(self._client),
                        "cash": str(getattr(asset, "cash", "")),
                        # P1-21（2026-10-18，AUDIT-8586 裁决）：frozen_cash 为 None/缺失时
                        # 上报 ""。这是**观测口径改善**（旧路径 str(None)="None" 会把「缺失」
                        # 伪装成字符串真值），同时对「属性存在但为 None」构成**行为变化**
                        # （"None" → ""），已在 PR 风险表显式登记；其余 DLQ 字段
                        # （cash 仍 str(None)、范围外默认）不在本 PR 范围。
                        "frozen_cash": (
                            ""
                            if getattr(asset, "frozen_cash", None) is None
                            else str(asset.frozen_cash)
                        ),
                    },
                    error="xttrader _on_asset_safe exception",
                    retry_fn=lambda: self.__on_asset_safe(asset),  # XT-05 + DQF-1 绑真实现层
                )
            except Exception:
                logger.exception("写入 xttrader _on_asset_safe 异常事件到 DLQ 失败")

    def __on_asset_safe(self, asset: Any) -> Any:
        # DQF-1 (2026-08-17 #3523 复审追修): 自 _on_asset_safe 拆出真实现层，异常
        # 上抛交 safe 层兜底 / DLQ worker requeue，与 order/trade 双层模式对齐。
        if self._client._shutting_down:
            return

        _inc_metric("xttrader_callback_total", "asset")

        # 入站边界审计 P1-2 (2026-08-16): None 资产回调此前经 getattr 默认值
        # 静默构造成全 0 AccountBalance 推入 NT, 会覆盖真实余额。
        if asset is None:
            _inc_metric("xttrader_asset_invalid_total", "none_payload")
            logger.warning("xtquant on_stock_asset 收到 None 资产 — 拒收, 防静默零余额覆盖真实余额")
            return

        from nautilus_trader.model import Currency, Money

        # P1-21（2026-10-18）：假值默认收敛为「默认 None + ``or 0.0`` 显式兜底」，
        # 缺失/None → 0.0 与历史逐字节等价；资金字段 None 不穿透到 AccountBalance/NAV。
        cash = float(getattr(asset, "cash", 0.0) or 0.0)
        frozen = float(getattr(asset, "frozen_cash", None) or 0.0)
        market_value = float(getattr(asset, "market_value", None) or 0.0)
        total_asset = float(getattr(asset, "total_asset", None) or 0.0)
        # 入站边界审计 P2-7 (2026-08-16): 资金字段补 finite/非负守卫 ——
        # NaN 经 ``or 0.0`` 穿透 (NaN truthy), 负值未被排除, 均会污染
        # AccountBalance/NAV。
        _asset_fields = (cash, frozen, market_value, total_asset)
        if any(not math.isfinite(v) or v < 0 for v in _asset_fields):
            _inc_metric("xttrader_asset_invalid_total", "dirty_fields")
            logger.warning(
                "xtquant on_stock_asset 脏资金字段(非有限/负值) 拒收: "
                "cash=%r frozen=%r market_value=%r total_asset=%r",
                cash,
                frozen,
                market_value,
                total_asset,
            )
            return

        try:
            from my_trader_pkg.position.portfolio_access import PortfolioAccess

            _total = total_asset if total_asset > 0 else (cash + frozen + market_value)
            # BUG-XTA-103 (XTA round1 审计 2026-08-19): 推导值打点区分（60s 节流）——
            # total_asset<=0 属柜台字段异常，静默拼装会让 PA 槽把推导值当柜台直报真值。
            if total_asset <= 0:
                _now_mono = time.monotonic()
                if _now_mono - getattr(self._client, "_xta_derived_total_warn_ts", 0.0) >= 60.0:
                    cast(Any, self._client)._xta_derived_total_warn_ts = _now_mono
                    logger.warning(
                        "xtquant on_stock_asset total_asset 非正（%.2f），以 cash+frozen+mv=%.2f 推导总资产",
                        total_asset,
                        _total,
                    )
            _acct_key = _client_account_key(self._client)
            _snap = _XtFundSnapshot(
                available_fund=cash,
                frozen_fund=frozen,
                total_fund=_total,
                # DQ-XTA-1 前置 (2026-08-19 资金口径权威化): 时间戳一律纳秒 ——
                # 历史写秒 (time.time), 与 provider 纳秒 (wall_ns/time_ns) 单位漂移
                # (OBS-XTA-2), PA 拒旧比对须先归一。
                timestamp=time.time_ns(),
                account_id=_acct_key,
            )
            PortfolioAccess.get_instance().set_fund_balance(_snap, account_id=_acct_key)
        except Exception as _pa_e:
            logger.warning(
                "xtquant on_stock_asset 推 PortfolioAccess 失败 (dashboard 资金将为空): %s",
                _pa_e,
            )

        try:
            from nautilus_trader.model import AccountBalance

            _ccy = Currency.from_str("CNY")
            _balance = AccountBalance(
                total=Money(cash + frozen, _ccy),
                locked=Money(frozen, _ccy),
                free=Money(cash, _ccy),
            )
            self._client.generate_account_state(
                balances=[_balance],
                margins=[],
                reported=True,
                ts_event=self._client._clock.timestamp_ns(),
            )
        except Exception as e:
            self._client._log_invalid_stock_code("on_stock_asset", "<account_id redacted>", e)

    def on_stock_position(self, position: Any) -> None:
        self._defer(self.apply_position, position)

    def _on_position_safe(self, position: Any) -> None:
        try:
            self.__on_position_safe(position)
        except Exception:
            logger.critical(
                "xttrader _on_position_safe 异常（NT 事件已丢失）: stock_code=%s",
                getattr(position, "stock_code", "?"),
                exc_info=True,
            )
            _inc_metric("xttrader_nt_event_lost", "position")
            try:
                from my_trader_pkg.adapters.common.event_dlq import get_event_dlq

                get_event_dlq().enqueue(
                    event_type="xttrader_on_position_error",
                    client_order_id="",
                    payload={
                        "stock_code": str(getattr(position, "stock_code", "")),
                        "volume": str(getattr(position, "volume", "")),
                    },
                    error="xttrader _on_position_safe exception",
                    retry_fn=lambda: self.__on_position_safe(position),  # XT-05 + DQF-1 绑真实现层
                )
            except Exception:
                logger.exception("写入 xttrader _on_position_safe 异常事件到 DLQ 失败")

    def __on_position_safe(self, position: Any) -> Any:
        # DQF-1 (2026-08-17 #3523 复审追修): 自 _on_position_safe 拆出真实现层，异常
        # 上抛交 safe 层兜底 / DLQ worker requeue，与 order/trade 双层模式对齐。
        if self._client._shutting_down:
            return

        _inc_metric("xttrader_callback_total", "position")

        from nautilus_trader.model import InstrumentId

        try:
            stock_code = getattr(position, "stock_code", "")
            if not stock_code:
                # 入站边界审计 #10 (2026-08-16): 空 code 脏帧补打点观测
                # (修前零痕迹 return)。
                _inc_metric("xttrader_position_invalid_total", "empty_code")
                return
            iid_str = _xt_stock_code_to_nt_iid_str(stock_code)
            if not iid_str:
                return
            iid = InstrumentId.from_str(iid_str)
        except Exception as e:
            self._client._log_invalid_stock_code(
                "on_stock_position", getattr(position, "stock_code", None), e
            )
            return

        try:
            volume = int(getattr(position, "volume", 0) or 0)
        except (TypeError, ValueError):
            volume = 0
        # 入站边界审计 P1-3 (2026-08-16): 负持仓量此前透传 PA 快照
        # (策略底仓权威源被负仓污染); 对齐 reconcile D-4 口径拒收。
        if volume < 0:
            _inc_metric("xttrader_position_invalid_total", "negative_volume")
            logger.warning(
                "xtquant on_stock_position 负持仓量拒收 (对齐 reconcile D-4 口径): "
                "inst=%s volume=%s",
                stock_code,
                volume,
            )
            return
        try:
            can_use = int(getattr(position, "can_use_volume", None) or 0)
        except (TypeError, ValueError):
            can_use = 0
        try:
            avg_price = float(getattr(position, "avg_price", 0.0) or 0.0)
        except (TypeError, ValueError):
            avg_price = 0.0
        try:
            market_value = float(getattr(position, "market_value", None) or 0.0)
        except (TypeError, ValueError):
            market_value = 0.0
        if not math.isfinite(market_value):
            market_value = 0.0
        if not math.isfinite(avg_price):
            avg_price = 0.0

        try:
            from my_trader_pkg.position.portfolio_access import PortfolioAccess

            PortfolioAccess.get_instance().update_position_snapshot(
                str(iid),
                volume,
                market_value,
                avg_price,
                can_use=can_use if volume > 0 else 0,
            )
        except Exception as exc:
            logger.warning(
                "直销持仓写入 PortfolioAccess 失败 %s: %s",
                iid,
                exc,
            )

        logger.info(
            "xtquant position update: inst=%s volume=%s can_use=%s avg_price=%s market_value=%s",
            stock_code,
            volume,
            can_use,
            avg_price,
            market_value,
        )

        try:
            report = self._client._build_position_status_report(iid, position)
            if report is not None:
                # 静态视角：单条持仓报告发送入口在 NT 1.231 基类存在，rc7 类型面已无声明；
                # 以 Any 视角调用，运行期语义与直接调用逐字等价（缺失/异常仍由本 try 吞掉并 warning 留痕）。
                cast(Any, self._client)._handle_report(report)
        except Exception as e:
            logger.warning("发送 PositionStatusReport 失败: %s", e)

    def on_disconnected(self) -> None:
        """连接断开回调 (API 文档定义)."""
        _inc_metric("xttrader_callback_total", "disconnected")
        logger.critical("xttrader on_disconnected: MiniQMT 连接已断开, 关注 trader 重连状态")
        if vars(self._client).get("_shutting_down", True):
            return

        # N-2 修复 (2026-08-15 并发防护专项): 捕获回调时刻的 session 代际,
        # _defer 入 loop 执行时若代际已变更, 说明旧 session 的断开事件迟到到
        # 新 session(重连已完成), 丢弃不翻状态 —— 防新 session 被翻回
        # RECONNECTING 长期拒单。SDK stop 后回调投递语义未真机坐实, 本守卫
        # 只挡「可判定的迟到」, 其余误翻由心跳自愈兜底(见 _heartbeat_loop)。
        _disconnect_gen = getattr(self._client, "_rpc_generation", 0)

        def _mark_reconnecting() -> None:
            if getattr(self._client, "_rpc_generation", 0) != _disconnect_gen:
                logger.warning(
                    "xttrader 迟到 on_disconnected 丢弃(断连代际 %s != 当前 %s, 新 session 已接管)",
                    _disconnect_gen,
                    getattr(self._client, "_rpc_generation", 0),
                )
                return
            if getattr(self._client, "_trader_reconnect_state", None) == "CONNECTED":
                self._client._trader_reconnect_state = "RECONNECTING"
            self._client._log.error(
                "xttrader 连接断开 — 已置 RECONNECTING（Gate1 拒单），心跳将驱动重连"
            )

        self._defer(_mark_reconnecting)

        # R10-C-7（2026-09-22 第十轮复核）：断连补主动告警 + 分级初判 —— 此前只有
        # critical 日志（对照 on_account_status 有告警投递），客户盘中只看到「没反应」，
        # 自助排障无从下手。告警走 daemon 线程（同 on_account_status：send_alert 同步
        # 串行遍历渠道，不得阻塞 SDK 回调线程）；非「应有关注告警」时段不投递 ——
        # 2026-09-18 已实证 is_trading_day 判据造成 529 条收盘后误报，故用
        # is_alert_hours()（交易日 + 09:15-11:35 / 12:55-15:05）。
        try:
            from my_trader_pkg.market.trading_session import is_alert_hours

            _should_alert = bool(is_alert_hours())
        except Exception:
            logger.debug("断连告警时段判定失败，按不告警处理", exc_info=True)
            _should_alert = False

        def _fire_disconnect_alert() -> None:
            try:
                try:
                    from my_trader_pkg.adapters.xtquant.xtdata_client import (
                        get_last_tick_age_seconds,
                        has_received_tick,
                    )

                    tick_age = float(get_last_tick_age_seconds())
                    got_tick = bool(has_received_tick())
                except Exception:
                    tick_age = -1.0
                    got_tick = False
                diag = _disconnect_diag_text(tick_age, got_tick)
                from my_trader_pkg.adapters.alert_notifier import send_alert

                send_alert(
                    title="xtquant 交易通道断开",
                    message=(
                        f"MiniQMT 交易连接已断开，引擎已置 RECONNECTING（Gate1 拒单）。"
                        f"初判：{diag}。"
                    ),
                    level="critical",
                    category="xtquant_trader",
                )
            except Exception as _alert_e:
                logger.warning(f"xtquant 断连告警发送失败: {_alert_e}")

        if _should_alert:
            threading.Thread(
                target=_fire_disconnect_alert, name="xtq-disconnect-alert", daemon=True
            ).start()

    def on_account_status(self, status: Any) -> None:
        """账号状态推送回调 (API 文档定义)."""
        _inc_metric("xttrader_callback_total", "account_status")
        try:
            aid = getattr(status, "account_id", "?")
            st = getattr(status, "status", "?")
        except Exception:
            aid, st = "?", "?"
        if st == 0:  # ACCOUNT_STATUS_OK
            self._client._account_status_ok = True
            logger.info("xttrader 账号状态正常: account_id=%s status=%s", aid, st)
        else:
            # 柜台账户未登录在【非交易时段】属预期（MiniQMT 可连但柜台未登录）；
            # 仍联动 Gate1 拒单（fail-closed，不放松），但不刷 ERROR + critical 告警。
            #
            # 2026-09-18 缺陷修复：判据由 ``is_trading_day()``（**当天**是否交易日）
            # 改为 ``is_alert_hours()``（**当前时刻**是否应有关注告警的交易时段）。
            # ``is_trading_day()`` 对一天中任何时刻都返回 True —— 实证
            # ``is_trading_day(09-17 20:15) == True`` 且
            # ``is_trading_day(09-18 00:29) == True``，使收盘后/凌晨（柜台未登录
            # 属**预期**）被判异常，累计 **529 条 critical 误报**（全部落
            # alert_notifier_fallback.jsonl）。原注释"周日/节假日…属预期"
            # （2026-08-23 周日联调）只覆盖了"非交易日"，漏了"交易日但非交易时段"。
            in_alert_hours = True
            try:
                from my_trader_pkg.market.trading_session import is_alert_hours

                in_alert_hours = bool(is_alert_hours())
            except Exception:
                # 降级方向与旧实现一致：判不出时视为"需告警"（宁可多报不漏报）。
                in_alert_hours = True
            if in_alert_hours:
                logger.error("xttrader 账号状态异常: account_id=%s status=%s", aid, st)
            else:
                logger.warning(
                    "xttrader 账号状态异常（非交易时段，MiniQMT 可连但柜台账户未登录属预期）: "
                    "account_id=%s status=%s",
                    aid,
                    st,
                )
            # P2-13 (2026-08-11, T16 闭环): 异常状态联动门控 + 主动运维告警.
            self._client._account_status_ok = False
            if not in_alert_hours:
                return

            # XA-G2-01 (适配层审计 20260915): 告警必须离开 SDK 回调线程 ——
            # on_account_status 是唯一不经 _defer 整体跑在 SDK 回调派发线程上的
            # 业务回调; send_alert 同步串行遍历渠道(webhook 10s×N + SMTP 30s),
            # 阻塞期间 SDK 无法派发后续委托/成交/资金回报 —— 恰在系统降级、最需
            # 要事件及时性的窗口(本文件 :915 自成交检测同原则: 告警不得延迟
            # 交易主链路)。daemon 线程火忘, 事件频率低(账号状态翻转)无泄漏之虞。
            def _fire_account_alert() -> None:
                try:
                    from my_trader_pkg.adapters.alert_notifier import send_alert

                    send_alert(
                        title="xtquant 账号状态异常",
                        message=(
                            f"账户 {aid} 状态异常 (status={st})，已联动 Gate1 拒单"
                            f"（_is_trader_ready=False），请人工核实柜台账户状态."
                        ),
                        level="critical",
                        category="xtquant_trader",
                    )
                except Exception as _alert_e:
                    logger.warning(f"xtquant 账号状态异常告警发送失败: {_alert_e}")

            threading.Thread(
                target=_fire_account_alert, name="xtq-account-status-alert", daemon=True
            ).start()

    def on_order_error(self, order_error: Any) -> None:
        """下单失败推送回调 (API 文档定义)."""
        _inc_metric("xttrader_callback_total", "order_error")
        try:
            oid = getattr(order_error, "order_id", "?")
            eid = getattr(order_error, "error_id", "?")
            msg = getattr(order_error, "error_msg", "")
        except Exception:
            oid, eid, msg = "?", "?", ""
        logger.error("xttrader 下单失败: order_id=%s error_id=%s error_msg=%r", oid, eid, msg)
        self._defer(self._on_order_error_safe, order_error)

    def _on_order_error_safe(self, order_error: Any) -> None:
        try:
            self.__on_order_error_safe(order_error)
        except Exception:
            logger.critical(
                "xttrader _on_order_error_safe 异常（NT 拒单事件已丢失）: order_id=%s",
                getattr(order_error, "order_id", "?"),
                exc_info=True,
            )
            _inc_metric("xttrader_nt_event_lost", "order_error")
            try:
                from my_trader_pkg.adapters.common.event_dlq import get_event_dlq

                get_event_dlq().enqueue(
                    event_type="xttrader_on_order_error_rejected_lost",
                    client_order_id=str(getattr(order_error, "order_id", "")),
                    payload={
                        "order_id": str(getattr(order_error, "order_id", "")),
                        "error_id": str(getattr(order_error, "error_id", "")),
                    },
                    error="xttrader _on_order_error_safe exception",
                    # DQ-1 (SED 移交缺陷 2026-08-17): 补 DLQ 重试闭环 —— XT-05 同批
                    # 给 order/trade/asset/position 四路补了 retry_fn，拒单/拒撤两路
                    # 遗漏；兜底内 NT 事件生成失败即永久丢失（策略侧订单悬挂）。
                    retry_fn=lambda: self.__on_order_error_safe(order_error),  # DQF-1 绑真实现层
                )
            except Exception:
                logger.exception("写入 xttrader 拒单异常事件到 DLQ 失败")

    def __on_order_error_safe(self, order_error: Any) -> Any:
        """P1-3: 柜台异步拒单 → coid 还原 → OrderRejected + EPG 预扣释放."""
        if vars(self._client).get("_shutting_down", True):
            return
        oid_raw = getattr(order_error, "order_id", None)
        error_id = getattr(order_error, "error_id", "?")
        error_msg = getattr(order_error, "error_msg", "") or ""
        remark = getattr(order_error, "order_remark", None)
        ts_event = self._client._clock.timestamp_ns()

        coid = _recover_client_order_id(self._client, oid_raw, remark)
        if coid is None:
            logger.warning(
                "xttrader on_order_error 无法还原 coid (order_id=%r remark=%r) — "
                "拒单事件未入 NT, EPG 预扣靠 60s TTL 兜底, 请人工核对",
                oid_raw,
                remark,
            )
            with contextlib.suppress(Exception):
                self._client._write_audit(
                    "xtquant_order_error_unmatched",
                    {
                        "order_id": str(oid_raw),
                        "error_id": str(error_id),
                        "error_msg": str(error_msg),
                    },
                    False,
                    "on_order_error coid 还原失败",
                )
            return

        iid = self._resolve_instrument_id(coid, getattr(order_error, "stock_code", None))
        if iid is None:
            logger.warning(
                "xttrader on_order_error iid 解析失败 coid=%s — "
                "拒单事件未入 NT, EPG 预扣靠 60s TTL 兜底, 请人工核对",
                coid,
            )
            with contextlib.suppress(Exception):
                self._client._write_audit(
                    "xtquant_order_error_unmatched",
                    {
                        "coid": coid.value,
                        "order_id": str(oid_raw),
                        "error_id": str(error_id),
                        "error_msg": str(error_msg),
                        "stage": "iid_resolve",
                    },
                    False,
                    "on_order_error iid 解析失败",
                )
            # G5 r3: 柜台废单已是终态；iid 失败不能发 NT/EPG，但 algo 表只键 coid。
            self._release_algo_pending(coid)
            return

        strategy_id = self._client._lookup_strategy(coid) or _external_strategy_id()
        self._client.generate_order_rejected(
            strategy_id=strategy_id,
            instrument_id=iid,
            client_order_id=coid,
            reason=f"xttrader 柜台异步拒单 (error_id={error_id}): {error_msg}",
            ts_event=ts_event,
        )
        # C-T-03 (prelive 2026-08-10): 柜台异步拒单是权威终态，必须清崩溃恢复
        # 持久化记录（此前只发 NT OrderRejected + EPG 释放，broker_orders 残留）。
        self._update_persist(coid, "REJECTED")
        with contextlib.suppress(Exception):
            self._client._write_audit(
                "xtquant_order_error_rejected",
                {
                    "coid": coid.value,
                    "inst": str(iid),
                    "order_id": str(oid_raw),
                    "error_id": str(error_id),
                    "error_msg": str(error_msg),
                },
                False,
                f"柜台异步拒单 error_id={error_id}",
            )
        self._release_epg_reserve(coid, iid)
        # G5 r2: 异步拒单是权威终态，须与 __on_order_safe(FINAL_STATES)
        # 一样释放 algo 在途节流；否则便捷单被拒后计数泄漏，同标的同向后续单假节流。
        # 与 on_stock_order 双到时 pop 空表 + cur>0 守卫，不会把计数打成负数。
        self._release_algo_pending(coid)

    def on_cancel_error(self, cancel_error: Any) -> None:
        """撤单失败推送回调 (API 文档定义).

        P1-1 修复 (资金安全, 2026-07-26): 旧实现只 logger.error → 策略发起撤单后
        收不到任何终态/拒绝事件, 撤单永久悬挂. 现照 ``on_order_error`` (P1-3)
        同形态: 经 _defer 切事件循环, 还原 coid 后发 NT 标准
        generate_order_cancel_rejected; 还原不出走审计告警安全分支, 不静默吞.
        """
        _inc_metric("xttrader_callback_total", "cancel_error")
        try:
            oid = getattr(cancel_error, "order_id", "?")
            eid = getattr(cancel_error, "error_id", "?")
            msg = getattr(cancel_error, "error_msg", "")
        except Exception:
            oid, eid, msg = "?", "?", ""
        logger.error("xttrader 撤单失败: order_id=%s error_id=%s error_msg=%r", oid, eid, msg)
        self._defer(self._on_cancel_error_safe, cancel_error)

    def _on_cancel_error_safe(self, cancel_error: Any) -> None:
        try:
            self.__on_cancel_error_safe(cancel_error)
        except Exception:
            logger.critical(
                "xttrader _on_cancel_error_safe 异常（NT 拒撤事件已丢失）: order_id=%s",
                getattr(cancel_error, "order_id", "?"),
                exc_info=True,
            )
            _inc_metric("xttrader_nt_event_lost", "cancel_error")
            try:
                from my_trader_pkg.adapters.common.event_dlq import get_event_dlq

                get_event_dlq().enqueue(
                    event_type="xttrader_on_cancel_error_rejected_lost",
                    client_order_id=str(getattr(cancel_error, "order_id", "")),
                    payload={
                        "order_id": str(getattr(cancel_error, "order_id", "")),
                        "error_id": str(getattr(cancel_error, "error_id", "")),
                    },
                    error="xttrader _on_cancel_error_safe exception",
                    # DQ-1 (SED 移交缺陷 2026-08-17): 拒撤侧同拒单侧，补 DLQ 重试闭环。
                    retry_fn=lambda: self.__on_cancel_error_safe(cancel_error),  # DQF-1 绑真实现层
                )
            except Exception:
                logger.exception("写入 xttrader 拒撤异常事件到 DLQ 失败")

    def __on_cancel_error_safe(self, cancel_error: Any) -> Any:
        """P1-1: 柜台拒撤 → coid 还原 → OrderCancelRejected (订单在 NT 保持 open).

        与 ``__on_order_error_safe`` 同口径; 但与拒单不同, 拒撤时订单仍活跃,
        **绝不释放 EPG 预扣** (订单可能继续成交).
        """
        if getattr(self._client, "_shutting_down", True):
            return
        oid_raw = getattr(cancel_error, "order_id", None)
        error_id = getattr(cancel_error, "error_id", "?")
        error_msg = str(getattr(cancel_error, "error_msg", "") or "")
        remark = getattr(cancel_error, "order_remark", None)
        ts_event = self._client._clock.timestamp_ns()

        coid = _recover_client_order_id(self._client, oid_raw, remark)
        if coid is None:
            # 安全分支: 非本通道/order_id=0 → 无法还原 coid, 审计告警不抛
            logger.warning(
                "xttrader on_cancel_error 无法还原 coid (order_id=%r remark=%r) — "
                "拒撤事件未入 NT, 撤单状态请人工核对",
                oid_raw,
                remark,
            )
            with contextlib.suppress(Exception):
                self._client._write_audit(
                    "xtquant_cancel_error_unmatched",
                    {
                        "order_id": str(oid_raw),
                        "error_id": str(error_id),
                        "error_msg": str(error_msg),
                    },
                    False,
                    "on_cancel_error coid 还原失败",
                )
            _inc_metric("xttrader_order_cancel_total", "callback_unresolved")
            return

        # XtOrderError 无 stock_code 字段 (xttype.py:199) —— iid 只能靠 NT cache 命中.
        iid = self._resolve_instrument_id(coid, getattr(cancel_error, "stock_code", None))
        if iid is None:
            # 安全分支: iid 解析失败无法构造 NT 事件 —— 审计告警不静默.
            logger.warning(
                "xttrader on_cancel_error iid 解析失败 coid=%s — "
                "拒撤事件未入 NT, 撤单状态请人工核对",
                coid,
            )
            with contextlib.suppress(Exception):
                self._client._write_audit(
                    "xtquant_cancel_error_unmatched",
                    {
                        "coid": coid.value,
                        "order_id": str(oid_raw),
                        "error_id": str(error_id),
                        "error_msg": str(error_msg),
                        "stage": "iid_resolve",
                    },
                    False,
                    "on_cancel_error iid 解析失败",
                )
            _inc_metric("xttrader_order_cancel_total", "callback_unresolved")
            return

        # 便捷接口/未知单 (cache miss) 用 EXTERNAL 回退, 对齐拒单分支.
        strategy_id = self._client._lookup_strategy(coid) or _external_strategy_id()
        void = self._client._resolve_venue_order_id(coid, None, oid_raw)
        self._client.generate_order_cancel_rejected(
            strategy_id=strategy_id,
            instrument_id=iid,
            client_order_id=coid,
            venue_order_id=void,
            reason=f"xttrader 柜台拒撤 (error_id={error_id}): {error_msg}",
            ts_event=ts_event,
        )
        # M-10: 柜台拒撤留痕 (与 _cancel_order 同步拒撤同一审计 key).
        with contextlib.suppress(Exception):
            self._client._write_audit(
                "xtquant_cancel_order_failed",
                {
                    "coid": coid.value,
                    "order_id": str(oid_raw),
                    "error_id": str(error_id),
                    "error_msg": str(error_msg),
                },
                False,
                f"柜台拒撤 error_id={error_id}",
            )
        _inc_metric("xttrader_order_cancel_total", "callback_rejected")
