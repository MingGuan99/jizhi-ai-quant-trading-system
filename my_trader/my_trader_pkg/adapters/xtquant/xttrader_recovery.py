"""xtquant 崩溃恢复 + 不确定单 mixin（P0-B B3/B4/B5，2026-08-09）.

本模块是 ``XtQuantLiveExecClient`` 的一个 Mixin，职责收敛为三块：

1. **B3 提交前持久化 + 超时登记 uncertain**：``_persist_xt_order_snapshot``
   在 ``order_stock`` 发送前把订单快照写入 ``BrokerOrderRepo``（崩溃重启后
   可从本地恢复未决订单）；下单 RPC 超时（结果未知）经
   ``_register_xtquant_uncertain`` 登记 ``UncertainRegistry``，不再直接拒单了事。
2. **B4 回报更新持久化 + 终态删除 + uncertain 解除**：回调
   ``apply_order/apply_trade`` 内更新持久化状态；终态（FILLED/CANCELED/
   REJECTED）调 ``BrokerOrderRepo.delete``；权威回报解除 uncertain 登记。
3. **B5 崩溃恢复接入生命周期 + check_inst_gate**：``_connect`` 登录成功后调
   通用 ``common.order_recovery.recover_after_restart``（本类即
   ``RecoveryAdapter``）；新单提交前同标的 uncertain 拒单门控。

不确定单四方法（登记/解除/TTL 逐出/同标的门控）自 2026-10-26 起内聚在
:mod:`my_trader_pkg.adapters.xtquant.xttrader_uncertain`（python_large_files
棘轮清偿拆分），本类经 ``XtQuantUncertainMixin`` 继承保持方法面不变。

设计原则（对齐 ``common/order_recovery.py``）：
- **华鑫行为零 diff**：本模块只服务 XTQUANT 新 venue，不改华鑫。
- **fail-closed**：柜台查询失败/不确定绝不据未决订单做终态判定（P0-002）。
- **幂等**：所有持久化以 ``client_order_id`` 为主键（upsert），补发事件以 coid
  为幂等键，重复调用不重复生成。
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import threading
from typing import TYPE_CHECKING, Any, cast

# 持久化状态终点（R2F-102, 2026-08-17）：收敛到 common.order_recovery 权威
# 常量。order_recovery 其余符号保持函数内局部导入 —— 延迟绑定是本仓
# monkeypatch 接缝约定（模块级 from-import 会使源模块补丁失效, 扩展回归
# 实证 6 红）, 勿提升；BrokerOrderRepo 以类对象为补丁面, 模块级单源导入
# 不破接缝且去重五处局部导入（python_large_files 棘轮清偿）。
from my_trader_pkg.common.order_recovery import TERMINAL_PERSIST_STATES as _TERMINAL_PERSIST
from my_trader_pkg.engine.persistence import BrokerOrderRepo

# 不确定单登记子域（python_large_files 棘轮清偿拆分, 2026-10-26）：行为内聚
# 迁至 xttrader_uncertain.py，本类经继承保持同名方法面（契约零变化）。
from .xttrader_uncertain import XtQuantUncertainMixin

if TYPE_CHECKING:
    from my_trader_pkg.common.order_recovery import RecoveryResult

# OR-06 (2026-09-06): StockAccount 无 SDK 桩曾收敛到 xttrader_types 单源;
# RD-021 (#6062, 2026-09-22) F401 清理发现本模块**从不构造** StockAccount
# （全历史 ``StockAccount(`` 零命中），该单源 import 属死 import, 已删除。
# 后续若需构造, 一律重新从 ``.xttrader_types`` 单源导入（相对/绝对形态皆可）——
# 禁止在模块内自建同构桩（OR-06 不变式, 见
# tests/audit_regression/test_audit_20260802_xtquant_stockaccount_stub.py）。

logger = logging.getLogger("hx.xtquant.recovery")


class XtQuantRecoveryMixin(XtQuantUncertainMixin):
    """xtquant 崩溃恢复 + 不确定单 mixin（作为 ``RecoveryAdapter`` 使用）.

    不确定单四方法内聚在 ``xttrader_uncertain.py``（python_large_files 棘轮
    清偿拆分, 2026-10-26）, 本类经继承保持同名方法面, 宿主与测试桩契约零变化。
    """

    venue: str = "XTQUANT"

    # 宿主 client（XtQuantLiveExecClient）接口 —— 本 mixin 仅在混入宿主后使用，
    # 以下声明仅供 mypy 静态检查，实现由宿主提供，不在此重复定义。
    _write_audit: Any
    _cache: Any
    _order_id_map: dict
    _coid_to_void: dict
    _oid_to_coid: dict
    _uncertain_orders: Any
    _recovery_processed_fills: dict[tuple[str, str], int]
    _recovery_metrics: dict[str, int]
    # 生命周期在连接时绑定callback；未连接态明确为None，恢复协议不动态猜成员。
    _xt_callback: Any = None

    def _emit_nt_order_event(
        self,
        method_name: str,
        *,
        client_order_id: Any,
        legacy_kwargs: dict[str, Any],
        v2_kwargs: dict[str, Any],
    ) -> None:
        """按 NT 版本把订单事件交给官方生成器。

        rc7 的生成器接收 cache 中的订单对象；旧适配层调用方仍传 coid/策略/
        instrument 字段。这里集中做一次兼容桥接，避免每个成交/终态回报路径
        各自重造事件构造逻辑。rc7 下找不到订单直接失败，交由上层 DLQ/恢复处理，
        不把真实回报静默吞掉。
        """
        from my_trader_pkg.adapters.xtquant.xttrader_client import _LiveExecutionClient as _lec

        method = getattr(_lec, method_name)
        params = inspect.signature(method).parameters
        if "order" in params:
            order = self._cache.order(client_order_id)
            if order is None:
                raise RuntimeError(f"rc7 {method_name} 缺少 cache 订单: {client_order_id}")
            method(self, order=order, **v2_kwargs)
            return
        method(self, **legacy_kwargs)

    # P0 修复 (独立审计 2026-08-13): 以下四个 *_event 方法此前是 ``...`` 空桩 ——
    # 本 mixin 在 MRO 中先于 ``_LiveExecutionClient``, 且其同名 shim
    # (generate_order_accepted 等) 遮蔽 NT 基类实现 → 生产里**所有**
    # ``client.generate_order_*`` 调用 (实盘 on_stock_order/on_stock_trade 回报、
    # 柜台拒单/拒撤回调、崩溃恢复补发) 全部静默丢弃, NT 事件从未发射。
    # 测试全绿是因为测试宿主 (_Stub) 自实现 *_event 方法, 生产宿主从未实现。
    # 现委托 NT 基类同名方法真实发射; call-time 导入防循环 (本模块被
    # xttrader_client 顶部导入, 彼时 _LiveExecutionClient 尚未绑定)。
    def generate_order_accepted_event(
        self,
        *,
        strategy_id: Any,
        instrument_id: Any,
        client_order_id: Any,
        venue_order_id: Any,
        ts_event: int,
    ) -> None:
        self._emit_nt_order_event(
            "generate_order_accepted",
            client_order_id=client_order_id,
            legacy_kwargs={
                "strategy_id": strategy_id,
                "instrument_id": instrument_id,
                "client_order_id": client_order_id,
                "venue_order_id": venue_order_id,
                "ts_event": ts_event,
            },
            v2_kwargs={"venue_order_id": venue_order_id, "ts_event": ts_event},
        )

    def generate_order_canceled_event(
        self,
        *,
        strategy_id: Any,
        instrument_id: Any,
        client_order_id: Any,
        venue_order_id: Any,
        ts_event: int,
    ) -> None:
        self._emit_nt_order_event(
            "generate_order_canceled",
            client_order_id=client_order_id,
            legacy_kwargs={
                "strategy_id": strategy_id,
                "instrument_id": instrument_id,
                "client_order_id": client_order_id,
                "venue_order_id": venue_order_id,
                "ts_event": ts_event,
            },
            v2_kwargs={"venue_order_id": venue_order_id, "ts_event": ts_event},
        )

    def generate_order_rejected_event(
        self,
        *,
        strategy_id: Any,
        instrument_id: Any,
        client_order_id: Any,
        reason: Any,
        ts_event: int,
    ) -> None:
        self._emit_nt_order_event(
            "generate_order_rejected",
            client_order_id=client_order_id,
            legacy_kwargs={
                "strategy_id": strategy_id,
                "instrument_id": instrument_id,
                "client_order_id": client_order_id,
                "reason": reason,
                "ts_event": ts_event,
            },
            v2_kwargs={"reason": str(reason), "ts_event": ts_event, "due_post_only": False},
        )

    def generate_order_filled_event(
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
    ) -> None:
        self._emit_nt_order_event(
            "generate_order_filled",
            client_order_id=client_order_id,
            legacy_kwargs={
                "strategy_id": strategy_id,
                "instrument_id": instrument_id,
                "client_order_id": client_order_id,
                "venue_order_id": venue_order_id,
                "venue_position_id": venue_position_id,
                "trade_id": trade_id,
                "order_side": order_side,
                "order_type": order_type,
                "last_qty": last_qty,
                "last_px": last_px,
                "quote_currency": quote_currency,
                "commission": commission,
                "liquidity_side": liquidity_side,
                "ts_event": ts_event,
            },
            v2_kwargs={
                "venue_order_id": venue_order_id,
                "venue_position_id": venue_position_id,
                "trade_id": trade_id,
                "last_qty": last_qty,
                "last_px": last_px,
                "quote_currency": quote_currency,
                "commission": commission,
                "liquidity_side": liquidity_side,
                "ts_event": ts_event,
            },
        )

    async def _query_broker_order(self, record: dict) -> tuple[bool, Any | None]:
        # 协议占位桩: 生产 MRO 中 XtOrderQueryMixin 排在 XtQuantRecoveryMixin
        # 之前, 真实现恒被优先命中, 本桩不可达; 保留只为鸭子面协议契约 +
        # NotImplementedError 显式失败语义（第八轮 C1b 核实, 勿当死代码删）。
        raise NotImplementedError

    async def _query_all_broker_orders(self) -> tuple[bool, list[Any]]:
        # 同上: 协议占位桩, 生产路径不可达。
        raise NotImplementedError

    # ─────────────────────────────────────────────────────────────────────
    # 属性初始化（在 XtQuantLiveExecClient.__init__ 调用）
    # ─────────────────────────────────────────────────────────────────────

    def _init_recovery_state(self) -> None:
        """初始化恢复/不确定单状态（在 ``__init__`` 末尾调用）.

        幂等：重复调用仅重置字段，不影响既有逻辑。
        """
        from my_trader_pkg.common.uncertain_registry import UncertainRegistry

        # 恢复态共享锁（第八轮 C1b: 旧 data_lock 返回 nullcontext 假锁;
        # 此处初始化惰性单例真锁, 与 RecoveryAdapter 协议语义一致）。
        self._recovery_data_lock = threading.Lock()
        _ttl = 3600.0
        try:
            from my_trader_pkg.configs import get_config as _cfg

            _ttl = _cfg().get_float("xtquant.uncertain_orders_ttl_seconds", 3600.0)
        except Exception:
            _ttl = 3600.0
        if not isinstance(_ttl, (int, float)) or _ttl <= 0:
            _ttl = 3600.0
        self._uncertain_orders: UncertainRegistry = UncertainRegistry(
            ttl_ns=int(float(_ttl) * 1_000_000_000)
        )
        # 崩溃恢复已处理成交去重表（coid, trade_id）→ ts_ns
        self._recovery_processed_fills: dict[tuple[str, str], int] = {}
        self._recovery_metrics: dict[str, int] = {}

    # ─────────────────────────────────────────────────────────────────────
    # 持久化 helpers（B3/B4）
    # ─────────────────────────────────────────────────────────────────────

    def _build_xt_order_record(
        self,
        *,
        client_order_id: Any,
        instrument_id: Any,
        symbol: str,
        exchange: str,
        market_id: str,
        side: str,
        qty: int,
        price: float,
        order_type: str,
        strategy_id: Any,
        status: str = "SUBMITTING",
        venue_order_id: str = "",
        filled_qty: int = 0,
        avg_fill_price: float = 0.0,
        error_msg: str = "",
        ts_submitted: int = 0,
    ) -> dict[str, Any]:
        """构造 ``BrokerOrderRepo`` 记录（venue=XTQUANT）."""
        from my_trader_pkg.common.clock import clock

        return {
            "client_order_id": str(client_order_id),
            "venue": "XTQUANT",
            "status": status,
            "venue_order_id": venue_order_id,
            "symbol": symbol,
            "side": side,
            "total_qty": int(qty),
            "filled_qty": int(filled_qty),
            "price": price,
            "avg_fill_price": avg_fill_price,
            "strategy_id": str(strategy_id) if strategy_id is not None else "",
            "instrument_id": str(instrument_id),
            "exchange": exchange,
            "market_id": market_id,
            "order_type": order_type,
            "error_msg": error_msg,
            "ts_submitted": int(ts_submitted) if ts_submitted else int(clock.wall_sec() * 1000),
            "ts_updated": int(clock.wall_sec() * 1000),
        }

    def _recovery_audit(self, event: str, data: dict, ok: bool, msg: str = "") -> None:
        """审计留痕（委托宿主 ``_write_audit``，mypy 无法静态推断 mixin 宿主）."""
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（鸭子替身缺槽安全）。
        fn = self._write_audit if hasattr(self, "_write_audit") else None
        if callable(fn):
            with contextlib.suppress(Exception):
                fn(event, data, ok, msg)

    def persist_xt_order_snapshot(self, record: dict[str, Any]) -> None:
        """B3：下单前持久化订单快照（venue=XTQUANT）.

        发送 ``order_stock`` 前调用，保证崩溃重启后本地有未决订单记录可恢复。
        """
        try:
            BrokerOrderRepo.upsert(record)
        except Exception as e:
            # 持久化失败不阻断下单热路径（崩溃恢复兜底失效但下单仍有效），
            # 但必须审计留痕，避免运维无感。
            logger.error(
                "[xtrecover] 持久化订单快照失败: coid=%s err=%s", record.get("client_order_id"), e
            )
            self._recovery_audit(
                "xtquant_persist_snapshot_failed",
                {"coid": str(record.get("client_order_id", "")), "error": str(e)},
                False,
                "persist_order_snapshot 失败",
            )

    def update_persisted_status(
        self,
        coid: Any,
        *,
        status: str,
        filled_qty: int | None = None,
        avg_fill_price: float | None = None,
        venue_order_id: str | None = None,
        error_msg: str | None = None,
    ) -> None:
        """B4：回报更新持久化状态；终态删除 + 解除 uncertain 登记.

        （第八轮 C1b: 删除死参数 delete_terminal —— 方法体从未引用,
        终态恒删除; 全仓无调用方传该参数。）

        - 非终态：``BrokerOrderRepo.upsert`` 更新 status/filled_qty 等。
        - 终态（FILLED/CANCELED/REJECTED）：``BrokerOrderRepo.delete`` 清理，
          并从 uncertain 登记簿解除（权威回报到达）。
        """
        coid_str = str(coid)
        try:
            existing = BrokerOrderRepo.load_by_client_order_id(coid_str, venue="XTQUANT")
        except Exception:
            existing = None

        if status in _TERMINAL_PERSIST:
            try:
                # venue 过滤（独立审计 2026-08-09）：共享 DB 下防跨柜台误删。
                # R2F-201（2026-08-17）：随 #3222 引入后遭 #3238 意外回退，按原版恢复。
                BrokerOrderRepo.delete(coid_str, venue="XTQUANT")
            except Exception as e:
                logger.warning(
                    "[xtrecover] 终态删除 broker_orders 失败: coid=%s err=%s", coid_str, e
                )
            self._unregister_xtquant_uncertain(coid)
            return

        # 非终态：若本地无记录（如冷启动后回调先到），则跳过 update（不凭空造记录）
        if existing is None:
            return

        record = dict(existing)
        record["status"] = status
        if filled_qty is not None:
            record["filled_qty"] = int(filled_qty)
        if avg_fill_price is not None:
            record["avg_fill_price"] = float(avg_fill_price)
        if venue_order_id:
            record["venue_order_id"] = venue_order_id
        if error_msg:
            record["error_msg"] = error_msg
        try:
            from my_trader_pkg.common.clock import clock

            record["ts_updated"] = int(clock.wall_sec() * 1000)
        except Exception:
            logger.debug("取时钟失败按不写 ts_updated 继续: coid=%r", coid_str, exc_info=True)
            pass
        try:
            BrokerOrderRepo.upsert(record)
        except Exception as e:
            logger.warning("[xtrecover] 更新持久化状态失败: coid=%s err=%s", coid_str, e)

    # ─────────────────────────────────────────────────────────────────────
    # RecoveryAdapter 实现（common.order_recovery）
    # ─────────────────────────────────────────────────────────────────────

    # ---- 持久化 ----
    def load_active(self) -> list[dict[str, Any]]:
        return BrokerOrderRepo.load_active(venue="XTQUANT")

    def upsert(self, record: dict[str, Any]) -> bool:
        # BS-E03：透传 repo 乐观 CAS 结果（False=ts_updated 期望未命中）
        return BrokerOrderRepo.upsert(record)

    def delete_terminal(self) -> int:
        return BrokerOrderRepo.delete_terminal(venue="XTQUANT")

    # ---- 柜台查询（委托给 XtOrderQueryMixin）----
    async def query_single_order(self, record: dict[str, Any]) -> tuple[bool, Any | None]:
        return await self._query_broker_order(record)

    async def query_all_orders(self) -> tuple[bool, list[Any]]:
        return await self._query_all_broker_orders()

    # ---- 状态映射 ----
    def parse_status(self, raw: str) -> Any:
        from my_trader_pkg.adapters.xtquant.order_state_mapping import map_status_to_broker_state
        from my_trader_pkg.common.order_recovery import BrokerState

        if isinstance(raw, BrokerState):
            return raw
        # build_broker_report.status 存的是 str(整数码)；兼容直接传 int
        try:
            status_int = int(raw)
        except (TypeError, ValueError):
            raise ValueError(f"未知 xtquant 柜台状态码: {raw!r}") from None
        return map_status_to_broker_state(status_int)

    def to_persist(self, state: Any) -> str:
        from my_trader_pkg.common.order_recovery import BROKER_STATE_TO_PERSIST

        return BROKER_STATE_TO_PERSIST[state]

    def side_builder(self, side: str) -> Any:
        """P1 修复 (独立审计 2026-08-13): UNKNOWN 成交方向 fail-closed.

        崩溃恢复补发成交时, 柜台回报 order_type 非 STOCK_BUY/STOCK_SELL
        (build_broker_report → side="UNKNOWN") 不得默认按 BUY 补发 —— 卖出单
        被当成买入 apply 会反置持仓方向。抛 ValueError → common._replay_fills
        捕获后 order_side=None → generate_order_filled 抛异常 → mark_nt_dlq
        审计 + enqueue_reconcile 调度即时对账重试 (与实时推送路径「未知 side
        显式跳过」同口径)。
        """
        from ._nt_compat import OrderSide

        if side == "BUY":
            return OrderSide.BUY
        if side == "SELL":
            return OrderSide.SELL
        raise ValueError(f"xtquant 柜台回报成交方向未知 ({side!r}) — fail-closed 拒绝补发成交")

    # ---- NT 事件发射（委托给 client.generate_*；W21: self 经 cast(Any) 保住基类未绑定委托）----
    def generate_order_accepted(self, *args: Any, **kwargs: Any) -> None:
        # MRO 中本 shim 会遮蔽 rc7 官方方法；保留官方 order= 入口，避免
        # LiveNode/外部调用落入旧 v1 字段契约后 TypeError。
        if args or "order" in kwargs:
            from my_trader_pkg.adapters.xtquant.xttrader_client import (
                _LiveExecutionClient,
            )

            return _LiveExecutionClient.generate_order_accepted(cast(Any, self), *args, **kwargs)
        strategy_id = kwargs.pop("strategy_id")
        instrument_id = kwargs.pop("instrument_id")
        client_order_id = kwargs.pop("client_order_id")
        venue_order_id = kwargs.pop("venue_order_id")
        ts_event = kwargs.pop("ts_event")
        self.generate_order_accepted_event(
            strategy_id=strategy_id,
            instrument_id=instrument_id,
            client_order_id=client_order_id,
            venue_order_id=venue_order_id,
            ts_event=ts_event,
        )

    def generate_order_canceled(self, *args: Any, **kwargs: Any) -> None:
        if args or "order" in kwargs:
            from my_trader_pkg.adapters.xtquant.xttrader_client import (
                _LiveExecutionClient,
            )

            return _LiveExecutionClient.generate_order_canceled(cast(Any, self), *args, **kwargs)
        strategy_id = kwargs.pop("strategy_id")
        instrument_id = kwargs.pop("instrument_id")
        client_order_id = kwargs.pop("client_order_id")
        venue_order_id = kwargs.pop("venue_order_id")
        ts_event = kwargs.pop("ts_event")
        self.generate_order_canceled_event(
            strategy_id=strategy_id,
            instrument_id=instrument_id,
            client_order_id=client_order_id,
            venue_order_id=venue_order_id,
            ts_event=ts_event,
        )

    def generate_order_rejected(self, *args: Any, **kwargs: Any) -> None:
        if args or "order" in kwargs:
            from my_trader_pkg.adapters.xtquant.xttrader_client import (
                _LiveExecutionClient,
            )

            return _LiveExecutionClient.generate_order_rejected(cast(Any, self), *args, **kwargs)
        strategy_id = kwargs.pop("strategy_id")
        instrument_id = kwargs.pop("instrument_id")
        client_order_id = kwargs.pop("client_order_id")
        reason = kwargs.pop("reason")
        ts_event = kwargs.pop("ts_event")
        self.generate_order_rejected_event(
            strategy_id=strategy_id,
            instrument_id=instrument_id,
            client_order_id=client_order_id,
            reason=reason,
            ts_event=ts_event,
        )

    def generate_order_filled(self, *args: Any, **kwargs: Any) -> None:
        if args or "order" in kwargs:
            from my_trader_pkg.adapters.xtquant.xttrader_client import (
                _LiveExecutionClient,
            )

            return _LiveExecutionClient.generate_order_filled(cast(Any, self), *args, **kwargs)
        strategy_id = kwargs.pop("strategy_id")
        instrument_id = kwargs.pop("instrument_id")
        client_order_id = kwargs.pop("client_order_id")
        venue_order_id = kwargs.pop("venue_order_id")
        venue_position_id = kwargs.pop("venue_position_id")
        trade_id = kwargs.pop("trade_id")
        order_side = kwargs.pop("order_side")
        order_type = kwargs.pop("order_type")
        last_qty = kwargs.pop("last_qty")
        last_px = kwargs.pop("last_px")
        quote_currency = kwargs.pop("quote_currency")
        commission = kwargs.pop("commission")
        liquidity_side = kwargs.pop("liquidity_side")
        ts_event = kwargs.pop("ts_event")
        self.generate_order_filled_event(
            strategy_id=strategy_id,
            instrument_id=instrument_id,
            client_order_id=client_order_id,
            venue_order_id=venue_order_id,
            venue_position_id=venue_position_id,
            trade_id=trade_id,
            order_side=order_side,
            order_type=order_type,
            last_qty=last_qty,
            last_px=last_px,
            quote_currency=quote_currency,
            commission=commission,
            liquidity_side=liquidity_side,
            ts_event=ts_event,
        )

    # ---- client 内部状态 ----
    def cleanup_order_state(self, coid: Any, vid: Any) -> None:
        # common 恢复已经通过逐笔入账确认或零成交终态后，释放同一组风控预占。
        callback = self._xt_callback
        if callback is not None:
            iid = callback._resolve_instrument_id(coid, None)
            callback._release_epg_reserve(coid, iid)
        with contextlib.suppress(Exception):
            self._order_id_map.pop(coid, None)
        with contextlib.suppress(Exception):
            self._coid_to_void.pop(coid, None)
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（鸭子替身缺槽安全）。
        omap = self._oid_to_coid if hasattr(self, "_oid_to_coid") else None
        if isinstance(omap, dict):
            for k, v in list(omap.items()):
                if v == coid:
                    omap.pop(k, None)
        self._unregister_xtquant_uncertain(coid)

    def confirm_trade_delivery(self, coid: Any, expected_quantity: int) -> bool:
        """拒用 CRASH-RECOVER 合成成交清账，等逐笔 query/apply_trade 确认。"""
        callback = self._xt_callback
        if callback is None:
            return False
        return callback.confirm_trade_delivery(coid, expected_quantity) is True

    def register_venue_mapping(self, coid: Any, vid: Any, metadata: dict) -> None:
        """RecoveryAdapter：注册 venue_order_id ↔ client_order_id 映射.

        对账补发 fill/cancel 事件前调用，把柜台 venue_order_id 与本地
        client_order_id 双相关联，供回调还原 coid、供 NT generate_* 事件幂等。
        non-fatal：失败仅告警，不阻断恢复流程。
        """
        with contextlib.suppress(Exception):
            from nautilus_trader.model import ClientOrderId, VenueOrderId

            coid_obj = coid if isinstance(coid, ClientOrderId) else ClientOrderId(str(coid))
            void_obj = vid if isinstance(vid, VenueOrderId) else VenueOrderId(str(vid))
            self._coid_to_void[coid_obj] = void_obj
            self._oid_to_coid[str(void_obj.value)] = coid_obj
            # XT-31 (2026-08-16): 同时登记柜台委托编号(order_id)反查键 —— 回调还原
            # coid 用的是 order.order_id（柜台委托编号）而非 order_sysid（交易所
            # 合同号），只登 sysid 键 = 恢复期登记成死数据，回调还原仅靠 remark 兜底
            # （remark 被 SDK 截断时恢复效果打折）。
            _broker_oid = str(metadata.get("broker_order_id", "") or "")
            # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（鸭子替身缺槽安全）。
            _omap = self._oid_to_coid if hasattr(self, "_oid_to_coid") else None
            if _broker_oid and isinstance(_omap, dict):
                self._oid_to_coid.setdefault(_broker_oid, coid_obj)

    async def _register_external_order(
        self,
        client_order_id: Any,
        venue_order_id: Any | None,
        instrument_id: Any,
        strategy_id: Any,
        ts_init: int,
    ) -> None:
        """Record the broker identity for an rc7 external order.

        rc7's execution engine owns external-order creation and strategy
        assignment (from ``external_order_instrument_ids``).  The adapter must
        therefore avoid constructing or mutating an order/cache here.  The
        only adapter-owned state needed by xtquant callbacks is the existing
        ``client_order_id`` ↔ ``venue_order_id`` mapping, which is shared with
        reconciliation and callback recovery.

        The first mapping wins.  A later, conflicting venue ID is ignored so
        that accepted/fill/cancel events cannot acquire a second identity for
        the same NT order.  ``instrument_id``, ``strategy_id`` and ``ts_init``
        are intentionally not persisted: they are core-owned metadata and do
        not establish ownership in the adapter.
        """
        del instrument_id, strategy_id, ts_init
        if venue_order_id is None:
            return

        from nautilus_trader.model import ClientOrderId, VenueOrderId

        try:
            coid = (
                client_order_id
                if isinstance(client_order_id, ClientOrderId)
                else ClientOrderId(str(client_order_id))
            )
            venue_id = (
                venue_order_id
                if isinstance(venue_order_id, VenueOrderId)
                else VenueOrderId(str(venue_order_id))
            )
        except Exception as exc:
            logger.warning("xtquant external order mapping ignored: %s", exc)
            return
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（鸭子替身缺槽安全）。
        mappings = self._coid_to_void if hasattr(self, "_coid_to_void") else None
        if not isinstance(mappings, dict):
            logger.warning(
                "xtquant external order mapping unavailable: _coid_to_void is not a dict"
            )
            return
        existing = mappings.get(coid)
        if existing is not None:
            if str(existing) != str(venue_id):
                logger.warning(
                    "xtquant external order mapping conflict; keeping first identity: "
                    "coid=%s existing=%s incoming=%s",
                    coid,
                    existing,
                    venue_id,
                )
            return
        reverse = self._oid_to_coid if hasattr(self, "_oid_to_coid") else None
        if isinstance(reverse, dict):
            existing_coid = reverse.get(str(venue_id.value))
            if existing_coid is not None and existing_coid != coid:
                logger.warning(
                    "xtquant external order mapping conflict; keeping first owner: "
                    "venue_order_id=%s existing=%s incoming=%s",
                    venue_id,
                    existing_coid,
                    coid,
                )
                return
        self.register_venue_mapping(coid, venue_id, {})

    async def _on_instrument(self, instrument: Any) -> None:
        """Accept rc7 instrument lifecycle notification without side effects.

        Instrument registration and cache ownership are handled by rc7's node
        and ``ClientCache``.  xtquant has no per-instrument execution setup, so
        this hook deliberately remains a no-op instead of writing cache state.
        """
        del instrument
        return None

    def cache_order_status(self, coid: Any) -> Any | None:
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（鸭子替身缺槽安全）。
        cache = self._cache if hasattr(self, "_cache") else None
        if cache is None:
            return None
        try:
            return cache.order(coid)
        except Exception:
            return None

    def mark_nt_synced(self, coid_str: str) -> None:
        with contextlib.suppress(Exception):
            self._recovery_audit(
                "xtquant_recovery_synced",
                {"coid": str(coid_str)},
                True,
            )

    def mark_nt_dlq(self, coid_str: str) -> None:
        with contextlib.suppress(Exception):
            self._recovery_audit(
                "xtquant_recovery_dlq",
                {"coid": str(coid_str)},
                False,
                "恢复补发事件失败, 已调度即时对账重试",
            )

    def ensure_accepted_before_fill(
        self,
        *,
        strategy_id: Any,
        instrument_id: Any,
        client_order_id: Any,
        venue_order_id: Any,
        ts_event: int,
    ) -> bool:
        try:
            from my_trader_pkg.adapters.common.execution_shared import (
                ensure_nt_order_accepted_before_fill,
            )

            return bool(
                ensure_nt_order_accepted_before_fill(
                    self,
                    strategy_id=strategy_id,
                    instrument_id=instrument_id,
                    client_order_id=client_order_id,
                    venue_order_id=venue_order_id,
                    ts_event=ts_event,
                )
            )
        except Exception as e:
            logger.warning("[xtrecover] ensure_accepted_before_fill 失败: %s", e)
            return False

    def enqueue_reconcile(self, coid_str: str) -> None:
        # P3 (独立审计 2026-08-13): 不再 no-op —— 恢复补发事件失败后调度一次
        # 即时对账: _run_periodic_reconciliation 的「补成交(query_stock_trades →
        # apply_trade, trade_id 幂等去重) + 终态缺口回放」就是真实重试通道。
        # 原 no-op + mark_nt_dlq 仅审计 → 补发失败无任何重试, 与注释宣称的
        # 「DLQ 重试兜底」名实不符 (mark_nt_dlq 审计文案已同步修正)。
        from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
            schedule_immediate_reconcile as _sched,
        )

        with contextlib.suppress(Exception):
            _sched(self)

    def notify_algo_on_fill(self, coid_str: str, qty: int, trade_id: str) -> None:
        try:
            from my_trader_pkg.execution.execution_client_mixin import ExecutionClientMixin

            # cast(self, Any)：mixin 混入宿主 client 后才具备该能力，mypy 无法静态
            # 推断，此处显式放宽以对接宿主方法。
            ExecutionClientMixin.notify_algo_on_fill_if_set(
                cast(Any, self), coid_str, qty, trade_id
            )
        except Exception as e:
            logger.debug("[xtrecover] notify_algo_on_fill 失败 (non-fatal): %s", e)

    def has_real_fill(self, coid_str: str) -> bool:
        try:
            # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（鸭子替身缺槽安全）。
            cache = self._cache if hasattr(self, "_cache") else None
            if cache is None:
                return False
            # XT-30 (2026-08-16): Cython 强类型接口 cache.order(ClientOrderId) 传 str
            # 必 TypeError（被 except 吞成恒 False）—— 防御性检查失效。先转真实类型。
            from nautilus_trader.model import ClientOrderId as _COID

            _coid_obj = coid_str if isinstance(cast(Any, coid_str), _COID) else _COID(str(coid_str))
            o = cache.order(_coid_obj)
            if o is None:
                return False
            filled_qty = getattr(o, "filled_qty", None)
            if filled_qty is not None:
                try:
                    return float(filled_qty) > 0
                except Exception:
                    logger.debug("成交量转换失败按 is_filled 兜底: %r", coid_str, exc_info=True)
                    pass
            return bool(getattr(o, "is_filled", False))
        except Exception:
            return False

    def record_processed_fill(self, coid_str: str, dedup_key: Any, ts_ns: int) -> None:
        with contextlib.suppress(Exception):
            self._recovery_processed_fills[(str(coid_str), str(dedup_key[1]))] = int(ts_ns)

    @property
    def processed_fills(self) -> dict[tuple[str, str], int]:
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（鸭子替身缺槽安全）。
        return self._recovery_processed_fills if hasattr(self, "_recovery_processed_fills") else {}

    def data_lock(self) -> Any:
        """恢复态共享锁（RecoveryAdapter 协议面）.

        第八轮 C1b: 旧实现返回 nullcontext 假锁 —— 若框架侧用其保护共享态
        将无互斥; 改为真锁, 实例在 ``_init_recovery_state`` 初始化
        （生产 __init__ 恒调用; 测试桩 _Stub 亦走 init）。
        """
        return self._recovery_data_lock

    def record_recovery_metric(self, name: str, value: Any = 1) -> None:
        with contextlib.suppress(Exception):
            self._recovery_metrics[name] = self._recovery_metrics.get(name, 0) + int(value)

    # ---- 恢复入口（B5）----

    # audit 2026-08-14（B 组预审 B-2）：恢复入口异常此前吞掉返回全零、无告警、
    # 本会话无重试（未决单只能等下一次进程重启）。与同通道资金安全级事件
    # （重连耗尽 R3-3 / 下单撤单 RPC 超时）都有 send_alert critical 的口径对齐：
    # 有界重试 + 最终失败主动告警。
    _RECOVERY_RETRY_ATTEMPTS = 3
    _RECOVERY_RETRY_BACKOFF_SEC = 10.0

    def _rebuild_epg_inflight_reserves(self) -> int:
        """BS-S03（业务状态专项 20260928）: 按未决 broker_orders 行重建 EPG 预占.

        只处理恢复后仍非终态（load_active 白名单）的记录，预占量为
        ``total_qty − filled_qty``；重复调用幂等（同 order_id 覆盖写）。
        EPG 未注入（旧版 / 测试替身）时静默跳过；单行异常跳过不中断整批；
        读库失败上抛由调用方 ``recover_xtquant_after_restart`` 留痕（恢复主结果
        不受影响）。EPG 能力探测走 hasattr+直读（非三参 getattr，
        code_debt_private_getattr 净零）。

        BS-V03（独立复核 20260929）: **跨日未决行不重建预占**。A 股委托当日有效、
        日终由柜台失效（与 BS-S13 同一契约），昨日行不可能仍挂柜台 —— 为它预占
        等于永久占用买侧硬上限/卖侧可卖量：``reserve_inflight`` 会把 order_id 记进
        ``_active_order_ids``，而 ``_expire_pending`` 的 TTL 显式跳过该集合，故该
        预占只会在进程内一直存在、每次重启再重建一次（BS-E01 跨日闸把跨日行留在
        still_pending 后，这条泄漏面被放大）。跨日判定复用
        ``common.order_recovery.submitted_before_current_trading_day`` **单源**，
        不在此另写一份比较（缺 ts_submitted 的历史行返回 False = 维持既有重建）。
        """
        if not hasattr(self, "_engine_position_guard"):
            return 0
        epg = self._engine_position_guard
        if epg is None or not callable(getattr(epg, "reserve_inflight", None)):
            return 0
        from my_trader_pkg.common.order_recovery import submitted_before_current_trading_day

        records = BrokerOrderRepo.load_active(venue="XTQUANT")
        rebuilt = 0
        stale_skipped = 0
        for rec in records or []:
            try:
                remaining = int(rec.get("total_qty", 0) or 0) - int(rec.get("filled_qty", 0) or 0)
                if remaining <= 0:
                    continue
                if submitted_before_current_trading_day(rec):
                    stale_skipped += 1
                    continue
                epg.reserve_inflight(
                    str(rec.get("instrument_id", "") or ""),
                    str(rec.get("client_order_id", "") or ""),
                    str(rec.get("side", "") or ""),
                    remaining,
                )
                rebuilt += 1
            except Exception as e:
                logger.debug(
                    "[xtrecover] BS-S03 单行预占重建跳过 coid=%s: %s",
                    rec.get("client_order_id"),
                    e,
                )
        if stale_skipped:
            logger.warning(
                "[xtrecover] BS-V03 跨日未决行 %d 笔不重建 EPG 预占"
                "（A 股委托当日有效，昨日单不可能仍挂柜台；不预占防买侧上限被永久占用）",
                stale_skipped,
            )
        if rebuilt or stale_skipped:
            logger.info(
                "[xtrecover] BS-S03 重建 %d 笔在途单 EPG 预占（跨日跳过 %d）",
                rebuilt,
                stale_skipped,
            )
            self._recovery_audit(
                "xtquant_epg_inflight_reserve_rebuild",
                {"rebuilt": rebuilt, "stale_skipped": stale_skipped},
                True,
            )
        return rebuilt

    async def recover_xtquant_after_restart(self) -> RecoveryResult:
        """B5：引擎重启后崩溃恢复入口（``_connect`` 登录成功后调用）.

        委托通用 ``common.order_recovery.recover_after_restart(self)``。
        进入通用恢复前先复用重连恢复的逐笔成交补回路径：进程重启会丢失
        ``_booked_trade_qty``，若直接进入通用恢复，XTQUANT 的
        ``confirm_trade_delivery`` 永远返回 False，FILLED/PART_CANCEL 订单会
        被错误留在 RECONCILING。重连路径先以柜台订单表重建 order_id→coid
        映射，再查询成交并经 ``apply_trade`` 的成交号幂等闸入账。
        瞬时异常（读库竞态/网络抖动）按 ``_RECOVERY_RETRY_ATTEMPTS`` 有界重试；
        最终失败 send_alert(critical) 主动运维告警（柜台在途单对 NT 失明的
        风险必须人工介入），返回全零兼容 dict。
        """
        from my_trader_pkg.common.order_recovery import recover_after_restart

        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（鸭子替身缺槽安全）。
        _has_att = hasattr(self, "_RECOVERY_RETRY_ATTEMPTS")
        attempts = max(1, int(self._RECOVERY_RETRY_ATTEMPTS if _has_att else 3))
        _bkf = hasattr(self, "_RECOVERY_RETRY_BACKOFF_SEC")
        backoff = max(0.0, float(self._RECOVERY_RETRY_BACKOFF_SEC if _bkf else 10.0))
        last_exc: Exception | None = None
        for attempt in range(1, attempts + 1):
            try:
                # 进程重启后成交确认/反查映射均为空；先走现有重连补回路径，再由
                # 通用恢复处理终态与持久化 CAS。测试替身/精简宿主未接线时跳过。
                # getattr 缺省 None ≙ 原 hasattr 探测+直读（鸭子替身缺槽安全）。
                _resync = getattr(self, "_recover_order_state_after_reconnect", None)
                _xt_trader = self._xt_trader if hasattr(self, "_xt_trader") else None
                if callable(_resync) and _xt_trader is not None:
                    await _resync()
                _res = await recover_after_restart(self)
                # BS-S03（业务状态专项 20260928）: 恢复完成后按 broker_orders
                # 未决行重建 EPG 在途预占（预占载体是进程内存，重启即清零；
                # 不重建则已受理在途单对买侧上限/卖侧可卖量双失明）。
                # hasattr 守卫兼容既有鸭子测试桩（只绑部分方法的替身，无本方法）；
                # 重建失败只留痕、不影响已成功的恢复主结果。
                if hasattr(self, "_rebuild_epg_inflight_reserves"):
                    try:
                        self._rebuild_epg_inflight_reserves()
                    except Exception as _rb_e:
                        logger.warning(
                            "[xtrecover] BS-S03 重建在途预占失败（恢复主结果不受影响）: %s",
                            _rb_e,
                        )
                return _res
            except Exception as e:
                last_exc = e
                logger.error(
                    "[xtrecover] recover_after_restart 异常 (attempt %d/%d): %s",
                    attempt,
                    attempts,
                    e,
                    exc_info=True,
                )
                with contextlib.suppress(Exception):
                    self._recovery_audit(
                        "xtquant_recovery_error",
                        {"error": str(e), "attempt": attempt, "attempts": attempts},
                        False,
                        "recover_after_restart 异常",
                    )
                if attempt < attempts:
                    await asyncio.sleep(backoff)

        # 最终失败：主动运维告警（对齐 R3-3 / RPC 超时告警口径）
        try:
            from my_trader_pkg.adapters.alert_notifier import send_alert

            send_alert(
                title="xtquant 崩溃恢复失败 (在途单对 NT 失明)",
                message=(
                    f"账户 {self._account_id if hasattr(self, '_account_id') else '?'} recover_after_restart 连续 "
                    f"{attempts} 次失败: {last_exc}. 本地 BrokerOrderRepo 仍有未决单但"
                    f"未完成对账重建 —— 柜台侧在途订单策略层不可见，请人工核对柜台委托"
                    f"与持仓，必要时重启引擎再试恢复。"
                ),
                level="critical",
                category="xtquant_trader",
            )
        except Exception as _alert_e:
            logger.error(f"xtquant 崩溃恢复失败告警发送失败: {_alert_e}")
        return {
            "recovered": 0,
            "still_pending": 0,
            "rejected_stale": 0,
            "errors": 1,
            "details": [],
        }
