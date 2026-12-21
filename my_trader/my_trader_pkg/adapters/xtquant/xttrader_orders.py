# mypy: ignore-errors
"""xttrader 撤单/改单/订单映射 Mixin.

从 ``xttrader_client.py`` 提取的订单操作方法:
- _cancel_order / _modify_order
- _resolve_venue_order_id / _lookup_strategy

运行时靠 MRO 继承主类 (XtQuantLiveExecClient) 的属性与方法。
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import logging
from typing import TYPE_CHECKING, Any

# OR-06 (2026-09-06): StockAccount 无 SDK 桩收敛到 xttrader_types 单源。
from .xttrader_types import StockAccount

if TYPE_CHECKING:
    from nautilus_trader.live import CancelOrder, ModifyOrder
    from nautilus_trader.model import ClientOrderId

logger = logging.getLogger(__name__)  # pragma: no mutate


def _mod_cmd_double(value: Any) -> float | None:
    """ModifyOrder price/quantity → float（兼容 as_double 对象与裸数值）."""
    if value is None:
        return None
    try:
        if hasattr(value, "as_double"):
            return float(value.as_double())
        return float(value)
    except (TypeError, ValueError):
        return None


class XtQuantOrdersMixin:
    """撤单/改单/订单映射 Mixin (从 xttrader_client.py 提取)."""

    def generate_order_cancel_rejected(self, *args: Any, **kwargs: Any) -> None:
        """兼容 v1 字段调用，并在 rc7 转为官方 Order 参数。"""
        from my_trader_pkg.adapters.xtquant.xttrader_client import (
            _LiveExecutionClient,
            _NAUTILUS_AVAILABLE,
        )

        if args or "order" in kwargs:
            return _LiveExecutionClient.generate_order_cancel_rejected(self, *args, **kwargs)
        return self._emit_nt_order_event(
            "generate_order_cancel_rejected",
            client_order_id=kwargs.get("client_order_id"),
            legacy_kwargs=kwargs,
            v2_kwargs={
                "venue_order_id": kwargs.get("venue_order_id"),
                "reason": str(kwargs.get("reason", "撤单被拒")),
                "ts_event": int(kwargs.get("ts_event", 0)),
            },
        )

    def generate_order_modify_rejected(self, *args: Any, **kwargs: Any) -> None:
        """兼容 v1 字段调用，并在 rc7 转为官方 Order 参数。"""
        from my_trader_pkg.adapters.xtquant.xttrader_client import (
            _LiveExecutionClient,
            _NAUTILUS_AVAILABLE,
        )

        if args or "order" in kwargs:
            return _LiveExecutionClient.generate_order_modify_rejected(self, *args, **kwargs)
        return self._emit_nt_order_event(
            "generate_order_modify_rejected",
            client_order_id=kwargs.get("client_order_id"),
            legacy_kwargs=kwargs,
            v2_kwargs={
                "venue_order_id": kwargs.get("venue_order_id"),
                "reason": str(kwargs.get("reason", "改单被拒")),
                "ts_event": int(kwargs.get("ts_event", 0)),
            },
        )

    async def _cancel_order(self, command: CancelOrder) -> None:
        # rc7 执行语义: 只有能证明撤单未发送或收到明确逐单拒绝时才发
        # ``OrderCancelRejected``。RPC 超时/传输异常的柜台结果未知，必须让订单留在
        # ``PendingCancel``，登记 uncertain 并触发对账，不能用拒撤事件诱导策略重试。
        # 同时 NT CancelOrder 没有 `.order` 属性, 直接走 command.* 字段
        # (与下方 _modify_order 用 command.strategy_id/instrument_id 一致).
        from nautilus_trader.model import VenueOrderId

        from my_trader_pkg.adapters.xtquant.xttrader_client import _inc_metric

        coid_value = command.client_order_id.value if command.client_order_id else ""

        # M-10: 撤单尝试审计.
        self._write_audit(
            "xtquant_cancel_order_attempt",
            {"coid": coid_value, "inst": str(command.instrument_id)},
            True,
        )

        ts_event = self._clock.timestamp_ns()

        # XT-CANCEL-01 门控: dry-run 模式下撤单也不应真发柜台
        if not self._is_live_trading_allowed():
            # audit I-1: 拒因经单源 verdict 短语区分 flag 拒/白名单拒
            self.generate_order_cancel_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=command.venue_order_id or VenueOrderId("DRY_RUN"),
                reason=(
                    "dry-run 模式: 撤单被 live_trading_guard 拦截"
                    f" — {self._live_gate_block_cause()}"
                ),
                ts_event=ts_event,
            )
            _inc_metric("xttrader_order_cancel_total", "dry_run_blocked")
            return

        # P0 移植（2026-08-11）：撤单前置守卫链 —— uncertain 拦截 / 撤单时段 /
        # 集合竞价禁撤 / 熔断器（对齐华鑫 cancel_phases.cancel_pre_checks 1-4 步）。
        # 生产 __init__ 置 _cancel_guard_enabled=True；stub/测试客户端缺省 False
        # 防回归（真实时钟依赖只作用于生产初始化客户端）。
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（缺槽语义不变）。
        _guard_on = (
            self._cancel_guard_enabled if hasattr(self, "_cancel_guard_enabled") else False
        ) is True
        if _guard_on:
            from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                xtquant_cancel_pre_checks as _xt_cancel_pre,
            )

            _pre_ok, _pre_reason = _xt_cancel_pre(
                self,
                client_order_id=command.client_order_id,
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                ts_init=ts_event,
                consume_circuit=False,
            )
            if not _pre_ok:
                self._log.warning(
                    f"xttrader 撤单被前置守卫拦截: coid={coid_value} reason={_pre_reason}"
                )
                self.generate_order_cancel_rejected(
                    strategy_id=command.strategy_id,
                    instrument_id=command.instrument_id,
                    client_order_id=command.client_order_id,
                    venue_order_id=command.venue_order_id or VenueOrderId("GUARD_REJECTED"),
                    reason=_pre_reason,
                    ts_event=ts_event,
                )
                self._write_audit(
                    "xtquant_cancel_order_guard_rejected",
                    {"coid": coid_value, "reason": _pre_reason},
                    False,
                    _pre_reason,
                )
                _inc_metric("xttrader_order_cancel_total", "guard_rejected")
                return

        # 失败路径 1: trader 未连接
        if self._trader_reconnect_state not in ("CONNECTED",):
            self._log.error(
                f"xttrader 撤单时 trader 未连接: state={self._trader_reconnect_state} "
                f"coid={command.client_order_id}"
            )
            self.generate_order_cancel_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=command.venue_order_id or VenueOrderId("UNCONNECTED"),
                reason=f"xttrader 未连接 (state={self._trader_reconnect_state})",
                ts_event=ts_event,
            )
            # M-10: 撤单跳过留痕.
            self._write_audit(
                "xtquant_cancel_order_skipped",
                {"coid": coid_value, "state": self._trader_reconnect_state},
                False,
                "xttrader 未连接",
            )
            _inc_metric("xttrader_order_cancel_total", "not_connected")
            return

        # 失败路径 2: 找不到 ClientOrderId → xttrader_order_id 的映射
        oid = self._order_id_map.get(command.client_order_id)
        if oid is None:
            # R3-T3 修复 (audit round3): submit RPC 在途窗口 —— coid 命中在途占位表
            # 时有界等待登记完成再查, 消除 #2640 池化引入的「cancel 抢在映射登记前
            # 命中 NO_MAPPING」虚假撤单拒绝; 超时回退原 NO_MAPPING 行为 (有界,
            # 不永久挂起; _disconnect 会提前 set 释放在途等待者).
            _inflight = self._inflight_submits if hasattr(self, "_inflight_submits") else None
            _evt = _inflight.get(coid_value) if isinstance(_inflight, dict) else None
            if _evt is not None:
                with contextlib.suppress(asyncio.TimeoutError):
                    _wait_sec = float(
                        (
                            self._CANCEL_INFLIGHT_WAIT_SEC
                            if hasattr(self, "_CANCEL_INFLIGHT_WAIT_SEC")
                            else 5.0
                        )
                        or 5.0
                    )
                    await asyncio.wait_for(_evt.wait(), timeout=_wait_sec)
                oid = self._order_id_map.get(command.client_order_id)
        _sysid_value: str | None = None
        _sysid_market: int | None = None
        if oid is None:
            venue_oid = command.venue_order_id
            raw = venue_oid.value if venue_oid is not None else ""
            if raw and not str(raw).upper().startswith("PENDING-"):
                # 第八轮 C1b-5: PENDING-<id> 是 N-2 无 sysid 占位而非柜台委托编号,
                # 显式跳过回退 —— 旧实现靠 int() ValueError 隐性区分,
                # 占位与真实 sysid 语义边界不清晰。
                # XA-G1-02 (适配层审计 20260915): venue_order_id 的注册来源恒为
                # order_sysid(柜台合同编号, str) —— 旧实现 int(sysid) 传给
                # cancel_order_stock(account, order_id) 是把两个标识体系混用
                # (官方两 API 分立, xttrader.md:1099/1118), 生产上恒错句柄: 撤单
                # 被拒 + 错值回填污染映射。改走 cancel_order_stock_sysid(account,
                # market, order_sysid) 正确句柄; 不再回填 _order_id_map(真实
                # order_id 由 REPORTED 回调回填, 见 XA-G1-01)。
                _iid_txt = str(getattr(command.instrument_id, "value", "") or "")
                _market_name = (
                    _iid_txt.rsplit(".", 1)[-1].strip().upper() if "." in _iid_txt else ""
                )
                # 官方 cancel_order_stock_sysid(account, market, order_sysid)
                # 的 market 参数是 xtconstant 市场枚举整数，不是行情代码后缀。
                # 传字符串在 SDK 侧无法匹配市场，映射缺失时会恒定拒撤。
                from xtquant import xtconstant as _xtc

                _market_by_name = {
                    "SH": int(_xtc.SH_MARKET),
                    "SZ": int(_xtc.SZ_MARKET),
                    "BJ": int(getattr(_xtc, "MARKET_ENUM_BEIJING", -1)),
                }
                if _market_name in _market_by_name and _market_by_name[_market_name] >= 0:
                    _sysid_market = _market_by_name[_market_name]
                    _sysid_value = str(raw)
                    self._log.info(
                        f"xttrader 撤单: 映射缺失，改用 cancel_order_stock_sysid: "
                        f"sysid={_sysid_value} market={_market_name} "
                        f"coid={command.client_order_id}"
                    )
                else:
                    self._log.warning(
                        f"xttrader 撤单: 映射缺失且无法从 instrument_id 解析市场"
                        f"({_iid_txt!r}), 拒绝 sysid 回退撤单: coid={command.client_order_id}"
                    )
        if oid is None and _sysid_value is None:
            self._log.warning(
                f"xttrader 撤单时未找到 order_id 映射: coid={command.client_order_id}"
            )
            self.generate_order_cancel_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=command.venue_order_id
                or VenueOrderId(f"NO_MAPPING_{command.client_order_id}"),
                reason=f"未找到 xttrader order_id 映射 (coid={command.client_order_id})",
                ts_event=ts_event,
            )
            # M-10: 撤单跳过留痕.
            self._write_audit(
                "xtquant_cancel_order_skipped",
                {"coid": coid_value},
                False,
                "未找到 oid 映射",
            )
            _inc_metric("xttrader_order_cancel_total", "unknown_order")
            return

        # R2-R1-KBUG-03：在途 submit 有界等待之后复核时点守卫
        # （竞价 9:20 / 收盘边界可能已越过首次 pre_checks）。
        if _guard_on:
            from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                xtquant_cancel_pre_checks as _xt_cancel_recheck,
            )

            _re_ok, _re_reason = _xt_cancel_recheck(
                self,
                client_order_id=command.client_order_id,
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                ts_init=ts_event,
                consume_circuit=False,
            )
            if not _re_ok:
                self._log.warning(
                    f"xttrader 撤单被发 RPC 前复核守卫拦截: coid={coid_value} reason={_re_reason}"
                )
                self.generate_order_cancel_rejected(
                    strategy_id=command.strategy_id,
                    instrument_id=command.instrument_id,
                    client_order_id=command.client_order_id,
                    venue_order_id=command.venue_order_id or VenueOrderId(str(oid)),
                    reason=_re_reason,
                    ts_event=ts_event,
                )
                self._write_audit(
                    "xtquant_cancel_order_guard_rejected",
                    {"coid": coid_value, "reason": _re_reason, "phase": "pre_rpc"},
                    False,
                    _re_reason,
                )
                _inc_metric("xttrader_order_cancel_total", "guard_rejected")
                return

        # 失败路径 3: cancel_order_stock 抛异常
        # KRELIAB-13: StockAccount 构造失败必须发 cancel_rejected，不得向上抛。
        try:
            acc = StockAccount(self._account_id, "STOCK")
        except Exception as e:
            self._log.error(f"xttrader 撤单 StockAccount 构造失败: coid={coid_value} err={e}")
            self.generate_order_cancel_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=command.venue_order_id or VenueOrderId(str(oid)),
                reason=f"StockAccount 构造失败: {e}",
                ts_event=ts_event,
            )
            self._write_audit(
                "xtquant_cancel_order_failed",
                {"coid": coid_value, "oid": oid},
                False,
                f"StockAccount 构造失败: {e}",
            )
            _inc_metric("xttrader_order_cancel_total", "error")
            return
        # P1-2 修复 (静态审查 2026-07-26): 撤单 RPC 与下单共用同一 wait_for 上限
        # (秒); hasattr 探测 + 直读兜底（棘轮 private_getattr 清偿形态）对未跑
        # __init__ 的既有测试替身透明, 默认值对齐 schema xtquant.order_rpc_timeout_sec.
        # isinstance 数值兜底: 裸 MagicMock 鸭子客户端属性访问返回 Mock,
        # 直接进 wait_for 会 TypeError.
        _cancel_rpc_timeout = (
            self._ORDER_RPC_TIMEOUT_SEC if hasattr(self, "_ORDER_RPC_TIMEOUT_SEC") else 10.0
        )
        if not isinstance(_cancel_rpc_timeout, (int, float)):
            _cancel_rpc_timeout = 10.0
        # P0 移植（2026-08-11）：撤单频率/日限额原子预扣（对齐华鑫
        # acquire_cancel_slot）；柜台拒绝/超时/异常时精确回退。
        _slot_ts: float | None = None
        if _guard_on:
            from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                acquire_xtquant_cancel_slot as _xt_acq_slot,
            )

            # KRELIAB-08: slot 预扣异常必须发 cancel_rejected，不得让策略永久等回执。
            try:
                _slot_ts = _xt_acq_slot(self)
            except Exception as e:
                self._log.error(f"xttrader 撤单 slot 预扣异常: coid={coid_value} oid={oid} err={e}")
                self.generate_order_cancel_rejected(
                    strategy_id=command.strategy_id,
                    instrument_id=command.instrument_id,
                    client_order_id=command.client_order_id,
                    venue_order_id=command.venue_order_id or VenueOrderId(str(oid)),
                    reason=f"撤单频率预扣异常: {e}",
                    ts_event=ts_event,
                )
                self._write_audit(
                    "xtquant_cancel_order_failed",
                    {"coid": coid_value, "oid": oid},
                    False,
                    f"撤单频率预扣异常: {e}",
                )
                _inc_metric("xttrader_order_cancel_total", "error")
                return
            if _slot_ts is None:
                self._log.error(f"xttrader 撤单被限速拦截: coid={coid_value} oid={oid}")
                self.generate_order_cancel_rejected(
                    strategy_id=command.strategy_id,
                    instrument_id=command.instrument_id,
                    client_order_id=command.client_order_id,
                    venue_order_id=command.venue_order_id or VenueOrderId(str(oid)),
                    reason="撤单频率/日限额超限 (rate-limit)",
                    ts_event=ts_event,
                )
                self._write_audit(
                    "xtquant_cancel_order_rate_limited",
                    {"coid": coid_value, "oid": oid},
                    False,
                    "撤单频率/日限额超限",
                )
                _inc_metric("xttrader_order_cancel_total", "rate_limited")
                return
            from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                acquire_xtquant_cancel_circuit as _xt_acq_cb,
            )

            _cb_ok, _cb_reason = _xt_acq_cb(self)
            if not _cb_ok:
                if _slot_ts is not None:
                    from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                        revert_xtquant_cancel_slot as _xt_revert_slot,
                    )

                    _xt_revert_slot(
                        self,
                        _cb_reason,
                        acquired_ts=_slot_ts,
                    )
                self._log.error(
                    f"xttrader 撤单被熔断探测拦截: coid={coid_value} oid={oid} reason={_cb_reason}"
                )
                self.generate_order_cancel_rejected(
                    strategy_id=command.strategy_id,
                    instrument_id=command.instrument_id,
                    client_order_id=command.client_order_id,
                    venue_order_id=command.venue_order_id or VenueOrderId(str(oid)),
                    reason=_cb_reason,
                    ts_event=ts_event,
                )
                self._write_audit(
                    "xtquant_cancel_order_guard_rejected",
                    {"coid": coid_value, "oid": oid, "reason": _cb_reason},
                    False,
                    _cb_reason,
                )
                _inc_metric("xttrader_order_cancel_total", "guard_rejected")
                return
        # G4 窗口闭合（2026-10-28）：耐久模式已安装 router 时，SDK 调用点统一经
        # ``DurableCancelRouter``：先耐久撤单 attempt（operation/attempt 身份由调用方
        # 在发 NT CancelOrder 前 bind），再至多一次 RPC；未绑定/冻结/耐久失败 ⇒ 零发送。
        # 未安装 router 时本段不写任何属性，现行路径逐字节不变。
        _durable_router = None
        _durable_binding: tuple[str, str] | None = None
        try:
            from my_trader_pkg.execution.cancel_replace_wiring import (
                durable_cancel_router_for as _durable_router_for,
            )

            _durable_router = _durable_router_for(self)
        except Exception as _router_e:  # wiring 不可用不阻断现行撤单路径
            self._log.debug(f"xttrader 撤单 router 探测失败，走现行路径: {_router_e}")
        if _durable_router is not None:
            _durable_prep = _durable_router.prepare(coid_value)
            if _durable_prep["kind"] != "READY":
                if _slot_ts is not None:
                    from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                        revert_xtquant_cancel_slot as _xt_revert_slot,
                    )

                    _xt_revert_slot(
                        self,
                        f"durable_cancel_{_durable_prep['kind']}",
                        acquired_ts=_slot_ts,
                    )
                _dur_reason = f"{_durable_prep['kind']}:{_durable_prep['reason']}"
                self._log.error(
                    f"xttrader 耐久撤单窗口未就绪，零发送: coid={coid_value} {_dur_reason}"
                )
                self.generate_order_cancel_rejected(
                    strategy_id=command.strategy_id,
                    instrument_id=command.instrument_id,
                    client_order_id=command.client_order_id,
                    venue_order_id=command.venue_order_id or VenueOrderId(str(oid)),
                    reason=f"耐久撤单窗口未就绪: {_dur_reason}",
                    ts_event=ts_event,
                )
                self._write_audit(
                    "xtquant_cancel_durable_not_ready",
                    {"coid": coid_value, "kind": _durable_prep["kind"]},
                    False,
                    _dur_reason,
                )
                _inc_metric("xttrader_order_cancel_total", "durable_not_ready")
                return
            _durable_binding = (
                str(_durable_prep["operation_id"]),
                str(_durable_prep["attempt_id"]),
            )
            self._write_audit(
                "xtquant_cancel_durable_prepared",
                {
                    "coid": coid_value,
                    "operation_id": _durable_binding[0],
                    "attempt_id": _durable_binding[1],
                    "state": _durable_prep["state"],
                },
                True,
            )
        try:
            # T-2 Phase 1: 同步撤单走专用 RPC 池，与下单串行化
            # P1-2: wait_for 有界等待 —— SDK 同步 RPC 无超时 (裸 future.result()),
            # 断连挂起会永久占死 1-worker RPC 池并泄漏本 task。
            # XA-G1-02: 映射缺失的 sysid 回退走 cancel_order_stock_sysid 正确句柄。
            if _sysid_value is not None:
                _cancel_rpc = functools.partial(
                    self._xt_trader.cancel_order_stock_sysid, acc, _sysid_market, _sysid_value
                )
            else:
                _cancel_rpc = functools.partial(self._xt_trader.cancel_order_stock, acc, oid)
            cancel_ret = await asyncio.wait_for(
                self._loop.run_in_executor(self._xt_rpc_pool, _cancel_rpc),
                timeout=_cancel_rpc_timeout,
            )
            # 官方 xttrader.md 约定同步撤单返回 0=指令已发出、-1=明确未发出。
            # 其他返回值不在协议内，按传输结果未知处理（走下方异常/对账路径），
            # 不能冒充明确拒撤。
            if cancel_ret not in (0, -1):
                raise RuntimeError(f"cancel_order_stock 返回未知结果: {cancel_ret!r}")
            if cancel_ret == -1:
                if _slot_ts is not None:
                    from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                        revert_xtquant_cancel_slot as _xt_revert_slot,
                    )

                    _xt_revert_slot(
                        self,
                        f"cancel_result={cancel_ret}",
                        acquired_ts=_slot_ts,
                    )
                cb_inst = self._circuit_breaker if hasattr(self, "_circuit_breaker") else None
                if cb_inst is not None:
                    with contextlib.suppress(Exception):
                        cb_inst.record_failure()
                self._log.error(
                    f"xttrader cancel_order_stock 柜台拒撤: coid={coid_value} "
                    f"oid={oid} cancel_result={cancel_ret}"
                )
                self.generate_order_cancel_rejected(
                    strategy_id=command.strategy_id,
                    instrument_id=command.instrument_id,
                    client_order_id=command.client_order_id,
                    venue_order_id=command.venue_order_id or VenueOrderId(str(oid)),
                    reason=f"柜台拒绝撤单 (cancel_result={cancel_ret})",
                    ts_event=ts_event,
                )
                # M-10: 撤单失败留痕.
                self._write_audit(
                    "xtquant_cancel_order_failed",
                    {"coid": coid_value, "oid": oid},
                    False,
                    f"cancel_result={cancel_ret}",
                )
                _inc_metric("xttrader_order_cancel_total", "rejected")
            else:
                cb_inst = self._circuit_breaker if hasattr(self, "_circuit_breaker") else None
                if cb_inst is not None:
                    with contextlib.suppress(Exception):
                        cb_inst.record_success()
                # M-10: 撤单成功留痕.
                self._write_audit(
                    "xtquant_cancel_order_success",
                    {"coid": coid_value, "oid": oid},
                    True,
                )
                _inc_metric("xttrader_order_cancel_total", "ok")
                if _durable_router is not None and _durable_binding is not None:
                    _broker_map = (
                        _sysid_value
                        if _sysid_value is not None
                        else ("" if oid is None else str(oid))
                    )
                    _durable_router.record_sdk_return(
                        _durable_binding, {"broker_order_id": _broker_map}
                    )
                    self._write_audit(
                        "xtquant_cancel_durable_sdk_returned",
                        {
                            "coid": coid_value,
                            "operation_id": _durable_binding[0],
                            "attempt_id": _durable_binding[1],
                            "broker_order_id": _broker_map,
                        },
                        True,
                    )
        except TimeoutError:
            if _slot_ts is not None:
                from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                    revert_xtquant_cancel_slot as _xt_revert_slot,
                )

                _xt_revert_slot(
                    self,
                    "cancel_order_stock RPC 超时",
                    acquired_ts=_slot_ts,
                )
            cb_inst = self._circuit_breaker if hasattr(self, "_circuit_breaker") else None
            if cb_inst is not None:
                with contextlib.suppress(Exception):
                    cb_inst.record_failure()
            # rc7: 撤单 RPC 超时 = 撤单结果未知 —— 柜台可能已执行撤销，也可能未送达。
            # 不发 cancel_rejected（该事件会结束 PendingCancel 并诱导策略重试），由柜台
            # 回调/重连对账决定终态。
            self._log.error(
                f"xttrader cancel_order_stock RPC 超时 ({_cancel_rpc_timeout}s, "
                f"结果未知按未成功处理): coid={coid_value} oid={oid}"
            )
            if _durable_router is not None and _durable_binding is not None:
                _durable_router.mark_unknown(_durable_binding, "adapter_cancel_timeout")
            _register_uncertain = (
                self._register_xtquant_uncertain
                if hasattr(self, "_register_xtquant_uncertain")
                else None
            )
            if callable(_register_uncertain):
                with contextlib.suppress(Exception):
                    _register_uncertain(
                        command.client_order_id,
                        str(command.instrument_id),
                        kind="cancel_timeout",
                    )
            # M-10: 撤单超时留痕.
            self._write_audit(
                "xtquant_cancel_order_timeout",
                {"coid": coid_value, "oid": oid},
                False,
                f"cancel_order_stock RPC 超时 (>{_cancel_rpc_timeout}s)",
            )
            _inc_metric("xttrader_order_cancel_total", "timeout")
            # 独立审计 P2-1 对齐（2026-07-26）: 撤单超时=订单可能仍挂, 与下单超时
            # 同级的敞口失真风险, 必须主动运维告警（原仅被动留痕, 口径不对称）。
            try:
                from my_trader_pkg.adapters.alert_notifier import send_alert

                send_alert(
                    title="xtquant 撤单 RPC 超时 (结果未知)",
                    message=(
                        f"账户 {self._account_id} cancel_order_stock 超过 "
                        f"{_cancel_rpc_timeout}s 未返回: coid={coid_value} oid={oid}. "
                        f"订单可能仍在柜台活跃, 本地保持 PendingCancel; "
                        f"请人工核对柜台委托状态, 终态由柜台回调/重连对账兜底."
                    ),
                    level="critical",
                    category="xtquant_trader",
                )
            except Exception as _alert_e:
                self._log.error(f"xtquant 撤单超时告警发送失败: {_alert_e}")
            # P3-B2: 撤单超时=结果未知 → 立即对账一次（不再等 30s 定时兜底）.
            from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                schedule_immediate_reconcile as _sched_recon,
            )

            _sched_recon(self)
        except Exception as e:
            if _slot_ts is not None:
                from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                    revert_xtquant_cancel_slot as _xt_revert_slot,
                )

                _xt_revert_slot(
                    self,
                    f"cancel_order_stock 异常: {e}",
                    acquired_ts=_slot_ts,
                )
            cb_inst = self._circuit_breaker if hasattr(self, "_circuit_breaker") else None
            if cb_inst is not None:
                with contextlib.suppress(Exception):
                    cb_inst.record_failure()
            self._log.error(f"xttrader cancel_order_stock 异常: {e}")
            # 传输/SDK 异常无法证明请求未发送；按结果未知处理，保持 PendingCancel。
            if _durable_router is not None and _durable_binding is not None:
                _durable_router.mark_unknown(
                    _durable_binding, f"adapter_cancel_error:{type(e).__name__}"
                )
            _register_uncertain = (
                self._register_xtquant_uncertain
                if hasattr(self, "_register_xtquant_uncertain")
                else None
            )
            if callable(_register_uncertain):
                with contextlib.suppress(Exception):
                    _register_uncertain(
                        command.client_order_id,
                        str(command.instrument_id),
                        kind="cancel_error",
                    )
            # M-10: 撤单失败留痕.
            self._write_audit(
                "xtquant_cancel_order_failed",
                {"coid": coid_value, "oid": oid},
                False,
                f"{e}",
            )
            _inc_metric("xttrader_order_cancel_total", "error")
            # XT-18 (2026-08-16): 撤单 RPC 异常与超时同为「结果未知」资金安全级
            # 事件 —— 补 critical 运维告警（对齐超时分支口径，夜间无人值守可感知）。
            try:
                from my_trader_pkg.adapters.alert_notifier import send_alert

                send_alert(
                    title="xtquant 撤单 RPC 异常 (结果未知)",
                    message=(
                        f"账户 {self._account_id if hasattr(self, '_account_id') else '?'} cancel_order_stock 异常: {e}。"
                        f"订单撤单状态未知（可能仍活跃），已触发即时对账兜底，请人工核对。"
                    ),
                    level="critical",
                    category="xtquant_trader",
                )
            except Exception as _alert_e:
                self._log.debug(f"xtquant 撤单异常告警发送失败: {_alert_e}")
            # P3-B2: 撤单异常 → 立即对账一次.
            from my_trader_pkg.adapters.xtquant.xttrader_cancel_guards import (
                schedule_immediate_reconcile as _sched_recon,
            )

            _sched_recon(self)

    async def _modify_order(self, command: ModifyOrder) -> None:
        """P3-B1 (2026-08-11): NT ModifyOrder → 撤旧下新.

        QMT 无原生改单 API；委托 ``modify_order_by_id``（含完整守卫链 + 撤旧
        等终态 + 新单全量风控）。成功不额外发事件（替换单 accepted/filled
        走正常链路，与华鑫 modify_via_cancel_replace 同语义）；任何失败
        ``generate_order_modify_rejected``.
        """
        ts_event = self._clock.timestamp_ns()
        # rc7 SPEC §7 要求 cancel-replace 在应用协调器中持久化 operation/lineage
        # 后执行。旧 adapter 内路径会直接写 cache 并重挂，无法满足 F+U+target_total
        # 或 UNKNOWN 约束；在协调器接入前 fail-closed，避免通过官方 hook 触发双开。
        from my_trader_pkg.adapters.xtquant.xttrader_client import _V2_API_AVAILABLE

        if _V2_API_AVAILABLE:
            self.generate_order_modify_rejected(
                client_order_id=command.client_order_id,
                instrument_id=command.instrument_id,
                strategy_id=command.strategy_id,
                venue_order_id=command.venue_order_id,
                reason="rc7 撤单重挂协调器尚未接入，拒绝在 adapter 内直接改单",
                ts_event=ts_event,
            )
            return
        modify = getattr(self, "modify_order_by_id", None)
        if not callable(modify):
            self.generate_order_modify_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=command.venue_order_id,
                reason="改单接口不可用（QMT 无原生改单，撤旧下新未装配）",
                ts_event=ts_event,
            )
            return

        new_price = _mod_cmd_double(getattr(command, "price", None))
        new_qty = _mod_cmd_double(getattr(command, "quantity", None))
        if new_price is None and new_qty is None:
            self.generate_order_modify_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=command.venue_order_id,
                reason="price 与 quantity 至少提供一个",
                ts_event=ts_event,
            )
            return
        try:
            if new_qty is not None:
                _qty_raw = float(new_qty)
                new_qty = int(new_qty)
                # 第八轮 C1b: 对齐 close_position / T-6 口径 —— 小数改单量
                # 静默截断此前无任何留痕, 补告警（慢错留痕）。
                if abs(_qty_raw - float(new_qty)) > 1e-9:
                    logger.warning(
                        "xtquant 改单数量小数静默截断: coid=%s raw=%s → %s",
                        command.client_order_id,
                        _qty_raw,
                        new_qty,
                    )
            result = await modify(
                str(command.client_order_id),
                price=new_price,
                quantity=new_qty,
            )
        except Exception as e:
            self.generate_order_modify_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=command.venue_order_id,
                reason=f"改单异常: {e}",
                ts_event=ts_event,
            )
            return
        if not isinstance(result, dict) or not result.get("success"):
            reason = (
                str(result.get("error", "改单失败"))
                if isinstance(result, dict)
                else "改单接口返回异常"
            )
            self.generate_order_modify_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=command.venue_order_id,
                reason=reason,
                ts_event=ts_event,
            )

    def _resolve_venue_order_id(self, client_order_id, sysid_raw, fallback_id) -> Any:
        """N-2 修复 (audit 2026-05-29): 同一订单复用首次登记的 VenueOrderId.

        NT 1.226 ``Order.apply`` (base.pyx:1031-1032) 要求同一 order 的
        accepted/fill 等事件携带一致的 venue_order_id, 否则 ``Condition.equal``
        抛 ValueError → ``ExecutionEngine._apply_event_to_order`` 返 False
        (engine.pyx:1323) → 成交被丢弃, Position 漏记, 订单永卡. 旧实现 accepted
        用 ``PENDING-<id>`` 占位、成交回调用真实 sysid, 二者不一致触发该 bug.

        策略 (对称华鑫 ``_client_order_to_venue_order``):
        - 映射已有记录 → 复用 (与已发 accepted 一致);
        - sysid 非空且无记录 → 真实 sysid 登记并返回;
        - sysid 空且无记录 → ``PENDING-<fallback_id>`` 登记并返回.

        正常路径 (REPORTED 已带 sysid) venue_order_id 即真实值; 仅 REPORTED
        sysid 缺失的边缘场景停留 PENDING (撤单走 _order_id_map 不受影响).
        映射在 _disconnect/_reconnect 时 clear (见 _order_id_map.clear 同处).
        """
        from nautilus_trader.model import VenueOrderId

        from my_trader_pkg.adapters.xtquant.xttrader_client import _ascii_or

        prev = self._coid_to_void.get(client_order_id)
        if prev is not None:
            return prev
        # R3-1 修复 (audit round3 2026-05-29): 重连 _disconnect 会 clear() 本映射, 但
        # NT cache 仍持有该订单 accepted 时登记的 venue_order_id (正常=真实 sysid, 边缘=
        # PENDING 占位). 若此时按新到的 sysid 重新登记, 会与 cache 中已发 accepted 的
        # venue_order_id 不一致 → Order.apply (base.pyx:1031 Condition.equal) 抛
        # ValueError → 成交被丢弃 (重新打开 N-2 P0). 故 prev 缺失时优先复用 NT cache
        # 已有的非空 venue_order_id, 保证 accepted/fill 跨重连仍一致.
        try:
            _cached = self._cache.order(client_order_id)
            _cached_void = getattr(_cached, "venue_order_id", None) if _cached is not None else None
        except Exception:
            _cached_void = None
        if _cached_void is not None:
            self._coid_to_void[client_order_id] = _cached_void
            return _cached_void
        # F-T2-3 (audit round4-tier2): 预检 ASCII 防 VenueOrderId 直接构造器进程 abort。
        # _pending 保证 ASCII (fallback_id 非 ASCII 时退 PENDING-NONASCII), 既作无 sysid 兜底,
        # 也作非 ASCII sysid 的兜底。
        _pending = _ascii_or(f"PENDING-{fallback_id}", "PENDING-NONASCII")
        void = VenueOrderId(_ascii_or(sysid_raw, _pending)) if sysid_raw else VenueOrderId(_pending)
        self._coid_to_void[client_order_id] = void
        return void

    def _lookup_strategy(self, coid: ClientOrderId) -> Any:
        cached = self._cache.order(coid)  # pragma: no mutate
        if cached is not None:
            return cached.strategy_id
        return None
