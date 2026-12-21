"""xttrader 对账/报告方法 Mixin（从 xttrader_client.py 提取）.

包含 generate_*_reports / query_counterparty_* / _build_*_report 等
reconcile 路径方法, 运行时靠 MRO 继承主类属性 (_xt_trader, _log, _clock 等).
"""

# Mixin 挂到 ExecClient：属性在宿主类上，mypy 无法静态看见 —— 整文件放宽.
# mypy: ignore-errors

from __future__ import annotations

import asyncio
import contextlib
import math
from typing import TYPE_CHECKING, Any

from . import xt_stock_code_to_nt_exchange_iid as _xt_stock_code_to_nt_iid_str
from .xttrader_side import resolve_broker_side, side_unknown_detail
from .xtdata_converter import _format_with_precision, _str_decimal_precision

# C-07 (2026-09-06): 内联式桩收敛到 xttrader_types 单源。
from .xttrader_types import StockAccount
from .xttrader_status_map import xt_status_to_nt


def _report_account_id(client: Any) -> Any:
    """Return the rc8 ``AccountId`` required by execution report constructors.

    rc7 accepted a plain string in the Python boundary; rc8 validates the native
    identifier type.  Real ``ExecutionClient`` instances already expose an
    ``AccountId``.  Test doubles and older serialized state may still carry the
    broker string, so normalize that value once at the report boundary.
    """

    from nautilus_trader.model import AccountId

    account_id = getattr(client, "account_id", None)
    if isinstance(account_id, AccountId):
        return account_id
    raw = str(account_id or "")
    if "-" not in raw:
        raw = f"XTQUANT-{raw}"
    return AccountId(raw)


def _report_instrument_id(value: Any) -> Any:
    """Normalize valid string instrument IDs for rc8 report constructors."""

    from nautilus_trader.model import InstrumentId

    if isinstance(value, InstrumentId):
        return value
    return InstrumentId.from_str(str(value))


if TYPE_CHECKING:
    from nautilus_trader.live import (
        GenerateFillReports,
        GenerateOrderStatusReport,
        GenerateOrderStatusReports,
        GeneratePositionStatusReports,
    )


def _reconcile_query_timeout(client) -> float:
    """P2 (audit 2026-08-08): reconcile 查询 wait_for 有界等待超时.

    SDK 同步 RPC 无超时入参, 断连时 ``query_stock_*`` 会**永久挂起**, 吞掉
    默认执行器线程并冻结启动对账 (reconcile_execution_state) / EOD reconcile
    (query_counterparty_*)。与 P1-2 已修路径 (cancel_all_pending /
    ``_recover_order_state_after_reconnect``) 同口径, 超时按失败返回/上抛,
    不挂死。hasattr 探测 + 直读兜底（棘轮 private_getattr 清偿形态）兼容未跑
    __init__ 的测试替身; isinstance 数值兜底 (裸 MagicMock 鸭子客户端属性访问
    返回 Mock, 直接进 wait_for 会 TypeError).
    """
    from .xttrader_convenience import _RECOVERY_RPC_TIMEOUT_DEFAULT_SEC as _DEF

    _t = client._RECOVERY_RPC_TIMEOUT_SEC if hasattr(client, "_RECOVERY_RPC_TIMEOUT_SEC") else _DEF
    if not isinstance(_t, (int, float)):
        _t = _DEF
    return _t


from .xttrader_query_adapter import _run_rpc_query


class XtQuantReconcileMixin:
    """对账/报告方法 Mixin — 方法体与 xttrader_client.py 原始实现完全一致."""

    # rc7 的 ExecutionClient 会根据以下四个报告钩子自动合成
    # ExecutionMassStatus。不要覆写 mass-status 以返回空报告，否则会绕过官方
    # 对账组合并把柜台订单/成交/持仓误判为空。

    async def _generate_order_status_reports(
        self,
        command: GenerateOrderStatusReports,
    ) -> list[Any]:
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（鸭子替身缺槽安全）。
        _sync = self._sync_v2_private_aliases if hasattr(self, "_sync_v2_private_aliases") else None
        if callable(_sync):
            _sync()
        if self._xt_trader is None:
            return []
        try:
            # P2 (audit 2026-08-08): wait_for 有界等待 —— 断连时 query_stock_orders
            # 永久挂起会吞默认执行器线程、冻结启动对账。与 P1-2 已修路径同口径。
            xt_orders = await asyncio.wait_for(
                _run_rpc_query(self, self._query_stock_orders_sync),
                timeout=_reconcile_query_timeout(self),
            )
        except Exception as e:
            # 第八轮 C1 修复: 查询失败上抛, 对齐持仓路径 XTCS-035 口径 ——
            # 吞成 [] 会把「查询失败」冒充「柜台确认无订单」(fail-open)。
            self._log.warning(f"query_stock_orders 异常: {e}")
            raise RuntimeError(
                f"xttrader: query_stock_orders 异常: {e} —— 查询失败不得冒充空集"
                "（启动对账跳过本 venue）"
            ) from e
        if xt_orders is None:
            raise RuntimeError(
                "xttrader: query_stock_orders 返回 None —— 查询结果未知，不得冒充空集"
            )
        if not xt_orders:
            return []
        reports = []
        for xt_order in xt_orders:
            r = self._build_order_status_report(xt_order)
            if r is not None:
                reports.append(r)
        return reports

    async def _generate_order_status_report(
        self,
        command: GenerateOrderStatusReport,
    ) -> Any | None:
        _sync = self._sync_v2_private_aliases if hasattr(self, "_sync_v2_private_aliases") else None
        if callable(_sync):
            _sync()
        from .xttrader_client import _recover_client_order_id

        if self._xt_trader is None:
            return None
        target_void = getattr(command, "venue_order_id", None)
        target_coid = getattr(command, "client_order_id", None)
        if target_void is None and target_coid is None:
            return None
        try:
            # P2 (audit 2026-08-08): wait_for 有界等待 (同 generate_order_status_reports).
            xt_orders = await asyncio.wait_for(
                _run_rpc_query(self, self._query_stock_orders_sync),
                timeout=_reconcile_query_timeout(self),
            )
        except Exception as e:
            # 第八轮 C1 修复: 单查路径同口径 —— 查询失败不得冒充「柜台无此单」,
            # 否则对账会把活跃单判为确无 (fail-open)。
            self._log.warning(f"query_stock_orders 异常: {e}")
            raise RuntimeError(
                f"xttrader: query_stock_orders 异常: {e} —— 查询失败不得冒充无此单"
                "（启动对账跳过本 venue）"
            ) from e
        if xt_orders is None:
            raise RuntimeError(
                "xttrader: query_stock_orders 返回 None —— 查询结果未知，不得冒充无此单"
            )
        if not xt_orders:
            return None
        for xt_order in xt_orders:
            sysid = str(getattr(xt_order, "order_sysid", "") or "")
            if target_void is not None and sysid and sysid == str(target_void):
                return self._build_order_status_report(xt_order)
            # R3-9 (audit round5 修): xt_order.order_id 是柜台委托编号, 不是 NT client_order_id.
            # 旧实现 `str(order_id) == str(target_coid)` 因两者命名空间不同 (整数编号 vs "O-..."形)
            # **恒 false** → 按 client_order_id 查单笔订单状态永远 miss (NT reconcile 单查路径失明)。
            # 须经 _recover_client_order_id 还原真实 coid 再比对 (与复数版 / 回调路径同一权威还原)。
            if target_coid is not None:
                _oid_raw = getattr(xt_order, "order_id", None)
                _recovered = (
                    _recover_client_order_id(
                        self, _oid_raw, getattr(xt_order, "order_remark", None)
                    )
                    if _oid_raw is not None
                    else None
                )
                if _recovered is not None and str(_recovered) == str(target_coid):
                    return self._build_order_status_report(xt_order)
        return None

    async def _generate_fill_reports(
        self,
        command: GenerateFillReports,
    ) -> list[Any]:
        _sync = self._sync_v2_private_aliases if hasattr(self, "_sync_v2_private_aliases") else None
        if callable(_sync):
            _sync()
        if self._xt_trader is None:
            return []
        try:
            # P2 (audit 2026-08-08): wait_for 有界等待 —— 断连时 query_stock_trades
            # 永久挂起会吞默认执行器线程、冻结启动对账 / EOD. 与 P1-2 同口径.
            xt_trades = await asyncio.wait_for(
                _run_rpc_query(self, self._query_stock_trades_sync),
                timeout=_reconcile_query_timeout(self),
            )
        except Exception as e:
            # 第八轮 C1 修复: 查询失败上抛, 对齐持仓路径 XTCS-035 口径 ——
            # 吞成 [] 会把「查询失败」冒充「柜台确认无成交」(fail-open)。
            self._log.warning(f"query_stock_trades 异常: {e}")
            raise RuntimeError(
                f"xttrader: query_stock_trades 异常: {e} —— 查询失败不得冒充空集"
                "（启动对账跳过本 venue）"
            ) from e
        if xt_trades is None:
            raise RuntimeError(
                "xttrader: query_stock_trades 返回 None —— 查询结果未知，不得冒充空集"
            )
        if not xt_trades:
            return []
        reports = []
        for index, xt_trade in enumerate(xt_trades):
            r = self._build_fill_report(xt_trade)
            if r is None:
                raise RuntimeError(f"xttrader: 成交记录 {index} 无法转换，对账结果不完整")
            reports.append(r)
        return reports

    async def _generate_position_status_reports(
        self,
        command: GeneratePositionStatusReports,
    ) -> list[Any]:
        _sync = self._sync_v2_private_aliases if hasattr(self, "_sync_v2_private_aliases") else None
        if callable(_sync):
            _sync()
        if self._xt_trader is None:
            return []
        # 启动竞争修复 (2026-06-29): subscribe 后 MiniQMT 持仓数据可能晚于资产就绪,
        # ``query_stock_positions`` 立即调用常返回空列表 → NT 对账静默丢持仓 →
        # ``net_position=0`` → require_base_position 策略全天空转。
        # 2026-06-30 加固: 1.5s 预算太紧(MiniQMT subscribe 后持仓就绪实测需 3-5s),
        # 加长重试间隔到 1s/2s/3s, 总预算 ~6s, 大概率首轮就拿不到但 2-3 轮能拿到。
        _MAX_RETRIES = 4  # pragma: no mutate
        _RETRY_DELAYS = (1.0, 2.0, 3.0)  # pragma: no mutate
        _last_err: str | None = None
        _all_positions: list[Any] | None = []

        for _attempt in range(1, _MAX_RETRIES + 1):
            try:
                # P2 (audit 2026-08-08): wait_for 有界等待 —— 断连时 query_stock_positions
                # 永久挂起会吞默认执行器线程; 超时按失败进重试/兜底, 不冻结启动对账.
                _t = _reconcile_query_timeout(self)
                _all_positions = await asyncio.wait_for(
                    _run_rpc_query(self, self._query_stock_positions_sync),
                    timeout=_t,
                )
            except Exception as e:
                _last_err = str(e)
            else:
                _last_err = None
                if _all_positions is None:
                    _last_err = "query_stock_positions 返回 None"

            if _all_positions:
                break  # 拿到持仓, 不再重试

            if _attempt < _MAX_RETRIES:
                delay = _RETRY_DELAYS[_attempt - 1]
                self._log.info(
                    "xttrader: query_stock_positions 未就绪 "
                    f"(attempt={_attempt}/{_MAX_RETRIES}, "
                    f"err={_last_err or '返回空列表'}), {delay:.1f}s 后重试"
                )
                await asyncio.sleep(delay)

        if not _all_positions:
            if _last_err:
                # XTCS-035（XTC 一轮，2026-08-18）：重试耗尽且最后一次是**异常**
                # （非柜台真返回空）→ 上抛，与同文件 query_counterparty_trades
                # 的「查询失败上抛，绝不能 catch 成空 [] 冒充确认空仓」口径对齐。
                # NT 侧 LiveExecutionEngine 只对异常把 venue 标记 failed 跳过
                # 持仓对账；返回 [] 会被当作「柜台确认无持仓」—— 若未来打开
                # position_check_interval_secs 会激活「差异 → 生成平仓单」路径
                # （generate_missing_orders 默认 True），查询失败冒充空仓属隐患。
                self._log.warning(f"query_stock_positions 异常: {_last_err}")
                raise RuntimeError(
                    f"xttrader: query_stock_positions {_MAX_RETRIES} 次重试均异常: "
                    f"{_last_err} —— 查询失败不得冒充空仓（启动对账跳过本 venue）"
                )
            self._log.warning(
                "xttrader: query_stock_positions 未返回持仓 "
                f"({_MAX_RETRIES} 次重试均空, err={_last_err or '空列表'}), "
                "net_position 暂为 0 (待 on_stock_position 实时推送补)"
            )
            return []

        self._log.info(f"xttrader: query_stock_positions 返回 {len(_all_positions)} 条持仓")
        reports = []
        for xt_pos in _all_positions:
            from nautilus_trader.model import InstrumentId

            try:
                _iid_str = _xt_stock_code_to_nt_iid_str(getattr(xt_pos, "stock_code", "") or "")
                if not _iid_str:
                    # XA-G4-02 (适配层审计 20260915): MS-B-05 修了订单/成交两处静默
                    # 缺项, 持仓是同型第三处残余 —— 无痕 continue 使该持仓从 NT 对账
                    # 与 PA 快照双双消失(策略 require_base_position 读不到底仓)。
                    self._log.warning(
                        f"xtquant 启动对账持仓代码不可映射, 跳过该条(已留痕): "
                        f"stock_code={getattr(xt_pos, 'stock_code', None)!r}"
                    )
                    continue
                iid = InstrumentId.from_str(_iid_str)
            except Exception as _pos_iid_e:
                self._log.warning(
                    f"xtquant 启动对账持仓 iid 解析异常, 跳过该条(已留痕): "
                    f"stock_code={getattr(xt_pos, 'stock_code', None)!r} err={_pos_iid_e}"
                )
                continue
            # 启动对账同步写入 PA 直销快照, 避免仅等 on_stock_position 推送时
            # 策略 require_base_position 读到空仓。
            try:
                from my_trader_pkg.position.portfolio_access import PortfolioAccess

                try:
                    _vol = int(getattr(xt_pos, "volume", 0) or 0)
                except (TypeError, ValueError):
                    _vol = 0
                try:
                    _cu = int(getattr(xt_pos, "can_use_volume", None) or 0)
                except (TypeError, ValueError):
                    _cu = 0
                try:
                    _mv = float(getattr(xt_pos, "market_value", None) or 0.0)
                except (TypeError, ValueError):
                    _mv = 0.0
                try:
                    _ap = float(getattr(xt_pos, "avg_price", 0.0) or 0.0)
                except (TypeError, ValueError):
                    _ap = 0.0
                if not math.isfinite(_mv):
                    _mv = 0.0
                if not math.isfinite(_ap):
                    _ap = 0.0
                PortfolioAccess.get_instance().update_position_snapshot(
                    str(iid), _vol, _mv, _ap, can_use=_cu if _vol > 0 else 0
                )
            except Exception as _pa_exc:
                self._log.warning(f"对账持仓写入 PortfolioAccess 失败 {iid}: {_pa_exc}")
            r = self._build_position_status_report(iid, xt_pos)
            if r is not None:
                reports.append(r)
        return reports

    async def query_counterparty_trades(self, *, timeout: float = 15.0) -> list[dict[str, Any]]:
        """查询完整柜台成交快照；断连、未知及坏字段均上抛，不返回静默的部分结果。

        方向按 ``side`` → ``order_type`` → ``raw["side"]`` 归一。方向字段整体缺失时
        跳过该行并逐行+汇总留痕（不拖垮整轮 EOD，也不伪造方向）；柜台显式下发不
        认识的方向值（如 ``order_type=999``）仍 fail-closed 上抛 —— 坏数据不是缺省。
        """
        from decimal import Decimal

        from .xttrader_callback import _XtQuantCallback

        if self._xt_trader is None:
            raise RuntimeError("xttrader: 柜台成交查询未连接")
        try:
            xt_trades = await asyncio.wait_for(
                _run_rpc_query(self, self._query_stock_trades_sync), timeout=timeout
            )
        except Exception:
            self._log.warning("query_counterparty_trades: 查询失败/超时，快照未知")
            raise
        if xt_trades is None:
            raise RuntimeError("xttrader: query_stock_trades 返回 None —— 查询结果未知")
        if not isinstance(xt_trades, list):
            raise RuntimeError("xttrader: 柜台成交快照不完整，查询结果不是列表")
        out: list[dict[str, Any]] = []
        skipped_side = 0
        for t in xt_trades:
            try:
                raw_volume = getattr(t, "traded_volume", None)
                quantity = Decimal(str(raw_volume))
                if isinstance(raw_volume, bool) or not quantity.is_finite() or quantity < 0:
                    raise ValueError("成交数量非法")
                if quantity != quantity.to_integral_value():
                    raise ValueError("成交数量不是整数")
                volume = int(quantity)
                if volume == 0:
                    continue
                iid = _xt_stock_code_to_nt_iid_str(getattr(t, "stock_code", "") or "")
                if not iid:
                    raise ValueError("成交代码不可映射")
                side, _side_invalid = resolve_broker_side(t)
                if side is None:
                    if _side_invalid is not None:
                        # 柜台显式给出不认识的方向值：数据语义可疑，保持 fail-closed。
                        raise ValueError(f"成交方向未知({side_unknown_detail(_side_invalid)})")
                    # 方向字段整体缺失（如大QMT 桥早期 DTO 未带 side）：跳过该行。
                    # 为什么不让整批失败：EOD 柜台对账是账户级整轮快照，单行缺字段
                    # 不应把整轮打成未知；为什么跳过而不是猜方向：伪造方向会让买卖/
                    # PnL 反向，比缺一行更危险。逐行留痕 + 末尾汇总计数保证缺口
                    # 可追踪，不静默。
                    skipped_side += 1
                    _skip_tid = getattr(t, "traded_id", None) or getattr(t, "trade_id", None) or "?"
                    self._log.warning(
                        "query_counterparty_trades: 成交方向不可判定, 跳过该行 "
                        f"trade_id={_skip_tid} stock_code={getattr(t, 'stock_code', '') or '?'}"
                    )
                    continue
                raw_price = getattr(t, "traded_price", None)
                price = float(raw_price)
                if isinstance(raw_price, bool) or not math.isfinite(price) or price <= 0:
                    raise ValueError("成交价格非法")
                tid = str(_XtQuantCallback._resolve_trade_id(t))
                order_ref = getattr(t, "order_sysid", "") or getattr(t, "order_id", "") or ""
                tt = int(getattr(t, "traded_time", 0) or 0)
                out.append(
                    {
                        "instrument_id": iid,
                        "side": side,
                        "price": price,
                        "quantity": float(volume),
                        "trade_id": tid,
                        "order_id": str(order_ref),
                        "ts_event": tt * 1_000_000_000 if 0 < tt < 10**12 else tt,
                    }
                )
            except Exception as exc:
                self._log.warning(f"柜台成交快照不完整: {exc}")
                raise RuntimeError("xttrader: 柜台成交快照不完整") from exc
        if skipped_side:
            self._log.warning(
                f"query_counterparty_trades: 共 {skipped_side}/{len(xt_trades)} 笔成交"
                "方向字段缺失已跳过，快照可能缺少这些成交（已逐行留痕）"
            )
        return out

    async def query_counterparty_positions(
        self, *, timeout: float = 15.0
    ) -> dict[str, dict[str, Any]]:
        """查询完整持仓快照；NETTING 非法数量或坏字段不得降零、丢行后返回成功。"""
        from decimal import Decimal

        if self._xt_trader is None:
            raise RuntimeError("xttrader: 柜台持仓查询未连接")
        try:
            xt_positions = await asyncio.wait_for(
                _run_rpc_query(self, self._query_stock_positions_sync), timeout=timeout
            )
        except Exception:
            self._log.warning("query_counterparty_positions: 查询失败/超时，快照未知")
            raise
        if xt_positions is None:
            raise RuntimeError("xttrader: query_stock_positions 返回 None —— 查询结果未知")
        if not isinstance(xt_positions, list):
            raise RuntimeError("xttrader: 柜台持仓快照不完整，查询结果不是列表")
        out: dict[str, dict[str, Any]] = {}
        for p in xt_positions:
            try:
                iid = _xt_stock_code_to_nt_iid_str(getattr(p, "stock_code", "") or "")
                if not iid:
                    raise ValueError("持仓代码不可映射")
                raw_volume = getattr(p, "volume", None)
                quantity = Decimal(str(raw_volume))
                if isinstance(raw_volume, bool) or not quantity.is_finite() or quantity < 0:
                    raise ValueError("NETTING 持仓数量非法")
                if quantity != quantity.to_integral_value():
                    raise ValueError("持仓数量不是整数")
                raw_price = getattr(p, "avg_price", None)
                avg_price = float(raw_price)
                if isinstance(raw_price, bool) or not math.isfinite(avg_price) or avg_price < 0:
                    raise ValueError("持仓均价非法")
                if iid in out:
                    self._log.warning(
                        f"query_counterparty_positions: instrument_id={iid} 重复, 以后入为准"
                    )
                out[iid] = {
                    "long_volume": int(quantity),
                    "short_volume": 0,
                    "avg_price": avg_price,
                }
            except Exception as exc:
                self._log.warning(f"柜台持仓快照不完整: {exc}")
                raise RuntimeError("xttrader: 柜台持仓快照不完整") from exc
        return out

    # ────────────────────────────────────────────────────────────────────────
    # xttrader 同步 query (经 _run_rpc_query 下专用 RPC 池; xttrader 取 StockAccount
    # 对象, 不是 account_id 字符串 — 与 _recover_order_state_after_reconnect 一致).
    # ────────────────────────────────────────────────────────────────────────

    def _query_stock_orders_sync(self):
        acc = StockAccount(self._account_id, "STOCK")
        return self._xt_trader.query_stock_orders(acc)

    def _query_stock_trades_sync(self):
        acc = StockAccount(self._account_id, "STOCK")
        return self._xt_trader.query_stock_trades(acc)

    def _query_stock_positions_sync(self):
        acc = StockAccount(self._account_id, "STOCK")
        return self._xt_trader.query_stock_positions(acc)

    # ────────────────────────────────────────────────────────────────────
    # P2-11 (2026-08-11): broker 通用查询子集（按需映射华鑫 broker_queries）.
    # ────────────────────────────────────────────────────────────────────

    async def query_security(self, symbol: str, timeout: float = 10.0) -> list[dict[str, Any]]:
        """按需映射华鑫 ``query_security`` → xtdata 合约详情."""
        if not symbol:
            return []
        try:
            code = self._resolve_symbol_to_code(symbol)
        except Exception:
            code = str(symbol)
        if not code:
            return []
        from my_trader_pkg.adapters.xtquant.xtdata_snapshot import get_instrument_details

        try:
            details = await asyncio.wait_for(
                asyncio.to_thread(get_instrument_details, [code]),
                timeout=timeout,
            )
        except Exception as e:
            self._log.warning(f"xtquant query_security 失败: {e}")
            return []
        detail = details.get(code) if isinstance(details, dict) else None
        return [dict(detail)] if detail else []

    async def query_trades(self, symbol: str = "", timeout: float = 15.0) -> list[dict[str, Any]]:
        """按需映射华鑫 ``query_trades`` → 柜台成交查询（可带标的过滤）."""
        trades = await self.query_counterparty_trades(timeout=timeout)
        if not symbol:
            return trades
        try:
            code = self._resolve_symbol_to_code(symbol)
        except Exception:
            code = str(symbol)
        symbol6 = str(code).split(".")[0]
        return [t for t in trades if str(t.get("instrument_id", "")).split(".")[0] == symbol6]

    async def query_trading_fee(self, timeout: float = 10.0) -> list[dict[str, Any]]:
        """QMT 无独立费用查询接口；费用随成交回报 ``commission`` 字段下发."""
        self._log.info(
            "xtquant query_trading_fee: QMT 无独立费用查询，费用在成交回报 commission 字段"
        )
        return []

    async def query_investor(self, timeout: float = 10.0) -> list[dict[str, Any]]:
        """P3-B6: 按需映射华鑫 ``query_investor`` → ``query_stock_asset``."""
        if (self._xt_trader if hasattr(self, "_xt_trader") else None) is None:
            return []

        def _sync() -> Any:
            acc = StockAccount(self._account_id, "STOCK")
            return self._xt_trader.query_stock_asset(acc)

        try:
            asset = await asyncio.wait_for(_run_rpc_query(self, _sync), timeout=timeout)
        except Exception as e:
            self._log.warning(f"xtquant query_investor 失败: {e}")
            return []
        if asset is None:
            return []

        # 第八轮 C1b: 旧实现五字段共用一个 except —— 任一字段解析失败即整体
        # 清零（fail-open 方向 + 慢错无痕）; 改逐字段独立解析。
        def _f(name: str) -> float:
            try:
                return float(getattr(asset, name, 0.0) or 0.0)
            except (TypeError, ValueError):
                return 0.0

        cash = _f("cash")
        frozen = _f("frozen_cash")
        market_value = _f("market_value")
        total_asset = _f("total_asset")
        # profit 不在官方 XtAsset 字段表（docs/xttrader.md 资产表止于
        # fetch_balance）—— 恒 0.0, 保留键位兼容华鑫映射消费方。
        profit = 0.0
        return [
            {
                "account_id": str(getattr(asset, "account_id", "") or ""),
                "available_fund": cash,
                "frozen_cash": frozen,
                "market_value": market_value,
                "total_asset": total_asset,
                "profit": profit,
            }
        ]

    async def query_order_action(self, timeout: float = 15.0) -> list[dict[str, Any]]:
        """P3-B6: 按需映射华鑫 ``query_order_action`` → ``query_stock_orders``."""
        try:
            orders = await asyncio.wait_for(
                _run_rpc_query(self, self._query_stock_orders_sync),
                timeout=timeout,
            )
        except Exception as e:
            self._log.warning(f"xtquant query_order_action 失败: {e}")
            return []
        if orders is None:
            raise RuntimeError(
                "xttrader: query_stock_orders 返回 None —— 查询结果未知，不得冒充空集"
            )
        out: list[dict[str, Any]] = []
        for o in orders:
            try:
                price = float(getattr(o, "price", 0.0) or 0.0)
                volume = int(getattr(o, "volume", 0) or 0)
            except (TypeError, ValueError):
                price, volume = 0.0, 0
            out.append(
                {
                    "order_id": getattr(o, "order_id", None),
                    "order_status": getattr(o, "order_status", None),
                    "stock_code": str(getattr(o, "stock_code", "") or ""),
                    "order_side": getattr(o, "order_side", None),
                    "order_type": getattr(o, "order_type", None),
                    "price": price,
                    "volume": volume,
                    "order_remark": str(getattr(o, "order_remark", "") or ""),
                }
            )
        return out

    # ────────────────────────────────────────────────────────────────────────
    # xttrader Object → NT Report 字段映射 helpers
    # ────────────────────────────────────────────────────────────────────────

    # 大文件棘轮拆分 (2026-09-14): 桥接主体搬至 xttrader_status_map,
    # 类属性保留再导出 (既有调用面 / 测试替身直接赋值不受影响).
    _map_xt_status_to_nt = staticmethod(xt_status_to_nt)

    def _build_order_status_report(self, xt_order) -> Any | None:
        from nautilus_trader.core import UUID4
        from nautilus_trader.model import OrderStatusReport
        from nautilus_trader.model import (
            OrderSide,
            OrderType,
            TimeInForce,
        )
        from nautilus_trader.model import (
            InstrumentId,
            VenueOrderId,
        )
        from nautilus_trader.model import Price, Quantity

        from .xttrader_client import _recover_client_order_id

        try:
            # BUG-T6 修复: 优先从 NT cache 查找订单的原始 instrument_id（交易所 venue），
            # 保持与实时回调路径 on_stock_order 的 venue 一致，避免 NT Order.apply 冲突
            _stock_code = getattr(xt_order, "stock_code", "") or ""
            _order_id_raw = getattr(xt_order, "order_id", None)
            _coid = (
                _recover_client_order_id(
                    self, _order_id_raw, getattr(xt_order, "order_remark", None)
                )
                if _order_id_raw is not None
                else None
            )
            _cached_order = None
            if _coid is not None:
                with contextlib.suppress(Exception):
                    _cached_order = self._cache.order(_coid)
            if _cached_order is not None:
                iid = _cached_order.instrument_id
            else:
                # 动态审计 (2026-06-16) 同根修复: cache miss 时 fallback 走
                # 交易所 venue（方案 A，``_xt_stock_code_to_nt_iid_str`` 已指向
                # ``xt_stock_code_to_nt_exchange_iid``），勿改回 .XTQUANT。
                _iid_str = _xt_stock_code_to_nt_iid_str(_stock_code)
                if not _iid_str:
                    # MS-B-05 (2026-09-14): 对账项构建失败须留痕 —— 原静默
                    # return None 三行无日志, 缺字段/缺行无人可查
                    self._log.warning(
                        "xtquant 对账项构建失败(无交易所映射), 跳过: stock_code=%r", _stock_code
                    )
                    return None
                iid = InstrumentId.from_str(_iid_str)
        except Exception:
            # MS-B-05 (2026-09-14): 构建异常留痕 (同上)
            self._log.warning(
                "xtquant 对账项构建异常, 跳过: stock_code=%r", _stock_code, exc_info=True
            )
            return None

        # xtq-通道审计 R2 独立复审修复 (2026-06-17, P1): 字段解析加独立 try/except,
        # 对齐 _build_position_status_report L2423-2427 的同款保护模式, 防止 xtquant SDK
        # 返回非数字字符串 (如 "N/A") 致 int()/float() ValueError 向上传播 → 整个批处理失败.
        try:
            order_volume = int(getattr(xt_order, "order_volume", 0) or 0)
        except (TypeError, ValueError):
            order_volume = 0
        try:
            traded_volume = int(getattr(xt_order, "traded_volume", 0) or 0)
        except (TypeError, ValueError):
            traded_volume = 0
        try:
            price = float(getattr(xt_order, "price", 0.0) or 0.0)
        except (TypeError, ValueError):
            price = 0.0

        sysid_raw = getattr(xt_order, "order_sysid", "") or ""
        order_id_raw = getattr(xt_order, "order_id", None)
        # xtq-通道审计修复 (2026-06-18): reconcile 路径须与实时回调路径共用
        # _resolve_venue_order_id, 优先复用 NT cache / _coid_to_void 中已登记的
        # venue_order_id, 否则 PENDING 占位与真实 sysid 不一致致 NT Order.apply 冲突.
        if _coid is not None:
            void = self._resolve_venue_order_id(_coid, sysid_raw, order_id_raw)
        elif sysid_raw:
            void = VenueOrderId(str(sysid_raw))
        elif order_id_raw is not None:
            void = VenueOrderId(f"PENDING-{order_id_raw}")
        else:
            return None

        # R3-9 修复: order_id_raw 是柜台委托编号; 还原 NT client_order_id (恢复路径
        # _oid_to_coid 多已清空, 主要靠 order_remark 回放), 否则报告 client_order_id 错位.
        # 上面 instrument 解析时已恢复 _coid, 这里直接复用.
        coid = _coid

        # 方向归一（side → order_type → raw["side"]，见 xttrader_side）：大QMT
        # OrderDTO 只有 side；未知方向仍 fail-closed，不静默默认 SELL。
        xt_side, _side_invalid = resolve_broker_side(xt_order)
        if xt_side is None:
            self._log.warning(f"OrderStatusReport: {side_unknown_detail(_side_invalid)}, 跳过")
            return None
        side = OrderSide.BUY if xt_side == "BUY" else OrderSide.SELL

        ts = self._clock.timestamp_ns()
        # XT-29 (2026-08-16): ts_accepted 优先柜台报单时间（XtOrder.order_time，
        # epoch 秒）—— 恒用查询时刻会把「重放旧单」排到真实推送之后，跨次
        # reconcile 的 ts 单调性依赖钳位表而本路径未覆盖。缺失/非法回退本地时钟。
        _ot = getattr(xt_order, "order_time", 0) or 0
        try:
            _broker_ts = int(_ot) * 1_000_000_000 if int(_ot) > 0 else ts
        except (TypeError, ValueError):
            _broker_ts = ts
        if order_volume <= 0 or traded_volume < 0:
            self._log.warning(
                f"OrderStatusReport: 非法数量 order_volume={order_volume}, "
                f"traded_volume={traded_volume}, 跳过"
            )
            return None
        try:
            return OrderStatusReport(
                account_id=_report_account_id(self),
                instrument_id=_report_instrument_id(iid),
                venue_order_id=void,
                order_side=side,
                order_type=OrderType.LIMIT if price > 0 else OrderType.MARKET,
                time_in_force=TimeInForce.DAY,
                order_status=self._map_xt_status_to_nt(
                    getattr(xt_order, "order_status", 0),
                ),
                quantity=Quantity.from_int(max(order_volume, 0)),
                filled_qty=Quantity.from_int(max(traded_volume, 0)),
                report_id=UUID4(),
                ts_accepted=_broker_ts,
                ts_last=ts,
                ts_init=ts,
                client_order_id=coid,
                # A-B1 (audit m3 2026-06-16): 与 on_stock_trade 推送路径走同一收敛逻辑
                # (_format_with_precision), 避免浮点污染 (如 9.120000000000001) 致
                # Price.from_str 抛 ValueError 被 except 吞 → 整个 report 静默 return None.
                price=(
                    Price.from_str(
                        _format_with_precision(float(price), _str_decimal_precision(float(price)))
                    )
                    if price > 0
                    else None
                ),
            )
        except Exception as e:
            self._log.warning(f"OrderStatusReport 构造失败: {e}")
            return None

    def _build_fill_report(self, xt_trade) -> Any | None:
        from nautilus_trader.core import UUID4
        from nautilus_trader.model import FillReport
        from nautilus_trader.model import Currency

        CNY = Currency.from_str("CNY")
        from ._nt_compat import LiquiditySide, OrderSide
        from nautilus_trader.model import (
            InstrumentId,
            VenueOrderId,
        )
        from nautilus_trader.model import Money, Price, Quantity

        from .xttrader_callback import _XtQuantCallback
        from .xttrader_client import _recover_client_order_id

        try:
            # 方案 A: 成交报告与持仓/下单同用交易所 venue（别名指向
            # xt_stock_code_to_nt_exchange_iid）。勿改回 .XTQUANT。
            _iid_str = _xt_stock_code_to_nt_iid_str(getattr(xt_trade, "stock_code", "") or "")
            if not _iid_str:
                # MS-B-05 (2026-09-14): 成交对账项构建失败须留痕
                self._log.warning(
                    "xtquant 成交对账项构建失败(无交易所映射), 跳过: stock_code=%r",
                    getattr(xt_trade, "stock_code", ""),
                )
                return None
            iid = InstrumentId.from_str(_iid_str)
        except Exception:
            # MS-B-05 (2026-09-14): 构建异常留痕 (同上)
            self._log.warning(
                "xtquant 成交对账项构建异常, 跳过: stock_code=%r",
                getattr(xt_trade, "stock_code", ""),
                exc_info=True,
            )
            return None

        # xtq-通道审计 R2 独立复审修复 (2026-06-17, P1): 字段解析加独立 try/except,
        # 对齐 _build_position_status_report L2423-2427 的同款保护模式.
        try:
            traded_volume = int(getattr(xt_trade, "traded_volume", 0) or 0)
        except (TypeError, ValueError):
            traded_volume = 0
        try:
            traded_price = float(getattr(xt_trade, "traded_price", 0.0) or 0.0)
        except (TypeError, ValueError):
            traded_price = 0.0
        if traded_volume <= 0:
            return None
        if not (traded_price > 0 and math.isfinite(traded_price)):
            # rc8 的 FillReport.last_px 是必填 Price（不再是 Optional）：
            # 0/负/NaN 成交价在 NT 侧无合法表达，构造必失败。此处显式失败关闭
            # （与实时回调同口径：无效价整笔拒收并留痕），不静默填零价污染成本。
            self._log.warning(
                f"FillReport: 无效成交价 traded_price={traded_price!r} "
                f"(stock_code={getattr(xt_trade, 'stock_code', '?')}), 跳过"
            )
            return None

        sysid_raw = getattr(xt_trade, "order_sysid", "") or ""
        order_id_raw = getattr(xt_trade, "order_id", None)
        # R3-9 修复: 同 _build_order_report, 先还原 NT client_order_id, 供下方复用.
        coid = (
            _recover_client_order_id(self, order_id_raw, getattr(xt_trade, "order_remark", None))
            if order_id_raw is not None
            else None
        )
        # xtq-通道审计修复 (2026-06-18): reconcile 路径须与实时回调路径共用
        # _resolve_venue_order_id, 优先复用 NT cache / _coid_to_void 中已登记的
        # venue_order_id, 否则 PENDING 占位与真实 sysid 不一致致 NT Order.apply 冲突.
        if coid is not None:
            void = self._resolve_venue_order_id(coid, sysid_raw, order_id_raw)
        elif sysid_raw:
            void = VenueOrderId(str(sysid_raw))
        elif order_id_raw is not None:
            void = VenueOrderId(f"PENDING-{order_id_raw}")
        else:
            return None

        ts = self._clock.timestamp_ns()
        # R3-5 对齐 (audit round3 2026-05-29): 复用推送路径 _resolve_trade_id 合成成交编号——
        # 有真实 traded_id 直接用; 缺失时走**确定性内容键** XT-<order_id>-<vol>-<px>, 不含
        # 处理时刻时钟 ts. 否则迅投重连重推 / 多次 reconcile / 重启重建同一笔成交会因 ts
        # 不同合成出不同 trade_id → NT 无法按 trade_id 去重 → 同一成交 apply 两次 →
        # Position 翻倍(资金风险). 内容键合成逻辑唯一权威源在 _resolve_trade_id.
        tid = _XtQuantCallback._resolve_trade_id(xt_trade)

        # 方向归一（见 xttrader_side）：大QMT TradeDTO 只有 side，旧实现只读
        # order_type，启动期 cache 空 → 每笔 None → mass status 整轮失败。
        # 方向不可判定仍保留既有 NT cache 回退；cache 也 miss 才 None + warning。
        xt_side, _side_invalid = resolve_broker_side(xt_trade)
        if xt_side is not None:
            side = OrderSide.BUY if xt_side == "BUY" else OrderSide.SELL
        else:
            # 未知方向: 尝试从 NT cache 回退 side (镜像实时路径 _fill_side)
            try:
                _cached = self._cache.order(coid) if coid is not None else None
                _cached_side = getattr(_cached, "side", None) if _cached is not None else None
            except Exception:
                _cached_side = None
            if _cached_side is not None:
                side = _cached_side
                # 注意: self._log 是 NT Component 的 Cython Logger, 只收 (message, color),
                # 传 %-风格多参会抛 TypeError(info() takes at most 2 positional arguments)。
                # 必须用 f-string 单参(对齐本文件其余 self._log.X(f"...") 及下方 else 分支)。
                self._log.info(
                    f"FillReport: {side_unknown_detail(_side_invalid)}, "
                    f"从 NT cache 回退 side={side} (coid={coid})"
                )
            else:
                self._log.warning(
                    f"FillReport: {side_unknown_detail(_side_invalid)} "
                    f"且 cache miss (coid={coid}), 跳过"
                )
                return None

        try:
            return FillReport(
                account_id=_report_account_id(self),
                instrument_id=_report_instrument_id(iid),
                venue_order_id=void,
                trade_id=tid,
                order_side=side,
                last_qty=Quantity.from_int(traded_volume),
                # A-B1 (audit m3 2026-06-16): 与推送路径/OrderStatusReport 一致,
                # 走 _format_with_precision 收敛浮点污染 (e.g. 9.120000000000001)
                # 避免 Price.from_str 抛 ValueError 致整个 FillReport 被 except 吞.
                last_px=(
                    Price.from_str(
                        _format_with_precision(
                            float(traded_price),
                            _str_decimal_precision(float(traded_price)),
                        )
                    )
                    if traded_price > 0
                    else None
                ),
                # P2-b (audit round5 修): 用 _extract_trade_commission 提取真实费用 (佣金+印花税+
                # 过户费), 而非硬编码 0 —— 否则 reconcile/重启恢复路径的 fill 费用恒 0, 与推送路径
                # (on_stock_trade 已用同一 helper) 不一致, EOD 对账少计交易成本。缺字段时兜底 0。
                commission=(
                    _XtQuantCallback._extract_trade_commission(xt_trade) or Money(0.0, CNY)
                ),
                liquidity_side=LiquiditySide.NO_LIQUIDITY_SIDE,
                report_id=UUID4(),
                ts_event=ts,
                ts_init=ts,
                client_order_id=coid,
            )
        except Exception as e:
            self._log.warning(f"FillReport 构造失败: {e}")
            return None

    def _build_position_status_report(self, instrument_id, xt_pos) -> Any | None:
        from nautilus_trader.core import UUID4
        from nautilus_trader.model import PositionStatusReport
        from nautilus_trader.model import PositionSide
        from nautilus_trader.model import Quantity

        volume_raw = getattr(xt_pos, "volume", 0)
        try:
            volume = int(volume_raw or 0)
        except (TypeError, ValueError):
            volume = 0

        if volume > 0:
            side = PositionSide.LONG
        elif volume < 0:
            # D-4 修复 (audit 2026-05-29): NETTING A 股现金账户不可能持有 SHORT,
            # 负 volume 是 SDK 异常 / 对接错位. 拒写 NT cache, 避免下游按假 SHORT
            # 决策(如错误开 BUY 试图"平 SHORT"). 节流诊断而非静默.
            self._log.error(
                f"xtquant 持仓返回负 volume={volume} (NETTING 现金账户不可能 SHORT), "
                f"拒写 PositionStatusReport: inst={instrument_id}"
            )
            return None
        else:
            side = PositionSide.FLAT
            # 诊断日志: 持仓量为 0 时记录 (可能为 MiniQMT 未就绪或真实空仓)
            self._log.info(
                f"xtquant 持仓 volume=0 (FLAT), inst={instrument_id}, "
                f"stock_code={getattr(xt_pos, 'stock_code', '?')}"
            )

        # 持仓成本均价(开仓均价)→ NT ExecEngine 对账据此算未实现盈亏 / NAV / 日亏。
        # xtquant 持仓对象带 ``avg_price``(adapter 别处已用,如 on_stock_position L1223 /
        # 持仓快照 L2331);此前 _build_position_status_report 漏带 → NT 对账报
        # "position report lacks average price information",把整仓成本记成 0.00 →
        # 未实现盈亏 / NAV / DailyLossGuard 全失真(显示巨额假盈利、深度浮亏不可见)。
        # 缺失 / 非有限(NaN/inf)/ <=0 一律落 None,让 NT 回退 last-quote —— 绝不用 0 当
        # 成本(回退是降级、0 是错误数据)。NaN:`_avg > 0` 即为 False 天然排除;+inf 显式排除。
        from decimal import Decimal, InvalidOperation

        avg_px_open: Any = None
        # 大QMT 例外（2026-12-02 真机）：柜台均价含费（10.17010162 vs 成交价 10.16），NT 启动对账
        # 要求「恢复成本 == 上报均价」逐分相等，否则 LiveNode 以
        # "position recovery did not restore the reported average entry price" 中止。
        # 改报 None 由 fill 派生成本估值，成本/浮盈展示走 PortfolioAccess 快照；直连不改。
        if not (hasattr(self, "_execution_port") and self._execution_port is not None):
            try:
                _avg = float(getattr(xt_pos, "avg_price", 0.0) or 0.0)
                if _avg > 0 and _avg != float("inf"):
                    avg_px_open = Decimal(str(_avg))
            except (TypeError, ValueError, InvalidOperation):
                avg_px_open = None
        ts = self._clock.timestamp_ns()
        try:
            return PositionStatusReport(
                account_id=_report_account_id(self),
                instrument_id=_report_instrument_id(instrument_id),
                position_side=side,
                quantity=Quantity.from_int(abs(volume)),
                report_id=UUID4(),
                ts_last=ts,
                ts_init=ts,
                avg_px_open=avg_px_open,
            )
        except Exception as e:
            self._log.warning(f"PositionStatusReport 构造失败: {e}")
            return None
