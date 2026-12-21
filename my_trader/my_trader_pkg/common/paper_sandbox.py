"""NT Sandbox 纸面撮合共享接线 —— 引擎与计划任务单源.

``run_hft_engine --paper / --paper-real`` 与 ``run_paper_portfolio`` 共用:

- 佣金 / 印花税 bps (CommissionManager + 环境覆盖)
- Sandbox ``OrderFilled`` → ``DailyTradeJournal`` (佣金 + 卖出单向印花税)
- Cache 行情快照 (给 ``PositionCapGate.quote_fn``)
- 按 venue 发现 Sandbox exec client
- ``submit_order`` 上挂高级池 position_cap
- 多账户资金灌入 ``PortfolioAccess``

NT 已复用: 原生 Sandbox / ``MakerTakerFeeModel`` / ``LiveRiskEngine`` / Cache ``Position``。
PF/LT 提交守卫唯一入口是 ``paper_native_guard``；本模块不保留旧client方法补丁。
A 股必须自研: 卖出印花税、累计敞口 cap、T+1 / 涨跌停 / fat-finger
(仍走既有守卫, 本模块不重造).
"""

from __future__ import annotations

import contextlib
import datetime as _dt
import logging
import math
import threading
import types
import uuid
from pathlib import Path
from decimal import Decimal
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.paper_cache_journal import PaperCacheJournalBinding
from my_trader_pkg.env_utils import env_float, env_str_raw

logger = logging.getLogger("paper.sandbox")

_paper_journal_lock = threading.RLock()
_paper_journal_sessions: dict[Path, Path] = {}
_paper_journal_failed: set[Path] = set()


#: NT 启动对账合成单的标记（R2-02 防双记口径）—— 三个判据同源，见 ``is_reconciliation_fill``。
RECONCILIATION_TAG = "RECONCILIATION"
EXTERNAL_STRATEGY_ID = "EXTERNAL"


def is_reconciliation_fill(event: Any, cache: Any = None) -> bool:
    """判断成交事件是否为 NT 启动对账**合成**单（R2-02 防双记，2026-09-19）.

    背景：paper 跨日恢复走 NT 官方启动对账（``PositionStatusReport`` →
    引擎合成 RECONCILIATION 对账单）。合成单以 ``OrderFilled`` 形态流上
    ``events.order.*``，与真实成交同主题 —— 不过滤就会把「恢复持仓」当
    「新买入」再记一遍 journal，账本翻倍。

    判据（按权威度，命中任一即认定，**只增不减**；禁按「成交时间靠近启动期」
    这类脆弱特征过滤）：

    1. ``event.reconciliation is True`` —— NT 原生标识（1.231 实测：
       ``OrderFilled`` 有 ``reconciliation: bool = False`` 字段，
       ``live/execution_engine.py:3608`` 合成时置 True）；
    2. ``strategy_id.value == "EXTERNAL"`` —— 合成单恒为外部策略身份
       （同一处 :3563 同时打 ``tags=["RECONCILIATION"]``）；
    3. ``cache.order(client_order_id).tags`` 含 ``RECONCILIATION`` —— 设计
       §3.7 的兜底判据（需要 cache，缺省不查）。

    注：判据 1 是对设计文档 §3.7（只列 2/3）的**加强**，方向与「禁伪造 /
    防双记」红线一致；不会误伤正常成交（撮合成交 ``reconciliation=False``）。
    """
    if getattr(event, "reconciliation", False) is True:
        return True
    strategy_id = getattr(event, "strategy_id", None)
    if str(getattr(strategy_id, "value", strategy_id) or "") == EXTERNAL_STRATEGY_ID:
        return True
    if cache is None:
        return False
    try:
        order = cache.order(getattr(event, "client_order_id", None))
    except Exception:  # cache 未命中/异常不改变判定方向（返回 False; BLE001 已全局 ignore）
        return False
    tags = getattr(order, "tags", None) or ()
    return RECONCILIATION_TAG in set(tags)


def sandbox_fee_bps() -> tuple[float, float]:
    """paper 仿真费率 (佣金 bps, 印花税 bps).

    权威源 ``CommissionManager`` + ``MT_PAPER_COMMISSION_BPS`` /
    ``MT_PAPER_STAMP_TAX_BPS`` 覆盖. 印花税禁止静默变 0: manager 估不出
    时回退 5 bps (A 股现行卖出单向印花税口径).

    I-P2-02 同型 (2026-09-16): 权威源**不可用**时 **fail-closed** 抛
    ``RuntimeError``, 不再降级到硬编码费率 (权威表明令「哪怕 fallback」);
    env override 与「负值 / 非有限回退到 manager 值」的钳制逻辑保持不变。
    """
    try:
        from my_trader_pkg.configs.commission import get_commission_manager

        mgr = get_commission_manager()
        rate, _ = mgr.get_rate("SSE_STOCK")
        default_comm_bps = round(rate * 10000, 2)
        stamp = mgr.estimate_stamp_tax(10000.0, "SELL", "SSE_STOCK") / 10000.0
        default_stamp_bps = round(stamp * 10000, 2) if stamp > 0 else 5.0
    except Exception as e:
        # I-P2-02 同型 (2026-09-16): 删除降级到硬编码 1.5 / 5.0 bps 的 fallback ——
        # 权威表 authority_sources.md 明令「禁止任何模块硬编码费率常量, 哪怕 fallback」;
        # 权威源不可用时 fail-closed 显式报错, 与 engine/node_builder.py 的
        # 纸交易费率配置构建 (I-P2-02, 2026-08-29) 完全对齐。
        raise RuntimeError(
            "CommissionManager 不可用, 拒绝给出 paper 仿真费率 (禁止硬编码费率 fallback)"
        ) from e
    comm = env_float("MT_PAPER_COMMISSION_BPS", default_comm_bps)
    stamp = env_float("MT_PAPER_STAMP_TAX_BPS", default_stamp_bps)
    # 负值/非有限直通会让 journal 记负佣金；禁止静默钳到 0。
    if not math.isfinite(comm) or comm < 0:
        comm = default_comm_bps
    if not math.isfinite(stamp) or stamp < 0:
        stamp = default_stamp_bps
    return (comm, stamp)


def sandbox_min_commission() -> float:
    """单笔最低佣金（元）。权威 ``CommissionManager.get_rate`` 的 min。

    J57-07 (2026-09-22): 对齐同模块 ``sandbox_fee_bps`` 的 I-P2-02 fail-closed
    裁决 —— 权威源**不可用**时抛 ``RuntimeError``, 不再静默回落硬编码缺省
    (旧实现一模块两种降级语义)。权威给出**非法值** (bool/非有限/负) 时仍回落
    ``DEFAULT_MIN_COMMISSION`` —— 该常量是权威模块 (configs/commission.py)
    自身声明的缺省, 回落显式打 WARNING。
    """
    try:
        from my_trader_pkg.configs.commission import get_commission_manager

        _rate, minimum = get_commission_manager().get_rate("SSE_STOCK")
    except Exception as e:
        raise RuntimeError(
            "CommissionManager 不可用, 拒绝给出 paper 最低佣金 (禁止硬编码费率 fallback)"
        ) from e
    value = float(minimum)
    if isinstance(minimum, bool) or not math.isfinite(value) or value < 0:
        from my_trader_pkg.configs.commission import DEFAULT_MIN_COMMISSION

        logger.warning(
            "CommissionManager 返回非法最低佣金 %r, 显式回落 DEFAULT_MIN_COMMISSION=%s",
            minimum,
            DEFAULT_MIN_COMMISSION,
        )
        return float(DEFAULT_MIN_COMMISSION)
    return value


def quote_snapshot_from_cache(cache: Any, instrument_id_str: str) -> dict[str, Any] | None:
    """NT Cache 最新 QuoteTick → PositionCapGate 所需 dict.

    无 tick / 买卖价都无效时返回 None, 闸门 fail-closed.
    """
    from nautilus_trader.model import InstrumentId

    try:
        iid = InstrumentId.from_str(str(instrument_id_str))
    except Exception:
        return None
    tick = None
    with contextlib.suppress(Exception):
        tick = cache.quote(iid)
    if tick is None:
        return None
    from my_trader_pkg.common.quote_utils import is_valid_price

    raw_bid = getattr(tick, "bid_price", None)
    raw_ask = getattr(tick, "ask_price", None)
    bid = float(raw_bid) if raw_bid is not None and is_valid_price(raw_bid) else 0.0
    ask = float(raw_ask) if raw_ask is not None and is_valid_price(raw_ask) else 0.0
    last = (bid + ask) / 2.0 if bid > 0 and ask > 0 else (ask if ask > 0 else bid)
    # NaN<=0 为 False，必须走 is_valid_price，否则脏价快照会进 PositionCapGate
    if not is_valid_price(last):
        return None
    return {
        "instrument_id": str(iid),
        "bid_price": bid,
        "ask_price": ask,
        "last_price": last,
    }


def quote_fn_from_cache(cache: Any) -> Any:
    """返回 ``instrument_id_str -> quote dict | None`` 闭包."""

    def _quote(instrument_id_str: str) -> dict[str, Any] | None:
        return quote_snapshot_from_cache(cache, instrument_id_str)

    return _quote


def _sandbox_fill_fee(notional: Decimal, sell: bool, fees: tuple[float, float, float]) -> Decimal:
    comm_bps, stamp_bps, min_comm = fees
    fee = max(notional * (Decimal(str(comm_bps)) / Decimal("10000")), Decimal(str(min_comm)))
    return fee + notional * (Decimal(str(stamp_bps)) / Decimal("10000")) if sell else fee


def wire_sandbox_fill_journal(
    *,
    cache: Any,
    journal: Any = None,
    trade_date: _dt.date | None = None,
) -> PaperCacheJournalBinding:
    """建立唯一原生缓存journal绑定；调用者在节点loop监督poll并在停机前flush。"""
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

    begin_paper_journal_session()
    return PaperCacheJournalBinding(
        cache,
        get_daily_journal() if journal is None else journal,
        trade_date or now_cn().date(),
        fees=(*sandbox_fee_bps(), sandbox_min_commission()),
        fee_fn=_sandbox_fill_fee,
        reconciliation_filter=is_reconciliation_fill,
        mark_degraded=mark_paper_journal_degraded,
    )


def _reject_sandbox_order(client: Any, command: Any, reason: str) -> None:
    """cap 闸拒单: 发 NT ``OrderRejected``, 不进 Sandbox 撮合引擎."""
    order = getattr(command, "order", None)
    if order is None or not hasattr(client, "generate_order_rejected"):
        return
    ts = 0
    clock = getattr(client, "clock", None)
    if clock is None and hasattr(client, "_clock"):
        clock = client._clock
    if clock is not None:
        with contextlib.suppress(Exception):
            ts = int(clock.timestamp_ns())
    client_order_id = getattr(order, "client_order_id", None) or getattr(
        command, "client_order_id", None
    )
    client.generate_order_rejected(
        strategy_id=command.strategy_id,
        instrument_id=order.instrument_id,
        client_order_id=client_order_id,
        reason=reason or "POSITION_CAP",
        ts_event=ts,
    )


def paper_journal_degraded_marker_path() -> Path:
    """返回 paper journal 持久化降级标记路径。"""
    raw = env_str_raw("MT_STATE_DB", "").strip()
    db_path = Path(raw) if raw else Path("data/paper_state/hx_state_paper.db").resolve()
    return db_path.with_name(db_path.name + ".journal-degraded.json").resolve()


def _paper_journal_active_paths(marker: Path) -> list[Path]:
    try:
        return [p for p in marker.parent.iterdir() if p.name.startswith(marker.name + ".active.")]
    except FileNotFoundError:
        return []


def begin_paper_journal_session() -> None:
    """接线前耐久预留证据；异常退出或记账失败均需人工对账。"""
    marker = paper_journal_degraded_marker_path()
    with _paper_journal_lock:
        if marker in _paper_journal_sessions and marker not in _paper_journal_failed:
            return
        assert_paper_journal_healthy()
        active = marker.with_name(marker.name + ".active." + uuid.uuid4().hex)
        try:
            atomic_write_json(active, {"status": "JOURNAL_ACTIVE"}, durable=True)
        except OSError as exc:
            raise RuntimeError(f"JOURNAL_DEGRADED: 无法预留记账证据 {active}") from exc
        _paper_journal_sessions[marker] = active


def end_paper_journal_session(
    *,
    node_handle: Any,
    node_task: Any,
    journal_binding: PaperCacheJournalBinding,
    execution_drained: bool,
) -> bool:
    """核实原生节点STOPPED、任务正常结束及唯一缓存观察者补尾后收尾。"""
    from nautilus_trader.live import NodeState

    try:
        if (
            execution_drained is not True
            or not journal_binding.clean
            or journal_binding.failed
            or node_handle.state != NodeState.STOPPED
            or not node_task.done()
            or node_task.cancelled()
            or node_task.cancelling()
            or node_task.exception() is not None
        ):
            logger.warning("paper journal 停机终态未确认，保留会话证据")
            return False
    except Exception as exc:
        logger.warning("paper journal 停机终态读取失败，保留会话证据: %s", exc)
        return False
    marker = paper_journal_degraded_marker_path()
    with _paper_journal_lock:
        active = _paper_journal_sessions.pop(marker, None)
        if active is None:
            return False
        if marker in _paper_journal_failed:
            return False
        try:
            active.unlink()
        except OSError as exc:
            logger.critical("paper journal 会话证据清理失败，保留拒启状态: %s", exc)
            return False
        return True


def mark_paper_journal_degraded(error: Any, *, trade_id: str = "") -> None:
    """原子写入持久化降级标记；撮合继续，但下次启动 fail-closed。"""
    marker = paper_journal_degraded_marker_path()
    with _paper_journal_lock:
        _paper_journal_failed.add(marker)
    payload = {
        "status": "JOURNAL_DEGRADED",
        "reason": "persist_failed",
        "error": f"{type(error).__name__}: {error}",
        "trade_id": trade_id,
        "recorded_at": _dt.datetime.now(_dt.UTC).isoformat(),
    }
    try:
        # 该标记决定下次启动是否 fail-closed：使用公共原子写并启用耐久模式，
        # 同时避免固定 .tmp 文件在并发降级事件间互相覆盖。
        atomic_write_json(marker, payload, durable=True)
    except Exception as exc:
        # 此函数常在成交事件处理器的异常路径中调用；标记写失败不得把原异常
        # 替换成二次异常并逃逸 msgbus。critical 日志保留人工处置证据。
        logger.critical("paper journal 降级标记写入失败: %s (%s)", marker, exc)
        return
    logger.critical("paper journal 已降级，下一次启动将阻止交易: %s", marker)


def assert_paper_journal_healthy() -> None:
    """启动前检查 journal 降级标记；人工核对清除前拒绝启动。"""
    marker = paper_journal_degraded_marker_path()
    with _paper_journal_lock:
        try:
            degraded = (
                marker in _paper_journal_failed
                or marker.exists()
                or bool(_paper_journal_active_paths(marker))
            )
        except OSError as exc:
            raise RuntimeError(f"JOURNAL_DEGRADED: 无法读取记账证据 {marker}") from exc
        if degraded:
            raise RuntimeError(f"JOURNAL_DEGRADED: 请停止引擎并完成人工对账后清除 {marker}")


def clear_paper_journal_degraded() -> None:
    """人工完成对账后清除降级标记；不自动清除。"""
    marker = paper_journal_degraded_marker_path()
    with _paper_journal_lock:
        if marker in _paper_journal_sessions:
            raise RuntimeError("JOURNAL_DEGRADED: 请先停止当前 paper 会话再清除证据")
        for path in [marker, *_paper_journal_active_paths(marker)]:
            with contextlib.suppress(FileNotFoundError):
                path.unlink()
        _paper_journal_failed.discard(marker)


def sandbox_fee_reconciliation(cache: Any, *, trade_date: _dt.date | None = None) -> dict[str, Any]:
    """日报和L1业务资金复用同一费用差额；原生账户只读保留。"""
    from my_trader_pkg.common.paper_funds_projection import fee_reconciliation
    from my_trader_pkg.common.tz_utils import now_cn

    return fee_reconciliation(
        cache,
        trade_date=trade_date or now_cn().date(),
        fees=(*sandbox_fee_bps(), sandbox_min_commission()),
        fee_fn=_sandbox_fill_fee,
        reconciliation_filter=is_reconciliation_fill,
    )


def push_sandbox_funds_to_pa(
    node: Any,
    account_id: str | None = None,
    *,
    expected_venues: Any = None,
    trade_date: _dt.date | None = None,
) -> bool:
    """L1业务投影与L2逐户事实分别提供；不改逐venue初始资金/恢复和持仓MV。"""
    from my_trader_pkg.common.paper_funds_projection import project_funds
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.strategy_support.nt_cache_compat import accounts_for_venues

    return project_funds(
        node,
        account_id,
        expected_venues=expected_venues,
        trade_date=trade_date or now_cn().date(),
        accounts_fn=accounts_for_venues,
        reconciliation_fn=sandbox_fee_reconciliation,
    )


def sandbox_funds_view(
    cache: Any,
    *,
    expected_venues: Any,
    trade_date: _dt.date | None = None,
) -> dict[str, Any]:
    """只读L1业务现金视图，返回CNY元Decimal；不写PA，也不冒充账户NAV。"""
    from my_trader_pkg.common.paper_funds_projection import funds_view
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.strategy_support.nt_cache_compat import accounts_for_venues

    return funds_view(
        cache,
        expected_venues=expected_venues,
        trade_date=trade_date or now_cn().date(),
        accounts_fn=accounts_for_venues,
        reconciliation_fn=sandbox_fee_reconciliation,
    )


def _internal_submitter(client: Any, name: str) -> Any:
    if not hasattr(client, name):
        return None
    return getattr(client, name)


def iter_sandbox_exec_clients(node: Any) -> list[Any]:
    from my_trader_pkg.engine.sandbox_compat import SandboxExecutionClient

    kernel = getattr(node, "kernel", None)
    exec_engine = getattr(kernel, "exec_engine", None) if kernel is not None else None
    if exec_engine is None:
        return []
    from my_trader_pkg.common.nt_compat import execution_client_registry

    clients = execution_client_registry(exec_engine)
    return [c for c in clients.values() if isinstance(c, SandboxExecutionClient)]


def _sandbox_order_fields(order: Any) -> tuple[str, str, int, float]:
    iid = str(getattr(order, "instrument_id", "") or "")
    side_obj = getattr(order, "side", "")
    side = str(getattr(side_obj, "name", side_obj) or "")
    qty = 0
    with contextlib.suppress(Exception):
        qty = int(order.quantity.as_double())
    price = 0.0
    price_obj = getattr(order, "price", None)
    if price_obj is not None:
        with contextlib.suppress(Exception):
            price = float(price_obj)
    return iid, side, qty, price


def _sandbox_guard_check(client: Any, order: Any) -> tuple[bool, str]:
    from my_trader_pkg.adapters.common.order_validators import (
        validate_daily_loss,
        validate_net_exposure,
        validate_position_guard,
    )

    iid, side, qty, price = _sandbox_order_fields(order)
    if not iid or qty <= 0:
        return False, "SANDBOX_GUARD_INVALID_ORDER"
    missing = [
        name
        for name, guard in (
            ("_engine_position_guard", client._engine_position_guard),
            ("_daily_loss_guard", client._daily_loss_guard),
            ("_net_exposure_guard", client._net_exposure_guard),
        )
        if guard is None
    ]
    if missing:
        return False, f"SANDBOX_GUARD_MISSING:{','.join(missing)}"
    if side == "SELL":
        check_t1 = getattr(client._engine_position_guard, "check_can_sell_t_plus_1", None)
        if not callable(check_t1):
            return False, "SANDBOX_GUARD_MISSING:T+1"
        allowed, reason = check_t1(iid, qty)
        if not allowed:
            return False, reason
    checks = (
        validate_position_guard(client._engine_position_guard, iid, side, qty),
        validate_daily_loss(client._daily_loss_guard, iid, side, qty, price or None),
        validate_net_exposure(client._net_exposure_guard, iid, side, qty, price or None),
    )
    for passed, reason in checks:
        if not passed:
            return False, reason or "SANDBOX_GUARD_REJECTED"
    return True, ""


def _wire_sandbox_fill_feed_impl(
    delivery: Any,
    *,
    cache: Any,
    account_id: str,
    owning_account_id: str,
) -> None:
    if not account_id or not owning_account_id:
        raise ValueError("Sandbox PositionFeed 必须显式指定原生和业务账户")
    from nautilus_trader.model import OrderFilled
    from my_trader_pkg.position.position_feed import get_position_feed

    fees = (*sandbox_fee_bps(), sandbox_min_commission())

    def _on_sandbox_fill(event: Any) -> None:
        if not isinstance(event, OrderFilled) or str(event.account_id) != account_id:
            return
        if is_reconciliation_fill(event, cache):
            return
        delivered = get_position_feed().emit_trade(
            instrument_id=str(event.instrument_id),
            side=event.order_side.name,
            quantity=int(event.last_qty),
            price=event.last_px.as_decimal(),
            commission=_sandbox_fill_fee(
                event.last_qty.as_decimal() * event.last_px.as_decimal(),
                event.is_sell,
                fees,
            ),
            trade_id=str(event.trade_id),
            order_id=str(event.client_order_id),
            strategy_id=str(event.strategy_id),
            timestamp_ns=int(event.ts_event),
            account_id=owning_account_id,
            delivery_key=f"sandbox:{account_id}:{event.trade_id}",
        )
        if delivered is not True:
            raise RuntimeError(f"Sandbox 成交账本投递未完成: {event.trade_id}")

    delivery.subscribe(f"paper-position-feed:{account_id}", _on_sandbox_fill)


def prime_sandbox_feed_baseline(cache: Any) -> dict[str, int]:
    from my_trader_pkg.position.position_source_of_truth import get_position_store

    quantities: dict[str, int] = {}
    costs: dict[str, float] = {}
    for position in cache.positions_open():
        quantity = Decimal(str(position.signed_qty))
        if not quantity.is_finite() or quantity != quantity.to_integral_value():
            raise ValueError("paper 恢复持仓不是有限整股数量")
        average = float(position.avg_px_open)
        if not math.isfinite(average) or average < 0:
            raise ValueError("paper 恢复成本无效")
        symbol = str(position.instrument_id)
        quantities[symbol] = quantities.get(symbol, 0) + int(quantity)
        costs[symbol] = costs.get(symbol, 0.0) + float(quantity) * average
    baseline = {
        symbol: (quantity, costs[symbol] / quantity if quantity else 0.0)
        for symbol, quantity in quantities.items()
    }
    store = get_position_store()
    store.update_batch_from_nt(baseline, confirmed_complete=True)
    actual = store.get_net_positions()
    expected = {symbol: quantity for symbol, quantity in quantities.items() if quantity}
    if {symbol: quantity for symbol, quantity in actual.items() if quantity} != expected:
        raise RuntimeError("paper 成交基线与已核实的原生持仓不一致")
    return quantities


def install_sandbox_guard_adapter(client: Any) -> None:
    if getattr(client, "paper_guard_adapter_installed", False):
        return
    for name in ("submit_order", "submit_order_list", "generate_order_rejected"):
        if not hasattr(client, name):
            raise RuntimeError(f"NT Sandbox 缺少适配所需公开接口: {name}")
    client._daily_loss_guard = None
    client._engine_position_guard = None
    client._net_exposure_guard = None
    client._algo_executor = None

    def _set_guard(self: Any, attr: str, guard: Any) -> None:
        if (
            guard is None
            or not hasattr(guard, "check")
            and not any(hasattr(guard, method) for method in ("check_can_trade", "check_can_open"))
        ):
            raise TypeError(f"{attr} 必须提供仓内守卫检查接口")
        setattr(self, attr, guard)

    def set_daily_loss_guard(self: Any, guard: Any) -> None:
        _set_guard(self, "_daily_loss_guard", guard)

    def set_engine_position_guard(self: Any, guard: Any) -> None:
        _set_guard(self, "_engine_position_guard", guard)

    def set_net_exposure_guard(self: Any, guard: Any) -> None:
        _set_guard(self, "_net_exposure_guard", guard)

    def set_algo_executor(self: Any, executor: Any) -> None:
        if executor is not None and not hasattr(executor, "on_fill"):
            raise TypeError("algo_executor 必须提供 on_fill")
        self._algo_executor = executor

    client.set_daily_loss_guard = types.MethodType(set_daily_loss_guard, client)
    client.set_engine_position_guard = types.MethodType(set_engine_position_guard, client)
    client.set_net_exposure_guard = types.MethodType(set_net_exposure_guard, client)
    client.set_algo_executor = types.MethodType(set_algo_executor, client)
    orig_submit = client.submit_order
    orig_submit_list = client.submit_order_list

    def _submit(self: Any, command: Any) -> Any:
        order = getattr(command, "order", None)
        if order is None:
            _reject_sandbox_order(self, command, "SANDBOX_GUARD_INVALID_ORDER")
            return None
        passed, reason = _sandbox_guard_check(self, order)
        if not passed:
            logger.warning("[PAPER GUARD] 拒单: %s", reason)
            _reject_sandbox_order(self, command, reason)
            return None
        return orig_submit(command)

    def _submit_list(self: Any, command: Any) -> Any:
        order_list = getattr(command, "order_list", None)
        orders = list(getattr(order_list, "orders", ()) or ())
        if not orders:
            _reject_sandbox_order(self, command, "SANDBOX_GUARD_EMPTY_ORDER_LIST")
            return None
        for order in orders:
            passed, reason = _sandbox_guard_check(self, order)
            if not passed:
                logger.warning("[PAPER GUARD] 批量拒单: %s", reason)
                for child in orders:
                    child_command = types.SimpleNamespace(
                        order=child,
                        strategy_id=command.strategy_id,
                        client_order_id=getattr(child, "client_order_id", None)
                        or getattr(command, "client_order_id", None),
                    )
                    _reject_sandbox_order(self, child_command, reason)
                return None
        return orig_submit_list(command)

    client.submit_order = types.MethodType(_submit, client)
    client.submit_order_list = types.MethodType(_submit_list, client)
    orig_internal = _internal_submitter(client, "_submit_order")
    orig_internal_list = _internal_submitter(client, "_submit_order_list")
    if callable(orig_internal):

        async def _submit_internal(self: Any, command: Any) -> Any:
            order = getattr(command, "order", None)
            if order is None:
                _reject_sandbox_order(self, command, "SANDBOX_GUARD_INVALID_ORDER")
                return None
            passed, reason = _sandbox_guard_check(self, order)
            if not passed:
                logger.warning("[PAPER GUARD] 拒单: %s", reason)
                _reject_sandbox_order(self, command, reason)
                return None
            return await orig_internal(command)

        client._submit_order = types.MethodType(_submit_internal, client)
    if callable(orig_internal_list):

        async def _submit_internal_list(self: Any, command: Any) -> Any:
            order_list = getattr(command, "order_list", None)
            orders = list(getattr(order_list, "orders", ()) or ())
            if not orders:
                _reject_sandbox_order(self, command, "SANDBOX_GUARD_EMPTY_ORDER_LIST")
                return None
            for order in orders:
                passed, reason = _sandbox_guard_check(self, order)
                if not passed:
                    logger.warning("[PAPER GUARD] 批量拒单: %s", reason)
                    for child in orders:
                        child_command = types.SimpleNamespace(
                            order=child,
                            strategy_id=command.strategy_id,
                            client_order_id=getattr(child, "client_order_id", None)
                            or getattr(command, "client_order_id", None),
                        )
                        _reject_sandbox_order(self, child_command, reason)
                    return None
            return await orig_internal_list(command)

        client._submit_order_list = types.MethodType(_submit_internal_list, client)
    client.paper_guard_adapter_installed = True


def wire_position_cap_results(
    delivery: Any,
    gate: Any,
    *,
    cache: Any,
    account_id: str,
    reservation_aliases: dict[str, str],
    list_reservations: dict[str, set[str]],
) -> None:
    if not account_id:
        raise ValueError("Sandbox cap 必须有稳定账户身份")

    def _release(key: str) -> None:
        gate.release_reservation(key)

    def _on_order_terminal(event: Any) -> None:
        event_name = type(event).__name__
        status_name = str(
            getattr(getattr(event, "status", None), "name", getattr(event, "status", ""))
        )
        terminal = event_name in {"OrderCanceled", "OrderRejected", "OrderExpired", "OrderDenied"}
        terminal = terminal or status_name in {"CANCELED", "REJECTED", "EXPIRED", "DENIED"}
        coid = getattr(event, "client_order_id", None)
        if event_name == "OrderFilled" or status_name == "FILLED":
            if cache is None:
                terminal = status_name == "FILLED"
            else:
                order = cache.order(coid)
                if order is None:
                    raise RuntimeError("Sandbox cap 成交后订单不在缓存")
                terminal = str(getattr(order.status, "name", order.status)) == "FILLED"
        if not terminal or coid is None:
            return
        child_key = str(coid)
        parent_key = reservation_aliases.pop(child_key, None)
        if parent_key is None:
            _release(child_key)
            return
        children = list_reservations.get(parent_key)
        if children is None:
            _release(parent_key)
            return
        children.discard(child_key)
        if not children:
            list_reservations.pop(parent_key, None)
            _release(parent_key)

    try:
        delivery.subscribe(topic="events.order.*", handler=_on_order_terminal)
    except TypeError:
        delivery.subscribe(f"paper-cap:{account_id}", _on_order_terminal)


def _install_position_cap_on_submit_impl(client: Any, gate: Any, *, delivery: Any) -> None:
    if getattr(client, "paper_cap_gate_installed", False):
        return
    orig = client.submit_order
    orig_list = getattr(client, "submit_order_list", None)

    def _reservation_key(command: Any, order: Any, suffix: str = "") -> str:
        raw = getattr(order, "client_order_id", None) or getattr(command, "client_order_id", None)
        return f"{raw or id(order)}{suffix}"

    def _release(key: str) -> None:
        release = getattr(gate, "release_reservation", None)
        if callable(release):
            release(key)

    list_reservations: dict[str, set[str]] = {}
    reservation_aliases: dict[str, str] = {}

    def _forget(key: str) -> None:
        _release(key)
        for child_key in list_reservations.pop(key, set()):
            reservation_aliases.pop(child_key, None)

    cache = client.cache if hasattr(client, "cache") else None
    if cache is None and hasattr(client, "_cache"):
        cache = client._cache
    if delivery is not None:
        wire_position_cap_results(
            delivery,
            gate,
            cache=cache,
            account_id=str(getattr(client, "account_id", "") or "PAPER-OWNER"),
            reservation_aliases=reservation_aliases,
            list_reservations=list_reservations,
        )

    def _submit(command: Any) -> Any:
        order = getattr(command, "order", None)
        if order is None:
            _reject_sandbox_order(client, command, "INVALID_ORDER")
            return None
        iid, side, qty, px = _sandbox_order_fields(order)
        if not math.isfinite(px):
            logger.warning("[PAPER CAP] 拒单: 限价非有限 %r", getattr(order, "price", None))
            _reject_sandbox_order(client, command, "INVALID_LIMIT_PRICE")
            return None
        fields = [(iid, side, qty, px)]
        key = _reservation_key(command, order)
        reserve = getattr(gate, "reserve_batch", None)
        passed, reason = (
            reserve(fields, key) if callable(reserve) else gate.check(iid, side, qty, px)
        )
        if not passed:
            logger.warning("[PAPER CAP] 拒单: %s", reason)
            _reject_sandbox_order(client, command, reason)
            return None
        try:
            return orig(command)
        except Exception:
            _release(key)
            raise

    def _submit_list(command: Any) -> Any:
        if orig_list is None:
            _reject_sandbox_order(client, command, "SUBMIT_ORDER_LIST_UNSUPPORTED")
            return None
        order_list = getattr(command, "order_list", None)
        orders = list(getattr(order_list, "orders", ()) or ())
        if not orders:
            _reject_sandbox_order(client, command, "EMPTY_ORDER_LIST")
            return None
        fields = [_sandbox_order_fields(order) for order in orders]
        key = ""
        if any(not math.isfinite(px) for _, _, _, px in fields):
            reason = "INVALID_LIMIT_PRICE"
            logger.warning("[PAPER CAP] 批量拒单: %s", reason)
        elif hasattr(gate, "reserve_batch"):
            parent = getattr(command, "client_order_id", None) or id(command)
            key = f"{parent}:list"
            child_keys: set[str] = set()
            for idx, order in enumerate(orders):
                raw_child = getattr(order, "client_order_id", None)
                child_key = str(raw_child) if raw_child is not None else f"{parent}:{idx}"
                if child_key in child_keys:
                    child_key = f"{child_key}:{idx}"
                child_keys.add(child_key)
            passed, reason = gate.reserve_batch(fields, key)
            if passed:
                list_reservations[key] = child_keys
                reservation_aliases.update({child_key: key for child_key in child_keys})
        elif hasattr(gate, "check_batch"):
            passed, reason = gate.check_batch(fields)
            key = ""
        else:
            results = [gate.check(*item) for item in fields]
            passed, reason = next(
                ((ok, why) for ok, why in results if not ok),
                (True, ""),
            )
        if not passed:
            logger.warning("[PAPER CAP] 批量拒单: %s", reason)
            for child in orders:
                child_command = types.SimpleNamespace(
                    order=child,
                    strategy_id=command.strategy_id,
                    client_order_id=getattr(child, "client_order_id", None)
                    or getattr(command, "client_order_id", None),
                )
                _reject_sandbox_order(client, child_command, reason)
            if key:
                _forget(key)
            return None
        try:
            return orig_list(command)
        except Exception:
            if key:
                _forget(key)
            raise

    client.submit_order = _submit
    if orig_list is not None:
        client.submit_order_list = _submit_list
    orig_internal = _internal_submitter(client, "_submit_order")
    if callable(orig_internal):

        async def _submit_internal(self: Any, command: Any) -> Any:
            order = getattr(command, "order", None)
            if order is None:
                _reject_sandbox_order(self, command, "INVALID_ORDER")
                return None
            iid, side, qty, px = _sandbox_order_fields(order)
            if not math.isfinite(px):
                _reject_sandbox_order(self, command, "INVALID_LIMIT_PRICE")
                return None
            key = _reservation_key(command, order)
            reserve = getattr(gate, "reserve_batch", None)
            passed, reason = (
                reserve([(iid, side, qty, px)], key)
                if callable(reserve)
                else gate.check(iid, side, qty, px)
            )
            if not passed:
                logger.warning("[PAPER CAP] 拒单: %s", reason)
                _reject_sandbox_order(self, command, reason)
                return None
            try:
                return await orig_internal(command)
            except Exception:
                _release(key)
                raise

        client._submit_order = types.MethodType(_submit_internal, client)
    client.paper_cap_gate_installed = True


def wire_sandbox_fill_feed(client: Any, *args: Any, **kwargs: Any) -> None:
    from my_trader_pkg.common.paper_native_guard import wire_sandbox_fill_feed as impl

    return impl(client, *args, **kwargs)


def install_position_cap_on_submit(client: Any, gate: Any, *, delivery: Any = None) -> None:
    from my_trader_pkg.common.paper_native_guard import install_position_cap_on_submit as impl

    return impl(client, gate, delivery=delivery)


def install_sandbox_algo_adapter(
    client: Any, *, submit_order: Any = None, submit_command: Any = None
) -> None:
    from my_trader_pkg.common.paper_native_guard import install_sandbox_algo_adapter as impl

    return impl(client, submit_order=submit_order, submit_command=submit_command)
