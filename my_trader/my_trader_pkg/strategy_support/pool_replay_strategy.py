"""池回放组合策略（AUD-20261218-pool-replay-backtest-audit K-02b）.

建在主回测链 NautilusTrader ``BacktestEngine`` 上的**一个**组合策略实例：订阅区间内成员
并集的日线，按逐日成员表（K-01 → K-02a ``PoolReplayPlan.schedule``）在 T 日开盘调仓。
撮合、资金、持仓全部由引擎完成，本模块不写任何撮合循环。

决策与成交节奏
--------------
数据层以次日开盘假设（``fill_price_mode=next_open``）平移 K 线：交易日 D 那根 K 线的价格
即下一根的开盘价。D 日全部标的 K 线到齐后（``D 收盘时刻 + 1 微秒`` 的时间提醒），按
``T = next_trading_day(D)`` 的成员集下市价单，引擎以 D 根（= T 开盘价）成交，即「T 日开盘
前已知成员、T 日开盘成交」。只在标的当日有 K 线时交易（无 K 线视为买不进 / 卖不出，次日
重试），避免用陈旧盘口成交。

调仓规则（最小集）
------------------
- 入池买、出池卖、等权、单票上限 ``max_weight``、现金缓冲 ``cash_buffer``；
- 目标仓位只由「权益 × (1 − 现金缓冲) ÷ 成员数」（再受单票上限）决定，现金不足只限制
  加仓量，绝不因现金少而卖出（A-04 / B-01 口径，见 ``rebalance_target_qty``）；
- 成员集变化的日子全组合再平衡；成员不变的日子不动已持仓，只补买此前买不进的成员、
  继续卖出此前卖不出的出池标的 —— 成员不变且已就位时零成交；
- 权益按「现金 + 持仓 × 最后有效价」计，停牌 / 缺价沿用最后有效价，不按 0 计价、不因
  缺价被迫减仓（B-03）；
- 缺口日（无成员数据）不调仓，不沿用前一日成员做决策，也不清仓，并逐日记账。

涨跌停与停牌（K-03）
------------------
开盘封板与停牌由主回测链的业务守卫统一判定（``BacktestBusinessGuard`` 逐日判定表，按成交
日 T 的开盘价与交易所前收），本策略不另写判定或撮合：守卫拒单经注入器合成的拒单事件回到本策略，
一律当作未成交——买不进的成员记入「没买足」，成员不变的日子继续补到目标；卖不出的出池
标的继续持有，次日重试。拒单原因码原样记入未成交明细，``report()`` 汇总买不进 / 卖不出
成员日数。

成交量（K-05b）
---------------
单根 K 线成交受「成交量 × 参与率」约束（venue 撮合模型 ``backtest_volume_cap``）。触顶时
委托只部分成交，记账阶段把余量撤单、记入未成交明细（原因 ``volume_cap``），买入成员记入
「没买足」次日继续补；「成交量不足」成员日与守卫拒单分开统计。
"""

from __future__ import annotations

import datetime as _dt
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial
from decimal import Decimal
from typing import Any

from nautilus_trader.config import StrategyConfig
from nautilus_trader.model import Bar, BarType, OrderRejected, OrderSide
from nautilus_trader.trading import Strategy

from my_trader_pkg.adapters.backtest_business_guard import (
    BUY_BLOCK_CODES,
    SELL_BLOCK_CODES,
    reject_code,
)
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.strategy_support.backtest_volume_cap import VOLUME_CAP_REASON

POOL_REPLAY_ORDER_TAG = "POOLRP"
#: 买入预留的费用比例：引擎内佣金/印花税从现金扣，预留防止整额买入后余额为负。
DEFAULT_FEE_RESERVE = 0.003
_ALERT_PREFIX = "pool-replay-"
_EPOCH = _dt.datetime(1970, 1, 1, tzinfo=_dt.UTC)
#: 计入「买不进 / 卖不出」的未成交原因（守卫原因码 + 决策日无 K 线）。
BUY_BLOCK_REASONS = frozenset({*BUY_BLOCK_CODES, "no_bar"})
SELL_BLOCK_REASONS = frozenset({*SELL_BLOCK_CODES, "no_bar"})


def rebalance_target_qty(
    *,
    target_notional: float,
    price: float,
    lot_size: int,
    current_qty: int,
    affordable_cash: float,
) -> int:
    """调仓目标股数：目标仓位只由目标名义决定，现金上限只约束本次加仓量.

    已持仓不低于目标时按目标（只因权重 / 价格变化减仓，绝不因现金少而卖）；低于目标时
    加仓量 ≤ 可负担现金按整手向下取整（AUD-20261218 B-01 / A-04 口径的唯一实现）。
    价格或整手非法时维持现有持仓。
    """
    if price <= 0 or lot_size <= 0:
        return current_qty
    target = int((max(target_notional, 0.0) // price) // lot_size) * lot_size
    if target <= current_qty:
        return target
    add_cap = int((max(affordable_cash, 0.0) // price) // lot_size) * lot_size
    return current_qty + min(target - current_qty, add_cap)


def cn_day(ts_ns: int) -> str:
    """行情时间戳 → 北京业务日 ISO 字符串。"""
    return _dt.datetime.fromtimestamp(ts_ns / 1_000_000_000, CN_TZ).date().isoformat()


@dataclass(frozen=True)
class PoolReplayConfig(StrategyConfig):
    bar_types: tuple[BarType, ...] = ()
    #: {可用日 T (ISO): 当日成员}；只含有成员数据的日子。
    schedule: dict[str, tuple[str, ...]] = field(default_factory=dict)
    #: 缺口日（无成员数据）的可用日 T (ISO)。
    gap_days: tuple[str, ...] = ()
    max_weight: float = 0.2
    cash_buffer: float = 0.05
    fee_reserve: float = DEFAULT_FEE_RESERVE


class PoolReplayStrategy(Strategy):
    """按逐日成员表在 T 日开盘调仓的组合策略（单实例订阅成员并集）。"""

    def __init__(self, config: PoolReplayConfig) -> None:
        super().__init__(config)
        self._cfg = config
        self._schedule = {day: frozenset(members) for day, members in config.schedule.items()}
        self._gap_days = frozenset(config.gap_days)
        self._ids = {str(bt.instrument_id): bt.instrument_id for bt in config.bar_types}
        self._last_px: dict[str, float] = {}
        self._bar_day: dict[str, str] = {}
        self._alerted: set[str] = set()
        self._prev_members: frozenset[str] | None = None
        #: 没买足的成员（当日无 K 线或受现金所限），成员不变日继续补到目标。
        self._underfilled: set[str] = set()
        #: 当前决策日上下文（卖出 → 买入 → 记账三步共享），记账后清空。
        self._ctx: dict[str, Any] = {}
        #: 已提交委托的方向（守卫拒单的委托不进引擎缓存，拒单事件据此还原方向）。
        self._order_sides: dict[str, str] = {}
        self.timeline: list[dict[str, Any]] = []
        self.trades: list[dict[str, Any]] = []
        self.skipped: list[dict[str, Any]] = []
        #: 回调异常（引擎只记日志不抛出），装配方据此判任务失败，不产出看似正常的结果。
        self.errors: list[str] = []

    # ── 生命周期 ────────────────────────────────────────────────────────────
    def on_start(self) -> None:
        for bar_type in self._cfg.bar_types:
            self.subscribe_bars(bar_type)

    def on_bar(self, bar: Bar) -> None:
        iid = str(bar.bar_type.instrument_id)
        day = cn_day(bar.ts_event)
        self._last_px[iid] = float(bar.close)
        self._bar_day[iid] = day
        if day in self._alerted:
            return
        self._alerted.add(day)
        # D 日全部标的 K 线（同一收盘时刻）处理完后分三步：+1µs 卖出、+2µs 买入（卖出已由
        # 引擎成交、现金已回笼）、+3µs 记账（买入已成交）。引擎在每个时间提醒后处理委托，
        # 三步仍以 D 根 K 线（= T 开盘价）成交。
        base_us = bar.ts_event // 1_000
        for offset, phase, handler in (
            (1, "sell", self._on_sell_phase),
            (2, "buy", self._on_buy_phase),
            (3, "record", self._on_record_phase),
        ):
            alert_at = _EPOCH + _dt.timedelta(microseconds=base_us + offset)
            self.clock.set_time_alert(
                f"{_ALERT_PREFIX}{phase}-{day}", alert_at, partial(self._guarded, handler)
            )

    def _guarded(self, handler: Callable[[Any], None], event: Any) -> None:
        try:
            handler(event)
        except Exception as exc:
            self.errors.append(f"{event.name}: {type(exc).__name__}: {exc}")

    def on_order_filled(self, event: Any) -> None:
        notional = float(event.last_px) * float(event.last_qty)
        self.trades.append(
            {
                "use_day": self._ctx.get("use_day"),
                "instrument_id": str(event.instrument_id),
                "side": "BUY" if event.order_side == OrderSide.BUY else "SELL",
                "quantity": int(float(event.last_qty)),
                "price": float(event.last_px),
                "notional": round(notional, 2),
            }
        )

    def on_order_denied(self, event: Any) -> None:
        self._order_refused(event, "denied")

    def on_order_rejected(self, event: Any) -> None:
        self._order_refused(event, "rejected")

    def handle_event(self, event: Any) -> None:
        """守卫注入器的拒单事件入口：rc8 ``Strategy`` 无 ``handle_event``，注入器按此名投递。"""
        if isinstance(event, OrderRejected):
            self.on_order_rejected(event)

    def _order_refused(self, event: Any, kind: str) -> None:
        order = self.cache.order(event.client_order_id)
        side = order.side.name if order is not None else None
        side = side or self._order_sides.get(str(event.client_order_id), "UNKNOWN")
        reason = str(getattr(event, "reason", "") or "")
        iid = str(event.instrument_id)
        # 被拒的买单由买入阶段按 _trade 返回 False 记入「没买足」；卖单不动持仓、次日重试。
        self._skip(
            str(self._ctx.get("use_day")), iid, side, reject_code(reason) or f"{kind}:{reason}"
        )

    # ── 决策 ────────────────────────────────────────────────────────────────
    def _on_sell_phase(self, event: Any) -> None:
        from my_trader_pkg.market.trading_session import next_trading_day

        decision_day = str(event.name)[-10:]
        use_day = next_trading_day(_dt.date.fromisoformat(decision_day)).isoformat()
        self._ctx = {"use_day": use_day, "decision_day": decision_day}
        if use_day in self._gap_days:
            self._ctx["gap"] = True
            return
        members = self._schedule.get(use_day)
        if members is None:
            self._ctx = {}
            return  # 区间外：不产生委托
        holdings = self._holdings()
        equity = self._equity(holdings)
        per_name = 0.0
        if members:
            per_name = min(
                equity * (1.0 - self._cfg.cash_buffer) / len(members),
                equity * self._cfg.max_weight,
            )
        changed = members != self._prev_members
        self._ctx.update(
            members=members, changed=changed, per_name=per_name, trades_from=len(self.trades)
        )
        # 出池标的清仓；成员变化日把超配成员减到目标。
        for iid, qty in sorted(holdings.items()):
            if iid not in members:
                self._trade(iid, -qty, reason="exit")
            elif changed:
                target = rebalance_target_qty(
                    target_notional=per_name,
                    price=self._last_px[iid],
                    lot_size=self._lot(iid),
                    current_qty=qty,
                    affordable_cash=0.0,
                )
                if target < qty:
                    self._trade(iid, target - qty, reason="trim")

    def _on_buy_phase(self, event: Any) -> None:
        members = self._ctx.get("members")
        if members is None:
            return
        per_name = float(self._ctx["per_name"])
        pending: dict[str, float] = {}
        self._underfilled &= members
        # 成员变化日补到目标；成员不变日只补此前没买足的成员（无 K 线或受现金所限）。
        for iid in sorted(members):
            qty = self._position(iid)
            if not self._ctx["changed"] and qty > 0 and iid not in self._underfilled:
                continue
            price = self._last_px.get(iid)
            if price is None or self._bar_day.get(iid) != self._ctx["decision_day"]:
                self._underfilled.add(iid)
                self._skip(self._ctx["use_day"], iid, "BUY", "no_bar")
                continue
            venue = str(self._instrument_id(iid).venue)
            affordable = self._free_cash(iid) / (1.0 + self._cfg.fee_reserve)
            lot = self._lot(iid)
            wanted = rebalance_target_qty(
                target_notional=per_name,
                price=price,
                lot_size=lot,
                current_qty=qty,
                affordable_cash=per_name,
            )
            target = rebalance_target_qty(
                target_notional=per_name,
                price=price,
                lot_size=lot,
                current_qty=qty,
                affordable_cash=affordable - pending.get(venue, 0.0),
            )
            if target > qty:
                if not self._trade(iid, target - qty, reason="enter"):
                    self._underfilled.add(iid)  # 被拒或无 K 线：未成交，不占用现金
                    continue
                pending[venue] = pending.get(venue, 0.0) + (target - qty) * price
            if target < wanted:
                self._underfilled.add(iid)
                self._skip(self._ctx["use_day"], iid, "BUY", "insufficient_cash")
            else:
                self._underfilled.discard(iid)

    def _on_record_phase(self, event: Any) -> None:
        if not self._ctx:
            return
        members = self._ctx.get("members")
        self._settle_capped_orders(members)
        holdings = self._holdings()
        equity = self._equity(holdings)
        trades_from = self._ctx.get("trades_from")
        day_trades = self.trades[trades_from:] if trades_from is not None else []
        traded = sum(row["notional"] for row in day_trades)
        self.timeline.append(
            {
                "use_day": self._ctx["use_day"],
                "decision_day": self._ctx["decision_day"],
                "gap": bool(self._ctx.get("gap")),
                "members": sorted(members) if members is not None else None,
                "holdings": sorted(holdings),
                "buys": sum(1 for row in day_trades if row["side"] == "BUY"),
                "sells": sum(1 for row in day_trades if row["side"] == "SELL"),
                "traded_notional": round(traded, 2),
                "turnover": round(traded / equity, 6) if equity > 0 else 0.0,
                "equity": round(equity, 2),
            }
        )
        if members is not None:
            self._prev_members = members
        self._ctx = {}

    def _settle_capped_orders(self, members: frozenset[str] | None) -> None:
        """成交量触顶的余量（K-05b）：撤单并记未成交，买入成员次日继续补到目标。"""
        use_day = str(self._ctx.get("use_day"))
        for order in self.cache.orders_open():
            iid = str(order.instrument_id)
            if iid not in self._ids:
                continue
            self.cancel_order(order.client_order_id)
            self._skip(use_day, iid, order.side.name, VOLUME_CAP_REASON)
            if order.side == OrderSide.BUY and members is not None and iid in members:
                self._underfilled.add(iid)

    def _trade(self, iid: str, delta: int, *, reason: str) -> bool:
        """下市价单；被守卫拒单、无 K 线或无标的时返回 False（均记入未成交明细）。"""
        if delta == 0:
            return True
        side = OrderSide.BUY if delta > 0 else OrderSide.SELL
        use_day = str(self._ctx["use_day"])
        if self._bar_day.get(iid) != self._ctx["decision_day"]:
            self._skip(use_day, iid, side.name, "no_bar")
            return False
        instrument_id = self._instrument_id(iid)
        instrument = self.cache.instrument(instrument_id)
        if instrument is None:
            self._skip(use_day, iid, side.name, "no_instrument")
            return False
        order = self.order_factory.market(
            instrument_id=instrument_id,
            order_side=side,
            quantity=instrument.make_qty(Decimal(abs(delta))),
            tags=[f"{POOL_REPLAY_ORDER_TAG}:{reason}"],
        )
        self._order_sides[str(order.client_order_id)] = side.name
        # 守卫拒单时包装后的 submit_order 返回 False 并同步投递拒单事件（见 _order_refused）。
        submit: Callable[[Any], Any] = self.submit_order  # 注入器包装后可返回 False
        return submit(order) is not False

    def _skip(self, use_day: str, iid: str, side: str, reason: str) -> None:
        self.skipped.append(
            {"use_day": use_day, "instrument_id": iid, "side": side, "reason": reason}
        )

    # ── 账户读数（全部来自引擎） ───────────────────────────────────────────
    def _instrument_id(self, iid: str) -> Any:
        for bar_type in self._cfg.bar_types:
            if str(bar_type.instrument_id) == iid:
                return bar_type.instrument_id
        raise KeyError(iid)

    def _position(self, iid: str) -> int:
        return int(self.portfolio.net_position(self._instrument_id(iid)))

    def _holdings(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for bar_type in self._cfg.bar_types:
            qty = int(self.portfolio.net_position(bar_type.instrument_id))
            if qty > 0:
                out[str(bar_type.instrument_id)] = qty
        return out

    def _venues(self) -> list[Any]:
        seen: dict[str, Any] = {}
        for bar_type in self._cfg.bar_types:
            seen.setdefault(str(bar_type.instrument_id.venue), bar_type.instrument_id.venue)
        return [seen[key] for key in sorted(seen)]

    def _equity(self, holdings: dict[str, int]) -> float:
        cash = 0.0
        for venue in self._venues():
            account = self.portfolio.account(venue)
            if account is not None:
                cash += sum(float(m.as_double()) for m in (account.balances_total() or {}).values())
        marked = sum(qty * self._last_px[iid] for iid, qty in holdings.items())
        return cash + marked

    def _free_cash(self, iid: str) -> float:
        account = self.portfolio.account(self._instrument_id(iid).venue)
        if account is None:
            return 0.0
        free = account.balance_free()
        return float(free.as_double()) if free is not None else 0.0

    def _lot(self, iid: str) -> int:
        instrument = self.cache.instrument(self._instrument_id(iid))
        lot = getattr(instrument, "lot_size", None)
        return int(float(lot)) if lot is not None and float(lot) > 0 else 100

    def _tradability(self) -> dict[str, Any]:
        """买不进 / 卖不出成员日（按「可用日 + 标的」去重）与按「方向:原因」的分布。"""
        rows = {(s["use_day"], s["instrument_id"], s["side"], s["reason"]) for s in self.skipped}
        buy = {(d, i) for d, i, side, r in rows if side == "BUY" and r in BUY_BLOCK_REASONS}
        sell = {(d, i) for d, i, side, r in rows if side == "SELL" and r in SELL_BLOCK_REASONS}
        by_reason: dict[str, int] = {}
        for _day, _iid, side, r in sorted(rows):
            if r in BUY_BLOCK_REASONS or r in SELL_BLOCK_REASONS:
                by_reason[f"{side}:{r}"] = by_reason.get(f"{side}:{r}", 0) + 1
        capped = {(d, i) for d, i, _side, r in rows if r == VOLUME_CAP_REASON}
        return {
            "buy_blocked_member_days": len(buy),
            "sell_blocked_member_days": len(sell),
            "by_reason": by_reason,
            "volume_capped_member_days": len(capped),
        }

    def report(self) -> dict[str, Any]:
        """回放结果（成员时间线、换手、成交与未成交明细），供装配方写入结果。"""
        traded = sum(row["notional"] for row in self.trades)
        equities = [row["equity"] for row in self.timeline if row["equity"] > 0]
        avg_equity = sum(equities) / len(equities) if equities else 0.0
        return {
            "timeline": list(self.timeline),
            "trades": list(self.trades),
            "skipped": list(self.skipped),
            "turnover_total": round(traded / avg_equity, 6) if avg_equity > 0 else 0.0,
            "traded_notional_total": round(traded, 2),
            "gap_days_seen": [row["use_day"] for row in self.timeline if row["gap"]],
            "tradability": self._tradability(),
            "errors": list(self.errors),
        }
