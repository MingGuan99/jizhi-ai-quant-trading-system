"""L2原生余额到L1业务资金的单向投影；不修改原生账户或持仓市值。"""

from __future__ import annotations

import datetime as dt
import logging
import math
import time
from decimal import Decimal
from types import SimpleNamespace
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger("paper.funds")


def _amount(value: Any) -> Decimal:
    if isinstance(value, bool):
        raise ValueError("布尔值不是资金金额")
    if isinstance(value, (int, float, Decimal)):
        return Decimal(str(value))
    return value.as_decimal()


def fee_reconciliation(
    cache: Any,
    *,
    trade_date: dt.date,
    fees: tuple[float, float, float],
    fee_fn: Any,
    reconciliation_filter: Any,
) -> dict[str, Any]:
    """同源估算费税与原生已扣费差额，均为CNY元；缺测不当零，合成单不重复扣。"""
    from nautilus_trader.model import OrderFilled

    journal_total = Decimal(0)
    native_total = Decimal(0)
    stamp_tax = Decimal(0)
    seen: dict[str, tuple[Any, ...]] = {}
    for order in cache.orders():
        for event in order.events():
            if not isinstance(event, OrderFilled) or reconciliation_filter(event, cache):
                continue
            if (
                dt.datetime.fromtimestamp(int(event.ts_event) // 1_000_000_000, CN_TZ).date()
                != trade_date
            ):
                continue
            qty, price = event.last_qty.as_decimal(), event.last_px.as_decimal()
            commission = event.commission
            if (
                not event.trade_id
                or event.trade_id not in order.trade_ids
                or commission is None
                or str(event.currency) != "CNY"
                or str(commission.currency) != "CNY"
            ):
                raise ValueError("费用事实缺失、trade_id未确认或币种不是CNY")
            native = commission.as_decimal()
            if (
                any(not value.is_finite() for value in (qty, price, native))
                or qty <= 0
                or price <= 0
                or native < 0
            ):
                raise ValueError("费用事实价量或原生佣金非法")
            key = str(event.trade_id)
            fact = (
                str(event.account_id),
                str(event.instrument_id),
                str(event.client_order_id),
                str(event.order_side),
                qty,
                price,
                native,
                int(event.ts_event),
            )
            if key in seen:
                if seen[key] != fact:
                    raise ValueError("同一trade_id存在冲突费用事实")
                continue
            seen[key] = fact
            notional = qty * price
            charged = fee_fn(notional, event.is_sell, fees)
            if not charged.is_finite() or charged < 0:
                raise ValueError("同源估算总费税非法")
            journal_total += charged
            native_total += native
            if event.is_sell:
                stamp_tax += notional * Decimal(str(fees[1])) / Decimal(10000)
    return dict(
        journal_fee_total=journal_total,
        native_fee_total=native_total,
        stamp_tax=stamp_tax,
        delta=journal_total - native_total,
        fills=len(seen),
    )


def _read_facts(
    cache: Any, venues: Any, *, strict: bool, accounts_fn: Any
) -> list[tuple[Any, ...]]:
    accounts = accounts_fn(cache, venues, strict=strict)
    facts = []
    seen: dict[str, tuple[Decimal, ...]] = {}
    for account in accounts:
        try:
            identity = str(getattr(account.id, "value", None) or account.id).strip()
            if not identity:
                raise ValueError("原生账户身份缺失")
            balance = next(
                (b for currency, b in account.balances().items() if str(currency) == "CNY"), None
            )
            if balance is None:
                raise ValueError("原生账户CNY余额缺失")
            values = tuple(_amount(x) for x in (balance.free, balance.locked, balance.total))
            if any(not v.is_finite() or v < 0 for v in values):
                raise ValueError("原生账户余额非有限或负值")
            if values[0] + values[1] != values[2]:
                raise ValueError("原生账户total不等于free加locked")
            if identity in seen:
                if strict:
                    raise ValueError("声明的不同venue重复映射同一L2账户")
                if seen[identity] != values:
                    raise ValueError("同一L2账户存在冲突余额")
                continue
            seen[identity] = values
            facts.append((identity, *values))
        except Exception:
            if strict:
                raise
            logger.warning("跳过不可用的L2独立账户事实", exc_info=True)
    return facts


def funds_view(
    cache: Any,
    *,
    expected_venues: Any,
    trade_date: dt.date,
    accounts_fn: Any,
    reconciliation_fn: Any,
) -> dict[str, Any]:
    """严格读取本轮声明集合的CNY现金与费用差额；不写PA，不将现金称为NAV。"""
    declared = tuple(expected_venues) if expected_venues is not None else ()
    if not declared:
        raise ValueError("L1业务资金必须显式提供本轮组网expected_venues")
    venues = tuple(dict.fromkeys(declared))
    facts = _read_facts(cache, venues, strict=True, accounts_fn=accounts_fn)
    if not facts:
        raise ValueError("声明的原生账户资金为空")
    fees = reconciliation_fn(cache, trade_date=trade_date)
    free, locked, total = (sum((f[i] for f in facts), Decimal(0)) for i in (1, 2, 3))
    delta = fees["delta"]
    adjusted = (free - delta, locked, total - delta)
    if any(not value.is_finite() or value < 0 for value in adjusted):
        raise ValueError("费用差额校正后的业务资金非法")
    return dict(
        available_fund=adjusted[0],
        frozen_fund=adjusted[1],
        total_fund=adjusted[2],
        raw_native_available_fund=free,
        raw_native_frozen_fund=locked,
        raw_native_total_fund=total,
        journal_fee_adjustment=delta,
        journal_fee_total=fees["journal_fee_total"],
        native_fee_total=fees["native_fee_total"],
        stamp_tax=fees["stamp_tax"],
        native_accounts=len(facts),
        fills=fees["fills"],
    )


def project_funds(
    node: Any,
    account_id: str | None,
    *,
    expected_venues: Any,
    trade_date: dt.date,
    accounts_fn: Any,
    reconciliation_fn: Any,
) -> bool:
    """业务投影与日报复用同一只读view；逐L2视图保留独立事实，不并行双写。"""
    from my_trader_pkg.position.portfolio_access import PortfolioAccess

    projection_ok = False
    try:
        business = bool(account_id)
        if business:
            view = funds_view(
                node.cache,
                expected_venues=expected_venues,
                trade_date=trade_date,
                accounts_fn=accounts_fn,
                reconciliation_fn=reconciliation_fn,
            )
            rows = [
                (str(account_id), view["available_fund"], view["frozen_fund"], view["total_fund"])
            ]
        else:
            rows = _read_facts(
                node.cache, ("SH", "SZ", "BJ"), strict=False, accounts_fn=accounts_fn
            )
        if not rows:
            return False
        pa = PortfolioAccess.get_instance()
        for index, (identity, free, locked, total) in enumerate(rows):
            snapshot = SimpleNamespace(
                available_fund=float(free),
                frozen_fund=float(locked),
                total_fund=float(total),
                account_id=identity,
                timestamp=time.time_ns(),
            )
            if business:
                snapshot.raw_native_available_fund = float(view["raw_native_available_fund"])
                snapshot.raw_native_frozen_fund = float(view["raw_native_frozen_fund"])
                snapshot.raw_native_total_fund = float(view["raw_native_total_fund"])
                snapshot.journal_fee_adjustment = float(view["journal_fee_adjustment"])
                snapshot.fee_reconciliation = {
                    key: value if key == "fills" else float(value)
                    for key, value in view.items()
                    if key
                    in {
                        "journal_fee_total",
                        "native_fee_total",
                        "stamp_tax",
                        "journal_fee_adjustment",
                        "fills",
                    }
                }
            if not all(
                math.isfinite(value)
                for value in (snapshot.available_fund, snapshot.frozen_fund, snapshot.total_fund)
            ):
                raise ValueError("业务资金转浮点溢出")
            if pa.set_fund_balance(snapshot, account_id=identity) is not True:
                raise RuntimeError("业务资金槽拒收快照，不得标为已就绪")
            if index == 0:
                pa.register_default_account(identity)
        projection_ok = True
    except Exception as exc:
        logger.warning("Sandbox资金投影未就绪: %s", exc)
    return projection_ok
