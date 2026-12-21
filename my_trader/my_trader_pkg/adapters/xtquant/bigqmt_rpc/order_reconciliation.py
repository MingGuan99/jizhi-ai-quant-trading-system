"""仅从券商委托/成交证据关联提交，不把查空或查询失败当作未下单。"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Mapping

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.unknown import Unknown

REJECTED_STATUSES = frozenset(
    {"REJECTED", "FAILED", "ERROR", "NOT_EXECUTED", "JUNK", "ORDER_JUNK", "废单", "57"}
)


def positive_oid(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value if value > 0 else None
    if isinstance(value, str) and value.isascii() and value.isdigit():
        return int(value) if int(value) > 0 else None
    return None


def field(row: Any, name: str, default: Any = "") -> Any:
    return row.get(name, default) if isinstance(row, Mapping) else getattr(row, name, default)


def source_time_ns(row: Any, *, trade: bool) -> int | Unknown:
    """只认显式纳秒或带日期的 QMT 柜台时间，绝不补本地查询时刻。"""
    raw = field(row, "raw", {})
    name = "trade_ts_ns" if trade else "order_ts_ns"
    value = field(row, name, 0) or raw.get(name, 0)
    try:
        if value:
            return int(value)
        date_name, time_name = (
            ("m_strTradeDate", "m_strTradeTime")
            if trade
            else ("m_strInsertDate", "m_strInsertTime")
        )
        date = str(raw.get(date_name, "")).replace("-", "")
        clock = str(raw.get(time_name, "")).replace(":", "")
        if len(date) != 8 or len(clock) != 6:
            return Unknown("柜台日期或时间缺失")
        stamp = datetime.strptime(date + clock, "%Y%m%d%H%M%S").replace(tzinfo=CN_TZ)
        return int(stamp.timestamp()) * 1_000_000_000
    except (TypeError, ValueError, OverflowError) as exc:
        return Unknown(f"柜台时间无效: {exc}")


def reconcile_rows(
    orders: list[Any],
    trades: list[Any],
    payload: Mapping[str, Any],
    *,
    start_ns: int,
    end_ns: int,
    fallback_complete: bool,
    excluded_oids: set[int] | None = None,
) -> int | None:
    """备注优先；备注缺失时要求两侧查询成功、单一 oid 和完整数量/时间证据。"""
    coid = str(payload["client_order_id"])
    exact: list[tuple[Any, bool]] = []
    fallback: list[tuple[Any, bool]] = []
    trade_ids: set[int] = set()
    for rows, trade in ((orders, False), (trades, True)):
        for row in rows:
            account = str(field(row, "account_id"))
            if account and account != str(payload["account_id"]):
                continue
            row_oid = positive_oid(field(row, "order_id"))
            if row_oid is not None and excluded_oids and row_oid in excluded_oids:
                continue
            symbol = field(row, "symbol", field(row, "stock_code"))
            side = str(field(row, "side")).upper()
            side = {"23": "BUY", "24": "SELL"}.get(side, side)
            if (symbol and symbol != payload["symbol"]) or (side and side != payload["side"]):
                continue
            if trade and row_oid is not None:
                trade_ids.add(row_oid)
            remark = str(field(row, "client_order_id") or field(row, "order_remark"))
            if remark == coid:
                # 强标识也不能覆盖明确冲突的账户/标的/方向证据。
                exact.append((row, trade))
                continue
            if remark or not fallback_complete:
                continue
            # 数量先参与候选筛选，尤其不能用别的数量的废单拒绝本次提交。
            if (
                not trade
                and field(row, "volume", field(row, "order_volume", None)) != payload["quantity"]
            ):
                continue
            side = str(field(row, "side")).upper()
            side = {"23": "BUY", "24": "SELL"}.get(side, side)
            if (
                field(row, "symbol", field(row, "stock_code")) != payload["symbol"]
                or side != payload["side"]
            ):
                continue
            stamp = source_time_ns(row, trade=trade)
            if isinstance(stamp, Unknown):
                continue
            if start_ns - 1_000_000_000 <= stamp <= end_ns:
                fallback.append((row, trade))

    matches = exact or fallback
    ids = {positive_oid(field(row, "order_id")) for row, _ in matches}
    ids.discard(None)
    if len(ids) > 1:
        return None
    rejected = any(
        not trade and str(field(row, "order_status")).upper() in REJECTED_STATUSES
        for row, trade in matches
    )
    if rejected:
        # 拒单与成交相互矛盾时保持未知，不释放可能已成交的风险预占。
        return None if any(trade for _, trade in matches) or ids & trade_ids else -1
    if not ids:
        return None
    oid = next(iter(ids))
    if exact:
        return oid
    # 无备注的部分成交不能证明原始委托数量；只用有成交编号的去重全额成交。
    fills: dict[str, int] = {}
    for row, trade in matches:
        if positive_oid(field(row, "order_id")) != oid:
            continue
        volume = int(field(row, "volume", field(row, "order_volume", 0)))
        if not trade and volume == payload["quantity"]:
            return oid
        trade_id = str(field(row, "trade_id", field(row, "traded_id")))
        if trade and trade_id and volume > 0:
            fills[trade_id] = volume
    return oid if sum(fills.values()) == payload["quantity"] else None
