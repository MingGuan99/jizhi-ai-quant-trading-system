"""ms 周度复核后的 watch 复核日续期 (自 ms.review 拆出守 1000 行棘轮)."""

from __future__ import annotations

import datetime as _dt
from typing import Any


def renew_watch_review_dates(
    st: Any, biz_date: _dt.date, published_entries: list[dict[str, Any]]
) -> list[str]:
    """周度复核后把被复核 watch 成员的 next_review 顺延到下周五并记 review_fit/reviewed_at.

    SPEC §7.2: next_review 连板型次日 / 趋势型周五。此前 ms_review 只写复核事实
    (ms_reviews) 而不触碰常驻 watch 条目，趋势型入池次日起永久显示「下次复核日已过期」；
    这里在当日有效复核后按 path_type 顺延：连板型=下一交易日（保持次日复核约定，
    不获得周末续签），趋势型/事件型=下周五；只更新复核状态，不改成员准入。
    """
    from my_trader_pkg.intel.ms.scoring import next_weekly_review_date
    from my_trader_pkg.market.trading_session import add_trading_days

    verdict_by_code = {
        str(entry.get("code")): (entry.get("reviews") or {}).get("ms_review") or {}
        for entry in published_entries
        if isinstance(entry, dict)
    }
    next_friday = next_weekly_review_date(biz_date).isoformat()
    next_trading = add_trading_days(biz_date, 1).isoformat()
    renewed: list[str] = []
    for entry in st.ms_pool_entries(layer="watch", active_only=True):
        code = str(entry.get("code") or "")
        verdict = verdict_by_code.get(code)
        if not verdict or verdict.get("failed") is not False:
            continue
        payload = dict(entry.get("payload") or {})
        fit = verdict.get("fit") is True
        next_day = (
            next_trading if str(entry.get("path_type") or "") == "board_leader" else next_friday
        )
        if (
            payload.get("reviewed_at") == biz_date.isoformat()
            and payload.get("review_fit") is fit
            and str(entry.get("next_review") or "") == next_day
        ):
            continue
        payload["reviewed_at"] = biz_date.isoformat()
        payload["review_fit"] = fit
        st.ms_pool_upsert(
            code,
            "watch",
            path_type=str(entry.get("path_type") or ""),
            hypothesis_id=entry.get("hypothesis_id"),
            entered_at=entry.get("entered_at"),
            entry_price=entry.get("entry_price"),
            next_review=next_day,
            payload=payload,
        )
        renewed.append(code)
    return renewed
