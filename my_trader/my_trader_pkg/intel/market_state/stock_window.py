"""从盘后授权包绑定的 Iceberg 快照读取 M4 长窗，复核签发短窗。"""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.lakehouse_market import daily_market_inputs
from my_trader_pkg.intel.market_data import MarketInputError
from my_trader_pkg.lakehouse.sources.iceberg_source import open_reader

HISTORY_FIELDS = ("time", "close", "volume", "suspendFlag")


def open_stock_history(
    payload: Mapping[str, Any],
    day: dt.date,
    published: dt.datetime,
    state_dir: Path,
    sessions: Mapping[str, list[dt.date]],
    window: int,
) -> tuple[dict[str, Any], dt.date, dict[str, Any]]:
    """按原发布血缘和明确窗口投影，无目录候选或可变缓存回退。"""
    stock = payload["datasets"]["stock_daily"]
    capability = stock["capability_evidence"]
    ref = capability["daily_snapshot_ref"]
    scope = payload["expected_scope"]
    if (
        set(ref) != {"path", "sha256"}
        or capability.get("daily_snapshot_window_quality") != "REQUEST_SCOPED_REVALIDATION_REQUIRED"
        or not Path(ref["path"]).resolve().is_relative_to(state_dir)
        or ref["sha256"] != scope.get("source_reference_sha256")
        or ref["sha256"] != capability.get("source_reference_sha256")
    ):
        raise MarketInputError("个股长窗与原授权短窗的固定来源不符")
    market = daily_market_inputs(ref["path"], ref["sha256"], today=day)
    evidence = market.evidence
    observed = dt.datetime.fromisoformat(evidence["source_observed_at"])
    keys = ("producer_run_id", "snapshot_id", "source_sha256")
    if (
        tuple(market.codes) != tuple(scope["symbols"])
        or any(evidence[key] != capability.get(key) for key in keys)
        or evidence["source_cutoff"] != day.isoformat()
        or observed.utcoffset() is None
        or observed.astimezone(CN_TZ).date() != day
        or observed > published
    ):
        raise MarketInputError("个股长窗的快照、证券范围或观察时点不符")
    stamp = day.strftime("%Y%m%d")
    for exchange, days in sessions.items():
        source_days = [
            dt.date.fromisoformat(value)
            for value in market.calendars[exchange]["dates"]
            if value <= stamp
        ]
        if source_days != days:
            raise MarketInputError(f"{exchange} 长窗交易日历与已签日历不符")
    short_start = dt.date.fromisoformat(stock["coverage"]["history_window_start"])
    if short_start > day or not any(short_start in days for days in sessions.values()):
        raise MarketInputError("已签个股短窗的起始日不在交易日历中")
    first = min(days[-window:][0] for days in sessions.values())
    frames = _read_frames(market, first, day)
    return (
        frames,
        short_start,
        {
            "status": "read",
            "snapshot_id": evidence["snapshot_id"],
            "input_sha256": ref["sha256"],
            "source_sha256": evidence["source_sha256"],
            "source_observed_at": evidence["source_observed_at"],
            "import_quality_status": evidence["quality_status"],
            "window_start": first.isoformat(),
            "short_window_start": short_start.isoformat(),
        },
    )


def _read_frames(market: Any, first: dt.date, day: dt.date) -> dict[str, Any]:
    """投影窄列和确定性日期分区，避免逐票开 reader 或再封全字段长包。"""
    predicate = (
        f"business_month >= '{first:%Y%m}' AND business_month <= '{day:%Y%m}' AND "
        f"business_date >= '{first.isoformat()}' AND business_date <= '{day.isoformat()}'"
    )
    reader = open_reader(
        market.table,
        columns=["instrument_id", "business_date", *HISTORY_FIELDS],
        row_filter=predicate,
        snapshot_id=market.snapshot_id,
    )
    with reader:
        data = reader.read_all().to_pandas()
    scoped = data.loc[data.instrument_id.isin(market.codes)]
    return {
        symbol: frame.set_index("business_date")
        for symbol, frame in scoped.groupby("instrument_id", sort=False)
    }


def history_rows(frame: Any) -> list[dict[str, Any]]:
    return [
        {
            "date": (day.date() if isinstance(day, dt.datetime) else day).isoformat(),
            "time": timestamp,
            "close": close,
            "volume": volume,
            "suspendFlag": suspended,
        }
        for day, timestamp, close, volume, suspended in frame[list(HISTORY_FIELDS)].itertuples(
            name=None
        )
    ]


def same_signed_observations(
    signed_rows: list[dict[str, Any]],
    snapshot_rows: list[dict[str, Any]],
    start: dt.date,
) -> bool:
    """只使用同一固定快照的完整长窗，逐日对照整个已签交叠范围。"""
    signed = {
        dt.date.fromisoformat(row["date"]): tuple(row[field] for field in HISTORY_FIELDS)
        for row in signed_rows
    }
    overlap = {
        day: tuple(row[field] for field in HISTORY_FIELDS)
        for row in snapshot_rows
        if (day := dt.date.fromisoformat(row["date"])) >= start
    }
    return signed == overlap
