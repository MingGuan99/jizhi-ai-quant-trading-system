"""读取已下载的指数日线原柱；质量、原件封存和发布归统一编排器。"""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping, Sequence
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.daily_market_data import read_daily_frames
from my_trader_pkg.lakehouse.daily_history import PRICES, VALUES, normalize

from .business_hash import business_payload_hash
from .provider import validate_provider_binding


class IndexHistoryUnavailable(ValueError):
    """只读确认的缺失/陈旧窗口；允许同会话做一次所需 1d 窄补。"""

    def __init__(self, message: str, *, start: str, end: str) -> None:
        super().__init__(message)
        self.start, self.end = start, end


def _trade_index_from_time(frame: Any, symbol: str, *, upper: str) -> Any:
    """按官方 ``time`` 毫秒字段复原交易日，不信任宿主时区下的索引标签。

    QMT 1d 帧索引按**宿主本地时区**格式化；宿主时区在 UTC 以西时整帧前移一天，
    与官方日历（真实交易日）必然错位。业务日期必须按官方 bar 时间戳（UTC 毫秒）
    在 ``CN_TZ`` 复原，再与目标窗口对齐；缺 ``time`` 字段、非法时间戳、复原后
    重复交易日、越过业务日一律拒绝，由编排层记 BLOCKED，不猜日、不补零、不把
    错位标签当交易日。
    """
    import pandas as pd

    if "time" not in getattr(frame, "columns", ()):
        raise ValueError(f"指数 {symbol} 日线缺少官方 time 字段，无法复原真实交易日")
    stamps = pd.to_datetime(frame["time"], unit="ms", utc=True, errors="coerce")
    if bool(stamps.isna().any()):
        raise ValueError(f"指数 {symbol} 日线 time 字段非法")
    days = stamps.dt.tz_convert(CN_TZ).dt.strftime("%Y%m%d")
    if bool(days.duplicated().any()):
        raise ValueError(f"指数 {symbol} 日线复原后交易日重复")
    if any(value > upper for value in days):
        raise ValueError(f"指数 {symbol} 日线含业务日之后的数据")
    result = frame.copy()
    result.index = list(days)
    return result.sort_index()


def build_index_inputs(
    xtdata: Any,
    business_day: dt.date,
    *,
    symbols: Sequence[str],
    provider_profile: Mapping[str, Any],
    observed_at: dt.datetime,
    calendars: Mapping[str, Any],
    bars_per_symbol: int = 274,
    historical_available_at: dt.datetime | None = None,
) -> dict[str, dict[str, Any]]:
    """按显式窗口读取真实指数柱；缺窗返回供唯一 writer 窄补的日期。

    行情入口复用日线目录候选链，不下载、不补日期、不创建第二份指数清单。
    返回观测时点及真实业务日期，调用方须封存本次载荷原件并生成质量收据。

    所有模式都按官方 ``time`` 毫秒字段（UTC→``CN_TZ``）复原真实交易日，不依赖
    宿主时区渲染的索引标签，再与官方日历窗口严格对齐；缺日/错序按 BLOCKED 拒绝，
    不补零、不延长窗口。

    ``historical_available_at`` 非空 = 显式历史回补：业务日早于真实观测日，
    必须携带带时区的首次可得时点，禁止把旧业务日伪装成当日采集。
    """
    import pandas as pd

    if type(bars_per_symbol) is not int or bars_per_symbol < 22:
        raise ValueError("指数窗口至少 22 个真实交易日")

    provider_id, source_kind, role, binding = validate_provider_binding(provider_profile)
    if source_kind == "miniquote_xtdata_realtime" or binding.get("price_basis", "none") != "none":
        raise ValueError("指数日线必须绑定不复权的历史行情来源")
    if (
        not isinstance(business_day, dt.date)
        or isinstance(business_day, dt.datetime)
        or not isinstance(observed_at, dt.datetime)
        or observed_at.tzinfo is None
        or observed_at.utcoffset() is None
    ):
        raise ValueError("指数观测必须绑定业务日及带时区的真实观测时点")
    observed_day = observed_at.astimezone(CN_TZ).date()
    historical = historical_available_at
    if historical is None:
        if observed_day != business_day:
            raise ValueError("指数观测必须绑定业务日及带时区的真实观测时点")
    else:
        if (
            not isinstance(historical, dt.datetime)
            or historical.tzinfo is None
            or historical.utcoffset() is None
        ):
            raise ValueError("历史指数补件必须显式记录带时区的 historical_available_at")
        available_day = historical.astimezone(CN_TZ).date()
        if (
            business_day >= observed_day
            or not (business_day <= available_day <= observed_day)
            or historical > observed_at
        ):
            raise ValueError("历史指数补件可用时点必须落在业务日与真实观察时点之间")
    symbols = tuple(symbols)
    if (
        not symbols
        or len(set(symbols)) != len(symbols)
        or any(
            not isinstance(symbol, str) or symbol.rsplit(".", 1)[-1] not in {"SH", "SZ"}
            for symbol in symbols
        )
    ):
        raise ValueError("指数全集必须非空、不重复并显式带沪深市场后缀")
    stamp = business_day.strftime("%Y%m%d")
    windows: dict[str, list[str]] = {}
    for exchange in {symbol.rsplit(".", 1)[-1] for symbol in symbols}:
        raw = calendars.get(exchange)
        dates = raw.get("dates") if isinstance(raw, Mapping) else None
        if not isinstance(dates, (list, tuple)) or not dates:
            raise ValueError(f"{exchange} 指数官方日历缺失")
        normalized_days = [dt.date.fromisoformat(value).strftime("%Y%m%d") for value in dates]
        if normalized_days != sorted(set(normalized_days)):
            raise ValueError(f"{exchange} 指数官方日历重复或无序")
        completed = [value for value in normalized_days if value <= stamp]
        if len(completed) < bars_per_symbol or completed[-1] != stamp:
            raise ValueError(f"{exchange} 指数目标日或真实 {bars_per_symbol} 交易日窗口缺失")
        windows[exchange] = completed[-bars_per_symbol:]
    frames = read_daily_frames(
        xtdata,
        list(VALUES),
        list(symbols),
        period="1d",
        start_time=min(window[0] for window in windows.values()),
        end_time=stamp,
        count=bars_per_symbol,
        dividend_type="none",
        fill_data=False,
    )
    combined = []
    for symbol in symbols:
        frame = frames.get(symbol)
        if not isinstance(frame, pd.DataFrame) or frame.empty:
            raise IndexHistoryUnavailable(
                f"指数 {symbol} 无真实日线，不能以空面或零值替代",
                start=min(window[0] for window in windows.values()),
                end=stamp,
            )
        expected = windows[symbol.rsplit(".", 1)[-1]]
        frame = _trade_index_from_time(frame, symbol, upper=stamp)
        if historical is not None:
            frame = frame.loc[(frame.index >= expected[0]) & (frame.index <= stamp)]
        if list(frame.index) != expected:
            actual = list(frame.index)
            if actual != sorted(set(actual)) or any(value > stamp for value in actual):
                raise ValueError(f"指数 {symbol} 日线重复、乱序或含未来数据")
            raise IndexHistoryUnavailable(
                f"指数 {symbol} 日线陈旧或不足真实 {bars_per_symbol} 交易日窗口"
                f"（实际末根 {actual[-1]}，期望末根 {expected[-1]}）",
                start=min(window[0] for window in windows.values()),
                end=stamp,
            )
        frame = frame.copy()
        frame["stock_code"] = symbol
        frame["business_date"] = frame.index
        combined.append(frame)
    data = pd.concat(combined, ignore_index=True)
    normalized = normalize(data, symbols=set(symbols), cutoff=business_day)
    if normalized is None:
        raise ValueError("指数日线无有效原柱")
    data = normalized.to_pandas()
    ohlc_valid = bool(
        (data[PRICES] > 0).all().all()
        and ((data.low <= data.open) & (data.open <= data.high)).all()
        and ((data.low <= data.close) & (data.close <= data.high)).all()
    )
    if not ohlc_valid:
        raise ValueError("指数真实日线价格或 OHLC 关系非法")
    payload = [
        {
            "symbol": row["instrument_id"],
            "date": row["business_date"].strftime("%Y%m%d"),
            **{field: row[field] for field in VALUES},
        }
        for row in normalized.to_pylist()
    ]
    coverage = {
        "expected_n": len(symbols),
        "observed_n": len(symbols),
        "history_22_n": len(symbols),
        "history_22_coverage": 1.0,
        "rows": len(payload),
        "bars_per_symbol": bars_per_symbol,
    }
    return {
        "index_daily": {
            "payload": payload,
            "checks": {
                "complete_index_scope": set(frames) == set(symbols),
                "actual_trading_day_window": len(payload) == len(symbols) * bars_per_symbol,
                "same_day_freshness": all(
                    max(row["date"] for row in payload if row["symbol"] == symbol) == stamp
                    for symbol in symbols
                ),
                "raw_fields_finite_time_and_unique": normalized.num_rows == len(payload),
                "ohlc_relationship": ohlc_valid,
            },
            "coverage": coverage,
            "latest_data_day": dt.date.fromisoformat(
                max(row["date"] for row in payload)
            ).isoformat(),
            "source_observed_at": observed_at.isoformat(),
            **(
                {
                    "historical_backfill": True,
                    "historical_available_at": historical.isoformat(),
                }
                if historical is not None
                else {}
            ),
            "capability_evidence": {
                "capability": "index_daily",
                "provider_id": provider_id,
                "source_kind": source_kind,
                "role": role,
                "symbols": list(symbols),
                "period": "1d",
                "price_basis": "none",
                "fill_data": False,
                "source_observed_at": observed_at.isoformat(),
                "business_payload_sha256": business_payload_hash(payload),
                "business_date_source": "official_time_ms_cn_tz",
                **(
                    {
                        "historical_backfill": True,
                        "historical_available_at": historical.isoformat(),
                    }
                    if historical is not None
                    else {}
                ),
                **({"fallback_health": binding["fallback_health"]} if role == "fallback" else {}),
            },
        }
    }
