"""从当日封存可投域独立重算板内温度计指标。"""

from __future__ import annotations

import datetime as dt
import math
from collections.abc import Mapping
from typing import Any

from my_trader_pkg.intel.market_data_sync import FEED_COVERAGE_MIN
from my_trader_pkg.intel.market_state.layers import board_slice_for_code
from my_trader_pkg.intel.thermometer import (
    NEW_HIGH_WINDOW,
    count_new_high_low,
    limit_up_count,
    money_effect_continuation,
    new_high_low_flags,
    turnover_concentration,
)

BOARD_IDS = {"主板": "main-board", "科创板": "star-board", "创业板": "chinext-board"}


def _board_metrics(
    symbols: list[str],
    stock_bars: Mapping[str, Mapping[dt.date, dict[str, Any]]],
    names: Mapping[str, str],
    calendar: Mapping[str, list[dt.date]],
) -> dict[str, Any]:
    current_n = 0
    histories: dict[str, list[float]] = {}
    amounts: dict[str, float] = {}
    limit_frames: dict[str, dict[str, Any]] = {}
    previous_highs: list[tuple[float, float]] = []
    for symbol in symbols:
        sessions = calendar[symbol[-2:]]
        bars = stock_bars.get(symbol, {})
        today = bars.get(sessions[-1])
        if today is None:
            continue
        current_n += 1
        amount = today.get("amount")
        if isinstance(amount, (int, float)) and math.isfinite(amount) and amount > 0:
            amounts[symbol] = amount
        if len(sessions) >= 2 and sessions[-2] in bars and names.get(symbol):
            limit_frames[symbol] = {
                "name": names[symbol],
                "close": today["close"],
                "prev_close": bars[sessions[-2]]["close"],
            }
        window = sessions[-NEW_HIGH_WINDOW - 1 :]
        if len(window) != NEW_HIGH_WINDOW + 1 or any(day not in bars for day in window):
            continue
        history = [bars[day]["close"] for day in window]
        histories[symbol] = history
        if len(sessions) > len(window) and (anchor := sessions[-len(window) - 1]) in bars:
            yesterday_is_high, _ = new_high_low_flags([bars[anchor]["close"], *history[:-1]])
            if yesterday_is_high:
                previous_highs.append((history[-2], history[-1]))

    expected_n = len(symbols)
    need = max(1, math.ceil(expected_n * FEED_COVERAGE_MIN))
    breadth_ready = len(histories) >= need
    nh, nl = count_new_high_low(histories) if breadth_ready else (None, None)
    return {
        "status": "ok" if breadth_ready else "insufficient",
        "coverage": {
            "expected_n": expected_n,
            "current_n": current_n,
            "breadth_n": len(histories),
            "limit_up_check_n": len(limit_frames),
        },
        "coverage_min_ratio": FEED_COVERAGE_MIN,
        "c2_new_high_n": nh,
        "c2_new_low_n": nl,
        "c2_net_breadth_pct": round(100 * (nh - nl) / len(histories), 4)
        if nh is not None and nl is not None
        else None,
        "c3_turnover_concentration": turnover_concentration(amounts)
        if len(amounts) >= need
        else None,
        "c5_limit_up_n": limit_up_count(limit_frames) if len(limit_frames) >= need else None,
        "c8_continuation_return": money_effect_continuation(previous_highs)
        if breadth_ready
        else None,
        "unavailable_dimensions": {
            "C1": "缺同一快照的主线成分证据",
            "C4": "全市场两融数据不可分摊",
            "C6": "缺同一快照的主线成分证据",
            "C7": "缺板内滚动标定数据",
        },
        "temperature": None,
        "temperature_status": "pending_calibration",
    }


def board_readings(
    stock_bars: Mapping[str, Mapping[dt.date, dict[str, Any]]],
    names: Mapping[str, str],
    calendar: Mapping[str, list[dt.date]],
    metadata: Mapping[str, Any],
    *,
    selected: set[str] | None = None,
) -> dict[str, dict[str, Any]]:
    members: dict[str, list[str]] = {name: [] for name in BOARD_IDS}
    for symbol in stock_bars:
        board = board_slice_for_code(symbol[:6])
        if board in members:
            members[board].append(symbol)
    return {
        qualified_id: {
            **metadata,
            **_board_metrics(members[board], stock_bars, names, calendar),
            "kind": "board",
            "qualified_id": qualified_id,
            "name": f"{board}（板内）",
            "metric_version": "board_breadth_v1",
        }
        for board, qualified_id in BOARD_IDS.items()
        if selected is None or qualified_id in selected
    }
