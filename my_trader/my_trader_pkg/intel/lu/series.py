"""打板泳道的日线整形（纯函数）：行情帧 → 共享层 ``BoardRow`` 序列 + 结算用 ``DayBar``.

涨停判据、档位、连板一律经 ``board_series_common.analyze_symbol``（共享唯一实现），本模块
只做两件事：① 把文件输入帧里的停牌行（``suspendFlag`` = 1）与坏价行剔掉，不编造；
② 另存开盘、最低价，供形态判定与纸面结算用（``BoardRow`` 不带这两列）。
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from dataclasses import dataclass, field
from typing import Any

import numpy as np

from my_trader_pkg.intel.board_series_common import BoardRow, analyze_symbol
from my_trader_pkg.intel.lu.outcomes import DayBar

logger = logging.getLogger("intel.lu.series")


@dataclass(frozen=True)
class SymbolSeries:
    code: str
    name: str
    rows: list[BoardRow]
    #: {交易日: (开, 高, 低)}；与 ``rows`` 同一批有效 bar
    ohlc: dict[_dt.date, tuple[float, float, float]] = field(default_factory=dict)

    @property
    def dates(self) -> list[_dt.date]:
        return [_dt.date.fromisoformat(r.biz_date) for r in self.rows]

    def day_bars(self) -> dict[_dt.date, DayBar]:
        """逐日结算 bar；涨跌停价按该日档位复算（同 ``momentum_entry`` 权威）。"""
        from my_trader_pkg.intel.momentum_entry import limit_down_price, limit_price

        out: dict[_dt.date, DayBar] = {}
        for row in self.rows:
            day = _dt.date.fromisoformat(row.biz_date)
            open_, high, low = self.ohlc[day]
            out[day] = DayBar(
                day=day,
                open=open_,
                high=high,
                low=low,
                close=row.close,
                pre_close=row.pre_close,
                limit_up=limit_price(row.pre_close, row.limit_pct),
                limit_down=limit_down_price(row.pre_close, row.limit_pct),
            )
        return out


def _finite(value: Any) -> float | None:
    """数值且有限才取值（布尔、字符串、None、NaN、inf 一律视为缺失，不抛异常、不当零）。"""
    if isinstance(value, bool) or not isinstance(value, (int, float, np.number)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _finite_positive(value: Any) -> float | None:
    number = _finite(value)
    return number if number is not None and number > 0 else None


def series_from_frame(code: str, name: str, frame: Any, biz_date: _dt.date) -> SymbolSeries | None:
    """单票日线帧（索引为交易日，列含 open/high/low/close/preClose/amount）→ 序列。

    停牌行（``suspendFlag`` = 1）、开高低收或前收非正、日期越过 ``biz_date``、同日重复的行
    一律剔除；剔完为空返回 None。成交额非法记 None，不当零。
    """
    if frame is None or len(frame) == 0:
        return None
    parsed: dict[_dt.date, tuple[float, float, float, float, float, float | None]] = {}
    duplicates: set[_dt.date] = set()
    dropped = 0
    has_suspend = "suspendFlag" in frame
    for stamp, row in frame.iterrows():
        day = stamp.date() if hasattr(stamp, "date") else _dt.date.fromisoformat(str(stamp)[:10])
        if day > biz_date:
            continue
        if day in parsed:
            duplicates.add(day)
            continue
        if has_suspend:
            # 官方标记：0 正常、1 停牌、-1 当日起复牌；标记不可读按停牌剔除并计数留痕
            suspend = _finite(row.get("suspendFlag"))
            if suspend not in (0.0, -1.0):
                dropped += 1
                continue
        prices = [
            _finite_positive(row.get(k)) for k in ("open", "high", "low", "close", "preClose")
        ]
        open_, high, low, close, pre_close = prices
        if open_ is None or high is None or low is None or close is None or pre_close is None:
            dropped += 1
            continue
        amount = _finite(row.get("amount"))
        if amount is not None and amount < 0:
            amount = None
        parsed[day] = (open_, high, low, close, pre_close, amount)
    if dropped or duplicates:
        logger.debug("%s 日线剔除停牌或坏价 %d 行、重复日 %d 个", code, dropped, len(duplicates))
    dates = sorted(parsed.keys() - duplicates)
    if not dates:
        return None
    rows = analyze_symbol(
        code=code,
        name=name,
        dates=dates,
        closes=[parsed[d][3] for d in dates],
        pre_closes=[parsed[d][4] for d in dates],
        amounts=[parsed[d][5] for d in dates],
        highs=[parsed[d][1] for d in dates],
    )
    ohlc = {d: (parsed[d][0], parsed[d][1], parsed[d][2]) for d in dates}
    return SymbolSeries(code=code, name=name, rows=rows, ohlc=ohlc)


__all__ = ["SymbolSeries", "series_from_frame"]
