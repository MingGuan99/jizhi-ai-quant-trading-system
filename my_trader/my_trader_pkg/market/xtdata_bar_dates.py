"""xtdata 日线 bar 的交易日归一 —— 唯一实现（2026-11-19）。

为什么以 ``time`` 列为准：xtdata ``get_market_data_ex`` / ``get_local_data`` 返回的
1d DataFrame **索引标签由 SDK 按宿主时区格式化**，而 ``time`` 是 UTC 毫秒时间戳。
实测（2026-11-19，主机 ``Eastern Standard Time``，``Asia/Shanghai`` = UTC+8）：
``time=1795017600000`` = UTC 2026-11-18 16:00 = 北京 2026-11-19 00:00，同一行
SDK 索引标签却是 ``20261118``（美东本地 11-18 11:00），QMT 客户端 UI 显示
2026-11-19。按索引入库会把整条股票池数据静默错位一天。

契约（唯一实现，禁止在调用点各写一套）：
1. 交易日一律由 UTC 毫秒 ``time`` 按 ``Asia/Shanghai`` 归一，**不依赖** SDK 索引标签；
2. 帧缺 ``time`` 列、或某行 ``time`` 不是「正数整毫秒」⇒ 抛
   :class:`DailyBarDateError`（fail-closed：不猜索引、不静默落库）；
3. 不填充、不补日、不改任何行情数值。
"""

from __future__ import annotations

import datetime as dt
import math
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ


class DailyBarDateError(ValueError):
    """日线帧无法按 ``time`` 判定交易日（缺列/坏值），按保守口径拒绝落库。"""


def _row_count(frame: Any) -> Any:
    try:
        return len(frame)
    except TypeError:
        return "UNKNOWN"


def normalize_daily_trade_dates(frame: Any, *, context: str) -> list[dt.date]:
    """按 UTC 毫秒 ``time`` 列归一为 ``Asia/Shanghai`` 交易日，与行位置逐一对齐。

    ``context`` 进错误文案（调用点 + 标的），保证缺 ``time`` 时可诊断到来源；
    空帧返回空列表（合法「无历史」结论，不伪造日期）。
    """
    columns = getattr(frame, "columns", None)
    if columns is None or "time" not in columns:
        raise DailyBarDateError(
            f"{context}: 日线帧缺少 time 列（现有列={list(columns) if columns is not None else '无'}，"
            f"行数={_row_count(frame)}）。time 是 UTC 毫秒，是判定中国交易日的唯一依据；"
            "SDK 索引标签按宿主时区格式化，美东等非北京时区主机上会偏移一天，"
            "故按保守口径拒绝回退索引、拒绝落库。"
        )
    raw_values = list(frame["time"])
    if not raw_values:
        return []
    import pandas as pd

    numeric = pd.to_numeric(pd.Series(raw_values, dtype="object"), errors="coerce")
    invalid: list[tuple[int, Any]] = []
    for position, (raw, converted) in enumerate(zip(raw_values, numeric, strict=True)):
        if isinstance(raw, bool) or pd.isna(converted):
            invalid.append((position, raw))
            continue
        value = float(converted)
        # 只接受正数整毫秒：NaN/Inf/0/负数/带小数（非 ms 单位）都不能冒充交易日。
        if not math.isfinite(value) or value <= 0 or value != int(value):
            invalid.append((position, raw))
    if invalid:
        preview = "，".join(f"行{position}={raw!r}" for position, raw in invalid[:5])
        raise DailyBarDateError(
            f"{context}: 日线帧有 {len(invalid)} 行 time 不是正数整毫秒（示例：{preview}），"
            "无法判定交易日；按保守口径拒绝落库，不猜日期。"
        )
    stamps = pd.to_datetime(numeric.astype("int64"), unit="ms", utc=True).dt.tz_convert(CN_TZ)
    return [stamp.date() for stamp in stamps]


def daily_trade_date_keys(frame: Any, *, context: str) -> list[str]:
    """同 :func:`normalize_daily_trade_dates`，但返回 ``YYYYMMDD`` 字符串（落库/索引口径）。"""
    return [day.strftime("%Y%m%d") for day in normalize_daily_trade_dates(frame, context=context)]
