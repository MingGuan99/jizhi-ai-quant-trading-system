"""运行期临时禁用的超期判据（SCH-01）：注册器与计划任务页共用的唯一实现。

只读：不读写 Windows 任务；Web 不得 import ``scripts/``，所以判据放在包内。
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, datetime, timedelta


#: SCH-01（2026-11-24 股票池深度审计）：运行期临时禁用必须带首次出现时间。
#: 11-16 隔离轮换后 intensity 的 f03 物理任务一直禁用，注册器每次按注册前快照原样
#: 延续为 ``temporarily_disabled``、verify 放行，连续多个交易日池链缺维无人察觉。
#: 判红口径：持续满 24 小时**且**其间跨过至少一个交易日（周末禁用不误报，注册围栏
#: 的瞬时禁用不误报）。
TEMPORARILY_DISABLED_MIN_AGE = timedelta(hours=24)
#: 旧收据只有名单、没有首次出现时间：时长不可核，按 fail-closed 记哨兵值并直接判红。
TEMPORARILY_DISABLED_SINCE_UNKNOWN = "unknown"


def _trading_days_after(start: date, end: date) -> int:
    """``(start, end]`` 内的交易日数；跨度超过 60 天按 60 封顶（只用于判阈值）。"""
    from my_trader_pkg.market.trading_session import is_trading_day

    count = 0
    day = start
    for _ in range(60):
        if day >= end:
            break
        day += timedelta(days=1)
        # 日历不可用时 is_trading_day 返回 True（fail-open）：方向是多报，不会漏报。
        if is_trading_day(day):
            count += 1
    return count


def overdue_temporarily_disabled(
    receipt: Mapping[str, object], now: datetime
) -> list[tuple[str, str]]:
    """收据中禁用超期的任务，返回 ``[(逻辑名, 首次出现时间)]``。"""
    from my_trader_pkg.common.tz_utils import parse_iso_cn

    raw_list = receipt.get("temporarily_disabled")
    names = (
        [item for item in raw_list if isinstance(item, str)] if isinstance(raw_list, list) else []
    )
    raw_since = receipt.get("temporarily_disabled_since")
    since_map = raw_since if isinstance(raw_since, Mapping) else {}
    overdue: list[tuple[str, str]] = []
    for name in sorted(names):
        raw = since_map.get(name)
        since = parse_iso_cn(raw) if isinstance(raw, str) else None
        if since is None:
            overdue.append((name, TEMPORARILY_DISABLED_SINCE_UNKNOWN))
            continue
        if now - since >= TEMPORARILY_DISABLED_MIN_AGE and (
            _trading_days_after(since.date(), now.date()) >= 1
        ):
            overdue.append((name, str(raw)))
    return overdue
