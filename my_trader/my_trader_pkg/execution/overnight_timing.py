"""隔夜预埋单提交时序工具 —— 从 ``overnight_orders`` 搬出（大文件棘轮拆分，2026-09-14）。

拆分缘由：``overnight_orders.py`` 增至 1013 行，超 ``python_large_files`` 棘轮
（1000 行）。本模块整体搬出「提交时间配置 / CN 今日 / 下一交易日 / 距提交秒数」
这四个无状态时序函数（**语义零改动**，仅搬运），``overnight_orders`` 侧保留
import 再导出，既有调用面（``overnight_orders._seconds_until_submit`` 等测试
monkeypatch 路径）不受影响。
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.market.trading_session import next_trading_day

logger = logging.getLogger(__name__)

# BUG-15 修复 (2026-06-12): 集合竞价提交时间改为通过环境变量配置，
# 默认 09:24:55（比竞价截止 09:25:00 提前 5 秒），避免网络延迟错过竞价窗口。
# 使用 env_utils.env_str 读取 MT_OVERNIGHT_SUBMIT_TIME，格式 "HH:MM:SS"。
_DEFAULT_SUBMIT_HOUR = 9
_DEFAULT_SUBMIT_MINUTE = 24
_DEFAULT_SUBMIT_SECOND = 55


def _get_submit_time() -> tuple[int, int, int]:
    """读取可配置的集合竞价提交时间，格式 ``MT_OVERNIGHT_SUBMIT_TIME=HH:MM:SS``."""
    from my_trader_pkg.env_utils import env_str

    raw = env_str("MT_OVERNIGHT_SUBMIT_TIME", "")
    if raw:
        try:
            parts = raw.strip().split(":")
            if len(parts) == 3:
                h, m, s = int(parts[0]), int(parts[1]), int(parts[2])
                if 0 <= h <= 23 and 0 <= m <= 59 and 0 <= s <= 59:
                    return h, m, s
        except (ValueError, IndexError):
            logger.debug("MT_OVERNIGHT_SUBMIT_TIME 部分解析失败, 走下方统一告警: %s", raw)
        logger.warning(
            "MT_OVERNIGHT_SUBMIT_TIME='%s' 格式非法（需 HH:MM:SS），使用默认 %02d:%02d:%02d",
            raw,
            _DEFAULT_SUBMIT_HOUR,
            _DEFAULT_SUBMIT_MINUTE,
            _DEFAULT_SUBMIT_SECOND,
        )
    return (_DEFAULT_SUBMIT_HOUR, _DEFAULT_SUBMIT_MINUTE, _DEFAULT_SUBMIT_SECOND)


def _today_cn() -> str:
    """当前 CN 交易日历日(YYYY-MM-DD) —— 模块内唯一取『今天』入口.

    集中一点同时服务过期判定/提交窗判定(棘轮 code_debt_naive_datetime 只减不增)。
    """
    return datetime.now(tz=CN_TZ).strftime("%Y-%m-%d")


def _next_trading_date() -> str:
    """计算下一个交易日（债-09 收敛: XSHG 交易日历, 含节假日/调休补班）."""
    now = datetime.now(tz=CN_TZ)
    # G2-1 (执行域审计 2026-09-15): 「已过窗」边界与提交时刻同源 —— 此前用
    # 15:00 收盘口径, 盘中(提交时刻~15:00)落的单拿到当日 trade_date 却已错过
    # 09:24:55 提交窗, 永不提交、次日被 expire_stale_orders 静默转 EXPIRED
    # (漏单死窗)。边界与 _seconds_until_submit 的 delta<=0 翻日口径一致。
    submit_h, submit_m, submit_s = _get_submit_time()
    submit_today = now.replace(hour=submit_h, minute=submit_m, second=submit_s, microsecond=0)
    next_day = now + timedelta(days=1) if now >= submit_today else now
    # start=前一日 → 候选从 next_day 当天起（含当日），经 next_trading_day 跳过
    # 周末与法定节假日；日历不可用 fail-open 按工作日近似
    return next_trading_day(next_day.date() - timedelta(days=1)).strftime("%Y-%m-%d")


def _seconds_until_submit() -> float:
    """计算距离下次提交时间的秒数."""
    now = datetime.now(tz=CN_TZ)
    submit_h, submit_m, submit_s = _get_submit_time()
    target = now.replace(
        hour=submit_h,
        minute=submit_m,
        second=submit_s,
        microsecond=0,
    )
    delta = (target - now).total_seconds()
    # 如果今天的时间已过，目标为明天
    if delta <= 0:
        target = (now + timedelta(days=1)).replace(
            hour=submit_h,
            minute=submit_m,
            second=submit_s,
            microsecond=0,
        )
        delta = (target - now).total_seconds()
    return delta
