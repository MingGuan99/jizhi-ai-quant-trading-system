"""行情同步日期闸、落盘时间证据与跳过返回契约。

``market_data_sync.py`` 已越过 1000 行阈值，而日期闸判据、跳过文案与跳过分支
返回 dict 都是不依赖同步主体状态的纯函数，故独立成模块。调用方仍从
``market_data_sync`` 的模块级别名取用 ``_gate_date`` / ``_gate_skip_code`` /
``_skip_result``，既有 4 处 ``monkeypatch.setattr(sync, "_gate_date", ...)`` 的
**判据替换面**继续生效（仍决定「是否跳过」与跳过文案）。

已知边界（不掩盖）：``skip_reason`` 机器码由 :func:`gate_skip_code` **现判**得到，
与判据是同一套谓词但**两次取钟**。判据被替身替换时该码可能与替身意图不符 ——
此时取 ``"unknown"``，是如实的未知而非编造的原因；需要码的替身请一并替换
``_gate_skip_code``。跨 15:00 边界的极小竞态同理落到 ``"unknown"``，由 15:40
实跑心跳覆盖。本模块不得反向 import ``market_data_sync``，避免循环导入。
"""

from __future__ import annotations

import datetime as _dt
import logging
from typing import Any

import pandas as pd

from my_trader_pkg.common.tz_utils import CN_TZ, now_cn

MARKET_CLOSE = _dt.time(15, 0)
logger = logging.getLogger("intel.market_data_sync")

#: 日期闸跳过文案（按 :func:`gate_skip_code` 的机器码取文案）。
#: 未来日与当日 15:00 前共用「尚未收盘」文案（既有值班口径，不改）。
_GATE_SKIP_TEXT = {
    "future_day": "目标日 {day} 尚未收盘，当日数据不存在",
    "before_close": "目标日 {day} 尚未收盘，当日数据不存在",
    "non_trading_day": "目标日 {day} 非交易日",
}


def gate_skip_code(biz_date: _dt.date) -> str:
    """日期闸的**机器可读**跳过原因（空串 = 放行）。

    ``gate_date`` 的中文文案由本函数的码派生，监控侧（心跳 ``skip_reason``）
    只认这里的码、不解析中文。区分「非交易日」与「未收盘/未来日」是必需的：

    - ``non_trading_day`` = 周中法定节假日照触发脚本后的**正确自退**，
      watchdog 不得告警（否则每个假日都刷一条，淹没真告警）；
    - ``before_close`` / ``future_day`` = 目标业务日本该有数据却没同步，
      属 2026-11-13 空跑事故同族，watchdog 须告警。
    """
    now = now_cn()
    if biz_date > now.date():
        return "future_day"
    if biz_date == now.date() and now.time() < MARKET_CLOSE:
        return "before_close"
    from my_trader_pkg.market.trading_session import is_trading_day

    if not is_trading_day(_dt.datetime.combine(biz_date, _dt.time(12, 0))):
        return "non_trading_day"
    return ""


def coverage_bar_day(frame: Any, *, minute: bool) -> str:
    """日线取末根日期；盘后分钟腿只统计到达收盘的有效时间证据。"""
    columns = getattr(frame, "columns", ())
    if "time" in columns:
        stamps = pd.to_datetime(
            frame["time"], unit="ms", utc=True, errors="coerce" if minute else "raise"
        )
        stamps = pd.DatetimeIndex(stamps).tz_convert(CN_TZ)
    elif minute:
        index = pd.Index(frame.index).astype(str)
        # 本地紧凑时间索引可带毫秒后缀；日期戳本身不能作分钟证据。
        valid_shape = index.str.fullmatch(r"[0-9]{14}(?:\.[0-9]{3})?")
        stamps = pd.to_datetime(
            index.where(valid_shape).str.slice(stop=14), format="%Y%m%d%H%M%S", errors="coerce"
        )
    else:
        return str(frame.index[-1])

    if minute:
        if stamps.hasnans:
            logger.warning("分钟线时间字段非法，跳过该标的覆盖统计")
            return ""
        closes = stamps[stamps.time == MARKET_CLOSE]
        return closes.max().strftime("%Y%m%d") if len(closes) else ""
    stamps = stamps.dropna()
    return stamps[-1].strftime("%Y%m%d") if len(stamps) else str(frame.index[-1])


def is_confirmed_suspension(frame: Any) -> bool:
    """只认 SDK 日线的明确停牌标记（1），正常与当日复牌仍需分钟证据。"""
    columns = getattr(frame, "columns", ())
    if "suspendFlag" not in columns or ("time" in columns and pd.isna(frame["time"].iloc[-1])):
        return False
    flag = frame["suspendFlag"].iloc[-1]
    return bool(pd.api.types.is_number(flag) and not pd.api.types.is_bool(flag) and flag == 1)


def gate_date(biz_date: _dt.date) -> tuple[bool, str]:
    """日期闸：仅已完成交易日可同步（与 fetch_zt_lhb 双闸同族）。

    返回 (是否放行, 跳过原因)。非交易日 / 当日 15:00 前 / 未来日 → 跳过。
    判据唯一实现在 :func:`gate_skip_code`（机器码），本函数只负责文案。
    """
    code = gate_skip_code(biz_date)
    if not code:
        return True, ""
    return False, _GATE_SKIP_TEXT[code].format(day=biz_date)


def skip_result(biz_date: _dt.date, why: str, *, skip_code: str | None = None) -> dict[str, Any]:
    """构造日期闸跳过的批返回 dict（rc=0 但机器可读面写明「跳过」）。

    2026-11-13 空跑事故（P0 可见性）：原返回 ok=True/degraded=False 且 stats
    无 mode ⇒ run_batch rc=0、心跳与成功不可分、watchdog 只认 mode=="skip"
    的分支永不命中。rc 契约保持（跳过不是失败，仍 rc=0），但把「跳过」写进
    机器可读面：mode=skip + skip_reason + trading_day + business_day
    （business_day 也是心跳白名单字段）。非交易日自退由 watchdog 按
    trading_day=False 放过；交易日却跳过才告警（见
    ``scripts/intel_batch_watchdog.py``）。``skip_code`` 由调用方传入，保留
    模块级 monkeypatch 面。
    """
    code = (gate_skip_code(biz_date) if skip_code is None else skip_code) or "unknown"
    from my_trader_pkg.market.trading_session import is_trading_day

    trading_day = is_trading_day(_dt.datetime.combine(biz_date, _dt.time(12, 0)))
    return {
        "ok": True,
        "degraded": False,
        "skipped": why,
        "message": f"行情同步跳过: {why}",
        "stats": {
            "biz_date": biz_date.isoformat(),
            "business_day": biz_date.isoformat(),
            "mode": "skip",
            "skip_reason": code,
            "trading_day": trading_day,
            "skipped": why,
            "elapsed_s": 0.0,
        },
    }
