"""时区与交易日工具.

A 股相关的所有跨日逻辑必须以 Asia/Shanghai 民用日历为准，
避免在海外服务器或本机 TZ 错配的环境上让"今天"出现两套定义——
DailyLossGuard 的跨日重置、Engine 仓位 T+1、ORB 日内首笔判定都依赖同一日界.

历史踩坑：曾在 daily_loss_guard / risk_manager / engine_position_guard /
backtest_runner / orb_breakout 中各自复制 ``_CN_TZ`` 与 ``_cn_trading_day``，
其中 ``risk_manager.py`` 注释还显式标注"本地复制以避免循环依赖"——本模块
作为零依赖叶子模块取代该复制.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from datetime import date, datetime, time, timedelta, timezone, tzinfo
from time import struct_time
from typing import Any

try:
    from zoneinfo import ZoneInfo  # Python 3.9+

    CN_TZ: tzinfo = ZoneInfo("Asia/Shanghai")
except Exception:  # pragma: no cover - 仅在缺 tzdata 的极端环境上回退
    CN_TZ = timezone(timedelta(hours=8), name="Asia/Shanghai")

logger = logging.getLogger(__name__)


def cn_trading_day() -> date:
    """返回当前 **Asia/Shanghai 自然日**（⚠ 名称是历史误导，它不是交易日历解析结果）。

    实现就是 ``now_cn().date()`` —— **不做任何交易日历判定**。交易日语义在别处：
    ``my_trader_pkg.market.trading_session.is_trading_day()``（写闸）。2026-09-30 复核时
    发现仓内既有文案已确认过这一事实（``market_state/run.py`` 的
    「cn_trading_day=自然日, schtasks 周中假期照触发」）。

    **批业务键（pool 数据的业务日）请用唯一生成者**
    ``my_trader_pkg.intel.source_registry.business_day``（SPEC §8.1 `batch_key_source`）；
    本函数保留为「今天」的轻量取值点，供日期参数默认值/因子锚点/人类可读 id 等非批键场景使用。
    （「同一个今天两个名字」的收敛见登记项，不在 R1 范围内。）

    交易日切换以 09:00 之前为安全分界（开盘 09:30 之前）；
    若改为 16:00 切换（收盘后），需要同时调整跨日重置语义.

    J2-F-06 半冻结钟收敛 (2026-09-19, 第二轮 SPEC §4 项③): 改由 ``now_cn()`` 派生
    —— 与 ``MT_TEST_NOW_CN`` 测试钩子**单源**, 消除同进程「两个今天」(conftest
    全局冻结 ``now_cn()`` 时, 旧实现 ``cn_trading_day()`` 仍取真实墙钟日)。
    **生产默认语义不变**: 无 env 时 ``now_cn()`` 即 ``datetime.now(CN_TZ)``
    ⇒ 墙钟路径逐字节等价于原 ``datetime.now(CN_TZ).date()``。
    """
    return now_cn().date()


def cn_trading_day_plus_days(offset_days: int) -> date:
    """返回当前交易日加上 offset_days 个自然日后的日期.

    用于止损锁定到期日计算等场景.
    """
    return cn_trading_day() + timedelta(days=offset_days)


def now_cn() -> datetime:
    """返回 Asia/Shanghai 当前时间（可被 ``MT_TEST_NOW_CN`` 测试钩子覆盖）.

    Arch-01 收敛 (2026-05-10): 从 trading_session.py / after_hours_trading.py
    的重复定义收敛到 tz_utils.py 单源.

    测试钩子：``MT_TEST_NOW_CN`` 设为 ``YYYY-MM-DD HH:MM:SS`` 时返回该时间（按 CN_TZ）.
    解析失败回退到真实当前时间，不抛异常.
    """
    override = os.environ.get("MT_TEST_NOW_CN", "").strip()
    if override:
        try:
            dt = datetime.fromisoformat(override)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=CN_TZ)
            elif dt.utcoffset() != CN_TZ.utcoffset(dt):
                # 仅非北京偏移才投影；已是 +08:00 时保留入参自带 tzinfo（S1-09 契约:
                # aware 覆盖值不得被强制换成 CN_TZ 对象，否则「同一瞬间两种 tz」无法断言）。
                return dt.astimezone(CN_TZ)
            return dt
        except ValueError:
            logger.debug("MT_TEST_NOW_CN %r 解析失败，回退真实时间", override, exc_info=True)
            pass
    return datetime.now(CN_TZ)


def parse_iso_cn(value: str | None) -> datetime | None:
    """ISO 时间字符串 → Asia/Shanghai aware datetime.

    兼容历史库 naive/aware 混装 (快讯源 published_at 部分带 +08:00 部分裸串):
    naive 一律按 CN 本地时间补齐 (本机 TZ ≠ CN 也不漂移); 带时区先转 CN;
    无法解析返回 None, 调用方降级 (禁抛异常进热路径).
    """
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value))
    except (ValueError, TypeError):
        return None
    return as_cn(dt)


def as_cn(value: datetime) -> datetime:
    """无偏移项目时间按北京解释；带偏移时间保留真实时刻并转为北京。"""
    return value.replace(tzinfo=CN_TZ) if value.tzinfo is None else value.astimezone(CN_TZ)


def cn_localtime(timestamp: float | None = None) -> struct_time:
    """系统 epoch 投影为北京时间 struct_time，不读取宿主时区。"""
    current = now_cn() if timestamp is None else datetime.fromtimestamp(timestamp, CN_TZ)
    return current.timetuple()


def allow_new_orders_before(cutoff: str, now: datetime | None = None) -> bool:
    """是否仍允许开新仓 (HH:MM 含端点, 与 ebb_no_new_after 拉起窗口同口径).

    空串 / None 表示不限制。cutoff 非法 → 保守 False (不停在脏配置上开仓)。
    now 缺省 ``now_cn()``; 带 tz 的 datetime 先转到 Asia/Shanghai 再比墙钟。
    """
    raw = (cutoff or "").strip()
    if not raw:
        return True
    try:
        hh_s, mm_s = raw.split(":", 1)
        limit = time(int(hh_s), int(mm_s))
    except ValueError:
        return False
    current = now or now_cn()
    if current.tzinfo is not None:
        current = current.astimezone(CN_TZ)
    wall = current.time().replace(tzinfo=None)
    return wall <= limit


# 兼容旧导入：保留下划线别名供存量代码继续 import（_CN_TZ 为权威名, 见 authority_sources）.
_CN_TZ = CN_TZ


def date_stamp(d: date) -> str:
    """日期 → ``YYYYMMDD`` 紧凑串（落盘文件名 / 报告戳记用）。

    I1 单源化 (2026-09-17): 原为 ``intel/momentum_confirm/pool_chain.py`` /
    ``intel/momentum_confirm/report.py`` / ``intel/nt_sim_accounts.py`` 三处
    逐字重复的私有 ``_stamp``，收敛至本模块（时间工具唯一权威面）。
    """
    return d.strftime("%Y%m%d")


def tick_beijing_day(tick: Mapping[str, Any]) -> date | None:
    """行情 tick 的**北京时间业务日**；无法判定返回 ``None``。

    2026-12-03 现场：xtquant ``get_full_tick`` 的 ``timetag`` 文本按**宿主时区**格式化
    （纽约主机上北京 09:54 的 tick 显示成 ``20261202 20:54``），池链新鲜度判据拿它跟北京
    业务日比对 ⇒ 每根 tick 都被判「过期」（``stale_tick=45``、条目全空、``mc.series.*``
    恒 DEGRADED）。``auction_rank._tick_fresh`` 早已改用 epoch 毫秒 + ``CN_TZ``，本函数把
    该口径收敛为唯一实现，供所有读取点复用。

    判定顺序：``time``（SDK 的 epoch 毫秒，时区无关）→ 退化为 ``timetag`` 前 8 位
    （宿主时区语义，仅在 epoch 缺失时兜底）。
    """
    if not isinstance(tick, Mapping):
        return None
    day: date | None = None
    if tick.get("time") is not None:
        # ``time`` 存在即**必须**可信：解析失败视为数据不可靠（fail-closed 判过期），
        # 不得退回宿主时区语义的 timetag（既有钉子
        # tests/test_intel_auction_chain_cn_clock_20261124.py 钉住该语义）。
        timestamp_ms = _epoch_ms(tick.get("time"))
        if timestamp_ms <= 0:
            return None
        try:
            day = datetime.fromtimestamp(timestamp_ms / 1000.0, CN_TZ).date()
        except (OverflowError, OSError, ValueError):
            day = None
        return day
    head = str(tick.get("timetag") or "").strip()[:8]
    if len(head) == 8 and head.isdigit():
        try:
            day = date(int(head[:4]), int(head[4:6]), int(head[6:8]))
        except ValueError:
            day = None
    return day


def _epoch_ms(value: Any) -> float:
    """把 tick 的 ``time`` 归一为 epoch 毫秒（无法解析返回 0.0，不抛）。"""
    if isinstance(value, bool):
        return 0.0
    if isinstance(value, (int, float)):
        return float(value) if value > 0 else 0.0
    if isinstance(value, str):
        try:
            parsed = float(value.strip())
        except ValueError:
            parsed = 0.0
        return parsed if parsed > 0 else 0.0
    return 0.0


__all__ = [
    "CN_TZ",
    "_CN_TZ",
    "allow_new_orders_before",
    "as_cn",
    "cn_localtime",
    "cn_trading_day",
    "cn_trading_day_plus_days",
    "date_stamp",
    "tick_beijing_day",
    "now_cn",
    "parse_iso_cn",
]
