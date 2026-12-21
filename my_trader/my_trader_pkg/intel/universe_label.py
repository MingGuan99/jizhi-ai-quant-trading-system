"""可投域快照 (universe_snapshots) 标签口径的唯一换算家 (UP-N12, 2026-11-28).

标签 = 快照落库键 ``biz_date``。同一份快照只有一个数据截止日 (PIT cutoff):
标签 ``L`` 的快照由业务日 ``previous_trading_day(L)`` 收盘后 16:10 的 universe 批生成。

**阶段规则**: 读哪个标签只由「批业务日 + 该批的阶段声明」决定, **不看墙钟**。
跨零点补跑、盘前重跑同一业务日读同一份快照; 业务日 D 由调用方按既有业务日口径给出。

- 盘后 (``afterclose``): 业务日 D 16:10 当天产物, PIT 截止 D,
  标签 = ``next_trading_day(D)``。universe 批自身写标签即此口径。
- 盘前 (``preopen``): 业务日 D 盘前读前一晚产物, PIT 截止 ``previous_trading_day(D)``,
  标签 = ``D``。

交易日历只复用 :mod:`my_trader_pkg.market.trading_session` 既有
``next_trading_day`` / ``previous_trading_day``, 不另写日历; 调用时按 ``trading_session``
模块属性取用 (对原先在函数内延迟导入的调用方, 取值时机不变; ``universe.py`` 原先用
模块顶部绑定的名字, 现改为经本模块, 其控钟补丁面相应改到本模块函数或
``trading_session``)。本模块纯函数、无 IO, 不导入 intel 其他模块 (避免循环导入)。

MT 盘后池键 (``scheduled_mt_pool_day``) 与盘后标签同值, 现有代码把二者绑定在
:func:`afterclose_universe_label` 上: 若日后标签规则变化, MT 池键须同步评估。
"""

from __future__ import annotations

import datetime as _dt
from typing import Literal

from my_trader_pkg.market import trading_session as _trading_session

UniversePhase = Literal["afterclose", "preopen"]

PHASE_AFTERCLOSE: UniversePhase = "afterclose"
PHASE_PREOPEN: UniversePhase = "preopen"


def afterclose_universe_label(day: _dt.date) -> _dt.date:
    """盘后口径: 业务日 ``day`` 16:10 产物 (PIT 截止 ``day``) 的快照标签."""
    return _trading_session.next_trading_day(day)


def preopen_universe_label(day: _dt.date) -> _dt.date:
    """盘前口径: 业务日 ``day`` 盘前读的前一晚产物标签 (PIT 截止上一交易日)."""
    return day


def snapshot_cutoff(label: _dt.date) -> _dt.date:
    """快照标签 → 该快照的数据截止日 (``previous_trading_day(label)``).

    入参必须是**标签** (``universe_snapshots.biz_date``), 不是批业务日; 截止日是
    快照本身的属性, 与读取阶段无关, 故不带阶段参数 (避免把业务日误当标签传入时
    被阶段声明掩盖)。与 :func:`afterclose_universe_label` 在交易日上互逆; 非交易日
    输入的正向标签反算回其前一交易日 (真实 PIT 截止)。
    """
    return _trading_session.previous_trading_day(label)


__all__ = [
    "PHASE_AFTERCLOSE",
    "PHASE_PREOPEN",
    "UniversePhase",
    "afterclose_universe_label",
    "preopen_universe_label",
    "snapshot_cutoff",
]
