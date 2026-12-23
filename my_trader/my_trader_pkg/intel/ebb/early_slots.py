"""退潮早盘分时点初级池 —— 时点常量与产物路径单源 (2026-12-17 用户裁决).

9:35 选股太晚 (个股已拉起), 用户裁决把初级池选股前移到开盘后九个时点, 每个时点
独立成池, 筛选条件与 9:35 ``rank_scan`` 完全一致。本模块只放纯常量与路径函数,
供扫描入口 (``intel.ebb.early_scan``)、池注册表 (``intel.pools_ui_registry``) 与
读取链 (``intel.pools_ui_ebb._ebb_path``) 共用, 不引入行情/网络依赖。

产物名 ``ebb_primary_pool_<YYYYMMDD>_t<HHMMSS>.json``: 前缀沿用债-05 的
``ebb_primary_pool_*``; ``t`` 段与逐分钟回放 (``minute_loop``) 的
``ebb_primary_pool_<d>_<HHMM>.json`` 消歧 —— 两者口径不同 (回放 1m 收盘 + 7% 上限 +
30 只), 不得同名互相覆盖。
"""

from __future__ import annotations

import datetime as _dt
from pathlib import Path

#: 九个时点 (北京时间 HHMMSS), 顺序即执行顺序与目录展示顺序。
EARLY_SLOTS: tuple[str, ...] = (
    "093003",
    "093006",
    "093009",
    "093012",
    "093015",
    "093030",
    "093100",
    "093200",
    "093300",
)

POOL_ID_PREFIX = "ebb.t"


def slot_label(slot: str) -> str:
    """``093003`` → ``09:30:03``。"""
    return f"{slot[0:2]}:{slot[2:4]}:{slot[4:6]}"


def slot_time(slot: str) -> _dt.time:
    return _dt.time(int(slot[0:2]), int(slot[2:4]), int(slot[4:6]))


def slot_sla_hhmm(slot: str) -> str:
    """池 SLA = 时点所在分钟的下一分钟 (正常秒级落盘, 留足余量)。"""
    base = _dt.datetime.combine(_dt.date(2000, 1, 3), slot_time(slot)).replace(second=0)
    return (base + _dt.timedelta(minutes=1)).strftime("%H:%M")


def pool_id_for(slot: str) -> str:
    return f"{POOL_ID_PREFIX}{slot}"


def slot_of_pool_id(pool_id: str) -> str | None:
    """``ebb.t093003`` → ``093003``; 非早盘时点池回 None。"""
    if not pool_id.startswith(POOL_ID_PREFIX):
        return None
    slot = pool_id[len(POOL_ID_PREFIX) :]
    return slot if slot in EARLY_SLOTS else None


def early_pool_path(ebb_dir: Path, day: _dt.date, slot: str) -> Path:
    return ebb_dir / f"ebb_primary_pool_{day.strftime('%Y%m%d')}_t{slot}.json"


def early_failure_path(ebb_dir: Path, day: _dt.date, slot: str) -> Path:
    """板块主源故障诊断落点 (不写池文件, 池页如实显示缺失)。"""
    return ebb_dir / f"rank_scan_failure_{day.strftime('%Y%m%d')}_t{slot}.json"


def early_summary_path(ebb_dir: Path, day: _dt.date) -> Path:
    """逐时点执行结果汇总 (ok / missed / degraded / error)。"""
    return ebb_dir / f"early_scan_{day.strftime('%Y%m%d')}.json"


__all__ = [
    "EARLY_SLOTS",
    "POOL_ID_PREFIX",
    "early_failure_path",
    "early_pool_path",
    "early_summary_path",
    "pool_id_for",
    "slot_label",
    "slot_of_pool_id",
    "slot_sla_hhmm",
    "slot_time",
]
