"""ebb 日型自动判型模块 (J-01 日型半边, 2026-09-13; kill-switch 默认关).

权威执行方案: ``docs/九大域留白接口J01-05执行方案_SPEC_20260913.md`` §2。
映射定稿 (机械半边): 瓦解 → ebb_divergence; 分歧修复/一致/高潮 → daily_intraday。
依据: ① ebb 二值语义 = 退潮分歧 vs 日常观察, 温度计「瓦解」是唯一有前向
区分力实证的差档 (瓦解后 5 日 −0.51% vs 基线 +0.15%, 裁-14 891 日全史标定;
stage 分布: 瓦解 58 日 / 高潮 20 日 / 其余 813 日=分歧修复+一致);
② 高潮日游资打板活跃, 无理由归入 ebb_divergence; ③ 映射不对称 (仅瓦解→ebb)
保证自动判型改动面最小、误改面最小。

as-of 语义与 ``thermometer.mainline_online`` 同款 (``thermometer.latest_ok_stage``
为唯一权威): 读最新 ok 读数, ≤4 自然日过期, 盘中 09:35 消费的是昨收 16:15
读数。失效/过期/未知 → None (fail-closed 交回退链: 自动无结论 → 人工旗标 →
daily_intraday, 见 day_flag.resolve_day_mode)。

启用状态: 2026-09-13 用户裁决「全部启用」—— 裁-14 冻结解除,
``day_flag.AUTO_DAY_TYPE`` 已置 True (置 False 单行可回退纯人工旗标)。
连带项 decision.py R11 的 ``is_ebb_day`` 消费点仍走人工旗标文件, 未随本次
裁决切换 (本模块不自行切换)。
"""

from __future__ import annotations

import datetime as _dt
import logging
from pathlib import Path

from my_trader_pkg.intel.ebb.day_flag import DAY_MODE_DAILY, DAY_MODE_EBB

logger = logging.getLogger("intel.ebb.auto_day_type")

# 四段 → ebb 二值映射 (执行方案 SPEC §2.2 定稿; 仅瓦解→ebb, 其余→daily):
_AUTO_MAP = {
    "瓦解": DAY_MODE_EBB,
    "分歧修复": DAY_MODE_DAILY,
    "一致": DAY_MODE_DAILY,
    "高潮": DAY_MODE_DAILY,
}


def stage_to_day_type(stage: str | None) -> str | None:
    """温度计四段 stage → ebb 日型 (未知/缺失 → None, 交回退链)."""
    if stage is None:
        return None
    return _AUTO_MAP.get(str(stage))


def auto_day_type(
    thermo_dir: Path, *, max_age_days: int = 4, as_of: _dt.date | None = None
) -> str | None:
    """自动日型判定: 最新 ok 读数 stage → ebb 日型; 无有效读数 → None.

    与 mainline_online 同款 as-of 语义 (最新 ok 读数, 过期/缺失 fail-closed),
    只读不写 —— 人工旗标文件不受任何影响。
    ``as_of`` (2026-09-15 增量审计 IE-1): 历史重跑日按该日截读数 —— 缺省时
    恒读文件系统最新读数, 回放历史日的 day_mode 被当下读数污染 (瓦解日被
    标 daily)。resolve_day_mode 侧传目标日; 在线消费 (d=今日) 行为不变。
    """
    from my_trader_pkg.intel.thermometer import latest_ok_stage

    return stage_to_day_type(latest_ok_stage(thermo_dir, max_age_days=max_age_days, as_of=as_of))


__all__ = ["auto_day_type", "stage_to_day_type"]
