"""涨停序列构建薄壳 (ms 泳道): 单一权威 = ``intel.board_series_common``.

2026-09-11 第二轮审计收敛: 与 ``intel/st/board_series.py`` 同语义双实现已
合并到共享模块; 本文件只保留 ms 独有的 H_path 题材级别统计 (§6.3) 与
re-export, 不再持有涨停判定/连板回溯实现 (禁另写第二份).
"""

from __future__ import annotations

import datetime as _dt
import logging
from typing import Any

from my_trader_pkg.intel.board_series_common import (
    BoardRow,
    analyze_symbol,
    build_board_series,
    consecutive_boards,
    is_limit_down_bar,
    is_limit_up_bar,
    is_touched_limit,
    load_names,
)

logger = logging.getLogger("intel.ms.board_series")


def h_path_stats(
    board_by_day: dict[_dt.date, list[dict[str, Any]]],
    *,
    theme_level_of: dict[str, str] | None = None,
    min_samples: int = 20,
) -> dict[str, dict[str, int | None]]:
    """题材级别 → 历史龙头板高分位 (§6.3 H_path, 2026-09-11 P4 接线).

    口径: 每个**题材**取自身历史最高连板 (跨日最大, 日内同题材多票取当日最高),
    经 ``theme_level_of`` ({theme_id: 顶级/中级/小题材}, 题材库 tier 映射) 归级 →
    该级别下「各题材历史最高板高」序列 → p25/p50/p75 (SPEC §6.3: 同级别题材
    历史龙头板高分位). 诚实边界: ① 无题材映射/映射级别缺席的题材剔除 (不计入
    任何级别); ② 级别**题材数** < ``min_samples`` → 该级别分位 None (样本不足
    只出 watch 不出 core); ③ 题材历史最高板 <2 的不构成龙头样本 (§6.2 判型
    下限); ④ 历史题材归属用**当前**题材库映射 (统计参数非逐日决策, 与 SPEC
    「题材级别映射 P2 起积累」一致; 严格 PIT 快照属后续升级).
    """
    theme_high: dict[str, int] = {}
    for d in sorted(board_by_day):
        for r in board_by_day[d]:
            if not r.get("is_limit_up"):
                continue
            boards = int(r.get("board_count") or 0)
            tid = str(r.get("theme_id") or "")
            if boards <= 0 or not tid:
                continue
            if boards > theme_high.get(tid, 0):
                theme_high[tid] = boards
    levels: dict[str, list[int]] = {}
    for tid, high in theme_high.items():
        if high < 2:
            continue
        level = (theme_level_of or {}).get(tid)
        if level:
            levels.setdefault(level, []).append(high)
    out: dict[str, dict[str, int | None]] = {}
    # 级别全集显式留痕: 题材库 tier 现状 (如生产库全 B → 顶级 n=0) 必须可见,
    # 不静默消失 —— 消费方/审计据此判断「顶级 core 稀疏」是数据面还是模型结论
    for level in sorted(set((theme_level_of or {}).values())):
        if level not in levels:
            out[level] = {"n": 0, "p25": None, "p50": None, "p75": None}
    for level, values in levels.items():
        if len(values) < min_samples:
            out[level] = {"n": len(values), "p25": None, "p50": None, "p75": None}
            continue
        ordered = sorted(values)
        n = len(ordered)

        def _q(seq: list[int], size: int, q: float) -> int:
            idx = min(int(q * (size - 1) + 0.5), size - 1)
            return int(seq[idx])

        out[level] = {
            "n": n,
            "p25": _q(ordered, n, 0.25),
            "p50": _q(ordered, n, 0.5),
            "p75": _q(ordered, n, 0.75),
        }
    return out


__all__ = [
    "BoardRow",
    "analyze_symbol",
    "build_board_series",
    "consecutive_boards",
    "h_path_stats",
    "is_limit_down_bar",
    "is_limit_up_bar",
    "is_touched_limit",
    "load_names",
]
