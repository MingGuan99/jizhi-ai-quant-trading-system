"""涨停序列构建薄壳 (st 泳道): 单一权威 = ``intel.board_series_common``.

2026-09-11 第二轮审计收敛: 本文件与 ``intel/ms/board_series.py`` 同语义双实现
已合并到共享模块 (本文件头注自认「ms 合入 master 时须对账合并」的触发条件已
成立并落地); 本文件只保留 re-export, 不再持有涨停判定/连板回溯实现
(禁另写第二份). st 消费面 (factors/pools/测试) 的 import 路径不变.
"""

from __future__ import annotations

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

__all__ = [
    "BoardRow",
    "analyze_symbol",
    "build_board_series",
    "consecutive_boards",
    "is_limit_down_bar",
    "is_limit_up_bar",
    "is_touched_limit",
    "load_names",
]
