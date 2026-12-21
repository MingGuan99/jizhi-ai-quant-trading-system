"""对账容差唯一权威表（DQ-XTC-032 收敛，2026-08-19 裁决实施）。

五套对账并存时代的容差口径互不一致（EOD 0.5 股 / reconcile_with_nt 1e-10 /
reconcile_with_broker 0.5 股+0.001 元 / PositionCostLedger int-float 精确 ==）。
收敛后幸存三套按节奏分工，容差统一从本表取值：

- EOD 深度报告（tools/eod_reconcile.py，盘后 本机进程/计划任务）；
- B13 盘中对账（run_hft_engine 30s，整数股精确比，threshold=0 与本表
  0.5 股语义等价——两侧均为整数股来源，无浮点累计漂移面）；
- PositionCostLedger 热路径自检（NEG/DLG 5s 节流）。

容差语义：

- ``QTY_TOL_SHARES`` 股数：容忍浮点累计漂移（FIFO 累加 ~1e-9 量级），
  捕捉 ≥1 股真实差异（整数股语义下 0.5 即「差一股就报」）；
- ``AVG_PRICE_TOL_YUAN`` 均价：货币精度 0.01 元；
- ``NAV_TOL_PCT`` NAV 相对偏差：0.01%（0.0001）；
- ``NAV_SMALL_DENOM_ABS_TOL_YUAN`` NAV 小分母绝对门限：1.00 元 —— 取
  ``NAV_TOL_PCT × 10_000``（EOD 资产对账的小分母分支边界），使两支在
  边界处连续；极小 NAV 下相对百分比无意义（分/厘级舍入即放大成假红），
  1 元绝对门限覆盖舍入级偏差、仍捕捉 ≥1 元真实漂移（XTAS-014R，
  24h 审计 2026-08-19：原 0.01 元与相对支在边界处差 100 倍，注释自举的
  「NAV 100 差 0.05 元」假红示例并未被解决）；
- ``PNL_TOL_YUAN`` 当日盈亏：±1 元。

权威方向原则（2026-08-19 用户追认，DQ-XTC-032）：**柜台=真值，本地永不
自动改写，纠正只走重启重同步** —— 容差只用于「判断是否漂移」，不用于
「放行改写」。原 reconcile_with_nt / reconcile_with_broker 两个零生产调用
的 force_correct 死路径已随 DQ-XTC-031 裁决删除。
"""

from __future__ import annotations

QTY_TOL_SHARES = 0.5
AVG_PRICE_TOL_YUAN = 0.01
NAV_TOL_PCT = 0.0001
NAV_SMALL_DENOM_ABS_TOL_YUAN = 1.0
PNL_TOL_YUAN = 1.0

__all__ = [
    "QTY_TOL_SHARES",
    "AVG_PRICE_TOL_YUAN",
    "NAV_TOL_PCT",
    "NAV_SMALL_DENOM_ABS_TOL_YUAN",
    "PNL_TOL_YUAN",
]
