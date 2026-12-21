"""市场状态自适应系统 (MSAS) —— SPEC docs/市场状态自适应系统_SPEC_20260910.md.

定位 (SPEC §0/§1): 统一市场状态中枢 —— 五面状态塔 (趋势 T/情绪 E/结构 B/资金量能
F/波动 V) + 综合风险档 R (r = r_E × r_T × r_V, 混沌五型分型响应) + 四层温度计注记。
M1 影子期: 只落盘 + 注记, 零行为消费 (MSAS_GATE_POSITION/ALLOC 恒 0), 消费升级须
用户逐步裁决 (SPEC §7/§13)。

权威源唯一 (SPEC §5.1): 本包只读聚合既有产物, 任何指标的计算都不在本包内重写;
唯一新增计算 = V 面指数已实现波动。数据缺失/过期诚实降级 (ok/stale/missing),
禁猜测补齐; 仓位路径 fail-closed (§8.1)。

模块:
- constants: 系数表/档位/阈值/映射 (常量集中)
- faces: 五面读数装载 (只读聚合 + V 面计算)
- chaos: 混沌五型分型 (U1-U4, 纯函数)
- center: 状态塔聚合 + R 融合 + 迟滞 + r_eff (纯函数)
- store: 快照原子落盘/历史读取/人工降档台账
- layers: 大盘分市场切片 + 行业 + 概念 + 个股 (注记层)
- run: run_market_state 日频批入口 (16:45, run_batch market_state 分派) + CLI
"""

from __future__ import annotations

from my_trader_pkg.intel.market_state.run import run_market_state

__all__ = ["run_market_state"]
