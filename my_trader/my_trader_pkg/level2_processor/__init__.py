"""Level2 十档行情合规处理管道

合规基线
--------
Level2 十档原始数据不得以任何形式传出机房.本模块在机房内完成全部
Level2 数据加工：

- ``engine`` — 统一微观结构分析引擎 (整合 OBI/HHI/VWAP/墙体/冲击/大单/Iceberg/队列/价差)
- ``metrics`` — 不可逆衍生指标计算 (OBI, HHI, VWAP, depth_slope, wall, impact)
- ``aggregator`` — 10档→5档不可逆聚合降维 (K-匿名性 K≥2)
- ``renderer`` — 服务端 Pillow 渲染 PNG 图像帧 (像素不可逆)
- ``queue_dynamics`` — 买卖队列动力学 (订单到达率/撤单率/cancel-to-add)
- ``spread_patterns`` — 价差模式识别 (体制分类/分位数/跳跃检测/均值回复)

设计约束
--------
- 所有指标均为多对一映射，不可从结果反推原始数据
- 聚合区间最低 K=2 (每区间至少 2 个原始档)
- 不依赖 GPU，纯 CPU 计算，适配华鑫共享服务器
"""

from my_trader_pkg.level2_processor.aggregator import (
    AggregatedTier,
    Level2AggregatedDepth,
    aggregate_10_to_5,
)
from my_trader_pkg.level2_processor.engine import (
    MicrostructureEngine,
    MicrostructureSnapshot,
)
from my_trader_pkg.level2_processor.metrics import (
    Level2Metrics,
    compute_all_metrics,
)
from my_trader_pkg.level2_processor.queue_dynamics import (
    QueueDynamicsAnalyzer,
)
from my_trader_pkg.level2_processor.renderer import (
    render_depth_chart_png,
)
from my_trader_pkg.level2_processor.spread_patterns import (
    SpreadPatternAnalyzer,
)

__all__ = [
    "AggregatedTier",
    "Level2AggregatedDepth",
    "Level2Metrics",
    "MicrostructureEngine",
    "MicrostructureSnapshot",
    "QueueDynamicsAnalyzer",
    "SpreadPatternAnalyzer",
    "aggregate_10_to_5",
    "compute_all_metrics",
    "render_depth_chart_png",
]
