"""爱在冰川特色池 (bc 泳道, SPEC 20260912) —— 情绪×辨识度×副属性的超短流派实证.

研究域先行：``bc.scan`` 池 ``deployable=False``，永不自动下单（红线 §13-1）；
``env_coeff`` 只供研究域名单缩放与仿真参照，**禁接任何生产仓位控制路径**（§6.4）。
本泳道定位是**流派实证**：证伪（负 alpha）同样是交付物（§9.1 kill criteria）。

分层（与 SPEC §3.1 三层 alpha 结构一一对应）：
- **环境层** ``env``（复用 ``st.indicators``/``st.env`` 五档 + bc 周历/双冰点/失灵熔断/
  底部信号）—— 五档判定唯一权威在 st，bc 只消费（§6.4 禁双实现）；
- **选股层** ``factors``（辨识度六因子 + 副属性六加分）/ ``patterns``（六类战法形态）/
  ``scoring``（总分装配 + 两轨判定 + 核心池挑选）；
- **退出层** ``exits``（五闸：逻辑 > 作顶 > 隔日 > 破位 > 环境）+ ``hypotheses``
  （四要素假设登记 + 机械证伪）。

装配与批（IO 层）：
- ``pools``：``run_bc_scan``（16:35 日批：环境闸 → 因子/形态 → 评分 → 落库 + 日文件）；
- ``validate``：``run_bc_validate``（周五 17:10：胜率×盈亏比台账 + cohort + 作顶校准刷新）；
- ``review``：``run_bc_review``（盘前 08:20：作战清单，双签位待人工）；
- ``watch``：``bc.watch`` 研究观察池纯函数（短名单/研究输出校验/机械 watch 闸，
  SPEC 20261130 §6-§9；批入口与落库在后续 PR）；
- ``market_loader``：bc 专用行情装载（260 交易日窗口：250 日新高/60 日跌幅/均线/连板）；
- ``baserate_stage``：P2 基率校验（只出数据不出结论，§3.4 纪律）；
  （P0 工具 ``baserate.py`` 与 ``tail_probe.py`` 已随 RD-609 裁决 B-4 于
  2026-09-22 迁至 ``examples/research/`` —— 零接线研究工具不滞留生产泳道包；
  ``baserate_stage`` 留守因其统计层被 patterns/research 活消费）；
- ``params`` / ``bars``：参数表加载（``configs/bc_params.toml`` 唯一权威）与 K 线视图；
- ``fetch``：bc lane 内 1d 取数原语 + 指数候选（**不是**跨泳道权威，涨停/连板判定仍在
  ``board_series_common``；lane 内两份 ``_fetch``/``_build_calendar`` 已收敛到此处）。

与父/姊妹 SPEC 关系：池治理骨架构复用父 SPEC（可投域/cohort/参数生命周期/
pool_admission_log）；与 st 分用选股层与持有口径、共用环境层；与 ms 单向移交
（断板后趋势未破 + 题材逻辑仍在 → 建议 ms.watch 复核）。

**禁在包 ``__init__`` 急切 import 子模块**（镜像 lt/mt/ms/st 包纪律）：批入口一律
在 ``run_batch`` handler 内延迟 import；本包只导出模块名供文档/测试引用。
"""

__all__ = [
    "bars",
    "baserate_stage",
    "env",
    "exits",
    "fetch",
    "factors",
    "hypotheses",
    "market_loader",
    "params",
    "patterns",
    "pools",
    "research",
    "research_pack",
    "research_report",
    "review",
    "scoring",
    "validate",
    "watch",
    "watch_exits",
]
