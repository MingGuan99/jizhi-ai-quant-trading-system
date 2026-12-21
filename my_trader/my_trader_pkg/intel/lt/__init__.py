"""长线股票池 (SPEC 20260908) —— lt 泳道: 低频基本面 alpha, 研究域先行.

模块分工 (惰性导入, 禁在包 __init__ 急切 import 子模块 — `python -m
my_trader_pkg.intel.lt.cli` 直接执行会触发 sys.modules 阴影告警):
- ``lt.scoring``  五维评分/七类路径分型/翻倍三乘数/缓冲带 (纯函数权威单实现)
- ``lt.factors``  xtquant 财务+行情因子提取 (披露日 PIT, 诚实降级)
- ``lt.sectors``  15 赛道三维评级 + 赛道→题材映射 + 补链题材保障
- ``lt.pools``    lt_scan 初筛批 / lt.watch 种子 / lt_core 季度重组批
- ``lt.review``   lt_review 月度六维深度研究快审批 (h4_long_deep 口径)
- ``lt.cli``      人工维护 CLI (假设登记/退出/预检/单跑)
- ``lt.seed``     首批候选种子 (§11.2, 仅观察不部署)
- ``lt.validate`` lt_validate 验证周批 (§10.1: 分层 cohort/翻倍兑现/五维 IC/随机基线/分型抽检)
- ``lt.evidence`` 六维证据链 (§5.3/REQ-L-010: 真实工具调用 ID + 溯源, 复用 mid_pool_gate 口径)
- ``lt.catalyst_calendar`` 主链事件→催化日历/证伪提醒 (§5.2/REQ-L-031)
- ``lt.portfolio`` 组合约束/七类退出/回撤复核/分批建仓 (§9/REQ-L-035/036/037)
- ``lt.pit_series`` 独立 lt PIT 序列 + 收益桥 (§10.2/REQ-L-017)
- ``lt.data_probe`` 数据面证据探针 (财务覆盖率 + 历史日重算一致性, REQ-L-005/006)

与父 SPEC 关系: 复用可投域硬闸 (tradability)/准入留痕/冷却再入/参数生命
周期; 对父 SPEC §1.3「不做多因子选股」作定向修订 (2026-09-08 用户授权),
多因子模型仅限本泳道, 不污染情报主链.
"""

__all__ = [
    "catalyst_calendar",
    "cli",
    "data_probe",
    "evidence",
    "factors",
    "pit_series",
    "pools",
    "portfolio",
    "review",
    "scoring",
    "sectors",
    "seed",
    "validate",
]
