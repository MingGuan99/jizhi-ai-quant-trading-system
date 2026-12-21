"""中线股票池 (SPEC 20260908) —— mt 泳道: 趋势动量×业绩加速×事件催化三击 alpha.

研究域先行, 影子观察 ≥3 个月后转正由人工裁决 (§12/§14-7); mt.* 全部
deployable=False, 永不自动下单 (§9.4).

模块分工 (惰性导入, 禁在包 __init__ 急切 import 子模块 — 镜像 lt 包纪律):
- ``mt.scoring``   五维评分/七类路径分型 (中线覆盖调整)/中线三乘数 (18 个月)/
  基率环境闸 (纯函数权威单实现)
- ``mt.factors``   动量因子 (12-1/RPS250/模板8条/52周新高/底部盘整/PEAD 代理/
  龙虎榜机构净买) + 复用 lt.factors 财务加载 (披露日 PIT, 诚实降级)
- ``mt.pools``     run_mt_scan 初筛批 / 池文件路径 / payload 哈希 (P3 起催化维
  经 catalyst_mapper E1/E2/E3 证据从基线切真实证据)
- ``mt.seed``      首批候选影子观察名单 (§11.2/§14-7 裁决, 仅观察不部署)
- ``mt.catalyst``  五类启动信号引擎 (breakout_52w/rps_cross/earnings_accel/
  pead_confirm/lhb_institution, §7.2 修订枚举) + run_mt_catalyst 日批 +
  催化剂日历 E1/E2/E3 证据索引 (P3)
- ``mt.review``    月度六维深度研究批 (m4_midline_deep 快审, 双签第一签,
  LLM 不可用诚实降级, 首批跑自动转入影子观察种子) (P4)
- ``mt.market_gate`` 大盘方向闸记录 (CANSLIM M FTD/派发日, §9.3 只记录不控仓)
- ``mt.portfolio`` 月度重评批 run_mt_core (三闸扫描/组合约束/缓冲带/兑现率
  对照/反身性快环衰竭代理, 只出建议不部署) (P5)
- ``mt.validate``  验证周批 run_mt_validate (分层 cohort/翻倍兑现率/信号命中
  率/五维 IC/随机基线/回撤治理, 样本不足诚实标记) (P5)

与父 SPEC 关系: 复用可投域硬闸 (tradability/universe_snapshots)/准入留痕/
冷却再入/参数生命周期; 对父 SPEC §1.3「不做多因子选股」作定向修订
(2026-09-08 用户授权), 多因子模型仅限本泳道, 不污染情报主链.
"""

__all__ = [
    "catalyst",
    "factors",
    "market_gate",
    "pools",
    "portfolio",
    "review",
    "scoring",
    "seed",
    "validate",
]
