"""中短线股票池 (SPEC 20260909) —— ms 泳道: 连板情绪×趋势加速双路径翻倍 alpha.

研究域先行, ms.* 三池全部 ``deployable=False``, 永不自动下单 (§9.4/§5.1);
连板梯队/涨停质量以数据表 ``ms_board_series`` 承载, 永不注册 pool_id (§5.1).

当前研究链 (分期实现, 镜像 lt/mt 包纪律 — 禁在包 __init__ 急切 import
子模块):
- ``ms.board_series``   涨停序列构建 (复用 momentum_entry 涨停价权威口径) +
                        连板数推导 (纯函数权威单实现)
- ``ms.premium``        涨停溢价三指标 (接力率/晋级率/平均溢价/中位数背离,
                        东财「昨日涨停池」口径, §3.1/§6.4)
- ``ms.sentiment_gate`` 情绪环境闸 (温度计四段 × ebb 退潮旗 × 溢价三指标
                        → 环境档 + ms 总仓位系数, §6.4; 读数缺失 fail-closed)
- ``ms.pools``          run_ms_scan 骨架 (涨停序列 + 溢价 + 情绪闸 + 引擎 A
                        连板五维评分 → ms.scan 落盘, 幂等哈希一致)
- ``ms.scoring``        五维评分 + 三路径分型 + 空间赔率 (纯函数权威单实现, §6)
- ``ms.factors``        短窗动量/RPS/均线/量能因子 (引擎 B 数据面, §5.3)
- ``ms.catalyst``       启动信号 (弱转强/晋级/共振) + 因子装载/覆盖率闸/题材上下文
- ``ms.trend_engine``   引擎 B 趋势加速扫描 (run_ms_trend; 自 catalyst 拆出 2026-09-12,
                        宿主保留同名再导出)
- ``ms.review``         DSH 五维快评落 ms_reviews，人工第二签前不入池 (P3)
- ``ms.validate``       分层 cohort / 翻倍兑现率 / 信号命中率 / 随机基线 (P4) +
                        期望超额 / 右尾厚度 / 盈亏比兑现 / 软因子 IC(BH-FDR) /
                        晋级命中 / 三快闸质量 / 情绪闸规避 A 杀 / 路径分型错配代价 /
                        回撤治理 / 连板赔率 λ·H_path 敏感性 (2026-09-10 补缺 §10.1+§6.3)
- ``ms.validate_assembly`` 验证读数**装配件** (同可投域随机基线抽样单一实现 +
                        线闸「break_ma 后 10 日收回」0/1 装配; 自 validate 拆出
                        2026-09-12, 宿主保留同名再导出; 判据纯函数仍在 validate_metrics)
- ``ms.event``         引擎 C 事件脉冲型评分链 (人工立项 + 五维机械评分 +
                        engine=event 落库 + 事件空间赔率链, §5.3/§6.3)
- ``ms.pe_target``     趋势型 PE 目标 (QMT SW1 行业中枢 + 自身 3 年 PE_TTM
                        分位, TTM 滚动四季; 2026-09-11 P4 接线)
- ``ms.cli``            人工审批通道 (事件立项 / 假设 / approve / 退出 / 可投性预检, P5)
- ``ms.portfolio``      组合约束引擎 (§9.1, 2026-09-10 补缺: 持股 ≤8 / 单题材≤40% /
                        event_pulse 合计 ≤20% / 尾险双口径预算)
- ``ms.reflexivity``    反身性快环 (§8.4, 2026-09-10 补缺: 高标分位/晋级三连降/溢价转负/
                        高位股炸板率(1d high 可得)/总龙首阴(昨日总龙今日未封板) + 慢环两代理)
- ``ms.transfer``       跨泳道移交提示 (§8.5, 2026-09-10 补缺: ms.core→mt.watch /
                        mt·lt.watch 连续涨停·RPS60 跃升 → ms.scan 监控打标)
- ``ms.exits``          三快闸退出扫描 (§15-3 唯一生产者; 自 pools 拆出, 宿主
                        懒导入; 包内第二大模块)
- ``ms.backfill``       涨停序列回建批 (run_ms_board_backfill; 宿主再导出)
- ``ms.market_loader``  行情装载面 (loader/freshness 判据; 宿主再导出)
- ``ms.validate_metrics`` 验证判据纯函数 (validate/validate_assembly 消费)

实现边界 (2026-09-10 补缺后现状; 禁把「已实现」当「已验收」):
- 趋势型空间赔率 (2026-09-11 P4 接线): 消费 active hypothesis 的人工 EPS
  三情景 (禁止自动预测) + PE 目标 = min(SW1 申万一级行业 PE_TTM 中位数 ×
  动量溢价 1.15, 自身 3 年 PE_TTM 分位 p75), PE_bear = 自身 p10 (TTM 滚动
  四季: 当期累计 + 上年年报 − 上年同期, 每股直加近似); 双源缺才退当前 PE
  代理并在 payload 标 degraded (见 ms/pe_target.py);
- 事件脉冲型: 人工立项 (``cli event``) 即触发五维机械评分 (engine=event, 与双
  引擎同日同码各留一行) + 人工录入事件空间上行 (``--event-upside``) → 赔率链
  (O = U/15% ≥3) → core 闸; 无评分不得 approve (恒判 score_path_mismatch);
- 竞价快照 (auction_full, 2026-08-26 起积累): 在场日弱转强升 PIT 强口径
  (``scope=auction_pit`` + 竞价量能/买卖失衡事实), 缺席日诚实降级 1d 口径;
  新增 ``auction_strength`` 信号型 (§7.2 枚举), **四型信号由 ms_scan 日批落
  mt_signals** (只打标不进五维评分; 供 DSH 快评上下文与 §10.1 信号命中率验证);
- 反身性慢环 (2026-09-11 P4 接线): 融资余额环比 = 当日温度计 C4 读数
  (单一权威源, ms 不另拉 akshare) + 题材成交额占比极值 (涨停域代理口径,
  当前最大题材占比近 60 日分位 ≥0.9) + 龙虎榜活跃度 + 动量分位环比;
  钝化 = 资金仍在进场 (融资增或 lhb 活跃) 而价格不涨, 或题材占比极值;
- 连板型 H_path 题材级别映射 (2026-09-11 P4 接线): 涨停序列**已全量回建**
  2023-01-03~2026-09-10 (893 交易日 / 98,737 行, 年度 242/242/243/166 与 A 股
  交易日吻合), H_path = 同级别题材历史龙头板高分位 (题材各自历史最高连板聚合);
  **现状**: 生产题材库 100 个题材 tier 全为 B → 级别映射只有「中级」
  (n=94, p25=3/p50=5/p75=9), 顶级/小题材 n=0 (级别全集显式在场, 不静默);
  题材分级补做后顶级样本自然可用; 敏感性报告仍用全市场连板高度分位;
- validate 已覆盖 §10.1 全部核心指标 + §6.3 敏感性常设报告 (样本不足
  ``insufficient_sample`` 诚实标记); 不代表 §15 上线验收已完成 —— 右尾/盈亏比
  等需自然积累期 (≥2 个情绪周期, §9.4), 仿真户启用属 P4;
- ms_shadow 默认为 True；本 PR 只改任务注册源表，未在实机部署新任务。

与父 SPEC 关系: 复用可投域硬闸/准入留痕/冷却再入/参数生命周期; 对父 SPEC
§1.3「不做多因子选股」作定向修订 (2026-09-09 用户授权), 多因子模型仅限本
泳道, 不污染情报主链.
"""

__all__ = [
    "backfill",
    "board_series",
    "catalyst",
    "cli",
    "event",
    "exits",
    "pe_target",
    "factors",
    "market_loader",
    "pools",
    "portfolio",
    "premium",
    "reflexivity",
    "review",
    "scoring",
    "sentiment_gate",
    "transfer",
    "trend_engine",
    "validate",
    "validate_assembly",
    "validate_metrics",
]
