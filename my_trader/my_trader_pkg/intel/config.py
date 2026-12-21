"""intel 配置 — 路径与池参数 (v11 §5.6/附录 A 的 config 化).

全部参数集中在此, 阈值勿散落业务代码 (仓库既定纪律).
数据目录默认 ``<repo>/data/intel`` (不入 git), 可用 env ``MT_INTEL_DATA_DIR``
覆盖 (worktree / 多实例场景).

缺少 ``MT_INTEL_DATA_DIR`` 时使用单机默认 STATE 下的 ``data/intel``。
"""

from __future__ import annotations

import logging
import os
import shutil
from dataclasses import dataclass
from typing import Any
from pathlib import Path

from my_trader_pkg.common.paper_account import PAPER_SIM_INITIAL_CASH
from my_trader_pkg.common.tz_utils import cn_trading_day
from my_trader_pkg.intel.heartbeat import HEARTBEAT_SUBDIR

logger = logging.getLogger("intel.config")

_DATA_DIR_ENV = "MT_INTEL_DATA_DIR"

# 可投域详情覆盖率降级线 (SPEC §7.1 系统级故障判据; 审计 F-15, 2026-09-12 收进
# 单源)。``IntelConfig.universe_detail_coverage_floor`` 与本常量同源;
# ``store.universe_summary`` 未显式传参时亦以此为准 (禁止再在消费点写字面量)。
UNIVERSE_DETAIL_COVERAGE_FLOOR = 0.8

# lt_scan 评分覆盖率下限 (LM-N13b, 2026-11-29): 与行情面读取阈值
# ``market_data_sync.FEED_COVERAGE_MIN`` **语义分离** —— 本项只判「可投域内成功
# 评分只数占比」; 行情新鲜度仍由 ``feed_freshness``/``FEED_COVERAGE_MIN`` 判。
# 默认 0.9 与迁移前误用值同值 ⇒ 迁移行为等价; 变更阈值只影响评分覆盖闸。
LT_SCORE_COVERAGE_MIN = 0.9

# python/intel/config.py → parents[2] = my_trader/
_REPO_ROOT = Path(__file__).resolve().parents[2]

# 仓库根 (``<repo>``) —— **不是** ``my_trader/``。runtime 安装是**仓库根**的兄弟目录
# (``<repo>-runtime`` / ``<repo>_runtime``), 故活动 runtime 探测必须传仓库根, 传
# ``_REPO_ROOT`` 会差一层 ⇒ 漏判 (2026-10-15 intel 双写事故修复期的口径钉子)。
_REPO_DIR = _REPO_ROOT.parent


@dataclass(frozen=True)
class IntelConfig:
    """Phase 0 全量可调参数 (初版标定值, 遵循 v3 科学化纪律暂勿频繁动)."""

    data_dir: Path

    # freshness 分池衰减 (v8 P0-3 / v9 持有周期拉长)
    freshness_decay_sentiment: float = 0.7  # 小市值情绪池 ×0.7/日 (v4 原值)
    freshness_decay_trend: float = 0.9  # 趋势容量池 ×0.9/日
    freshness_exit: float = 0.3  # <0.3 出池
    # 每日全量更新整改 (SPEC 20260907 §5, 2026-09-07 用户裁决一步到位):
    # 续期门槛/证据新鲜度窗口/硬寿命 —— 反「重复宣导无限续期」老化滞留
    freshness_renew_ceiling: float = 0.8  # 续期回补上限 (重复宣导不能续满 1.0)
    max_evidence_gap_sentiment: int = 3  # 未分池/情绪: 连续 N 交易日无新证据出池
    max_evidence_gap_trend: int = 7  # 趋势容量: 同上 (趋势逻辑长, 窗口更宽)
    max_tenure_sentiment: int = 7  # 未分池/情绪硬寿命 (交易日, 兜底「每天全量更新」)
    max_tenure_trend: int = 15  # 趋势容量硬寿命 (豁免衰减但不豁免证据窗口/寿命)
    renew_fp_window_days: int = 3  # B1 同题标题指纹免计窗口 (交易日近似自然日)
    # 池规模纪律 (v11 §4.6 软 30 硬 40; 2026-08-19 用户裁决硬上限 40→200:
    # 竞价前增量批+政策新闻通道上线后题材覆盖变宽, 40 截断误伤候选)
    pool_soft_cap: int = 30
    pool_hard_cap: int = 200
    # 打分权重 (四问) 与分级阈值 (v11 §4.5)
    weight_novelty: float = 0.3
    weight_fermentation: float = 0.2
    weight_breadth: float = 0.2
    weight_risk: float = 0.3
    grade_s: float = 0.8
    grade_a: float = 0.65
    grade_b: float = 0.5  # C 级 (综合分 < grade_b) 不入池
    # 采集
    watermark_backtrack_days: int = 3  # 增量起点的防御性回看 (翻页/时区防御)
    # 新源 shadow 观察期名单 (采集 SPEC §14.1): 期内只记健康度不进下游;
    # env MT_INTEL_SHADOW_SOURCES 逗号分隔 source_id (注册表 shadow_until 之外的运行时通道)
    shadow_sources: tuple[str, ...] = ()
    # L2 LLM 护栏 (v11 §5.4 预算硬顶的日调用计数版; 套餐 5 小时限额实证:
    # 日增量弱关键词 ~40-50 条, cap 留 1.5 倍余量; 全量回补场景按批控速)
    llm_daily_cap: int = 60  # 单日 L2 粗分类调用上限, 超限自动降级纯规则
    # L3 深抽 (1C-⑦): 只对入池 S/A 条目, 日上限独立 (旗舰档更贵)
    l3_daily_cap: int = 15
    # 语义聚簇 (1C-⑥): MiniLM 加载慢 (~数秒-分钟级首载), 测试/降级可关
    clustering_enabled: bool = True
    llm_max_output: int = 256  # glm 思维链吃预算, 输出上限勿低于此 (附录 A 修订)
    # 月预算硬顶 (§12.1 裁决 2026-08-19 二次拍板: ¥300/月；2026-08-25 上调 ¥700/月;
    # 2026-09-08 信息源扩容 SPEC 裁决 D1 上调 ¥1500/月, 覆盖归因 L3 增量)
    monthly_budget_yuan: float = 1500.0
    # 归因 L3 (信息源扩容 SPEC §9.4, D1): 单日调用上限, 超限降级仅 dict/成分层
    attribution_daily_cap: int = 100
    # 信息时段窗口 (SPEC §8.1, D3): 每日 07:00-23:00 采集; 交易分钟每 1 分钟,
    # 其余信息时段每 3 分钟一轮 (live_scan 进程内节奏, 调度仍每 1 分钟触发)
    info_start: str = "07:00"
    info_end: str = "23:00"
    live_info_interval_minutes: int = 3
    # 快讯水位线深回看 (SPEC §8.2): 基础回看 30min, 缺口超此值即扩窗回补
    live_lookback_minutes: int = 30
    # 空窗缺口探测 (SPEC §8.3): 信息时段内单源 publish 空洞 > 阈值即红牌
    gap_probe_minutes: int = 45
    # 黄金源对账 (SPEC §8.4): 金标准源权威线 (gov 站点=1.0, 新华社=0.95)
    golden_source_ids: tuple[str, ...] = ("gov_ncac", "gov_central", "xinhua_roll")
    golden_t1_slo_minutes: int = 10  # T0 源发布→入库 p50 SLO (信息时段内)
    golden_recall_hours: int = 24  # 金标准事件 T0+24h 内入库召回窗
    # ---- 漏采与时效校准 (契约 §3.3, 2026-10-15): 统计窗天数 / 迟采判据 /
    # 交叉覆盖标题前缀。报表与分类口径只读此处, 禁在消费点写字面量。 ----
    calib_window_days: int = 1  # 统计窗天数: 窗 = [(biz_date-(n-1)) 00:00, biz_date+1 00:00) CN
    calib_late_minutes: int = 60  # 迟采判据: 源侧可见时刻 → 入库时刻 超过该分钟数
    calib_title_prefix_chars: int = 20  # 交叉覆盖匹配的标题前缀长度 (与既有 20 字口径一致)
    # 事件研究标定 (SPEC §9.5, D8): 指数超额口径, 样本下限 30, 滚动 12 个月
    impact_min_samples: int = 30
    impact_window_months: int = 12
    # 新颖度 (SPEC §9.9): 同簇非首条衰减值
    novelty_follow_score: float = 0.3
    # 交叉印证 (SPEC §9.9): 双独立源族命中置信加成 (封顶)
    corroboration_bonus: float = 0.1
    # 单价表 (¥/百万 token, 记账估算用): glm 走订阅套餐计 0; ds flash 档
    # 按 openai 兼容按量牌价示例值, 与实际账单核对后校准
    glm_price_in: float = 0.0
    glm_price_out: float = 0.0
    ds_price_in: float = 1.0
    ds_price_out: float = 4.0
    # gate0910 闸门 (v8 P1-3)
    gate_market_wide_threshold: int = 30  # 当日利空文档数达到即提示疑似全市场级
    # 政策新闻通道 (2026-08-19): 权威度×涉及面 综合分低于此值只落库不入池
    news_impact_min: float = 0.6
    # 联播文字稿回看上限 (天): 覆盖周末窗口 (周一盘前消费周五/六/日联播)
    news_cctv_lookback_days: int = 7
    # 竞价前增量批 (09:15): 金十快讯回溯起点小时 (覆盖 preopen 07:30 之后
    # 发布的盘前头条, 如 07:49 朱雀三号回收)
    preauction_since_hour: int = 7
    # 证伪联动降权 (8-19 复盘缺口收口, v9 §4.3 瓦解判别器): 美股隔夜大跌
    # 证伪某题材时, 同题材存量活跃条目 composite ×factor 并按同一口径重算分级
    falsify_downgrade_factor: float = 0.6
    # horizon 细分池 (2026-08-21): 高级池 admitted → 短线/中线/长线三池,
    # 单角色批量快审时限 (三池并行, 总预算 ≤09:29:30 落盘)
    horizon_review_timeout: float = 35.0
    # 仿真→实盘候选部署落盘保留天数 (股票池 UI SPEC §8.3; 清理走脚本)
    deployed_retention_days: int = 60

    # ---- 退潮分歧日盘中子系统 (v1 初版标定值, 2026-08-21; 权威文档
    # docs/audit-archive/batch-20260930/退潮分歧日盘中子系统_设计_v1_20260821.md; 全部阈值须经仿真
    # 数据回标后方可谈实盘, 本子系统永不进真钱通道) ----
    ebb_board_pct_min: float = 1.0  # 强势板块判定: 行业涨幅 ≥ +1.0%
    ebb_board_up_ratio_min: float = 0.6  # 强势板块判定: 板块内上涨家数占比 ≥60%
    ebb_stock_pct_min: float = 2.0  # 强势个股: 9:35 现价涨幅 ≥ +2%
    ebb_minute_pct_hi: float = 7.0  # 逐分钟编排可追区间上限 (v7 §5.1 [2%,7%] 追买纪律)
    ebb_per_board_keep: int = 3  # 每板块领涨股标注上限 (证据用, 非硬过滤)
    ebb_pool_cap: int = 12  # 初级池硬上限 (空池合法, 禁止凑池)
    ebb_minute_pool_cap: int = 30  # 逐分钟编排初级池上限 (用户裁决 2026-08-21)
    ebb_chase_pct_max: float = 8.0  # 规则兜底: 涨幅 >8% 不追 (追高纪律)
    ebb_position_cap_pct: float = 5.0  # 分歧日单标的仓位上限 (%) 比先手 6% 更严
    ebb_no_new_after: str = "14:50"  # 时段纪律: 此后停开新仓 (T+1 持仓自然结转)
    ebb_strategy_port: int = 19881  # 仿真引擎专用 strategy socket 端口 (避开主引擎 19880)
    # events/cmds 也必须隔离端口: Windows 上 ipc.engine_server 直接 bind
    # 127.0.0.1:<port> 且**忽略** MT_IPC_EVENTS_SOCK/MT_IPC_CMDS_SOCK 文件路径, 端口回落
    # 默认 19876/19877 → 与主引擎抢同一对端口, SO_REUSEADDR 下重复绑定不报错而是
    # 事件流串台 (审计 2026-08-22, 与 momentum_confirm 同型)。
    ebb_events_port: int = 19891
    ebb_cmds_port: int = 19892
    ebb_paper_initial_cash: float = PAPER_SIM_INITIAL_CASH  # 专用仿真账户初始资金 (统一 1000 万)
    ebb_strategies: str = "tick_momentum,orb_breakout,limit_up_chaser"  # 动量三件套

    # ---- 09:31 动能确认买入层 D1.5 (2026-08-21 R4, 收盘 Top200 全时段回放
    # 实证: 主题池 + 09:31 涨幅>=5% 未封板即买, 回测 4 只平均 +5.66%
    # 胜率 75%; 阈值单日样本初值, 须 20+ 交易日重标) ----
    d15_pct_min: float = 5.0  # 09:31 现价涨幅触发线 (%)
    d15_pool_cap_pct: float = 4.0  # 初级池内标的上限仓位 (%)
    d15_chaser_cap_pct: float = 3.0  # 池外昨日涨停家族上限仓位 (%) 更严

    # ---- 题材日频强度 (SPEC §9, 2026-08-24 G2; 权重初值, 经 §12 标定
    # 闭环修订, 禁先验拍板改生产参数) ----
    intensity_w_heat: float = 0.4  # 事件热度
    intensity_w_fund: float = 0.2  # 资金强度
    intensity_w_trend: float = 0.2  # 趋势强度
    intensity_w_purity: float = 0.2  # 纯度 (未落库前实际不参与 composite)
    # 题材休眠判定 (SPEC §8.2): 连续 N 交易日强度低于截面 20 分位
    dormant_days_threshold: int = 20
    dormant_pctile_threshold: float = 0.2
    # ---- 股票池建设 SPEC (2026-08-24) 可投域/再入/集中度/容量/cohort ----
    # 全部初值标定域, 变更一律走「建议 → 人工审批 → 改 config(独立 PR) →
    # 单测 → 质量棘轮」四步, 禁止先验拍板改生产参数 (SPEC §11.3).
    universe_listing_days_min: int = 60  # 上市交易日门槛 (中证 3 个月口径折中)
    universe_adv_20d_min: float = 0.5  # 20 日日均成交额进阈值 (亿元, 前 3000 口径)
    universe_adv_20d_out: float = 0.4  # 出阈值 = 进阈值 ×0.8 (缓冲规则)
    universe_buffer_days: int = 3  # 出阈值须连续 N 个快照日才退出 (缓冲规则)
    universe_suspension_days_max: int = 50  # 近 12 个月连续停牌工作日剔除 (MSCI 中国口径)
    # 详情覆盖率降级线 (SPEC §7.1): 快照行 detail_missing 占比超此 → 系统级降级,
    # 准入层跳过快照派生四闸 (tradability.check_entry)。审计 F-15 (2026-09-12):
    # 原硬编码在 store.universe_summary, 收进此处单源 (模块常量 + 同源默认值)。
    universe_detail_coverage_floor: float = UNIVERSE_DETAIL_COVERAGE_FLOOR
    cooldown_falsify: int = 5  # 证伪出池冷却期 (交易日)
    cooldown_gate0910: int = 3  # 利空文档除名冷却期 (交易日)
    theme_top_n: int = 3  # 竞价监控清单单题材 Top-N 截断 (防单题材霸榜, SPEC §10.1)
    theme_share_hard: float = 0.30  # 主链单题材占比硬截断 (超出最低 composite 出池)
    theme_share_warn: float = 0.25  # 主链单题材占比软警示 (晨报)
    hhi_warn: float = 0.25  # 题材集中度 HHI 黄牌线 (≈4 题材均分)
    hhi_hard: float = 0.30  # HHI 越线触发题材占比截断复核
    participation_limit: float = 0.05  # ADV 参与度上限 (机构纪律 5%, 容量模型)
    position_cap_fallback: float = 6.0  # 行情缺失时仓位帽回退 (%) (SPEC §10.3)
    cohort_min_events: int = 20  # cohort 统计每层每周最低事件数 (不足不结论)
    kill_ratio_alarm: float = 1.0  # kill_ratio ≥ 此值且连续 2 周 → 错杀告警
    churn_warn: float = 0.6  # 池日换手率警示线 (1-Jaccard)
    churn_warn_days: int = 3  # 连续 N 日超线 → 黄牌告警
    # ---- 集合竞价股票池 SPEC (2026-09-07) 竞价驱动管线 ----
    call_auction_rank_n: int = 300  # 竞价涨幅候选域规模
    call_auction_max_candidates: int = 30  # 高级池快审规模闸
    call_auction_wall_budget_sec: float = 120.0  # 墙钟总预算 (秒)
    call_auction_agent_timeout: float = 50.0  # 单次 agent 调用超时 (秒)
    call_auction_overheat_pct: float = 8.0  # 竞价涨幅过热阈值 (%), 规则兜底否决
    # 情报驱动入口确认带下限 (%) (SPEC 20260907 v1.1 §11.4 P3-b): 入口 B =
    # W=2 情报命中 ∩ [confirm_pct, overheat_pct], 固定阈值替代浮动排名门槛
    call_auction_confirm_pct: float = 1.0
    # 消息面证据模型 (SPEC 20260907 v1.3 §12): catalyst score 软阈值 —
    # max(E1, E2, E3) ≥ 此值入中级池, 低分记 low_catalyst soft-rejected
    call_auction_catalyst_threshold: float = 0.4
    # E3 主题联动强度下限 (§12.3): heat ≥ 此值或强度环比上升
    call_auction_theme_heat_floor: float = 3.0
    # ---- 长线股票池 (SPEC 20260908 §6/§8/§9, 2026-09-08 用户六项裁决) ----
    # 全部初值标定域: 变更走「建议 → 人工审批 → 改 config(独立 PR) → 单测 →
    # 质量棘轮」四步 (父 SPEC §11.3 纪律), 禁止先验拍板改生产参数.
    # 五维权重 (%): Position 维降权 5, 分摊产业维 (§14-4; 2026-09-14 该维已按数据面
    # 现状解冻接线 —— 权重不变, 只从「恒 None」变为「可用子因子归一」)
    lt_w_growth: float = 30.0
    lt_w_quality: float = 25.0
    lt_w_industry: float = 25.0
    lt_w_valuation: float = 15.0
    lt_w_position: float = 5.0
    # ---- Position 维接线参数 (2026-09-14 解冻: fund_hold 机构持仓 / cninfo_rating 研报关注 /
    # 行情面低位 / restricted_release 解禁)。全部标定域初值; 北向个股持股永久不可得
    # (上游 2024-08-16 停披) 不入输入面 —— 见长线 SPEC §14-4 更新与 score_position docstring。
    lt_position_inst_low_pct: float = 5.0  # 机构持仓占流通股 ≤5% → 低配满分
    lt_position_inst_high_pct: float = (
        30.0  # ≥30% → 拥挤 0 分 (与 lt_crowding_institution_pct 同锚)
    )
    lt_position_report_low: float = 0.0  # 近 N 日研报/评级条数 0 → 低关注满分
    lt_position_report_high: float = 10.0  # ≥10 条 → 0 分
    lt_position_lowpct_low: float = 20.0  # 3 年价格分位 ≤20% → 长横/低位满分
    lt_position_lowpct_high: float = 80.0  # ≥80% → 0 分
    lt_position_report_lookback_days: int = 30  # 研报关注回看窗 (自然日)
    lt_position_unlock_lookback_days: int = 30  # 解禁扣分回看窗 (自然日; 日历只含已发生解禁, 实测)
    lt_position_unlock_penalty: float = 0.1  # 窗内解禁扣分 (绝对扣减, 结果下限 0)
    # 七类路径分型权重调整 (§6.2 原表; **不要求每行 Δ 求和为 0** —— 归一由
    # scoring.effective_weights 统一做。旧实行为凑 Δ=0 额外扣 Position 5 分, 使
    # 景气爆发/技术产品周期/政策催化三条路径的 Position 权重变 0, 与 §14-4
    # 「Position 维解冻、权重不变」冲突; 2026-12-09 参数裁决按 §6.2 表对齐。
    # 重组并购仅人工通道不入自动初筛 (无权重行)。
    lt_path_adj: tuple[tuple[str, float, float, float, float, float], ...] = (
        ("growth_boom", 10.0, 0.0, 0.0, -5.0, 0.0),
        ("tech_cycle", 10.0, 0.0, 0.0, -5.0, 0.0),
        ("turnaround", 5.0, -5.0, 0.0, 0.0, 0.0),
        ("policy", 0.0, 0.0, 10.0, 0.0, 0.0),
        ("cycle_price", -10.0, 5.0, 0.0, 5.0, 0.0),
        ("supply_clear", -10.0, 5.0, 0.0, 5.0, 0.0),
    )
    # 翻倍三乘数门槛 (§6.3, §14-5 裁决): 核心池中性 3 年空间 ≥100% 且悲观 ≥-35%;
    # 观察池 (lt.watch) 中性 ≥60%
    lt_core_upside_min_pct: float = 100.0
    lt_core_downside_max_pct: float = -35.0
    lt_watch_upside_min_pct: float = 60.0
    # 证伪/逻辑破坏退出再入冷却 (§8.2, §14-5 裁决): 60 交易日
    lt_cooldown_trading_days: int = 60
    # 容量 (§14-2/§14-5 裁决): paper 1000 万基准 (父 SPEC §10.3 同口径),
    # 长线低换手 ADV 参与度上限 10%
    lt_paper_cash: float = PAPER_SIM_INITIAL_CASH
    lt_participation_limit: float = 0.10
    # lt.core 快照消费有效期 (自然日, B3a REQ-L-018 跨日生命周期): lt.core 是
    # **季度批** (1/4/7/10 月 2 日, 节奏 ≈91 天), 日频 paper 消费必须允许「最新
    # 一份未超期快照」入境, 否则非批日恒空池; 120 天 = 季度节奏 + 一次漏跑容忍
    # 窗, 超期即诚实空仓 (不猜、不沿用更老快照)。标定域, 变更走四步流程。
    lt_core_validity_days: int = 120
    # lt_core 准入评分年龄上限 (自然日, 股票池审计 20261124 LM-04): 最近一期 lt_scan
    # 评分早于业务日超过本值 → 拒绝并记 stale_score。取 lt.core 再平衡周期 (季度)
    # 的最长自然日数 92 (7-9 月 / 10-12 月): 上一季度周期内产出的评分不得支撑本季
    # 重组。lt_scan 周频, 正常年龄 ≤7 天; 与快照消费有效期 lt_core_validity_days 无关。
    lt_core_score_max_age_days: int = 92
    # 目标 PE 上限接线 (§6.3/REQ-L-029, 标定域): 中性情景 PE =
    # min(行业可比 PE 中枢 × 成长溢价系数, 自身 3 年 PE 分位 80% 对应值);
    # 可比中枢取同日同赛道 PE 中位数且样本 ≥ lt_pe_peer_min 才成立 (不足即
    # 诚实回退人工值, 不拿两三家凑中枢)。变更走参数四步流程。
    lt_pe_growth_premium: float = 1.0
    lt_pe_peer_min: int = 3
    # 池规模 (§9.1): 核心池 20-40 只; 初筛池软 100 / 硬 200
    lt_core_min: int = 20
    lt_core_max: int = 40
    lt_primary_soft_cap: int = 100
    lt_primary_hard_cap: int = 200
    # 组合约束 (§9.1): 单票建仓 10% / 重点票 15% / 单赛道 30%
    lt_single_cap_pct: float = 10.0
    lt_focus_cap_pct: float = 15.0
    lt_sector_cap_pct: float = 30.0
    # 季度调样缓冲带 (§8.2): 新进须高于末位 X%, 在池跌出末位×0.9 才移除
    lt_buffer_in_pct: float = 10.0
    lt_buffer_out_factor: float = 0.9
    # 组合约束 B3b (§9.1/§9.2/§9.3 组合引擎; 全部标定域, 只增不改既有行为):
    # 权益仓位带 30~95%, 全 A 估值分位 >85% 降档至 60%; 建仓期总仓 ≤50%(聚鸣口径)
    lt_equity_band_min_pct: float = 30.0
    lt_equity_band_max_pct: float = 95.0
    lt_equity_downgrade_max_pct: float = 60.0
    lt_equity_downgrade_percentile: float = 0.85
    lt_entry_phase_cap_pct: float = 50.0
    # 风格结构 (§9.1): 确定性配置(底仓) 50-70% + 进攻弹性 30-50%
    lt_style_core_min_pct: float = 50.0
    lt_style_core_max_pct: float = 70.0
    lt_style_offensive_min_pct: float = 30.0
    lt_style_offensive_max_pct: float = 50.0
    # 分批建仓台阶 (§9.3): 观察仓 ≤2% → 逻辑验证后 5-10% → 左侧每跌 15-20%
    # 加一批(金字塔) → 右侧业绩拐点验证后加重仓; 份额 SPEC 未量化, 等分(标定域)
    lt_entry_observe_cap_pct: float = 2.0
    lt_entry_verified_min_pct: float = 5.0
    lt_entry_verified_max_pct: float = 10.0
    lt_entry_left_drop_min_pct: float = 15.0
    lt_entry_left_drop_max_pct: float = 20.0
    lt_entry_left_max_batches: int = 3
    # 兑现率复核 (§6.3): 实际利润/假设利润 < 70% 连续 2 季 → 逻辑复核
    lt_fulfillment_min_ratio: float = 0.70
    lt_fulfillment_consecutive_low: int = 2
    # 估值止盈 (§8.3 target_reached): 个股估值分位 >80% 即减仓至清仓
    lt_valuation_exit_percentile: float = 0.80
    # 回撤应对 (§9.2): 组合回撤 30% → 全持仓逻辑复核; 个股 30-50% 同样只复核
    lt_drawdown_portfolio_review_pct: float = 30.0
    lt_drawdown_position_review_pct: float = 30.0
    lt_drawdown_position_deep_pct: float = 50.0
    # 拥挤反转 (§8.3 crowding_reverse): 机构持仓 >30% 且距高点 <10%
    lt_crowding_institution_pct: float = 30.0
    lt_crowding_near_high_pct: float = 10.0
    # 月度深度研究快审 (§5.3): 单批 LLM 超时与候选规模闸
    lt_review_timeout: float = 120.0
    lt_review_max_candidates: int = 30
    # lt_scan 评分覆盖率下限 (LM-N13b, 2026-11-29): 分母恒为可投域, 与行情面
    # ``FEED_COVERAGE_MIN`` 解耦; 默认值导入模块常量保持单源。变更走参数四步流程。
    lt_score_coverage_min: float = LT_SCORE_COVERAGE_MIN
    # 财务可见性探针 (2026-09-09 QMT 双树割裂根治配套): 有行情标的的财务
    # 覆盖低于此比例 → lt_scan 心跳/晨报告警「检查 Finance 目录联接」
    # (标定域; 全市场回补未完成时同样触发, 告警文案双因并述)
    lt_finance_coverage_alarm: float = 0.5
    # ---- 中线股票池 (SPEC 20260908 §6/§7/§8/§9, 2026-09-08 用户八项裁决) ----
    # 全部初值标定域: 变更走「建议 → 人工审批 → 改 config(独立 PR) → 单测 →
    # 质量棘轮」四步 (父 SPEC §11.3 纪律), 禁止先验拍板改生产参数.
    # 五维权重 (%) (§6.1; §14-4: 个股融资/股东户数/一致预期当时不接入,
    # Flow 维定稿 10、其余 5 分摊至动量维 35, 无「接入后回调」双轨。
    # 2026-09-14 更新: 三类**数据面已解禁**(采集侧接入, 只落盘不消费),
    # 但 mt 因子接线与 Flow 维权重重定**另行立项** ⇒ 本节权重与口径不变)
    mt_w_momentum: float = 35.0
    mt_w_earnings: float = 25.0
    mt_w_catalyst: float = 20.0
    mt_w_valuation: float = 10.0
    mt_w_flow: float = 10.0
    # 七类路径分型权重调整 (§6.2; 每行 Δ 求和恒 0; 重组并购仅人工通道不入自动初筛)
    mt_path_adj: tuple[tuple[str, float, float, float, float, float], ...] = (
        ("growth_boom", 5.0, 0.0, 0.0, -5.0, 0.0),
        ("tech_cycle", 5.0, 0.0, 0.0, -5.0, 0.0),
        ("turnaround", 0.0, 0.0, 5.0, -5.0, 0.0),
        ("policy", 0.0, 0.0, 10.0, -5.0, -5.0),
        ("cycle_price", 5.0, 0.0, 0.0, -5.0, 0.0),
    )
    # 催化维基线 (§6.1, P1/P2 无事件流接线): catalyst_mapper 可算则算,
    # 不可算恒 0.5 (确定性优先, 不编造证据)
    mt_catalyst_baseline: float = 0.5
    # 中线三乘数门槛 (§6.3): 核心池中性 18 个月 ≥100% 且悲观 ≥-40%
    # (回撤容忍宽于长线 -35%, 依据 §3.5 回撤铁律); 观察池中性 ≥60%
    mt_core_upside_min_pct: float = 100.0
    mt_core_downside_max_pct: float = -40.0
    mt_watch_upside_min_pct: float = 60.0
    # 三乘数 PE_up 动量溢价系数 (§6.3 初值 1.2, 标定域)
    mt_pe_momentum_premium: float = 1.2
    # 三闸止损 (§8.3, §14-2 裁决): 价格闸 -8% (弱市档收紧 -5%, 上限 -10%);
    # 时间闸 4-6 周降级 + 3 个月换股; profit_surge 浮盈 >100% 回撤 20% 降档
    mt_price_stop_pct: float = -8.0
    mt_price_stop_weak_pct: float = -5.0
    mt_time_stop_weeks: float = 6.0
    mt_time_stop_months: int = 3
    mt_profit_surge_dd_pct: float = 20.0
    # 基率环境闸 (§6.4, §14-5 裁决): (滚动12月翻倍占比上限%, 总仓位系数)
    # <2%→30% / 2-5%→50% / >5%→80%; 估值修正降档规则 (2026-09 当前:
    # H1 口径 6.5% 牛市档 × 全A估值 80.24% 分位 → 降一档执行 50%);
    # P1/P2 无全A估值分位数据源, 降档状态按裁决以本旗标承载 (True)
    mt_env_coeff_map: tuple[tuple[float, float], ...] = ((2.0, 0.3), (5.0, 0.5), (1e9, 0.8))
    mt_env_valuation_downgrade: bool = True
    # 证伪/逻辑破坏退出再入冷却 (§8.2): 20 交易日 (标定域)
    mt_cooldown_trading_days: int = 20
    # mt_core 准入评分年龄上限 (自然日, 股票池审计 20261124 LM-04): 取 mt.core 再平衡
    # 周期 (月度) 的最长自然日数 31; mt_scan 周频, 正常年龄 ≤7 天。超限 → stale_score。
    mt_core_score_max_age_days: int = 31
    # 容量 (§9.1, §14-3 裁决): paper 1000 万基准 (父 SPEC §10.3 同口径),
    # 中线高换手 ADV 参与度上限 5% (初值)
    mt_paper_cash: float = PAPER_SIM_INITIAL_CASH
    mt_participation_limit: float = 0.05
    # 池规模 (§9.1): 核心池 8-15 只; 初筛池软 80 / 硬 150
    # 下界 mt_core_min 为**目标值非闸** (架构收敛 C-16, 2026-09-13): 规模不足
    # 不硬凑 (宁缺毋滥, 见 mt/portfolio 选核心 docstring「禁止凑池」同纪律),
    # 低于下界仅低水位留痕 (core_select warnings, 不拦截); 仅 mt_core_max 为
    # 硬帽; 变更走 §10.3 参数生命周期
    mt_core_min: int = 8
    mt_core_max: int = 15
    mt_primary_soft_cap: int = 80
    mt_primary_hard_cap: int = 150
    # 组合约束 (§9.1): 单票建仓 8% / 重点票 15% / 单行业 30% /
    # 重组/军工等纯事件主线合计 20%
    mt_single_cap_pct: float = 8.0
    mt_focus_cap_pct: float = 15.0
    mt_sector_cap_pct: float = 30.0
    mt_event_theme_cap_pct: float = 20.0
    # 月度调样缓冲带 (§8.2): 新进须高于末位 X%, 在池跌出末位×0.9 才移除
    mt_buffer_in_pct: float = 10.0
    mt_buffer_out_factor: float = 0.9
    # 影子观察 (§12, §14-7 裁决): 首批候选仅观察不部署,
    # 3 个月后转正由人工裁决; 期内不写部署/仿真通道
    mt_shadow: bool = True
    # 月度深度研究批 (§12 P4, 镜像 lt_review): DSH 六维快审单批超时与
    # 候选上限 (首批影子观察种子 35 只, 上限需全覆盖)
    mt_review_timeout: float = 120.0
    mt_review_max_candidates: int = 40
    # ---- 中短线股票池 (SPEC 20260909 §3/§5/§6/§7, 2026-09-09 用户五项裁决) ----
    # 全部初值标定域: 变更走「建议 → 人工审批 → 改 config(独立 PR) → 单测 →
    # 质量棘轮」四步 (父 SPEC §11.3 纪律), 禁止先验拍板改生产参数.
    # 涨停溢价三指标阈值 (§3.1/§6.4): 与东财「昨日涨停池」口径对齐 (平均溢价
    # 为当日收盘相对昨收涨幅, 均值与中位数并看); 情绪闸机械判档入参.
    ms_premium_strong_pct: float = 3.0  # 平均溢价 ≥+3% 强势 (发酵确认)
    ms_premium_starter_pct: float = 2.0  # 溢价 ≥+2% 启动/发酵 (分歧修复高端)
    ms_relay_strong_pct: float = 60.0  # 接力率 ≥60% 发酵确认 (一致段确认)
    # 情绪环境闸仓位系数 (§6.4 五档): 退潮 0% / 冰点试错 ≤20% / 启动发酵
    # 60% (区间下沿, 上沿 80% 待标定) / 发酵确认 80% / 高潮 ≤30% (只减不加).
    ms_env_coeff_reflux: float = 0.0
    ms_env_coeff_ice: float = 0.2
    ms_env_coeff_ferment: float = 0.6
    ms_env_coeff_confirm: float = 0.8
    ms_env_coeff_climax: float = 0.3
    # 空间赔率门槛 (§6.3): 连板型梯队空间映射 (P2 评分消费, P1 预声明标定域)
    ms_board_lambda: float = 0.6  # 空间兑现折减 (样本不足取保守值)
    ms_board_odds_min: float = 3.0  # 赔率门槛 O ≥ 3.0
    ms_board_downside_pessimistic: float = -0.15  # 跌停卖不出尾险 (弃乐观板闸损失)
    # 冷却再入 (§8.2): 连板型 10 交易日 / 趋势型 20 交易日 (P2-P5 消费)
    ms_board_cooldown_trading_days: int = 10
    ms_trend_cooldown_trading_days: int = 20
    # 持股 3~8 只 (§9.1): 8 只是审批闸硬上限 (本键消费于 ms.portfolio);
    # 3 只是组合构建目标非准入闸 (portfolio.py 模块 docstring 登记语义),
    # 不设可调下界 —— 防「批准第一只即被未达 3 只误拒」.
    ms_core_max: int = 8
    ms_board_single_cap_pct: float = 10.0
    ms_trend_single_cap_pct: float = 15.0
    ms_sector_cap_pct: float = 40.0
    ms_event_theme_cap_pct: float = 20.0
    # 五维基础权重 (%) (§6.1 各 20; v1 初值标定域, 归一后消费)
    ms_w_rhythm: float = 20.0
    ms_w_identity: float = 20.0
    ms_w_momentum: float = 20.0
    ms_w_catalyst: float = 20.0
    ms_w_flow: float = 20.0
    # 三路径分型权重覆盖 (§6.2; 每行 Δ 和恒 0; 维度序 rhythm/identity/
    # momentum/catalyst/flow; event_pulse 仅人工通道立项但仍评分)
    ms_path_adj: tuple[tuple[str, float, float, float, float, float], ...] = (
        ("board_leader", 5.0, 5.0, -10.0, 0.0, 0.0),
        ("trend_surge", -5.0, -10.0, 10.0, 5.0, 0.0),
        ("event_pulse", -5.0, -5.0, -10.0, 15.0, 5.0),
    )
    # 催化维基线 (§6.1 催化事件: catalyst_mapper 可算则算, 不可算恒 0.5,
    # 确定性优先不编造)
    ms_catalyst_baseline: float = 0.5
    # 入池门槛 (§6.2): 入 ms.watch 总分 ≥60 且排雷否决闸过; 入 ms.core 总分 ≥75
    ms_watch_score_min: float = 60.0
    ms_core_score_min: float = 75.0
    # 排雷否决闸 ④ 商誉阈值 (§6.1): 商誉/净资产 超此值一票否决 (标定域; 阈值档位
    # 复用 lt.scoring 商誉 0.30 先例, 消费于 ms/landmine.py)
    ms_landmine_goodwill_ratio_max: float = 0.30  # 商誉/净资产 排雷阈值 (§6.1 ④, 标定域)
    # 初筛池规模 (§5.1/§9.1): 软/硬上限 (双引擎产出合并入 ms.scan; v1 标定域)
    ms_primary_soft_cap: int = 80
    ms_primary_hard_cap: int = 150
    # 趋势型短窗三乘数门槛 (§6.3): 中性 ≥60% / 乐观 ≥100% /
    # 乐观对悲观赔率 ≥3 / 悲观 ≥-15% (短窗止损紧于 mt 的 -40%)
    ms_trend_upside_neutral_min_pct: float = 60.0
    ms_trend_upside_bull_min_pct: float = 100.0
    ms_trend_odds_min: float = 3.0
    ms_trend_downside_bear_min_pct: float = -15.0
    # 三乘数 PE_up 动量溢价系数 (§6.3 初值 1.15, 标定域)
    ms_pe_momentum_premium: float = 1.15
    # 事件型空间赔率 (§6.3, 2026-09-10 补缺): 下行悲观情景默认 -15%
    # (标定域); 上行 = 同类事件历史涨幅分布 p25 保守值 (人工通道录入)
    ms_event_downside_pct: float = -15.0
    # 组合尾险双口径预算 (§9.1 v1.2, 2026-09-10 补缺): 连板型合计 ≤5% 账户
    # (满配 3 只×10%×15% 尾险) / 趋势型合计 ≤6.75% (3 只×15%×15%)
    ms_board_tail_risk_cap_pct: float = 5.0
    ms_trend_tail_risk_cap_pct: float = 6.75
    # 反身性快环 (§8.4, 2026-09-10 补缺): 高标分位窗 / 晋级率三连降 / 涨停
    # 溢价转负 / 高位炸板率阈值 / 题材成交额占比极值窗 (初值标定域)
    ms_reflex_high_board_window: int = 60
    ms_reflex_promotion_3down: int = 3
    ms_reflex_premium_negative_pct: float = 0.0
    ms_reflex_high_break_rate_pct: float = 40.0
    # 题材成交额占比极值 (§8.4 慢环, 2026-09-11 P4 接线): 当前最大题材占比
    # 在近 N 日自身序列的分位 ≥ 90% 判极值 (涨停域代理口径; 历史不足 5 日 → None)
    ms_reflex_theme_amount_window: int = 60
    # 慢环动量分位环比钝化阈值 (百分点; 2026-09-11 审计 B8: 原硬编码 -20.0 入
    # 标定域配置, 与 ms_reflex_* 同族)
    ms_reflex_momentum_dulled_pct: float = -20.0
    # 快环 (ms_env 日频读数) 独立新鲜度上限 (A4-08: MS-V2-03 只覆盖 >10 日,
    # 日频快环复用评分超龄 ``ms_review_score_max_age_days`` 会让停摆 2–10 天
    # 仍判 fresh; 超此日历日数判 stale, 不参与双确认)
    ms_reflex_quick_max_age_days: int = 2
    # 跨泳道移交 (§8.5, 2026-09-10 补缺): ms.core 趋势型持仓满月数 →
    # 提示移交 mt.watch; mt/lt.watch 短窗加速触发提示
    # (连续涨停 ≥ 次 / RPS60 ≥ 阈值, 两触发器同一监控提示)
    ms_transfer_trend_months: int = 3
    ms_transfer_limit_up_hint: int = 2
    ms_transfer_rps60_min: float = 85.0
    # 竞价强势信号阈值 (§3.1: 涨停次日平均高开 3%~5%, 首板次日高开约 62%;
    # 2026-09-10 补缺 §7.1 竞价快照 PIT 强口径; 低-中可信度口径只作排序/上下文,
    # 标定域): 昨日涨停股今日竞价高开 ≥ 此值 → auction_strength 信号
    ms_auction_strong_open_pct: float = 3.0
    # 影子观察 (§5.1/§14#1): 全部研究域只读, deployable=False, 永不自动下单
    ms_shadow: bool = True
    # DSH 五维快评 (§12 P3, 镜像 mt_review): 单批超时与候选上限
    ms_review_timeout: float = 120.0
    ms_review_max_candidates: int = 40
    # 周复核评分新鲜度 (MS-N05, 用户裁决 r153: 10 日历日, 可配置): 评审业务日 − 评分
    # biz_date 超过该日数或评分缺失 → 「评分过期」不参与排序/不送快评 (与 mt_core_score_max_age_days 同口径)
    ms_review_score_max_age_days: int = 10
    # ---- 短线股票池 (SPEC 20260909 v1.1 §5/§6.4/§7.3, P1 数据面) ----
    # st 情绪周期五档仓位系数 (§6.4, 初值标定域): 冰点/发酵/分歧/高潮/退潮;
    # env_coeff 仅研究域名单缩放, 永不接入生产仓位控制 (裁-14 同款纪律)
    st_env_coeff_ice: float = 0.3
    st_env_coeff_ferment: float = 0.6
    st_env_coeff_diverge: float = 0.4
    st_env_coeff_climax: float = 0.8
    st_env_coeff_recede: float = 0.0
    # 五档自算阈值 (v1 初值, 归档一 §3/§6.4 标定域): 涨停家数冰点线/过热线,
    # 炸板率退潮线, 晋级率地板, 溢价强势线, 跌停空仓线, 指标最小样本
    st_zt_cnt_ice: float = 30.0
    st_zt_cnt_hot: float = 70.0
    st_break_rate_recede: float = 40.0
    # 炸板率不可测时的显式降级路径 (2026-12-09 裁决): 日线口径「触板未封率」
    # (touched−sealed)/touched 与涨停池炸板率**分母不同**，不能共用 40% 线。
    # 初值 30% 来自 5 个两指标并存日 (12-01/03/07/08/09) 的对拍——4/5 与真实
    # 炸板率降档判定一致，且偏保守（宁多降档不放过热）；满 30 个对拍日后按
    # SPEC §10.3 重标定，届时只改本值。
    st_daily_unsealed_recede: float = 30.0
    st_promo_floor: float = 10.0
    st_prem_strong: float = 3.0
    st_dt_cnt_recede: float = 10.0
    st_min_samples: int = 5
    # §6.4 第三条强制修正「指数红 + 主线集中度骤降 → 降一档」(2026-09-12 裁决落地):
    # index_protect = 指数日收益 ≥ 该值视为「红/抗跌掩体」(9/4 −0.30%、9/8 −0.02% 实证,
    # 非字面收红); mainline_drop_abs = 当日主线集中度较前一交易日绝对降幅 (pp 小数) 视为骤降
    st_index_protect_pct: float = -1.0
    st_mainline_drop_abs: float = 0.10
    # §3.2 一进二闸 (2026-09-12 裁决落地): 一进二 < 该值 (百分数) → 首板族当日不开新仓
    # (闸位归属 st_review 第一签准入层; 首板族候选 fit=False)
    st_one_to_two_floor: float = 10.0
    # 覆盖缺口分档 (2026-09-12 裁决落地, §1.5 修正版): st_scan 只落**硬线**
    # st_cov_hard_pct (对标 lt/mt 池语义) → 可投域当日 1d 覆盖 < 硬线并入撤回
    # 守卫硬失败; 中间带 [硬线, st_cov_degrade_pct) 只落显式软 note (note 点名
    # + stats.bar_coverage_pct), **不设池层降级线** —— 就绪线权威归
    # market_data_sync 数据层 (禁同语义双实现), 且与 B01「不引入覆盖率阈值」一致
    st_cov_degrade_pct: float = 95.0
    st_cov_hard_pct: float = 50.0
    # D-1 涨停池收盘覆盖率下限 (2026-09-12 裁决落地, §1.6): 溢价/晋级率类指标可算
    # 样本 / D-1 涨停池总数 < 该值 → 指标 None → 情绪档 fail-closed 冰点 + 留痕
    st_prev_cov_floor: float = 80.0
    # 影子观察 (§12「不阻塞项」): st.* 先 shadow 3 个月再启用拦截
    st_shadow: bool = True
    # st.scan 池规模 (§8.2): 头部容量 ≤8 只 (P2 评分落地后生效, P1 骨架
    # 全量涨停候选落盘)
    st_core_max: int = 8
    # 五维评分权重 (§6.1, v1 初值标定域): 情绪环境/题材主线/龙头梯队/
    # 量价资金/位置安全 = 25/25/20/20/10 (分型器不叠加调整, §6.2 实施注记)
    st_w_emotion: float = 25.0
    st_w_theme: float = 25.0
    st_w_leader: float = 20.0
    st_w_capital: float = 20.0
    st_w_position: float = 10.0
    # 流通市值下限 (st.scan 预筛, §9.1 初值 20 亿, 标定域; 位置维容量因子)
    st_float_mv_floor_yi: float = 20.0
    # 深度研究批 (§12 P4, 镜像 mt_review): DSH 六维快审单批超时与候选上限
    # (当日 st.scan 评分头部截断)
    st_review_timeout: float = 120.0
    st_review_max_candidates: int = 10
    # 四闸退出参数 (§8.2/§8.3, v1 初值标定域): 冷却 5 交易日 (断板/破位/回撤
    # 退出族); 回撤铁律 = 骑乘族浮盈 >30% 后自高点回撤 15%
    st_cooldown_trading_days: int = 5
    st_profit_surge_gain_pct: float = 30.0
    st_profit_surge_dd_pct: float = 15.0
    # watch 日频重排 (2026-09-12 裁决落地, §1.3): 连续落出当日候选集 ≥ 该日数
    # 且已过 T+2 窗口且无 pending_exit → seasonal_review 移除 (与 core 层同构)
    st_watch_lapse_days: int = 2
    # 作战清单沿用最近有效核心池的上限 (交易日; 用户裁决 r134, 2026-11-27):
    # 首签全失败与上一业务日初筛缺失两条路径共用, 超限给空池并披露过期来源日
    st_core_carry_limit_trading_days: int = 5
    # st_validate 五件套「体」参数 (2026-09-12, SPEC 20260909 §10.1 口径; 数值
    # 未定义者一律「标定域初值」并在此承载, 调参走 §10.3 参数生命周期):
    # ① 错杀判定线: 错杀率 = rejected 事件前向 N 日**超额** ≥ 该值的占比 (SPEC 只
    # 写「被拒但后续表现达标」未给数值) —— 初值 0.0 = 「跑赢上证基准即记错杀」
    # (短线池的目标是条件精选后的超额, 故达标线取相对口径而非绝对涨幅);
    # ② 骑乘命中阈值: 数值取自 SPEC 原文 (20 日内累计 ≥30%; 骑乘族 T3 整段
    # ≥100%), 入配置以接 §10.3 棘轮对象「骑乘命中率基线」;
    # ③ 随机基线种子: SPEC 未定义, 固定种子保证同日池同规模抽样可复现 (报告留痕);
    # ④ 验证批回看窗口 (日历日): SPEC 未定义, 五件套只统计窗口内事件 (IC 的
    # 「≥50 个日样本」门槛须窗口覆盖足够评分日; 取数成本随之有界)
    st_cohort_miss_floor: float = 0.0
    st_ride_hit_gain_pct: float = 30.0
    st_ride_t3_gain_pct: float = 100.0
    st_random_seed: int = 20260912
    st_validate_lookback_days: int = 120
    # lt 撮合桥双边滑点 (标定域初值 0.1%): 标定触发 = lt paper 成交 ≥30 笔,
    # 重估走 SPEC §10.3 参数生命周期 (建议→人工审批→改 config→棘轮)
    lt_backtest_slippage: float = 0.001

    @classmethod
    def from_env(cls) -> IntelConfig:
        from my_trader_pkg.env_utils import env_str, env_str_raw

        # 债-02: MT_INTEL_DATA_DIR 的权威来源是 scoped_env 的进程级 CLI 覆盖
        # (env_utils.scoped_env docstring 点名本函数为其消费方), 必须进程级
        # 实时直读 (env_str_raw 只读 os.environ) —— env_str 的 ConfigManager
        # 第二优先级会把 load_all 扫描的 HX_* 陈旧镜像当回声, delenv 后语义被
        # 击穿 (同 2026-08-26 MT_STATE_DB 实证)。shadow_sources 无 CLI 覆盖
        # 通道, 继续走 env_str (与 data_dir 的直读语义并存是刻意设计, 非双重
        # 读取: 两键权威通道不同)。
        raw = env_str_raw(_DATA_DIR_ENV)
        shadow = tuple(
            s.strip() for s in env_str("MT_INTEL_SHADOW_SOURCES").split(",") if s.strip()
        )
        data_dir = Path(raw) if raw else _REPO_ROOT / "data" / "intel"
        return cls(data_dir=data_dir, shadow_sources=shadow)

    @property
    def minutes_inbox_dir(self) -> Path:
        """纪要人工投喂目录 (v4: 唯一合规渠道)."""
        return self.data_dir / "inbox" / "minutes"

    @property
    def us_watch_path(self) -> Path:
        """美股隔夜关注清单 (题材×美股龙头对应, 运行时副本不入 git;
        仓内种子版见 knowledge_seed_dir)."""
        return self.data_dir / "knowledge" / "us_watch.json"

    @property
    def knowledge_seed_dir(self) -> Path:
        """知识库种子目录 (仓内 configs/intel, 发行版随官方 MSI
        的 configs/ 整目录复制自动携带).

        定位: 策展数据资产的可复现基线 —— 干净 clone / 发行包首跑时
        data/intel/knowledge 为空 (不入 git), 由 ensure_knowledge_seeds
        自愈初始化; 运行时演进 (obs_pool promote 等) 只写 data 副本.
        """
        return _REPO_ROOT / "configs" / "intel"

    # ---- 派生路径 (property 保持 frozen) ----
    @property
    def db_path(self) -> Path:
        return self.data_dir / "intel.sqlite"

    @property
    def report_dir(self) -> Path:
        return self.data_dir / "reports"

    @property
    def heartbeat_dir(self) -> Path:
        return self.data_dir / HEARTBEAT_SUBDIR

    @property
    def horizon_pools_dir(self) -> Path:
        """短线/中线/长线细分池落盘目录 (horizon_pools 产出)."""
        return self.data_dir / "horizon_pools"

    @property
    def ebb_dir(self) -> Path:
        """退潮分歧日盘中子系统数据目录 (旗标/初级池/中级池/仿真账本)."""
        return self.data_dir / "ebb"

    @property
    def thermo_dir(self) -> Path:
        """温度计 v2 日频产物目录 (thermo_YYYYMMDD.json; 施工总表 P4.6)."""
        return self.data_dir / "thermometer"

    @property
    def thermo_intra_dir(self) -> Path:
        """盘中温度计（战术层）产物目录 (SPEC docs/盘中温度计战术层_SPEC_20260907.md)."""
        return self.data_dir / "thermometer_intra"

    @property
    def thermo_intra_enabled(self) -> bool:
        """盘中温度计总开关 (THERMO_INTRA_ENABLED, 默认 1: 影子期只落盘+注记, 零行为消费)."""
        from my_trader_pkg.env_utils import env_int

        return env_int("THERMO_INTRA_ENABLED", 1) == 1

    @property
    def thermo_intra_gate_enabled(self) -> bool:
        """开仓节奏闸 kill-switch (THERMO_INTRA_GATE, 默认 0 —— 消费升级须用户
        明确裁决后置 1, SPEC §7/§13; 接线在 ebb/minute_loop BUY 执行点)."""
        from my_trader_pkg.env_utils import env_int

        return env_int("THERMO_INTRA_GATE", 0) == 1

    @property
    def preopen_brief_outbound_sources(self) -> tuple[str, ...]:
        """仅授权公开指数汇总和官方央视标题；显式空值关闭全部外送。"""
        from my_trader_pkg.env_utils import env_str_raw

        key = "MT_PREOPEN_BRIEF_OUTBOUND_SOURCES"
        if key not in os.environ:
            return ("index_daily", "cctv_roll")
        value = env_str_raw(key, "")
        return tuple(item.strip() for item in value.split(",") if item.strip())

    @property
    def market_state_dir(self) -> Path:
        """市场状态自适应系统 (MSAS) 产物目录 (SPEC docs/市场状态自适应系统_SPEC_20260910.md)."""
        return self.data_dir / "market_state"

    @property
    def msas_enabled(self) -> bool:
        """MSAS 总开关 (MSAS_ENABLED, 默认 1: 影子期只落盘+注记, 零行为消费)."""
        from my_trader_pkg.env_utils import env_int

        return env_int("MSAS_ENABLED", 1) == 1

    @property
    def msas_gate_position_enabled(self) -> bool:
        """仓位中枢 kill-switch (MSAS_GATE_POSITION, 默认 0 —— M5 消费升级须用户
        明确裁决后置 1, SPEC §8.2; v1 未接线任何消费方, 恒放行)."""
        from my_trader_pkg.env_utils import env_int

        return env_int("MSAS_GATE_POSITION", 0) == 1

    @property
    def msas_gate_alloc_enabled(self) -> bool:
        """策略族权重 kill-switch (MSAS_GATE_ALLOC, 默认 0 —— M6, 同 §8.2; v1 未接线)."""
        from my_trader_pkg.env_utils import env_int

        return env_int("MSAS_GATE_ALLOC", 0) == 1

    @property
    def mid_pool_dir(self) -> Path:
        """竞价中级池落盘目录."""
        return self.data_dir / "mid_pool"

    @property
    def high_pool_dir(self) -> Path:
        """竞价高级池落盘目录."""
        return self.data_dir / "high_pool"

    @property
    def knowledge_dir(self) -> Path:
        """知识库运行时副本 (obs / chain_map / us_watch)."""
        return self.data_dir / "knowledge"

    @property
    def deployed_dir(self) -> Path:
        """仿真→实盘候选部署落盘目录 (chain.deployed, 禁写 high_pool)."""
        return self.data_dir / "deployed"

    @property
    def deployed_archive_dir(self) -> Path:
        """部署历史版本与撤销归档."""
        return self.data_dir / "deployed" / "archive"

    @property
    def blacklist_path(self) -> Path:
        """可投性黑名单 (人工维护, pool_cli 管理; 准入层 fail-closed 消费)."""
        return self.data_dir / "knowledge" / "pool_blacklist.json"

    @property
    def call_auction_dir(self) -> Path:
        """集合竞价股票池产物目录 (call_auction_primary/mid/high)."""
        return self.data_dir / "call_auction"

    @property
    def lt_dir(self) -> Path:
        """长线股票池产物目录 (SPEC 20260908: lt_primary/lt_core 文件 + reviews)."""
        return self.data_dir / "lt_pools"

    @property
    def mt_dir(self) -> Path:
        """中线股票池产物目录 (SPEC 20260908: mt_primary 文件 + 影子观察种子)."""
        return self.data_dir / "mt_pools"

    @property
    def ms_dir(self) -> Path:
        """中短线股票池产物目录 (SPEC 20260909: ms_primary 文件 + 溢价/情绪闸读数)."""
        return self.data_dir / "ms_pools"

    @property
    def auction_full_dir(self) -> Path:
        """09:25 全市场竞价快照目录 (SPEC 20260909 §7.1: YYYYMMDD.parquet, PIT 底座).

        由 ``scripts/fullmarket_auction_snapshot.py`` 逐日积累 (2026-08-26 起),
        本地无历史存量 —— 缺席日不编造竞价读数 (弱转强退化 1d 降级口径).
        """
        return self.data_dir / "auction_full"

    @property
    def st_dir(self) -> Path:
        """短线股票池产物目录 (SPEC 20260909 v1.1: st_primary 文件)."""
        return self.data_dir / "st_pools"

    @property
    def bc_dir(self) -> Path:
        """爱在冰川特色池产物目录 (SPEC 20260912 §5.5: bc_primary 文件 + 作顶校准缓存).

        与 ``st_dir`` 同级（``data/intel/bc_pools``）；``bc_params.toml`` 不在此目录 ——
        参数表是仓内受版本管理的配置（``configs/bc_params.toml``，SPEC §5.5）。
        """
        return self.data_dir / "bc_pools"

    def ensure_dirs(self) -> None:
        for p in (
            self.data_dir,
            self.report_dir,
            self.heartbeat_dir,
            self.ebb_dir,
            self.horizon_pools_dir,
            self.deployed_dir,
            self.deployed_archive_dir,
            self.call_auction_dir,
            self.lt_dir,
            self.mt_dir,
            self.ms_dir,
            self.st_dir,
            self.bc_dir,
        ):
            p.mkdir(parents=True, exist_ok=True)

    def ensure_knowledge_seeds(self, st: Any = None) -> list[str]:
        """知识库种子初始化 (幂等): 缺失的数据资产从仓内种子自愈.

        - us_watch.seed.json → us_watch.json (文件种子, 无 store 依赖);
        - chain_map.seed.json → themes/theme_members (SQLite 权威, SPEC
          G1): themes 表为空才灌 (种子是基线不是权威, 不覆盖运行时演进);
        - entity_alias.seed.json → entity_alias (SPEC §9.2 人工策展俗称,
          表空才灌; 全市场简称基线由股票列表运行时灌入);
        - entity_rel.seed.json → entity_rel (SPEC §9.11 手工关系, 表空才灌).
        返回本次自愈的种子名列表 (空=无需动作); 种子缺失时静默跳过
        (维持既有降级语义: 知识库空映射 / 美股源指数事实).
        """
        seeded: list[str] = []
        src = self.knowledge_seed_dir / "us_watch.seed.json"
        if not self.us_watch_path.exists() and src.exists():
            self.us_watch_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.us_watch_path.with_name(f"{self.us_watch_path.name}.seedtmp.{os.getpid()}")
            shutil.copyfile(src, tmp)
            os.replace(tmp, self.us_watch_path)
            seeded.append("us_watch.seed.json")
            logger.info("知识库种子初始化: us_watch.seed.json → %s", self.us_watch_path)
        if st is not None and st.theme_count() == 0:
            seed = self.knowledge_seed_dir / "chain_map.seed.json"
            if seed.exists():
                from my_trader_pkg.intel.theme_db import seed_themes_from_json

                n = seed_themes_from_json(st, seed)
                if n:
                    seeded.append("chain_map.seed.json")
                    logger.info("知识库种子初始化: chain_map.seed.json → themes (%d 题材)", n)
        if st is not None and st.entity_alias_count() == 0:
            seed = self.knowledge_seed_dir / "entity_alias.seed.json"
            if seed.exists():
                from my_trader_pkg.intel.entity_dict import EntityDict

                n = EntityDict(st).seed_from_path(seed)
                if n:
                    seeded.append("entity_alias.seed.json")
                    logger.info(
                        "知识库种子初始化: entity_alias.seed.json → entity_alias (%d 条)", n
                    )
        if st is not None and st.entity_rel_count() == 0:
            seed = self.knowledge_seed_dir / "entity_rel.seed.json"
            if seed.exists():
                from my_trader_pkg.intel.entity_graph import seed_from_path

                n = seed_from_path(st, seed, biz_date=cn_trading_day().isoformat())
                if n:
                    seeded.append("entity_rel.seed.json")
                    logger.info("知识库种子初始化: entity_rel.seed.json → entity_rel (%d 条)", n)
        return seeded


__all__ = ["IntelConfig"]
