"""市场状态自适应系统 (MSAS) 常量集中 —— SPEC docs/市场状态自适应系统_SPEC_20260910.md §5.

权威源唯一纪律: 本包只读聚合既有产物 (温度计/st_env/board_series/两融/THS 资金流/
mt 市场闸/ADX regime), 任何指标的计算都不在本包内重写; 新增计算仅 V 面指数已实现
波动 (SPEC §5.1 唯一新增面级计算)。全部阈值与系数 = 标定域初值, M1/M5 标定走四步
审批 (建议 → 人工审批 → 单测 → 棘轮), 禁止散落业务代码。
"""

from __future__ import annotations

# ---- 综合风险档 R (§5.2; v1.1 C1 修订: 瓦解对齐 ms 退潮 0% 先例) ----
# r_E 情绪档系数 (映射 ms 标定先例, M5 标定前只注记)
R_E_COEFF = {"瓦解": 0.0, "分歧修复": 0.6, "一致": 0.8, "高潮": 0.3}
R_T_COEFF = {"上升": 1.0, "震荡": 0.8, "下降": 0.6}
# T 面未知 → 保守 0.6 (SPEC §5.3.3 最保守档代入纪律)
R_T_UNKNOWN = 0.6
# r_V = min(SIGMA_TARGET / sigma_realized, 1.0); V 面缺失保守常量 (标定域初值)
SIGMA_TARGET = 0.15
R_V_FLOOR_UNKNOWN = 0.5
# R 四档标签边界 (§5.2; v1.1 C2 修订: 初值下四档均可达, 防死档)
R_BANDS = ((0.0, 0.25, "R0"), (0.25, 0.5, "R1"), (0.5, 0.75, "R2"), (0.75, 1.0, "R3"))
# 非对称限幅 (§5.3.4): 升级方向 r 单日增幅上限; 降级方向无幅直接落档
R_UP_STEP_LIMIT = 0.2
# 升级连续确认日数 / 最短驻留日 (§5.3; 标定域初值)
UPGRADE_CONFIRM_DAYS = 2
MIN_RESIDENCE_DAYS = 1

# ---- 五面档位 (§5.1) ----
T_STAGES = ("上升", "震荡", "下降")
B_STAGES = ("扩散", "中性", "收缩")
F_STAGES = ("流入", "均衡", "流出")
V_STAGES = ("低", "中", "高")
# 风险方向票映射 (U1 输入口径, §5.4.1 C17 修订: 高潮→off 兑现区, 与 r_E 高潮 0.3 自洽)
RISK_VOTE: dict[tuple[str, str], str] = {
    ("T", "上升"): "on",
    ("T", "震荡"): "neutral",
    ("T", "下降"): "off",
    ("E", "一致"): "on",
    ("E", "分歧修复"): "neutral",
    ("E", "高潮"): "off",
    ("E", "瓦解"): "off",
    ("B", "扩散"): "on",
    ("B", "中性"): "neutral",
    ("B", "收缩"): "off",
    ("F", "流入"): "on",
    ("F", "均衡"): "neutral",
    ("F", "流出"): "off",
    ("V", "低"): "neutral",
    ("V", "中"): "neutral",
    ("V", "高"): "off",
}

# ---- 混沌五型阈值 (§5.4.1, 标定域初值) ----
# U1 分歧熵 H = 在场面的风险方向票 (on/neutral/off) 归一化熵 (ln3 归一; 缺失面跳过)。
# 该量是**离散格**而非连续量 —— 票型(计数) → H 一一对应 (2026-09-12 全格枚举, §5.4.6):
#   三票种并存   → 0.8650 / 0.9464 / 0.9602 / 1.0000  → chaotic
#   两票种近均分 → 0.6126 / 0.6309                    → mixed
#   多数 ≥2/3    → 0.4555 / 0.5119 / 0.5794           → clear
# 故 0.6 / 0.8 两阈值各自落在**格点空隙**上, 实际语义 = 「三票种并存 → chaotic;
# 两票种近均分 → mixed; 多数≥2/3 → clear」(非连续量切分; 最近格点距阈值 ≥0.0126)。
# 标定状态 (2026-09-12 复验, §5.4.6): 快照重算 —— 可重算面 = A/C/E (B/D 因快照按设计
# 剥 z_info / 缺历史元组**不可重算**, 勿读成 0 命中) → A 型暴露 13/24 = 54.2%;
# **本轮不动阈值** (两阈值落在格点空隙 ⇒ 无错锚证据; 且面齐/深度未达: B 面在场仅 2/24、
# st_env 14/60 交易日)。权威覆盖率复验走 §5.4.5.1 `--calibration` 分窗口径 (新语义窗口
# 0/20 日, 勿与旧语义快照记录口径混算)。就绪日: B 面 60 交易日 = 2026-11-24。
# 注: V 面只有 neutral/off 两票 (低/中→neutral, 高→off), 故 (5,0,0) 票型不可达。
U1_H_MIXED = 0.6
U1_H_CHAOTIC = 0.8
U2_Z_EPS = 0.25  # 连续面 |z| < 0.25σ → 边界模糊 (U2 初值)
U4_RARE_PCT = 0.05  # 状态组合历史出现率 <5% → 经验外 (U4 初值)
U4_MIN_HISTORY = 60  # 历史样本 <60 → 经验外判定 insufficient (样本不足不下结论)
CHAOS_A_DELTA = 0.5  # A 型不确定折扣 δ (M5 标定)
CHAOS_D_R_EFF = 0.2  # D 型固定保守常量 (§5.4.2 C20 修订: 不查历史标定系数表)
CHAOS_E_R_CAP = 0.5  # E 型无主线: r_eff ≤ R1 谨慎上限
# 覆盖率闸 (§5.4.4 C24 修订): chaotic>60% 或 mixed+chaotic>80% 触发阈值回标定
COVERAGE_CHAOTIC_MAX = 0.6
COVERAGE_MIXED_MAX = 0.8

# ---- E 面边界贴近 (U2) ----
# 温度计四段断点 (thermometer.py 权威, 禁另立口径): ≤-5 瓦解 / -4~0 分歧修复 /
# +1~+4 一致 / ≥+5 高潮 → 段界在 -5|-4、0|+1、+4|+5。
E_SCORE_BOUNDS = (-5, 0, 4)
# 2026-09-12 回标定 (用户四步审批): U2 由「断点 ±1 整数档 (9 个整数)」收窄为
# **段界相邻整数对** (每个段界跨界的那两个整数, 由 E_SCORE_BOUNDS 派生 —— 断点
# 唯一权威仍在本表)。实测 895 日: 旧口径暴露 61.9% (score=0 出现 159 日, 段界
# 密度最高), 收窄后 40.0%。
# 段界相邻整数对 → 相邻两段 (C19 边界插值按此取两段系数中值; 单表派生避免硬编码)
E_BOUNDARY_PAIRS = (
    ((-5, -4), ("瓦解", "分歧修复")),
    ((0, 1), ("分歧修复", "一致")),
    ((4, 5), ("一致", "高潮")),
)
E_BOUNDARY_VALUES = tuple(sorted({v for pair, _ in E_BOUNDARY_PAIRS for v in pair}))

# ---- V 面段位: 历史分位 (2026-09-12 回标定, 用户四步审批) ----
# 原绝对带宽初值 0.15/0.30 实测落在 p59/p96.8 (「低波动」实为下方 59% 的日子,
# 划分严重失衡) → 改**滚动 sigma 序列的历史三分位**: 低 ≤ p33 / 中 (p33,p67] / 高 > p67
V_PCT_LOW = 0.33
V_PCT_HIGH = 0.67
# U2 邻带 = U2_V_SIGMA_K × sigma 序列标准差 (标准化带, 对齐 §5.4.1「|z| < kσ」语义)。
# 实测 697 日 B 型暴露: k=0.25 → 55.8% / k=0.10 → 21.4% / **k=0.05 → 9.2%**
U2_V_SIGMA_K = 0.05
# sigma 序列最短样本 (分位边界可靠性下限; 不足 → V 面诚实 missing, 不硬判档)
V_MIN_SERIES = 60
V_MIN_SAMPLES = 22  # 历史常量 (三指数改版后无消费方, 2026-09-15 增量审计 IC-7);
# 现行 V 面准入 = faces.realized_vol 的 len(closes) >= window+1 (=21), 勿据此旧注释读口径
# V 面取数窗口 (自然日; 2026-09-13 显式化, 数值不变): 继承自 lt.factors._PRICE_LOOKBACK_DAYS
# 的 3 年窗 (满窗 ≈726 交易日)。此前 read_face_v 走 load_price_series 缺省参数 —— 隐式
# 继承 lt 泳道常量, 未来 lt 改窗口 V 面会静默漂移 (同源取数、不同常量 = 双实现隐患);
# 阈值是**窗口内滚动历史三分位** (机制而非常数), 故窗口长度属标定域参数, 权威化走四步审批
# (2026-09-13 口径校准: SPEC §5.4.7 记录的全史面读数 ≠ 生产窗读数, 以生产窗为准)。
V_PRICE_LOOKBACK_DAYS = 1100

# ---- B 面档化阈值初值 (标定域; 读 st_env 指标值, 不读 stage 语义) ----
B_LIMIT_UP_EXPAND = 50
B_LIMIT_UP_CONTRACT = 30
B_BREAK_RATE_EXPAND = 0.35
B_BREAK_RATE_CONTRACT = 0.45

# ---- F 面档化阈值初值 (标定域) ----
F_C4_INFLOW = 0.02
F_C4_OUTFLOW = -0.02
# 全市场量能分位投票 (§5.1, 2026-09-13 立项接线): 分位 > HIGH 流入 / < LOW 流出 /
# 中间均衡 —— 天量顶部风险交 E 面高潮/B 面拥挤度, F 面不重复 (权威源唯一)。
# 基线窗口 = 250 交易日滚动 (右端点 T-1); 基线 < MIN 日 → 诚实 pending (None)。
F_AMT_PCT_HIGH = 0.67
F_AMT_PCT_LOW = 0.33
F_AMT_MIN_BASELINE = 60

# ---- E 型 (无主线) 检测阈值初值 (标定域; 读 st_env 指标值) ----
E_MAINLINE_CONC_LOW = 0.2
E_MAX_BOARD_LOW = 2

# ---- 快照 schema ----
SCHEMA_VERSION = "1"

# ---- 大盘层分市场切片 (§6.2): 代码前缀 → 市场名; 权威 = 代码前缀, 禁新建分类 ----
MARKET_SLICES = (
    ("科创板", ("68",)),
    ("创业板", ("30",)),
    ("北交所", ("4", "8", "92")),
)
# §14-7 已裁决 2026-09-11: 北交所切片 v1 不含 (仅注记) —— 覆盖/流动性达标后再入
# (MARKET_SLICES 保留北交所用于分类, 防 4/8/92 前缀误入主板; 计数侧剔除见 layers)
EXCLUDED_SLICES = ("北交所",)
# 主板 = 前缀不在以上切片内的其余 6 位代码 (60/00 等)

# V 面/T 面指数: 沪深300 (复用 mt market_gate 装载权威; 上证/创业板/科创50 读数
# pending —— 裸码 000001 与平安银行冲突, 指数族扩面须先定带后缀键口径, §6.2)
INDEX_SYM = "000300.SH"
INDEX_BARE = "000300"

# V 面三指数等权聚合 (SPEC §5.1, 2026-09-13 用户裁决 B 方案; 回标定 §5.4.7):
# 上证综指/创业板指/科创50 —— 三指数同日历 (A 股交易日), 尾对齐 = 同日对齐。
V_INDEX_SYMS = ("000001.SH", "399006.SZ", "000688.SH")
V_INDEX_BARES = ("000001", "399006", "000688")  # load_price_series 返回裸码键

# ---- 行业层温度计 (M2, §6.3; 分类权威 = 同花顺二级行业, §14-4 裁决) ----
# 成分通道 = QMT 板块 THY2* (同花顺二级行业; 实测 98 板块 / 5636 标的,
# ths_industry_summary 全部 90 个行业名 ⊆ THY2 名, 单次约 6s 取全)
THS_INDUSTRY_SECTOR_PREFIX = "THY2"
# 成分缓存 TTL (自然日): 板块成分季度级变更, 无需每日重取; xtdata 不可用时
# 回落陈旧缓存并标 stale (industry.load_industry_members)
INDUSTRY_MEMBERS_TTL_DAYS = 7
# 横截面热度维度 (全部「越大越热」; SPEC §6.3: 涨停家数/最高连板/净流入/涨跌幅/广度
# + 2026-09-12 接线补入 行业量能比/行业内 20 日新高新低差 —— SPEC §6.3 四类输入齐备)
INDUSTRY_HEAT_DIMS = (
    "limit_up_cnt",
    "max_board",
    "net_inflow_yi",
    "chg",
    "breadth",
    "vol_ratio",
    "nh_nl_diff",
)
# 横截面分位的最小行业样本数 (低于此该维不参与热度)
INDUSTRY_HEAT_MIN_POOL = 5
# 行业量能比的最小可用成员数 (Σ当日额 ÷ Σ同票同窗基线额; 低于此 → None, 小样本不下结论)
INDUSTRY_BREADTH_MIN_MEMBERS = 3
# 时序分位/z 最小基线样本 (交易日; 与 U4_MIN_HISTORY 60 同口径纪律)
INDUSTRY_MIN_BASELINE = 60
# 行业资金流序列回溯窗 (自然日; 覆盖 250 交易日基线)
INDUSTRY_FLOW_LOOKBACK_DAYS = 400
# 行业内晋级率最小样本 (D-1 行业内涨停家数 < 此值 → None, 小样本不下结论)
INDUSTRY_PROMOTION_MIN_SAMPLE = 3
# 热度排行/涨停榜落盘条数
INDUSTRY_TOP_N = 10

__all__ = [
    "R_E_COEFF",
    "R_T_COEFF",
    "R_T_UNKNOWN",
    "SIGMA_TARGET",
    "R_V_FLOOR_UNKNOWN",
    "R_BANDS",
    "R_UP_STEP_LIMIT",
    "UPGRADE_CONFIRM_DAYS",
    "MIN_RESIDENCE_DAYS",
    "T_STAGES",
    "B_STAGES",
    "F_STAGES",
    "V_STAGES",
    "RISK_VOTE",
    "U1_H_MIXED",
    "U1_H_CHAOTIC",
    "U2_Z_EPS",
    "U4_RARE_PCT",
    "U4_MIN_HISTORY",
    "CHAOS_A_DELTA",
    "CHAOS_D_R_EFF",
    "CHAOS_E_R_CAP",
    "COVERAGE_CHAOTIC_MAX",
    "COVERAGE_MIXED_MAX",
    "E_SCORE_BOUNDS",
    "E_BOUNDARY_PAIRS",
    "E_BOUNDARY_VALUES",
    "V_PCT_LOW",
    "V_PCT_HIGH",
    "U2_V_SIGMA_K",
    "V_MIN_SERIES",
    "V_MIN_SAMPLES",
    "V_PRICE_LOOKBACK_DAYS",
    "B_LIMIT_UP_EXPAND",
    "B_LIMIT_UP_CONTRACT",
    "B_BREAK_RATE_EXPAND",
    "B_BREAK_RATE_CONTRACT",
    "F_C4_INFLOW",
    "F_C4_OUTFLOW",
    "F_AMT_PCT_HIGH",
    "F_AMT_PCT_LOW",
    "F_AMT_MIN_BASELINE",
    "E_MAINLINE_CONC_LOW",
    "E_MAX_BOARD_LOW",
    "SCHEMA_VERSION",
    "MARKET_SLICES",
    "EXCLUDED_SLICES",
    "INDEX_SYM",
    "INDEX_BARE",
    "V_INDEX_SYMS",
    "V_INDEX_BARES",
    "THS_INDUSTRY_SECTOR_PREFIX",
    "INDUSTRY_MEMBERS_TTL_DAYS",
    "INDUSTRY_HEAT_DIMS",
    "INDUSTRY_BREADTH_MIN_MEMBERS",
    "INDUSTRY_HEAT_MIN_POOL",
    "INDUSTRY_MIN_BASELINE",
    "INDUSTRY_FLOW_LOOKBACK_DAYS",
    "INDUSTRY_PROMOTION_MIN_SAMPLE",
    "INDUSTRY_TOP_N",
]
