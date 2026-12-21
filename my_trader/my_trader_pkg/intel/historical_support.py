"""历史业务日重建的**支持度登记表**（缺口矩阵的唯一机读权威）。

为什么要有本模块：六泳道 + 支撑面（universe/thermometer/intensity）对「任意历史业务日
能否重建」的支持程度此前散落在 ``run_batch._HISTORICAL_DATE_REJECTED_BATCHES``、两个
专用入口 docstring、以及若干 `--date` 分支里；人读文档会漂移，审计无法机检。这里把
**49 个 intel 批**逐条登记成结构化事实，供编排器、测试与审计文档同源消费：

- ``support``：该批对历史日的支持档位（见 ``SUPPORT_*``）；
- ``reason_code``：机器可判定的原因码（被闸拒 / 有专用入口 / 仅回放 / 技术不可回溯…）；
- ``required_datasets``：重建该批需要的输入数据集（行情/财务/公告/涨停池/板块…）；
- ``entry``：真实入口提示（命令模板，``{day}`` 由调用方填业务日）；
- ``granted_by_ruling``：本次因用户裁决而新增的能力标注（审计追溯用）。

权威边界（本模块**只描述、不执行**）：

- 闸的既有语义仍在 ``run_batch._HISTORICAL_DATE_REJECTED_BATCHES``，本模块不解除它；
- 真正的入口在 ``intel.st/bc/ms.historical_backfill`` 与 ``intel.market_data.*``；
- 本模块不 import 任何泳道（保持 ``intel`` 根层中立），只做数据登记与查询。

数据可得性口径（用户 2026-11-19 裁定「信息采集能采集到的历史新闻信息全部可回放」）：
``DOCUMENT_SOURCES`` 逐源标注 L1/L2/L3 与回溯深度边界；L2 超窗必须记
``beyond_lookback``，**不得**包装成「源缺/不可重建」。
"""

from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass, field
from typing import Final

# ---------------------------------------------------------------------------
# 支持档位
# ---------------------------------------------------------------------------

#: ``run_batch --date`` 放行，且该路径本身就是历史回补/回算语义（无生产副作用）
SUPPORT_DATE_PASS: Final = "date_pass"
#: 有专用历史入口（显式 CLI，独立沙箱 + 收据 + purpose=backfill）
SUPPORT_DEDICATED_ENTRY: Final = "dedicated_entry"
#: 被 ``run_batch`` 历史闸拒收，须走专用入口或回补包
SUPPORT_GATED: Final = "run_batch_rejected"
#: 无任何历史路径，且本 PR 也未补（诚实登记的缺口）
SUPPORT_NO_PATH: Final = "no_path"
#: 实时语义/输入技术上不可回溯，**显式拒绝**并给原因码（不留静默不支持）
SUPPORT_NOT_RECONSTRUCTIBLE: Final = "not_reconstructible"
#: 采集批：不进池计算，历史日由 ``run_backfill`` 逐源回放替代
SUPPORT_REPLAY_ONLY: Final = "replay_only"

SUPPORT_LABELS: Final[dict[str, str]] = {
    SUPPORT_DATE_PASS: "已放行 --date",
    SUPPORT_DEDICATED_ENTRY: "专用历史入口",
    SUPPORT_GATED: "被历史闸拒收",
    SUPPORT_NO_PATH: "无历史路径",
    SUPPORT_NOT_RECONSTRUCTIBLE: "技术不可回溯（显式拒绝）",
    SUPPORT_REPLAY_ONLY: "仅可回放（非池批）",
}

#: 池重建相关性：决定该批是否出现在「该日池子最小批序列」里
RELEVANCE_REQUIRED: Final = "required"
RELEVANCE_SUPPORT: Final = "support"
RELEVANCE_REPORT_ONLY: Final = "report_only"
RELEVANCE_NONE: Final = "none"

# ---------------------------------------------------------------------------
# 输入数据集可得性
# ---------------------------------------------------------------------------

TIER_L1: Final = "L1"
TIER_L2: Final = "L2"
TIER_L3: Final = "L3"


@dataclass(frozen=True)
class DocumentSource:
    """信息采集源的历史可得性（用户 2026-11-19 裁定的接线权威）。"""

    source: str
    tier: str
    #: 回溯天数上限；``None`` = 无深度上限（按日寻址或区间重抓）
    lookback_days: int | None = None
    #: 按日寻址的下限（更早的日期取不到）；``None`` = 无已知下限
    floor: _dt.date | None = None
    note: str = ""

    def beyond_lookback(self, day: _dt.date, today: _dt.date) -> bool:
        """L2 深度窗口判据：只对 ``lookback_days`` 有界的源生效。"""
        if self.lookback_days is None:
            return False
        return (today - day).days > self.lookback_days

    def below_floor(self, day: _dt.date) -> bool:
        return self.floor is not None and day < self.floor


#: **默认可回放文档源**逐条可得性（与 ``intel.backfill._BACKFILL_FETCHERS`` 的文档源
#: 同源；数据面/重定向源与**显式专用重源**不进本表）。此处只登记级别与深度边界。
#: 新增文档回补源须两处同步 —— 回补接线在 backfill.py，可得性登记在本表。
#: ``irm_full`` 是显式专用重源 (全市场逐股实测约 3.7h/日), 只经
#: ``--backfill-source irm_full`` 单日调用, 不纳入默认可回放集, 防历史重建被拖成数日。
DOCUMENT_SOURCES: Final[tuple[DocumentSource, ...]] = (
    DocumentSource("cninfo", TIER_L1, note="公告全量按发布日回溯"),
    DocumentSource("cctv", TIER_L1, note="新闻联播按日寻址"),
    DocumentSource("restricted_release", TIER_L1, note="解禁按单日全市场"),
    DocumentSource("lhb", TIER_L1, note="龙虎榜按日重抓"),
    # 涨停池实测可达深度 ~21 自然日 (fetchers_phase2.ZT_POOL_REACH_DAYS);
    # 旧表误记 L1, 与注册表 L2 不一致, 2026-11-23 同步校正。
    DocumentSource("zt_pool", TIER_L2, lookback_days=21, note="涨停池实测约 21 天, 超窗拒绝"),
    DocumentSource("forecast", TIER_L1, note="业绩预告按日区间重抓"),
    DocumentSource("block_trade", TIER_L1, note="大宗交易按日"),
    DocumentSource("margin", TIER_L1, note="两融余额按日"),
    DocumentSource("cninfo_rating", TIER_L1, note="评级按发布日期"),
    DocumentSource("margin_detail", TIER_L1, note="两融明细按交易日"),
    DocumentSource("fund_hold", TIER_L1, note="基金持仓按报告期逐期"),
    DocumentSource("gdhs", TIER_L1, note="股东户数按报告期逐期"),
    DocumentSource("jgdy", TIER_L1, note="机构调研按接待日期窗口重抓"),
    DocumentSource("jgdy_detail", TIER_L1, note="调研明细按接待日期窗口重抓"),
    DocumentSource(
        "stcn_news", TIER_L1, floor=_dt.date(2008, 5, 1), note="证券时报电子报下限≈2008-05"
    ),
    DocumentSource(
        "zqrb_news", TIER_L1, floor=_dt.date(2020, 1, 2), note="证券日报电子报下限 2020-01-02"
    ),
    DocumentSource(
        "em_724_l1",
        TIER_L1,
        floor=_dt.date(2018, 1, 1),
        note="东财 7×24 按业务日直跳, 2018 起可寻址 (2018 稀疏)",
    ),
    # 金十实测 ≈4 天 (fetchers_jin10.REACH_DAYS), 旧表 20 天偏高。
    DocumentSource("jin10", TIER_L2, lookback_days=4, note="金十翻页实测约 4 天"),
    DocumentSource("ths_flash", TIER_L2, lookback_days=30, note="同花顺快讯翻页约 30 天"),
    DocumentSource("cs_news", TIER_L2, lookback_days=52, note="中证报滚动窗口≈52 自然日"),
    DocumentSource("irm", TIER_L2, note="互动易按公司回溯，深度不稳"),
    DocumentSource("research", TIER_L2, note="东财研报 beginTime/endTime 区间, 受分页上限"),
    DocumentSource("wscn", TIER_L2, lookback_days=165, note="华尔街见闻 cursor 约 165 天"),
    DocumentSource("cctv_roll", TIER_L2, lookback_days=4, note="央视网滚动流分页实测约 4 天"),
    DocumentSource("gov_ncac", TIER_L2, lookback_days=30, note="政务站点近窗重扫 30 天"),
    DocumentSource("gov_central", TIER_L2, lookback_days=30, note="政务站点近窗重扫 30 天"),
    DocumentSource("gov_ndrc", TIER_L2, lookback_days=30, note="政务站点近窗重扫 30 天"),
    DocumentSource("gov_mof", TIER_L2, lookback_days=30, note="政务站点近窗重扫 30 天"),
    DocumentSource("etf_share", TIER_L2, note="沪按日可回溯 / 深仅当日"),
)

#: L1 源（全量可回溯）——日重建默认全跑
L1_SOURCES: Final[tuple[str, ...]] = tuple(s.source for s in DOCUMENT_SOURCES if s.tier == TIER_L1)
#: L2 源（部分可回溯）——超窗记 ``beyond_lookback``，不记「源缺」
L2_SOURCES: Final[tuple[str, ...]] = tuple(s.source for s in DOCUMENT_SOURCES if s.tier == TIER_L2)

SOURCE_BY_ID: Final[dict[str, DocumentSource]] = {s.source: s for s in DOCUMENT_SOURCES}


# ---------------------------------------------------------------------------
# 批级支持度
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class BatchSupport:
    batch: str
    lane: str
    support: str
    reason_code: str
    required_datasets: tuple[str, ...] = ()
    relevance: str = RELEVANCE_NONE
    entry: str = ""
    note: str = ""
    granted_by_ruling: str = ""

    @property
    def historical(self) -> bool:
        return self.support in (
            SUPPORT_DATE_PASS,
            SUPPORT_DEDICATED_ENTRY,
            SUPPORT_GATED,
            SUPPORT_REPLAY_ONLY,
        )


_RULING: Final = "2026-11-19 用户裁决（回测需要，全部泳道允许历史重建）"

#: **50 批全量登记**（顺序 = ``run_batch._BATCHES``，st_backfill 为手工/研究批）。
BATCH_SUPPORT: Final[tuple[BatchSupport, ...]] = (
    # ---- 采集类：历史日由 run_backfill 逐源回放替代，不直接 --date ----
    BatchSupport(
        "afterclose",
        "collection",
        SUPPORT_REPLAY_ONLY,
        "replay_via_backfill_sources",
        ("公告", "新闻", "政策"),
        RELEVANCE_SUPPORT,
        note="盘后公告/纪要/政策主批；历史日按 DOCUMENT_SOURCES 逐源回放",
    ),
    BatchSupport(
        "overnight",
        "collection",
        SUPPORT_NOT_RECONSTRUCTIBLE,
        "phase2_stub_only",
        note="Phase 2 桩，仅写心跳，无产物",
    ),
    BatchSupport(
        "preopen",
        "collection",
        SUPPORT_REPLAY_ONLY,
        "replay_via_backfill_sources",
        ("央媒", "快讯", "公告"),
        RELEVANCE_SUPPORT,
        note="盘前补采；历史日按源回放",
    ),
    BatchSupport(
        "gate0910",
        "support",
        SUPPORT_REPLAY_ONLY,
        "live_only_gate_replay_not_restored",
        ("盘前公告", "候选集"),
        RELEVANCE_NONE,
        note="09:10 只减不增安全闸，作用于当日候选集；历史日无候选集快照，不重放",
    ),
    BatchSupport(
        "preopen_pool_refresh",
        "support",
        SUPPORT_REPLAY_ONLY,
        "live_only_preopen_refresh_not_replayed",
        ("池产物", "交易日历"),
        RELEVANCE_NONE,
        note="盘前池刷新批（#11853）：只作用于当日盘前窗口，历史日池产物由各池自身批回放",
    ),
    BatchSupport(
        "preauction",
        "collection",
        SUPPORT_REPLAY_ONLY,
        "replay_l2_bounded",
        ("金十快讯",),
        RELEVANCE_SUPPORT,
        note="金十滚动流 L2≈20 天，超窗记 beyond_lookback",
    ),
    BatchSupport(
        "reconcile", "support", SUPPORT_DATE_PASS, "report_only", note="对账报告，非池产物"
    ),
    BatchSupport("attribution_reconcile", "support", SUPPORT_DATE_PASS, "report_only"),
    BatchSupport("validate", "support", SUPPORT_DATE_PASS, "report_only"),
    BatchSupport("calibrate", "support", SUPPORT_DATE_PASS, "report_only"),
    BatchSupport(
        "intensity",
        "intensity",
        SUPPORT_DATE_PASS,
        "direct_date_backfill_semantics",
        ("THS 板块汇总", "chain_map", "题材成员"),
        RELEVANCE_SUPPORT,
        "python -m my_trader_pkg.intel.run_batch --batch intensity --date {day}",
        note="显式过去日 = 回补语义，不受当日就绪闸约束（2026-09-29 盲审 B1-2）",
    ),
    BatchSupport("weekly_validate", "support", SUPPORT_DATE_PASS, "report_only"),
    BatchSupport(
        "irm_full",
        "collection",
        SUPPORT_REPLAY_ONLY,
        "replay_l2_bounded",
        ("互动易",),
        RELEVANCE_SUPPORT,
        note="irm L2，深度不稳，超窗如实标注",
    ),
    BatchSupport(
        "universe",
        "universe",
        SUPPORT_GATED,
        "historical_date_without_backfill_input",
        ("日线", "日历", "板块成员", "证券主数据", "财务"),
        RELEVANCE_REQUIRED,
        "python -m my_trader_pkg.intel.market_data.historical_backfill --date {day} 后以 "
        "--market-input <封存包> --market-input-sha256 <sha> --date {day} 运行",
        note="普通 --date 会把历史日当 INSERT OR REPLACE 写生产规范快照；只认 purpose=backfill 封存包",
    ),
    BatchSupport(
        "thermometer",
        "thermometer",
        SUPPORT_DATE_PASS,
        "direct_date_calibration_replay",
        ("指数日线", "全市场日线", "涨跌停统计"),
        RELEVANCE_SUPPORT,
        "python -m my_trader_pkg.intel.run_batch --batch thermometer --date {day}",
        note="--date 历史日 = 标定回算模式（末根≥目标日 + C4 诚实缺席）",
    ),
    BatchSupport("cohort", "support", SUPPORT_DATE_PASS, "report_only", ("pool_admission_log",)),
    BatchSupport("layer_validate", "support", SUPPORT_DATE_PASS, "report_only"),
    BatchSupport(
        "pool_series",
        "support",
        SUPPORT_NO_PATH,
        "consumes_canonical_pool_files_only",
        ("各泳道规范池文件",),
        RELEVANCE_NONE,
        note="只读规范当日池文件重排；回补产物是 *.historical.json，不进入本批输入",
    ),
    BatchSupport("promotion_feed", "support", SUPPORT_DATE_PASS, "report_only"),
    BatchSupport("census", "support", SUPPORT_DATE_PASS, "report_only"),
    # ---- lt 长线 ----
    BatchSupport(
        "lt_scan",
        "lt",
        SUPPORT_DEDICATED_ENTRY,
        "historical_rebuild_backfill_pack_lane",
        ("行情", "财务", "板块成员", "可投域快照"),
        RELEVANCE_REQUIRED,
        "python -m my_trader_pkg.intel.historical_rebuild --pools lt --date {day} "
        "--market-input-pack <backfill pack>",
        note="登记进 BACKFILL_LANES 并只收 pack_kind=historical_day 的 purpose=backfill 包；"
        "run_batch --date 未被闸拒，但写生产规范池文件 ⇒ 历史重建只经编排器沙箱",
        granted_by_ruling=_RULING,
    ),
    BatchSupport(
        "lt_sector",
        "lt",
        SUPPORT_NO_PATH,
        "hist_entry_missing",
        ("季度种子", "题材面"),
        RELEVANCE_REPORT_ONLY,
    ),
    BatchSupport("lt_review", "lt", SUPPORT_DATE_PASS, "report_only", ("lt 假设", "公告", "财务")),
    BatchSupport("lt_core", "lt", SUPPORT_DATE_PASS, "report_only", ("lt 评分",)),
    BatchSupport("lt_validate", "lt", SUPPORT_DATE_PASS, "report_only", ("历史行情", "池留痕")),
    BatchSupport(
        "lt_promote",
        "lt",
        SUPPORT_NO_PATH,
        "needs_human_double_sign",
        note="月度晋级含双签，不属机械重建",
    ),
    # ---- mt 中线 ----
    BatchSupport(
        "mt_scan",
        "mt",
        SUPPORT_DEDICATED_ENTRY,
        "historical_rebuild_backfill_pack_lane",
        ("行情", "财务", "龙虎榜", "可投域快照"),
        RELEVANCE_REQUIRED,
        "python -m my_trader_pkg.intel.historical_rebuild --pools mt --date {day} "
        "--market-input-pack <backfill pack>",
        note="同 lt_scan：登记车道 + pack_kind=historical_day 守卫，历史重建走编排器沙箱",
        granted_by_ruling=_RULING,
    ),
    BatchSupport(
        "mt_catalyst",
        "mt",
        SUPPORT_NO_PATH,
        "hist_entry_missing",
        ("催化剂事件", "公告"),
        RELEVANCE_SUPPORT,
    ),
    BatchSupport("mt_review", "mt", SUPPORT_DATE_PASS, "report_only"),
    BatchSupport(
        "mt_core",
        "mt",
        SUPPORT_GATED,
        "historical_date_writes_current_segment",
        note="2026-12-07 长中线池专项审计 B-01：--date 历史重跑会按历史日改写当前核心段"
        "（成员 as_of 与当前段混用，实测可写出「退出早于入池」）；无专用 mt_core 回补入口，"
        "run_batch 已 fail-closed 拒收，补专用沙箱后放行",
    ),
    BatchSupport("mt_validate", "mt", SUPPORT_DATE_PASS, "report_only"),
    # ---- 月度评审（只出证据，人裁决）----
    BatchSupport("st_monthly_review", "st", SUPPORT_DATE_PASS, "report_only"),
    BatchSupport("ms_monthly_review", "ms", SUPPORT_DATE_PASS, "report_only"),
    BatchSupport("bc_monthly_review", "bc", SUPPORT_DATE_PASS, "report_only"),
    # ---- ms 中短线 ----
    BatchSupport(
        "ms_scan",
        "ms",
        SUPPORT_GATED,
        "historical_date_guard_to_entry",
        ("可投域快照", "全市场日线", "涨停/连板序列", "情绪环境"),
        RELEVANCE_REQUIRED,
        "python -m my_trader_pkg.intel.ms.historical_backfill --state-root <状态根> "
        "--data-dir <data/intel> --date {day} --purpose backfill --operator <署名> --reason <原因>",
        note="本次按用户裁决新增专用入口（与 st/bc 同构）",
        granted_by_ruling=_RULING,
    ),
    BatchSupport(
        "ms_trend",
        "ms",
        SUPPORT_NO_PATH,
        "hist_entry_missing",
        ("ms 序列", "行情"),
        RELEVANCE_REPORT_ONLY,
    ),
    BatchSupport("ms_review", "ms", SUPPORT_DATE_PASS, "report_only"),
    BatchSupport("ms_validate", "ms", SUPPORT_DATE_PASS, "report_only"),
    # ---- st 短线 ----
    BatchSupport(
        "st_scan",
        "st",
        SUPPORT_GATED,
        "historical_date_guard_to_entry",
        ("可投域快照", "全市场日线", "板块成员", "指数日线", "涨停池", "温度计"),
        RELEVANCE_REQUIRED,
        "python -m my_trader_pkg.intel.st.historical_backfill --state-root <状态根> "
        "--data-dir <data/intel> --date {day} --operator <署名> --reason <原因>",
    ),
    BatchSupport("st_review", "st", SUPPORT_DATE_PASS, "report_only"),
    BatchSupport(
        "st_core",
        "st",
        SUPPORT_GATED,
        "historical_date_guard_entry_scope_scan_only",
        ("st_env(≤D-1)", "st.scan 产物"),
        RELEVANCE_REPORT_ONLY,
        "python -m my_trader_pkg.intel.st.historical_backfill ...",
        note="专用入口只重建 st.scan；st_core 是次日盘前作战清单，依赖 D 盘后 st_env，不在同日重建范围",
    ),
    BatchSupport("st_validate", "st", SUPPORT_DATE_PASS, "report_only"),
    BatchSupport(
        "st_backfill",
        "st",
        SUPPORT_GATED,
        "historical_date_guard_to_entry",
        ("st_env 历史", "日线"),
        RELEVANCE_NONE,
        "python -m my_trader_pkg.intel.st.historical_backfill ...",
        note="手工/研究周期档回放，不注册调度",
    ),
    # ---- bc 冰川 ----
    BatchSupport(
        "bc_scan",
        "bc",
        SUPPORT_GATED,
        "historical_date_guard_to_entry",
        ("可投域快照", "全市场日线", "公告(巨潮)", "板块成员", "指数日线"),
        RELEVANCE_REQUIRED,
        "python -m my_trader_pkg.intel.bc.historical_backfill --state-root <状态根> "
        "--data-dir <data/intel> --date {day}",
    ),
    BatchSupport("bc_validate", "bc", SUPPORT_DATE_PASS, "report_only"),
    BatchSupport(
        "bc_review",
        "bc",
        SUPPORT_GATED,
        "historical_date_guard_entry_scope_scan_only",
        ("bc 候选", "次日行情"),
        RELEVANCE_REPORT_ONLY,
        note="盘前复核读昨日 bc 产物，不产同日池快照",
    ),
    # 研究观察批（SPEC 20261130 §8.8）：只处理当前业务日并写 bc.watch/准入账本，不产
    # bc.primary；历史 --date 被闸拒收，bc 既有历史入口仅覆盖 bc.scan。2026-12-01 裁决
    # 只允许「仅上一交易日 + --reason + 先写收据」的受控迟到补跑，不构成历史重建路径。
    BatchSupport(
        "bc_research",
        "bc",
        SUPPORT_GATED,
        "historical_date_guard_entry_scope_scan_only",
        ("bc 候选", "bc 因子", "bc 环境", "全市场日线"),
        RELEVANCE_REPORT_ONLY,
        note="研究批只处理当前业务日；历史补跑仅 --late-catchup --reason 且限上一交易日",
    ),
    # ---- 市场状态 / 行情底座 ----
    BatchSupport(
        "market_state",
        "support",
        SUPPORT_NOT_RECONSTRUCTIBLE,
        "intraday_realtime_faces_unrecoverable",
        ("盘中五面", "R", "混沌测度", "情绪"),
        RELEVANCE_NONE,
        note="五面含盘中实时测度（分时熵/资金流），收盘后不可回溯；只影响影子注记，不入六泳道池",
    ),
    BatchSupport(
        "market_data_sync",
        "support",
        SUPPORT_NOT_RECONSTRUCTIBLE,
        "incremental_download_watermark",
        ("xtdata 1d/1m",),
        RELEVANCE_NONE,
        note="增量下载批，历史缺口走 scripts/backfill_intel_market_data.py（不进本编排）",
    ),
    BatchSupport(
        "gov_watch",
        "collection",
        SUPPORT_REPLAY_ONLY,
        "replay_via_cctv",
        ("政务通稿",),
        RELEVANCE_SUPPORT,
    ),
)

BATCH_BY_ID: Final[dict[str, BatchSupport]] = {b.batch: b for b in BATCH_SUPPORT}


# ---------------------------------------------------------------------------
# 池级最小批序列
# ---------------------------------------------------------------------------

#: 八个池/支撑面的**依赖顺序**（先支撑面，再各泳道）。顺序即编排执行顺序。
POOL_ORDER: Final[tuple[str, ...]] = (
    "universe",
    "thermometer",
    "intensity",
    "lt",
    "mt",
    "ms",
    "st",
    "bc",
)

#: 池 → 该日重建的最小批序列（含子批；``required_for_pool`` 标记是否为产出该池的必需步）
POOL_PLANS: Final[dict[str, tuple[str, ...]]] = {
    "universe": ("universe",),
    "thermometer": ("thermometer",),
    "intensity": ("intensity",),
    "lt": ("lt_scan",),
    "mt": ("mt_scan",),
    "ms": ("ms_scan",),
    "st": ("st_scan",),
    "bc": ("bc_scan",),
}

#: 每触达池后追加的「报告类子批」（只读、可跳过；不进池产物链）
POOL_REPORT_STEPS: Final[dict[str, tuple[str, ...]]] = {
    "lt": ("lt_validate",),
    "mt": ("mt_validate",),
    "ms": ("ms_validate",),
    "st": ("st_validate",),
    "bc": ("bc_validate",),
}


def pool_of(batch: str) -> str:
    """批 → 所属池/支撑面（未登记批返回 ``"support"``）。"""
    item = BATCH_BY_ID.get(batch)
    return item.lane if item is not None else "support"


def support_rows() -> list[dict[str, object]]:
    """缺口矩阵行（供审计文档与测试同源复算；不写死日期）。"""
    rows: list[dict[str, object]] = []
    for item in BATCH_SUPPORT:
        rows.append(
            {
                "batch": item.batch,
                "lane": item.lane,
                "support": item.support,
                "support_label": SUPPORT_LABELS[item.support],
                "reason_code": item.reason_code,
                "required_datasets": list(item.required_datasets),
                "entry": item.entry,
                "note": item.note,
                "granted_by_ruling": item.granted_by_ruling,
                "relevance": item.relevance,
            }
        )
    return rows


def document_availability(day: _dt.date, today: _dt.date) -> list[dict[str, object]]:
    """某业务日的文档源可得性（L2 超窗 → ``beyond_lookback``；低日下界 → ``below_floor``）。"""
    rows: list[dict[str, object]] = []
    for src in DOCUMENT_SOURCES:
        if src.below_floor(day):
            status = "below_floor"
        elif src.beyond_lookback(day, today):
            status = "beyond_lookback"
        elif src.tier == TIER_L3:
            status = "not_replayable"
        else:
            status = "available"
        rows.append(
            {
                "source": src.source,
                "tier": src.tier,
                "status": status,
                "lookback_days": src.lookback_days,
                "floor": src.floor.isoformat() if src.floor else None,
                "note": src.note,
            }
        )
    return rows


def missing_batches() -> tuple[str, ...]:
    """``run_batch._BATCHES`` 中未被本表登记的批（完整性钉子用；应为空）。"""
    from my_trader_pkg.intel.run_batch import _BATCHES

    return tuple(batch for batch in _BATCHES if batch not in BATCH_BY_ID)


__all__ = [
    "BATCH_BY_ID",
    "BATCH_SUPPORT",
    "BatchSupport",
    "DOCUMENT_SOURCES",
    "DocumentSource",
    "L1_SOURCES",
    "L2_SOURCES",
    "POOL_ORDER",
    "POOL_PLANS",
    "POOL_REPORT_STEPS",
    "RELEVANCE_NONE",
    "RELEVANCE_REPORT_ONLY",
    "RELEVANCE_REQUIRED",
    "RELEVANCE_SUPPORT",
    "SOURCE_BY_ID",
    "SUPPORT_DATE_PASS",
    "SUPPORT_DEDICATED_ENTRY",
    "SUPPORT_GATED",
    "SUPPORT_LABELS",
    "SUPPORT_NO_PATH",
    "SUPPORT_NOT_RECONSTRUCTIBLE",
    "SUPPORT_REPLAY_ONLY",
    "TIER_L1",
    "TIER_L2",
    "TIER_L3",
    "document_availability",
    "missing_batches",
    "pool_of",
    "support_rows",
]
