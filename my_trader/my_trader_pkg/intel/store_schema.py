"""intel 存储 SQLite DDL 单一权威源 — `_SCHEMA` 常量与 `ensure_schema`.
`_SCHEMA` 为纯 DDL (多表 CREATE + INDEX); `ensure_schema` 只做幂等 executescript (只增表不改既有表). 本模块零依赖壳, 外部禁止直连, 唯一消费入口是 `my_trader_pkg.intel.store` 薄壳.
"""

from __future__ import annotations

import sqlite3


_SCHEMA = """
CREATE TABLE IF NOT EXISTS watermarks (
    source TEXT PRIMARY KEY,
    last_date TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS documents (
    doc_id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    url TEXT NOT NULL,
    title TEXT NOT NULL,
    content TEXT NOT NULL DEFAULT '',
    publish_date TEXT NOT NULL,
    symbols TEXT NOT NULL DEFAULT '[]',
    event_kind TEXT,
    direction TEXT,
    cluster_id TEXT,  -- 语义簇 (1C-⑥; 旧库经 _migrate 补列)
    ingested_at TEXT NOT NULL,
    -- 采集 SPEC C2: 源注册表收口 (旧库经 _migrate 补列)
    source_id TEXT NOT NULL DEFAULT '',    -- 注册表 source_id (受控枚举)
    doc_type TEXT NOT NULL DEFAULT '',     -- 受控枚举 (announcement/.../flash)
    authority REAL NOT NULL DEFAULT 0.5,   -- 来源权威度 (注册表权威表单实现)
    published_at TEXT NOT NULL DEFAULT '', -- 原文发布时间 (PIT; 缺省回退 publish_date)
    extra_json TEXT NOT NULL DEFAULT '{}'  -- 注册表 extra_fields 白名单业务字段
);
CREATE TABLE IF NOT EXISTS source_health (
    biz_date   TEXT NOT NULL,
    source_id  TEXT NOT NULL,
    run_kind   TEXT NOT NULL,  -- afterclose/preopen/preauction/live/backfill...
    ok         INTEGER NOT NULL,
    latency_ms INTEGER,
    n_rows     INTEGER,
    watermark  TEXT NOT NULL DEFAULT '',
    note       TEXT NOT NULL DEFAULT '',
    -- 2026-10-05 六缺口⑤(a): 「零行成功」独立承载面。不占用 note —— note 有既有契约
    -- 「真值 ⟺ 失败」(tests/test_intel_data_linkage.py:103, 来源 #6486)。本列让「ok=1 且 0 行」
    -- 可被 SQL 直筛, 语义为: 1 = 本轮执行成功但零行 (源可能停更/页面改版/窗口无新数据)。
    silent_empty INTEGER NOT NULL DEFAULT 0,
    caliber    TEXT NOT NULL DEFAULT '',  -- 2026-11-20: 金额口径留痕 (turnover/net_buy_amount; '' = 无口径概念)
    PRIMARY KEY (biz_date, source_id, run_kind)
);
-- 源降级状态机 (采集 SPEC §11.2 黄红牌): 连续失败日评估写入,
-- 生产批读取跳过该源; 复位经 --reset-source 人工确认 (审计留痕).
CREATE TABLE IF NOT EXISTS source_status (
    source_id  TEXT PRIMARY KEY,
    status     TEXT NOT NULL DEFAULT 'active',  -- active/degraded
    since      TEXT NOT NULL DEFAULT '',        -- 状态进入日期
    reason     TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL DEFAULT ''
);
-- 覆盖空洞**独立承载面** (2026-10-06 普查 C-②): gap_probe 的「信息时段 publish 空洞」
-- 此前记在 source_health (run_kind='gap', ok=0) —— 与真故障同面且无处置路径
-- (生产实测 62/62 全 ok=0 = 100% 假失败面; source_status 恒 0 行 ⇒ 空洞不可收敛)。
-- 现由本表承载: 空洞可查 (coverage_gap_sources) / 可告警 (gap_probe 打 WARNING,
-- 带 coverage_gap 标记), 但**不进入** source_health 的 ok / 达标率 / 红黄牌任何一面
-- (真故障面仍是 fetcher 的 record_source_health, 一字不动)。
-- 每 (biz_date, source_id) 一行 = 该日最后一次探测结果; 无洞亦留痕 gap_count=0 ⇒
-- 「查不到行」只表示**没探过**, 不再与「探过且无洞」混淆。历史 source_health 的
-- gap 行原样保留 (不迁移不删除): 排除是聚合口径选择, 不是抹掉留痕。
CREATE TABLE IF NOT EXISTS coverage_gap_probes (
    biz_date  TEXT NOT NULL,
    source_id TEXT NOT NULL,
    probed_at TEXT NOT NULL DEFAULT '',  -- 探测时刻 (CN 时区 ISO 秒级)
    gap_count INTEGER NOT NULL DEFAULT 0,  -- 信息时段内超阈空洞数 (0 = 探过无洞)
    gaps_note TEXT NOT NULL DEFAULT '',  -- 'gaps:<明细>' 与/或 'note:<不可判定原因>' (截断 500)
    PRIMARY KEY (biz_date, source_id)
);
CREATE TABLE IF NOT EXISTS clusters (
    cluster_id TEXT PRIMARY KEY,
    centroid_json TEXT NOT NULL,
    doc_count INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS reconcile_results (
    biz_date TEXT NOT NULL,
    code TEXT NOT NULL,
    pct_chg REAL NOT NULL,
    hit INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (biz_date, code)
);
CREATE TABLE IF NOT EXISTS s_level_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    url TEXT NOT NULL UNIQUE,
    code TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL,
    direction TEXT NOT NULL DEFAULT '利好'
);
CREATE TABLE IF NOT EXISTS events (
    event_key TEXT PRIMARY KEY,
    code TEXT NOT NULL,
    theme_id TEXT,
    doc_ids TEXT NOT NULL DEFAULT '[]',
    verdict_json TEXT NOT NULL DEFAULT '{}',
    authority REAL NOT NULL DEFAULT 0.5,  -- 构成文档权威度最大值 (采集 SPEC §13.1)
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    last_doc_date TEXT NOT NULL DEFAULT '',  -- 最近一次新证据日期 (SPEC 20260907 A1 首证判定)
    recent_fps TEXT NOT NULL DEFAULT '[]'  -- 最近 3 条 {d,fp} (B1 同题 3 日免计; 旧库经 _migrate 补列)
);
CREATE TABLE IF NOT EXISTS pool_entries (
    event_key TEXT PRIMARY KEY,
    code TEXT NOT NULL,
    name TEXT NOT NULL DEFAULT '',
    theme_id TEXT,
    pool_tag TEXT NOT NULL DEFAULT '未分池',
    relevance TEXT NOT NULL DEFAULT '主体',
    business_pct REAL,
    reason_summary TEXT NOT NULL DEFAULT '',
    source_url TEXT NOT NULL DEFAULT '',
    four_q_json TEXT NOT NULL DEFAULT '{}',
    composite REAL NOT NULL DEFAULT 0.0,
    event_grade TEXT NOT NULL DEFAULT 'C',
    freshness REAL NOT NULL DEFAULT 1.0,
    source_count INTEGER NOT NULL DEFAULT 1,
    needs_review INTEGER NOT NULL DEFAULT 0,
    entered_at TEXT NOT NULL,
    last_renewed_at TEXT NOT NULL,
    exited_at TEXT,
    exit_reason TEXT,
    falsifier TEXT,  -- v4 证伪条件 (1C-⑦ L3 抽取写入; 旧库经 _migrate 补列)
    magnitude TEXT NOT NULL DEFAULT '公司级'  -- 事件涉及面 (公司级/行业级/国家级; 旧库经 _migrate 补列)
);
CREATE TABLE IF NOT EXISTS pool_snapshots (
    snapshot_date TEXT NOT NULL,
    event_key TEXT NOT NULL,
    as_of TEXT NOT NULL DEFAULT '15:45',  -- 生成批次生效时刻 (07:30/09:15/15:45, PIT)
    payload_json TEXT NOT NULL,
    PRIMARY KEY (snapshot_date, event_key, as_of)
);
-- 整个时段的封存凭据；空集合也有凭据，旧集合只记未验证历史。
CREATE TABLE IF NOT EXISTS snapshot_seals (
    kind TEXT NOT NULL CHECK(kind IN ('pool','watch')),
    biz_date TEXT NOT NULL,
    as_of TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    payload_hash TEXT NOT NULL,
    provenance TEXT NOT NULL CHECK(provenance IN ('sealed','legacy_unverified')),
    state TEXT NOT NULL CHECK(state IN ('pending','sealed','quarantined')),
    created_at TEXT NOT NULL,
    file_name TEXT NOT NULL DEFAULT '',
    snapshot_id TEXT NOT NULL UNIQUE,
    PRIMARY KEY(kind,biz_date,as_of)
);
CREATE TABLE IF NOT EXISTS snapshot_seal_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    biz_date TEXT NOT NULL,
    as_of TEXT NOT NULL,
    status TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS snapshot_schema_migrations (
    migration_id TEXT PRIMARY KEY,
    completed_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS cost_ledger (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    model TEXT NOT NULL,
    tier TEXT NOT NULL,
    cluster_id TEXT NOT NULL DEFAULT '',
    prompt_tokens INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    latency_ms INTEGER NOT NULL DEFAULT 0,
    exit_code TEXT NOT NULL DEFAULT 'ok'
);
CREATE TABLE IF NOT EXISTS llm_cache (
    cache_key TEXT PRIMARY KEY,
    verdict_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
-- THS 分类采集 (v11 §2.6 落地, 2026-08-19): 概念列表周更全量 REPLACE,
-- 概念/行业汇总按 (日期,名称) 幂等 upsert (盘后批增量).
CREATE TABLE IF NOT EXISTS ths_concept_list (
    code TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ths_concept_summary (
    d TEXT NOT NULL,
    name TEXT NOT NULL,
    driver_event TEXT NOT NULL DEFAULT '',
    leader TEXT NOT NULL DEFAULT '',
    member_count INTEGER,
    PRIMARY KEY (d, name)
);
CREATE TABLE IF NOT EXISTS ths_industry_summary (
    d TEXT NOT NULL,
    board TEXT NOT NULL,
    chg REAL,
    net_inflow REAL,
    up_count INTEGER,
    down_count INTEGER,
    leader TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (d, board)
);
-- 同花顺数据中心资金流双通道备源 (2026-09-05 双源裁决): 行情端 (ths_fetch,
-- q.10jqka.com.cn) DNS 抖动/反爬时由本表 (data.10jqka.com.cn) 填缺;
-- 板块口径同为同花顺分类, kind ∈ {industry, concept}, 仅当日截面无历史。
CREATE TABLE IF NOT EXISTS ths_flow_summary (
    d          TEXT NOT NULL,
    kind       TEXT NOT NULL CHECK(kind IN ('industry', 'concept')),
    board      TEXT NOT NULL,
    chg        REAL,
    net_inflow REAL,
    PRIMARY KEY (d, kind, board)
);
-- 题材库 SQLite 权威 (SPEC 2026-08-24 G1): 题材本体从 chain_map JSON 一步迁移至此,
-- 无过渡期无兼容层 —— themes/theme_members/theme_aliases/theme_relations/
-- theme_intensity/theme_audit/theme_meta 是题材库唯一权威落点.
CREATE TABLE IF NOT EXISTS themes (
    theme_id       TEXT PRIMARY KEY,
    name           TEXT NOT NULL,
    name_en        TEXT NOT NULL DEFAULT '',
    category       TEXT NOT NULL DEFAULT '常驻',   -- 常驻/周期/事件/复合
    tier           TEXT NOT NULL DEFAULT 'B',      -- 库内重要性 S/A/B/C (库属性, 非行情分级)
    status         TEXT NOT NULL DEFAULT 'active', -- candidate/observed/active/dormant/archived
    status_since   TEXT NOT NULL,
    status_reason  TEXT NOT NULL DEFAULT '',
    keywords       TEXT NOT NULL DEFAULT '[]',
    description    TEXT NOT NULL DEFAULT '',
    intensity      REAL NOT NULL DEFAULT 0.0,      -- 最新综合强度 (theme_intensity 冗余)
    intensity_date TEXT NOT NULL DEFAULT '',
    version        INTEGER NOT NULL DEFAULT 1,
    source         TEXT NOT NULL DEFAULT '',
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS theme_members (
    theme_id      TEXT NOT NULL,
    code          TEXT NOT NULL,                   -- 6 位裸码 (2026-09-16 数据审计 F-1 归一; 旧「zygc 带后缀」契约与生产 95% 裸码存量长期背离, 09-13 二轮审计登记 T-OBSERVE 未裁决, 本轮按库面多数+消费端归一权威务实统一)
    name          TEXT NOT NULL DEFAULT '',
    segment       TEXT NOT NULL DEFAULT '',
    chain_role    TEXT NOT NULL DEFAULT '',
    relevance     TEXT NOT NULL DEFAULT '主要',    -- 核心/主要/沾边
    business_pct  REAL,                            -- zygc 主营占比实证
    weight        REAL NOT NULL DEFAULT 0.0,       -- 受益权重 (未归一 raw)
    elasticity    REAL,                            -- 弹性 β (指标层回填)
    liquidity     REAL,                            -- 20d 日均成交额 (亿元)
    verified      INTEGER NOT NULL DEFAULT 0,
    verified_at   TEXT,
    evidence      TEXT NOT NULL DEFAULT '[]',
    status        TEXT NOT NULL DEFAULT 'active',  -- active/removed
    added_at      TEXT NOT NULL,
    removed_at    TEXT,
    updated_at    TEXT NOT NULL,
    PRIMARY KEY (theme_id, code)
);
CREATE INDEX IF NOT EXISTS idx_theme_members_code ON theme_members(code);
CREATE TABLE IF NOT EXISTS theme_aliases (
    alias      TEXT PRIMARY KEY,
    theme_id   TEXT NOT NULL,
    source     TEXT NOT NULL,                      -- ths/em/manual/batchN
    exact      INTEGER NOT NULL DEFAULT 0,         -- 1=严格同义; 0=部分相关
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_theme_aliases_theme ON theme_aliases(theme_id);
CREATE TABLE IF NOT EXISTS theme_relations (
    left_theme  TEXT NOT NULL,
    right_theme TEXT NOT NULL,
    kind        TEXT NOT NULL,                     -- upstream/downstream/overlap/cluster-of
    weight      REAL NOT NULL DEFAULT 1.0,
    note        TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (left_theme, right_theme, kind)
);
CREATE TABLE IF NOT EXISTS theme_intensity (
    date        TEXT NOT NULL,                     -- 归属交易日 YYYY-MM-DD
    theme_id    TEXT NOT NULL,
    heat        REAL NOT NULL DEFAULT 0,
    fund_flow   REAL NOT NULL DEFAULT 0,
    trend       REAL NOT NULL DEFAULT 0,
    purity      REAL NOT NULL DEFAULT 0,
    composite   REAL NOT NULL DEFAULT 0,
    grade       TEXT NOT NULL DEFAULT 'C',         -- 当日行情分级 S/A/B/C
    meta        TEXT NOT NULL DEFAULT '{}',
    snapshot_at TEXT NOT NULL,                     -- 生成时间 (PIT 审计)
    PRIMARY KEY (date, theme_id)
);
CREATE INDEX IF NOT EXISTS idx_theme_intensity_theme ON theme_intensity(theme_id);
CREATE TABLE IF NOT EXISTS theme_audit (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    ts       TEXT NOT NULL,
    theme_id TEXT NOT NULL,
    action   TEXT NOT NULL,
    detail   TEXT NOT NULL,
    actor    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS theme_meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
-- chain_map 完整切片 (回测总装 SPEC §6 T4a, 2026-08-30): PIT 重建策略定稿 ——
-- theme_audit.detail 为摘要粒度不可回放, 即日起每日落完整切片 (themes +
-- theme_members 全量), 历史缺口不重建 (层 A 回测只能从重建日起积累).
CREATE TABLE IF NOT EXISTS chain_map_snapshots (
    d          TEXT PRIMARY KEY,   -- 归属日 YYYY-MM-DD (当日 REPLACE 幂等)
    payload    TEXT NOT NULL,      -- 完整切片 JSON (version/day/created_at/themes/members)
    created_at TEXT NOT NULL
);
-- J1 竞价观察清单快照链 (回测总装 SPEC §6 T4a ④, 2026-08-31): 与
-- chain_map_snapshots 同款 PIT 积累 —— auction_watch_{YYYYMMDD}_{HHMM}.json
-- 的 sqlite 版本化, 生产批 (preopen 07:30 / preauction 09:15) 链尾随 JSON
-- 落库 (backfill 不写, 研究-生产隔离), 历史缺口不重建.
CREATE TABLE IF NOT EXISTS watch_chain_snapshots (
    d          TEXT NOT NULL,   -- 归属日 YYYY-MM-DD
    as_of      TEXT NOT NULL,   -- 生效时刻 HH:MM (07:30/09:15, 契约同 pool_snapshots)
    payload    TEXT NOT NULL,   -- 完整 JSON (date/available_at/meta/entries)
    created_at TEXT NOT NULL,
    PRIMARY KEY (d, as_of)
);
-- 龙虎榜席位级专用表 (lhb 席位表执行方案 SPEC 2026-09-14): 采集端
-- documents.extra_json 的「营业部席位」明细落本表 —— 席位级因子消费面
-- (mt lhb_inst_net_buy / mt_core 反身性) 的唯一席位数据源; 2026-09-13 补采
-- 起点前的历史日诚实缺 (无席位键不伪造)。列名对齐消费探测读列契约
-- (biz_date/seat_name/net_amt, store.lhb_seat_rows), 建表即消费生效零改动。
CREATE TABLE IF NOT EXISTS lhb_seats (
    biz_date  TEXT NOT NULL,   -- 榜单日 YYYY-MM-DD (PIT: 当日盘后批写入)
    code      TEXT NOT NULL,   -- 6 位代码
    seat_name TEXT NOT NULL,   -- 营业部名称 (原始名; 机构判定留消费侧单一口径)
    buy_amt   REAL NOT NULL DEFAULT 0,
    sell_amt  REAL NOT NULL DEFAULT 0,
    net_amt   REAL NOT NULL DEFAULT 0,
    meta      TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (biz_date, code, seat_name)
);
CREATE INDEX IF NOT EXISTS idx_lhb_seats_code ON lhb_seats(code, biz_date);
CREATE INDEX IF NOT EXISTS idx_documents_pub ON documents(publish_date);
CREATE INDEX IF NOT EXISTS idx_pool_active ON pool_entries(exited_at);
-- 可投域日频快照 (股票池建设 SPEC 2026-08-24 §7.1): biz_date 为归属交易日,
-- 数据截止 T-1 收盘 (afterclose 批生成次日快照), snapshot_at 记生成时刻 (PIT 审计).
CREATE TABLE IF NOT EXISTS universe_snapshots (
    biz_date         TEXT NOT NULL,
    code             TEXT NOT NULL,
    name             TEXT NOT NULL DEFAULT '',
    venue            TEXT NOT NULL DEFAULT '',
    listing_date     TEXT NOT NULL DEFAULT '',
    market           TEXT NOT NULL DEFAULT '',
    is_st            INTEGER NOT NULL DEFAULT 0,
    listing_days     INTEGER NOT NULL DEFAULT 0,
    adv_20d          REAL,
    suspension_days  INTEGER NOT NULL DEFAULT 0,
    in_investable    INTEGER NOT NULL DEFAULT 0,
    excluded_reasons TEXT NOT NULL DEFAULT '[]',
    snapshot_at      TEXT NOT NULL,
    PRIMARY KEY (biz_date, code)
);
CREATE INDEX IF NOT EXISTS idx_universe_code ON universe_snapshots(code);
-- 可投域业务日身份的批级元数据，与成员在同一事务写入。
CREATE TABLE IF NOT EXISTS universe_snapshot_metadata (
    biz_date TEXT PRIMARY KEY,
    metadata_json TEXT NOT NULL,
    snapshot_at TEXT NOT NULL
);
-- 每层准入/淘汰留痕 (SPEC §9.1): decision=admitted/rejected, reason 受控枚举.
CREATE TABLE IF NOT EXISTS pool_admission_log (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    biz_date   TEXT NOT NULL,
    pool_layer TEXT NOT NULL,
    code       TEXT NOT NULL,
    decision   TEXT NOT NULL,
    reason     TEXT NOT NULL DEFAULT '',
    payload    TEXT NOT NULL DEFAULT '{}',
    ts         TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_admission_layer_date ON pool_admission_log(pool_layer, biz_date);
-- 自然键索引 (biz_date,pool_layer,code,decision) 与存量重复清理成对落在
-- IntelStore._migrate 的幂等块内 (索引已在即整体跳过, 每次开库零额外开销) ——
-- ensure_schema 的 executescript 早于 _migrate, 存量重复未清时无法在此处
-- 保证「先删重复再建索引」的顺序。索引用途: log_admissions 逐行 DELETE 走
-- 索引 (原全表扫) + 迁移探重可流式分组。
-- 再入冷却 (SPEC §8.2): exit_reason → cooldown 映射, reenterable_at 之前禁再入.
CREATE TABLE IF NOT EXISTS pool_reentry_log (
    code            TEXT NOT NULL,
    theme_id        TEXT NOT NULL DEFAULT '',
    exit_reason     TEXT NOT NULL,
    exited_at       TEXT NOT NULL,
    reenterable_at  TEXT NOT NULL,
    PRIMARY KEY (code, theme_id, exited_at)
);
-- 淘汰 cohort 统计 (SPEC §9.2): 周度批产出, kill_ratio = rejected/admitted 前向收益比.
CREATE TABLE IF NOT EXISTS pool_cohort_stats (
    stat_date      TEXT NOT NULL,
    pool_layer     TEXT NOT NULL,
    cohort_begin   TEXT NOT NULL,
    n_admitted     INTEGER NOT NULL,
    n_rejected     INTEGER NOT NULL,
    fwd1_admitted  REAL,
    fwd1_rejected  REAL,
    fwd5_admitted  REAL,
    fwd5_rejected  REAL,
    kill_ratio     REAL,
    conclusion     TEXT NOT NULL DEFAULT 'insufficient_sample',
    PRIMARY KEY (stat_date, pool_layer, cohort_begin)
);
CREATE TABLE IF NOT EXISTS lt_scores (
    lane          TEXT NOT NULL DEFAULT 'lt_scan', -- 评分泳道
    biz_date      TEXT NOT NULL,              -- 交易日 (PIT 键)
    generation    INTEGER NOT NULL DEFAULT 0, -- 批次代次；0 为历史兼容行
    code          TEXT NOT NULL,              -- 6 位裸码
    dim_growth    REAL, dim_quality REAL, dim_industry REAL,
    dim_valuation REAL, dim_position REAL,
    total_score   REAL,                       -- 五维加权总分 (含路径调整)
    path_type     TEXT NOT NULL DEFAULT '',   -- 七类路径受控枚举 (§6.2)
    upside_neutral REAL, upside_bull REAL, downside_bear REAL,  -- 三乘数三情景
    payload       TEXT NOT NULL DEFAULT '{}', -- 因子明细快照 (cohort 对照)
    snapshot_at   TEXT NOT NULL,
    PRIMARY KEY (lane, biz_date, generation, code)
);
CREATE TABLE IF NOT EXISTS lt_score_batches (
    lane          TEXT NOT NULL,
    biz_date      TEXT NOT NULL,
    generation    INTEGER NOT NULL,
    status        TEXT NOT NULL,              -- staging/committed/aborted
    created_at    TEXT NOT NULL,
    committed_at  TEXT,
    PRIMARY KEY (lane, biz_date, generation)
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_lt_score_batches_committed
    ON lt_score_batches(lane, biz_date) WHERE status='committed';
CREATE TABLE IF NOT EXISTS lt_score_staging (
    lane          TEXT NOT NULL,
    biz_date      TEXT NOT NULL,
    generation    INTEGER NOT NULL,
    code          TEXT NOT NULL,
    dim_growth    REAL, dim_quality REAL, dim_industry REAL,
    dim_valuation REAL, dim_position REAL,
    total_score   REAL,
    path_type     TEXT NOT NULL DEFAULT '',
    upside_neutral REAL, upside_bull REAL, downside_bear REAL,
    payload       TEXT NOT NULL DEFAULT '{}',
    snapshot_at   TEXT NOT NULL,
    PRIMARY KEY (lane, biz_date, generation, code),
    FOREIGN KEY (lane, biz_date, generation)
        REFERENCES lt_score_batches(lane, biz_date, generation)
        ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS ix_lt_score_batches_age
    ON lt_score_batches(status, created_at);
CREATE TABLE IF NOT EXISTS lt_score_active (
    lane          TEXT NOT NULL,
    biz_date      TEXT NOT NULL,
    generation    INTEGER NOT NULL,
    activated_at  TEXT NOT NULL,
    conclusion    TEXT NOT NULL,
    PRIMARY KEY (lane, biz_date)
);
CREATE TABLE IF NOT EXISTS lt_hypotheses (
    hypothesis_id TEXT PRIMARY KEY,
    code          TEXT NOT NULL,
    thesis        TEXT NOT NULL,              -- 投资逻辑 (必带)
    catalysts     TEXT NOT NULL DEFAULT '[]', -- 催化剂日历 JSON
    falsify       TEXT NOT NULL DEFAULT '[]', -- 证伪条件 JSON (§8.3 五查映射)
    eps_bull REAL, eps_neutral REAL, eps_bear REAL,   -- 人工录入三情景 (每股)
    pe_target REAL, pe_bear REAL,
    horizon_months INTEGER NOT NULL DEFAULT 36,
    created_at    TEXT NOT NULL,
    updated_at    TEXT,                       -- 最后修订时点 (created_at 永不被覆写)
    status        TEXT NOT NULL DEFAULT 'active'      -- active/falsified/realized/expired
);
CREATE TABLE IF NOT EXISTS lt_pool_entries (
    code          TEXT NOT NULL,
    layer         TEXT NOT NULL,              -- primary/watch/core (受控枚举)
    hypothesis_id TEXT,
    entered_at    TEXT NOT NULL,
    exited_at     TEXT,
    exit_reason   TEXT,                       -- 受控枚举 (§8.3)
    next_review   TEXT NOT NULL,              -- 下次重评日期
    payload       TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (code, layer)
);
CREATE TABLE IF NOT EXISTS lt_hypothesis_versions (
    hypothesis_id TEXT NOT NULL,
    version       INTEGER NOT NULL,
    changed_at    TEXT NOT NULL,
    eps_bull REAL, eps_neutral REAL, eps_bear REAL,
    pe_target REAL, pe_bear REAL,
    status        TEXT NOT NULL,
    content_sha8  TEXT NOT NULL,
    PRIMARY KEY (hypothesis_id, version)
);
CREATE TABLE IF NOT EXISTS lt_sector_ratings (
    review_date   TEXT NOT NULL,              -- 季度评级日
    sector_id     TEXT NOT NULL,
    sector_name   TEXT NOT NULL DEFAULT '',
    space_score REAL, certainty_score REAL, valuation_score REAL,  -- 翻倍空间/确定性/估值起点
    composite     REAL,                       -- 0.4×space + 0.4×certainty + 0.2×valuation
    tier          TEXT NOT NULL DEFAULT '',   -- 进攻核心/确定性配置/事件弹性/观察/弱化
    catalysts     TEXT NOT NULL DEFAULT '[]',
    notes         TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (review_date, sector_id)
);
CREATE TABLE IF NOT EXISTS lt_approvals (
    approval_id        TEXT PRIMARY KEY,
    code               TEXT NOT NULL,              -- 6 位裸码
    hypothesis_id      TEXT NOT NULL DEFAULT '',   -- 绑定假设 (无假设不得签)
    hypothesis_version TEXT NOT NULL DEFAULT '',   -- 绑定版本 (lt_hypotheses 版本指纹)
    layer              TEXT NOT NULL DEFAULT '',   -- 目标层 watch/core (候选态留空)
    stage              TEXT NOT NULL,              -- first=研究第一签 / second=人工第二签
    decision           TEXT NOT NULL,              -- approve/reject (受控枚举)
    signer             TEXT NOT NULL,              -- 签署人 (第二签须人工非空)
    note               TEXT NOT NULL DEFAULT '',
    created_at         TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_lt_approvals_code
    ON lt_approvals(code, hypothesis_id, stage);
-- 中线股票池 (SPEC 20260908 §7.2): 评分快照 / 逻辑假设 / 池条目 / 启动信号
CREATE TABLE IF NOT EXISTS mt_scores (
    biz_date      TEXT NOT NULL,              -- 交易日 (PIT 键)
    code          TEXT NOT NULL,              -- 6 位裸码
    dim_momentum  REAL, dim_earnings REAL, dim_catalyst REAL,
    dim_valuation REAL, dim_flow REAL,
    total_score   REAL,                       -- 五维加权总分
    path_type     TEXT NOT NULL DEFAULT '',   -- 七类路径受控枚举 (§6.2)
    template_8    TEXT NOT NULL DEFAULT '',   -- 米勒维尼模板 8 条达标位图 (8 位 0/1)
    rps_250       REAL,                       -- 250 日 RPS 分位
    upside_neutral REAL, upside_bull REAL, downside_bear REAL,  -- 三乘数三情景
    env_coeff     REAL NOT NULL DEFAULT 0.5,  -- 基率环境闸仓位系数 (§6.4)
    payload       TEXT NOT NULL DEFAULT '{}', -- 因子明细快照 (cohort 对照)
    snapshot_at   TEXT NOT NULL,
    PRIMARY KEY (biz_date, code)
);
CREATE TABLE IF NOT EXISTS mt_publication_batches (
    run_id            TEXT PRIMARY KEY,
    pool              TEXT NOT NULL,
    biz_date          TEXT NOT NULL,
    generation        INTEGER NOT NULL,
    base_generation   INTEGER NOT NULL,
    status            TEXT NOT NULL,              -- pending/published/aborted
    input_digest      TEXT NOT NULL,              -- 输入摘要 (行情包/配置/可投域)
    semantic_digest   TEXT NOT NULL,              -- 业务内容摘要 (忽略 generated_at 抖动)
    content_digest    TEXT NOT NULL,              -- artifact+scores+admissions 全量摘要
    input_json        TEXT NOT NULL,
    artifact_sha256   TEXT NOT NULL,
    artifact_relpath  TEXT NOT NULL,              -- 相对 data_dir, 路径含内容哈希
    artifact_json     TEXT NOT NULL,              -- 规范化 JSON 原文 (文件字节)
    scores_json       TEXT NOT NULL,              -- {"rows": [...]}
    admissions_json   TEXT NOT NULL,              -- {"rows": [...]}
    legacy_relpath    TEXT,                       -- 旧同名文件兼容镜像 (非权威)
    created_at        TEXT NOT NULL,
    published_at      TEXT,
    abort_reason      TEXT NOT NULL DEFAULT '',
    UNIQUE (pool, biz_date, generation)
);
-- 同一 (pool, biz_date) 只允许一个 pending; 并发 writer 的数据库级闸门.
CREATE UNIQUE INDEX IF NOT EXISTS ux_mt_publication_pending
    ON mt_publication_batches(pool, biz_date) WHERE status='pending';
CREATE INDEX IF NOT EXISTS ix_mt_publication_batches_day
    ON mt_publication_batches(pool, biz_date, generation DESC);
CREATE TABLE IF NOT EXISTS mt_publication_active (
    pool              TEXT NOT NULL,
    biz_date          TEXT NOT NULL,
    run_id            TEXT NOT NULL,
    generation        INTEGER NOT NULL,
    input_digest      TEXT NOT NULL,
    semantic_digest   TEXT NOT NULL,
    content_digest    TEXT NOT NULL,
    artifact_sha256   TEXT NOT NULL,
    artifact_relpath  TEXT NOT NULL,
    activated_at      TEXT NOT NULL,
    PRIMARY KEY (pool, biz_date)
);
CREATE TABLE IF NOT EXISTS ms_publication_batches (
    lane              TEXT NOT NULL,
    engine            TEXT NOT NULL,
    biz_date          TEXT NOT NULL,
    generation_id     INTEGER NOT NULL,
    status            TEXT NOT NULL, -- staging/published/aborted
    manifest_hash     TEXT NOT NULL,
    envelope_relpath  TEXT NOT NULL,
    envelope_json     TEXT NOT NULL,
    created_at        TEXT NOT NULL,
    published_at      TEXT,
    abort_reason      TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (lane, engine, biz_date, generation_id)
);
CREATE INDEX IF NOT EXISTS ix_ms_publication_batches_day
    ON ms_publication_batches(lane, engine, biz_date, generation_id DESC);
CREATE TABLE IF NOT EXISTS ms_publication_active (
    lane              TEXT NOT NULL,
    engine            TEXT NOT NULL,
    biz_date          TEXT NOT NULL,
    generation_id     INTEGER NOT NULL,
    manifest_hash     TEXT NOT NULL,
    envelope_relpath  TEXT NOT NULL,
    activated_at      TEXT NOT NULL,
    PRIMARY KEY (lane, engine, biz_date)
);
CREATE TABLE IF NOT EXISTS mt_hypotheses (
    hypothesis_id TEXT PRIMARY KEY,
    code          TEXT NOT NULL,
    thesis        TEXT NOT NULL,              -- 投资逻辑 (必带)
    catalysts     TEXT NOT NULL DEFAULT '[]', -- 催化剂日历 JSON (6 个月窗口)
    falsify       TEXT NOT NULL DEFAULT '[]', -- 证伪条件 JSON (§8.3 三闸映射)
    eps_bull REAL, eps_neutral REAL, eps_bear REAL,   -- 人工录入三情景
    pe_target REAL, pe_bear REAL,
    stop_price    REAL,                       -- 三闸价格闸触发价 (成本 −8%)
    horizon_months INTEGER NOT NULL DEFAULT 18,
    created_at    TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'active'      -- active/falsified/realized/expired
);
CREATE TABLE IF NOT EXISTS mt_pool_entries (
    code          TEXT NOT NULL,
    layer         TEXT NOT NULL,              -- scan/watch/core (受控枚举)
    hypothesis_id TEXT,
    entered_at    TEXT NOT NULL, entered_ts TEXT NOT NULL DEFAULT '',  -- 生效日 / 实际写入时刻
    entry_price   REAL,                       -- 参考成本 (三闸计算基准)
    exited_at     TEXT,
    exit_reason   TEXT,                       -- 受控枚举 (§8.3)
    next_review   TEXT NOT NULL,              -- 下次重评日期 (月度)
    payload       TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (code, layer)
);
CREATE TABLE IF NOT EXISTS mt_signals (
    biz_date      TEXT NOT NULL,              -- 信号日 (PIT 键)
    code          TEXT NOT NULL,
    signal_type   TEXT NOT NULL,              -- 受控枚举 (§7.2 修订, §14-4 裁决): breakout_52w/rps_cross/earnings_accel/pead_confirm/lhb_institution
    strength      REAL NOT NULL DEFAULT 1.0,  -- 信号强度 (0-1 归一)
    payload       TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (biz_date, code, signal_type)
);
CREATE TABLE IF NOT EXISTS ms_board_series (
    biz_date      TEXT NOT NULL,              -- 交易日 (PIT 键)
    code          TEXT NOT NULL,              -- 6 位裸码
    is_limit_up   INTEGER NOT NULL DEFAULT 0, -- 当日是否涨停 (涨停价口径复用 momentum_entry)
    board_count   INTEGER NOT NULL DEFAULT 0, -- 连板数 (0=非连板涨停/未涨停)
    limit_pct     REAL,                       -- 涨停阈值 (0.05/0.10/0.20/0.30, 按板块)
    turnover      REAL,                       -- 换手率 (1d 可得)
    amount        REAL,                       -- 成交额
    first_seal    TEXT,                       -- 首封时间 (盘中字段, 缺席 NULL, 诚实降级)
    break_times   INTEGER,                    -- 开板次数 (盘中字段, 缺席 NULL)
    seal_amount   REAL,                       -- 封单额 (盘中字段, 缺席 NULL)
    theme_id      TEXT NOT NULL DEFAULT '',   -- 当日归属主线题材 (题材库映射)
    payload       TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (biz_date, code)
);
CREATE TABLE IF NOT EXISTS ms_scores (
    biz_date      TEXT NOT NULL,
    engine        TEXT NOT NULL DEFAULT 'board', -- board/trend/event 引擎身份 (主键维, 三引擎同日同码各留一行)
    code          TEXT NOT NULL,
    path_type     TEXT NOT NULL DEFAULT '',   -- board_leader/trend_surge/event_pulse
    dim_rhythm    REAL, dim_identity REAL, dim_momentum REAL,
    dim_catalyst  REAL, dim_flow REAL,
    total_score   REAL,
    upside_u      REAL, downside_d REAL, odds_ratio REAL,  -- 空间赔率
    env_coeff     REAL NOT NULL DEFAULT 0.2,  -- 情绪环境闸仓位系数
    payload       TEXT NOT NULL DEFAULT '{}', -- 因子明细 + 软因子出处等级快照
    snapshot_at   TEXT NOT NULL,
    PRIMARY KEY (biz_date, engine, code)
);
CREATE TABLE IF NOT EXISTS ms_hypotheses (
    hypothesis_id TEXT PRIMARY KEY,
    code          TEXT NOT NULL,
    path_type     TEXT NOT NULL,
    thesis        TEXT NOT NULL,              -- 投资逻辑 (必带)
    catalysts     TEXT NOT NULL DEFAULT '[]', -- 4 周催化剂日历 JSON
    falsify       TEXT NOT NULL DEFAULT '[]', -- 证伪条件 JSON (三快闸映射)
    board_h_path  INTEGER,                    -- 连板型: 题材空间板高
    board_h_now   INTEGER,
    eps_bull REAL, eps_neutral REAL, eps_bear REAL,  -- 趋势型人工三情景
    stop_price    REAL,                       -- 硬止损价 (买入成本 ×(1-7%))
    horizon_days  INTEGER NOT NULL DEFAULT 60,
    created_at    TEXT NOT NULL,
    updated_at    TEXT,
    status        TEXT NOT NULL DEFAULT 'active'   -- active/falsified/realized/expired
);
CREATE TABLE IF NOT EXISTS ms_reviews (
    biz_date TEXT NOT NULL, code TEXT NOT NULL,
    verdict TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (biz_date, code)
);
CREATE TABLE IF NOT EXISTS ms_pool_entries (
    code          TEXT NOT NULL,
    layer         TEXT NOT NULL,              -- scan/watch/core (受控枚举)
    path_type     TEXT NOT NULL DEFAULT '',
    hypothesis_id TEXT,
    entered_at    TEXT NOT NULL, entered_ts TEXT NOT NULL DEFAULT '',  -- 生效日 / 实际写入时刻
    entry_price   REAL,
    exited_at     TEXT,
    exit_reason   TEXT,                       -- 受控枚举 (§8.3)
    next_review   TEXT NOT NULL,              -- 连板型次日 / 趋势型周五
    payload       TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (code, layer)
);
CREATE TABLE IF NOT EXISTS st_env (
    biz_date      TEXT NOT NULL PRIMARY KEY,  -- 交易日 (PIT 键)
    stage         TEXT NOT NULL DEFAULT '',   -- st 情绪周期五档受控枚举 (冰点/发酵/分歧/高潮/退潮, st_env 自算, st 域权威)
    stage_score   REAL,                       -- st 五档评分明细 (0-1)
    thermo_stage  TEXT NOT NULL DEFAULT '',   -- thermometer v2 四档读数 (交叉验证用)
    thermo_score  REAL,                       -- 生态温度分 0-1 (st.indicators.board_ecology, 交叉验证用)
    limit_up_cnt  INTEGER, limit_down_cnt INTEGER,  -- 涨跌停家数
    max_board     INTEGER,                    -- 最高连板高度
    promote_rate  REAL,                       -- 晋级率 (昨日涨停今日再涨停占比)
    one_to_two    REAL, two_to_three REAL,    -- 一进二/二进三
    break_rate    REAL,                       -- 炸板率 (zt_pool 口径近似)
    yest_board_prem REAL,                     -- 昨日涨停(连板)今平均溢价
    mainline_conc REAL,                       -- 主线集中度 (top1 行业涨停占比)
    env_coeff     REAL NOT NULL DEFAULT 0.3,  -- 情绪环境闸仓位系数 (§6.4; 仅研究域缩放, 不接生产仓位控制)
    payload       TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS st_signals (
    biz_date      TEXT NOT NULL,              -- 信号日 (收盘后生效)
    code          TEXT NOT NULL,
    -- 受控枚举: first_board/promote/revive/leader_new_high/break_board/regulatory
    -- (`institution_netbuy` 为零写零读预留值, B07 审计 2026-09-12 登记)
    signal_type   TEXT NOT NULL,
    board_count   INTEGER,                    -- 连板数 (首板=1)
    strength      REAL NOT NULL DEFAULT 1.0,  -- 信号强度 (0-1 归一)
    payload       TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (biz_date, code, signal_type)
);
CREATE TABLE IF NOT EXISTS st_scores (
    biz_date      TEXT NOT NULL,              -- 交易日 (PIT 键)
    code          TEXT NOT NULL,
    dim_emotion   REAL, dim_theme REAL, dim_leader REAL,
    dim_capital   REAL, dim_position REAL,
    total_score   REAL,                       -- 五维加权总分 (P2 落地)
    play_type     TEXT NOT NULL DEFAULT '',   -- 五型打法受控枚举 (§6.2)
    t1_premium    REAL, t2_mid REAL, t3_ride REAL,  -- 三段空间标注 (t3 仅骑乘族)
    payload       TEXT NOT NULL DEFAULT '{}',
    snapshot_at   TEXT NOT NULL,
    PRIMARY KEY (biz_date, code)
);
CREATE TABLE IF NOT EXISTS st_pool_entries (
    code          TEXT NOT NULL,
    -- 受控枚举 scan/watch/core; 当前写侧只产 watch/core —— 'scan' 为日文件层保留
    -- (由 st_pool_file_path 映射为 primary, B07 审计 2026-09-12 登记可达子集)
    layer         TEXT NOT NULL,
    hypothesis_id TEXT,
    entered_at    TEXT NOT NULL, entered_ts TEXT NOT NULL DEFAULT '',  -- 生效日 / 实际写入时刻
    entry_ref     REAL,                       -- 参考成本/参考价 (破位闸基准)
    exited_at     TEXT,
    exit_reason   TEXT,                       -- 受控枚举 (§8.3)
    next_review   TEXT NOT NULL,              -- 下次重评 (次日盘后)
    payload       TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (code, layer)
);
CREATE TABLE IF NOT EXISTS st_hypotheses (
    hypothesis_id TEXT PRIMARY KEY,
    code          TEXT NOT NULL,
    thesis        TEXT NOT NULL,              -- 题材逻辑 (必带)
    catalysts     TEXT NOT NULL DEFAULT '[]', -- 催化节点 JSON (隔日~数日窗口)
    falsify       TEXT NOT NULL DEFAULT '[]', -- 证伪条件 JSON (§8.3 四闸映射)
    play_type     TEXT NOT NULL DEFAULT '',
    t2_mid REAL, t1_premium REAL,
    stop_ref      REAL,                       -- 四闸破位触发价 (分型基准)
    created_at    TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'active'  -- active/falsified/realized/expired
);
CREATE TABLE IF NOT EXISTS st_hypothesis_status_log (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    hypothesis_id TEXT NOT NULL,              -- 目标假设 (st_hypotheses.hypothesis_id)
    from_status   TEXT NOT NULL,              -- 流转前状态 (四态受控枚举)
    to_status     TEXT NOT NULL,              -- 流转后状态
    operator      TEXT NOT NULL,              -- 判定人 (调用者身份, 禁请求体自报)
    reason        TEXT NOT NULL,              -- 判定理由 (审计要件, 必填非空)
    decided_at    TEXT NOT NULL               -- 判定时刻 (CN 时区 ISO, _now_iso 口径)
);
CREATE INDEX IF NOT EXISTS idx_st_hypothesis_status_log_hyp
    ON st_hypothesis_status_log(hypothesis_id, id);
CREATE TABLE IF NOT EXISTS bc_env (
    biz_date      TEXT NOT NULL PRIMARY KEY,  -- 交易日 (PIT 键)
    stage         TEXT NOT NULL DEFAULT '',   -- st 五档受控枚举 (复用 st_env 权威, bc 不自造)
    weekday_adjust REAL,                      -- 周历系数 ±δ (§6.9-13; 仅记录, 不折进总分)
    ice_streak    INTEGER,                    -- 连续冰点计数 (双冰点 = 2)
    bottom_signal_score REAL,                 -- 底部信号叠加分 (长下影/不破低/缩量, 仅环境输入)
    overload_index REAL,                      -- 接不住指数 = 高标成交额合计 / 两市成交额
    fusing_state  TEXT NOT NULL DEFAULT 'normal',  -- normal/degraded (失灵熔断 §6.5)
    env_coeff     REAL NOT NULL DEFAULT 0.0,  -- 研究域名单缩放系数 (禁接生产仓位)
    thermo_stage  TEXT NOT NULL DEFAULT '',   -- thermometer v2 四档 (交叉验证留痕, 不参与判定)
    payload       TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS bc_factors_daily (
    biz_date      TEXT NOT NULL,              -- 交易日 (PIT 键)
    ts_code       TEXT NOT NULL,
    recog_score   REAL,                       -- 辨识度总分 (六因子加权, §6.1)
    recog_detail  TEXT NOT NULL DEFAULT '{}', -- JSON: 各因子值 / 缺失项 / 覆盖率
    bonus_score   REAL,                       -- 副属性加分 (封顶 +4, §6.2)
    bonus_detail  TEXT NOT NULL DEFAULT '{}', -- JSON: 命中哪几项 / 缺读数项
    pattern_hits  TEXT NOT NULL DEFAULT '[]', -- JSON: 触发的战法形态列表 (§6.3)
    total_score   REAL,                       -- env_coeff × 三层加权 (§6.7)
    env_coeff     REAL,
    final_score   REAL,                       -- 与 total_score 同值 (保留 SPEC §5.3 列名)
    track         TEXT NOT NULL DEFAULT '',   -- 两轨受控枚举 track1/track2 (§6.3)
    admitted      INTEGER NOT NULL DEFAULT 0,
    payload       TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (biz_date, ts_code)
);
CREATE TABLE IF NOT EXISTS bc_hypotheses (
    hypothesis_id TEXT PRIMARY KEY,           -- bc-YYYYMMDD-<code> (同日同码幂等覆盖)
    code          TEXT NOT NULL,
    biz_date      TEXT NOT NULL,              -- 入池日 (PIT 键)
    play_type     TEXT NOT NULL DEFAULT '',   -- 战法分型 (六类受控枚举 §6.3)
    driver        TEXT NOT NULL DEFAULT '',   -- 博弈什么 (驱动)
    node          TEXT NOT NULL DEFAULT '',   -- 兑现节点 (ISO 日期; 过期即机械证伪)
    falsify       TEXT NOT NULL DEFAULT '[]', -- 证伪条件 JSON (五闸机械映射 §6.6)
    plan_json     TEXT NOT NULL DEFAULT '{}', -- 四要素计划 (驱动/节点/目标/止损)
    leader_code   TEXT NOT NULL DEFAULT '',   -- 对标龙头 (机械证伪参照物)
    created_at    TEXT NOT NULL,
    updated_at    TEXT,
    status        TEXT NOT NULL DEFAULT 'open'  -- open/validated/falsified/expired
);
CREATE TABLE IF NOT EXISTS bc_validate_daily (
    biz_date      TEXT NOT NULL PRIMARY KEY,
    sample_n      INTEGER,                    -- 当期样本量 (未扣成本口径见 payload)
    win_rate      REAL,
    pl_ratio      REAL,                       -- 盈亏比 (主指标)
    nextday_premium_hit REAL,                 -- 隔日溢价命中率
    ice_buy_success REAL,                     -- 冰点抄底成功率 (环境闸有效性)
    top_exit_saved_dd REAL,                   -- 作顶闸规避回撤 (对照组)
    payload       TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS bc_pool_entries (code TEXT NOT NULL, layer TEXT NOT NULL,  -- §10.1 只存当前状态
    hypothesis_id TEXT, entered_at TEXT NOT NULL, entered_ts TEXT NOT NULL DEFAULT '',
    entry_ref REAL, exited_at TEXT, exit_reason TEXT,
    next_review TEXT NOT NULL, payload TEXT NOT NULL DEFAULT '{}', PRIMARY KEY (code, layer));
CREATE INDEX IF NOT EXISTS idx_bc_pool_entries_active ON bc_pool_entries(layer, exited_at);
CREATE INDEX IF NOT EXISTS idx_bc_factors_code ON bc_factors_daily(ts_code);
CREATE INDEX IF NOT EXISTS idx_bc_hypotheses_status ON bc_hypotheses(status, biz_date);
CREATE INDEX IF NOT EXISTS idx_bc_hypotheses_code ON bc_hypotheses(code);
CREATE TABLE IF NOT EXISTS agent_runs (
    run_id       TEXT PRIMARY KEY,            -- {role}-{biz_date}-{hash8} 幂等覆盖
    biz_date     TEXT NOT NULL,               -- 业务日 YYYY-MM-DD
    role         TEXT NOT NULL,               -- R1..R6 | R2-fast | R2-deep | A0
    engine       TEXT NOT NULL,               -- dsh-goal | intel.llm-batch
    task         TEXT NOT NULL DEFAULT '',    -- goal 文件名 / 批名
    model_tier   TEXT NOT NULL DEFAULT 'flash',
    status       TEXT NOT NULL DEFAULT 'ok',  -- ok | degraded | failed | gate_failed
    cost_yuan    REAL,
    n_calls      INTEGER,
    n_outputs    INTEGER,
    artifacts    TEXT NOT NULL DEFAULT '[]',  -- 产物路径 JSON 数组
    evidence_ids TEXT NOT NULL DEFAULT '[]',  -- 工具调用 ID 摘要 JSON
    gate         TEXT NOT NULL DEFAULT '',    -- 闸门命令与结果摘要
    started_at   TEXT NOT NULL,
    updated_at   TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS watermark_ts (
    source TEXT PRIMARY KEY,
    last_published_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
-- L1 实体别名词典 (SPEC §9.2): A股简称/曾用名/缩写/俗称 → code;
-- status=ambiguous 需上下文佐证, retired 不再命中.
CREATE TABLE IF NOT EXISTS entity_alias (
    alias    TEXT NOT NULL,
    code     TEXT NOT NULL,
    kind     TEXT NOT NULL,   -- name/former/abbr/common
    source   TEXT NOT NULL,   -- stock_basic/manual/feedback
    status   TEXT NOT NULL DEFAULT 'active',  -- active/ambiguous/retired
    added_at TEXT NOT NULL,
    PRIMARY KEY (alias, code, kind)
);
-- L2 概念成分 (SPEC §9.3): 概念成分股 PIT 快照 (biz_date 即生效日).
-- code 为 6 位裸码 (与池族/universe 全库口径一致; sector_sync 写侧剥后缀,
-- 2026-09-16 数据审计 F-2); provider: em/ths_detail (旧冻结通道) 与
-- xtdata_sector (QMT 板块成分日更, 现行通道).
CREATE TABLE IF NOT EXISTS concept_members (
    biz_date      TEXT NOT NULL,
    provider      TEXT NOT NULL,   -- em/ths_detail/xtdata_sector
    concept_code  TEXT NOT NULL,
    concept_name  TEXT NOT NULL,
    code          TEXT NOT NULL,   -- 6 位裸码
    relevance     TEXT NOT NULL DEFAULT 'peripheral',  -- core/major/peripheral
    is_leader     INTEGER NOT NULL DEFAULT 0,
    ingested_at   TEXT NOT NULL,
    PRIMARY KEY (biz_date, provider, concept_code, code)
);
-- 归因产物 (SPEC C 线 §9.7): 四层 (dict/theme/llm/manual) 统一落点.
CREATE TABLE IF NOT EXISTS doc_attribution (
    doc_id     TEXT NOT NULL,
    attr_kind  TEXT NOT NULL,   -- dict/theme/llm/manual
    theme_id   TEXT NOT NULL DEFAULT '',
    code       TEXT NOT NULL DEFAULT '',
    direction  TEXT NOT NULL DEFAULT '利好',
    confidence REAL NOT NULL DEFAULT 0.0,
    evidence   TEXT NOT NULL DEFAULT '{}',
    model      TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    PRIMARY KEY (doc_id, attr_kind, theme_id, code)
);
-- L4 事件研究衰减库 (SPEC §9.5): (theme,event_kind) impact 标定参数,
-- 样本 <30 不产参; 参数只作先验权重不作硬阈值.
CREATE TABLE IF NOT EXISTS event_impact_stats (
    theme_id     TEXT NOT NULL,
    event_kind   TEXT NOT NULL,
    n            INTEGER NOT NULL DEFAULT 0,
    avg_abnormal REAL,
    hit_rate     REAL,
    half_life_d  REAL,
    biz_date     TEXT NOT NULL,
    PRIMARY KEY (theme_id, event_kind)
);
-- M3 产业链图谱 (SPEC §9.11): 供应商/客户/竞争/控股关系, 三阶来源;
-- llm 提取先入 candidate (conf<0.8) 人工抽检, 主库仅高置信或人工确认.
CREATE TABLE IF NOT EXISTS entity_rel (
    src_code  TEXT NOT NULL,
    rel       TEXT NOT NULL,   -- supplier_of/customer_of/competitor_of/holds
    dst_code  TEXT NOT NULL,
    source    TEXT NOT NULL,   -- prospectus/research/llm/manual
    conf      REAL NOT NULL DEFAULT 0.5,
    biz_date  TEXT NOT NULL,
    PRIMARY KEY (src_code, rel, dst_code, biz_date)
);
-- 人机闭环复核队列 (SPEC §9.12): 归因复核与反馈留痕, 周清空为运营红线.
CREATE TABLE IF NOT EXISTS attribution_review (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    doc_id      TEXT NOT NULL,
    code        TEXT NOT NULL DEFAULT '',
    review_kind TEXT NOT NULL,   -- false_positive/false_negative/promote/alias_candidate
    detail      TEXT NOT NULL DEFAULT '',
    status      TEXT NOT NULL DEFAULT 'pending',  -- pending/resolved/dismissed
    created_at  TEXT NOT NULL,
    resolved_at TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_doc_attribution_created ON doc_attribution(created_at);
-- 归因处理状态 (2026-10-15): 「采集已落库」与「归因已处理完成」是**两个可区分事实**。
-- 背景 (缺陷): 完成判据过去只能看 documents 是否存在 ⇒ 首轮归因抛异常的那条,
-- 下一轮同路径重跑时 insert_document 返回 False (幂等命中) 即被当作「已处理」跳过,
-- 归因**永不补算** (同进程/新进程皆然)。本表把处理状态持久化, 使可恢复性不依赖
-- 内存失败列表。
--   status='pending'   已落库、归因未完成 (首轮失败 / 落库后中途退出) → 可恢复
--   status='done'      归因**按契约完成** (含合法零归因: 噪声过滤 / 无命中) → 不重加工
--   status='failed'    至少一次归因尝试抛异常, 仍在重试预算内 → 可恢复
--   status='exhausted' 超出重试预算, 待人工处置 → 不再自动重试, 但**状态可见**
-- 行**不存在** = 历史遗留文档处理状态未知 (本表上线前落库者) ⇒ 一律**不**自动补算,
-- 只计数上报 (「不能仅因没有归因行就全量补算」); 上线后每条新增文档在**与落库同事务**
-- 内写 pending, 故不存在「已落库却无状态行」的新状态窗口。
-- 主键 = doc_id: 一文档一状态行, 重试状态原地更新, 不累积多行。表**只增不改历史**。
CREATE TABLE IF NOT EXISTS doc_attribution_state (
    doc_id        TEXT PRIMARY KEY,
    status        TEXT NOT NULL,               -- pending/done/failed/exhausted
    attempts      INTEGER NOT NULL DEFAULT 0,  -- 归因尝试累计次数 (跨进程持久)
    last_error    TEXT NOT NULL DEFAULT '',    -- 最近一次失败类型+摘要 (限长)
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_doc_attribution_state_status
    ON doc_attribution_state(status, updated_at);
-- 全市场广度事实 (MSAS 行业层数据面, SPEC 20260910 §6.3 缺口接线): st 泳道批
-- (16:30, 已有全市场 1d 通道) 顺带落盘**逐票当日**事实, MSAS 只读切片 ——
-- 禁 MSAS 自读 5200 码行情 (250 日回放同理: 行情数据面不由中枢承担).
-- 派生列同窗 = 该票末 21 根 bar (当日 + 前 20 根), 窗口不全 → NULL (不冒判).
-- 唯一生产者 = st 泳道; 若未来 ms 泳道也写, 主键须先加来源维
-- (pool_write_retract_guard §3 同码同日多来源纪律).
CREATE TABLE IF NOT EXISTS market_breadth (
    biz_date        TEXT NOT NULL,              -- 交易日 (PIT 键)
    code            TEXT NOT NULL,              -- 6 位裸码
    close           REAL,                       -- 收盘价 (原始字段, 审计留痕)
    amount          REAL,                       -- 成交额 (原始字段)
    amount_base_20  REAL,                       -- 前 20 根 bar 均成交额 (行业量能比基线)
    is_new_high_20  INTEGER,                    -- 20 日新高 (window 判据 = thermometer C2; 不全 → NULL)
    is_new_low_20   INTEGER,                    -- 20 日新低 (同上)
    bars_n          INTEGER NOT NULL DEFAULT 0, -- 截至该日可用 bar 数 (窗口完整性留痕)
    PRIMARY KEY (biz_date, code)
);
CREATE INDEX IF NOT EXISTS idx_market_breadth_code ON market_breadth(code, biz_date);
-- ↑ 按票历史读 (逐票序列核对 / SPEC §6.5 M4 个股层特征沉淀的候选数据面); MSAS 行业层
-- 只按 biz_date 单日读, 走主键索引。
-- 应采条目清单：上游「应采」事实面，独立于 documents（2026-10-15 漏采/时效校准）。
-- 与 documents 的关系：documents 只承载「已入库」，没入库的条目在其中根本不存在 ⇒
-- 单看 documents 无法度量漏采。本表由采集接线（gov_watch/xinhua_roll 的列表页）
-- 写入「窗内上游暴露过的条目」，与 documents 相减即得漏采/迟采分类的事实底座。
-- 定位时间 = listed_at 非空 ? listed_at : observed_at（上游无时分时按观测时刻定位，
-- 但 time_precision='none' ⇒ 延迟不可判，禁反推源侧发布时刻）。
-- 主键 (biz_date, source_id, item_key) ⇒ 同一窗口内重复采集幂等 upsert。
CREATE TABLE IF NOT EXISTS expected_items (
    biz_date       TEXT NOT NULL,
    source_id      TEXT NOT NULL,
    item_key       TEXT NOT NULL,
    title          TEXT NOT NULL DEFAULT '',
    listed_at      TEXT NOT NULL DEFAULT '',
    time_precision TEXT NOT NULL DEFAULT 'none',
    observed_at    TEXT NOT NULL DEFAULT '',
    run_kind       TEXT NOT NULL DEFAULT '',
    eligible       INTEGER NOT NULL DEFAULT 1,
    note           TEXT NOT NULL DEFAULT '',
    extra_json     TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (biz_date, source_id, item_key)
);
CREATE INDEX IF NOT EXISTS idx_expected_items_listed ON expected_items(source_id, listed_at);
"""


def ensure_schema(conn: sqlite3.Connection) -> None:
    """幂等建表 (executescript _SCHEMA) — IntelStore 连接与批外模块
    (agent_ledger CLI 等) 共用, 建表单一权威源. 只增表不改既有表."""
    conn.executescript(_SCHEMA)
