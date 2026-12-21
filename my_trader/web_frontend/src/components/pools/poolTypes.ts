export const POOL_LANES = ['live_candidate', 'sim', 'research', 'lt', 'mt', 'ms', 'st', 'bc'] as const
export type Lane = typeof POOL_LANES[number]

export function isPoolLane(value: string | null): value is Lane {
  return POOL_LANES.some((lane) => lane === value)
}

export type TradabilityState = 'ok' | 'watch' | 'blocked' | 'unknown'

export interface Tradability {
  state: TradabilityState
  label: string
  reasons: string[]
  /** okay：intraday 盘中实时 / close 收盘后按当日最后一帧评估 / unknown 无时间戳。 */
  basis?: string | null
}

export interface PoolCompositeSource {
  role: string
  status: string
  sha256: string | null
  snapshot_id: string | null
  diagnostic_only?: boolean
}

export interface PoolNode {
  pool_id: string
  lane: Lane
  family: string
  layer: string
  label: string
  biz_date: string
  /** 默认读取的使用日与经过校验的快照来源日。 */
  use_biz_date?: string | null
  source_biz_date?: string | null
  expected_source_biz_date?: string | null
  snapshot_id?: string | null
  exists: boolean
  empty: boolean
  count: number
  admitted_n: number
  generated_at: string | null
  /** 生成时间来源；mtime_fallback / db_mtime_approx 为修改时间兜底，不是产物生成时间。 */
  generated_at_source?: string | null
  sla_deadline: string | null
  sla_state: string
  content_hash: string
  source_path: string
  upstream: string[]
  consumers: string[]
  degraded: boolean
  /** 既有行情包发布收据的同业务日只读提示，不代表池成员或执行资格。 */
  input_publication?: {
    business_day: string
    status: 'PASS' | 'BLOCKED' | 'NOT_REPORTED' | 'UNKNOWN'
    reason_code: string
    reason: string
    observed_at?: string
  }
  load_error: string | null
  deployable: boolean
  note?: string | null
  version?: number | null
  version_label?: string | null
  source_family?: string | null
  source_pool_id?: string | null
  d1_consumed?: boolean
  d1_pending?: boolean
  review_pending?: boolean
  deploy_status?: string | null
  operator?: string | null
  engine_watched_note?: string | null
  retain_days?: number | null
  /** 短线扫描原产物质量标记；null/缺失表示未知。 */
  shadow?: boolean | null
  daily_observation?: boolean | null
  stage_uncertain?: boolean | null
  stage_score_is_lower_bound?: boolean | null
  /** 原快照语义日期与时段；缺失不得以响应时间替代。 */
  execution_date?: string | null
  market_asof?: string | null
  target_universe_date?: string | null
  primary_source_date?: string | null
  trend_source_date?: string | null
  source_date?: string | null
  snapshot_phase?: 'preopen' | 'daily_observation' | 'midday' | 'close' | null
  purpose?: string | null
  actual_phase?: string | null
  late_generated?: boolean | null
  suggest_only?: boolean | null
  metadata_captured_at?: string | null
  source_observed_at?: string | null
  source_cutoff?: string | null
  quality_status?: string | null
  /** 路线 A：ms.scan 上游缺口（唯一能诚实表达「上游有缺口」的字段）。 */
  upstream_gaps?: string[] | null
  optional_missing_dimensions?: string[] | null
  lhb_status?: string | null
  lhb_available?: boolean | null
  /** ms 无业务语义 / ST 专用字段的显式「不适用」标记。 */
  field_applicability?: Record<string, 'not_applicable' | undefined>
  historical_available_at?: string | null
  historical_backfill?: boolean
  /** 一次性事后补评产物（裁决 r125）：非当时结论，禁止执行/晋级/次日推导 */
  posthoc_review?: boolean
  posthoc_label?: string | null
  posthoc_as_of?: string | null
  provenance?: string | null
  /** 当日真实生产件不是有效结论时的摘要（与事后补评同处展示，可展开看原件） */
  real_production?: {
    status: string
    reason: string
    path?: string | null
    snapshot_id?: string | null
    generated_at?: string | null
    conclusion_valid?: boolean | null
    entries: { code: string; admitted?: boolean | null; notes?: string }[]
  } | null
  promotion_eligible?: boolean | null
  run_id?: string
  source_pack?: { business_day?: string; pack_id?: string; sha256?: string; file_sha256?: string } | null
  degrade_reasons?: string[]
  read_status?: string
  execution_blocked?: boolean | null
  review_unavailable?: boolean
  review_failure_reason?: string | null
  retained_core_source_date?: string | null
  retained_core_snapshot_id?: string | null
  carried_forward?: boolean
  carry_reason?: string | null
  carry_source_date?: string | null
  carried_trading_days?: number | null
  carry_limit_trading_days?: number | null
  carry_stale_source_date?: string | null
  /** 冰川观察池研究批新鲜度（后端复用成功报告与失败收据）。 */
  research_last_ok_biz_date?: string | null
  research_failure_reason?: string | null
  research_failure_biz_date?: string | null
  research_expected_biz_date?: string | null
  research_stale_biz_date?: string | null
  research_stale?: boolean | null
  research_stale_reasons?: string[] | null
  research_pending_n?: number | null
  empty_reason?: 'all_exited' | string | null
  recent_exits?: { code: string; exited_at?: string | null; exit_reason?: string | null }[] | null
  review_overdue_n?: number | null
  latest_entered_at?: string | null
  /** 冰川初筛当日文件未发布而沿用的前一日产物来源日。 */
  carried_from?: string | null
  env_stage?: string | null
  composite_sources?: PoolCompositeSource[]
  source_errors?: { role: string; status: string; reason: string | null }[]
  has_previous?: boolean
}

type PoolInputPublication = NonNullable<PoolNode['input_publication']>

/** 仅合并目标请求日的服务响应提示；节点使用日及提示日均须匹配，尝试时间须带时区。 */
export function selectInputPublication(
  day: string,
  ...sources: (Pick<PoolNode, 'biz_date' | 'use_biz_date' | 'source_biz_date' | 'input_publication'> | undefined)[]
): PoolInputPublication | undefined {
  const targetDay = day.replaceAll('-', '')
  const sameDay = sources.flatMap((source) => {
    const value = source?.input_publication
    const sourceDay = source?.use_biz_date ?? source?.biz_date
    // RD-08：发布状态属于节点来源日 D（盘前视图读 D 盘后产物）；无来源日回退使用日。
    const statusDay = (source?.source_biz_date ?? sourceDay)?.replaceAll('-', '')
    return value && sourceDay?.replaceAll('-', '') === targetDay
      && value.business_day.replaceAll('-', '') === statusDay ? [value] : []
  })
  let newest: { value: PoolInputPublication; time: number } | undefined
  for (const value of sameDay) {
    if (value.status !== 'PASS' && value.status !== 'BLOCKED') continue
    if (typeof value.observed_at !== 'string' || !/T.*(?:Z|[+-][0-9]{2}:[0-9]{2})$/.test(value.observed_at)) continue
    const time = Date.parse(value.observed_at)
    if (!Number.isFinite(time)) continue
    if (!newest || time > newest.time || (time === newest.time && value.status === 'BLOCKED')) {
      newest = { value, time }
    }
  }
  return newest?.value ?? sameDay.find((value) => value.status === 'UNKNOWN')
    ?? sameDay.find((value) => value.status === 'NOT_REPORTED')
}

export interface ReviewDim {
  /** 严格布尔；null = 上游未给出可识别布尔，按未知处理。 */
  pass?: boolean | null
  failed?: boolean | null
  fit?: boolean | null
  score?: number | null
  evidence?: string[]
  flags?: string[]
  notes?: string
  stage?: string
  reason?: string
  sector_rank?: number | null
}

export interface Debate {
  bull?: string
  bear?: string
  verdict?: string
}

export interface ReviewFinal {
  admitted?: boolean | null
  grade?: string | null
  position_cap?: string | null
  veto?: boolean | string | null
  needs_review?: boolean | null
  notes?: string | null
  filter?: string | null
  fire?: boolean | null
  continuation?: boolean | null
  reason?: string | null
}

/**
 * 短线研究「第二签」投影（st_core 发布成员的 `reviews.st_second_sign`）。
 *
 * 上游受控 decision 枚举：approve / reject / pending；字段缺失 = 未提供，
 * 不得按「已批准」或「可执行」推断（S-7 审计：二签是研究治理状态，不是实盘批准）。
 */
export interface SecondSignature {
  decision?: string | null
  source?: string | null
  reason?: string | null
}

/** 入池理由的详细依据（后端从条目自身评审/研究证据投影，只读）。 */
export interface PoolReasonDetail {
  label: string
  value: string
}

export interface PoolMember {
  composite_sources?: { role: string; sha256: string | null; snapshot_id: string | null }[]
  code: string
  instrument_id: string | null
  unresolved?: boolean
  name?: string
  grade?: string | null
  /** 分级依据（事件分级 / 池内评分分位 / 排名分位 / 梯队 / 未评级），仅展示。 */
  grade_basis?: string | null
  admitted?: boolean | null
  status?: string | null
  sign_state?: 'approve' | 'reject' | 'pending' | string | null
  research_pending?: boolean | null
  research_pending_reason?: string | null
  research_stale?: boolean | null
  research_stale_reason?: string | null
  needs_review?: boolean | null
  veto?: boolean | string | null
  position_cap?: string | null
  theme_id?: string | null
  tradability: Tradability | null
  source?: string
  holders?: string[]
  holders_n?: number
  reviews?: Record<string, ReviewDim> | null
  debate?: Debate | null
  final?: ReviewFinal | null
  filter_mode?: string | null
  four_q?: Partial<Record<'novelty' | 'fermentation' | 'breadth' | 'risk', number>> | Record<string, number | string> | null
  reason_summary?: string | null
  /** 入池理由的详细依据（简要理由见 reason_summary）。 */
  reason_detail?: PoolReasonDetail[] | null
  source_url?: string | null
  entered_at?: string | null
  /** 实际写入时刻（北京时间 ISO）；缺失时回退 `entered_at` 的日期精度。 */
  entered_ts?: string | null
  exited_at?: string | null
  freshness?: number | string | null
  veto_reason?: string | null
  agent_score?: number | null
  /** 严格布尔；null = 上游缺失或类型不符（未知）。 */
  observe_only?: boolean | null
  /** 只读研究：observe_only 为 true 或未知时为 true，仅明确 false 才可进入执行评估。 */
  research_only?: boolean
  /** 短线研究第二签投影；缺失 = 未提供（st_core 发布成员才有）。 */
  second_signature?: SecondSignature | null
  /** 影子身份（st.scan/st_core 原产物 meta.shadow）；null/缺失 = 未知。 */
  shadow?: boolean | null
  /** 仅建议（发布件 meta.suggest_only）；null/缺失 = 未知。 */
  suggest_only?: boolean | null
  /** 执行阻断派生标记；null/缺失 = 未知。 */
  execution_blocked?: boolean | null
}

export interface CatalogResponse {
  date: string
  as_of: string
  lane: Lane | null
  nodes: PoolNode[]
}

export interface MembersResponse {
  node: PoolNode
  members: PoolMember[]
  total: number
  limit: number
  offset: number
  tradability_counts: Record<TradabilityState, number>
}

export interface EvidenceResponse {
  pool_id: string
  date: string
  node: PoolNode
  reconcile: {
    available: boolean
    reason?: string
    today_n?: number
    today_hits?: number
    rolling?: Array<{ biz_date: string; n: number; hits: number }>
    rolling_accuracy?: number | null
  }
  validate: {
    available: boolean
    reason?: string | null
    conclusion_ready?: boolean
    ic_1d?: number | null
    excess_1d_pp?: number | null
    baseline_mean?: number | null
    snapshot_days?: number
    verdict?: string
  }
  calibrate: {
    available: boolean
    reason?: string | null
    conclusion_ready?: boolean
    payload?: {
      dim_ic?: Record<string, number>
      weight_suggested?: Record<string, number>
      weight_current?: Record<string, number>
    } | null
  }
  scale: { count: number; soft_cap: number | null; hard_cap: number | null; truncated_n?: number; over_soft?: boolean }
  exits: Array<{ code: string; exit_reason?: string }>
  theme_hhi?: { available: boolean; reason?: string; hhi?: number; concentrated?: boolean; top?: Array<{ theme_id: string; n: number; share: number }> }
  position_overlap?: { available: boolean; reason?: string; count?: number; items?: Array<{ code: string }> }
  conflicts?: { available: boolean; reason?: string; count?: number; items?: Array<{ code: string; reason?: string }> }
  cohort?: {
    available: boolean
    reason?: string
    admitted?: { mean_pct: number | null; n: number }
    exited?: { mean_pct: number | null; n: number }
    spread_pp?: number | null
  }
  capacity?: { available: boolean; reason?: string; tight_n?: number }
  industry?: {
    available: boolean
    reason?: string
    coverage?: number
    n?: number
    mapped?: number
    top?: Array<{ industry: string; n: number; share: number }>
  }
}

export const POOL_BACKTEST_PREFILL_KEY = 'hx-pools-backtest-universe'

export interface DeployPreview {
  codes: string[]
  require_review: boolean
  d1_likely_done: boolean
  vs_high: { added: string[]; already: string[]; will_remove: string[] }
  vs_deployed: DeployPreview['vs_high']
  deployed_node?: Pick<PoolNode, 'content_hash' | 'pool_id' | 'exists'> | null
}

export interface SimAccountRow {
  id: string
  family: string
  family_label: string
  name: string
  buy_window?: string | null
  nav?: number | null
  positions_n?: number
  status?: string
}

export const LANE_BANNER: Record<Lane, string> = {
  live_candidate: '候选名单 · 不等于已下单',
  sim: '独立资金 · 永不发真单',
  research: '研究工具 · 不进入交易',
  lt: '长线研究 · 观察与建议名单，未经审批不部署',
  mt: '中线研究 · 观察与建议名单，未经审批不部署',
  ms: '中短线研究 · 候选与建议仅供观察',
  st: '短线研究 · 候选与建议仅供观察，未经审批不部署',
  bc: '冰川特色池 · 研究域观察，仅供研究',
}

export const LANE_LABEL: Record<Lane, string> = {
  live_candidate: '实盘候选',
  sim: '仿真',
  research: '研究',
  lt: '长线',
  mt: '中线',
  ms: '中短线',
  st: '短线',
  bc: '冰川',
}

// DSH 中级池评审心跳状态（/api/pools/dsh_review_status，只读台账投影）
export interface DshReviewStatus {
  /** 心跳业务日；生产口径为 YYYYMMDD（ps1 Get-Date -Format 'yyyyMMdd'），兼容历史 ISO */
  date?: string
  state: string
  note: string
  ts?: string
  skip_reason?: string
  deep_exists?: boolean
}
