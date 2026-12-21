import { cstDateKey } from '@/lib/format'
import type { Lane, PoolMember, PoolNode } from './poolTypes'

const DEPLOYABLE = new Set([
  'paper.universe',
  'mc.advanced',
  'mc.series.1',
  'mc.series.2',
  'mc.series.3',
  'mc.series.4',
  'mc.series.5',
  'ebb.mid',
])

const _CN_WALL = new Intl.DateTimeFormat('en-US', {
  timeZone: 'Asia/Shanghai',
  weekday: 'short',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
})

function cnWall(now: Date): { weekday: string; hhmm: number } {
  const parts = _CN_WALL.formatToParts(now)
  const weekday = parts.find((p) => p.type === 'weekday')?.value ?? ''
  const hour = Number(parts.find((p) => p.type === 'hour')?.value ?? '0')
  const minute = Number(parts.find((p) => p.type === 'minute')?.value ?? '0')
  return { weekday, hhmm: hour * 100 + minute }
}

/** 交易日 YYYYMMDD，按 Asia/Shanghai，禁止用本机本地日界。 */
export function todayYmdCst(now = new Date()): string {
  return cstDateKey(now.getTime()).replaceAll('-', '')
}

/** 仅当选中日=今日且处于 A 股交易时段时轮询 catalog。 */
export function inCnSession(now = new Date()): boolean {
  const { weekday, hhmm } = cnWall(now)
  if (weekday === 'Sat' || weekday === 'Sun') return false
  return hhmm >= 915 && hhmm <= 1515
}

/** SPEC §8.3：D1 约 09:24:57 fire，之后部署只对下一交易日生效。 */
export function d1LikelyDoneCst(now = new Date()): boolean {
  return cnWall(now).hhmm >= 925
}

/** 下一交易日 YYYYMMDD（跳过周末；节假日以后端校验为准）。 */
export function nextTradingDayYmdCst(now = new Date()): string {
  let cursor = new Date(now.getTime() + 24 * 60 * 60 * 1000)
  for (let i = 0; i < 10; i += 1) {
    const { weekday } = cnWall(cursor)
    if (weekday !== 'Sat' && weekday !== 'Sun') return todayYmdCst(cursor)
    cursor = new Date(cursor.getTime() + 24 * 60 * 60 * 1000)
  }
  return todayYmdCst(cursor)
}

export function isHistoryDate(bizDate: string, todayYmd: string): boolean {
  return Boolean(bizDate) && bizDate < todayYmd
}

/** SPEC §8.4：默认勾选 admitted 且非否决、非 blocked。 */
export function defaultDeployPicked(members: PoolMember[]): string[] {
  return members
    .filter((m) => m.tradability?.state !== 'blocked')
    .filter((m) => m.admitted !== false)
    .filter((m) => !m.veto)
    .map((m) => m.code)
    .filter(Boolean)
}

export function resolveDeployExpectedHash(
  preview: { deployed_node?: { content_hash?: string } | null } | null | undefined,
): string | undefined {
  const hash = preview?.deployed_node?.content_hash
  return hash || undefined
}

export function isAdminRole(role: string): boolean {
  return role === 'admin'
}

export function canAddWatchlist(opts: { isHistory: boolean; lane?: Lane }): boolean {
  return !opts.isHistory && opts.lane !== 'research'
}

export function canViewPrevious(opts: { poolId: string; exists: boolean; hasPrevious: boolean }): boolean {
  return opts.poolId === 'chain.deployed' && opts.exists && opts.hasPrevious
}

export function canOpenWorkspace(lane: Lane, isHistory: boolean): boolean {
  return lane !== 'research' && !isHistory
}

export function canDeploy(opts: {
  lane: Lane
  poolId: string
  isHistory: boolean
  role: string
  empty: boolean
  membersTruncated?: boolean
}): boolean {
  return (
    opts.lane === 'sim'
    && DEPLOYABLE.has(opts.poolId)
    && !opts.isHistory
    && isAdminRole(opts.role)
    && !opts.empty
    // 债-49 复核 (审计 2026-09-15): 成分表截断 500 时, replace 部署会静默移除
    // 未显示成分 —— 截断期间禁止部署 (fail-closed), 横幅同步说明。
    && !opts.membersTruncated
  )
}

export function canRevoke(opts: {
  poolId: string
  isHistory: boolean
  role: string
  exists: boolean
}): boolean {
  return opts.poolId === 'chain.deployed' && !opts.isHistory && isAdminRole(opts.role) && opts.exists
}

export function canViewEvidence(lane: Lane): boolean {
  return lane !== 'research'
}

export function canCompareLayer(lane: Lane): boolean {
  return lane !== 'research'
}

export function canCompareHighPool(lane: Lane, family: string): boolean {
  return lane === 'sim' && (family === 'paper' || family === 'ebb')
}

export function canUseBacktest(lane: Lane): boolean {
  return lane === 'research'
}

export function canViewSimAccount(lane: Lane, isHistory: boolean): boolean {
  return lane === 'sim' && !isHistory
}

export function canReviewDeploy(opts: {
  poolId: string
  isHistory: boolean
  role: string
  reviewPending: boolean
}): boolean {
  return opts.poolId === 'chain.deployed' && !opts.isHistory && isAdminRole(opts.role) && opts.reviewPending
}

/** 仅返回同日、已核身份的冰川历史成员响应附带的原始降级原因。 */
export function bcHistoricalResearchReasons(node: PoolNode | null, day?: string): string[] | undefined {
  if (!day || node?.pool_id !== 'bc.scan' || node.lane !== 'bc' || node.family !== 'bc'
    || node.biz_date !== day || node.note !== 'bc_historical_backfill'
    || node.historical_backfill !== true || node.execution_blocked !== true
    || node.promotion_eligible !== false || node.deployable !== false) return undefined
  const pack = node.source_pack
  const dashed = `${day.slice(0, 4)}-${day.slice(4, 6)}-${day.slice(6)}`
  if (!pack || (pack.business_day !== day && pack.business_day !== dashed)
    || typeof pack.pack_id !== 'string' || !pack.pack_id.trim() || typeof node.run_id !== 'string' || !node.run_id.trim()
    || ![pack.sha256, pack.file_sha256].every(value => typeof value === 'string' && /^[0-9a-f]{64}$/i.test(value))) return undefined
  if (node.degraded !== true || node.load_error !== null
    || node.exists !== true || !Number.isInteger(node.count) || node.count < 0
    || node.empty !== (node.count === 0)) return undefined
  const reasons = node.degrade_reasons
  return Array.isArray(reasons) && reasons.length > 0 && reasons.every(reason => typeof reason === 'string' && reason.trim())
    ? reasons : undefined
}

/** 冰川观察池研究批陈旧（未跑或失败）：只读标记，存量成员仍照常展示。 */
export function isBcResearchStale(node: Partial<PoolNode> | null | undefined): boolean {
  return (node?.pool_id === 'bc.watch' || node?.pool_id === 'bc.review')
    && node.lane === 'bc' && node.family === 'bc'
    && node.degraded === true && node.note === 'bc_research_stale' && node.deployable === false
}

/** 初筛降级原因的处置提示：按原因前缀分类，原因原文始终原样展示在前。 */
export function bcDegradeHint(reasons: string[]): string {
  if (reasons.some((reason) => reason.startsWith('industry_'))) {
    return '行业映射缺失：补齐行业数据后需重跑 afterclose 与 bc_scan；此处仅重新载入快照，不会重算。'
  }
  if (reasons.some((reason) => /^(limit_pool|bc_limit|zt_)/.test(reason))) {
    return '涨停池上游数据缺口：待权威涨停池恢复后需重跑 afterclose 与 bc_scan；此处仅重新载入快照，不会重算。'
  }
  return '恢复上游数据后需重跑 afterclose 与 bc_scan；此处仅重新载入快照，不会重算。'
}

/** 仅日线缺失但后端已核验的 MS 历史趋势快照可只读展示，绝不授予执行资格。 */
export function isMsHistoricalReadonly(node: Partial<PoolNode> | null | undefined): boolean {
  if (node?.read_status === 'INVALID') return false
  if (!node || node.pool_id !== 'ms.scan' || node.lane !== 'ms' || node.degraded !== true
    || node.exists !== true || node.empty !== false || !(Number.isFinite(node.count) && (node.count ?? 0) > 0)
    || node.load_error !== null || node.primary_source_date !== null
    || node.sla_state !== '缺失' || node.deployable !== false) return false
  const source = node.trend_source_date
  const requested = node.biz_date?.replaceAll('-', '')
  if (!source || !/^\d{4}-\d{2}-\d{2}$/.test(source) || !requested || !/^\d{8}$/.test(requested)) return false
  const parsed = new Date(`${source}T00:00:00Z`)
  if (!Number.isFinite(parsed.getTime()) || parsed.toISOString().slice(0, 10) !== source) return false
  return source.replaceAll('-', '') < requested
}

/** 当日冰川初筛只透传后端已核身份、格式完整的原始降级原因。 */
export function bcCurrentResearchReasons(node: PoolNode | null, day?: string): string[] | undefined {
  if (!day || node?.pool_id !== 'bc.scan' || node.lane !== 'bc' || node.family !== 'bc'
    || node.biz_date !== day || node.historical_backfill === true || node.degraded !== true
    || node.load_error !== null || node.exists !== true || node.deployable !== false
    || ['bc_snapshot_mismatch', 'bc_payload_hash_mismatch', 'bc_historical_unverified'].includes(node.note ?? '')
    || !Number.isInteger(node.count) || node.count < 0 || node.empty !== (node.count === 0)) return undefined
  const reasons = node.degrade_reasons
  return Array.isArray(reasons) && reasons.length > 0 && reasons.every(reason => typeof reason === 'string' && reason.trim())
    ? reasons : undefined
}

/**
 * 冰川初筛沿用上一业务日产物时的来源日（ISO）；非沿用、非 bc.scan 或格式非法返回 undefined。
 *
 * 后端对「沿用」节点写 `biz_date=使用日` 且 `carried_from=来源日`（`pools_ui_catalog.annotate_bc_scan_carry`），
 * 因此不能只看 `biz_date` 判断当日/历史；沿用件自身的降级原因属于来源日，不得冒充当日扫描降级。
 */
export function bcCarriedFrom(node: PoolNode | null | undefined): string | undefined {
  if (!node || node.pool_id !== 'bc.scan' || node.lane !== 'bc' || node.family !== 'bc') return undefined
  const carried = node.carried_from
  const requested = node.biz_date
  if (typeof carried !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(carried)) return undefined
  if (typeof requested !== 'string' || !/^\d{8}$/.test(requested)) return undefined
  return carried.replaceAll('-', '') < requested ? carried : undefined
}

/** 仅已校验的 ST 核心池沿用快照（首签故障或上一业务日初筛缺失）开放最后有效成员的研究只读展示。 */
export function isStCoreReviewReadonly(node: Partial<PoolNode> | null | undefined): boolean {
  if (node?.pool_id !== 'st.core' || node.lane !== 'st' || node.family !== 'st'
    || node.layer !== 'core' || node.degraded !== true || node.read_status !== 'DEGRADED'
    || !(
      (node.note === 'st_core_review_unavailable' && node.review_unavailable === true)
      || (node.note === 'st_core_carried_forward' && node.review_unavailable === false
        && typeof node.carry_reason === 'string' && node.carry_reason.startsWith('env_'))
    )
    || node.execution_blocked !== true
    || node.promotion_eligible !== false || node.deployable !== false
    || typeof node.review_failure_reason !== 'string' || !node.review_failure_reason.trim()) return false
  const sourceDay = node.retained_core_source_date
  return sourceDay == null || /^\d{4}-\d{2}-\d{2}$/.test(sourceDay)
}

/**
 * st 核心池「发布已生成、但未完成第二签」的空态身份 (AUD-20261207-st-pool-review S-02)。
 *
 * 读侧 `pools_ui_core_rows._publication_missing` 对未签署的 st.core 发布写
 * `degraded=true / note=core_publication_unsigned`，但 `read_status` 仍是
 * `VALID_EMPTY|VALID_NONEMPTY` —— 这不是数据源故障，也不是可重试的读盘失败：
 * 重试不会补上人工第二签。旧渲染把它落进通用「数据源降级，本日结果未通过完整性
 * 核验」+「重试」，把治理待办误报成数据故障。本函数只认身份，不改语义与准入。
 */
export function isStCoreAwaitingSecondSign(node: Partial<PoolNode> | null | undefined): boolean {
  return node?.pool_id === 'st.core'
    && node.lane === 'st'
    && node.family === 'st'
    && node.layer === 'core'
    && node.degraded === true
    && node.exists === true
    && node.note === 'core_publication_unsigned'
}

export function emptyStateKind(node: {
  exists: boolean
  empty: boolean
  load_error: string | null
  degraded?: boolean
}): 'missing' | 'empty' | 'error' | 'degraded' | 'ok' {
  if (node.load_error) return 'error'
  // 降级诚实标注 (st 审计 A-B06-3): degraded 且无读盘错误 = 数据在盘但被降级 /
  // 未通过版本核验 (fail-closed 拒读) —— 旧实现无渲染点, 「投影失配」被
  // load_error 伪装成「加载失败 + 重试」, 误导为故障。
  if (node.degraded) return 'degraded'
  if (!node.exists) return 'missing'
  if (node.empty) return 'empty'
  return 'ok'
}

/**
 * 空态终判（含客户端筛选态）—— SPEC `股票池界面前端优化设计_SPEC_20260918` §4.5。
 *
 * 权威链：先由 `emptyStateKind(node)` 判定数据侧态，再叠加「客户端筛选」这一客户端态。
 * 客户端筛选无结果**不是**服务端空池，二者必须区分：
 *  - `'empty'`（服务端空池）= 退潮日 0 只，正确结果；
 *  - `'no_match'`（筛选无结果）= 数据有行但被本地筛选滤空，须给「清除筛选」出口。
 *
 * 仅在数据侧为 `'ok'` 时才可能降级为 `'no_match'` —— 数据侧本身的
 * error/degraded/missing/empty 语义优先级更高，不被筛选态掩盖。
 */
export function resolveEmptyState(
  node: Parameters<typeof emptyStateKind>[0],
  opts: { filteredCount: number; totalCount: number },
): 'missing' | 'empty' | 'error' | 'degraded' | 'ok' | 'no_match' {
  const kind = emptyStateKind(node)
  if (kind !== 'ok') return kind
  if (opts.totalCount > 0 && opts.filteredCount === 0) return 'no_match'
  return kind
}

/** 仅展示每行均能关联到已验证来源的部分结果。 */
export function isMsCompositeReadonly(node: Partial<PoolNode> | null | undefined, members: PoolMember[]): boolean {
  if (!node || node.pool_id !== 'ms.scan' || node.lane !== 'ms' || !['INVALID', 'DEGRADED'].includes(node.read_status ?? '')
    || node.degraded !== true || node.execution_blocked !== true || node.load_error !== null
    || node.empty !== false || members.length === 0 || !Array.isArray(node.source_errors)
    || node.source_errors.length === 0 || !Array.isArray(node.composite_sources)) return false
  const sources = node.composite_sources
  const missingDaily = sources.some((source) => source.role === 'daily' && source.status === 'MISSING')
  const readableSources = sources.filter((source) => {
    const historicalWeek = node.read_status === 'DEGRADED' && missingDaily && source.role === 'weekly'
      && source.status === 'STALE' && source.diagnostic_only === true
    return (source.status === 'VALID_NONEMPTY' || historicalWeek)
      && typeof source.sha256 === 'string' && /^[a-f0-9]{64}$/.test(source.sha256)
  })
  return members.every((member) => Array.isArray(member.composite_sources)
    && member.composite_sources.some((origin) => readableSources.some((source) =>
      source.role === origin.role && source.sha256 === origin.sha256 && source.snapshot_id === origin.snapshot_id)))
}
