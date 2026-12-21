import { lazy, Suspense, useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { AlertTriangle, Inbox, RefreshCw, Search, WifiOff } from 'lucide-react'
import { toast } from 'sonner'
import { EmptyState } from '@/components/ui/empty-state'
import { useConfirm } from '@/hooks/useConfirm'
import { useF5Shortcut } from '@/hooks/useF5Shortcut'
import { useAppStore } from '@/stores/app'
import { exportToCSV } from '@/lib/export'
import { pctChange } from '@/lib/quoteMath'
import { cn } from '@/lib/utils'
import { subscribeInstruments } from '@/lib/initialData'
import { loadWatchlistInstruments, saveWatchlistInstruments } from '@/lib/watchlist'
import { safeGetLs, safeSetLs } from '@/lib/safeLs'
import { importWithRetry } from '@/lib/lazyWithRetry'
import { deriveQuoteCell, snapshotQuotes, type PoolQuoteSnapshot } from '@/components/pools/poolQuote'
import { frozenOpen } from '@/components/pools/poolOpenFrozen'
import { LaneSwitch } from '@/components/pools/LaneSwitch'
import { PoolCatalogTree } from '@/components/pools/PoolCatalogTree'
import { PoolDeployDialog } from '@/components/pools/PoolDeployDialog'
import { PoolDiffDialog } from '@/components/pools/PoolDiffDialog'
import { PoolEvidenceDrawer } from '@/components/pools/PoolEvidenceDrawer'
import { PoolFunnelBar } from '@/components/pools/PoolFunnelBar'
import { PoolMemberDetail } from '@/components/pools/PoolMemberDetail'
import { PoolMembersTable } from '@/components/pools/PoolMembersTable'
import { PoolOverviewStrip } from '@/components/pools/PoolOverviewStrip'
import { POOL_COLUMNS_COMPACT, POOL_COLUMNS_FULL } from '@/components/pools/poolColumns'
import { formatEnteredAt, parsePoolTimestamp } from '@/components/pools/poolTime'
import { PoolTableSkeleton } from '@/components/pools/PoolTableSkeleton'
import { usePoolSnapshotQuotes } from '@/components/pools/usePoolSnapshotQuotes'
import { resolveMemberNames } from '@/components/pools/poolNames'
import { SimFamilyTabs, type SimFamily } from '@/components/pools/SimFamilyTabs'
import {
  canAddWatchlist,
  bcCarriedFrom,
  bcCurrentResearchReasons,
  bcDegradeHint,
  isBcResearchStale,
  bcHistoricalResearchReasons,
  canCompareHighPool,
  canCompareLayer,
  canDeploy,
  canReviewDeploy,
  canRevoke,
  canUseBacktest,
  canViewEvidence,
  canViewPrevious,
  canViewSimAccount,
  d1LikelyDoneCst,
  emptyStateKind,
  isMsHistoricalReadonly,
  isStCoreAwaitingSecondSign,
  isStCoreReviewReadonly,
  isMsCompositeReadonly,
  inCnSession,
  isHistoryDate,
  nextTradingDayYmdCst,
  resolveDeployExpectedHash,
  resolveEmptyState,
  todayYmdCst,
} from '@/components/pools/poolActions'
import { DshReviewBadge } from '@/components/pools/DshReviewBadge'
import {
  fetchCatalog,
  fetchDeployPreview,
  fetchDeployPrevious,
  fetchDiff,
  fetchEvidence,
  fetchFunnel,
  fetchLiveGate,
  fetchMember,
  fetchMembers,
  fetchSimAccounts,
  postDeploy,
  postDeployReview,
  postRevoke,
} from '@/components/pools/poolApi'
import { prefillUniverseSelection, writePoolBacktestPrefill } from '@/components/pools/poolBacktestPrefill'
import { hydrateWatchlistNode } from '@/components/pools/watchlistMembers'
import {
  LANE_BANNER,
  isPoolLane,
  selectInputPublication,
  type DeployPreview,
  type EvidenceResponse,
  type Lane,
  type PoolMember,
  type PoolNode,
  type SimAccountRow,
} from '@/components/pools/poolTypes'
import type { AppView } from '@/components/Sidebar.routes'
import type { PoolChartMode } from '@/components/pools/PoolQuoteView'

const LANE_LS = 'hx-pools-lane-v1'
/** 按行情列排序时是否实时重排（缺省开；用户关掉后记住） */
const LIVE_RESORT_LS = 'hx-pools-live-resort-v1'
/**
 * 实时重排的最短间隔。行情每 3 秒一帧（整池刷新同频），聚焦标的的引擎推送更密；
 * 限到每秒最多重排一次，排名跟得上行情，又不至于每笔推送都让整表跳动。
 */
const LIVE_RESORT_MIN_MS = 1_000
const PoolQuoteView = lazy(() => importWithRetry(() => import('@/components/pools/PoolQuoteView').then((m) => ({ default: m.PoolQuoteView }))))

/**
 * 投影失配标记 (A-B06-3; st/bc 两泳道同语义)。
 *
 * 后端 `pools_ui.py::_st_projection_matches` / `::_bc_projection_matches` 在
 * 「当日扫描与落盘投影不一致」时按 fail-closed 拒读旧准入, 并把该标记写在 `note`;
 * 早期形态写在 `load_error` —— 两者语义相同 (数据在盘但被拒绝展示), 与「读盘失败」
 * 不是一回事, 故一起识别。
 *
 * 2026-09-13 24h 审计: bc 泳道有**同语义**的镜像标记 `bc_snapshot_mismatch`
 * (`pools_ui.py:1574`, 随 #5257 新增), 此前只识别 st ⇒ bc 失配落通用「数据源降级」
 * 文案 + 重试按钮, 把「fail-closed 拒读、重试不会变好」误示为可重试故障。
 * 故按**语义集合**识别 (泳道前缀不入判据): 新增同族标记只须加进本数组。
 */
const SNAPSHOT_MISMATCH_NOTES = ['st_snapshot_mismatch', 'bc_snapshot_mismatch'] as const

function isSnapshotMismatch(value: string | null | undefined): boolean {
  return value != null && (SNAPSHOT_MISMATCH_NOTES as readonly string[]).includes(value)
}

/**
 * §4.1：**行情派生列**。这些列的值不在 `PoolMember` 本体上，必须从行情快照取；
 * 排序时对行情取一次快照（`snapshotQuotes`），避免实时刷数让行在鼠标下跳动。
 * 与 `poolColumns.ts::POOL_SORTABLE_COLUMNS` 同源（后者是本数组的父集）。
 */
const QUOTE_SORT_KEYS = new Set<string>(['last', 'pctChg', 'open'])

function isQuoteSortKey(key: string | null | undefined): boolean {
  return key != null && QUOTE_SORT_KEYS.has(key)
}

/** §4.6：错误态自动重试退避序列（1s / 2s / 4s × 3），耗尽后保留手动重试入口。 */
const RETRY_BACKOFF_MS = [1000, 2000, 4000] as const

function defaultPool(lane: Lane, nodes: PoolNode[]): string {
  if (lane === 'live_candidate') {
    return nodes.find((n) => n.pool_id === 'chain.deployed' && n.exists)?.pool_id
      ?? nodes.find((n) => n.pool_id === 'chain.high')?.pool_id
      ?? 'chain.high'
  }
  if (lane === 'sim') return nodes.find((n) => n.family === 'paper')?.pool_id ?? 'paper.universe'
  if (lane === 'lt') return 'lt.primary'
  if (lane === 'mt') return 'mt.scan'
  if (lane === 'ms') return nodes[0]?.pool_id ?? 'ms.scan'
  if (lane === 'st') return nodes[0]?.pool_id ?? 'st.scan'
  // 冰川默认池固定为初筛（bc.scan），不随目录节点顺序漂移到观察池（bc.watch）
  if (lane === 'bc') return nodes.find((n) => n.pool_id === 'bc.scan')?.pool_id ?? nodes[0]?.pool_id ?? 'bc.scan'
  return 'research.universes'
}

export function PoolsView({ onSwitchView }: { onSwitchView?: (view: AppView) => void } = {}) {
  const role = useAppStore((s) => s.userRole)
  const setSelectedInstrument = useAppStore((s) => s.setSelectedInstrument)
  /** §3.4：整体行情连接态（复用既有 `connected` 字段，不新建状态源）——离线徽章用 */
  const connected = useAppStore((s) => s.connected)
  const { confirm, ConfirmDialog } = useConfirm()
  const [lane, setLane] = useState<Lane>(() => {
    const queryLane = new URL(location.href).searchParams.get('lane')
    const raw = isPoolLane(queryLane) ? queryLane : safeGetLs(LANE_LS)
    return isPoolLane(raw) ? raw : 'live_candidate'
  })
  const [date, setDate] = useState(() => {
    const queryDate = new URL(location.href).searchParams.get('date')
    return queryDate && /^\d{8}$/.test(queryDate) ? queryDate : todayYmdCst()
  })
  const [explicitDate, setExplicitDate] = useState(() => /^\d{8}$/.test(new URL(location.href).searchParams.get('date') ?? ''))
  const queryDate = explicitDate ? date : undefined
  const [nodes, setNodes] = useState<PoolNode[]>([])
  const [poolId, setPoolId] = useState(() => new URL(location.href).searchParams.get('pool') ?? defaultPool(lane, []))
  const [rawMembers, setMembers] = useState<PoolMember[]>([])
  // 池产物不保证带名称：用全市场名称表补中文简称，搜索 / 导出 / 详情与表格同源。
  const instruments = useAppStore((s) => s.instruments)
  const members = useMemo(() => resolveMemberNames(rawMembers, instruments), [rawMembers, instruments])
  /** 成分归属池（20261004 24h 审计 C-F1）：目录树 onSelect 直切池不重置 members，
   * 摘要条据此识别「旧行属于别的池」，跨池过渡/加载失败时显式降级而非展示旧池数字。
   * undefined = 尚无已载入成分（初值不落 0，避免「成分 0」与 node.count 自相矛盾）。 */
  const [membersPoolId, setMembersPoolId] = useState<string | undefined>(undefined)
  const [membersTotal, setMembersTotal] = useState<number | undefined>(undefined)
  const [membersTruncated, setMembersTruncated] = useState(false)
  const seenPoolNodeIdentity = useRef<Record<string, string>>({})
  const [node, setNode] = useState<PoolNode | null>(null)
  const [selected, setSelected] = useState<string[]>([])
  const [detail, setDetail] = useState<PoolMember | null>(null)
  const [quoteMember, setQuoteMember] = useState<PoolMember | null>(null)
  /** 看盘页初始图表类型：双击 / Enter 进 K 线，池表 F5 直接进分时（同花顺习惯） */
  const [quoteInitialMode, setQuoteInitialMode] = useState<PoolChartMode>('kline')
  /** 看盘页翻页的浏览顺序（进入看盘页时冻结） */
  const [quoteOrder, setQuoteOrder] = useState<PoolMember[]>([])
  /** 进入看盘页时的标的；翻页换了股票，返回时把最后看的那只滚入视口 */
  const quoteEnteredCode = useRef<string | null>(null)
  const [revealRow, setRevealRow] = useState<{ code: string; seq: number } | null>(null)
  const poolContentRef = useRef<HTMLDivElement>(null)
  const closeQuote = useCallback(() => {
    setQuoteMember((cur) => {
      if (cur && cur.code !== quoteEnteredCode.current) {
        setRevealRow((prev) => ({ code: cur.code, seq: (prev?.seq ?? 0) + 1 }))
      }
      return null
    })
    requestAnimationFrame(() => poolContentRef.current?.querySelector<HTMLElement>('[role="grid"]')?.focus())
  }, [])
  const [traces, setTraces] = useState<Array<{ pool_id: string; family: string }>>([])
  const [query, setQuery] = useState('')
  /** S4（§4.7）：`/` 键聚焦搜索框的锚点 */
  const searchInputRef = useRef<HTMLInputElement>(null)
  const [onlyTradable, setOnlyTradable] = useState(false)
  const [simFamily, setSimFamily] = useState<SimFamily>('paper')
  const [staleHash, setStaleHash] = useState<string | null>(null)
  const [funnel, setFunnel] = useState<Parameters<typeof PoolFunnelBar>[0]>({})
  const [evidenceOpen, setEvidenceOpen] = useState(false)
  const [evidence, setEvidence] = useState<EvidenceResponse | null>(null)
  const [diffOpen, setDiffOpen] = useState(false)
  const [diffRows, setDiffRows] = useState<{ entered: PoolMember[]; stayed: PoolMember[]; exited: PoolMember[] }>({
    entered: [], stayed: [], exited: [],
  })
  const [deployOpen, setDeployOpen] = useState(false)
  const [deployPreview, setDeployPreview] = useState<DeployPreview | null>(null)
  const [liveGate, setLiveGate] = useState<{ allow_live_trading: boolean; dry_run: boolean } | null>(null)
  const [gradeFilter, setGradeFilter] = useState('')
  const [admittedFilter, setAdmittedFilter] = useState('')
  const [reviewFilter, setReviewFilter] = useState('')
  const [vetoFilter, setVetoFilter] = useState('')
  const [simAccounts, setSimAccounts] = useState<SimAccountRow[]>([])
  /** O2：换池过渡标脏 —— 保留旧行渲染 + 半透明过渡，新数据到达后一次性替换 */
  const [tableStale, setTableStale] = useState(false)
  /** S4：排序态（可排序列 + 方向），默认入池时间倒序 */
  const [sort, setSort] = useState<{ key: string; dir: 'asc' | 'desc' } | null>({ key: 'enteredAt', dir: 'desc' })
  /**
   * §4.1：排序行情快照 —— 用户**点击表头**那一刻对 `last` / `pctChg` / `open` 取的快照。
   * 排序始终用快照值（不随实时刷数跳动）；仅当按行情派生列排序时非空，其余列为 `null`。
   */
  const [sortQuoteSnapshot, setSortQuoteSnapshot] = useState<Map<string, PoolQuoteSnapshot> | null>(null)
  /**
   * §4.1：排序已过期 —— 按行情派生列排序期间行情更新导致实时值与快照偏离时置 true，
   * 提示用户「重排」但**不自动重排**（防行在鼠标下跳动）。声明上提以便排序判定的
   * effect 引用（其回调在渲染后才执行）。
   */
  const [sortStale, setSortStale] = useState(false)
  /**
   * 2026-12-04（用户需求：347 只的池子按涨跌幅排序要实时刷新）：按行情派生列排序时
   * 缺省**实时重排**——行情变了即按新值重排（每秒至多一次），选中行按代码跟随；
   * 关掉后回到 §4.1 的冻结快照 + 「重排」提示。
   */
  const [liveResort, setLiveResort] = useState(() => safeGetLs(LIVE_RESORT_LS) !== '0')
  /** §4.6：错误态自动重试计数（0..3）；耗尽后保留手动重试入口。 */
  const [retryCount, setRetryCount] = useState(0)
  /** S4：客户端筛选防抖值（替换原先即时匹配） */
  const [debouncedQuery, setDebouncedQuery] = useState('')
  /** S4：客户端行情向筛选 */
  const [priceFilter, setPriceFilter] = useState<'' | 'up' | 'down'>('')
  const seenHash = useRef<Record<string, string>>({})
  const catalogRequest = useRef(0)
  const tableRequest = useRef(0)
  /** 同一查询键只允许一个目录请求，避免挂载/手动刷新/定时器叠加重复网络请求。 */
  const catalogInFlight = useRef<{ key: string; request: number; promise: Promise<void> } | null>(null)
  /** 同一查询键只允许一个成分请求，防止刷新双击把 500 行解析与渲染排队。 */
  const tableInFlight = useRef<{ key: string; request: number; promise: Promise<void> } | null>(null)
  const refreshInFlight = useRef<Promise<void> | null>(null)
  const [refreshing, setRefreshing] = useState(false)

  const changeLane = (nextLane: Lane, nextPool?: string) => {
    if (nextLane === lane && nextPool === undefined) return
    // 同步切换池身份，不能等目录返回后再切池，否则 effect 会重发旧池请求。
    catalogRequest.current += 1
    tableRequest.current += 1
    setLane(nextLane)
    setPoolId(nextPool ?? defaultPool(nextLane, []))
    setNodes([])
    setNode(null)
    setMembersTotal(undefined)
    setMembersTruncated(false)
    // O2 (SPEC 20260918 §5.2)：**不清空 members** —— 旧实现 `setMembers([])` 会让虚拟表
    // 整棵重建（换池到可见 >1s）。改为保留旧行 + 标脏过渡（`isTableStale`），
    // 新数据在 loadTable 中一次性替换。仅在 lane 变化（列语义/筛选参数可能失效）时清空。
    if (nextLane !== lane) setMembers([])
    setTableStale(true)
    setSelected([])
    setDetail(null)
    setTraces([])
    setStaleHash(null)
  }

  const catalogNode = nodes.find((n) => n.pool_id === poolId)
  const nodeVersionMismatch = Boolean(
    poolId === 'st.core'
    && node?.pool_id === poolId
    && catalogNode
    && (
      node.snapshot_id !== catalogNode.snapshot_id
      || node.content_hash !== catalogNode.content_hash
      || node.degraded !== catalogNode.degraded
      || node.note !== catalogNode.note
      || node.review_pending !== catalogNode.review_pending
      || node.execution_blocked !== catalogNode.execution_blocked
      || node.promotion_eligible !== catalogNode.promotion_eligible
    ),
  )
  const current = useMemo(() => {
    const failedStCoreNode = poolId === 'st.core'
      && nodeVersionMismatch
      && (node?.review_unavailable === true || node?.note === 'st_core_carried_forward')
      ? node
      : undefined
    const merged = node?.pool_id === poolId && !nodeVersionMismatch
      ? { ...catalogNode, ...node }
      : (failedStCoreNode ?? catalogNode ?? node)
    if (!merged) return merged
    return {
      ...merged,
      input_publication: selectInputPublication(
        queryDate ?? todayYmdCst(),
        catalogNode,
        node?.pool_id === poolId ? node : undefined,
      ),
    }
  }, [catalogNode, poolId, node, nodeVersionMismatch, queryDate])
  const memberViewStale = nodeVersionMismatch
    || (poolId === 'st.core' && (tableStale || membersPoolId !== poolId))
  const detailMember = memberViewStale || !detail
    ? null
    : members.find((member) => member.code === detail.code) ?? null
  const compositeProven = isMsCompositeReadonly(current, members)
  const msHistoricalReadonly = isMsHistoricalReadonly(current) && (!current?.composite_sources || compositeProven)
  const msCompositeReadonly = current?.read_status === 'INVALID' && compositeProven
  const msCompositeBlocked = current?.pool_id === 'ms.scan' && current.degraded === true && Array.isArray(current.composite_sources)
  const requestIsHistory = isHistoryDate(date, todayYmdCst())
  const bcHistorical = lane === 'bc' && poolId === 'bc.scan' && current?.historical_backfill === true
  const bcResearchReasons = bcHistorical && membersPoolId === poolId && !tableStale
    ? bcHistoricalResearchReasons(node, queryDate) : undefined
  const bcCurrentReasons = !bcHistorical && lane === 'bc' && poolId === 'bc.scan'
    && membersPoolId === poolId && !tableStale && !nodeVersionMismatch
    ? bcCurrentResearchReasons(node, queryDate ?? node?.use_biz_date ?? undefined) : undefined
  // 当日降级但有可读成员：只读展示研究行 + 降级原因横幅（与历史回补同口径，禁止执行/晋级）；
  // 0 成员仍走「数据降级」空态，不冒充空池。
  const bcCurrentReadonly = bcCurrentReasons !== undefined && current?.empty === false && (current?.count ?? 0) > 0
  // 沿用上一业务日产物（含其降级）≠ 当日扫描降级，也不等于历史视图：保留当日行情与只读横幅，但文案必须写清来源日。
  const bcCarriedDay = bcCarriedFrom(current)
  const bcCarriedDegraded = bcCurrentReadonly && bcCarriedDay !== undefined
  const bcWatchStale = isBcResearchStale(current) && membersPoolId === poolId && !tableStale && !nodeVersionMismatch
  const stPosthoc = lane === 'st' && current?.posthoc_review === true
  const history = requestIsHistory || msHistoricalReadonly || msCompositeBlocked || bcHistorical || (bcCurrentReadonly && !bcCarriedDegraded) || stPosthoc

  const syncUrl = useCallback((next: {
    lane?: Lane
    pool?: string
    date?: string
    q?: string
    sort?: string | null
    dir?: 'asc' | 'desc' | null
  }) => {
    const url = new URL(location.href)
    url.searchParams.set('view', 'pools')
    url.searchParams.set('lane', next.lane ?? lane)
    url.searchParams.set('pool', next.pool ?? poolId)
    const urlDate = next.date ?? queryDate
    if (urlDate) url.searchParams.set('date', urlDate)
    else url.searchParams.delete('date')
    // S4（SPEC 20260918 §4.1）：排序与筛选态入 URL，深链可复现
    if (next.q !== undefined) {
      if (next.q) url.searchParams.set('q', next.q)
      else url.searchParams.delete('q')
    }
    if (next.sort !== undefined) {
      if (next.sort) {
        url.searchParams.set('sort', next.sort)
        url.searchParams.set('dir', next.dir ?? 'desc')
      } else {
        url.searchParams.delete('sort')
        url.searchParams.delete('dir')
      }
    }
    window.history.replaceState(window.history.state, '', url.toString())
  }, [lane, poolId, queryDate])

  useEffect(() => {
    const url = new URL(location.href)
    const qLane = url.searchParams.get('lane')
    const qPool = url.searchParams.get('pool')
    const qQuery = url.searchParams.get('q')
    const qSort = url.searchParams.get('sort')
    const qDir = url.searchParams.get('dir')
    // eslint-disable-next-line react-hooks/set-state-in-effect -- 挂载期从 URL query 同步初始态（deps=[] 只跑一次），非级联渲染
    if (isPoolLane(qLane)) setLane(qLane)
    if (qPool) setPoolId(qPool)
    if (qQuery) { setQuery(qQuery); setDebouncedQuery(qQuery) }
    if (qSort) setSort({ key: qSort, dir: qDir === 'asc' ? 'asc' : 'desc' })
  }, [])

  const loadCatalog = useCallback((opts?: { silent?: boolean }): Promise<void> => {
    const key = JSON.stringify({ lane, mode: explicitDate ? 'explicit' : 'default', date: queryDate })
    if (catalogInFlight.current?.key === key && catalogInFlight.current.request === catalogRequest.current) {
      return catalogInFlight.current.promise
    }
    const request = ++catalogRequest.current
    const promise = (async () => {
      try {
        const body = await fetchCatalog(queryDate, lane)
        // 泳道、日期或刷新代次已变化，旧响应不能改目录、当前池或哈希。
        if (request !== catalogRequest.current) return
        const localIds = loadWatchlistInstruments()
        setNodes(body.nodes.map((n) => (
          n.pool_id === 'watchlist' ? hydrateWatchlistNode(n, localIds).node : n
        )))
        for (const n of body.nodes) {
          const identity = [
            n.snapshot_id ?? '', n.degraded, n.note ?? '', n.review_pending,
            n.execution_blocked, n.promotion_eligible,
          ].join('|')
          const priorIdentity = seenPoolNodeIdentity.current[n.pool_id]
          if (priorIdentity && priorIdentity !== identity) setStaleHash(n.pool_id)
          seenPoolNodeIdentity.current[n.pool_id] = identity
          const prev = seenHash.current[n.pool_id]
          if (prev && n.content_hash && prev !== n.content_hash) setStaleHash(n.pool_id)
          if (n.content_hash) seenHash.current[n.pool_id] = n.content_hash
        }
        setPoolId((cur) => (body.nodes.some((n) => n.pool_id === cur) ? cur : defaultPool(lane, body.nodes)))
      } catch (err) {
        if (request === catalogRequest.current && !opts?.silent) {
          toast.error(`加载目录失败: ${err instanceof Error ? err.message : err}`)
        }
      }
    })().finally(() => {
      if (catalogInFlight.current?.promise === promise) catalogInFlight.current = null
    })
    catalogInFlight.current = { key, request, promise }
    return promise
  }, [queryDate, explicitDate, lane])

  const loadTable = useCallback((id: string): Promise<void> => {
    const key = JSON.stringify({ id, mode: explicitDate ? 'explicit' : 'default', date: queryDate, onlyTradable, gradeFilter, admittedFilter, reviewFilter, vetoFilter })
    if (tableInFlight.current?.key === key && tableInFlight.current.request === tableRequest.current) {
      return tableInFlight.current.promise
    }
    const request = ++tableRequest.current
    const promise = (async () => {
      try {
        const body = await fetchMembers(id, queryDate, {
          limit: 500, // 债-49: 后端默认 200 截断(成分数/准入率/CSV 按截断算; replace 部署会移除未显示成分)
          tradability: onlyTradable ? 'ok,watch' : undefined,
          grade: gradeFilter || undefined,
          admitted: admittedFilter || undefined,
          needs_review: reviewFilter || undefined,
          veto: vetoFilter || undefined,
          // 成分行情不再经引擎逐只关注，行情仓库里没有的成分由后端按快照评估可投性。
          snapshot_quotes: !requestIsHistory,
        })
        if (request !== tableRequest.current) return
        // 已核空结论与未核验的降级响应均无可用研究行；摘要、表格和导出消费同一份成员。
        const hideBcRows = id === 'bc.scan' && body.node.historical_backfill === true && body.node.degraded === true
          && (body.node.empty || !bcHistoricalResearchReasons(body.node, queryDate))
        const rows = hideBcRows ? [] : body.members
        const total = hideBcRows ? 0 : (body.total ?? rows.length)
        setMembersTotal(total)
        setMembersTruncated(total > rows.length)
        // C-F1：成分归属池随成功载入落位 —— 失败/过渡期摘要条据此降级为占位符。
        setMembersPoolId(id)
        if (id === 'watchlist') {
          const { node: hydrated, members: local } = hydrateWatchlistNode(
            body.node, loadWatchlistInstruments(),
          )
          setNode(hydrated)
          setMembers(local)
          setNodes((cur) => cur.map((n) => (n.pool_id === 'watchlist' ? { ...n, ...hydrated } : n)))
        } else {
          setNode(body.node)
          setMembers(rows)
        }
        setTableStale(false) // O2：新数据已到，结束过渡态
        setStaleHash((s) => (s === id ? null : s))
      } catch (err) {
        if (request === tableRequest.current) {
          toast.error(`加载成分失败: ${err instanceof Error ? err.message : err}`)
        }
      }
    })().finally(() => {
      if (tableInFlight.current?.promise === promise) tableInFlight.current = null
    })
    tableInFlight.current = { key, request, promise }
    return promise
  }, [queryDate, explicitDate, onlyTradable, gradeFilter, admittedFilter, reviewFilter, vetoFilter, requestIsHistory])

  useEffect(() => {
    safeSetLs(LANE_LS, lane)
    void loadCatalog()
    if (lane === 'live_candidate') {
      fetchFunnel(queryDate).then((f) => setFunnel({ primary: f.primary, mid: f.mid, high: f.high, rates: f.rates })).catch(() => {})
    }
    if (lane === 'sim') {
      fetchSimAccounts(date).then((b) => setSimAccounts(b.accounts ?? [])).catch(() => setSimAccounts([]))
    }
    syncUrl({ lane })
  }, [lane, date, queryDate, loadCatalog, syncUrl])

  useEffect(() => {
    // O2 补全（G8 审计 P3）：目录树直切换池 / 筛选参数变更触发的重载**同样进入过渡态**
    // —— 否则过渡期内旧行完全可交互，点「导出 CSV」会把旧池的行装进新池文件名
    // （exportCsv 用 sortedMembers（旧成员）+ 当前 poolId（新）拼名，名实错位）。
    // 挂载期置 true 无视觉影响（stale 只作用于已有行的半透明/冻结，首载无行）。
    // eslint-disable-next-line react-hooks/set-state-in-effect -- 装载标脏；loader await 后由 setTableStale(false) 收口
    setTableStale(true)
    void loadTable(poolId)
    syncUrl({ pool: poolId })
  }, [poolId, loadTable, syncUrl])

  useEffect(() => {
    if (requestIsHistory || !inCnSession()) return
    const t = window.setInterval(() => { void loadCatalog({ silent: true }) }, 30_000)
    return () => window.clearInterval(t)
  }, [requestIsHistory, loadCatalog])

  const visibleNodes = useMemo(() => {
    if (lane !== 'sim') return nodes
    return nodes.filter((n) => n.family === simFamily)
  }, [lane, nodes, simFamily])

  // S4（SPEC 20260918 §4.2）：客户端筛选防抖 200ms（替换原即时匹配）
  useEffect(() => {
    const t = window.setTimeout(() => setDebouncedQuery(query), 200)
    return () => window.clearTimeout(t)
  }, [query])
  // 同步防抖值入 URL（深链可复现）
  useEffect(() => {
    syncUrl({ q: debouncedQuery })
  }, [debouncedQuery, syncUrl])

  const session = inCnSession()

  /**
   * 手动刷新只保留一组并发读取：目录与当前池成分并行，重复点击复用同一 Promise。
   * 这样不会把多个 500 行响应排在主线程队列里，旧行继续保留并以 stale 态过渡。
   */
  const refresh = useCallback((): Promise<void> => {
    if (refreshInFlight.current) return refreshInFlight.current
    setRefreshing(true)
    setTableStale(true)
    const promise = Promise.all([loadCatalog(), loadTable(poolId)]).then(() => undefined).finally(() => {
      if (refreshInFlight.current === promise) {
        refreshInFlight.current = null
        setRefreshing(false)
      }
    })
    refreshInFlight.current = promise
    return promise
  }, [loadCatalog, loadTable, poolId])

  // S4：客户端筛选（代码/名称子串 + 行情向），在已加载全量数据内生效
  const filteredMembers = useMemo(() => {
    const q = debouncedQuery.trim()
    let rows = memberViewStale ? [] : members
    if (q) {
      rows = rows.filter((m) => m.code.includes(q) || (m.name ?? '').includes(q))
    }
    if (priceFilter) {
      const quotes = useAppStore.getState().quotes
      rows = rows.filter((m) => {
        const qt = m.instrument_id ? quotes.get(m.instrument_id) : undefined
        // 涨跌幅收敛到唯一权威 `pctChange`（SPEC §10-P1-2）；无法派生 → 不参与涨/跌筛选
        const pct = pctChange(qt?.last_price, qt?.pre_close)
        if (pct == null) return false
        return priceFilter === 'up' ? pct > 0 : pct < 0
      })
    }
    return rows
  }, [members, debouncedQuery, priceFilter, memberViewStale])

  /**
   * §4.1：对当前 `members` 取一次**行情派生快照**。用户点击表头（或点「重排」）时调用一次。
   * `nowMs` 在**事件回调/副作用**里取（非渲染期），不触碰 React 纯度。
   */
  const captureQuoteSnapshot = useCallback(
    (key: string | null | undefined): Map<string, PoolQuoteSnapshot> | null => {
      if (!isQuoteSortKey(key)) return null
      return snapshotQuotes(members, useAppStore.getState().quotes, {
        inSession: !history && session,
        nowMs: Date.now(),
      })
    },
    [members, history, session],
  )

  // S4（§4.1）：排序。默认入池时间倒序；行情刷数导致数值变化时**不自动重排**
  // ——行情派生列（last / pctChg / open）取自点击表头那一刻的快照，避免行在鼠标下跳动。
  const sortedMembers = useMemo(() => {
    if (!sort) return filteredMembers
    const dir = sort.dir === 'asc' ? 1 : -1
    const key = sort.key
    const snap = sortQuoteSnapshot
    const pick = (m: PoolMember): string | number | null => {
      switch (key) {
        case 'code': return m.code
        case 'grade': return m.grade ?? ''
        case 'enteredAt': return parsePoolTimestamp(m.entered_ts || m.entered_at)
        // §4.1：行情派生列 —— 只从**排序快照**取，`PoolMember` 上没有这些字段
        case 'last': return snap?.get(m.code)?.last ?? null
        case 'pctChg': return snap?.get(m.code)?.pctChg ?? null
        case 'open': return snap?.get(m.code)?.open ?? null
        // 未知键（不在 POOL_SORTABLE_COLUMNS 内）返回 null 归末尾 —— 不再静默按 code 排，
        // 使「表头可点列」与「取值分支」失配时**可见**而非伪装成正常排序。
        default: return null
      }
    }
    const copy = filteredMembers.slice()
    copy.sort((a, b) => {
      const va = pick(a)
      const vb = pick(b)
      // 快照缺该 code / 无法派生（null）→ 排到末尾，**不拿 0 冒充**
      if (va === null && vb === null) return 0
      if (va === null) return 1
      if (vb === null) return -1
      if (typeof va === 'number' && typeof vb === 'number') return (va - vb) * dir
      return String(va).localeCompare(String(vb)) * dir
    })
    return copy
  }, [filteredMembers, sort, sortQuoteSnapshot])

  /**
   * §4.1：排序已过期判定 —— 仅当按**行情派生列**排序、且实时派生值与快照偏离时置
   * `sortStale`。判定挂在**既有行情更新路径**（store `subscribe`）上：不比对非行情列、
   * 命中一次即置位并停止比对，故不会每 tick 都 setState，也不产生噪音。
   */
  useEffect(() => {
    if (!sort || !isQuoteSortKey(sort.key) || !sortQuoteSnapshot) return
    const byCode = new Map(members.map((m) => [m.code, m]))
    const inSessionNow = !history && session
    // 本 effect 随每次取快照重建，故建立时刻即「上次重排」时刻。
    const capturedAt = Date.now()
    let resortTimer: number | undefined
    let stopped = false
    const drifted = (): void => {
      stopped = true
      if (!liveResort) {
        setSortStale(true)
        return
      }
      const resort = () => { setSortQuoteSnapshot(captureQuoteSnapshot(sort.key)) }
      const wait = LIVE_RESORT_MIN_MS - (Date.now() - capturedAt)
      if (wait <= 0) resort()
      else resortTimer = window.setTimeout(resort, wait)
    }
    const check = (): void => {
      if (stopped) return
      const quotes = useAppStore.getState().quotes
      for (const [code, snap] of sortQuoteSnapshot) {
        const m = byCode.get(code)
        const cell = deriveQuoteCell(
          m?.instrument_id ? quotes.get(m.instrument_id) : undefined,
          { inSession: inSessionNow, nowMs: Date.now() },
        )
        if (cell.last !== snap.last || cell.pctChg !== snap.pctChg || cell.open !== snap.open) {
          drifted()
          return
        }
      }
    }
    const unsub = useAppStore.subscribe(check)
    check() // 快照可能一建立就已过期（点击与行情帧同帧到达）
    return () => { stopped = true; window.clearTimeout(resortTimer); unsub() }
  }, [sort, sortQuoteSnapshot, members, history, session, liveResort, captureQuoteSnapshot])

  /**
   * §4.1 补拍（G8 审计 P2）：URL 恢复的行情派生列排序**没有快照** —— 快照只在
   * 「点击表头 / 重排」两个用户动作时取，深链恢复只 `setSort` ⇒ `pick()` 全 null、
   * 排序静默 no-op，表头却照常显示已排序（`aria-sort` 失真），且 `sortStale` 判定因
   * 快照为空直接退出，连「重排」提示都不出现。此处等**首帧行情到达**补拍：
   * 不能挂载即拍 —— 行情未到时快照全 null 同样 no-op，且快照非空会让上方过期判定
   * 抢先把状态定性，反而堵死恢复路径。
   */
  useEffect(() => {
    if (!sort || !isQuoteSortKey(sort.key) || sortQuoteSnapshot) return
    let stopped = false
    const check = (): void => {
      if (stopped) return
      const quotes = useAppStore.getState().quotes
      const anyArrived = members.some((m) => m.instrument_id != null && quotes.has(m.instrument_id))
      if (!anyArrived) return
      stopped = true
      setSortQuoteSnapshot(captureQuoteSnapshot(sort.key))
    }
    const unsub = useAppStore.subscribe(check)
    check()
    return () => { stopped = true; unsub() }
  }, [sort, sortQuoteSnapshot, members, captureQuoteSnapshot])

  // 成分行情：快照取数 + 可见行动态刷新（按 instrument_id，禁止用 code 猜后缀）。
  // 不经引擎逐只关注 —— 引擎运行期行情注册额度有限且不释放，整池关注会把额度耗尽。
  // 按行情列排序时排名取决于全部成分 → 每拍刷新整池（不只可见行）。
  const quoteSortActive = sort != null && isQuoteSortKey(sort.key)
  const poolQuotes = usePoolSnapshotQuotes(members, {
    enabled: !history,
    live: !history && session,
    fullRefresh: quoteSortActive,
  })

  const stCoreReviewReadonly = isStCoreReviewReadonly(current)
    && membersPoolId === poolId
    && !tableStale
    && !nodeVersionMismatch
  const displayNode = current && (msHistoricalReadonly || msCompositeReadonly || bcResearchReasons || bcCurrentReadonly || stCoreReviewReadonly || bcWatchStale) ? { ...current, degraded: false } : current
  const stCoreAwaitingSecondSign = isStCoreAwaitingSecondSign(current)
  const kind = displayNode ? emptyStateKind(displayNode) : 'missing'
  // S4（§4.5）：第五态 —— 数据侧 ok 但客户端筛选滤空
  const tableKind = displayNode
    ? resolveEmptyState(displayNode, { filteredCount: filteredMembers.length, totalCount: members.length })
    : 'missing'

  // §4.6：错误态退避重试（1s / 2s / 4s × 3）。仅在 `kind === 'error'` 时调度；
  // 达上限后停止 —— 页脚常驻「重试」按钮即手动入口（手动重试把计数清零再立即试）。
  useEffect(() => {
    if (kind !== 'error' || requestIsHistory || msHistoricalReadonly) return
    if (retryCount >= RETRY_BACKOFF_MS.length) return
    const delay = RETRY_BACKOFF_MS[retryCount]
    const t = window.setTimeout(() => {
      setRetryCount((c) => c + 1)
      void loadTable(poolId)
    }, delay)
    return () => window.clearTimeout(t)
  }, [kind, retryCount, requestIsHistory, msHistoricalReadonly, loadTable, poolId])

  // §4.6：离开错误态 → 计数归零；下次再入错误态重新从 1s 起退避。
  useEffect(() => {
    if (kind === 'error') return
    // eslint-disable-next-line react-hooks/set-state-in-effect -- 仅做计数器归零；条件判定后写入，非同帧级联渲染
    setRetryCount(0)
  }, [kind])
  // §2.2：视口宽度决定列集（<1440 用紧凑列集）。容器查询在本页以视口近似
  // （池页可嵌多屏子窗口，故用 matchMedia 监听而非一次性取值）。
  const [compactCols, setCompactCols] = useState(() => window.matchMedia('(max-width: 1439px)').matches)
  useEffect(() => {
    const mq = window.matchMedia('(max-width: 1439px)')
    const onChange = (e: MediaQueryListEvent) => setCompactCols(e.matches)
    mq.addEventListener('change', onChange)
    return () => mq.removeEventListener('change', onChange)
  }, [])
  const columns = compactCols ? POOL_COLUMNS_COMPACT : POOL_COLUMNS_FULL
  // §4.4：首屏 / 换池走骨架屏（有旧数据时用 stale 过渡，不遮骨架）
  const showSkeleton = members.length === 0 && !current?.empty && kind !== 'ok'
  // 投影失配 = fail-closed 拒读旧准入 (数据在盘但不当新准入用), 与「读盘失败」不同:
  // 单列中文拒读态且不给重试 (旧投影仍会被拒读, 重试不会变好)。
  const snapshotMismatch = isSnapshotMismatch(current?.note)
    || isSnapshotMismatch(current?.load_error)
  const execBinding = useMemo(() => {
    if (lane !== 'sim' || !current) return null
    const apiFamily = current.family === 'paper'
      ? 'paper_portfolio'
      : current.family === 'mc'
        ? 'momentum_confirm'
        : current.family === 'ebb'
          ? 'ebb'
          : ''
    const rows = simAccounts.filter((a) => a.family === apiFamily)
    if (current.pool_id.startsWith('mc.series.')) {
      const k = current.pool_id.split('.').pop()
      return rows.find((a) => a.id.includes(String(k)) || (a.name ?? '').includes(String(k))) ?? rows[0] ?? null
    }
    return rows[0] ?? null
  }, [lane, current, simAccounts])

  const onSelectRow = (code: string, ev: React.MouseEvent) => {
    if (ev.shiftKey || ev.ctrlKey || ev.metaKey) {
      setSelected((cur) => (cur.includes(code) ? cur.filter((c) => c !== code) : [...cur, code]))
    } else {
      setSelected([code])
    }
    const row = members.find((m) => m.code === code) ?? null
    setDetail(row)
    if (row?.code) {
      fetchMember(row.code, queryDate).then((b) => setTraces(b.pools.map((p) => ({
        pool_id: (p as PoolMember & { pool_id?: string }).pool_id ?? '',
        family: (p as PoolMember & { family?: string }).family ?? '',
      })))).catch(() => setTraces([]))
    }
  }

  const addWatchlist = async () => {
    if (!canAddWatchlist({ isHistory: history, lane })) return
    const ids = selected
      .map((c) => members.find((m) => m.code === c)?.instrument_id)
      .filter((x): x is string => Boolean(x))
    if (ids.length === 0) {
      toast.error('没有可解析的交易所代码')
      return
    }
    const existing = loadWatchlistInstruments()
    const merged = [...existing]
    for (const id of ids) if (!merged.includes(id)) merged.push(id)
    saveWatchlistInstruments(merged)
    setNodes((cur) => cur.map((n) => (
      n.pool_id === 'watchlist' ? hydrateWatchlistNode(n, merged).node : n
    )))
    if (poolId === 'watchlist') {
      const base = node ?? current
      if (base) {
        const { node: hydrated, members: local } = hydrateWatchlistNode(base, merged)
        setNode(hydrated)
        setMembers(local)
      }
    }
    if (merged.length > 80) {
      toast.warning(`自选已有 ${merged.length} 只，超过看盘舒适量，建议导出或用作回测标的`)
    }
    for (let i = 0; i < ids.length; i += 100) {
      await subscribeInstruments(ids.slice(i, i + 100))
    }
    toast.success(`已加入自选 ${ids.length} 只`)
  }

  const exportCsv = () => {
    if (memberViewStale) return
    // S2（SPEC 20260918 §0-R9）：同步扩展行情列 —— UI 可见的字段必须能导出，
    // 否则用户拿 CSV 做外部分析时缺列。行情取 `quotes.get(instrument_id)`，
    // 未解析/无行情填空串（不伪造 0）。
    const quotes = useAppStore.getState().quotes
    const rows = sortedMembers.map((m) => {
      const qt = m.instrument_id ? quotes.get(m.instrument_id) : undefined
      const last = qt?.last_price ?? null
      const pc = qt?.pre_close ?? null
      const pct = pctChange(last, pc)
      // §3.4：开盘价与表格**同一口径** —— 取当日首值后冻结（`frozenOpen`），
      // 否则导出值与用户刚在表里看到的冻结值不一致（§0-R9「可见即可导出」）。
      const openVal = m.instrument_id
        ? frozenOpen(m.instrument_id, date, qt?.open ?? null)
        : (qt?.open ?? null)
      const entered = formatEnteredAt(m.entered_ts || m.entered_at, node?.generated_at)
      return {
        代码: m.code,
        合约: m.instrument_id ?? '',
        名称: m.name ?? '',
        分级: m.grade ?? '',
        准入: m.admitted == null ? '' : m.admitted ? '是' : '否',
        待复核: m.needs_review ? '是' : '',
        否决: m.veto ? '是' : '',
        过滤: m.filter_mode ?? '',
        可投性: m.tradability?.label ?? '未知',
        最新价: last ?? '',
        涨跌幅: pct == null ? '' : pct.toFixed(2),
        开盘价: openVal ?? '',
        '入池时间（北京时间）': `${entered.approximate ? '≈ ' : ''}${entered.text}`,
        入池理由: (m.reason_summary ?? '').slice(0, 200),
      }
    })
    void exportToCSV(rows, `pools-${poolId}-${date}.csv`).catch(() => toast.error('导出失败'))
  }

  const showQuote = (row: PoolMember) => {
    if (!row.instrument_id) return
    setSelectedInstrument(row.instrument_id)
    setSelected([row.code])
    setDetail(row)
    setQuoteMember(row)
  }

  const openWorkspace = (row: PoolMember, mode: PoolChartMode = 'kline') => {
    if (!row.instrument_id || row.unresolved) {
      toast.error('交易所未解析，暂时无法查看行情')
      return
    }
    // 看盘页 PageUp / PageDown 的浏览顺序 = 进入时表格的顺序（用户选的排序与筛选）。
    // 进入即冻结：实时重排会让表格顺序持续变化，翻页若跟着变会跳过或重复标的。
    setQuoteOrder(sortedMembers.filter((m) => m.instrument_id && !m.unresolved))
    quoteEnteredCode.current = row.code
    setQuoteInitialMode(mode)
    showQuote(row)
  }

  // F5：池表上直接以分时走势图打开当前标的（同花顺 / 东方财富习惯）。
  // 看盘页打开后本 hook 停用，由 PoolQuoteView 接管 F5 在分时 / K 线之间切换。
  useF5Shortcut(() => {
    // 弹层打开时让路，避免在对话框背后切换页面
    if (deployOpen || evidenceOpen || diffOpen) return
    const row = detailMember
      ?? members.find((m) => m.code === selected[0])
      ?? sortedMembers.find((m) => m.instrument_id && !m.unresolved)
      ?? null
    if (!row) {
      toast.warning('当前池没有可查看的标的')
      return
    }
    openWorkspace(row, 'intraday')
  }, quoteMember === null)

  const openEvidence = async () => {
    if (!canViewEvidence(lane)) return
    try {
      setEvidence(await fetchEvidence(poolId, queryDate))
      setEvidenceOpen(true)
    } catch (err) {
      toast.error(`证据不可用: ${err instanceof Error ? err.message : err}`)
    }
  }

  const openDiff = async () => {
    if (!canCompareLayer(lane)) return
    const right = poolId
    const left = node?.upstream?.[0]
    if (!left) {
      toast.error('没有上一层可对比')
      return
    }
    try {
      const body = await fetchDiff(left, right, queryDate)
      setDiffRows({ entered: body.entered, stayed: body.stayed, exited: body.exited })
      setDiffOpen(true)
    } catch (err) {
      toast.error(`对比失败: ${err instanceof Error ? err.message : err}`)
    }
  }

  const openDiffAgainst = async (left: string, right: string, title?: string) => {
    try {
      const body = await fetchDiff(left, right, queryDate)
      setDiffRows({ entered: body.entered, stayed: body.stayed, exited: body.exited })
      setDiffOpen(true)
    } catch (err) {
      toast.error(`${title ?? '对比'}失败: ${err instanceof Error ? err.message : err}`)
    }
  }

  const startDeploy = async () => {
    if (!current || !canDeploy({ lane, poolId, isHistory: history, role, empty: current.empty, membersTruncated })) return
    setLiveGate(await fetchLiveGate())
    try {
      setDeployPreview(await fetchDeployPreview(poolId, date))
    } catch {
      // T3 审计 (2026-09-15): 预览拉取失败必须阻止部署 —— deployPreview=null 会让
      // expected_hash 缺失提交, 后端对缺失 expected_hash 不做 HashConflict 校验,
      // 「加载成分→勾选→提交」间隙被重算的源池可无冲突部署陈旧名单 (fail-open)。
      setDeployPreview(null)
      toast.error('部署预览拉取失败，已阻止打开部署（防陈旧名单绕过冲突校验），请重试')
      return
    }
    setDeployOpen(true)
  }

  const useAsBacktest = () => {
    if (msHistoricalReadonly || !canUseBacktest(lane)) return
    const rows = selected.length ? members.filter((m) => selected.includes(m.code)) : members
    const codes = rows.map((m) => m.instrument_id || m.code).filter(Boolean)
    writePoolBacktestPrefill({ codes, date, poolId })
    // 展示链审计 2026-09-16 (POOL-F-01 连带 / 独立审计 B-2): toast 口径须反映
    // 回测宇宙**实际可用**的标的数 —— 旧实现用写入前的 codes.length，无法判定
    // 交易所而被 fail-close 的代码对用户不可见（显示 N 只，实际用到 M<N 只）。
    const { symbols, dropped } = prefillUniverseSelection({ codes })
    if (dropped.length) {
      toast.warning(`已预填 ${symbols.length} 只，${dropped.length} 只因无法判定交易所已跳过`)
    } else {
      toast.success(`已预填回测标的 ${symbols.length} 只`)
    }
    onSwitchView?.('backtest')
  }

  const reviewDeploy = async () => {
    if (!current || !canReviewDeploy({
      poolId, isHistory: history, role, reviewPending: Boolean(current.review_pending),
    })) return
    const ok = await confirm({
      title: '复核当日部署',
      message: '第二管理员确认后，D1 才会消费这份 pending 名单。',
      confirmLabel: '复核放行',
      variant: 'destructive',
    })
    if (!ok) return
    try {
      await postDeployReview(date, current.content_hash)
      toast.success('已复核为 active')
      void loadCatalog()
      void loadTable(poolId)
    } catch (err) {
      toast.error(`复核失败: ${err instanceof Error ? err.message : err}`)
    }
  }

  const refreshDeployPreview = useCallback((codes: string[], mode: 'replace' | 'union') => {
    void fetchDeployPreview(poolId, date, { mode, codes })
      .then(setDeployPreview)
      .catch(() => setDeployPreview(null))
  }, [poolId, date])

  const submitDeploy = async (codes: string[], mode: 'replace' | 'union', overrides: string[], nextDay: boolean) => {
    setDeployOpen(false)
    const targetDate = nextDay ? nextTradingDayYmdCst() : date
    if (nextDay) {
      const ack = await confirm({
        title: '今日 D1 已判定',
        message: '本次部署对今日无效，自下一交易日生效。撤销不会平掉已按该名单建立的仓位。',
        confirmLabel: '仍然部署（次日）',
        variant: 'destructive',
      })
      if (!ack) return
    }
    if (overrides.length) {
      const ok = await confirm({
        title: '仍要部署不可投标的？',
        message: `已勾选 ${overrides.length} 只红项。部署不会下单，但会改变 D1/Worker 候选域。`,
        confirmLabel: '仍然部署',
        variant: 'destructive',
      })
      if (!ok) return
    }
    const gateUnknown = liveGate == null
    const liveOn = liveGate?.allow_live_trading === true
    const ok = await confirm({
      title: '确认部署到实盘候选',
      message: [
        '不会下单，但会改变 D1/Worker 候选域。',
        liveOn ? '当前实盘门控已开启，请再次确认。' : '',
        gateUnknown ? '门控状态未知，不按 dry-run 处理。' : '',
        '撤销不会平掉已按该名单建立的仓位。',
      ].filter(Boolean).join('\n'),
      confirmLabel: '部署',
      variant: 'destructive',
    })
    if (!ok) return
    try {
      // 独立审计 nit (2026-09-15): 对话框已打开期间预览刷新失败会置
      // deployPreview=null, 同日路径 resolveDeployExpectedHash(null)=undefined
      // 提交即绕过 HashConflict —— 提交前兜底重取一次, 仍失败 fail-closed 中止。
      let resolved = deployPreview
      if (resolved == null) {
        try {
          resolved = await fetchDeployPreview(poolId, targetDate, { mode, codes })
        } catch {
          toast.error('部署预览不可用，已中止部署（防无冲突校验提交），请重试')
          return
        }
      }
      let expected = resolveDeployExpectedHash(resolved)
      if (nextDay) {
        try {
          const nextPreview = await fetchDeployPreview(poolId, targetDate, { mode, codes })
          expected = resolveDeployExpectedHash(nextPreview)
        } catch {
          // T3 审计 (2026-09-15): 次日预览失败必须中止 —— expected=undefined 提交
          // 会绕过后端 HashConflict 校验 (同 startDeploy 闸, fail-closed)
          toast.error('次日部署预览拉取失败，已中止部署（防无冲突校验提交），请重试')
          return
        }
      }
      await postDeploy({
        pool_id: poolId,
        date: targetDate,
        mode,
        codes,
        expected_hash: expected,
        source_content_hash: current?.content_hash,
        tradability_overrides: overrides,
      })
      toast.success('已写入 chain.deployed')
      if (nextDay) { setDate(targetDate); setExplicitDate(true) }
      changeLane('live_candidate', 'chain.deployed')
    } catch (err) {
      toast.error(`部署失败: ${err instanceof Error ? err.message : err}`)
    }
  }

  const openPrevious = async () => {
    if (!current || !canViewPrevious({
      poolId, exists: current.exists, hasPrevious: Boolean(current.has_previous),
    })) return
    try {
      const body = await fetchDeployPrevious(date)
      if (!body.available) {
        toast.error(body.reason ?? '没有上一版')
        return
      }
      const toRow = (code: string) => ({
        code,
        instrument_id: null,
        tradability: { state: 'unknown' as const, label: '未知', reasons: [] },
      })
      setDiffRows({
        entered: (body.entered ?? []).map(toRow),
        stayed: (body.stayed ?? []).map(toRow),
        exited: (body.exited ?? []).map(toRow),
      })
      setDiffOpen(true)
    } catch (err) {
      toast.error(`上一版不可用: ${err instanceof Error ? err.message : err}`)
    }
  }

  const revoke = async () => {
    if (!current || !canRevoke({ poolId, isHistory: history, role, exists: current.exists })) return
    const ok = await confirm({
      title: '撤销当日部署',
      message: '撤销只回退候选域，不会平掉已按该名单建立的仓位。可用「查看持仓」核对现有仓。',
      confirmLabel: '撤销',
      variant: 'destructive',
    })
    if (!ok) return
    try {
      await postRevoke(date)
      toast.success('已归档并撤销')
      void loadCatalog()
      void loadTable(poolId)
    } catch (err) {
      toast.error(`撤销失败: ${err instanceof Error ? err.message : err}`)
    }
  }

  const quoteIndex = quoteMember ? quoteOrder.findIndex((m) => m.code === quoteMember.code) : -1

  return (
    <div className="h-full min-h-0">
    <div ref={poolContentRef} hidden={quoteMember !== null} className="h-full">
    <div className="flex h-full flex-col overflow-hidden bg-background" data-testid="pools-view">
      <header className="shrink-0 border-b bg-card px-4 py-3">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <div className="flex min-w-0 items-center gap-2">
            <div className="min-w-0">
              <h2 className="truncate text-lg font-semibold tracking-tight">股票池</h2>
              <p className="text-[11px] text-muted-foreground">一等工作台 · 候选、仿真与研究名单统一观察</p>
            </div>
            <DshReviewBadge />
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <label className="flex items-center gap-2 rounded-md border bg-background px-2 py-1 text-xs">
              <span className="text-muted-foreground">交易日</span>
              <input
                type="date"
                className="bg-transparent text-xs outline-none"
                value={`${date.slice(0, 4)}-${date.slice(4, 6)}-${date.slice(6, 8)}`}
                onChange={(e) => {
                  const nextDate = e.target.value.replaceAll('-', '')
                  setDate(nextDate)
                  setExplicitDate(true)
                  syncUrl({ date: nextDate })
                }}
                aria-label="交易日"
              />
            </label>
            {!history && !connected ? (
              <span
                data-testid="quotes-offline-badge"
                title="行情 WebSocket 未连接，价格 / 涨跌幅暂不可用"
                className="inline-flex items-center gap-1 rounded-full border border-destructive/40 bg-destructive/10 px-2 py-1 text-[10px] text-destructive"
              >
                <WifiOff className="h-3 w-3" /> 行情离线
              </span>
            ) : null}
            {history || bcCurrentReadonly ? <span className="rounded-full border border-amber-500/40 bg-amber-500/10 px-2 py-1 text-[10px] text-amber-700 dark:text-amber-400">{msCompositeBlocked ? '来源异常只读' : bcCurrentReadonly ? '降级只读' : '历史只读'}</span> : null}
            {poolQuotes.failed ? <button type="button" className="rounded-md border border-destructive/40 px-2 py-1 text-xs text-destructive" onClick={poolQuotes.retry}>行情加载失败，点击重试</button> : null}
            <button type="button" title={refreshing ? '正在刷新目录和成分' : '刷新目录和成分'} aria-busy={refreshing} disabled={refreshing} className="inline-flex items-center gap-1 rounded-md border bg-background px-3 py-1.5 text-xs font-medium shadow-sm hover:bg-muted disabled:cursor-wait disabled:opacity-60" onClick={() => { poolQuotes.retry(); void refresh() }}>
              <RefreshCw className={cn('h-3.5 w-3.5', refreshing && 'animate-spin')} /> 刷新
            </button>
          </div>
        </div>
        <div className="mt-3 overflow-x-auto pb-0.5">
          <LaneSwitch value={lane} onChange={changeLane} />
        </div>
      </header>
      {stCoreReviewReadonly && current ? (
        <div role="status" className="shrink-0 border-b border-amber-500/50 bg-amber-500/10 px-4 py-2 text-xs text-amber-800 dark:text-amber-300">
          <strong>{current.review_unavailable === true
            ? '短线核心池首签不可用，当前仅供研究只读。'
            : current.retained_core_source_date
              ? '短线核心池上一业务日初筛缺失，沿用最近有效核心池，当前仅供研究只读。'
              : '短线核心池上一业务日初筛缺失，当前仅供研究只读。'}</strong>
          {' '}市场档：{current.env_stage ?? '未知'}；
          {current.retained_core_source_date
            ? `${current.review_unavailable === true ? '保留' : '沿用'}核心池来源日 ${current.retained_core_source_date}${typeof current.carried_trading_days === 'number' ? `（已沿用 ${current.carried_trading_days} 个交易日）` : ''}，成员待复核。`
            : current.carry_stale_source_date
              ? `最近有效核心池 ${current.carry_stale_source_date} 超过沿用上限 ${current.carry_limit_trading_days ?? '?'} 个交易日，暂无有效池。`
              : '暂无有效历史池。'}
          {' '}原因：{current.review_failure_reason}。新增准入、提升与执行均禁止。
        </div>
      ) : null}
      {/* bc 环境条 (SPEC 20260912 §7.1): 环境档位/系数随 bc_primary 载荷同行,
          由后端透出到 engine_watched_note; 载荷缺 env 块时该行不追加 (宁缺勿编造) */}
      <div className="flex shrink-0 items-center justify-between gap-2 border-b bg-muted/30 px-4 py-1.5 text-[11px] text-muted-foreground">
        <span>{LANE_BANNER[lane]}{lane === 'bc' && current?.engine_watched_note ? ` · ${current.engine_watched_note}` : null}</span>
        {staleHash ? (
          <button type="button" className="rounded border border-amber-500/40 px-2 py-0.5 text-[11px] text-amber-700 dark:text-amber-400" onClick={() => { void loadTable(poolId) }}>
            池已更新，重新载入
          </button>
        ) : null}
      </div>
      <PoolOverviewStrip
        node={current ?? null}
        members={memberViewStale ? [] : members}
        total={memberViewStale ? 0 : membersTotal}
        history={history}
        connected={connected}
        stale={membersPoolId !== poolId || memberViewStale}
      />

      <div className="grid min-h-0 flex-1 grid-cols-[minmax(220px,260px)_minmax(0,1fr)_minmax(280px,340px)] overflow-hidden">
        <aside className="flex min-h-0 flex-col overflow-hidden border-r bg-card/80">
          {lane === 'live_candidate' ? <PoolFunnelBar {...funnel} /> : null}
          {lane === 'sim' ? (
            <SimFamilyTabs
              value={simFamily}
              accounts={simAccounts}
              onViewAccount={canViewSimAccount(lane, history) ? () => { onSwitchView?.('positions') } : undefined}
              onChange={(f) => { setSimFamily(f); const first = nodes.find((n) => n.family === f); if (first) setPoolId(first.pool_id) }}
            />
          ) : null}
          <div className="min-h-0 flex-1 overflow-y-auto">
            <PoolCatalogTree nodes={visibleNodes} selectedId={poolId} onSelect={setPoolId} lane={lane} />
          </div>
        </aside>

        <main className="flex min-h-0 min-w-0 flex-col overflow-hidden bg-background/70">
          <div className="flex shrink-0 flex-wrap items-center gap-1.5 border-b bg-card px-3 py-2">
            <div className="relative mr-1 min-w-[12rem] flex-1 sm:flex-none">
              <Search className="absolute left-2 top-2 h-3.5 w-3.5 text-muted-foreground" />
              <input
                ref={searchInputRef}
                className="w-full rounded-md border bg-background py-1.5 pl-7 pr-2 text-xs outline-none ring-offset-background focus:ring-2 focus:ring-ring/30"
                placeholder="搜索代码或名称"
                aria-label="搜索成分代码"
                value={query}
                onChange={(e) => setQuery(e.target.value)}
              />
            </div>
            <label className="inline-flex items-center gap-1 rounded-md border bg-background px-2 py-1.5 text-[11px] text-muted-foreground">
              <input type="checkbox" className="accent-primary" checked={onlyTradable} onChange={(e) => setOnlyTradable(e.target.checked)} />
              仅看可投
            </label>
            <button
              type="button"
              aria-pressed={priceFilter === 'up'}
              className={cn('rounded-md border px-2 py-1.5 text-[11px]', priceFilter === 'up' ? 'border-up/40 bg-up/10 text-up' : 'text-muted-foreground')}
              onClick={() => setPriceFilter((cur) => (cur === 'up' ? '' : 'up'))}
            >
              仅看涨
            </button>
            <button
              type="button"
              aria-pressed={priceFilter === 'down'}
              className={cn('rounded-md border px-2 py-1.5 text-[11px]', priceFilter === 'down' ? 'border-down/40 bg-down/10 text-down' : 'text-muted-foreground')}
              onClick={() => setPriceFilter((cur) => (cur === 'down' ? '' : 'down'))}
            >
              仅看跌
            </button>
            {quoteSortActive && (
              <button
                type="button"
                aria-pressed={liveResort}
                title={liveResort ? '行情变化即按新值重排（每秒至多一次）；点击冻结当前顺序' : '顺序已冻结，行情变化时提示「重排」；点击恢复实时重排'}
                className={cn('rounded-md border px-2 py-1.5 text-[11px]', liveResort ? 'border-primary/40 bg-primary/10 text-primary' : 'text-muted-foreground')}
                onClick={() => {
                  const next = !liveResort
                  setLiveResort(next)
                  safeSetLs(LIVE_RESORT_LS, next ? '1' : '0')
                  if (next) {
                    // 恢复实时：立即按当前行情重排一次，清掉冻结期的提示
                    setSortQuoteSnapshot(captureQuoteSnapshot(sort?.key ?? null))
                    setSortStale(false)
                  }
                }}
              >
                实时重排
              </button>
            )}
            <button type="button" className="rounded border px-2 py-0.5 text-[11px]" disabled={!canAddWatchlist({ isHistory: history, lane })} onClick={() => { void addWatchlist() }}>加入自选</button>
            <button type="button" className="rounded border px-2 py-0.5 text-[11px]" disabled={memberViewStale} onClick={exportCsv}>导出 CSV</button>
            {canViewEvidence(lane) ? <button type="button" className="rounded border px-2 py-0.5 text-[11px]" onClick={() => { void openEvidence() }}>池证据</button> : null}
            {canCompareLayer(lane) ? <button type="button" className="rounded border px-2 py-0.5 text-[11px]" onClick={() => { void openDiff() }}>对比上一层</button> : null}
            {canCompareHighPool(lane, current?.family ?? '') ? (
              <button type="button" className="rounded border px-2 py-0.5 text-[11px]" onClick={() => { void openDiffAgainst(poolId, 'chain.high', '对比实盘高级池') }}>对比实盘高级池</button>
            ) : null}
            {!msHistoricalReadonly && canUseBacktest(lane) ? (
              <button type="button" className="rounded border px-2 py-0.5 text-[11px]" onClick={useAsBacktest}>用作回测标的</button>
            ) : null}
            {canViewSimAccount(lane, history) ? (
              <button type="button" className="rounded border px-2 py-0.5 text-[11px]" onClick={() => { onSwitchView?.('positions') }}>查看仿真账户</button>
            ) : null}
            {canDeploy({ lane, poolId, isHistory: history, role, empty: current?.empty ?? true, membersTruncated }) ? (
              <button type="button" className="rounded border px-2 py-0.5 text-[11px]" onClick={() => { void startDeploy() }}>部署到实盘候选</button>
            ) : null}
            {canReviewDeploy({ poolId, isHistory: history, role, reviewPending: Boolean(current?.review_pending) }) ? (
              <button type="button" className="rounded border px-2 py-0.5 text-[11px]" onClick={() => { void reviewDeploy() }}>复核部署</button>
            ) : null}
            {canViewPrevious({
              poolId, exists: current?.exists ?? false, hasPrevious: Boolean(current?.has_previous),
            }) ? (
              <button type="button" className="rounded border px-2 py-0.5 text-[11px]" onClick={() => { void openPrevious() }}>查看上一版</button>
            ) : null}
            {canRevoke({ poolId, isHistory: history, role, exists: current?.exists ?? false }) ? (
              <button type="button" className="rounded border px-2 py-0.5 text-[11px]" onClick={() => { void revoke() }}>撤销当日部署</button>
            ) : null}
            {canRevoke({ poolId, isHistory: history, role, exists: current?.exists ?? false }) ? (
              <button type="button" className="rounded border px-2 py-0.5 text-[11px]" onClick={() => { onSwitchView?.('positions') }}>查看持仓</button>
            ) : null}
            {lane === 'sim' && role !== 'admin' ? <span className="text-[10px] text-muted-foreground">部署仅管理员可见</span> : null}
            <select className="rounded border bg-background px-1 py-0.5 text-[11px]" value={gradeFilter} onChange={(e) => setGradeFilter(e.target.value)}>
              <option value="">分级</option>
              <option value="S">S</option>
              <option value="A">A</option>
              <option value="B">B</option>
              <option value="C">C</option>
            </select>
            <select className="rounded border bg-background px-1 py-0.5 text-[11px]" value={admittedFilter} onChange={(e) => setAdmittedFilter(e.target.value)}>
              <option value="">准入</option>
              <option value="true">已准入</option>
              <option value="false">未准入</option>
            </select>
            <select className="rounded border bg-background px-1 py-0.5 text-[11px]" value={reviewFilter} onChange={(e) => setReviewFilter(e.target.value)}>
              <option value="">评审</option>
              <option value="true">需评审</option>
              <option value="false">无需</option>
            </select>
            <select className="rounded border bg-background px-1 py-0.5 text-[11px]" value={vetoFilter} onChange={(e) => setVetoFilter(e.target.value)}>
              <option value="">否决</option>
              <option value="true">已否决</option>
              <option value="false">未否决</option>
            </select>
          </div>
          {stPosthoc ? (
            <div role="status" className="border border-amber-500/50 bg-amber-500/10 px-3 py-2 text-sm">
              <strong>事后补评，非当时结论</strong> · 截止时点 {current?.posthoc_as_of ?? '未知'}；仅供复盘查看，禁止执行、晋级或作为次日推导输入。
              {current?.real_production ? (
                <details className="mt-1">
                  <summary className="cursor-pointer">当日真实生产件：降级（{current.real_production.reason}）· 点开查看原件</summary>
                  <div className="mt-1 text-xs">
                    <div>状态 {current.real_production.status} · 版本 {current.real_production.snapshot_id ?? '未知'} · 生成于 {current.real_production.generated_at ?? '未知'}</div>
                    <div className="break-all">原件 {current.real_production.path ?? '未知'}</div>
                    {current.real_production.entries.length === 0
                      ? <div>原件无条目</div>
                      : current.real_production.entries.map((entry) => (
                        <div key={entry.code}>{entry.code} · {entry.admitted === true ? '准入' : '未准入'}{entry.notes ? ` · ${entry.notes}` : ''}</div>
                      ))}
                  </div>
                </details>
              ) : null}
            </div>
          ) : bcCurrentReadonly && bcCurrentReasons ? (
            <div role="status" className="border border-amber-500/50 bg-amber-500/10 px-3 py-2 text-sm">
              <strong>数据降级</strong> · {bcCarriedDay
                ? `当前沿用 ${bcCarriedDay} 的降级产物（当日扫描尚未产出）`
                : '当日扫描降级'}，成员仅供研究，禁止执行或晋级。
              {bcCurrentReasons.map((reason, index) => <div key={index}>{reason}</div>)}
              <div className="text-xs">{bcDegradeHint(bcCurrentReasons)}{bcCarriedDay ? ' 当日新扫描产出后将自动刷新。' : ''}</div>
              <button type="button" className="mt-1 rounded border px-2 py-0.5 text-xs" onClick={() => { void loadTable(poolId) }}>重新载入</button>
            </div>
          ) : bcResearchReasons ? (
            <div role="status" className="border border-amber-500/50 bg-amber-500/10 px-3 py-2 text-sm">
              <strong>数据降级</strong> · 历史回补，仅供研究，禁止执行或晋级。
              {bcResearchReasons.map((reason, index) => <div key={index}>{reason}</div>)}
            </div>
          ) : msCompositeReadonly ? (
            <div role="status" className="border border-amber-500/50 bg-amber-500/10 px-3 py-2 text-sm">
              部分来源可读，仅供查看，禁止执行或回测。
              {current?.source_errors?.map((error) => (
                <div key={error.role}>{error.role === 'daily' ? '日线' : error.role === 'weekly' ? '周线' : error.role}：{error.status} {error.reason ?? '原因未知'}</div>
              ))}
            </div>
          ) : msHistoricalReadonly ? (
            <div role="status" className="border border-amber-500/50 bg-amber-500/10 px-3 py-2 text-sm">
              历史快照只读：趋势池来源日期 {current?.trend_source_date}；请求日期 {date}。
              当日日线池缺失，不代表当日生产成功，不能作为当前执行或回测输入。
              {current?.composite_sources?.some((source) => source.role === 'weekly' && source.status === 'STALE') ? '周线来源已陈旧，仅供诊断。' : null}
            </div>
          ) : null}
          <div className="min-h-0 flex-1 overflow-hidden">
            {nodeVersionMismatch ? (
              <EmptyState
                icon={AlertTriangle}
                title="成员快照已更新"
                description="目录与成员响应的发布身份不一致，旧成员暂不展示；重新载入当前池以取得同一版本。"
                action={<button type="button" className="rounded border px-2 py-1 text-xs" onClick={() => { void refresh() }}>重新载入</button>}
              />
            ) : snapshotMismatch ? (
              <EmptyState
                icon={AlertTriangle}
                title="快照版本不匹配"
                description="当日扫描与落盘快照不一致，已按 fail-closed 拒读旧准入；重试不会改变结果，等待下一次扫描产出。"
              />
            ) : kind === 'error' ? (
              <EmptyState
                icon={AlertTriangle}
                title="加载失败"
                description={`${current?.load_error ?? '读盘失败'}${retryCount >= RETRY_BACKOFF_MS.length ? '（自动重试已用尽，请手动重试）' : ''}`}
                action={<button type="button" className="rounded border px-2 py-1 text-xs" onClick={() => { setRetryCount(0); void loadTable(poolId) }}>重试</button>}
              />
            ) : kind === 'degraded' ? (
              <EmptyState
                icon={AlertTriangle}
                title={stCoreAwaitingSecondSign ? '核心池待第二签' : '数据降级'}
                description={stCoreAwaitingSecondSign
                  ? '本日核心池已生成，但尚未完成第二签人工审批；未签署成员不作为准入、执行或回测依据。审批完成后本页自动更新，重试不会改变结果。'
                  : isSnapshotMismatch(current?.note)
                  ? '当日扫描与落盘快照不一致，已按 fail-closed 拒读旧准入，等待下一次扫描产出。'
                  : bcCurrentReasons?.length
                    ? `${bcCarriedDay ? `当前沿用 ${bcCarriedDay} 的降级产物。` : ''}${bcCurrentReasons.join('；')}。${bcDegradeHint(bcCurrentReasons)}`
                    : current?.source_errors?.length
                      ? current.source_errors.map((error) => `${error.role === 'daily' ? '日线' : error.role === 'weekly' ? '周线' : error.role}：${error.status} ${error.reason ?? '原因未知'}`).join('；')
                      : '数据源降级，本日结果未通过完整性核验。'}
                action={<button type="button" className="rounded border px-2 py-1 text-xs" onClick={() => { void loadTable(poolId) }}>{stCoreAwaitingSecondSign || bcCurrentReasons ? '重新载入' : '重试'}</button>}
              />
            ) : kind === 'missing' ? (
              <EmptyState icon={Inbox} title="本日尚未产出" description="对应批处理尚未落盘，不等于错误。" />
            ) : kind === 'empty' && bcWatchStale ? (
              <EmptyState
                icon={AlertTriangle}
                title="研究批未更新，暂无存量成员"
                description={`研究批${current?.research_failure_reason ? `失败：${current.research_failure_reason}` : '当日未产出'}；无法确认「真无标的」，不是合法空池。`}
              />
            ) : kind === 'empty' && current?.empty_reason === 'all_exited' && current.recent_exits?.length ? (
              <EmptyState
                icon={Inbox}
                title="观察池当前无在册成员"
                description={`最近退出：${current.recent_exits.map((item) => `${item.code} · ${item.exit_reason ?? '原因未记录'}`).join('；')}。这些条目已按规则退出，不会被自动恢复。`}
              />
            ) : kind === 'empty' ? (
              <EmptyState
                icon={Inbox}
                title={stCoreReviewReadonly && !current?.retained_core_source_date ? '暂无有效池' : stCoreReviewReadonly ? '当前没有有效成员' : '空池合法'}
                description={stCoreReviewReadonly
                  ? current?.retained_core_source_date
                    ? `最后有效核心池来源日 ${current.retained_core_source_date}；成员已退出或当前没有可展示成员。该状态不产生准入或执行资格。`
                    : '评审故障发生时没有可验证的历史核心池，不能生成当前成员或执行资格。'
                  : poolId === 'watchlist'
                    ? '本地自选为空。引擎订阅为运行期缓存，不在此展示。'
                    : '退潮日或筛选后 0 只是正确结果。'}
              />
            ) : tableKind === 'no_match' ? (
              <EmptyState
                icon={Search}
                title="当前筛选条件下无匹配"
                description="数据已加载完整，但被本地筛选条件滤空。与「空池合法」不同 —— 清除筛选即可恢复。"
                action={(
                  <button
                    type="button"
                    className="rounded border px-2 py-1 text-xs"
                    onClick={() => { setQuery(''); setDebouncedQuery(''); setPriceFilter('') }}
                  >
                    清除筛选
                  </button>
                )}
              />
            ) : (
              <>
              {membersTruncated && (
                <div className="mb-1 rounded border border-amber-500/40 bg-amber-500/10 px-2 py-1 text-xs text-amber-600 dark:text-amber-400">成分总数超过 500，仅显示前 500 条；「部署到实盘候选」已禁用（防未显示成分被替换移除）。</div>
              )}
              {sortStale && !liveResort && (
                <div className="mb-1 flex items-center gap-2 rounded border border-border bg-muted/40 px-2 py-1 text-[11px] text-muted-foreground">
                  <span>排序键已随行情变化，为防跳行未自动重排</span>
                  <button
                    type="button"
                    className="rounded border px-1.5 py-0.5"
                    onClick={() => {
                      // §4.1：重排 = 重新取行情快照 + 清除过期提示
                      setSortQuoteSnapshot(captureQuoteSnapshot(sort?.key ?? null))
                      setSortStale(false)
                    }}
                  >
                    重排
                  </button>
                </div>
              )}

              {showSkeleton ? (
                <PoolTableSkeleton rows={Math.min(sortedMembers.length || 20, 20)} columns={columns} />
              ) : (
                <PoolMembersTable
                  rows={sortedMembers}
                  selectedCodes={selected}
                  onSelect={onSelectRow}
                  onToggleSelectRow={(code) => {
                    // §4.7 补全（G8 审计 P3）：Space 的契约是「切换选中态（多选）」。
                    // 旧实现借道 onSelect（伪造无修饰键事件）必然落入「单选替换」分支，
                    // 还会顺带打开详情抽屉；真 toggle 不动详情面板（Enter 才开）。
                    setSelected((cur) => (cur.includes(code) ? cur.filter((c) => c !== code) : [...cur, code]))
                  }}
                  onOpen={openWorkspace}
                  lane={lane}
                  columns={columns}
                  todayYmd={todayYmdCst()}
                  poolGeneratedAt={current?.generated_at ?? null}
                  inSession={!history && session}
                  stale={tableStale || memberViewStale}
                  sort={sort}
                  onSortChange={(next) => {
                    // §4.1：切换排序键时按需（行情派生列）取快照并清过期标记
                    setSort(next)
                    setSortStale(false)
                    setSortQuoteSnapshot(captureQuoteSnapshot(next?.key ?? null))
                    syncUrl({ sort: next?.key ?? null, dir: next?.dir ?? null })
                  }}
                  focusSearch={() => { searchInputRef.current?.focus() }}
                  onVisibleChange={poolQuotes.reportVisible}
                  reveal={revealRow}
                  actions={{
                    addWatchlist: () => { void addWatchlist() },
                    exportCsv,
                    openWorkspace,
                    useBacktest: !memberViewStale && !msHistoricalReadonly && canUseBacktest(lane) ? useAsBacktest : undefined,
                    compareLayer: canCompareLayer(lane) ? () => { void openDiff() } : undefined,
                    compareHigh: canCompareHighPool(lane, current?.family ?? '')
                      ? () => { void openDiffAgainst(poolId, 'chain.high') }
                      : undefined,
                    viewSimAccount: canViewSimAccount(lane, history)
                      ? () => { onSwitchView?.('positions') }
                      : undefined,
                    viewEvidence: canViewEvidence(lane) ? () => { void openEvidence() } : undefined,
                    deploy: canDeploy({ lane, poolId, isHistory: history, role, empty: current?.empty ?? true, membersTruncated })
                      ? () => { void startDeploy() }
                      : undefined,
                    revoke: canRevoke({ poolId, isHistory: history, role, exists: current?.exists ?? false })
                      ? () => { void revoke() }
                      : undefined,
                  }}
                />
              )}
              </>
            )}
          </div>
        </main>

        <aside className="flex min-h-0 flex-col overflow-hidden border-l bg-card/80">
          <div className="min-h-0 flex-1 overflow-y-auto">
            <PoolMemberDetail node={current ?? null} member={detailMember} traces={traces} lane={lane} simAccount={execBinding} />
          </div>
        </aside>
      </div>

      <PoolEvidenceDrawer open={evidenceOpen} onClose={() => setEvidenceOpen(false)} data={evidence} />
      <PoolDiffDialog
        open={diffOpen}
        onClose={() => setDiffOpen(false)}
        title={poolId === 'chain.deployed' && current?.has_previous ? '上一版对比' : '层间对比'}
        {...diffRows}
      />
      <PoolDeployDialog
        open={deployOpen}
        sourceLabel={current?.label ?? poolId}
        members={members}
        liveGate={liveGate}
        d1LikelyDone={!history && d1LikelyDoneCst()}
        preview={deployPreview}
        onCancel={() => setDeployOpen(false)}
        onSubmit={(codes, mode, overrides, nextDay) => { void submitDeploy(codes, mode, overrides, nextDay) }}
        onPreviewChange={refreshDeployPreview}
      />
      <ConfirmDialog />
    </div>
    </div>
    {quoteMember?.instrument_id ? (
      <Suspense fallback={<div className="flex h-full flex-col items-center justify-center gap-3 text-sm text-muted-foreground"><span>正在加载行情图表…</span><button type="button" onClick={closeQuote}>返回股票池</button></div>}>
        <PoolQuoteView
          member={quoteMember}
          sourceLabel={current?.label ?? poolId}
          onBack={closeQuote}
          initialMode={quoteInitialMode}
          position={quoteIndex >= 0 ? { index: quoteIndex + 1, total: quoteOrder.length } : undefined}
          onStep={(delta) => {
            const next = quoteOrder[quoteIndex + delta]
            if (next) showQuote(next)
          }}
        />
      </Suspense>
    ) : null}
    </div>
  )
}
