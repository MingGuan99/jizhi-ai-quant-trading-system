import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import type {
  CatalogResponse,
  DeployPreview,
  DshReviewStatus,
  EvidenceResponse,
  Lane,
  MembersResponse,
  PoolMember,
  PoolNode,
  SimAccountRow,
} from './poolTypes'

async function getJson<T>(path: string): Promise<T> {
  const res = await fetch(apiUrl(path), { credentials: 'include', headers: await authHeaders() })
  if (await handleAuthError(res)) throw new Error('unauthorized')
  if (!res.ok) {
    const detail = await res.text()
    throw new Error(detail || `HTTP ${res.status}`)
  }
  return res.json() as Promise<T>
}

export async function fetchCatalog(date: string | undefined, lane?: Lane): Promise<CatalogResponse> {
  const q = new URLSearchParams()
  if (date) q.set('date', date)
  if (lane) q.set('lane', lane)
  return getJson(`/api/pools/catalog?${q.toString()}`)
}

export async function fetchMembers(
  pool: string,
  date: string | undefined,
  opts?: {
    tradability?: string
    limit?: number
    offset?: number
    grade?: string
    admitted?: string
    needs_review?: string
    veto?: string
    /** 行情仓库没有行情的成分，由后端走快照旁路评估可投性（当日视图开启） */
    snapshot_quotes?: boolean
  },
): Promise<MembersResponse> {
  const q = new URLSearchParams({ pool })
  if (date) q.set('date', date)
  if (opts?.tradability) q.set('tradability', opts.tradability)
  if (opts?.limit) q.set('limit', String(opts.limit))
  if (opts?.offset) q.set('offset', String(opts.offset))
  if (opts?.grade) q.set('grade', opts.grade)
  if (opts?.admitted) q.set('admitted', opts.admitted)
  if (opts?.needs_review) q.set('needs_review', opts.needs_review)
  if (opts?.veto) q.set('veto', opts.veto)
  if (opts?.snapshot_quotes) q.set('snapshot_quotes', 'true')
  return getJson(`/api/pools/members?${q.toString()}`)
}

/** `date` 省略 = 默认视图：服务端逐池取使用日 T 与来源日 D，与目录/成员页同口径（RD-09）。 */
export async function fetchMember(code: string, date?: string): Promise<{
  code: string
  instrument_id: string | null
  pools: PoolMember[]
  tradability: { state: string; label: string; reasons: string[] }
}> {
  const q = new URLSearchParams({ code })
  if (date) q.set('date', date)
  return getJson(`/api/pools/member?${q.toString()}`)
}

export async function fetchFunnel(date?: string): Promise<{
  date: string
  primary: PoolNode
  mid: PoolNode
  high: PoolNode
  rates: { primary_to_mid: number | null; mid_to_high: number | null; primary_to_high: number | null }
}> {
  return getJson(`/api/pools/funnel${date ? `?date=${encodeURIComponent(date)}` : ''}`)
}

export async function fetchDiff(left: string, right: string, date?: string): Promise<{
  entered: PoolMember[]
  stayed: PoolMember[]
  exited: PoolMember[]
  counts: { entered: number; stayed: number; exited: number }
}> {
  const q = new URLSearchParams({ left, right })
  if (date) q.set('date', date)
  return getJson(`/api/pools/diff?${q.toString()}`)
}

export async function fetchEvidence(pool: string, date?: string): Promise<EvidenceResponse> {
  const q = new URLSearchParams({ pool })
  if (date) q.set('date', date)
  return getJson(`/api/pools/evidence?${q.toString()}`)
}

export async function postDeploy(body: {
  pool_id: string
  date: string
  mode: 'replace' | 'union'
  codes?: string[]
  expected_hash?: string
  note?: string
  source_content_hash?: string
  tradability_overrides?: string[]
}): Promise<{ ok: boolean; deployed: { content_hash: string; version: number; today_d1_likely_done?: boolean } }> {
  const res = await fetch(apiUrl('/api/pools/deploy'), {
    method: 'POST',
    credentials: 'include',
    headers: await authHeaders(true),
    body: JSON.stringify(body),
  })
  if (await handleAuthError(res)) throw new Error('unauthorized')
  if (!res.ok) throw new Error((await res.text()) || `HTTP ${res.status}`)
  return res.json() as Promise<{ ok: boolean; deployed: Awaited<ReturnType<typeof postDeploy>>['deployed'] }>
}

export async function postRevoke(date: string): Promise<{ ok: boolean }> {
  const res = await fetch(apiUrl('/api/pools/deploy/revoke'), {
    method: 'POST',
    credentials: 'include',
    headers: await authHeaders(true),
    body: JSON.stringify({ date }),
  })
  if (await handleAuthError(res)) throw new Error('unauthorized')
  if (!res.ok) throw new Error((await res.text()) || `HTTP ${res.status}`)
  return res.json() as Promise<{ ok: boolean }>
}

export async function fetchLiveGate(): Promise<{ allow_live_trading: boolean; dry_run: boolean } | null> {
  try {
    return await getJson('/api/strategy/deploy/status')
  } catch {
    return null
  }
}

export async function fetchDeployPrevious(date: string): Promise<{
  available: boolean
  reason?: string
  retain_days?: number
  previous?: { version?: number; content_hash?: string; deployed_at?: string }
  current?: { version?: number; content_hash?: string }
  entered: string[]
  stayed: string[]
  exited: string[]
}> {
  return getJson(`/api/pools/deploy/previous?date=${encodeURIComponent(date)}`)
}

export async function fetchDeployPreview(
  pool: string,
  date: string,
  opts?: { mode?: 'replace' | 'union'; codes?: string[] },
): Promise<DeployPreview> {
  const q = new URLSearchParams({ pool, date, mode: opts?.mode ?? 'replace' })
  if (opts?.codes?.length) q.set('codes', opts.codes.join(','))
  return getJson(`/api/pools/deploy/preview?${q.toString()}`)
}

export async function postDeployReview(date: string, expectedHash: string): Promise<{ ok: boolean }> {
  const res = await fetch(apiUrl('/api/pools/deploy/review'), {
    method: 'POST',
    credentials: 'include',
    headers: await authHeaders(true),
    body: JSON.stringify({ date, expected_hash: expectedHash }),
  })
  if (await handleAuthError(res)) throw new Error('unauthorized')
  if (!res.ok) throw new Error((await res.text()) || `HTTP ${res.status}`)
  return res.json() as Promise<{ ok: boolean }>
}

export async function fetchSimAccounts(date?: string): Promise<{ accounts: SimAccountRow[] }> {
  const q = date ? `?date=${encodeURIComponent(date)}` : ''
  return getJson(`/api/nt-sim-accounts${q}`)
}

export async function fetchDshReviewStatus(): Promise<DshReviewStatus> {
  return getJson('/api/pools/dsh_review_status')
}
