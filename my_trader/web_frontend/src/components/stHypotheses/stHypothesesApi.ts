// R12-e O-1 裁决 B（2026-09-24 执行单元 E8）：st 假设台账 API。
//
// 后端契约零改动（`web_monitor/routers/intel_st.py`）：
//   读面 = 登录态（get_current_user）；写面 = admin（require_admin）。
// 走 `poolApi` 模式：`apiUrl` + `authHeaders()` + `handleAuthError`（401 登出，403 交给调用方 toast）。
//
// 端点：
//   GET  /api/intel/st/hypotheses?status=<四态>           → {hypotheses: HypothesisRow[]}
//   GET  /api/intel/st/hypotheses/{id}/status-log         → {status_log: StatusLogRow[]}
//   POST /api/intel/st/hypotheses/{id}/status  {status, reason}
//                                                          → StatusUpdateResult
//
// 数据链：st_review 批 19:36（edition="standard"）建档 ⇒ R12-E2 注册落地后客户机有数据；
// 开发机空库首请求建表返回空列表不炸。

import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'

export type HypothesisStatus = 'active' | 'falsified' | 'realized' | 'expired'

export const HYPOTHESIS_STATUSES: HypothesisStatus[] = [
  'active',
  'falsified',
  'realized',
  'expired',
]

export const HYPOTHESIS_STATUS_LABELS: Record<HypothesisStatus, string> = {
  active: '观察中',
  falsified: '已证伪',
  realized: '已兑现',
  expired: '已过期',
}

export interface HypothesisRow {
  hypothesis_id: string
  code: string
  thesis: string
  catalysts: unknown[]
  falsify: unknown[]
  play_type: string
  t2_mid: number | null
  t1_premium: number | null
  stop_ref: number | null
  created_at: string
  status: HypothesisStatus
}

export interface StatusLogRow {
  id: number
  hypothesis_id: string
  from_status: string
  to_status: string
  operator: string
  reason: string
  decided_at: string
}

export interface StatusUpdateResult {
  success: boolean
  hypothesis_id: string
  from_status: string
  status: string
  changed: boolean
  log_id: number | null
  decided_at: string | null
}

function isHypothesisStatus(v: unknown): v is HypothesisStatus {
  return typeof v === 'string' && (HYPOTHESIS_STATUSES as string[]).includes(v)
}

async function getJson<T>(path: string): Promise<T> {
  const res = await fetch(apiUrl(path), { credentials: 'include', headers: await authHeaders() })
  if (await handleAuthError(res)) throw new Error('unauthorized')
  if (!res.ok) throw new Error((await res.text()) || `HTTP ${res.status}`)
  return res.json() as Promise<T>
}

function isHypothesisRow(v: unknown): v is HypothesisRow {
  if (!v || typeof v !== 'object') return false
  const r = v as Record<string, unknown>
  return (
    typeof r.hypothesis_id === 'string' &&
    typeof r.code === 'string' &&
    typeof r.thesis === 'string' &&
    Array.isArray(r.catalysts) &&
    Array.isArray(r.falsify) &&
    typeof r.play_type === 'string' &&
    typeof r.created_at === 'string' &&
    isHypothesisStatus(r.status)
  )
}

export async function fetchHypotheses(status?: HypothesisStatus): Promise<HypothesisRow[]> {
  const q = status ? `?status=${encodeURIComponent(status)}` : ''
  const payload = await getJson<{ hypotheses: HypothesisRow[] }>(
    `/api/intel/st/hypotheses${q}`,
  )
  if (!payload || !Array.isArray(payload.hypotheses)) throw new Error('malformed payload')
  return payload.hypotheses.filter(isHypothesisRow)
}

export async function fetchStatusLog(hypothesisId: string): Promise<StatusLogRow[]> {
  const payload = await getJson<{ status_log: StatusLogRow[] }>(
    `/api/intel/st/hypotheses/${encodeURIComponent(hypothesisId)}/status-log`,
  )
  if (!payload || !Array.isArray(payload.status_log)) return []
  return payload.status_log
}

/** 提交状态流转。403（权限不够）由调用方 toast —— auth.ts 惯例：403 不踢下线。 */
export async function postStatusTransition(
  hypothesisId: string,
  status: HypothesisStatus,
  reason: string,
): Promise<StatusUpdateResult> {
  const res = await fetch(
    apiUrl(`/api/intel/st/hypotheses/${encodeURIComponent(hypothesisId)}/status`),
    {
      method: 'POST',
      credentials: 'include',
      headers: await authHeaders(true),
      body: JSON.stringify({ status, reason }),
    },
  )
  if (await handleAuthError(res)) throw new Error('unauthorized')
  if (!res.ok) {
    // G8 审计 P3：错误必须携带 HTTP 状态码。真实 403 响应体是
    // {"detail":"Admin role required"} —— 调用方靠 message 正则（/403|权限|forbidden/）
    // 一个都匹配不到，「权限不够」专属提示成了死路径（用户看到原始 JSON）。
    const text = await res.text()
    const err = new Error(text || `HTTP ${res.status}`) as Error & { status?: number }
    err.status = res.status
    throw err
  }
  return res.json() as Promise<StatusUpdateResult>
}
