/**
 * 登出前的会话复核（2026-11-23，「每 20 分钟被踢回登录页」根因修复）。
 *
 * 后端 /api/auth/refresh 先撤销旧 jti 再签发新 token。凡是带旧凭证、但在撤销之后才
 * 被服务端处理的请求（续期期间已发出的轮询、服务端繁忙排队、其他窗口刚轮换过凭证、
 * 建链于旧 token 的 WS）都会拿到 401/4001。这类拒绝只说明「那次请求用的凭证旧了」，
 * 不说明会话失效；旧实现只靠「续期进行中 + 成功后 10s」的计时窗口区分，服务端处理
 * 一慢（审计链里可见续期请求超时未落账）迟到的 401 就落在窗口外，直接完整登出。
 *
 * 这里改为以服务端为准：收到 401/4001 后用**当前**凭证调一次只读的 GET /api/auth/me
 * （不轮换 token），
 *   - 200 → 'valid'：当前会话仍有效，拒绝属旧凭证竞态，不登出；
 *   - 401 → 'invalid'：当前凭证确已失效（续期失败/过期/撤销/密钥轮换），照常登出；
 *   - 其他（网络错误、超时、5xx 等）→ 'unknown'：无法判定，调用方不登出，等下一次
 *     401 再复核。后端对每个请求独立鉴权，前端不登出不放宽任何服务端权限。
 *
 * 同一时刻只发一次复核（single-flight），并发的多个 401 共享结果。
 */
import { apiUrl, authHeaders } from '@/lib/auth'

export type SessionVerdict = 'valid' | 'invalid' | 'unknown'

const VERIFY_TIMEOUT_MS = 10_000

let pendingVerify: Promise<SessionVerdict> | null = null

async function probeCurrentSession(): Promise<SessionVerdict> {
  try {
    const res = await fetch(apiUrl('/api/auth/me'), {
      method: 'GET',
      headers: await authHeaders(false),
      credentials: 'include',
      signal: AbortSignal.timeout(VERIFY_TIMEOUT_MS),
    })
    if (res.ok) return 'valid'
    if (res.status === 401) return 'invalid'
    return 'unknown'
  } catch {
    return 'unknown'
  }
}

/** 用当前凭证复核会话是否仍被服务端接受（single-flight）。 */
export function verifyCurrentSession(): Promise<SessionVerdict> {
  if (!pendingVerify) {
    pendingVerify = probeCurrentSession().finally(() => { pendingVerify = null })
  }
  return pendingVerify
}
