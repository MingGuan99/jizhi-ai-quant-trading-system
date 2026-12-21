/** 本窗口正在进行的凭证轮换。旧请求的拒绝可能先于续期响应到达。 */
export let pendingSessionRefresh: Promise<boolean> | null = null

/**
 * 轮换成功后的短宽限窗口（默认 10s）。
 *
 * refresh 端点会先撤销旧 jti 再签发新 token（auth.refresh_access_token），
 * 旧凭证的迟到 401/4001 会在轮换完成后的 0~30s 内到达（WS 周期 re-auth 与
 * 并发 REST 请求仍持有旧 token）。窗口内把这类拒绝视为「轮换竞态」而非会话
 * 失效，避免刚续期成功的会话被完整登出（前端每 20 分钟被踢的根因）。
 */
let lastRotationOkAt = 0

export function markSessionRotated(): void {
  lastRotationOkAt = Date.now()
}

export function inSessionRotationGrace(windowMs = 10_000): boolean {
  return Date.now() - lastRotationOkAt < windowMs
}

export function runSessionRefresh(rotate: () => Promise<boolean>): Promise<boolean> {
  if (!pendingSessionRefresh) {
    pendingSessionRefresh = rotate().finally(() => { pendingSessionRefresh = null })
  }
  return pendingSessionRefresh
}
