/**
 * 会话静默续期（D-002）。
 *
 * 后端 JWT TTL 默认 60 分钟（web_monitor/config.py jwt_expire_minutes），而前端
 * useSessionTimeout 的本地超时是 8 小时——没有续期时 token 会在 60 分钟处硬断，
 * 「会话即将过期」警告永远轮不到，用户在交易操作中毫无预告被踢。本 hook 每
 * 20 分钟（TTL 的 1/3）调一次 POST /api/auth/refresh 换取新 token：
 *   - 浏览器版：新 token 由后端 Set-Cookie 更新（HttpOnly，前端无感知）；
 *     hx_expires_at 影子同步回写（readInitialAuth 刷新页面判定用）
 *   - 桌面版：同步更新系统密钥环和本地副本；长连接使用新凭证重新握手
 *   - 401：emitSessionEvent('unauthorized') 走既有登出链路（fail-closed）
 *   - 网络失败：静默，下一轮重试
 *   - token 龄过半（距过期 < 1.5×interval）时 mount 立即首刷，覆盖
 *     「关标签重开/休眠唤醒」场景——固定 mount+20min 首刷会错过过期点
 */
import { useEffect } from 'react'
import { useAppStore } from '@/stores/app'
import { apiUrl, authHeaders } from '@/lib/auth'
import { getIsTauri } from '@/lib/tauri'
import { safeGetLs, safeSetLs } from '@/lib/safeLs'
import { deleteKeyringSecret, saveKeyringSecret } from '@/lib/secureStore'
import { emitSessionEvent } from '@/lib/sessionBus'
import { runSessionRefresh, markSessionRotated } from '@/lib/sessionRefreshFlight'

const REFRESH_INTERVAL_MS = 20 * 60 * 1000

function msToTokenExpiry(): number {
  try {
    const raw = safeGetLs('hx_expires_at')
    if (!raw) return Number.POSITIVE_INFINITY
    const at = parseInt(raw, 10)
    return Number.isFinite(at) ? at - Date.now() : Number.POSITIVE_INFINITY
  } catch {
    return Number.POSITIVE_INFINITY
  }
}

export function useSessionRefresh(): void {
  const authenticated = useAppStore((s) => s.authenticated)
  const authRequired = useAppStore((s) => s.authRequired)

  useEffect(() => {
    // 免认证影子会话无 token/cookie，refresh 必 401 → unauthorized → logout →
    // 影子重建 → WS 重连，每 20min 一轮断流循环（与 useSessionTimeout 同款守卫）。
    if (!authenticated || authRequired === false) return

    let active = true
    const refresh = () => runSessionRefresh(async () => {
      try {
        const headers = await authHeaders(false)
        if (!active) return false
        const res = await fetch(apiUrl('/api/auth/refresh'), {
          method: 'POST',
          headers,
          credentials: 'include',
          signal: AbortSignal.timeout(10_000),
        })
        if (!active) return false
        if (res.status === 401) {
          emitSessionEvent('unauthorized')
          return false
        }
        if (!res.ok) return false
        const data = (await res.json().catch(() => null)) as {
          access_token?: string
          expires_in?: number
          expires_at?: number
        } | null
        if (!active || !data?.access_token) return false
        if (getIsTauri()) {
          safeSetLs('hx_token', data.access_token)
          // HTTP 优先读密钥环。写入失败时清掉已撤销的旧值，让请求使用本地副本。
          if (!await saveKeyringSecret('hx_token', data.access_token)) {
            if (!active) return false
            await deleteKeyringSecret('hx_token')
          }
          if (!active) return false
        }
        // 浏览器版也回写影子过期戳（否则刷新页面被 readInitialAuth 误踢）；
        // 优先服务端绝对戳，规避客户端时钟偏差（与 LoginPage 登录路径同口径）。
        const expiresAt =
          data.expires_at ?? (data.expires_in ? Date.now() + data.expires_in * 1000 : null)
        if (expiresAt !== null) {
          safeSetLs('hx_expires_at', String(expiresAt))
        }
        // 轮换成功即进入宽限窗口：此后旧凭证请求的迟到 401/4001 属竞态，不登出。
        markSessionRotated()
        emitSessionEvent('token-refreshed')
        return true
      } catch {
        /* 网络抖动：下一轮重试 */
        return false
      }
    })

    // token 龄已过半（剩余 < 1.5×interval = 30min）：不等首个 interval，立即续期
    if (msToTokenExpiry() < REFRESH_INTERVAL_MS * 1.5) {
      void Promise.resolve().then(() => active && refresh())
    }
    const id = setInterval(refresh, REFRESH_INTERVAL_MS)
    return () => {
      active = false
      clearInterval(id)
    }
  }, [authenticated, authRequired])
}
