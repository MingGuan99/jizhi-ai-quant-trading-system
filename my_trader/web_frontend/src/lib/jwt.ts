export interface JwtPayload {
  exp?: number
  sub?: string
  role?: string
  jti?: string
  iat?: number
  [key: string]: unknown
}

const PROTOTYPE_KEYS = new Set(['__proto__', 'constructor', 'prototype'])

export function decodeJwtPayload(token: string): JwtPayload | null {
  try {
    const parts = token.split('.')
    if (parts.length !== 3) return null
    let normalized = parts[1].replace(/-/g, '+').replace(/_/g, '/')
    while (normalized.length % 4 !== 0) normalized += '='
    const parsed = JSON.parse(atob(normalized)) as Record<string, unknown>
    for (const key of Object.keys(parsed)) {
      if (PROTOTYPE_KEYS.has(key)) delete parsed[key]
    }
    return parsed as JwtPayload
  } catch {
    return null
  }
}

export function isJwtExpired(payload: JwtPayload): boolean {
  // fail-closed：exp 存在但不是有限数字（畸形 token）按已过期处理，
  // 避免 "abc" * 1000 = NaN < now 恒 false 被误判为永不过期。
  if (payload.exp == null) return false
  if (typeof payload.exp !== 'number' || !Number.isFinite(payload.exp)) return true
  return payload.exp * 1000 < Date.now()
}

export function clearAuthStorage(): void {
  // hx_expires_in 是旧字段（TTL 长度），M15 起改用 hx_expires_at（绝对过期戳）；
  // 仍保留在清理列表里以擦除老版本的残留值。
  // hx_auth_mode=disabled 是免认证影子会话标记（2026-07-24），切换到鉴权开启时必须清掉
  // XFU-130 (2026-08-19, P-cand-14): hx_account 一并清除 —— 旧实现登出后残留上一
  // 账户 id, 换账号登录窗口期内 authHeaders 携带旧 X-Account-Id（F-019/ACC-01
  // 的 setAccounts 悬空检测是兜底, 此处从源头清）
  const keys = ['hx_token', 'hx_role', 'hx_username', 'hx_expires_in', 'hx_expires_at', 'hx_auth_mode', 'hx_account']
  for (const k of keys) {
    try { localStorage.removeItem(k) } catch { /* privacy mode / quota */ }
  }
  // X-013 (2026-08-16): Tauri 模式 token 的 Keychain 副本一并清除(异步 fire-and-forget)
  void import('@/lib/secureStore').then(({ deleteKeyringSecret }) => deleteKeyringSecret('hx_token')).catch(() => { /* secureStore 不可用非致命 */ })
}

export function isValidJwtFormat(token: string): boolean {
  return token.split('.').length === 3 && token.split('.').every((p) => p.length > 0)
}
