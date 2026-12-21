import { getIsTauri } from '@/lib/tauri'
import { safeGetLs } from '@/lib/safeLs'
import { loadKeyringSecret } from '@/lib/secureStore'
import { devNoop } from '@/lib/utils'
import { emitSessionEvent } from '@/lib/sessionBus'

const ACCOUNT_ID_RE = /^\d{5,10}$/

// M18 (2026-05-17): apiBase / authHeaders 走 `getIsTauri()` 运行时锁定式探测,
// 不再依赖模块层 `isTauri` let 的 live binding (在 Vite 打包 + WebView2 上偶发
// 会被冻成 false), 避免 LoginPage 没存 hx_token 后这里又试图读它的死循环。
function getApiBase(): string {
  if (typeof window === 'undefined') return ''
  if (getIsTauri()) {
    const env = (import.meta as unknown as Record<string, unknown>).env
    const url = env ? (env as Record<string, string | undefined>)?.VITE_API_URL : undefined
    return url || 'http://127.0.0.1:8765'
  }
  return ''
}

export function apiUrl(path: string): string {
  return `${getApiBase()}${path}`
}

export async function authHeaders(json = false): Promise<HeadersInit> {
  const headers: HeadersInit = {}
  if (json) headers['Content-Type'] = 'application/json'
  try {
    const account = safeGetLs('hx_account')
    if (account && ACCOUNT_ID_RE.test(account)) {
      (headers as Record<string, string>)['X-Account-Id'] = account
    }
  } catch { /* privacy mode */ }
  // Tauri 桌面端：webview 源（tauri://localhost 或 dev 的 localhost:1420）与 API
  // 目标 127.0.0.1:8765 是 cross-site，浏览器按 SameSite=Strict 规则直接拒收
  // 登录响应里的 Set-Cookie hx_token，导致 cookie 永远不存在 → 主界面所有 fetch
  // 401 → 登出 → 闪回登录页 → 死循环。
  // 在 Tauri 模式下把 LoginPage 拿到的 access_token 存 OS Keychain，并通过
  // Authorization Bearer 头送出。后端中间件已支持 Bearer 优先、cookie 兜底，
  // 后端零改动。浏览器版仍走 HttpOnly cookie，避免重新引入 XSS 取 token 的攻击面。
  if (getIsTauri()) {
    try {
      // X-013 (2026-08-16): Keychain 为权威源; 读取失败回退 localStorage 旧副本
      // (兼容修复上线前的存量会话, 后续登录会重写 Keychain).
      let token = await loadKeyringSecret('hx_token')
      if (!token) token = safeGetLs('hx_token')
      if (token) {
        (headers as Record<string, string>)['Authorization'] = `Bearer ${token}`
      }
    } catch { /* privacy mode */ }
  }
  return headers
}

export async function fetchWithAuth<T>(url: string, init?: RequestInit): Promise<{ data: T | null; ok: boolean; status: number }> {
  // J-001: 调用方传绝对 URL（如 apiUrl(path) 已拼接）时幂等跳过二次拼接,
  // 否则 Tauri 桌面端 (getApiBase() 非空) 会拼出双重前缀导致请求全灭.
  const fullUrl = url.startsWith('http') ? url : apiUrl(url)
  const res = await fetch(fullUrl, {
    ...init,
    credentials: 'include',
    // LOW-35 修复 (2026-07-16): DELETE 请求不设 Content-Type, 严格后端/代理对带
    // Content-Type: application/json 的无 body DELETE 报 415. 仅非 GET/DELETE 方法
    // (POST/PUT/PATCH) 才标 json.
    headers: { ...await authHeaders(init?.method !== undefined && init.method !== 'GET' && init.method !== 'DELETE'), ...(init?.headers as Record<string, string> | undefined) },
  })
  // 关键：只在 401（session 无效）时登出。403 是"你已认证但权限不够"，
  // viewer 角色点了 admin 按钮也是 403——把人直接踢下线是错的，应该只让该请求失败。
  // O-1 消解：不再反向 import stores/app，发事件由 sessionWiring 决定是否 logout。
  if (res.status === 401) {
    emitSessionEvent('unauthorized')
    return { data: null, ok: false, status: res.status }
  }
  if (res.status === 403) {
    // 403 也带回错误体（解析失败为 null）：调用方据此区分「会话被降权」与端点自带的结构化拒绝
    // （如按清单恢复启用的 elevation_required 与命令文本），不得在前端猜。
    const errData = await res.json().catch(() => null) as T | null
    return { data: errData, ok: false, status: res.status }
  }
  if (!res.ok) {
    // PR-4 修复 2 (2026-08-04): 非 401/403 的失败响应也尝试解析 JSON 错误体,
    // 供调用方展示 FastAPI 风格 detail ({detail: string | array}) —— 此前一律
    // 返回 data:null, 导致 400 校验错误 (如 data_period 非法值) 无法自助纠错。
    const errData = await res.json().catch(() => null) as T | null
    return { data: errData, ok: false, status: res.status }
  }
  const data = await res.json().catch(() => null) as T | null
  return { data, ok: true, status: res.status }
}

/** 后端公开端点 GET /api/auth/config 的响应形状 */
export interface AuthConfig {
  require_auth: boolean
}

/**
 * 启动探测：后端是否启用鉴权（与中间件 auth_enabled 对齐）。
 * 失败返回 null —— 调用方应保守按「需要登录」处理，避免误放行。
 */
export async function fetchAuthConfig(): Promise<AuthConfig | null> {
  try {
    const res = await fetch(apiUrl('/api/auth/config'), {
      credentials: 'include',
      signal: AbortSignal.timeout(5_000),
    })
    if (!res.ok) return null
    const data = (await res.json().catch(() => null)) as { require_auth?: unknown } | null
    if (typeof data?.require_auth !== 'boolean') return null
    return { require_auth: data.require_auth }
  } catch {
    return null
  }
}

export async function handleAuthError(res: Response): Promise<boolean> {
  // 仅 401（session 失效）才登出；403 是权限不够，让调用方自己处理 toast。
  // O-1 消解：不再反向 import stores/app，发事件由 sessionWiring 决定是否 logout。
  if (res.status === 401) {
    emitSessionEvent('unauthorized')
    return true
  }
  return false
}

/** F-002 (2026-08-16)：FastAPI detail 字段两种形态 —— 纯字符串（普通失败）
 * 或 {message, flags} 结构化对象（引擎风控拒绝透传）。统一取人话 message。 */
export function detailText(detail: unknown, fallback: string): string {
  if (typeof detail === 'string' && detail) return detail
  if (detail && typeof detail === 'object') {
    const message = (detail as Record<string, unknown>).message
    if (typeof message === 'string' && message) return message
  }
  return fallback
}

/** F-002 (2026-08-16)：提取结构化风控 flags（fat_finger / restricted_list / compliance）。
 * 非结构化 detail 返回 null。 */
export function detailFlags(detail: unknown): Record<string, unknown> | null {
  if (detail && typeof detail === 'object') {
    const flags = (detail as Record<string, unknown>).flags
    if (flags && typeof flags === 'object' && !Array.isArray(flags)) {
      return flags as Record<string, unknown>
    }
  }
  return null
}

export async function triggerEmergencyStop(): Promise<boolean> {
  try {
    const res = await fetch(apiUrl('/api/commands/emergency_stop'), {
      method: 'POST',
      headers: await authHeaders(true),
      credentials: 'include',
      signal: AbortSignal.timeout(5_000),
    })
    // B7-001修复：401时调用handleAuthError触发logout，与Sidebar.handleEmergencyStop行为对齐
    if (await handleAuthError(res)) return false
    if (!res.ok) {
      let detail = '操作失败'
      try { const j = await res.json(); detail = j?.detail || detail } catch (e) { devNoop('auth:emergencyStop:json', e) }
      const { toast } = await import('sonner')
      // B7-002/B7-003修复：区分403/503等状态码，提供友好中文提示
      if (res.status === 403) {
        toast.error('权限不足，紧急停止需要管理员角色')
      } else if (res.status === 503) {
        toast.error('后端IPC桥未就绪，请稍后重试或联系运维')
      } else {
        toast.error(`紧急停止失败: ${detail}`)
      }
      return false
    }
    const { toast } = await import('sonner')
    toast.success('紧急停止已执行：所有未决订单已撤销，策略已停止')
    return true
  } catch {
    const { toast } = await import('sonner')
    toast.error('网络错误，无法执行紧急停止')
    return false
  }
}
