/**
 * Q-P1-2: 生成可外发的回测分享链接。
 *
 * 桌面 Tauri 打包后 `window.location.origin` 可能是 `tauri://…` / `https://tauri.localhost`，
 * 浏览器无法访问。优先使用 `VITE_PUBLIC_SHARE_ORIGIN`；未配置时在非 http(s) 环境下诚实失败。
 */

export interface ResolvePublicShareHrefInput {
  token: string
  /** window.location.origin */
  locationOrigin: string
  /** window.location.pathname */
  locationPathname: string
  /** import.meta.env.VITE_PUBLIC_SHARE_ORIGIN */
  envOrigin?: string | null
  isTauri: boolean
}

export interface ResolvePublicShareHrefResult {
  href: string | null
  /** 无法生成可外发链接时的用户提示 */
  warning?: string
}

function stripTrailingSlash(s: string): string {
  return s.replace(/\/+$/, '')
}

/** origin 是否为普通浏览器可打开的 http(s)，排除 Tauri 打包 host */
export function isShareableHttpOrigin(origin: string): boolean {
  if (!/^https?:\/\//i.test(origin)) return false
  try {
    const host = new URL(origin).hostname.toLowerCase()
    // 打包 WebView 宿主，外发无意义
    if (host === 'tauri.localhost' || host === 'tauri' || host.endsWith('.tauri.localhost')) {
      return false
    }
    return true
  } catch {
    return false
  }
}

/**
 * 解析公网可分享的完整 URL；无法生成时 href=null（禁止伪造成功）。
 */
export function resolvePublicShareHref(
  input: ResolvePublicShareHrefInput,
): ResolvePublicShareHrefResult {
  const token = input.token.trim()
  if (!token) {
    return { href: null, warning: '分享 token 为空' }
  }

  const path = input.locationPathname || '/'
  const qs = `?share=${encodeURIComponent(token)}`

  const env = (input.envOrigin ?? '').trim()
  if (env) {
    return { href: `${stripTrailingSlash(env)}${path}${qs}` }
  }

  // 浏览器（或 Tauri dev 的 localhost:1420）：可用当前 origin 作内网/本机分享
  if (isShareableHttpOrigin(input.locationOrigin)) {
    return { href: `${stripTrailingSlash(input.locationOrigin)}${path}${qs}` }
  }

  return {
    href: null,
    warning: input.isTauri
      ? '桌面环境未配置 VITE_PUBLIC_SHARE_ORIGIN，无法生成可外发分享链接'
      : '当前页面 origin 不可外发，请配置 VITE_PUBLIC_SHARE_ORIGIN',
  }
}
