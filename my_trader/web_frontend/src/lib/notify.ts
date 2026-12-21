/**
 * OS 原生通知封装
 *
 * 桌面壳里用 @tauri-apps/plugin-notification；
 * 浏览器里用 Web Notification API；
 * 都不可用时降级为 sonner toast（由调用方传入）。
 */
import { getIsTauri } from './tauri'

export type NotifyLevel = 'info' | 'success' | 'warning' | 'error'

interface NotifyOptions {
  title: string
  body?: string
  level?: NotifyLevel
  icon?: string
  silent?: boolean
}

let _tauriPermissionGranted: boolean | null = null
let _webPermissionGranted: boolean | null = null

async function ensureTauriPermission(): Promise<boolean> {
  if (_tauriPermissionGranted !== null) return _tauriPermissionGranted
  try {
    const mod = await import('@tauri-apps/plugin-notification')
    let granted = await mod.isPermissionGranted()
    if (!granted) {
      const r = await mod.requestPermission()
      granted = r === 'granted'
    }
    _tauriPermissionGranted = granted
    return granted
  } catch {
    if (import.meta.env.DEV) console.warn('[notify] tauri plugin unavailable')
    _tauriPermissionGranted = false
    return false
  }
}

async function ensureWebPermission(): Promise<boolean> {
  if (_webPermissionGranted !== null) return _webPermissionGranted
  if (typeof Notification === 'undefined') {
    _webPermissionGranted = false
    return false
  }
  if (Notification.permission === 'granted') {
    _webPermissionGranted = true
    return true
  }
  if (Notification.permission === 'denied') {
    _webPermissionGranted = false
    return false
  }
  try {
    const r = await Notification.requestPermission()
    _webPermissionGranted = r === 'granted'
    return _webPermissionGranted
  } catch {
    _webPermissionGranted = false
    return false
  }
}

export async function notify(opts: NotifyOptions): Promise<boolean> {
  const { title, body, silent } = opts
  // C-P2-2: 运行时 getIsTauri()，避免模块加载期 isTauri 竞态丢桌面通知
  if (getIsTauri()) {
    const ok = await ensureTauriPermission()
    if (!ok) return false
    try {
      const mod = await import('@tauri-apps/plugin-notification')
      mod.sendNotification({ title, body, silent })
      return true
    } catch {
      if (import.meta.env.DEV) console.warn('[notify] tauri send failed')
      return false
    }
  }
  const ok = await ensureWebPermission()
  if (!ok) return false
  try {
    new Notification(title, { body, silent })
    return true
  } catch {
    if (import.meta.env.DEV) console.warn('[notify] web notification failed')
    return false
  }
}

/** 主动请求权限（在登录后等用户已点过页面后调用，避免被浏览器拦截） */
export async function requestNotifyPermission(): Promise<boolean> {
  if (getIsTauri()) return ensureTauriPermission()
  return ensureWebPermission()
}
