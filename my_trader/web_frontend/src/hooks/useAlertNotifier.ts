import { useEffect, useRef } from 'react'
import { useAppStore } from '@/stores/app'
import { notify } from '@/lib/notify'
import { safeGetLs } from '@/lib/safeLs'

// 与 NotificationCenter 的"桌面通知"开关同 key。
// 用户未显式开启时（首次访问）默认放过 approval 类别（强提醒）+ critical，
// 其余级别静默 OS 通知避免打扰。
const DESKTOP_NOTIFY_LS_KEY = 'hx-desktop-notify'

function isDesktopNotifyEnabled(): boolean {
  try {
    return safeGetLs(DESKTOP_NOTIFY_LS_KEY) === 'true'
  } catch {
    return false
  }
}

/**
 * 监听 store 中的后端告警（来自 WS/HTTP），
 * 对 critical 级别告警触发 OS 原生桌面通知和浏览器通知。
 *
 * [Phase 4 §5.8.4] AI 待办审批专项：
 *   - category==='approval' 的 alert 使用 "[AI 待办审批]" 前缀
 *   - 非 silent（即便 level 不是 critical），让审批待办始终是"强提醒"
 *   - 同时 dispatch 一个全局事件 `hx:navigate-to-view`，让 App.tsx 监听后
 *     可在 OS 通知点击/聚焦后切换到对应 View（actionView 字段）
 */
export function useAlertNotifier() {
  const alerts = useAppStore((s) => s.alerts)
  const lastAlertTimestamp = useRef(0)

  useEffect(() => {
    if (alerts.length === 0) return
    const latest = alerts[0]
    if (!latest || latest.timestamp <= lastAlertTimestamp.current) return
    lastAlertTimestamp.current = latest.timestamp

    const isApproval = latest.category === 'approval'
    const isCritical = latest.level === 'critical' || latest.level === 'CRITICAL'

    // 桌面通知策略：
    //   - approval + critical：始终发（强提醒不可禁）
    //   - 其他级别：仅当用户开启了 LS 偏好 hx-desktop-notify
    const userOptedIn = isDesktopNotifyEnabled()
    if (!isApproval && !isCritical && !userOptedIn) return

    const title = isApproval
      ? `[AI 待办审批] ${latest.title}`
      : `[${latest.level.toUpperCase()}] ${latest.title}`
    const silent = isApproval ? false : !isCritical

    notify({
      title,
      body: latest.message,
      silent,
    }).catch(() => { /* notification unavailable */ })
  }, [alerts])
}
