/**
 * 跨标签页登出同步（D-005）。
 *
 * 登出/401/4001 会清共享 localStorage 的认证键，而 storage 事件只在本窗口之外的
 * 窗口触发——正好用作「其他窗口登出 → 本窗口联动登出」的信号。此前没有监听：
 * 被踢窗口的主界面仍显示登录态、数据冻结（WS 已 shutdown），直到下一次 API 401
 * 才回登录页。
 */
import { useEffect } from 'react'
import { useAppStore } from '@/stores/app'

// AD-008 (PR3425 审计尾巴): hx_expires_in 是 M15 起废弃的旧字段(仅老版本 localStorage 残留,
// 无任何写入方)。留在监听集合里, 兄弟标签登录时 LoginPage removeItem('hx_expires_in') 会
// 触发 newValue=null 的 storage 事件 → 误踢已认证标签。收紧为现存活跃键集。
const AUTH_KEYS = new Set(['hx_token', 'hx_role', 'hx_username', 'hx_expires_at'])

export function useCrossTabAuthSync(): void {
  useEffect(() => {
    function onStorage(e: StorageEvent) {
      // e.key === null 表示 localStorage.clear()（全量清除）
      if (e.key !== null && !AUTH_KEYS.has(e.key)) return
      if (e.key !== null && e.newValue !== null) return
      const store = useAppStore.getState()
      if (store.authenticated) store.logout()
    }
    window.addEventListener('storage', onStorage)
    return () => window.removeEventListener('storage', onStorage)
  }, [])
}
