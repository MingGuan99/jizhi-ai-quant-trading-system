import { useEffect, useState, useCallback, useRef } from 'react'
import { useAppStore } from '@/stores/app'
import { toast } from 'sonner'
import { devNoop } from '@/lib/utils'

const SESSION_TIMEOUT_MS = 8 * 60 * 60 * 1000
const WARN_BEFORE_MS = 5 * 60 * 1000
const ACTIVITY_KEY = 'hx-last-activity'
const DEBOUNCE_MS = 5000

function getLastActivity(): number {
  try { return parseInt(localStorage.getItem(ACTIVITY_KEY) || '0', 10) || Date.now() }
  catch { return Date.now() }
}

function writeActivity() {
  try { localStorage.setItem(ACTIVITY_KEY, String(Date.now())) } catch (e) { devNoop('useSessionTimeout:writeActivity', e) }
}

export function useSessionTimeout() {
  const authenticated = useAppStore((s) => s.authenticated)
  const authRequired = useAppStore((s) => s.authRequired)
  const logout = useAppStore((s) => s.logout)
  const [showWarning, setShowWarning] = useState(false)
  const [remainingSec, setRemainingSec] = useState(0)
  const warnedRef = useRef(false)
  const lastWriteRef = useRef(0)

  const extend = useCallback(() => {
    writeActivity()
    lastWriteRef.current = Date.now()
    setShowWarning(false)
    warnedRef.current = false
  }, [])

  const handleLogout = useCallback(() => {
    logout()
    setShowWarning(false)
  }, [logout])

  useEffect(() => {
    // 免认证模式无会话概念，禁用超时踢登（否则会清影子再闪登录页）
    if (!authenticated || authRequired === false) {
      warnedRef.current = false
      return
    }

    function onActivity() {
      const now = Date.now()
      if (now - lastWriteRef.current >= DEBOUNCE_MS) {
        lastWriteRef.current = now
        writeActivity()
        // P2-20260522-10 FIX: onActivity 是「被动续期」入口 (按键/点击/滚动/触摸 →
        // writeActivity 把 hx-last-activity 刷成 now, 与 extend() 等价). 旧实现
        // 只写时间戳不清警告 state, 致警告模态框弹出后用户做了非续期按钮交互
        // 会续期会话却不清警告, 模态框卡在屏幕上、倒计时冻结在错误值、阻塞交易
        // UI 直到主动点续期/Esc 或 ~7h55min. 修复: 既然续期就一并清警告, 与
        // extend() 的「续期 ⇔ 清警告」不变量对齐 (测试 useSessionTimeout.test.ts
        // 已锁定该不变量).
        if (warnedRef.current) {
          warnedRef.current = false
          setShowWarning(false)
        }
      }
    }

    const events = ['mousedown', 'keydown', 'scroll', 'touchstart'] as const
    events.forEach((e) => window.addEventListener(e, onActivity, { passive: true }))

    // D-016: 警告态每秒刷新倒计时（30s 步进会让 mm:ss 显示跳动）；正常态保持 30s 巡检。
    let id: ReturnType<typeof setInterval>
    const tick = () => {
      const lastActivity = getLastActivity()
      const elapsed = Date.now() - lastActivity
      const remaining = SESSION_TIMEOUT_MS - elapsed

      if (remaining <= 0) {
        clearInterval(id)
        logout()
        return
      }

      // AD-009 (PR3425 审计尾巴): 续期(extend/onActivity)后 remaining 回到正常区间,
      // 1s 高频 tick 回落 30s, 避免剩余会话期 1Hz localStorage 读空转。
      else if (tickMs === 1000 && remaining > WARN_BEFORE_MS) {
        startTick(30000)
      }
      if (remaining <= WARN_BEFORE_MS) {
        setRemainingSec(Math.ceil(remaining / 1000))
        if (!warnedRef.current) {
          warnedRef.current = true
          setShowWarning(true)
          startTick(1000)
          toast.warning('会话即将过期', {
            description: `由于长时间无操作，会话将在 ${Math.ceil(remaining / 60000)} 分钟后过期`,
            duration: 10000,
          })
        }
      }
    }
    let tickMs = 30000
    function startTick(intervalMs: number) {
      clearInterval(id)
      tickMs = intervalMs
      id = setInterval(tick, intervalMs)
    }
    startTick(30000)

    writeActivity()
    lastWriteRef.current = Date.now()

    return () => {
      clearInterval(id)
      events.forEach((e) => window.removeEventListener(e, onActivity))
    }
  }, [authenticated, authRequired, logout])

  return { showWarning, remainingSec, extend, logout: handleLogout }
}
