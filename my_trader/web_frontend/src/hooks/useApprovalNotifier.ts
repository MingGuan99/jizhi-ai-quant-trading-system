import { useEffect, useRef } from 'react'
import { useAppStore } from '@/stores/app'
import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { devNoop } from '@/lib/utils'

/**
 * [Phase 4 §5.8.4] AI 待办审批专项通知器
 *
 * 在 App 顶层挂载（authenticated 时启用）。每 15s 轮询
 * `/api/ai/approvals/stats`，监测 pending 数量增量；
 * 当 pending 数增加时，向 NotificationCenter (alerts store) 推一条
 * category='approval' 的 alert：
 *   - bell 紫色脉冲 + popover 紫色边框 + AI 角标
 *   - useAlertNotifier 检测到 category==='approval' 触发 OS 桌面通知（强提醒）
 *   - 行可点击跳 ApprovalsView
 *
 * 设计要点：
 *   - 与 ApprovalsView 内部 5s 轮询解耦：即便用户不在审批页也能收通知
 *   - 首次拉取若 pending>0 不立即 spam，只记录基线（避免登录后历史堆积爆炸）
 *   - 失败静默重试，不阻塞 UI
 *   - 未认证时 no-op
 */

const POLL_INTERVAL_MS = 15_000
const ENDPOINT = '/api/ai/approvals/stats'

interface StatsResponse {
  success?: boolean
  pending?: number
  total?: number
  [k: string]: unknown
}

export function useApprovalNotifier() {
  const authenticated = useAppStore((s) => s.authenticated)
  const pushAlert = useAppStore((s) => s.pushAlert)
  const prevPendingRef = useRef<number | null>(null)

  useEffect(() => {
    if (!authenticated) {
      prevPendingRef.current = null
      return
    }

    let stopped = false

    const tick = async () => {
      if (stopped) return
      try {
        const res = await fetch(apiUrl(ENDPOINT), {
          headers: await authHeaders(false),
          credentials: 'include',
          signal: AbortSignal.timeout(10_000),
        })
        // 401/403 会话过期: 交由 handleAuthError 触发 logout 并停止后续轮询 (effect 依赖 authenticated 会自动 cleanup)
        if (await handleAuthError(res)) return
        if (!res.ok) return
        const j = (await res.json()) as StatsResponse
        if (j?.success !== true) return
        const pending = typeof j.pending === 'number' ? j.pending : 0
        const prev = prevPendingRef.current
        prevPendingRef.current = pending

        // 首次基线，不发通知
        if (prev === null) return
        // pending 减少或持平：不发
        if (pending <= prev) return

        const delta = pending - prev
        pushAlert({
          level: 'warning',
          title: `AI 工具审批 待处理 +${delta}`,
          message: `共 ${pending} 条 AI 工具调用待审批，点击查看详情`,
          timestamp: Date.now(),
          category: 'approval',
          actionView: 'approvals',
          id: `approval-pending-${pending}-${Date.now()}`,
        })
      } catch {
        devNoop('useApprovalNotifier:tick-error')
      }
    }

    // 首次立即拉一次（取基线），随后自调度 setTimeout 链轮询：
    // 上一次 tick 完成后再排下一次，避免 setInterval 不等待 async tick 导致
    // 慢网络下多个 tick 重叠并发读写 prevPendingRef。
    let timer: ReturnType<typeof setTimeout> | null = null
    const run = async () => {
      if (stopped) return
      await tick()
      if (stopped) return
      timer = setTimeout(run, POLL_INTERVAL_MS)
    }
    void run()
    return () => {
      stopped = true
      if (timer) clearTimeout(timer)
    }
  }, [authenticated, pushAlert])
}
