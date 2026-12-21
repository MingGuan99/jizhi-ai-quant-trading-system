import { fetchInitialData } from '@/lib/initialData'
import { useCallback } from 'react'
import { toast } from 'sonner'
import { useAppStore } from '@/stores/app'
import { fetchWithAuth } from '@/lib/auth'

/**
 * F-010 (2026-08-16)：账户切换非乐观统一实现 —— 先确认后端切换成功再更新本地 store。
 *
 * 旧实现（AccountSwitcher 与已移除的顶部 HUD 各一份）乐观写 store + localStorage(hx_account)
 * 后发请求：store 同步写 LS, X-Account-Id 头立即变化, 在途窗口内任何下单请求都带新账户 id,
 * 切换失败回滚前可能已按错误账户路由。非乐观切换 + 单一实现消除该竞态与双实现漂移。
 *
 * 现仅 AccountSwitcher 使用本 hook；失败只 toast 不更新本地状态（无需回滚）。
 */
export function useAccountSwitch() {
  const setActiveAccount = useAppStore((s) => s.setActiveAccount)

  const switchAccount = useCallback(
    async (id: string, currentId: string) => {
      if (id === currentId) return
      try {
        const result = await fetchWithAuth('/api/accounts/switch', {
          method: 'POST',
          body: JSON.stringify({ account_id: id }),
        })
        if (!result.ok) {
          toast.error('账户切换失败，请稍后重试')
          return
        }
      } catch {
        toast.error('账户切换失败，请稍后重试')
        return
      }
      setActiveAccount(id)
      // 债-50 (2026-09-14): 切换成功后轻量刷新账户维度快照(资金/持仓/订单),
      // 避免残留上一账户数据(引擎侧切换耗时 3~10s, 被动等待期间视图陈旧)。
      void fetchInitialData().catch(() => {})
    },
    [setActiveAccount],
  )

  return { switchAccount }
}
