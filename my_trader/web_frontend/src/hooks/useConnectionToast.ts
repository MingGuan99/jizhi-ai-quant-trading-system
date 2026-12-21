import { useEffect } from 'react'
import { toast } from 'sonner'
import { useAppStore } from '@/stores/app'
import { wsManager } from '@/stores/websocket'

/**
 * 连接状态 → 单条 toast，绝不刷屏。
 *
 *  - 首次连接成功不打扰
 *  - 真断开（曾经连过 → 现在断了）：一条 warning，附带"立即重试"按钮
 *  - 恢复：覆盖之前的 toast 为 success
 *  - 重连尝试期间 connected 反复变化的中间态：忽略（toast id 复用合并）
 *
 * 用模块级 flag 而不是 useRef：StrictMode 双 mount 不会双发。
 */
const TOAST_ID = 'hx-connection'
let seenConnectedOnce = false

export function resetConnectionToastFlag() {
  seenConnectedOnce = false
}

export function useConnectionToast() {
  const connected = useAppStore((s) => s.connected)

  useEffect(() => {
    if (connected) {
      if (!seenConnectedOnce) {
        seenConnectedOnce = true
        toast.dismiss(TOAST_ID)
        return
      }
      toast.success('连接已恢复', { id: TOAST_ID })
    } else {
      // 没经历过连上的状态：保持安静（首屏没必要立即弹"未连接"）
      if (!seenConnectedOnce) return
      toast.warning('连接已断开', {
        id: TOAST_ID,
        description: '正在尝试自动重连…',
        action: { label: '立即重试', onClick: () => wsManager.forceReconnect() },
      })
    }
  }, [connected])
}
