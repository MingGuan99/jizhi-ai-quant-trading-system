import { useEffect, useReducer, useRef } from 'react'
import { toast } from 'sonner'
import { useAppStore } from '@/stores/app'
import { wsManager } from '@/stores/websocket'
import { getIsTauri, startBackend } from '@/lib/tauri'
import { formatBackendStartError } from '@/lib/loginBackendRecovery'

// WS 断线后的指数退避状态机：由底部状态栏的离线重连入口使用（原顶部 HUD 已移除）
type State = {
  retrying: boolean
  retryCount: number
  nextRetrySec: number
  isCountingDown: boolean
}
type Action =
  | { type: 'connected' }
  | { type: 'start_retry'; backoffSec: number }
  | { type: 'tick' }
  | { type: 'manual_retry' }
  | { type: 'release_retrying' }
  | { type: 'countdown_done' }

function reducer(state: State, action: Action): State {
  switch (action.type) {
    case 'connected':
      return { retrying: false, retryCount: 0, nextRetrySec: 0, isCountingDown: false }
    case 'start_retry': {
      const newCount = state.retryCount + 1
      return { ...state, retryCount: newCount, nextRetrySec: action.backoffSec, isCountingDown: true }
    }
    case 'tick':
      return { ...state, nextRetrySec: Math.max(0, state.nextRetrySec - 1) }
    case 'manual_retry':
      return { ...state, retrying: true, retryCount: 0, nextRetrySec: 0, isCountingDown: false }
    case 'release_retrying':
      return { ...state, retrying: false }
    case 'countdown_done':
      return { ...state, isCountingDown: false }
    default:
      return state
  }
}

export function useConnectionRetry() {
  const connected = useAppStore((s) => s.connected)
  const error = useAppStore((s) => s.connectionError)
  const [state, dispatch] = useReducer(reducer, {
    retrying: false,
    retryCount: 0,
    nextRetrySec: 0,
    isCountingDown: false,
  })
  const timerRef = useRef<ReturnType<typeof setInterval> | null>(null)
  // R39-03：handleRetry 中 setTimeout 句柄需追踪，否则组件卸载后定时器仍会触发 dispatch
  // → React 18 警告 "Can't perform a React state update on an unmounted component"，
  // 同时也会让快速重复点击堆积多个 release timer 导致 retrying 状态被错误清掉。
  const retryReleaseRef = useRef<ReturnType<typeof setTimeout> | null>(null)
  const prevConnectedRef = useRef(connected)

  useEffect(() => {
    if (connected && !prevConnectedRef.current) {
      dispatch({ type: 'connected' })
      if (timerRef.current) {
        clearInterval(timerRef.current)
        timerRef.current = null
      }
    }
    prevConnectedRef.current = connected
  }, [connected])

  // 巡检修复 (2026-08-08): 原实现把 dispatch(start_retry) 与 setInterval 放在同一 effect，
  // dispatch 改变的 isCountingDown/retryCount 恰是该 effect 依赖 → effect 立即重跑，
  // cleanup 把刚创建的 interval 清掉，而重跑时 isCountingDown=true 不再重建 →
  // 倒计时永远冻结在初始 backoffSec（断线期间重连入口一直显示「1s 后重试」不动）。
  // 拆分：本 effect 只负责「决定是否开始一轮倒计时」，不碰 timer。
  useEffect(() => {
    if (connected || error?.code === 'auth') return
    if (!state.retrying && !state.isCountingDown) {
      // F-022 (2026-08-16): 倒计时对齐 wsManager 真实退避（3s×1.5^n 封顶 60s）——
      // 旧实现自算 2^n，UI 显示与实际重连时机脱节；达重连上限（null）时停表，
      // 由底栏重连入口提示用户手动重试。
      const backoffSec = wsManager.reconnectBackoffSec
      if (backoffSec == null) return
      dispatch({ type: 'start_retry', backoffSec })
    }
  }, [connected, state.retrying, state.isCountingDown, state.retryCount, error?.code])

  // 倒计时 ticker：只跟随 isCountingDown 起停。tick 每秒推进 nextRetrySec；
  // isCountingDown 变 false（countdown_done / connected / manual_retry）时 cleanup 清表。
  useEffect(() => {
    if (!state.isCountingDown) return
    timerRef.current = setInterval(() => {
      dispatch({ type: 'tick' })
    }, 1000)
    return () => {
      if (timerRef.current) {
        clearInterval(timerRef.current)
        timerRef.current = null
      }
    }
  }, [state.isCountingDown])

  // 倒计时归零 → 关闭本轮倒计时（timer 由上面 effect 的 cleanup 清除），
  // isCountingDown 变 false 会触发首个 effect 开启下一轮（retryCount+1、退避翻倍）。
  useEffect(() => {
    if (state.isCountingDown && state.nextRetrySec <= 0) {
      dispatch({ type: 'countdown_done' })
    }
  }, [state.isCountingDown, state.nextRetrySec])

  // R39-03：在 hook 顶层注册卸载清理，确保 release timer 不会在组件销毁后触发 dispatch
  useEffect(() => {
    return () => {
      if (retryReleaseRef.current) {
        clearTimeout(retryReleaseRef.current)
        retryReleaseRef.current = null
      }
    }
  }, [])

  // 2026-09-28（真机事故）：WS 重连只解决「后端在跑但链路断了」；**后端进程压根没起来**
  // （单实例锁被旧实例占着 / 启动失败）时，红 wifi 徽章点多少次都只是空转，用户看到
  // 的只有各处「网络错误」，看不到真因。故手工重试时在桌面端**幂等**补一次拉起后端，
  // 把 Rust 侧错误（内含 launcher 尾部日志，如「检测到迅投量化终端已在运行（PID x）：
  // 请先退出已运行实例」）原样透出。浏览器模式保持原行为（无桌面壳可拉）。
  const startingRef = useRef(false)

  async function recoverBackendIfDesktop() {
    if (!getIsTauri() || startingRef.current) return
    startingRef.current = true
    try {
      const res = await startBackend(undefined, undefined, undefined, false)
      toast.success(res?.already_running === true ? '后端已在运行，正在重连…' : '后端已拉起，正在重连…')
    } catch (e) {
      toast.error(`后端启动失败：${formatBackendStartError(e)}`)
    } finally {
      startingRef.current = false
    }
  }

  function handleRetry() {
    dispatch({ type: 'manual_retry' })
    wsManager.forceReconnect()
    toast.info('正在重新连接…')
    void recoverBackendIfDesktop()
    // R39-03：快速重复点击时，先清掉旧 timer，避免堆积导致 retrying 状态被错误清掉
    if (retryReleaseRef.current) {
      clearTimeout(retryReleaseRef.current)
    }
    retryReleaseRef.current = setTimeout(() => {
      retryReleaseRef.current = null
      dispatch({ type: 'release_retrying' })
    }, 3000)
  }

  return {
    retrying: state.retrying,
    retryCount: state.retryCount,
    nextRetrySec: state.nextRetrySec,
    handleRetry,
  }
}
