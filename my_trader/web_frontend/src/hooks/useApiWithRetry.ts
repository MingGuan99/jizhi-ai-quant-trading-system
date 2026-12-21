import { useCallback, useRef } from 'react'
import { fetchWithAuth } from '@/lib/auth'
import { toast } from 'sonner'

interface RetryConfig {
  maxRetries?: number
  retryDelayMs?: number
  showErrorToast?: boolean
  ignoreAbortError?: boolean
}

const DEFAULT_CONFIG: RetryConfig = {
  maxRetries: 1,
  retryDelayMs: 1000,
  showErrorToast: true,
  ignoreAbortError: true,
}

export function useApiWithRetry() {
  const abortRef = useRef<AbortController | null>(null)
  // V8 (2026-08-07): 代次守卫 —— 旧 call 在重试等待期间被新 call 顶替后,
  // 醒来会覆盖 abortRef 并越权续发请求 (竞态); 用单调递增代次识别"最新一次调用",
  // 被顶替的旧 call 在循环顶/响应到达时直接丢弃退出
  const genRef = useRef(0)

  const call = useCallback(
    async <T>(url: string, init?: RequestInit, config?: RetryConfig): Promise<Awaited<ReturnType<typeof fetchWithAuth<T>>>> => {
      const { maxRetries, retryDelayMs, showErrorToast, ignoreAbortError } = { ...DEFAULT_CONFIG, ...config }
      // 新 call 前 abort 上一次未完成的请求：abortRef 仅存单个 controller，并发 call()
      // 或重试期间外部 abort() 只能取消最新；这里主动 abort 上一条，使其 fetch 抛
      // AbortError 并经 ignoreAbortError 优雅返回，避免两条请求并行写同一 store。
      const myGen = ++genRef.current
      if (abortRef.current) {
        abortRef.current.abort()
      }
      let attempt = 0
      let lastResult: Awaited<ReturnType<typeof fetchWithAuth<T>>> = { data: null, ok: false, status: 0 }

      while (attempt <= maxRetries!) {
        attempt++
        // V8: 重试等待期间被更新的 call 顶替 → 不再发请求, 静默退出
        if (myGen !== genRef.current) {
          return { data: null, ok: false, status: 0 }
        }
        const controller = new AbortController()
        abortRef.current = controller

        try {
          const result = await fetchWithAuth<T>(url, {
            ...init,
            signal: controller.signal,
          })

          // V8: 在途响应到达时已被顶替 → 丢弃旧结果, 防旧数据覆盖新状态
          if (myGen !== genRef.current) {
            return { data: null, ok: false, status: 0 }
          }

          // 4xx(除 401/403) 视为永久性错误,直接返回不重试,避免无意义重试
          if (result.status >= 400 && result.status < 500 && result.status !== 401 && result.status !== 403) {
            if (showErrorToast) {
              toast.error(`请求失败: HTTP ${result.status}`)
            }
            return result
          }
          // OK 或 401/403(auth 错误由 fetchWithAuth 内部已处理)直接返回
          if (result.ok || result.status === 401 || result.status === 403) {
            return result
          }
          // 5xx 等可重试错误: 记录 lastResult
          lastResult = result
          if (attempt <= maxRetries!) {
            await new Promise((r) => setTimeout(r, retryDelayMs))
          } else {
            // 重试用尽,弹 toast
            if (showErrorToast) {
              toast.error(`请求失败: HTTP ${result.status} (已重试 ${maxRetries} 次)`)
            }
          }
        } catch (e) {
          if (ignoreAbortError && (e as DOMException)?.name === 'AbortError') {
            return { data: null, ok: false, status: 0 }
          }
          lastResult = { data: null, ok: false, status: 0 }
          if (attempt <= maxRetries!) {
            await new Promise((r) => setTimeout(r, retryDelayMs!))
          } else if (showErrorToast) {
            toast.error(`请求失败: ${e instanceof Error ? e.message : '网络错误'}`)
          }
        }
      }

      return lastResult
    },
    [],
  )

  const abort = useCallback(() => {
    // V8: 代次 +1 使所有在途 call (含重试等待中的) 失效, 不只取消当前 controller
    genRef.current++
    abortRef.current?.abort()
    abortRef.current = null
  }, [])

  return { call, abort }
}
