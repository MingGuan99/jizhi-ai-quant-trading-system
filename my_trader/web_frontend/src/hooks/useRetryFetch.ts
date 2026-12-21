import { useState, useEffect, useCallback, useRef } from 'react'

export interface UseRetryFetchResult<T> {
  data: T | null
  loading: boolean
  error: string | null
  retry: () => void
}

/**
 * Generic data-fetching hook with manual retry support.
 *
 * @param fetchFn  Async function that returns data of type T. 接收 AbortSignal，
 *   透传给内部 fetch 后，卸载/重试顶替时可真正中止在途请求。
 * @param options.autoFetch  Whether to fetch on mount (default: true).
 * @returns { data, loading, error, retry }
 */
export function useRetryFetch<T>(
  fetchFn: (signal: AbortSignal) => Promise<T>,
  options?: { autoFetch?: boolean },
): UseRetryFetchResult<T> {
  const [data, setData] = useState<T | null>(null)
  const [loading, setLoading] = useState<boolean>(false)
  const [error, setError] = useState<string | null>(null)

  const fetchFnRef = useRef(fetchFn)
  // 在 render 期直接写 ref 违反 ref 规则（render 应保持纯函数）；
  // 改用 effect 在 commit 阶段同步最新 fetchFn，避免并发渲染下读到脏值。
  useEffect(() => {
    fetchFnRef.current = fetchFn
  })

  // P3-1 收敛 (2026-08-08)：一次性视图加载统一接 AbortController（FRONTEND_REVIEW
  // _state_dataflow_2026-08-08 剩余建议项 1）。卸载或新一次 doFetch 顶替时 abort
  // 在途请求；中止后静默返回，不再 setState 到已卸载组件。
  const abortRef = useRef<AbortController | null>(null)

  const doFetch = useCallback(async () => {
    abortRef.current?.abort()
    const ctrl = new AbortController()
    abortRef.current = ctrl
    setLoading(true)
    setError(null)
    try {
      const result = await fetchFnRef.current(ctrl.signal)
      if (ctrl.signal.aborted) return
      setData(result)
    } catch (err: unknown) {
      if (ctrl.signal.aborted) return
      const msg = err instanceof Error ? err.message : '请求失败'
      setError(msg)
    } finally {
      if (!ctrl.signal.aborted) setLoading(false)
    }
  }, [])

  useEffect(() => {
    return () => {
      abortRef.current?.abort()
    }
  }, [])

  useEffect(() => {
    if (options?.autoFetch !== false) {
      // eslint-disable-next-line react-hooks/set-state-in-effect -- mount-only 初次加载触发 fetch+setState，由后端响应门控非 cascade；与 ABLiveView/ChatView 等现有 view 同 pattern（全代码库 50+ 处标准豁免）
      doFetch()
    }
  }, [doFetch, options?.autoFetch])

  return { data, loading, error, retry: doFetch }
}