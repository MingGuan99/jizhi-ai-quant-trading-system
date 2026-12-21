import { useRef, useEffect, useCallback } from 'react'

/**
 * 通用 hook，返回组件的 mounted 状态检查函数
 * 用于在异步操作完成后判断组件是否仍挂载，避免内存泄漏
 */
export const useMounted = (): () => boolean => {
  const mountedRef = useRef(true)

  useEffect(() => {
    mountedRef.current = true
    return () => {
      mountedRef.current = false
    }
  }, [])

  return useCallback(() => mountedRef.current, [])
}