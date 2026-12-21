import { useEffect, useState } from 'react'

/**
 * 防抖 hook：延迟更新值，避免频繁触发计算
 * @param value 需要防抖的值
 * @param delay 延迟毫秒数，默认 300ms
 * @returns 防抖后的值
 */
export function useDebounce<T>(value: T, delay: number = 300): T {
  const [debouncedValue, setDebouncedValue] = useState<T>(value)

  useEffect(() => {
    const handler = setTimeout(() => {
      setDebouncedValue(value)
    }, delay)

    return () => {
      clearTimeout(handler)
    }
  }, [value, delay])

  return debouncedValue
}
