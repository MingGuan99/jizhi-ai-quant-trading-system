/**
 * 数值变化时返回一个临时高亮 className，让对应 cell 闪一下。
 *
 * 用法：
 *   const flash = useFlashOnChange(quote.last_price)
 *   <span className={cn('font-mono', flash)}>{quote.last_price}</span>
 *
 * 实现要点：
 *   - 与上一帧的值比较：上升 → hx-flash-up，下降 → hx-flash-down
 *   - 同值不闪、首次渲染不闪
 *   - 用 setTimeout 在动画结束后清掉 className，避免无限渲染
 *   - 只追踪有限数字，跳过 null/NaN/undefined（行情没到时不闪）
 */
import { useEffect, useRef, useState } from 'react'

const FLASH_DURATION_MS = 450

export function useFlashOnChange(value: number | null | undefined): string {
  const [cls, setCls] = useState('')
  const prevRef = useRef<number | null>(null)
  const timerRef = useRef<ReturnType<typeof setTimeout> | null>(null)

  useEffect(() => {
    if (value == null || !Number.isFinite(value)) {
      prevRef.current = null
      return
    }
    const prev = prevRef.current
    prevRef.current = value
    if (prev == null || prev === value) return
    const next = value > prev ? 'hx-flash-up' : 'hx-flash-down'
    setCls(next)
    if (timerRef.current) clearTimeout(timerRef.current)
    timerRef.current = setTimeout(() => setCls(''), FLASH_DURATION_MS)
  }, [value])

  useEffect(() => () => {
    if (timerRef.current) clearTimeout(timerRef.current)
  }, [])

  return cls
}
