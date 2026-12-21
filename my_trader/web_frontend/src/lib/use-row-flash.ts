/**
 * 整行闪烁 hook —— 用于"刚成交"瞬间高亮（OrdersView / PositionsView 等）。
 *
 * 与 ``useFlashOnChange``（cell 级闪烁）的区别：
 *   - useFlashOnChange 监听数值变化、按 "现价升=红/降=绿" 自动判断 side
 *   - useRowFlash 监听任意 ``changeKey`` 变化、由调用方显式传入 ``side``
 *     （成交事件是"哪一边"由订单 side 决定，不是价格涨跌）
 *
 * 用法：
 *   const flash = useRowFlash(o.filled_quantity, o.side === 'BUY' ? 'up' : 'down')
 *   <div className={cn('grid ...', flash)}>...</div>
 *
 * 实现：CSS keyframe ``hx-row-flash-up`` / ``hx-row-flash-down`` 定义在
 * ``index.css``，720ms 衰减。同值不闪、首次挂载不闪。
 *
 * 渲染包装组件见同目录 ``RowFlash.tsx``（render-prop 包装）。
 */
import { useEffect, useRef, useState } from 'react'

export const FLASH_DURATION_MS = 720

export function useRowFlash(
  changeKey: number | string | null | undefined,
  side: 'up' | 'down',
): string {
  const [cls, setCls] = useState('')
  const prevRef = useRef<typeof changeKey>(undefined)
  const timerRef = useRef<ReturnType<typeof setTimeout> | null>(null)

  useEffect(() => {
    if (changeKey == null) {
      prevRef.current = null
      return
    }
    const prev = prevRef.current
    prevRef.current = changeKey
    // 首次挂载不闪 + 同值不闪
    if (prev === undefined || prev === null || prev === changeKey) return

    const next = side === 'up' ? 'hx-row-flash-up' : 'hx-row-flash-down'
    setCls(next)
    if (timerRef.current) clearTimeout(timerRef.current)
    timerRef.current = setTimeout(() => setCls(''), FLASH_DURATION_MS)
  }, [changeKey, side])

  useEffect(() => () => {
    if (timerRef.current) clearTimeout(timerRef.current)
  }, [])

  return cls
}
