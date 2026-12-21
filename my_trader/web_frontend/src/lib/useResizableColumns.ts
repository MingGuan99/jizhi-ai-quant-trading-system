/**
 * 可拖动列宽 hook + 列可见性管理 —— 从 ``resizable-columns.tsx`` 拆出，
 * 让 .tsx 只导出组件以满足 react-refresh/only-export-components。
 *
 * 用法：
 *   const { gridTemplate, startResize, hidden, toggleHidden } = useResizableColumns(...)
 *   <div style={{ gridTemplateColumns: gridTemplate }}>...</div>
 *   <ColumnResizer onMouseDown={startResize(i)} label="..." />
 *   <ColumnPickerButton labels={...} hidden={hidden} onToggle={toggleHidden} />
 *
 * 隐藏列实现：grid 模板里把对应位置设为 `0px`，cell 仍渲染但被 grid 收缩为 0 不可见。
 * 这样不需要改原 cell 渲染逻辑，最少侵入。
 *
 * 持久化两份 LS：宽度数组 + 隐藏集合。
 */

import {
  useCallback,
  useEffect,
  useRef,
  useState,
  type MouseEvent as ReactMouseEvent,
} from 'react'
import { devNoop } from '@/lib/utils'

export const DEFAULT_RESIZE_MIN = 28

export interface ResizableColumnsApi {
  widths: number[]
  gridTemplate: string
  startResize: (index: number) => (e: ReactMouseEvent) => void
  reset: () => void
  hidden: ReadonlySet<number>
  toggleHidden: (index: number) => void
  showAll: () => void
}

export function useResizableColumns(
  storageKey: string,
  defaults: readonly number[],
  minWidth: number = DEFAULT_RESIZE_MIN,
): ResizableColumnsApi {
  const [widths, setWidths] = useState<number[]>(() => {
    try {
      const raw = localStorage.getItem(storageKey)
      if (raw) {
        const arr = JSON.parse(raw)
        if (
          Array.isArray(arr) &&
          arr.length === defaults.length &&
          arr.every((n) => typeof n === 'number' && Number.isFinite(n) && n > 0)
        ) {
          return arr
        }
      }
    } catch { devNoop('resizable:loadWidths') }
    return [...defaults]
  })

  const widthsRef = useRef(widths)
  useEffect(() => { widthsRef.current = widths }, [widths])

  const startResize = useCallback(
    (index: number) => (e: ReactMouseEvent) => {
      e.preventDefault()
      e.stopPropagation()
      const startX = e.clientX
      const startW = widthsRef.current[index]
      const prevCursor = document.body.style.cursor
      const prevSelect = document.body.style.userSelect
      document.body.style.cursor = 'col-resize'
      document.body.style.userSelect = 'none'

      const onMove = (ev: MouseEvent) => {
        const next = Math.max(minWidth, startW + (ev.clientX - startX))
        setWidths((prev) => {
          if (prev[index] === next) return prev
          const arr = prev.slice()
          arr[index] = next
          return arr
        })
      }
      const onUp = () => {
        window.removeEventListener('mousemove', onMove)
        window.removeEventListener('mouseup', onUp)
        document.body.style.cursor = prevCursor
        document.body.style.userSelect = prevSelect
        try { localStorage.setItem(storageKey, JSON.stringify(widthsRef.current)) } catch { devNoop('resizable:saveWidths') }
      }
      window.addEventListener('mousemove', onMove)
      window.addEventListener('mouseup', onUp)
    },
    [storageKey, minWidth],
  )

  const reset = useCallback(() => {
    setWidths([...defaults])
    try { localStorage.removeItem(storageKey) } catch { devNoop('resizable:resetWidths') }
  }, [storageKey, defaults])

  // ── 隐藏列管理 ────────────────────────────────────────────────
  const hiddenKey = `${storageKey}-hidden`
  const [hidden, setHidden] = useState<Set<number>>(() => {
    try {
      const raw = localStorage.getItem(hiddenKey)
      if (raw) {
        const arr = JSON.parse(raw)
        if (Array.isArray(arr)) return new Set(arr.filter((n) => typeof n === 'number'))
      }
    } catch { devNoop('resizable:loadHidden') }
    return new Set()
  })

  const toggleHidden = useCallback((index: number) => {
    setHidden((prev) => {
      const next = new Set(prev)
      if (next.has(index)) next.delete(index)
      else next.add(index)
      try { localStorage.setItem(hiddenKey, JSON.stringify([...next])) } catch { devNoop('resizable:saveHidden') }
      return next
    })
  }, [hiddenKey])

  const showAll = useCallback(() => {
    setHidden(new Set())
    try { localStorage.removeItem(hiddenKey) } catch { devNoop('resizable:showAll') }
  }, [hiddenKey])

  const gridTemplate = widths.map((w, i) => (hidden.has(i) ? '0px' : `${w}px`)).join(' ')
  return { widths, gridTemplate, startResize, reset, hidden, toggleHidden, showAll }
}
