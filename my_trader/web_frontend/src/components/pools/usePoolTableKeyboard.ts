/**
 * usePoolTableKeyboard.ts —— 池表键盘导航（S4 §4.7）
 *
 * SPEC `docs/股票池界面前端优化设计_SPEC_20260918.md` §4.7。
 *
 * 键位契约：
 *   ↑ / ↓        移动「光标行」（视觉焦点，不改变选中集）
 *   Enter        打开当前光标行详情
 *   Space        切换当前光标行选中态（多选）
 *   /            聚焦搜索框
 *   Escape       关闭浮层 / 清除光标
 *   Home / End   跳到首/末行
 *
 * 纪律：
 *  - 只在表格容器内响应（`containerRef` 上的 keydown），不劫持全局键盘。
 *  - 在 input/textarea/select/contenteditable 内**不拦截**（否则搜索框打不了字）。
 *  - 光标移动即 `scrollIntoView({ block: 'nearest' })`，与虚拟滚动配合不抖动。
 *  - 光标行不在 `rows` 里（换池/筛选后）时自动归零，不抛错。
 */

import { useCallback, useEffect, useRef, useState } from 'react'
import { isEditableShortcutTarget } from '@/lib/keyboard'
import type { PoolMember } from './poolTypes'

export interface PoolKeyboardApi {
  /** 当前光标行 code（null = 无光标） */
  cursorCode: string | null
  /** 表格容器的 tabIndex/ref 挂载点 */
  containerRef: React.RefObject<HTMLDivElement | null>
  /** 显式设置光标（鼠标 hover/点击时同步，避免键盘与鼠标两套焦点） */
  setCursorCode: (code: string | null) => void
}

export function usePoolTableKeyboard(opts: {
  rows: PoolMember[]
  onOpen: (row: PoolMember) => void
  onToggleSelect: (code: string) => void
  /** 聚焦搜索框；未提供则 `/` 不生效 */
  focusSearch?: () => void
}): PoolKeyboardApi {
  const { rows, onOpen, onToggleSelect, focusSearch } = opts
  const containerRef = useRef<HTMLDivElement>(null)
  const [cursorCode, setCursorCode] = useState<string | null>(null)

  // 行集变化后，光标行若已不存在则**在渲染期派生**为 null（而非 effect 里 setState）。
  // 理由：effect 内同步 setState 会触发级联渲染（react-hooks/set-state-in-effect），
  // 且「光标是否仍有效」本就是 rows × cursorCode 的纯函数，派生比同步更贴合 React 模型。
  const effectiveCursor = cursorCode && rows.some((r) => r.code === cursorCode) ? cursorCode : null

  /** 光标行滚动进视口（nearest 避免整页跳动） */
  const scrollToCursor = useCallback((code: string) => {
    const el = containerRef.current?.querySelector<HTMLElement>(`[data-code="${CSS.escape(code)}"]`)
    el?.scrollIntoView({ block: 'nearest' })
  }, [])

  const handleKeyDown = useCallback(
    (ev: KeyboardEvent) => {
      if (isEditableShortcutTarget(ev.target)) return
      if (rows.length === 0) return

      const idx = effectiveCursor ? rows.findIndex((r) => r.code === effectiveCursor) : -1

      switch (ev.key) {
        case 'ArrowDown': {
          ev.preventDefault()
          const next = rows[idx < 0 ? 0 : Math.min(idx + 1, rows.length - 1)]
          if (next) { setCursorCode(next.code); scrollToCursor(next.code) }
          break
        }
        case 'ArrowUp': {
          ev.preventDefault()
          const next = rows[idx < 0 ? rows.length - 1 : Math.max(idx - 1, 0)]
          if (next) { setCursorCode(next.code); scrollToCursor(next.code) }
          break
        }
        case 'Home': {
          ev.preventDefault()
          const next = rows[0]
          if (next) { setCursorCode(next.code); scrollToCursor(next.code) }
          break
        }
        case 'End': {
          ev.preventDefault()
          const next = rows[rows.length - 1]
          if (next) { setCursorCode(next.code); scrollToCursor(next.code) }
          break
        }
        case 'Enter': {
          if (idx < 0) return
          ev.preventDefault()
          onOpen(rows[idx])
          break
        }
        case ' ': {
          if (idx < 0) return
          ev.preventDefault()
          onToggleSelect(rows[idx].code)
          break
        }
        case 'Escape': {
          setCursorCode(null)
          break
        }
        case '/': {
          if (!focusSearch) return
          ev.preventDefault()
          focusSearch()
          break
        }
        default:
          break
      }
    },
    [rows, effectiveCursor, onOpen, onToggleSelect, focusSearch, scrollToCursor],
  )

  useEffect(() => {
    const el = containerRef.current
    if (!el) return
    el.addEventListener('keydown', handleKeyDown)
    return () => { el.removeEventListener('keydown', handleKeyDown) }
  }, [handleKeyDown])

  return { cursorCode: effectiveCursor, containerRef, setCursorCode }
}
