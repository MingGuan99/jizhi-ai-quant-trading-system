// L-36 (2026-07-21): 通用 undo / redo hook.
//
// 旧实现 DashboardView 的备注 / ExperimentTree 的实验重命名等编辑操作
// 均无 undo 支持, 误删/误改后只能重新输入. useHistory 提供轻量状态历史栈,
// 任何 stateful 编辑组件可通过 useHistory(value, setValue) 接入 undo/redo.
//
// 设计:
//   - past/future 双栈, present 即当前值
//   - set() 推入 past, 清空 future (新动作断开 redo 链)
//   - undo() 从 past 弹出压入 future, present 复位
//   - redo() 从 future 弹出压入 past, present 推进
//   - 内存约束: maxHistory 限制栈深度 (默认 50), 防 long-edit session 内存膨胀
//   - 持久化: 不内置 localStorage (调用方需时自行持久化 present)
//
// 复用范式:
//   const { state, set, undo, redo, canUndo, canRedo } = useHistory(initialValue)
//   <input value={state} onChange={(e) => set(e.target.value)} />
//   <button onClick={undo} disabled={!canUndo}>撤销</button>
//   <button onClick={redo} disabled={!canRedo}>重做</button>

import { useCallback, useState } from 'react'

interface HistoryState<T> {
  past: T[]
  present: T
  future: T[]
}

export interface UseHistoryResult<T> {
  state: T
  set: (next: T | ((prev: T) => T)) => void
  undo: () => void
  redo: () => void
  canUndo: boolean
  canRedo: boolean
  reset: (next: T) => void
}

const DEFAULT_MAX_HISTORY = 50

export function useHistory<T>(
  initialValue: T | (() => T),
  options: { maxHistory?: number } = {},
): UseHistoryResult<T> {
  const maxHistory = options.maxHistory ?? DEFAULT_MAX_HISTORY
  // history 三元组直接用 useState 持有 — set/undo/redo/reset 通过 setHistory 更新,
  // 触发 rerender 使 state/canUndo/canRedo 自动重算.
  // 支持 lazy initializer (与 useState 同款): 避免每次 render 都执行昂贵初始化.
  const [history, setHistory] = useState<HistoryState<T>>(() => {
    const init = typeof initialValue === 'function' ? (initialValue as () => T)() : initialValue
    return { past: [], present: init, future: [] }
  })

  const set = useCallback(
    (next: T | ((prev: T) => T)) => {
      setHistory((cur) => {
        const prev = cur.present
        const value = typeof next === 'function' ? (next as (p: T) => T)(prev) : next
        // 相同值跳过 (避免每次按键都推栈); 返回同一引用触发 React bailout, 不 rerender.
        if (Object.is(prev, value)) return cur
        const past = [...cur.past, prev]
        // 限长: 旧栈底丢弃, 保持 maxHistory 深度
        if (past.length > maxHistory) past.shift()
        return { past, present: value, future: [] }
      })
    },
    [maxHistory],
  )

  const undo = useCallback(() => {
    setHistory((cur) => {
      const { past, present, future } = cur
      if (past.length === 0) return cur
      const previous = past[past.length - 1]
      return {
        past: past.slice(0, -1),
        present: previous,
        future: [present, ...future],
      }
    })
  }, [])

  const redo = useCallback(() => {
    setHistory((cur) => {
      const { past, present, future } = cur
      if (future.length === 0) return cur
      const next = future[0]
      return {
        past: [...past, present],
        present: next,
        future: future.slice(1),
      }
    })
  }, [])

  const reset = useCallback((next: T) => {
    setHistory({ past: [], present: next, future: [] })
  }, [])

  return {
    state: history.present,
    set,
    undo,
    redo,
    canUndo: history.past.length > 0,
    canRedo: history.future.length > 0,
    reset,
  }
}
