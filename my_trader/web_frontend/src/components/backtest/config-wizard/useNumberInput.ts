import { useEffect, useRef, useState } from 'react'

/**
 * 数字输入受控字符串封装（与 StepParameters / WalkForwardConfig 同模式）。
 *
 * 避免 `Number(e.target.value)` 把 "0." 等中间态塌缩；外部 initial 变更时同步。
 */
export function useNumberInput(initial: number | undefined) {
  // I1-246 (2026-08-17 盲核): 缺 initial_capital 的旧草稿/畸形模板传入 undefined,
  // String(undefined) 让输入框长期显示字面量 "undefined" —— 空值显示空串
  const [text, setText] = useState(initial != null ? String(initial) : '')
  const textRef = useRef(text)
  useEffect(() => {
    textRef.current = text
  }, [text])
  useEffect(() => {
    const prev = textRef.current
    const isIntermediate = prev === '' || prev === '-' || prev === '.' || prev === '-.'
    const n = Number(prev)
    const next = isIntermediate || Number.isNaN(n) || n !== initial ? String(initial ?? '') : prev
    if (next !== prev) setText(next)
  }, [initial])
  return {
    text,
    sync: (val: string, onChange: (n: number) => void) => {
      setText(val)
      if (val === '' || val === '-' || val === '.' || val === '-.') return
      const n = Number(val)
      if (!Number.isNaN(n)) onChange(n)
    },
  }
}
