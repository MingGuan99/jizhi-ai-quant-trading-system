import { useState, useEffect, useRef, useCallback, useDeferredValue, useMemo } from 'react'
import { Input } from '@/components/ui/input'
import { getSymbolOptions } from '../shared/backtestApi'
import { cn } from '@/lib/utils'

interface SymbolInputProps {
  value: string
  onChange?: (value: string) => void
  placeholder?: string
  id?: string
}

export function SymbolInput({ value, onChange, placeholder = '标的代码，如 600519.SH', id }: SymbolInputProps) {
  const [symbols, setSymbols] = useState<string[]>([])
  const [open, setOpen] = useState(false)
  const [highlightIdx, setHighlightIdx] = useState(-1)
  const inputRef = useRef<HTMLInputElement>(null)
  const listRef = useRef<HTMLUListElement>(null)

  // 加载可用 symbol 列表
  useEffect(() => {
    let cancelled = false
    void (async () => {
      try {
        const { data } = await getSymbolOptions()
        if (!cancelled && data?.symbols) setSymbols(data.symbols)
      } catch (e) {
        console.warn('[SymbolInput] 符号列表加载失败:', e)
      }
    })()
    return () => { cancelled = true }
  }, [])

  // LOW-09 修复 (2026-07-16): 此前 onInputChange 每次按键同步执行三次 O(n) filter
  // (exact/prefix/contains), 大 symbol 池下拖慢输入. 改用 useDeferredValue 让输入值立即更新、
  // 过滤结果延迟计算, 配合 useMemo 缓存, 避免阻塞主线程输入.
  const deferredValue = useDeferredValue(value)
  const suggestions = useMemo(() => {
    const v = deferredValue.toUpperCase().trim()
    if (!v || v.length < 1) return []
    const exact = symbols.filter((s) => s.toUpperCase() === v)
    const prefix = symbols.filter((s) => s.toUpperCase().startsWith(v) && s.toUpperCase() !== v)
    const contains = symbols.filter((s) => s.toUpperCase().includes(v) && !s.toUpperCase().startsWith(v) && s.toUpperCase() !== v)
    return [...exact, ...prefix, ...contains].slice(0, 8)
  }, [symbols, deferredValue])

  const onInputChange = useCallback((v: string) => {
    onChange?.(v)
    setOpen(true)
    setHighlightIdx(-1)
  }, [onChange])

  const selectSuggestion = useCallback((s: string) => {
    onChange?.(s)
    setOpen(false)
    inputRef.current?.focus()
  }, [onChange])

  const handleKeyDown = useCallback((e: React.KeyboardEvent) => {
    if (!open || suggestions.length === 0) return
    if (e.key === 'ArrowDown') {
      e.preventDefault()
      setHighlightIdx((i) => Math.min(i + 1, suggestions.length - 1))
    } else if (e.key === 'ArrowUp') {
      e.preventDefault()
      setHighlightIdx((i) => Math.max(i - 1, 0))
    } else if (e.key === 'Enter' && highlightIdx >= 0) {
      e.preventDefault()
      selectSuggestion(suggestions[highlightIdx])
    } else if (e.key === 'Escape') {
      setOpen(false)
    }
  }, [open, suggestions, highlightIdx, selectSuggestion])

  // 点击外部关闭
  useEffect(() => {
    const handler = (e: MouseEvent) => {
      if (inputRef.current && !inputRef.current.contains(e.target as Node) &&
          listRef.current && !listRef.current.contains(e.target as Node)) {
        setOpen(false)
      }
    }
    document.addEventListener('mousedown', handler)
    return () => document.removeEventListener('mousedown', handler)
  }, [])

  return (
    <div className="relative">
      <Input
        ref={inputRef}
        id={id}
        value={value}
        onChange={(e) => onInputChange(e.target.value)}
        placeholder={placeholder}
        onFocus={() => setOpen(true)}
        onKeyDown={handleKeyDown}
        autoComplete="off"
        role="combobox"
        aria-expanded={open && suggestions.length > 0}
        aria-controls={id ? `${id}-suggestions` : undefined}
      />
      {open && suggestions.length > 0 && (
        <ul
          ref={listRef}
          id={id ? `${id}-suggestions` : undefined}
          role="listbox"
          className="absolute z-50 mt-1 max-h-48 w-full overflow-auto rounded-md border bg-popover shadow-md"
        >
          {suggestions.map((s, i) => (
            <li
              key={s}
              role="option"
              aria-selected={i === highlightIdx}
              onMouseDown={(e) => { e.preventDefault(); selectSuggestion(s) }}
              className={cn(
                'cursor-pointer px-3 py-1.5 text-xs',
                i === highlightIdx ? 'bg-accent text-accent-foreground' : 'hover:bg-muted',
              )}
            >
              {s}
            </li>
          ))}
        </ul>
      )}
    </div>
  )
}