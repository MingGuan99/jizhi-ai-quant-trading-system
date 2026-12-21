/**
 * 列分隔条组件 + 列可见性 picker 组件。Hook + 类型见 ``useResizableColumns.ts``。
 *
 * 设计意图见 ``useResizableColumns.ts`` 顶部注释；本文件只保留 JSX 组件，
 * 以满足 react-refresh/only-export-components。
 */

import {
  useEffect,
  useMemo,
  useRef,
  useState,
  type MouseEvent as ReactMouseEvent,
} from 'react'
import { Eye, EyeOff, Settings2 } from 'lucide-react'
import { cn } from '@/lib/utils'

/**
 * 表头列可见性 picker：齿轮按钮 + 弹层复选框，
 * 让用户像 Excel 那样勾选哪些列显示 / 隐藏。
 *
 * 用法：放在表头工具栏（搜索框旁边），传 labels 数组（与列定义一一对应）+ hidden + toggle。
 * lockedIndices 里的列不显示在 picker 里（如展开按钮、复选框这种 0 宽控制列）。
 */
export function ColumnPickerButton({
  labels,
  hidden,
  onToggle,
  onShowAll,
  lockedIndices,
  triggerLabel = '列',
}: {
  labels: readonly (string | { label: string; locked?: boolean })[]
  hidden: ReadonlySet<number>
  onToggle: (index: number) => void
  onShowAll?: () => void
  lockedIndices?: ReadonlySet<number>
  triggerLabel?: string
}) {
  const [open, setOpen] = useState(false)
  const wrapRef = useRef<HTMLDivElement | null>(null)
  useEffect(() => {
    if (!open) return
    const onDoc = (e: MouseEvent) => {
      if (!wrapRef.current?.contains(e.target as Node)) setOpen(false)
    }
    document.addEventListener('mousedown', onDoc)
    return () => document.removeEventListener('mousedown', onDoc)
  }, [open])

  const items = useMemo(() => {
    const locked = lockedIndices ?? new Set<number>()
    return labels
      .map((l, i) => ({
        index: i,
        label: typeof l === 'string' ? l : l.label,
        locked: locked.has(i) || (typeof l !== 'string' && l.locked === true),
      }))
      .filter((it) => !it.locked && it.label.trim().length > 0)
  }, [labels, lockedIndices])

  const visibleCount = items.filter((it) => !hidden.has(it.index)).length

  return (
    <div ref={wrapRef} className="relative inline-block">
      <button
        type="button"
        onClick={() => setOpen((v) => !v)}
        className="inline-flex h-6 items-center gap-1 rounded border border-border/60 bg-card px-2 text-[10px] text-muted-foreground hover:bg-muted hover:text-foreground"
        title="选择显示列"
      >
        <Settings2 className="h-3 w-3" />
        {triggerLabel}
        <span className="font-mono tabular-nums opacity-70">{visibleCount}/{items.length}</span>
      </button>
      {open && (
        <div className="absolute right-0 top-7 z-50 w-44 rounded-md border bg-popover p-1 text-popover-foreground shadow-lg">
          <div className="mb-1 flex items-center justify-between px-2 pt-1 text-[10px] text-muted-foreground">
            <span>显示列</span>
            {onShowAll && (
              <button
                type="button"
                className="rounded px-1.5 py-0.5 hover:bg-muted hover:text-foreground"
                onClick={onShowAll}
              >
                全部显示
              </button>
            )}
          </div>
          <ul className="max-h-72 overflow-y-auto">
            {items.map((it) => {
              const isHidden = hidden.has(it.index)
              return (
                <li key={it.index}>
                  <button
                    type="button"
                    onClick={() => onToggle(it.index)}
                    className={cn(
                      'flex w-full items-center gap-2 rounded px-2 py-1 text-left text-[11px] hover:bg-muted',
                      isHidden && 'text-muted-foreground',
                    )}
                  >
                    {isHidden ? (
                      <EyeOff className="h-3 w-3 shrink-0 opacity-60" />
                    ) : (
                      <Eye className="h-3 w-3 shrink-0 text-primary" />
                    )}
                    <span className="flex-1 truncate">{it.label}</span>
                  </button>
                </li>
              )
            })}
          </ul>
        </div>
      )}
    </div>
  )
}

export function ColumnResizer({
  onMouseDown,
  label,
}: {
  onMouseDown: (e: ReactMouseEvent) => void
  label: string
}) {
  // 命中区 20px 宽（透明可拖，鼠标在表头列界 ±10px 内就触发 col-resize 光标），
  // 中间画一条 2px 主色淡竖线常态可见，hover/active 时整条 4px 高亮变粗。
  return (
    <span
      role="separator"
      aria-orientation="vertical"
      aria-label={`调整 ${label} 列宽`}
      onMouseDown={onMouseDown}
      onDoubleClick={(e) => e.stopPropagation()}
      className="group absolute right-[-10px] top-0 z-10 flex h-full w-5 cursor-col-resize select-none items-stretch justify-center"
    >
      <span
        aria-hidden="true"
        className="h-full w-[2px] bg-primary/35 transition-all duration-100 group-hover:w-1 group-hover:bg-primary group-active:w-1 group-active:bg-primary"
      />
    </span>
  )
}
