import { FOCUSABLE_SELECTOR, trapTabFocus } from '@/lib/focusTrap'
import { useEffect, useId, useRef } from 'react'
import { createPortal } from 'react-dom'
import { X } from 'lucide-react'
import { cn } from '@/lib/utils'
import { useFontZoom } from '@/contexts/font-zoom.hooks'

interface DialogProps {
  open: boolean
  onClose: () => void
  title?: string
  description?: string
  children: React.ReactNode
  className?: string
  /** A0-2（2026-07-24）：固定在标题下方、不随内容滚动的区域（如向导步骤指示器） */
  headerExtra?: React.ReactNode
  /** A0-2（2026-07-24）：固定在面板底部、不随内容滚动的区域（如向导导航按钮） */
  footer?: React.ReactNode
  /** A0-4（2026-07-24）：面板级内联样式；用于向 portal 弹窗注入 --bt-* 密度 CSS 变量 */
  style?: React.CSSProperties
}

export function Dialog({ open, onClose, title, description, children, className, headerExtra, footer, style }: DialogProps) {
  const fontZoom = useFontZoom()
  const panelRef = useRef<HTMLDivElement>(null)
  const previousFocusRef = useRef<HTMLElement | null>(null)
  const zoomStyle = fontZoom !== 1 ? { zoom: fontZoom } : undefined
  // R52-01：用 useId 生成 per-instance 唯一 id，避免多个 Dialog 同时挂载时
  // 共享 'dialog-title' / 'dialog-description' 造成 WCAG 4.1.1 重复 id 违规
  // 以及 aria-labelledby/aria-describedby 解析到错误元素。
  const reactId = useId()
  const titleId = `${reactId}-title`
  const descId = `${reactId}-desc`

  useEffect(() => {
    if (!open) return
    previousFocusRef.current = document.activeElement as HTMLElement
    requestAnimationFrame(() => {
      const firstFocusable = panelRef.current?.querySelector<HTMLElement>(
        FOCUSABLE_SELECTOR,
      )
      firstFocusable?.focus()
    })
    // 用 cleanup 还原焦点:open true→false 时执行,
    // 且父组件在 open=true 期间直接卸载 Dialog 时也执行(避免焦点丢失)
    return () => {
      previousFocusRef.current?.focus()
      previousFocusRef.current = null
    }
  }, [open])

  useEffect(() => {
    if (!open) return
    function onKey(e: KeyboardEvent) {
      if (e.key === 'Escape') { onClose(); return }
      if (e.key !== 'Tab') return
      trapTabFocus(panelRef.current, e)
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [open, onClose])

  if (!open) return null

  return createPortal(
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/50"
      style={zoomStyle}
      role="dialog"
      aria-modal="true"
      aria-labelledby={title ? titleId : undefined}
      aria-label={title ? undefined : '对话框'}
      aria-describedby={description ? descId : undefined}
      onClick={(e) => { if (e.target === e.currentTarget) onClose() }}
    >
      {/* A0-1（2026-07-24）视口契约：max-h + flex 列 + 内容区独立滚动。
          禁止回退为无高度约束的面板 —— 内容偏长时会上下裁切且整页无法滚动
          （见 docs/回测前端UI布局优化与重构方案_20260724.md §2.1，有棘轮测试看护）。 */}
      <div
        ref={panelRef}
        style={style}
        className={cn(
          'relative flex max-h-[85dvh] w-full max-w-md flex-col rounded-lg border bg-card shadow-xl',
          className,
        )}
      >
        {/* 关闭按钮始终渲染(置于面板右上角顶层),title 缺失时也能关闭 + 提供可点击区域 */}
        <button
          onClick={onClose}
          className="absolute right-3 top-3 inline-flex h-7 w-7 items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
          aria-label="关闭"
        >
          {/* R52-04：装饰图标挂 aria-hidden，避免某些 SR 在 aria-label 之外重复朗读 svg 内容 */}
          <X className="h-4 w-4" aria-hidden="true" />
        </button>
        {title && (
          <div className="shrink-0 border-b px-4 py-3 pr-10">
            <h2 id={titleId} className="text-sm font-semibold">{title}</h2>
          </div>
        )}
        {description && (
          <p id={descId} className="shrink-0 px-4 pt-3 pr-10 text-xs text-muted-foreground">
            {description}
          </p>
        )}
        {headerExtra && (
          <div data-testid="dialog-header-extra" className="shrink-0 border-b px-4 py-3">
            {headerExtra}
          </div>
        )}
        <div data-testid="dialog-body" className="min-h-0 flex-1 overflow-y-auto p-4">
          {children}
        </div>
        {footer && (
          <div data-testid="dialog-footer" className="shrink-0 border-t px-4 py-3">
            {footer}
          </div>
        )}
      </div>
    </div>,
    document.body,
  )
}

interface DialogFooterProps {
  children: React.ReactNode
  className?: string
}

export function DialogFooter({ children, className }: DialogFooterProps) {
  return (
    <div className={cn('flex items-center justify-end gap-2 pt-2', className)}>
      {children}
    </div>
  )
}
