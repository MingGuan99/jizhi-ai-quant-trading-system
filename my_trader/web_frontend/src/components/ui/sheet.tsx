import { useEffect, useId, useRef } from 'react'
import { createPortal } from 'react-dom'
import { X } from 'lucide-react'
import { cn } from '@/lib/utils'
import { useFontZoom } from '@/contexts/font-zoom.hooks'

interface SheetProps {
  open: boolean
  onClose: () => void
  side?: 'left' | 'right'
  title?: string
  children: React.ReactNode
  className?: string
  /** A2-1（2026-07-24）：内容层附加类（如 p-0 供向导工作台自管内边距与滚动） */
  bodyClassName?: string
  /** A2-1（2026-07-24）：面板级内联样式；用于向 portal 面板注入 --bt-* 密度 CSS 变量 */
  style?: React.CSSProperties
  /**
   * A2 热修（2026-07-24）：固定在面板底部、不随 body 滚动的区域。
   * 放在滚动 body 之外（与 Dialog footer 同构），保证向导导航按钮永远可见。
   */
  footer?: React.ReactNode
}

export function Sheet({ open, onClose, side = 'right', title, children, className, bodyClassName, style, footer }: SheetProps) {
  const prevFocusRef = useRef<HTMLElement | null>(null)
  const panelRef = useRef<HTMLDivElement | null>(null)
  const titleId = useId()
  const fontZoom = useFontZoom()
  const zoomStyle = fontZoom !== 1 ? { zoom: fontZoom } : undefined

  // R29-01：与 Dialog/CommandPalette 共享层一致的焦点协议
  //   open 时记录 previousFocus + 自动聚焦面板内首个可聚焦元素
  //   close 时还原焦点到打开前元素（避免焦点黑洞）
  useEffect(() => {
    if (open) {
      prevFocusRef.current = document.activeElement as HTMLElement
      document.body.style.overflow = 'hidden'
      // 延迟一帧让 portal 实际挂载到 DOM 后再 query
      const raf = requestAnimationFrame(() => {
        const panel = panelRef.current
        if (!panel) return
        const focusables = panel.querySelectorAll<HTMLElement>(
          'button, [href], input, select, textarea, [tabindex]:not([tabindex="-1"])',
        )
        focusables[0]?.focus()
      })
      return () => cancelAnimationFrame(raf)
    }
    document.body.style.overflow = ''
    prevFocusRef.current?.focus()
    return () => { document.body.style.overflow = '' }
  }, [open])

  // Esc 关闭 + Tab 焦点陷阱（不可逃逸到背景层）
  useEffect(() => {
    if (!open) return
    function onKey(e: KeyboardEvent) {
      if (e.key === 'Escape') { onClose(); return }
      if (e.key !== 'Tab') return
      const panel = panelRef.current
      if (!panel) return
      const focusables = Array.from(
        panel.querySelectorAll<HTMLElement>(
          'button, [href], input, select, textarea, [tabindex]:not([tabindex="-1"])',
        ),
      ).filter((el) => !el.hasAttribute('disabled'))
      if (focusables.length === 0) return
      const first = focusables[0]!
      const last = focusables[focusables.length - 1]!
      const active = document.activeElement as HTMLElement | null
      if (e.shiftKey && active === first) {
        e.preventDefault()
        last.focus()
      } else if (!e.shiftKey && active === last) {
        e.preventDefault()
        first.focus()
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [open, onClose])

  if (!open) return null

  return createPortal(
    <div className="fixed inset-0 z-50" style={zoomStyle}>
      <div
        className="absolute inset-0 bg-black/50 transition-opacity"
        onClick={onClose}
      />
      <div
        ref={panelRef}
        role="dialog"
        aria-modal="true"
        aria-labelledby={title ? titleId : undefined}
        aria-label={title ? undefined : '侧边面板'}
        style={style}
        className={cn(
          'absolute inset-y-0 z-50 flex w-80 flex-col bg-card shadow-xl transition-transform',
          side === 'right' ? 'right-0' : 'left-0',
          className,
        )}
      >
        {title && (
          <div className="flex items-center justify-between border-b px-4 py-3">
            <h2 id={titleId} className="text-sm font-semibold">{title}</h2>
            <button
              onClick={onClose}
              className="inline-flex h-7 w-7 items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
              aria-label="关闭"
            >
              <X className="h-4 w-4" />
            </button>
          </div>
        )}
        {/* A1-3（2026-07-24）：内容层升级为 flex 列（min-h-0 收缩契约），
            使子级 `flex-1 overflow-hidden`（如回测页 ExperimentTree 宿主）高度契约成立；
            普通长内容仍由 overflow-y-auto 兜底滚动 */}
        <div className={cn('flex min-h-0 flex-1 flex-col overflow-y-auto p-4', bodyClassName)}>{children}</div>
        {footer && (
          <div data-testid="sheet-footer" className="shrink-0 border-t px-4 py-3">
            {footer}
          </div>
        )}
      </div>
    </div>,
    document.body,
  )
}
