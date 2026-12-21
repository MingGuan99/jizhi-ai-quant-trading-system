import { FOCUSABLE_SELECTOR, trapTabFocus } from '@/lib/focusTrap'
import { useState, useCallback, useRef, useEffect, useId } from 'react'
import { createPortal } from 'react-dom'
import { Button } from '@/components/ui/button'
import { useFontZoom } from '@/contexts/font-zoom.hooks'

interface ConfirmState {
  open: boolean
  title: string
  message: string
  confirmLabel: string
  variant: 'destructive' | 'default'
}

const initialState: ConfirmState = {
  open: false,
  title: '',
  message: '',
  confirmLabel: '确认',
  variant: 'default',
}

export function useConfirm() {
  const [state, setState] = useState<ConfirmState>(initialState)
  const resolveRef = useRef<((value: boolean) => void) | null>(null)
  // R29-01：焦点管理 — open 时记录打开前焦点 / Esc / Tab 陷阱 / close 时还原
  const panelRef = useRef<HTMLDivElement>(null)
  const previousFocusRef = useRef<HTMLElement | null>(null)
  // R52-01：每个 useConfirm 实例都要 per-instance 唯一 id，否则 Sidebar 和
  // SettingsPanel 两个调用方同时各自 confirm() 时（虽不常见但完全可能），
  // 两个 alertdialog 都会写入 id="confirm-title" 造成 WCAG 4.1.1 重复 id
  // 且屏幕阅读器 aria-labelledby 会解析到先入 DOM 的那一个，使第二个 dialog
  // 朗读完全错误的标题文本。
  const reactId = useId()
  const titleId = `${reactId}-title`
  const descId = `${reactId}-desc`

  const confirm = useCallback(
    (options: { title?: string; message: string; confirmLabel?: string; variant?: 'destructive' | 'default' }): Promise<boolean> =>
      new Promise((resolve) => {
        if (resolveRef.current) {
          resolveRef.current(false)
        }
        resolveRef.current = resolve
        setState({
          open: true,
          title: options.title ?? '确认操作',
          message: options.message,
          confirmLabel: options.confirmLabel ?? '确认',
          variant: options.variant ?? 'default',
        })
      }),
    [],
  )

  const handleClose = useCallback(
    (value: boolean) => {
      const r = resolveRef.current
      resolveRef.current = null
      setState(initialState)
      r?.(value)
    },
    [],
  )

  // R29-01：open 时记录焦点、聚焦首个按钮；close 时还原焦点
  // PR-1 G5：同步聚焦（不再用 requestAnimationFrame 延后）。rAF 延后 ~16ms 会让
  // 弹窗打开后立即按 Enter/Tab 的键盘用户焦点落空 → 确认/取消按钮 a11y 不可达。
  // useEffect 在 DOM 提交后运行，portal 已挂载、按钮可聚焦，无需再延后。
  useEffect(() => {
    if (state.open) {
      previousFocusRef.current = (document.activeElement as HTMLElement) ?? null
      const firstFocusable = panelRef.current?.querySelector<HTMLElement>(
        FOCUSABLE_SELECTOR,
      )
      firstFocusable?.focus()
    } else {
      previousFocusRef.current?.focus()
      previousFocusRef.current = null
    }
  }, [state.open])

  // R29-01：Esc 关闭（取消）+ Tab 焦点陷阱
  useEffect(() => {
    if (!state.open) return
    function onKey(e: KeyboardEvent) {
      if (e.key === 'Escape') { handleClose(false); return }
      if (e.key !== 'Tab') return
      trapTabFocus(panelRef.current, e)
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [state.open, handleClose])

  const fontZoom = useFontZoom()
  const dialog = state.open
    ? createPortal(
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/50"
          role="alertdialog"
          aria-modal="true"
          aria-labelledby={titleId}
          aria-describedby={descId}
          style={fontZoom !== 1 ? { zoom: fontZoom } : undefined}
        >
          <div ref={panelRef} className="max-w-sm rounded-lg border bg-card p-4 shadow-xl">
            <h3 id={titleId} className="mb-2 text-sm font-semibold">
              {state.title}
            </h3>
            <p id={descId} className="mb-4 text-xs text-muted-foreground">
              {state.message}
            </p>
            <div className="flex justify-end gap-2">
              <Button size="sm" variant="outline" onClick={() => handleClose(false)}>
                取消
              </Button>
              <Button
                size="sm"
                variant={state.variant === 'destructive' ? 'destructive' : 'default'}
                onClick={() => handleClose(true)}
              >
                {state.confirmLabel}
              </Button>
            </div>
          </div>
        </div>,
        document.body,
      )
    : null

  return { confirm, ConfirmDialog: () => <>{dialog}</> }
}
