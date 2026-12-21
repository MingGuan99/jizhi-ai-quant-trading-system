import { trapTabFocus } from '@/lib/focusTrap'
import { useEffect, useRef } from 'react'
import { createPortal } from 'react-dom'
import { Clock, LogOut } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { useFontZoom } from '@/contexts/font-zoom.hooks'

interface Props {
  remainingSec: number
  onExtend: () => void
  onLogout: () => void
}

export function SessionTimeoutWarning({ remainingSec, onExtend, onLogout }: Props) {
  const min = Math.floor(remainingSec / 60)
  const sec = remainingSec % 60
  const fontZoom = useFontZoom()
  const zoomStyle = fontZoom !== 1 ? { zoom: fontZoom } : undefined
  const dialogRef = useRef<HTMLDivElement>(null)
  const previousFocusRef = useRef<HTMLElement | null>(null)

  useEffect(() => {
    // 挂载时记录触发元素的焦点, 卸载时恢复 (与 OrderConfirmDialog / EmergencyStopDialog 一致)
    previousFocusRef.current = document.activeElement as HTMLElement
    const firstBtn = dialogRef.current?.querySelector<HTMLElement>('button')
    firstBtn?.focus()
    return () => {
      previousFocusRef.current?.focus()
      previousFocusRef.current = null
    }
  }, [])

  useEffect(() => {
    function onKey(e: KeyboardEvent) {
      // D-015: Esc 不得隐式续期——alertdialog 是关键决策，误按 Esc 不该被解释为
      // 「继续使用」。弹窗保持打开，用户必须显式点「继续使用」或「退出登录」。
      if (e.key === 'Escape') { e.preventDefault(); return }
      if (e.key !== 'Tab') return
      trapTabFocus(dialogRef.current, e)
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [onExtend])

  return createPortal(
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/50"
      style={zoomStyle}
      role="alertdialog"
      aria-modal="true"
      aria-labelledby="session-timeout-title"
    >
      <div ref={dialogRef} className="w-full max-w-xs rounded-lg border bg-card p-6 shadow-xl">
        <div id="session-timeout-title" className="mb-3 flex items-center gap-2">
          <Clock className="h-5 w-5 text-amber-500" />
          <span className="text-sm font-semibold">会话即将过期</span>
        </div>
        <p className="mb-4 text-xs text-muted-foreground">
          由于长时间无操作，您的会话将在{' '}
          <span className="font-mono font-bold text-amber-500">
            {min}:{sec.toString().padStart(2, '0')}
          </span>{' '}
          后自动登出。
        </p>
        <div className="flex gap-2">
          <Button size="sm" className="flex-1" onClick={onExtend}>
            继续使用
          </Button>
          <Button size="sm" variant="outline" className="flex-1" onClick={onLogout}>
            <LogOut className="mr-1 h-3 w-3" />
            退出登录
          </Button>
        </div>
      </div>
    </div>,
    document.body,
  )
}
