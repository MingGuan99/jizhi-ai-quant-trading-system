import { useCallback, useEffect, useState } from 'react'
import { Button } from '@/components/ui/button'
import { Dialog } from '@/components/ui/dialog'
import { toast } from 'sonner'

interface ConfirmDialogProps {
  open: boolean
  onClose: () => void
  /** C-P2-5: 支持 async；内部 busy 防双提交 */
  onConfirm: () => void | Promise<void>
  title: string
  description: string
  confirmText?: string
  destructive?: boolean
}

export function ConfirmDialog({
  open,
  onClose,
  onConfirm,
  title,
  description,
  confirmText = '确认',
  destructive = false,
}: ConfirmDialogProps) {
  const [busy, setBusy] = useState(false)

  useEffect(() => {
    if (!open) setBusy(false)
  }, [open])

  const handleConfirm = useCallback(async () => {
    if (busy) return
    setBusy(true)
    try {
      await onConfirm()
    } catch (e) {
      // I1-011: onConfirm 抛错时给出用户反馈 —— 旧实现 finally 复位 busy 后
      // 产生 unhandledrejection，用户无任何提示
      toast.error(e instanceof Error ? e.message : '操作失败，请重试')
    } finally {
      setBusy(false)
    }
  }, [busy, onConfirm])

  // E-P3-4: 非 destructive 时 Enter 确认（Esc 由 Dialog 处理）
  useEffect(() => {
    if (!open || destructive || busy) return
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== 'Enter') return
      const tag = (e.target as HTMLElement)?.tagName
      // I1-012: INPUT 同样排除 —— 带输入框的确认对话框（重命名等）中回车
      // 确认选项会误触发确认
      if (tag === 'TEXTAREA' || tag === 'INPUT') return
      e.preventDefault()
      void handleConfirm()
    }
    document.addEventListener('keydown', onKey)
    return () => document.removeEventListener('keydown', onKey)
  }, [open, destructive, busy, handleConfirm])

  return (
    <Dialog open={open} onClose={busy ? () => {} : onClose} title={title} description={description}>
      <div className="flex items-center justify-end gap-3 pt-4">
        <Button variant="outline" onClick={onClose} disabled={busy}>取消</Button>
        <Button
          variant={destructive ? 'destructive' : 'default'}
          onClick={() => { void handleConfirm() }}
          disabled={busy}
          data-testid="confirm-dialog-confirm"
        >
          {busy ? '处理中…' : confirmText}
        </Button>
      </div>
    </Dialog>
  )
}
