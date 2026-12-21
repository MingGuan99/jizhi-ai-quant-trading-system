/**
 * 计划任务页写按钮的唯一封装（SPEC §6.1 / §8.2）。
 *
 * - 仅管理员可见：非管理员渲染为空，不靠置灰暗示「有这个功能」。
 * - 不可用时置灰并给出原因：tooltip 显示，同时写进 `aria-describedby` 指向的隐藏文字。
 * - `mode="job"`（L0+ 只读后台作业）：点一下直接提交，无原因、无二次确认。
 * - `mode="action"`（L1 及以上）：填原因（必填，去首尾空白后 1–200 字，带常用原因快捷项）
 *   → `useConfirm` 的 destructive 二次确认写明影响面 → 提交。禁止原生 `confirm()`。
 * - 提交中显示加载态并防重复点击；成功 toast 提示；失败只按状态码给固定提示，不回显后端原文。
 */
import { useCallback, useId, useRef, useState, type ComponentType, type ReactNode } from 'react'
import { Loader2 } from 'lucide-react'
import { toast } from 'sonner'
import { Button } from '@/components/ui/button'
import { Dialog } from '@/components/ui/dialog'
import { Tooltip, TooltipContent, TooltipProvider, TooltipTrigger } from '@/components/ui/tooltip'
import { useConfirm } from '@/hooks/useConfirm'
import type { ActionResult } from '@/lib/scheduledTasksApi'
import { failureText, normalizeReason, QUICK_REASONS, REASON_MAX } from './opsActions'

type Icon = ComponentType<{ className?: string; 'aria-hidden'?: boolean }>

interface Props {
  label: string
  icon?: Icon
  /** 非管理员渲染为空。 */
  isAdmin: boolean
  /** 非空即置灰，并作为 tooltip 展示给用户。 */
  disabledReason?: string | null
  mode: 'job' | 'action'
  /** `action` 模式：二次确认框标题，缺省取按钮文字。 */
  confirmTitle?: string
  /** `action` 模式：写明影响面的确认文案，必填。 */
  impact?: string
  confirmLabel?: string
  successText: string
  /** 409（单飞或冷却中）的专用提示。 */
  conflictText?: string
  onSubmit: (reason: string) => Promise<ActionResult>
  /** `action` 模式：原因框内、影响面下方的附加控件（如暂停范围与到期时刻）。 */
  extra?: ReactNode
  /** 成功提示条上的「撤销」：返回 `null` 则不显示；提示条停留 10 秒。 */
  undo?: (result: ActionResult) => { label?: string; run: () => void } | null
  /** 提交成功后调用（刷新数据、开始轮询等）。 */
  onDone?: (result: ActionResult) => void
  variant?: 'outline' | 'default' | 'destructive'
  testId?: string
}

function ReasonDialog({
  open,
  title,
  impact,
  extra,
  onCancel,
  onContinue,
}: {
  open: boolean
  title: string
  impact?: string
  extra?: ReactNode
  onCancel: () => void
  onContinue: (reason: string) => void
}) {
  const [text, setText] = useState('')
  const fieldId = useId()
  const reason = normalizeReason(text)
  const tooLong = text.trim().length > REASON_MAX
  const close = () => {
    setText('')
    onCancel()
  }
  return (
    <Dialog
      open={open}
      onClose={close}
      title={title}
      description={impact}
      className="max-w-md"
      footer={
        <div className="flex justify-end gap-2">
          <Button size="sm" variant="outline" onClick={close}>
            取消
          </Button>
          <Button
            size="sm"
            disabled={reason === null}
            onClick={() => {
              if (reason === null) return
              setText('')
              onContinue(reason)
            }}
          >
            下一步
          </Button>
        </div>
      }
    >
      <div className="space-y-2 text-xs" data-testid="ops-reason-dialog">
        {impact ? <p className="text-muted-foreground">{impact}</p> : null}
        {extra}
        <label htmlFor={fieldId} className="font-medium">
          原因（必填，1–{REASON_MAX} 字，会写入操作记录）
        </label>
        <textarea
          id={fieldId}
          value={text}
          rows={3}
          aria-invalid={tooLong}
          onChange={(event) => setText(event.target.value)}
          className="w-full rounded-md border border-input bg-background px-2 py-1 text-xs"
        />
        <div className="flex flex-wrap items-center gap-1.5">
          <span className="text-muted-foreground">常用：</span>
          {QUICK_REASONS.map((item) => (
            <Button key={item} size="sm" variant="outline" type="button" onClick={() => setText(item)}>
              {item}
            </Button>
          ))}
          <span className={tooLong ? 'ml-auto text-destructive' : 'ml-auto text-muted-foreground'}>
            {text.trim().length} / {REASON_MAX}
          </span>
        </div>
      </div>
    </Dialog>
  )
}

export function OpsActionButton({
  label,
  icon: IconComponent,
  isAdmin,
  disabledReason,
  mode,
  confirmTitle,
  impact,
  confirmLabel,
  successText,
  conflictText,
  onSubmit,
  extra,
  undo,
  onDone,
  variant = 'outline',
  testId,
}: Props) {
  const { confirm, ConfirmDialog } = useConfirm()
  const [asking, setAsking] = useState(false)
  const [busy, setBusy] = useState(false)
  // 点击到状态更新之间可能再点一次：用 ref 同步拦截。
  const inFlight = useRef(false)
  const reasonId = useId()

  const submit = useCallback(
    async (reason: string) => {
      if (inFlight.current) return
      inFlight.current = true
      setBusy(true)
      try {
        const result = await onSubmit(reason)
        if (result.ok) {
          const undoable = undo?.(result) ?? null
          if (undoable) {
            toast.success(successText, {
              duration: 10_000,
              action: { label: undoable.label ?? '撤销', onClick: undoable.run },
            })
          } else {
            toast.success(successText)
          }
          onDone?.(result)
        } else {
          toast.error(failureText(result, conflictText))
        }
      } catch {
        toast.error('操作失败，详情见「操作记录」')
      } finally {
        inFlight.current = false
        setBusy(false)
      }
    },
    [onSubmit, onDone, successText, conflictText, undo],
  )

  const continueWith = useCallback(
    async (reason: string) => {
      setAsking(false)
      const accepted = await confirm({
        title: confirmTitle ?? label,
        message: `${impact ?? '该操作会写入操作记录。'} 原因：${reason}`,
        confirmLabel: confirmLabel ?? '确认执行',
        variant: 'destructive',
      })
      if (accepted) await submit(reason)
    },
    [confirm, confirmTitle, label, impact, confirmLabel, submit],
  )

  if (!isAdmin) return null
  const blocked = Boolean(disabledReason)
  const disabled = blocked || busy
  const button = (
    <Button
      size="sm"
      variant={variant}
      disabled={disabled}
      aria-describedby={blocked ? reasonId : undefined}
      data-testid={testId}
      onClick={() => {
        if (disabled) return
        if (mode === 'job') void submit('')
        else setAsking(true)
      }}
    >
      {busy ? <Loader2 className="size-3 animate-spin" aria-hidden /> : IconComponent ? <IconComponent className="size-3" aria-hidden /> : null}
      {label}
    </Button>
  )
  return (
    <>
      {blocked ? (
        <TooltipProvider delayDuration={100}>
          <Tooltip>
            {/* 置灰按钮不触发指针事件：tooltip 挂在外层 span 上，键盘聚焦同样可读。 */}
            <TooltipTrigger asChild>
              <span tabIndex={0} className="inline-flex" data-testid={testId ? `${testId}-blocked` : undefined}>
                {button}
              </span>
            </TooltipTrigger>
            <TooltipContent>{disabledReason}</TooltipContent>
          </Tooltip>
          <span id={reasonId} className="sr-only">
            {disabledReason}
          </span>
        </TooltipProvider>
      ) : (
        button
      )}
      {mode === 'action' ? (
        <>
          <ReasonDialog
            open={asking}
            title={confirmTitle ?? label}
            impact={impact}
            extra={extra}
            onCancel={() => setAsking(false)}
            onContinue={(reason) => void continueWith(reason)}
          />
          <ConfirmDialog />
        </>
      ) : null}
    </>
  )
}
