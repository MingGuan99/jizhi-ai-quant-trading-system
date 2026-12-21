/**
 * 计划任务页共用的小部件：状态徽标、槽位色块、复制按钮、北京时刻。
 *
 * 状态一律「图标 + 文字 + 颜色」三者同时给出，颜色只取现有徽标变体。
 */
import type { ComponentType, ReactNode } from 'react'
import { AlertTriangle, CheckCircle2, Copy, HelpCircle, MinusCircle, PauseCircle, PlayCircle, XCircle } from 'lucide-react'
import { toast } from 'sonner'
import { Badge, type BadgeProps } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { writeClipboardText } from '@/lib/clipboard'
import { cn } from '@/lib/utils'
import { fmtAge, fmtBeijing, type TimeValue } from './beijingTime'
import { slotMeta, slotToneClass, stateMeta, type StatusMeta, type Tone } from './statusLabels'

type Icon = ComponentType<{ className?: string; 'aria-hidden'?: boolean }>

const TONE_ICON: Record<Tone, Icon> = {
  ok: CheckCircle2,
  bad: XCircle,
  warn: AlertTriangle,
  unknown: HelpCircle,
  muted: MinusCircle,
  active: PlayCircle,
}

const TONE_VARIANT: Record<Tone, NonNullable<BadgeProps['variant']>> = {
  ok: 'success',
  bad: 'destructive',
  warn: 'warning',
  unknown: 'outline',
  muted: 'secondary',
  active: 'info',
}

export function ToneBadge({ meta, icon, testId, className }: { meta: StatusMeta; icon?: Icon; testId?: string; className?: string }) {
  const IconComponent = icon ?? TONE_ICON[meta.tone]
  return (
    <Badge
      variant={TONE_VARIANT[meta.tone]}
      data-tone={meta.tone}
      data-testid={testId}
      className={cn('gap-1 whitespace-nowrap', className)}
    >
      <IconComponent className="size-3" aria-hidden />
      {meta.label}
    </Badge>
  )
}

/** 页面状态徽标；暂停用暂停图标，与一般告警区分。 */
export function StateBadge({ state, testId }: { state: string; testId?: string }) {
  return <ToneBadge meta={stateMeta(state)} icon={state === 'paused' ? PauseCircle : undefined} testId={testId} />
}

/** 槽位色块；文字说明放在无障碍名称与悬停提示里，未决态额外画问号。 */
export function SlotBlock({ slot, status, name, onClick, selected }: { slot: string; status: string; name?: string; onClick?: () => void; selected?: boolean }) {
  const meta = slotMeta(status)
  const label = `${name ? `${name} ` : ''}${fmtBeijing(slot, 'hm')} ${meta.label}`
  const className = cn(
    'inline-flex size-3 shrink-0 items-center justify-center rounded-[2px] text-[8px] font-bold leading-none text-foreground',
    slotToneClass(status),
    selected && 'ring-2 ring-ring ring-offset-1 ring-offset-background',
  )
  const mark = meta.tone === 'unknown' ? '?' : null
  if (onClick) {
    return (
      <button type="button" className={cn(className, 'cursor-pointer')} title={label} aria-label={label} aria-pressed={selected} data-slot-status={status} onClick={onClick}>
        {mark}
      </button>
    )
  }
  return (
    <span role="img" className={className} title={label} aria-label={label} data-slot-status={status}>
      {mark}
    </span>
  )
}

/** 复制纯文本命令或名称；页面不执行任何命令。 */
export function CopyButton({ text, label, variant = 'outline', disabledReason }: { text: string; label: string; variant?: 'outline' | 'ghost'; disabledReason?: string }) {
  return (
    <Button
      size="sm"
      variant={variant}
      disabled={Boolean(disabledReason)}
      title={disabledReason}
      onClick={() => {
        void writeClipboardText(text).then((copied) => {
          if (copied) toast.success('已复制到剪贴板')
        })
      }}
    >
      <Copy className="size-3" aria-hidden /> {label}
    </Button>
  )
}

/** 相对时长，悬停显示北京时间绝对时刻。 */
export function AgeText({ seconds, at, className }: { seconds: number | null | undefined; at?: TimeValue; className?: string }) {
  return (
    <span className={cn('tabular-nums', className)} title={at ? `北京时间 ${fmtBeijing(at)}` : undefined}>
      {fmtAge(seconds)}
    </span>
  )
}

export function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="flex items-baseline justify-between gap-3">
      <span className="shrink-0 text-muted-foreground">{label}</span>
      <span className="min-w-0 break-all text-right tabular-nums">{children}</span>
    </div>
  )
}

/** 命令文本块：只展示与复制。 */
export function CommandBlock({ command }: { command: string }) {
  return (
    <div className="flex flex-wrap items-center gap-2">
      <code className="min-w-0 flex-1 break-all rounded bg-muted px-2 py-1 font-mono text-[11px]">{command}</code>
      <CopyButton text={command} label="复制命令" variant="ghost" />
    </div>
  )
}
