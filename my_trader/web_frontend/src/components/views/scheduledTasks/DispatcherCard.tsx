import { useState } from 'react'
import { ExternalLink, Lock, ScrollText } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Dialog } from '@/components/ui/dialog'
import type { DispatcherCardData } from '@/lib/scheduledTasksApi'
import { fmtBeijing, instantMs } from './beijingTime'
import { LogTail } from './LogTail'
import { dispatcherMeta, physicalLabel, shortTaskName } from './statusLabels'
import { AgeText, CopyButton, Field, ToneBadge } from './StatusBadges'

/** 终端里深入排查用的只读命令（登记体检：不写盘、不注册）。 */
export const DIAGNOSE_COMMAND = 'python scripts\\register_customer_tasks.py --verify-registered'

const STATE_HINT: Partial<Record<string, string>> = {
  stalled: '心跳停更：受管任务当前不会被派发',
  lagging: '心跳迟滞：宿主高负载时可能出现，不是停摆',
  waiting_registration: '登记与清单不一致，派发已整体停止，须重注册',
  operator_paused: '人工暂停：只停新提交，心跳仍按停摆阈值检查',
  waiting_lock: '等待提交锁或围栏移交，拉起派发器解决不了这个问题',
  paused: '登记为停用，受管任务不会被派发',
  unregistered: 'Windows 上没有派发器任务',
  unknown: '状态未知，不能当作正常',
  dispatch_abnormal: '心跳新鲜，但本拍派发异常',
}

const ISSUE_LABELS: ['unresolved_n' | 'windows_requests_n' | 'submitted_stale_n', string][] = [
  ['unresolved_n', '长期未终态'],
  ['windows_requests_n', '未决请求'],
  ['submitted_stale_n', '长期已提交'],
]

/** 锁持有时长：锁文件的认领时刻是墙钟秒；取不到可信数值时不猜。 */
function heldFor(lock: Record<string, unknown>, observedAt: string): string | null {
  const wall = lock.lock_wall_seconds
  const now = instantMs(observedAt)
  if (typeof wall !== 'number' || wall < 1e9 || now === null) return null
  const seconds = Math.max(0, Math.floor(now / 1000 - wall))
  return seconds < 120 ? `${seconds} 秒` : `${Math.floor(seconds / 60)} 分钟`
}

function ControlDetail({ control, observedAt }: { control: Record<string, unknown>; observedAt: string }) {
  const lock = (control.lock ?? {}) as Record<string, unknown>
  const held = heldFor(lock, observedAt)
  const alive = lock.pid_liveness
  return (
    <div className="space-y-3 text-xs" data-testid="st-control-detail">
      <div className="space-y-1">
        <Field label="宿主锁状态">{String(lock.state ?? '—')}</Field>
        <Field label="持有者 PID">{lock.owner_pid != null ? String(lock.owner_pid) : '—'}</Field>
        <Field label="持有者是否存活">{alive != null ? String(alive) : '—'}</Field>
        <Field label="已持有">{held ?? '—'}</Field>
        <Field label="登记状态">
          {String((control.registration as Record<string, unknown> | null)?.registration_state ?? '—')}
        </Field>
      </div>
      <pre className="max-h-[50dvh] overflow-auto whitespace-pre-wrap break-all rounded bg-muted p-2 font-mono text-[11px]">
        {JSON.stringify(control, null, 2)}
      </pre>
    </div>
  )
}

interface Props {
  dispatcher: DispatcherCardData
  observedAt: string
  isAdmin: boolean
  onOpenCatchup?: () => void
}

export function DispatcherCard({ dispatcher, observedAt, isAdmin, onOpenCatchup }: Props) {
  const [dialog, setDialog] = useState<'control' | 'log' | null>(null)
  const meta = dispatcherMeta(dispatcher.state)
  const hint = STATE_HINT[dispatcher.state]
  const issues = ISSUE_LABELS.map(([key, label]) => [label, dispatcher.issues[key]] as const)
  const disabledNames = dispatcher.issues.physically_disabled
  return (
    <Card data-testid="st-dispatcher-card" data-state={dispatcher.state}>
      <CardHeader className="pb-2">
        <CardTitle className="flex flex-wrap items-center justify-between gap-2 text-sm">
          <span className="flex items-center gap-2">
            派发器 <ToneBadge meta={meta} testId="st-dispatcher-state" />
          </span>
          <span className="text-xs font-normal text-muted-foreground">
            心跳 <AgeText seconds={dispatcher.heartbeat_age_s} at={dispatcher.heartbeat_ts} />
          </span>
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-2 text-xs">
        {hint ? <p className="text-muted-foreground">{hint}</p> : null}
        {dispatcher.heartbeat_stalled ? (
          <p className="font-medium text-destructive" data-testid="st-dispatcher-heartbeat-stalled">
            心跳停更：人工暂停期间哨兵仍会自愈，受管任务当前不会被派发
          </p>
        ) : null}
        <div className="space-y-1">
          <Field label="PID">{dispatcher.pid ?? '—'}</Field>
          <Field label="登记">{dispatcher.registration_id ?? '—'}</Field>
          <Field label="物理任务">{physicalLabel(dispatcher.physical)}</Field>
          <Field label="启用 / 禁用任务">
            {dispatcher.enabled_tasks_n ?? '—'} / {dispatcher.disabled_tasks_n ?? '—'}
          </Field>
          <Field label="今日错过">{dispatcher.missed_today_n ?? '—'}</Field>
        </div>
        <div className="flex flex-wrap gap-x-3 gap-y-1">
          {issues.map(([label, n]) => (
            <span key={label} className={n > 0 ? 'font-medium text-destructive' : 'text-muted-foreground'}>
              {label} {n}
            </span>
          ))}
          <span className={disabledNames.length > 0 ? 'font-medium text-destructive' : 'text-muted-foreground'}>
            物理禁用 {disabledNames.length}
          </span>
        </div>
        {disabledNames.length > 0 ? (
          <p className="break-all text-muted-foreground">{disabledNames.map(shortTaskName).join('、')}</p>
        ) : null}
        <div className="flex flex-wrap gap-2 pt-1">
          <CopyButton text={DIAGNOSE_COMMAND} label="复制诊断命令" />
          {isAdmin ? (
            <>
              <Button size="sm" variant="outline" onClick={() => setDialog('control')}>
                <Lock className="size-3" aria-hidden /> 锁与围栏
              </Button>
              <Button size="sm" variant="outline" onClick={() => setDialog('log')}>
                <ScrollText className="size-3" aria-hidden /> 派发器日志
              </Button>
            </>
          ) : null}
          {onOpenCatchup ? (
            <Button size="sm" variant="outline" onClick={onOpenCatchup}>
              <ExternalLink className="size-3" aria-hidden /> 当日补跑
            </Button>
          ) : null}
        </div>
      </CardContent>
      {isAdmin ? (
        <>
          <Dialog open={dialog === 'control'} onClose={() => setDialog(null)} title="锁与围栏详情" className="max-w-2xl">
            {dispatcher.control ? (
              <ControlDetail control={dispatcher.control} observedAt={observedAt} />
            ) : (
              <p className="text-xs text-muted-foreground">控制面诊断不可读。</p>
            )}
            {dispatcher.round_error ? (
              <p className="mt-2 break-all text-xs text-destructive">本拍错误：{dispatcher.round_error}</p>
            ) : null}
            <p className="mt-2 text-[11px] text-muted-foreground">观测时刻 北京时间 {fmtBeijing(observedAt)}</p>
          </Dialog>
          <Dialog open={dialog === 'log'} onClose={() => setDialog(null)} title="派发器日志" className="max-w-3xl">
            <LogTail kind="dispatcher" />
          </Dialog>
        </>
      ) : null}
    </Card>
  )
}
