import { useCallback, useEffect, useRef, useState } from 'react'
import { CircleAlert, History, Play } from 'lucide-react'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { fetchWithAuth } from '@/lib/auth'

const POLL_MS = 15_000
const TASK_PREFIX = 'mynautilustrader_intel_'
const REASON_MAX = 200

type CatchupTask = {
  task: string
  slot?: string | null
  outcome: string
  detail?: string
  approve_code?: string | null
}

type CatchupProgress = {
  run_id?: string
  business_day?: string
  state?: string
  stop_reason?: string | null
  started_at?: string
  finished_at?: string | null
  tasks?: CatchupTask[]
}

type CatchupStatus = {
  running: boolean
  progress: CatchupProgress | null
  progress_readable: boolean
  launch_error: { code: string; message: string } | null
}

const OUTCOME_LABELS: Record<string, string> = {
  pending: '等待中',
  running: '运行中',
  completed: '已补跑完成',
  completed_already: '本就已完成',
  approve_rejected: '批复被拒',
  failed_after_approve: '补跑后失败',
  skipped_upstream_not_completed: '上游未完成，已跳过',
  skipped_non_trading_day: '非交易日',
  skipped_by_dispatcher: '派发器已跳过',
  skipped_disabled: '任务已禁用',
  not_scheduled_today: '今日无排程',
  not_due_yet: '未到点',
  needs_human_unknown: '需人工核（未决调用）',
  submitted_unverified: '已提交（无法核实终态）',
  dispatcher_stalled: '派发器停摆，已中止',
  timeout_waiting: '等待超时，已中止',
  window_closing: '临近 24:00，已停止',
  not_attempted: '未执行',
  blocked_calendar_unavailable: '交易日历不可得',
  contract_invalid: '排程合同无效',
  unsupported_multi_schedule: '不支持多槽任务',
  unexpected_status: '账本状态异常',
}

const GOOD = new Set(['completed', 'completed_already', 'skipped_non_trading_day', 'not_scheduled_today'])
const BAD = new Set([
  'approve_rejected',
  'failed_after_approve',
  'needs_human_unknown',
  'dispatcher_stalled',
  'timeout_waiting',
  'blocked_calendar_unavailable',
  'contract_invalid',
  'unexpected_status',
])

function outcomeLabel(outcome: string) {
  return OUTCOME_LABELS[outcome] ?? outcome
}

function outcomeVariant(outcome: string): 'default' | 'destructive' | 'outline' {
  if (GOOD.has(outcome)) return 'default'
  return BAD.has(outcome) ? 'destructive' : 'outline'
}

function shortName(task: string) {
  return task.startsWith(TASK_PREFIX) ? task.slice(TASK_PREFIX.length) : task
}

function startError(status: number, data: unknown) {
  if (status === 409) return '补跑正在进行，请等待当前一轮结束'
  if (status === 403) return '需要管理员权限'
  const detail = (data as { detail?: unknown } | null)?.detail
  return typeof detail === 'string' && detail ? detail : '补跑启动失败'
}

export function IntelCatchupCard() {
  const [status, setStatus] = useState<CatchupStatus | null>(null)
  const [loadFailed, setLoadFailed] = useState(false)
  const [open, setOpen] = useState(false)
  const [reason, setReason] = useState('')
  const [submitting, setSubmitting] = useState(false)
  const [message, setMessage] = useState<string | null>(null)
  const alive = useRef(true)

  const apply = useCallback((response: { ok: boolean; data: CatchupStatus | null }) => {
    if (!alive.current) return
    if (response.ok && response.data && typeof response.data.running === 'boolean') {
      setStatus(response.data)
      setLoadFailed(false)
    } else {
      setLoadFailed(true)
    }
  }, [])

  const refresh = useCallback(
    () =>
      fetchWithAuth<CatchupStatus>('/api/intel/ops/catchup')
        .then(apply)
        .catch(() => {
          if (alive.current) setLoadFailed(true)
        }),
    [apply],
  )

  useEffect(() => {
    alive.current = true
    refresh()
    return () => {
      alive.current = false
    }
  }, [refresh])

  const running = status?.running === true
  useEffect(() => {
    if (!running) return undefined
    const timer = window.setInterval(() => void refresh(), POLL_MS)
    return () => window.clearInterval(timer)
  }, [running, refresh])

  const trimmed = reason.trim()
  const submit = async () => {
    if (!trimmed || submitting) return
    setSubmitting(true)
    setMessage(null)
    try {
      const response = await fetchWithAuth<{ started?: boolean }>('/api/intel/ops/catchup', {
        method: 'POST',
        body: JSON.stringify({ reason: trimmed }),
      })
      if (response.ok) {
        setOpen(false)
        setReason('')
        setMessage('补跑已启动，进度每 15 秒自动刷新')
        // 子进程需片刻写出首份进度；先乐观置为运行中，随后以服务端为准。
        setStatus((previous) => ({
          running: true,
          progress: previous?.progress ?? null,
          progress_readable: true,
          launch_error: null,
        }))
        window.setTimeout(() => void refresh(), 3_000)
      } else {
        setMessage(startError(response.status, response.data))
      }
    } catch {
      setMessage('补跑启动失败')
    } finally {
      if (alive.current) setSubmitting(false)
    }
  }

  const progress = status?.progress ?? null
  const tasks = progress?.tasks ?? []

  return (
    <Card data-testid="intel-catchup-card">
      <CardHeader className="pb-3">
        <CardTitle className="flex flex-wrap items-center justify-between gap-2 text-sm">
          <span className="flex items-center gap-2">
            <History className="size-4" /> 当日补跑
            {running ? <Badge variant="default">进行中</Badge> : null}
            {!running && progress?.state ? <Badge variant="outline">{progress.state}</Badge> : null}
          </span>
          <Button
            size="sm"
            variant="outline"
            disabled={running || submitting}
            onClick={() => setOpen((value) => !value)}
            aria-label="一键补跑当日"
          >
            <Play className="mr-1 size-3" /> 一键补跑当日
          </Button>
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-3 text-xs text-muted-foreground">
        <p>
          只补<strong>当日</strong>固定白名单任务（盘后链、池序列、龙虎榜补采，周五另含池扫描与趋势），按先后顺序逐个调用人工批复通道；已完成的不重跑，输入未就绪会如实拒绝。
          跨过 23:50 不再发起；历史日请走显式回补入口。
        </p>
        {open ? (
          <div className="flex flex-wrap items-center gap-2" data-testid="intel-catchup-form">
            <Input
              value={reason}
              maxLength={REASON_MAX}
              onChange={(event) => setReason(event.target.value)}
              placeholder="补跑原因（必填，记入审计工单）"
              aria-label="补跑原因"
              className="max-w-md"
            />
            <Button size="sm" disabled={!trimmed || submitting} onClick={() => void submit()}>
              确认补跑
            </Button>
            <Button size="sm" variant="ghost" onClick={() => setOpen(false)}>
              取消
            </Button>
          </div>
        ) : null}
        {message ? <p className="text-foreground">{message}</p> : null}
        {loadFailed ? (
          <p className="flex items-center gap-1 text-destructive">
            <CircleAlert className="size-3" /> 补跑进度接口不可用，未显示推断数据。
          </p>
        ) : null}
        {status && !status.progress_readable ? (
          <p className="text-destructive">当日进度文件无法读取，进度未知（不代表未执行）。</p>
        ) : null}
        {status?.launch_error ? (
          <p className="text-destructive" data-testid="intel-catchup-launch-error">
            拉起被拒：{status.launch_error.message || status.launch_error.code}（{status.launch_error.code}）
          </p>
        ) : null}
        {progress?.stop_reason ? <p className="text-destructive">已中止：{outcomeLabel(progress.stop_reason)}</p> : null}
        {tasks.length > 0 ? (
          <ul className="space-y-1" data-testid="intel-catchup-tasks">
            {tasks.map((item) => (
              <li key={item.task} className="flex flex-wrap items-center gap-2">
                <span className="w-44 font-mono text-foreground">{shortName(item.task)}</span>
                <Badge variant={outcomeVariant(item.outcome)}>{outcomeLabel(item.outcome)}</Badge>
                {item.approve_code ? <span className="font-mono">{item.approve_code}</span> : null}
                {item.detail ? <span className="break-all">{item.detail}</span> : null}
              </li>
            ))}
          </ul>
        ) : null}
      </CardContent>
    </Card>
  )
}
