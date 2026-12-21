/**
 * 后台只读作业的结果展示：体检登记与演练结清。
 *
 * 输出含路径与错误原文，只在管理员界面出现（后端 `jobs/{job}` 本身仅管理员可取）。
 */
import { Loader2 } from 'lucide-react'
import type { JobHandle } from './useJob'
import type { JobStatus, SettlePlanEntry } from '@/lib/scheduledTasksApi'
import { fmtBeijing } from './beijingTime'
import { reasonLabel, shortTaskName } from './statusLabels'
import { Field } from './StatusBadges'

const STATUS_TEXT: Record<JobStatus, string> = {
  running: '运行中',
  finished: '已结束',
  timed_out: '超时未完成',
  spawn_failed: '拉起失败',
  interrupted: '已中断（进程已不在）',
}

function OutputTail({ lines, truncated }: { lines: string[]; truncated: boolean }) {
  if (lines.length === 0) return null
  return (
    <details className="text-[11px]">
      <summary className="cursor-pointer text-muted-foreground">输出{truncated ? '（仅末尾部分）' : ''}</summary>
      <pre className="mt-1 whitespace-pre-wrap break-all rounded bg-muted p-2 font-mono">{lines.join('\n')}</pre>
    </details>
  )
}

function Header({ job, empty }: { job: JobHandle; empty: string }) {
  const result = job.state?.result
  if (job.active) {
    return (
      <p className="flex items-center gap-1.5" data-testid="job-running">
        <Loader2 className="size-3 animate-spin" aria-hidden /> 运行中，结果出来前每 5 秒刷新一次…
      </p>
    )
  }
  if (job.failed && !job.state) return <p className="text-muted-foreground">结果读取失败。</p>
  if (!result) return <p className="text-muted-foreground">{empty}</p>
  return (
    <div className="space-y-0.5" data-testid="job-summary" data-status={result.status}>
      <Field label="状态">{STATUS_TEXT[result.status]}</Field>
      <Field label="结束时刻">{result.finished_at ? `北京时间 ${fmtBeijing(result.finished_at)}` : '—'}</Field>
      <Field label="退出码">{result.exit_code ?? '—'}</Field>
    </div>
  )
}

/** 体检结果：通过 / 失败码 / 缺号；`stale` 表示体检早于当前登记，不参与页面判定。 */
export function VerifyResultView({ job }: { job: JobHandle }) {
  const result = job.state?.result
  const verify = job.state?.verify
  const outcome = !result || result.status !== 'finished' ? null : result.exit_code === 0 ? 'pass' : 'fail'
  return (
    <div className="space-y-1.5 text-xs" data-testid="verify-result">
      <Header job={job} empty="尚未体检。" />
      {!job.active && outcome === 'pass' ? <p className="font-medium">体检通过：standard 任务均在本机登记。</p> : null}
      {!job.active && outcome === 'fail' ? (
        <div className="space-y-0.5" data-testid="verify-failure">
          <p className="font-medium text-destructive">
            体检未通过{verify?.failure_code ? `：${verify.failure_code}` : ''}
            {verify?.failure_task ? `（${shortTaskName(verify.failure_task)}）` : ''}
          </p>
          {verify && verify.missing.length > 0 ? (
            <p className="text-muted-foreground">缺号 {verify.missing.length} 条：{verify.missing.map(shortTaskName).join('、')}</p>
          ) : null}
          {verify?.failure_code ? <p className="text-muted-foreground">{reasonLabel(verify.failure_code.toLowerCase())}</p> : null}
        </div>
      ) : null}
      {job.state ? <OutputTail lines={job.state.output.lines} truncated={job.state.output.truncated} /> : null}
    </div>
  )
}

function planLine(entry: SettlePlanEntry): string {
  const decision = typeof entry.decision === 'string' ? entry.decision : entry.kind === 'closure' ? '收口' : '—'
  return `${entry.task ? shortTaskName(entry.task) : '—'} @ ${entry.slot ?? '—'} → ${decision}`
}

/** 演练结清结果：只展示「若执行将结清哪些请求」，真正执行保持命令文本（`--apply` 不在页面提供）。 */
export function SettleResultView({ job, task }: { job: JobHandle; task?: string }) {
  const plan = job.state?.plan ?? null
  const mine = plan && task ? plan.filter((entry) => entry.task === task) : plan
  return (
    <div className="space-y-1.5 text-xs" data-testid="settle-result">
      <Header job={job} empty="尚未演练。" />
      {!job.active && plan ? (
        <div className="space-y-1">
          <p>
            演练共 {plan.length} 条计划{task ? `，其中本任务 ${mine?.length ?? 0} 条` : ''}（未写账本）。
          </p>
          {mine && mine.length > 0 ? (
            <ul className="list-inside list-disc font-mono text-[11px]" data-testid="settle-plan">
              {mine.map((entry, index) => (
                <li key={`${entry.task}-${entry.slot}-${index}`}>{planLine(entry)}</li>
              ))}
            </ul>
          ) : null}
        </div>
      ) : null}
      {job.state ? <OutputTail lines={job.state.output.lines} truncated={job.state.output.truncated} /> : null}
    </div>
  )
}
