import { useEffect, useState } from 'react'
import { CheckCircle2, ChevronDown, ChevronRight, Clock, XCircle } from 'lucide-react'
import { getExplain, type Explain, type ExplainStep } from '@/lib/scheduledTasksApi'
import { cn } from '@/lib/utils'
import { compactJson, explainLabel, shortTaskName, slotMeta } from './statusLabels'
import { CommandBlock } from './StatusBadges'

function Verdict({ ok }: { ok: boolean | null }) {
  if (ok === true) return <CheckCircle2 className="size-4 shrink-0 text-emerald-600 dark:text-emerald-400" aria-label="通过" />
  if (ok === false) return <XCircle className="size-4 shrink-0 text-destructive" aria-label="未通过" />
  return <Clock className="size-4 shrink-0 text-muted-foreground" aria-label="等待或无法判定" />
}

function StepValue({ step, isAdmin }: { step: ExplainStep; isAdmin: boolean }) {
  const value = step.value as unknown
  if (step.key === 'upstream' && Array.isArray(value) && value.length > 0) {
    return (
      <ul className="space-y-0.5">
        {(value as { task: string; status: string }[]).map((item) => (
          <li key={item.task}>
            <span className="font-mono">{shortTaskName(item.task)}</span>：{slotMeta(item.status).label}
          </li>
        ))}
      </ul>
    )
  }
  if (step.key === 'requests' && value && typeof value === 'object') {
    const { command } = value as { command?: string | null }
    if (command) return <CommandBlock command={command} />
  }
  if (value === null || value === undefined) return <span className="text-muted-foreground">无原值</span>
  return (
    <pre className="max-h-48 overflow-auto whitespace-pre-wrap break-all rounded bg-muted p-2 font-mono text-[11px]">
      {compactJson(value, isAdmin)}
    </pre>
  )
}

/** 「为什么没跑」：固定顺序逐条结论，第一条未通过的结论自动展开。 */
export function ExplainPanel({ task, isAdmin }: { task: string; isAdmin: boolean }) {
  const [explain, setExplain] = useState<Explain | null>(null)
  const [failed, setFailed] = useState(false)
  const [opened, setOpened] = useState<Set<string> | null>(null)

  useEffect(() => {
    const controller = new AbortController()
    getExplain(task, controller.signal)
      .then(({ ok, data }) => {
        if (controller.signal.aborted) return
        if (ok && data) setExplain(data)
        else setFailed(true)
      })
      .catch(() => {
        if (!controller.signal.aborted) setFailed(true)
      })
    return () => controller.abort()
  }, [task])

  if (failed) return <p className="text-xs text-destructive">读取失败，未显示推断结论。</p>
  if (!explain) return <p className="text-xs text-muted-foreground">加载中…</p>
  const expanded = opened ?? new Set(explain.first_failed ? [explain.first_failed] : [])
  const toggle = (key: string) => {
    const next = new Set(expanded)
    if (!next.delete(key)) next.add(key)
    setOpened(next)
  }
  return (
    <ol className="space-y-1.5 text-xs" data-testid="st-explain" data-first-failed={explain.first_failed ?? ''}>
      {explain.steps.map((step, index) => {
        const open = expanded.has(step.key)
        const first = explain.first_failed === step.key
        return (
          <li key={step.key} data-step={step.key} data-ok={String(step.ok)} className={cn('rounded-md border', first && 'border-destructive/60 bg-destructive/5')}>
            <button
              type="button"
              aria-expanded={open}
              onClick={() => toggle(step.key)}
              className="flex w-full items-center gap-2 px-2 py-1.5 text-left"
            >
              <Verdict ok={step.ok} />
              <span className="font-medium">
                {index + 1}. {step.title}
              </span>
              <span className="min-w-0 flex-1 text-muted-foreground">{explainLabel(step.code)}</span>
              {first ? <span className="shrink-0 font-semibold text-destructive">首个未通过</span> : null}
              {open ? <ChevronDown className="size-3 shrink-0" aria-hidden /> : <ChevronRight className="size-3 shrink-0" aria-hidden />}
            </button>
            {open ? (
              <div className="space-y-1 border-t px-2 py-1.5">
                <div className="text-[11px] text-muted-foreground">来源：{step.source}</div>
                <StepValue step={step} isAdmin={isAdmin} />
              </div>
            ) : null}
          </li>
        )
      })}
      {!explain.first_failed ? <li className="text-muted-foreground">没有明确未通过的环节；标「等待」的环节在等别人，不算本任务失败。</li> : null}
    </ol>
  )
}
