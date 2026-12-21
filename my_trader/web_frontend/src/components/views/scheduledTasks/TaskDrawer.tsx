import { useEffect, useState } from 'react'
import { AlertTriangle, ExternalLink, FlaskConical } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Sheet } from '@/components/ui/sheet'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { getTask, type TaskDetail, type TaskRow } from '@/lib/scheduledTasksApi'
import { cn } from '@/lib/utils'
import { fmtBeijing } from './beijingTime'
import { ExplainPanel } from './ExplainPanel'
import { SettleResultView } from './JobResultView'
import { TaskHoldButtons } from './HoldOps'
import { OpsActionButton } from './OpsActionButton'
import type { HoldsData } from '@/lib/scheduledTasksHoldsApi'
import { rehearsalDisabledReason } from './opsActions'
import { SlotHistory } from './SlotHistory'
import { compareSources, type SourceKey, type SourceVerdict } from './sourceCompare'
import { physicalLabel, reasonLabel, scheduleLabel, shortTaskName } from './statusLabels'
import { CommandBlock, CopyButton, Field, StateBadge } from './StatusBadges'
import { useJob, type JobHandle } from './useJob'

export type DrawerTab = 'overview' | 'explain' | 'history'

const SOURCE_TITLES: Record<SourceKey, string> = { manifest: '清单', registration: '收据', physical: '物理', runtime: '运行' }

function sourceText(row: TaskRow, key: SourceKey): string {
  const { sources } = row
  switch (key) {
    case 'manifest':
      return !sources.manifest.readable ? '不可读' : sources.manifest.enabled === false ? '配置禁用' : '配置启用'
    case 'registration':
      if (!sources.registration.readable) return '不可读'
      return `${sources.registration.registered ? '已登记' : '未登记'}${sources.registration.disabled ? ' · 登记禁用' : ''}`
    case 'physical':
      return sources.physical.readable
        ? physicalLabel(sources.physical.state)
        : `不可读${sources.physical.reason ? `（${reasonLabel(sources.physical.reason)}）` : ''}`
    case 'runtime':
      return sources.runtime.readable ? '台账可读' : '台账不可读'
  }
}

function SourceTable({ row }: { row: TaskRow }) {
  const verdicts = compareSources(row.sources, row.state !== 'not_applicable')
  const keys: SourceKey[] = ['manifest', 'registration', 'physical', 'runtime']
  const style: Record<SourceVerdict, string> = {
    ok: '',
    mismatch: 'border-destructive bg-destructive/10 font-semibold text-destructive',
    unreadable: 'border-dashed text-muted-foreground',
  }
  return (
    <div className="grid grid-cols-2 gap-2 sm:grid-cols-4" data-testid="st-sources">
      {keys.map((key) => (
        <div key={key} data-source={key} data-verdict={verdicts[key]} className={cn('rounded-md border px-2 py-1.5', style[verdicts[key]])}>
          <div className="text-[11px] text-muted-foreground">{SOURCE_TITLES[key]}</div>
          <div className="flex items-center gap-1">
            {verdicts[key] === 'mismatch' ? <AlertTriangle className="size-3 shrink-0" aria-label="与清单期望不一致" /> : null}
            {sourceText(row, key)}
          </div>
        </div>
      ))}
    </div>
  )
}

function disabledSince(row: TaskRow): string | null {
  if (!row.reasons.includes('physically_disabled')) return null
  // 收据只记注册时刻的禁用；之后才发生的禁用起始时刻不可核，不猜时长。
  const since = row.disabled_since
  return since && since !== 'unknown' && fmtBeijing(since) !== '—' ? fmtBeijing(since) : '起始时刻未核'
}

function OverviewTab({
  row,
  detail,
  failed,
  isAdmin,
  settle,
}: {
  row: TaskRow
  detail: TaskDetail | null
  failed: boolean
  isAdmin: boolean
  settle: JobHandle
}) {
  const since = disabledSince(row)
  return (
    <div className="space-y-3 text-xs" data-testid="st-overview">
      <div className="space-y-1">
        <div className="flex flex-wrap items-center gap-2">
          <StateBadge state={row.state} />
          {since ? <span className="text-muted-foreground">意外禁用 · {since}</span> : null}
        </div>
        {row.reasons.length > 0 ? (
          <ul className="list-inside list-disc" data-testid="st-reasons">
            {row.reasons.map((code) => (
              <li key={code}>
                {reasonLabel(code)} <span className="font-mono text-[11px] text-muted-foreground">{code}</span>
              </li>
            ))}
          </ul>
        ) : row.state === 'normal' ? (
          <p className="text-muted-foreground">配置与登记就绪（不代表今天跑得好，运行结果见「历史」）。</p>
        ) : null}
      </div>
      <SourceTable row={row} />
      <div className="space-y-1">
        <Field label="物理名">
          <span className="font-mono">{row.physical_name}</span>
        </Field>
        <Field label="排程">{scheduleLabel(row)}</Field>
        <Field label="版本">{row.edition ?? '—'}</Field>
        <Field label="派发方式">{row.dispatch ? '派发器拉起' : 'Windows 触发器直接运行'}</Field>
        <Field label="未决请求">{row.pending_requests ?? '—'}</Field>
      </div>
      {failed ? <p className="text-destructive">详情读取失败，未显示推断内容。</p> : null}
      {!detail && !failed ? <p className="text-muted-foreground">详情加载中…</p> : null}
      {isAdmin && (settle.active || settle.state?.result) ? (
        <div data-testid="st-settle-rehearsal">
          <h4 className="mb-1 font-medium">演练结清结果</h4>
          <SettleResultView job={settle} task={row.task} />
        </div>
      ) : null}
      {detail ? (
        <>
          <div className="space-y-1">
            <Field label="入口">{detail.manifest.entry ?? '—'}</Field>
            <Field label="补跑策略">{detail.manifest.catchup ?? '—'}</Field>
            <Field label="日历策略">{detail.manifest.calendar_policy ?? '—'}</Field>
            <Field label="上游依赖">{detail.manifest.depends_on.length ? detail.manifest.depends_on.map(shortTaskName).join('、') : '无'}</Field>
            <Field label="登记编号">{detail.registration.registration_id ?? '—'}</Field>
            <Field label="登记状态">{detail.registration.registration_state ?? '—'}</Field>
            {detail.registration.overdue_since ? <Field label="禁用超期">{detail.registration.overdue_since}</Field> : null}
          </div>
          {detail.manifest.note ? <p className="text-muted-foreground">{detail.manifest.note}</p> : null}
          {isAdmin && detail.requests && detail.requests.length > 0 ? (
            <div data-testid="st-requests">
              <h4 className="mb-1 font-medium">未决请求原文</h4>
              <pre className="max-h-40 overflow-auto whitespace-pre-wrap break-all rounded bg-muted p-2 font-mono text-[11px]">
                {JSON.stringify(detail.requests, null, 2)}
              </pre>
            </div>
          ) : null}
          <div className="space-y-2" data-testid="st-advice">
            <h4 className="font-medium">处置建议</h4>
            {detail.advice.map((item) => (
              <div key={item.command} className="space-y-1">
                <p>{item.text}</p>
                <CommandBlock command={item.command} />
              </div>
            ))}
          </div>
        </>
      ) : null}
    </div>
  )
}

interface Props {
  row: TaskRow | null
  isAdmin: boolean
  onClose: () => void
  /** 上下方向键切换到相邻任务。 */
  onStep: (delta: -1 | 1) => void
  onOpenCatchup?: () => void
  /** 人工停用登记与观测时刻：禁用/启用按钮据此决定显示哪一个。 */
  holds?: HoldsData | null
  now?: string | null
  onHoldsChanged?: () => void
}

function isTyping(target: EventTarget | null): boolean {
  const tag = (target as HTMLElement | null)?.tagName
  return tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT'
}

/** 右侧详情抽屉：概览、为什么没跑、历史三个页签；底部操作栏固定在滚动区之外。 */
export function TaskDrawer({ row, isAdmin, onClose, onStep, onOpenCatchup, holds = null, now = null, onHoldsChanged }: Props) {
  const [tab, setTab] = useState<DrawerTab>('overview')
  // 结果按任务名记账：切换任务时旧结果自然作废，不必在 effect 里同步清空。
  const [loaded, setLoaded] = useState<{ task: string; detail: TaskDetail | null } | null>(null)
  const task = row?.task ?? null
  const settled = loaded !== null && loaded.task === task
  const detail = settled ? loaded.detail : null
  const failed = settled && loaded.detail === null
  // 演练是整个账本范围的只读作业；结果按本任务过滤显示。仅管理员、抽屉打开时才取。
  const settle = useJob('settle-rehearsal', isAdmin && row !== null)

  useEffect(() => {
    if (!task) return undefined
    const controller = new AbortController()
    getTask(task, controller.signal)
      .then(({ ok, data }) => {
        if (!controller.signal.aborted) setLoaded({ task, detail: ok && data ? data : null })
      })
      .catch(() => {
        if (!controller.signal.aborted) setLoaded({ task, detail: null })
      })
    return () => controller.abort()
  }, [task])

  useEffect(() => {
    if (!task) return undefined
    const onKey = (event: KeyboardEvent) => {
      if (event.altKey || event.ctrlKey || event.metaKey || isTyping(event.target)) return
      if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
        event.preventDefault()
        onStep(event.key === 'ArrowDown' ? 1 : -1)
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [task, onStep])

  if (!row) return null
  const firstCommand = detail?.advice[0]?.command
  return (
    <Sheet
      open
      onClose={onClose}
      title={`${row.batch || shortTaskName(row.task)} · ${shortTaskName(row.task)}`}
      className="w-[min(40rem,100vw)]"
      footer={
        <div className="flex flex-wrap items-center gap-2" data-testid="st-drawer-actions">
          <CopyButton text={row.physical_name} label="复制物理名" />
          <CopyButton text={firstCommand ?? ''} label="复制处置命令" disabledReason={firstCommand ? undefined : '处置建议尚未加载'} />
          <OpsActionButton
            label="演练结清未决请求"
            icon={FlaskConical}
            isAdmin={isAdmin}
            mode="job"
            testId="op-settle-rehearsal"
            disabledReason={rehearsalDisabledReason(row.pending_requests, settle.active)}
            successText="演练已开始（只读，不写账本）"
            conflictText="演练正在进行，请稍后再试"
            onSubmit={() => settle.start()}
          />
          <TaskHoldButtons row={row} isAdmin={isAdmin} holds={holds} now={now} onChanged={onHoldsChanged ?? (() => undefined)} />
          {onOpenCatchup ? (
            <Button size="sm" variant="outline" onClick={onOpenCatchup}>
              <ExternalLink className="size-3" aria-hidden /> 去运维页当日补跑
            </Button>
          ) : null}
          <span className="ml-auto text-[11px] text-muted-foreground">↑ ↓ 切换任务</span>
        </div>
      }
    >
      <Tabs value={tab} onValueChange={(value) => setTab(value as DrawerTab)} className="flex min-h-0 flex-1 flex-col">
        <TabsList className="shrink-0 self-start">
          <TabsTrigger value="overview">概览</TabsTrigger>
          <TabsTrigger value="explain">为什么没跑</TabsTrigger>
          <TabsTrigger value="history">历史</TabsTrigger>
        </TabsList>
        <TabsContent value="overview">
          <OverviewTab row={row} detail={detail} failed={failed} isAdmin={isAdmin} settle={settle} />
        </TabsContent>
        <TabsContent value="explain">
          <ExplainPanel key={row.task} task={row.task} isAdmin={isAdmin} />
        </TabsContent>
        <TabsContent value="history">
          <SlotHistory key={row.task} task={row.task} recent={detail?.recent_slots ?? []} isAdmin={isAdmin} />
        </TabsContent>
      </Tabs>
    </Sheet>
  )
}
