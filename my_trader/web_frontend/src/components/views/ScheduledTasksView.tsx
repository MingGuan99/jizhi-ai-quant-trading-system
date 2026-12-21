/**
 * 计划任务一览（SPEC 计划任务一览与派发器管理页面 §5；首版只读，W3 起管理员另有「运维操作」区）。
 *
 * 单滚动容器：页头固定，其余内容在同一个 `overflow-y-auto` 区里滚动；
 * 所有时刻按北京时间显示；`unknown` 绝不渲染成正常；
 * 写按钮只在管理员可见的运维操作区与任务抽屉里，统一经 `OpsActionButton`。
 */
import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { CalendarClock, Download, GitCompare, RefreshCw } from 'lucide-react'
import { toast } from 'sonner'
import { Button } from '@/components/ui/button'
import { EmptyState } from '@/components/ui/empty-state'
import { Switch } from '@/components/ui/switch'
import type { AppView } from '@/components/Sidebar.routes'
import { useClock } from '@/hooks/useClock'
import { saveBlobPreferDialog } from '@/lib/export'
import { downloadDiagnostics, getTimeline, type Health, type PageState, type Timeline } from '@/lib/scheduledTasksApi'
import { cn } from '@/lib/utils'
import { useAppStore } from '@/stores/app'
import { beijingDay, fmtBeijing, recentBeijingDays } from './scheduledTasks/beijingTime'
import { DispatcherCard } from './scheduledTasks/DispatcherCard'
import { DispatchTimeline } from './scheduledTasks/DispatchTimeline'
import { DriftPanel, RegistrationWindowTag } from './scheduledTasks/DriftPanel'
import { HoldBanner } from './scheduledTasks/HoldBanner'
import { SentinelCard } from './scheduledTasks/SentinelCard'
import { StatusFilterBar } from './scheduledTasks/StatusFilterBar'
import { TaskDrawer } from './scheduledTasks/TaskDrawer'
import { TaskTable } from './scheduledTasks/TaskTable'
import {
  countHealth,
  countStates,
  filterTasks,
  groupTasks,
  loadPrefs,
  savePrefs,
  sortTasks,
  type GroupMode,
} from './scheduledTasks/taskFilters'
import { OpsPanel } from './scheduledTasks/OpsPanel'
import { RepairPanel } from './scheduledTasks/RepairPanel'
import { DispatcherHoldPanel, HoldDirectButton } from './scheduledTasks/HoldOps'
import { OperatorHoldBanner } from './scheduledTasks/OperatorHoldBanner'
import { HoldsPanel } from './scheduledTasks/HoldsPanel'
import { useHolds } from './scheduledTasks/useHolds'
import { useJob } from './scheduledTasks/useJob'
import { STALE_AFTER_S, useScheduledTasksData } from './scheduledTasks/useScheduledTasksData'

const HIGHLIGHT_MS = 3_000

/** 页头的「数据 N 秒前」：超过 90 秒没有成功刷新就转为告警色。 */
function DataAge({ lastOkMs, cacheAgeS, observedAt }: { lastOkMs: number | null; cacheAgeS: number; observedAt: string | null }) {
  const [now, setNow] = useState(() => Date.now())
  useEffect(() => {
    const timer = window.setInterval(() => setNow(Date.now()), 1000)
    return () => window.clearInterval(timer)
  }, [])
  if (lastOkMs === null) return <span className="text-muted-foreground">尚无数据</span>
  const since = Math.max(0, (now - lastOkMs) / 1000)
  const stale = since > STALE_AFTER_S
  return (
    <span
      data-testid="st-data-age"
      data-stale={stale}
      className={cn('tabular-nums', stale ? 'font-semibold text-destructive' : 'text-muted-foreground')}
      title={observedAt ? `观测时刻 北京时间 ${fmtBeijing(observedAt)}` : undefined}
    >
      数据 {Math.round(cacheAgeS + since)} 秒前{stale ? '（刷新失败或已停止刷新）' : ''}
    </span>
  )
}

function HeaderClock() {
  const { clock } = useClock()
  return <span className="tabular-nums text-muted-foreground">北京时间 {clock}</span>
}

interface Props {
  onNavigate?: (view: AppView) => void
}

export function ScheduledTasksView({ onNavigate }: Props = {}) {
  const isAdmin = useAppStore((s) => s.userRole === 'admin')
  const [prefs, setPrefs] = useState(loadPrefs)
  const data = useScheduledTasksData(prefs.autoRefresh)
  const verifyJob = useJob('verify-registration', isAdmin)
  const holdsHandle = useHolds(data.generation)
  const { reload: reloadHolds } = holdsHandle
  const changedHolds = useCallback(() => {
    reloadHolds()
    data.refresh(false)
  }, [reloadHolds, data])
  const { overview, tasks, observedAt, generation } = data
  const [query, setQuery] = useState('')
  const [selectedTask, setSelectedTask] = useState<string | null>(null)
  const [highlightTask, setHighlightTask] = useState<string | null>(null)
  const [driftOpen, setDriftOpen] = useState(false)
  const [exporting, setExporting] = useState(false)
  const searchRef = useRef<HTMLInputElement>(null)

  useEffect(() => {
    savePrefs(prefs)
  }, [prefs])

  const patchPrefs = useCallback((patch: Partial<typeof prefs>) => setPrefs((value) => ({ ...value, ...patch })), [])

  // 时间线
  const today = observedAt ? beijingDay(observedAt) : null
  const [pickedDay, setPickedDay] = useState<string | null>(null)
  const day = pickedDay ?? today
  const days = useMemo(() => (observedAt ? recentBeijingDays(observedAt, 8) : []), [observedAt])
  const [timeline, setTimeline] = useState<Timeline | null>(null)
  const [timelineFailed, setTimelineFailed] = useState(false)
  const supported = overview?.platform_supported !== false
  useEffect(() => {
    if (!prefs.timelineOpen || !day || !supported || generation === 0) return undefined
    const controller = new AbortController()
    getTimeline(day, controller.signal)
      .then(({ ok, data: next }) => {
        if (controller.signal.aborted) return
        if (ok && next) {
          setTimeline(next)
          setTimelineFailed(false)
        } else {
          setTimelineFailed(true)
        }
      })
      .catch(() => {
        if (!controller.signal.aborted) setTimelineFailed(true)
      })
    return () => controller.abort()
  }, [prefs.timelineOpen, day, supported, generation])

  // 表格
  const sorted = useMemo(() => sortTasks(tasks), [tasks])
  const filter = useMemo(() => ({ state: prefs.state, health: prefs.health, query }), [prefs.state, prefs.health, query])
  const visible = useMemo(() => filterTasks(sorted, filter), [sorted, filter])
  const groups = useMemo(() => groupTasks(visible, prefs.group), [visible, prefs.group])
  const filtered = prefs.state !== null || prefs.health !== null || query.trim() !== ''
  const stateCounts = useMemo(() => countStates(tasks), [tasks])
  const healthCounts = useMemo(() => countHealth(tasks), [tasks])
  const selectedRow = useMemo(() => tasks.find((row) => row.task === selectedTask) ?? null, [tasks, selectedTask])

  const clearFilters = useCallback(() => {
    patchPrefs({ state: null, health: null })
    setQuery('')
  }, [patchPrefs])

  const locateTask = useCallback(
    (task: string) => {
      const row = sorted.find((item) => item.task === task)
      if (!row) return
      if (filterTasks([row], filter).length === 0) clearFilters()
      setHighlightTask(task)
    },
    [sorted, filter, clearFilters],
  )
  useEffect(() => {
    if (!highlightTask) return undefined
    const timer = window.setTimeout(() => setHighlightTask(null), HIGHLIGHT_MS)
    return () => window.clearTimeout(timer)
  }, [highlightTask])

  const stepSelection = useCallback(
    (delta: -1 | 1) => {
      const order = groups.flatMap((group) => group.rows)
      const index = order.findIndex((row) => row.task === selectedTask)
      const next = order[index + delta]
      if (index >= 0 && next) setSelectedTask(next.task)
    },
    [groups, selectedTask],
  )

  // `/` 聚焦搜索框
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.key !== '/' || event.ctrlKey || event.metaKey || event.altKey) return
      const tag = (event.target as HTMLElement | null)?.tagName
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return
      event.preventDefault()
      searchRef.current?.focus()
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [])

  const exportDiagnostics = useCallback(async () => {
    if (exporting) return
    setExporting(true)
    try {
      const result = await downloadDiagnostics()
      if (!result.ok || !result.blob) {
        toast.error(result.status === 403 ? '导出诊断包需要管理员权限' : '诊断包导出失败')
        return
      }
      if (await saveBlobPreferDialog(result.blob, result.filename)) toast.success('诊断包已保存')
    } catch {
      toast.error('诊断包导出失败')
    } finally {
      setExporting(false)
    }
  }, [exporting])

  const openCatchup = onNavigate ? () => onNavigate('intelOps') : undefined

  const body = (() => {
    if (!overview) {
      if (data.failed) {
        return (
          <EmptyState
            title="计划任务数据不可用"
            description="后端未就绪或没有读取权限，未显示任何推断数据。"
            action={
              <Button size="sm" variant="outline" onClick={() => data.refresh(true)}>
                重试
              </Button>
            }
          />
        )
      }
      return <p className="p-4 text-sm text-muted-foreground">加载中…</p>
    }
    return (
      <div className="space-y-3 p-3">
        {data.failed ? (
          <p role="status" className="rounded-md border border-amber-500/50 bg-amber-500/10 px-3 py-2 text-xs" data-testid="st-refresh-failed">
            最近一次刷新失败，下面显示的是上一次成功取得的数据。
          </p>
        ) : null}
        <HoldBanner
          banners={overview.banners.filter((banner) => banner.code !== 'operator_hold_unreadable')}
          onOpenDrift={() => setDriftOpen(true)}
        />
        <OperatorHoldBanner
          holds={holdsHandle.holds}
          now={overview.observed_at}
          renderAction={(hold) => <HoldDirectButton hold={hold} isAdmin={isAdmin} onChanged={changedHolds} />}
        />
        <RepairPanel
          overview={overview}
          isAdmin={isAdmin}
          verifyJob={verifyJob}
          onChanged={() => data.refresh(false)}
        />
        <div className="grid items-stretch gap-3 min-[1100px]:grid-cols-2">
          <DispatcherCard dispatcher={overview.dispatcher} observedAt={overview.observed_at} isAdmin={isAdmin} onOpenCatchup={openCatchup} />
          <SentinelCard sentinel={overview.sentinel} />
        </div>
        {isAdmin ? (
          <>
            <OpsPanel overview={overview} isAdmin={isAdmin} verifyJob={verifyJob} onChanged={() => data.refresh(false)} />
            <DispatcherHoldPanel
              isAdmin={isAdmin}
              holds={holdsHandle.holds}
              tasks={tasks}
              now={overview.observed_at}
              onChanged={changedHolds}
            />
          </>
        ) : null}
        <details className="rounded-md border px-3 py-2" data-testid="st-holds-details">
          <summary className="cursor-pointer text-xs font-medium">人工停用登记与历史</summary>
          <div className="mt-2">
            <HoldsPanel holds={holdsHandle.holds} now={overview.observed_at} />
          </div>
        </details>
        {supported ? (
          <>
            <DispatchTimeline
              open={prefs.timelineOpen}
              onToggle={() => patchPrefs({ timelineOpen: !prefs.timelineOpen })}
              day={day ?? ''}
              days={days}
              onDayChange={(value) => setPickedDay(value === today ? null : value)}
              timeline={timeline && timeline.day === day ? timeline : null}
              failed={timelineFailed}
              observedAt={observedAt}
              onSelectTask={locateTask}
            />
            <StatusFilterBar
              ref={searchRef}
              total={tasks.length}
              stateCounts={stateCounts}
              healthCounts={healthCounts}
              state={prefs.state}
              health={prefs.health}
              onState={(state: PageState | null) => patchPrefs({ state })}
              onHealth={(health: Health | null) => patchPrefs({ health })}
              group={prefs.group}
              onGroup={(group: GroupMode) => patchPrefs({ group })}
              query={query}
              onQuery={setQuery}
            />
            <TaskTable
              groups={groups}
              observedAt={observedAt}
              selectedTask={selectedTask}
              highlightTask={highlightTask}
              onSelect={setSelectedTask}
              onClearFilters={clearFilters}
              filtered={filtered}
            />
          </>
        ) : (
          <EmptyState icon={CalendarClock} title="本机无计划任务环境" description="计划任务只在安装了 Windows 任务计划的终端上有意义，本机不显示任务表。" />
        )}
      </div>
    )
  })()

  return (
    <div className="flex h-full flex-col overflow-hidden" data-testid="scheduled-tasks-view">
      <header className="flex shrink-0 flex-wrap items-center gap-x-4 gap-y-2 border-b bg-card px-3 py-2 text-xs">
        <h2 className="text-sm font-semibold">计划任务</h2>
        <HeaderClock />
        <DataAge lastOkMs={data.lastOkMs} cacheAgeS={data.cacheAgeS} observedAt={observedAt} />
        {overview ? <RegistrationWindowTag window={overview.registration_window} /> : null}
        <span className="ml-auto flex flex-wrap items-center gap-2">
          <span className="flex items-center gap-1.5 text-muted-foreground">
            自动刷新
            <Switch label="自动刷新" checked={prefs.autoRefresh} onCheckedChange={(autoRefresh) => patchPrefs({ autoRefresh })} />
          </span>
          <Button size="sm" variant="outline" disabled={data.loading} onClick={() => data.refresh(true)}>
            <RefreshCw className={cn('size-3', data.loading && 'animate-spin')} aria-hidden /> 刷新
          </Button>
          <Button size="sm" variant="outline" onClick={() => setDriftOpen(true)}>
            <GitCompare className="size-3" aria-hidden /> 清单漂移
          </Button>
          {isAdmin ? (
            <Button size="sm" variant="outline" disabled={exporting} onClick={() => void exportDiagnostics()}>
              <Download className="size-3" aria-hidden /> 导出诊断包
            </Button>
          ) : null}
        </span>
      </header>
      <div className="min-h-0 flex-1 overflow-y-auto" data-testid="st-scroll">
        {body}
      </div>
      <DriftPanel open={driftOpen} onClose={() => setDriftOpen(false)} />
      <TaskDrawer
        row={selectedRow}
        isAdmin={isAdmin}
        onClose={() => setSelectedTask(null)}
        onStep={stepSelection}
        onOpenCatchup={openCatchup}
        holds={holdsHandle.holds}
        now={overview?.observed_at ?? null}
        onHoldsChanged={changedHolds}
      />
    </div>
  )
}
