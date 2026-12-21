/**
 * 今日派发时间线：横轴是北京时间的小时，每个槽一个点，按状态着色；
 * 零派发空窗与心跳缺口按时间区间叠成底色。
 *
 * 与 SPEC 的出入：用 DOM 绘制而不是 echarts —— 点要可聚焦、可点击定位到表格，
 * 且一天只有几十到上百个点，不需要画布。
 */
import { useMemo } from 'react'
import { ChevronDown, ChevronRight } from 'lucide-react'
import { Select } from '@/components/ui/select'
import type { Interval, Timeline } from '@/lib/scheduledTasksApi'
import { cn } from '@/lib/utils'
import { beijingDay, beijingMinuteOfDay, fmtBeijing, instantMs } from './beijingTime'
import { shortTaskName, slotMeta, slotSeverity, slotToneClass } from './statusLabels'
import { SlotBlock } from './StatusBadges'
import { layoutHour } from './timelineLayout'

interface Props {
  open: boolean
  onToggle: () => void
  day: string
  days: string[]
  onDayChange: (day: string) => void
  timeline: Timeline | null
  failed: boolean
  /** 当日时间线额外把当前所在小时纳入横轴。 */
  observedAt: string | null
  onSelectTask: (task: string) => void
}

type Range = [number, number] | null
type View =
  | { empty: true }
  | {
      empty: false
      first: number
      last: number
      perHour: Map<number, Timeline['slots']>
      buckets: Map<number, { counts: Record<string, number>; tasks: Set<string> }>
      zero: Range[]
      beat: Range[]
    }

const LEGEND: [string, string][] = [
  ['completed', '完成'],
  ['failed', '失败'],
  ['missed', '错过'],
  ['running', '进行中'],
  ['unknown', '未决'],
  ['planned', '未到点'],
  ['skipped', '跳过'],
]

/** 区间换算成当日分钟数（可越界）；时刻不可解析时返回 null。 */
function toMinutes(interval: Interval, dayStartMs: number): Range {
  const start = instantMs(interval.start)
  const end = instantMs(interval.end)
  if (start === null || end === null) return null
  return [(start - dayStartMs) / 60_000, (end - dayStartMs) / 60_000]
}

export function DispatchTimeline({ open, onToggle, day, days, onDayChange, timeline, failed, observedAt, onSelectTask }: Props) {
  const view = useMemo((): View | null => {
    if (!timeline) return null
    const dayStartMs = instantMs(day) ?? 0
    const perHour = new Map<number, Timeline['slots']>()
    for (const slot of timeline.slots) {
      const minute = beijingMinuteOfDay(slot.slot)
      if (minute === null) continue
      const hour = Math.floor(minute / 60)
      perHour.set(hour, [...(perHour.get(hour) ?? []), slot])
    }
    const buckets = new Map<number, { counts: Record<string, number>; tasks: Set<string> }>()
    for (const bucket of timeline.minute_buckets) {
      const hour = Number(bucket.hour)
      if (!Number.isInteger(hour)) continue
      const entry = buckets.get(hour) ?? { counts: {}, tasks: new Set<string>() }
      for (const [status, n] of Object.entries(bucket.counts)) entry.counts[status] = (entry.counts[status] ?? 0) + n
      entry.tasks.add(shortTaskName(bucket.task))
      buckets.set(hour, entry)
    }
    const zero = timeline.zero_dispatch_gaps.map((gap) => toMinutes(gap, dayStartMs))
    const beat = timeline.heartbeat_gaps.map((gap) => toMinutes(gap, dayStartMs))
    const hours = [...perHour.keys(), ...buckets.keys()]
    for (const range of [...zero, ...beat]) {
      if (range) hours.push(Math.floor(Math.max(0, range[0]) / 60), Math.floor(Math.min(1439, range[1]) / 60))
    }
    if (observedAt && beijingDay(observedAt) === day) {
      const minute = beijingMinuteOfDay(observedAt)
      if (minute !== null && hours.length > 0) hours.push(Math.floor(minute / 60))
    }
    if (hours.length === 0) return { empty: true }
    const first = Math.max(0, Math.min(...hours))
    const last = Math.min(23, Math.max(...hours))
    return { empty: false, first, last, perHour, buckets, zero, beat }
  }, [timeline, day, observedAt])

  const header = (
    <div className="flex flex-wrap items-center justify-between gap-2">
      <button
        type="button"
        onClick={onToggle}
        aria-expanded={open}
        className="flex items-center gap-1 text-sm font-semibold"
      >
        {open ? <ChevronDown className="size-4" aria-hidden /> : <ChevronRight className="size-4" aria-hidden />}
        派发时间线
      </button>
      {open ? (
        <label className="flex items-center gap-1 text-xs text-muted-foreground">
          业务日
          <Select aria-label="时间线日期" value={day} onChange={(event) => onDayChange(event.target.value)}>
            {days.map((value, index) => (
              <option key={value} value={value}>
                {index === 0 ? `今天 ${value}` : value}
              </option>
            ))}
          </Select>
        </label>
      ) : null}
    </div>
  )

  return (
    <section aria-label="今日派发时间线" data-testid="st-timeline" className="space-y-2 rounded-lg border bg-card p-3">
      {header}
      {open ? <TimelineBody view={view} timeline={timeline} failed={failed} onSelectTask={onSelectTask} /> : null}
    </section>
  )
}

function TimelineBody({ view, timeline, failed, onSelectTask }: { view: View | null; timeline: Timeline | null; failed: boolean; onSelectTask: (task: string) => void }) {
  if (failed) return <p className="text-xs text-destructive">时间线读取失败，未显示推断内容。</p>
  if (!timeline || !view) return <p className="text-xs text-muted-foreground">加载中…</p>
  if (!timeline.readable) return <p className="text-xs text-muted-foreground">该日槽位台账不可读，时间线不可用（不代表没有派发）。</p>
  if (view.empty) return <p className="text-xs text-muted-foreground">该日没有槽位记录。</p>

  const { first, last } = view
  const columns = Array.from({ length: last - first + 1 }, (_, index) => first + index)
  const spanMinutes = columns.length * 60
  const overlay = (range: Range) => {
    if (!range) return null
    const start = Math.max(range[0], first * 60)
    const end = Math.min(range[1], (last + 1) * 60)
    if (end <= start) return null
    return { left: `${((start - first * 60) / spanMinutes) * 100}%`, width: `${((end - start) / spanMinutes) * 100}%` }
  }
  const gapStyles = (ranges: Range[]) =>
    ranges.map((range, index) => ({ index, style: overlay(range), range })).filter((item) => item.style)

  return (
    <div className="space-y-2">
      <div className="relative">
        <div className="pointer-events-none absolute inset-0" aria-hidden>
          {gapStyles(view.beat).map(({ index, style }) => (
            <div
              key={`beat-${index}`}
              data-testid="timeline-gap"
              data-kind="heartbeat"
              className="absolute inset-y-0 bg-amber-500/25"
              style={style!}
            />
          ))}
          {gapStyles(view.zero).map(({ index, style }) => (
            <div
              key={`zero-${index}`}
              data-testid="timeline-gap"
              data-kind="zero-dispatch"
              className="absolute inset-y-0 border-x border-destructive/60 bg-destructive/25"
              style={style!}
            />
          ))}
        </div>
        <div className="relative flex">
          {columns.map((hour) => {
            const { dots, lanes } = layoutHour(view.perHour.get(hour) ?? [], (slot) => slot.slot)
            return (
              <div key={hour} className="min-w-0 flex-1 border-l border-border/60 pb-1">
                <div className="pl-0.5 text-[10px] tabular-nums text-muted-foreground">{String(hour).padStart(2, '0')}</div>
                {/* 点按分钟横向定位（与空窗区间同一刻度），挤在一起的点错到下一行 */}
                <div className="relative mt-0.5" style={{ height: `${lanes * 0.875}rem` }}>
                  {dots.map(({ item: slot, left, lane }) => (
                    <span
                      key={`${slot.task}:${slot.slot}`}
                      className="absolute"
                      style={{ left: `${left}%`, top: `${lane * 0.875}rem`, transform: `translateX(-${left}%)` }}
                    >
                      <SlotBlock
                        slot={slot.slot}
                        status={slot.status}
                        name={shortTaskName(slot.task)}
                        onClick={() => onSelectTask(slot.task)}
                      />
                    </span>
                  ))}
                </div>
              </div>
            )
          })}
        </div>
        {view.buckets.size > 0 ? (
          <div className="relative mt-1 flex items-stretch" data-testid="timeline-minute-row">
            {columns.map((hour) => {
              const bucket = view.buckets.get(hour)
              if (!bucket) return <div key={hour} className="min-w-0 flex-1 border-l border-border/60" />
              const worst = Object.keys(bucket.counts).sort((a, b) => slotSeverity(a) - slotSeverity(b))[0] ?? 'planned'
              const total = Object.values(bucket.counts).reduce((sum, n) => sum + n, 0)
              const detail = Object.entries(bucket.counts)
                .map(([status, n]) => `${slotMeta(status).label} ${n}`)
                .join('、')
              return (
                <div key={hour} className="min-w-0 flex-1 border-l border-border/60 px-0.5">
                  <div
                    className={cn('flex h-3 items-center justify-center rounded-[2px] text-[8px] font-bold tabular-nums text-foreground', slotToneClass(worst))}
                    title={`分钟级任务 ${String(hour).padStart(2, '0')} 时：${detail}（${[...bucket.tasks].join('、')}）`}
                    data-worst={worst}
                  >
                    {total}
                  </div>
                </div>
              )
            })}
          </div>
        ) : null}
      </div>
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-[11px] text-muted-foreground">
        {LEGEND.map(([status, label]) => (
          <span key={status} className="flex items-center gap-1">
            <span className={cn('inline-block size-2.5 rounded-[2px]', slotToneClass(status))} aria-hidden />
            {label}
          </span>
        ))}
        <span className="flex items-center gap-1">
          <span className="inline-block size-2.5 rounded-[2px] border border-destructive/60 bg-destructive/25" aria-hidden />
          零派发空窗（{timeline.gap_threshold_minutes} 分钟无提交）
        </span>
        <span className="flex items-center gap-1">
          <span className="inline-block size-2.5 rounded-[2px] bg-amber-500/25" aria-hidden />
          心跳缺口
        </span>
        <span>分钟级任务按小时聚合，数字为槽数</span>
      </div>
      {timeline.zero_dispatch_gaps.length > 0 ? (
        <p className="text-xs text-destructive" data-testid="timeline-gap-summary">
          零派发空窗：
          {timeline.zero_dispatch_gaps.map((gap) => `${fmtBeijing(gap.start, 'hm')}–${fmtBeijing(gap.end, 'hm')}`).join('、')}
          （派发器心跳可能仍正常）
        </p>
      ) : null}
      {!timeline.heartbeat_history_available ? (
        <p className="text-[11px] text-muted-foreground">心跳文件只有最新一拍、没有历史，只能标出当前仍未结束的缺口。</p>
      ) : null}
    </div>
  )
}
