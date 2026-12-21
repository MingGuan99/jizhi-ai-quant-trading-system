import { Fragment, useEffect, useRef } from 'react'
import { MoreHorizontal } from 'lucide-react'
import { toast } from 'sonner'
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu'
import { writeClipboardText } from '@/lib/clipboard'
import type { TaskRow } from '@/lib/scheduledTasksApi'
import { cn } from '@/lib/utils'
import { fmtBeijing, fmtPlanned } from './beijingTime'
import { healthMeta, reasonLabel, scheduleLabel, shortTaskName, slotMeta } from './statusLabels'
import { SlotBlock, StateBadge } from './StatusBadges'
import type { TaskGroup } from './taskFilters'

interface Props {
  groups: TaskGroup[]
  observedAt: string | null
  selectedTask: string | null
  highlightTask: string | null
  onSelect: (task: string) => void
  onClearFilters: () => void
  filtered: boolean
}

/** 窄窗口（< 1100px）只留状态、任务、今日槽位与操作四列。 */
const WIDE = 'hidden min-[1100px]:table-cell'

function copy(text: string) {
  void writeClipboardText(text).then((ok) => {
    if (ok) toast.success('已复制到剪贴板')
  })
}

function TodaySlots({ row }: { row: TaskRow }) {
  if (!row.today.readable) {
    return (
      <span className="text-muted-foreground" data-testid="st-today-unreadable">
        不可读
      </span>
    )
  }
  const hidden = row.today.total - row.today.slots.length
  if (row.today.slots.length === 0) return <span className="text-muted-foreground">—</span>
  return (
    <span className="flex flex-wrap items-center gap-0.5" data-health={row.today.health}>
      {row.today.slots.map((slot) => (
        <SlotBlock key={slot.slot} slot={slot.slot} status={slot.status} />
      ))}
      {hidden > 0 ? <span className="pl-1 text-[10px] tabular-nums text-muted-foreground">+{hidden}</span> : null}
    </span>
  )
}

function LastResult({ row }: { row: TaskRow }) {
  if (!row.today.readable) return <span className="text-muted-foreground">不可读</span>
  const last = row.last_result
  if (!last) return <span className="text-muted-foreground">—</span>
  return (
    <span className="tabular-nums">
      {slotMeta(last.status).label} {fmtBeijing(last.finished_at ?? last.slot, 'hm')}
    </span>
  )
}

function RowMenu({ row, onOpen }: { row: TaskRow; onOpen: () => void }) {
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <button
          type="button"
          aria-label={`${row.batch ?? shortTaskName(row.task)} 的更多操作`}
          className="inline-flex size-6 items-center justify-center rounded text-muted-foreground hover:bg-accent hover:text-foreground"
          onClick={(event) => event.stopPropagation()}
        >
          <MoreHorizontal className="size-4" aria-hidden />
        </button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end">
        <DropdownMenuItem onSelect={onOpen}>查看详情</DropdownMenuItem>
        <DropdownMenuItem onSelect={() => copy(row.physical_name)}>复制物理名</DropdownMenuItem>
        <DropdownMenuItem onSelect={() => copy(row.task)}>复制逻辑名</DropdownMenuItem>
      </DropdownMenuContent>
    </DropdownMenu>
  )
}

export function TaskTable({ groups, observedAt, selectedTask, highlightTask, onSelect, onClearFilters, filtered }: Props) {
  const body = useRef<HTMLTableSectionElement>(null)
  const count = groups.reduce((sum, group) => sum + group.rows.length, 0)

  useEffect(() => {
    if (!highlightTask) return
    const target = [...(body.current?.querySelectorAll<HTMLElement>('tr[data-task]') ?? [])].find(
      (row) => row.dataset.task === highlightTask,
    )
    target?.scrollIntoView?.({ block: 'center' })
  }, [highlightTask])

  if (count === 0) {
    return (
      <div className="rounded-lg border bg-card py-10 text-center text-sm text-muted-foreground" data-testid="st-table-empty">
        {filtered ? (
          <>
            没有符合条件的任务
            <div className="mt-2">
              <button type="button" className="text-primary underline-offset-4 hover:underline" onClick={onClearFilters}>
                清除筛选
              </button>
            </div>
          </>
        ) : (
          '没有任务'
        )}
      </div>
    )
  }

  return (
    <table className="w-full border-separate border-spacing-0 rounded-lg border bg-card text-xs" data-testid="st-task-table">
      <thead>
        <tr className="text-left text-muted-foreground">
          {[
            ['状态', ''],
            ['任务', ''],
            ['时刻', WIDE],
            ['今日槽位', ''],
            ['最近结果', WIDE],
            ['下次', WIDE],
            ['未决', WIDE],
          ].map(([label, cls]) => (
            <th key={label} scope="col" className={cn('sticky top-0 z-10 border-b bg-card px-2 py-2 font-medium', cls)}>
              {label}
            </th>
          ))}
          <th scope="col" className="sticky top-0 z-10 border-b bg-card px-2 py-2">
            <span className="sr-only">操作</span>
          </th>
        </tr>
      </thead>
      <tbody ref={body}>
        {groups.map((group) => (
          <Fragment key={group.key}>
            {group.label ? (
              <tr data-testid="st-group-row">
                <th colSpan={8} scope="colgroup" className="border-b bg-muted/50 px-2 py-1 text-left font-semibold">
                  {group.label}
                  <span className="ml-2 font-normal text-muted-foreground">
                    {group.rows.length} 项
                    {group.attention > 0 ? <span className="text-destructive">，{group.attention} 项需关注</span> : null}
                  </span>
                </th>
              </tr>
            ) : null}
            {group.rows.map((row) => {
              const selected = selectedTask === row.task
              const title = row.batch || shortTaskName(row.task)
              const rotated = row.physical_name !== row.task
              return (
                <tr
                  key={row.task}
                  data-task={row.task}
                  data-state={row.state}
                  tabIndex={0}
                  aria-selected={selected}
                  onClick={() => onSelect(row.task)}
                  onKeyDown={(event) => {
                    if (event.key === 'Enter' || event.key === ' ') {
                      event.preventDefault()
                      onSelect(row.task)
                    }
                  }}
                  className={cn(
                    'cursor-pointer align-top hover:bg-accent/50 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                    selected && 'bg-accent',
                    highlightTask === row.task && 'ring-2 ring-primary ring-inset',
                  )}
                >
                  <td className="border-b px-2 py-1.5">
                    <StateBadge state={row.state} />
                    {row.reasons.length > 0 ? (
                      <div className="mt-0.5 max-w-44 text-[11px] text-muted-foreground">
                        {reasonLabel(row.reasons[0]!)}
                        {row.reasons.length > 1 ? `（另有 ${row.reasons.length - 1} 项）` : ''}
                      </div>
                    ) : null}
                  </td>
                  <td className="border-b px-2 py-1.5">
                    <div className="font-medium">{title}</div>
                    <div className="font-mono text-[11px] text-muted-foreground">
                      {shortTaskName(row.task)}
                      {rotated ? ` · ${row.physical_name}` : ''}
                      {!row.dispatch ? ' · OS 触发' : ''}
                    </div>
                  </td>
                  <td className={cn('border-b px-2 py-1.5 tabular-nums', WIDE)}>{scheduleLabel(row)}</td>
                  <td className="border-b px-2 py-1.5">
                    <TodaySlots row={row} />
                    <span className="sr-only">今日运行：{healthMeta(row.today.health).label}</span>
                  </td>
                  <td className={cn('border-b px-2 py-1.5', WIDE)}>
                    <LastResult row={row} />
                  </td>
                  <td className={cn('border-b px-2 py-1.5 tabular-nums', WIDE)}>{fmtPlanned(row.next_planned, observedAt)}</td>
                  <td className={cn('border-b px-2 py-1.5 tabular-nums', WIDE)}>
                    {row.pending_requests == null ? (
                      <span className="text-muted-foreground">—</span>
                    ) : row.pending_requests > 0 ? (
                      <span className="rounded bg-destructive/15 px-1.5 py-0.5 font-semibold text-destructive" title="存在未消费请求，可能阻塞后续槽位">
                        {row.pending_requests}
                      </span>
                    ) : (
                      0
                    )}
                  </td>
                  <td className="border-b px-1 py-1.5">
                    <RowMenu row={row} onOpen={() => onSelect(row.task)} />
                  </td>
                </tr>
              )
            })}
          </Fragment>
        ))}
      </tbody>
    </table>
  )
}
