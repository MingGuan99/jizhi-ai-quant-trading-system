/**
 * 派发行为按钮（W4b）：暂停/恢复派发、禁用/启用任务、按清单恢复启用，及横幅上的直达按钮。
 *
 * 全部经 `OpsActionButton`（仅管理员可见、必填原因、destructive 二次确认、提交中防重复）。
 * 成功提示条停留 10 秒并带「撤销」，撤销即调用对应的恢复 / 启用；撤销本身不再给撤销。
 */
import { useState } from 'react'
import { PauseCircle, PlayCircle, RotateCcw, Wrench } from 'lucide-react'
import { toast } from 'sonner'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { writeClipboardText } from '@/lib/clipboard'
import type { ActionResult, TaskRow } from '@/lib/scheduledTasksApi'
import {
  actionError,
  disableTask,
  enableTask,
  pauseDispatcher,
  restoreEnabled,
  resumeDispatcher,
  type Hold,
  type HoldsData,
  type PauseRange,
} from '@/lib/scheduledTasksHoldsApi'
import type { TimeValue } from './beijingTime'
import { ExpiryQuickPicks } from './ExpiryQuickPicks'
import { DEFAULT_EXPIRY, expiryChoices, type ExpiryChoice, type ExpiryChoiceId } from './holdTime'
import {
  disableBlockedReason,
  DISABLE_IMPACT,
  LIVE_MARKER,
  LIVE_TASK_BLOCKED,
  pauseImpact,
  pauseImpactText,
  restoreAvailable,
  RESTORE_IMPACT,
  toActionResult,
} from './holdImpact'
import { OpsActionButton } from './OpsActionButton'
import { failureText } from './opsActions'

const RANGES: { id: PauseRange; label: string }[] = [
  { id: 'scheduled_only', label: '仅定时业务批（默认）' },
  { id: 'all', label: '全部（含分钟级看门狗）' },
]

interface Common {
  isAdmin: boolean
  holds: HoldsData | null
  now: TimeValue
  /** 写操作成功后让页面与登记列表重取。 */
  onChanged: () => void
}

function registryBlocked(holds: HoldsData | null): string | null {
  if (holds === null) return '人工停用登记尚未加载'
  if (!holds.readable) return '人工停用登记不可读，须人工核对后修复或删除登记文件'
  return null
}

/** 从写端点响应里取出本次写入的登记编号；形状不符返回 null（撤销须保守拒绝）。 */
function holdIdOf(result: ActionResult): string | null {
  const data = result.data as { hold?: { hold_id?: unknown } } | null | undefined
  const id = data?.hold?.hold_id
  return typeof id === 'string' && id ? id : null
}

/**
 * 撤销：调用对应的恢复 / 启用，结果用提示条告知。
 *
 * 撤销绑定到刚写入的那条登记（`hold_id`），而不是「当前有效登记」：这条提示条停留期间，
 * 该登记可能已被别人撤销并新建了另一条，此时不能把新登记一起释放，后端会以 409 拒绝。
 * 响应取不到登记编号时不发请求：退回「按当前有效登记释放」会误释放别人新建的登记。
 */
function undoer(
  run: (holdId: string) => Promise<{ ok: boolean; status: number; data: unknown }>,
  done: string,
  onChanged: () => void,
) {
  return (result: ActionResult) => ({
    run: () => {
      const holdId = holdIdOf(result)
      if (holdId === null) {
        toast.error('无法撤销：响应里没有登记编号，请刷新后手动恢复')
        onChanged()
        return
      }
      void run(holdId)
        .then((response) => {
          const outcome = toActionResult(response)
          if (outcome.ok) toast.success(done)
          else toast.error(failureText(outcome))
        })
        .catch(() => toast.error('撤销请求未送达，请刷新后手动恢复'))
        .finally(onChanged)
    },
  })
}

function useExpiryChoice(scope: 'dispatcher' | 'task', now: TimeValue) {
  const [id, setId] = useState<ExpiryChoiceId>(DEFAULT_EXPIRY[scope])
  const choice: ExpiryChoice | undefined = expiryChoices(scope, now).find((item) => item.id === id)
  return { id, setId, choice }
}

function RangePicker({ value, onChange }: { value: PauseRange; onChange: (next: PauseRange) => void }) {
  return (
    <div role="group" aria-label="暂停范围" className="flex flex-wrap gap-1.5" data-testid="pause-range">
      {RANGES.map((range) => (
        <Button
          key={range.id}
          type="button"
          size="sm"
          variant={range.id === value ? 'default' : 'outline'}
          aria-pressed={range.id === value}
          data-range={range.id}
          className="h-7 text-xs"
          onClick={() => onChange(range.id)}
        >
          {range.label}
        </Button>
      ))}
    </div>
  )
}

/** 运维区里的「暂停派发 / 恢复派发」。 */
export function DispatcherHoldPanel({ isAdmin, holds, now, onChanged, tasks }: Common & { tasks: TaskRow[] }) {
  const [range, setRange] = useState<PauseRange>('scheduled_only')
  const { id, setId, choice } = useExpiryChoice('dispatcher', now)
  if (!isAdmin) return null
  const paused = holds?.dispatcher ?? null
  const impact = pauseImpact(tasks, range, choice?.expiresAt ?? null, now)
  return (
    <Card data-testid="st-hold-panel">
      <CardHeader className="pb-2">
        <CardTitle className="text-sm">派发行为</CardTitle>
      </CardHeader>
      <CardContent className="flex flex-wrap items-center gap-2 text-xs">
        <OpsActionButton
          label="暂停派发"
          icon={PauseCircle}
          isAdmin={isAdmin}
          mode="action"
          testId="op-dispatcher-pause"
          variant="destructive"
          disabledReason={registryBlocked(holds) ?? (paused ? '派发器已处于人工暂停' : null)}
          confirmTitle="暂停派发"
          impact={pauseImpactText(impact, range)}
          confirmLabel="暂停派发"
          successText="已暂停派发"
          conflictText="派发器已有有效的人工暂停"
          extra={
            <div className="space-y-2">
              <RangePicker value={range} onChange={setRange} />
              <ExpiryQuickPicks scope="dispatcher" now={now} value={id} onChange={(next) => setId(next.id)} />
            </div>
          }
          onSubmit={async (reason) =>
            toActionResult(
              await pauseDispatcher({ reason, pause_range: range, expires_at: choice?.expiresAt ?? null }),
            )
          }
          undo={undoer(
            (holdId) => resumeDispatcher('撤销刚才的暂停', holdId ?? undefined),
            '已恢复派发',
            onChanged,
          )}
          onDone={onChanged}
        />
        <OpsActionButton
          label="恢复派发"
          icon={PlayCircle}
          isAdmin={isAdmin}
          mode="action"
          testId="op-dispatcher-resume"
          disabledReason={registryBlocked(holds) ?? (paused ? null : '派发器当前没有人工暂停')}
          impact="撤销派发器的人工暂停；派发器在下一拍恢复提交，暂停期间已记为 missed 的槽位可经当日补跑重开。"
          confirmLabel="恢复派发"
          successText="已恢复派发"
          conflictText="派发器当前没有人工暂停"
          onSubmit={async (reason) => toActionResult(await resumeDispatcher(reason, paused?.hold_id))}
          onDone={onChanged}
        />
      </CardContent>
    </Card>
  )
}

/** 抽屉操作栏里的「禁用此任务 / 启用此任务 / 按清单恢复启用」。 */
export function TaskHoldButtons({ row, isAdmin, holds, now, onChanged }: Common & { row: TaskRow }) {
  const { id, setId, choice } = useExpiryChoice('task', now)
  if (!isAdmin) return null
  const held = holds?.tasks.find((item) => item.task === row.task) ?? null
  return (
    <>
      {held ? (
        <OpsActionButton
          label="启用此任务"
          icon={PlayCircle}
          isAdmin={isAdmin}
          mode="action"
          testId="op-task-enable"
          disabledReason={
            registryBlocked(holds) ??
            (row.task.includes(LIVE_MARKER) ? LIVE_TASK_BLOCKED : null)
          }
          impact="撤销该任务的人工停用；从下一个到期槽起恢复派发，已跳过的槽不补。"
          confirmLabel="启用"
          successText={`已启用 ${row.task}`}
          conflictText="该任务当前没有人工停用"
          onSubmit={async (reason) => toActionResult(await enableTask(row.task, reason, held.hold_id))}
          onDone={onChanged}
        />
      ) : (
        <OpsActionButton
          label="禁用此任务"
          icon={PauseCircle}
          isAdmin={isAdmin}
          mode="action"
          testId="op-task-disable"
          variant="destructive"
          disabledReason={registryBlocked(holds) ?? disableBlockedReason(row)}
          confirmTitle={`禁用 ${row.task}`}
          impact={DISABLE_IMPACT}
          confirmLabel="禁用"
          successText={`已禁用 ${row.task}`}
          conflictText="该任务已有有效的人工停用"
          extra={<ExpiryQuickPicks scope="task" now={now} value={id} onChange={(next) => setId(next.id)} />}
          onSubmit={async (reason) =>
            toActionResult(await disableTask(row.task, { reason, expires_at: choice?.expiresAt ?? null }))
          }
          undo={undoer(
            (holdId) => enableTask(row.task, '撤销刚才的禁用', holdId ?? undefined),
            `已启用 ${row.task}`,
            onChanged,
          )}
          onDone={onChanged}
        />
      )}
      {restoreAvailable(row) ? (
        <OpsActionButton
          label="按清单恢复启用"
          icon={Wrench}
          isAdmin={isAdmin}
          mode="action"
          testId="op-restore-enabled"
          impact={RESTORE_IMPACT}
          confirmLabel="恢复启用"
          successText="物理任务已恢复启用"
          conflictText="物理任务当前不是禁用状态"
          onSubmit={async (reason) => {
            const response = await restoreEnabled(row.task, reason)
            const result = toActionResult(response)
            if (response.status === 403) {
              // 只认后端持锁后给出的 elevation_required 与命令（物理名以后端重算为准）；
              // 会话被降权的 403（无结构化错误体）不是「需提权」，走通用失败提示。
              const detail = actionError(response.data)
              if (detail?.code === 'elevation_required' && typeof detail.command === 'string') {
                void writeClipboardText(detail.command)
                return { ...result, code: 'elevation_required' }
              }
              // 缺 command 时不能说「命令已复制」：清掉错误码，按通用 403 文案提示。
              return { ...result, code: null }
            }
            return result
          }}
          onDone={onChanged}
        />
      ) : null}
    </>
  )
}

/** 横幅上的「恢复 / 启用」直达按钮。 */
export function HoldDirectButton({ hold, isAdmin, onChanged }: { hold: Hold; isAdmin: boolean; onChanged: () => void }) {
  const dispatcher = hold.scope === 'dispatcher'
  const live = !dispatcher && (hold.task ?? '').includes(LIVE_MARKER)
  return (
    <OpsActionButton
      label={dispatcher ? '恢复' : '启用'}
      icon={RotateCcw}
      isAdmin={isAdmin}
      mode="action"
      testId={`hold-direct-${hold.hold_id}`}
      disabledReason={live ? LIVE_TASK_BLOCKED : null}
      confirmTitle={dispatcher ? '恢复派发' : `启用 ${hold.task}`}
      impact={dispatcher ? '撤销派发器的人工暂停，下一拍恢复提交。' : '撤销该任务的人工停用，从下一个到期槽起恢复派发。'}
      confirmLabel={dispatcher ? '恢复派发' : '启用'}
      successText={dispatcher ? '已恢复派发' : `已启用 ${hold.task}`}
      conflictText="这条登记已被撤销或已到期"
      onSubmit={async (reason) =>
        toActionResult(
          dispatcher
            ? await resumeDispatcher(reason, hold.hold_id)
            : await enableTask(hold.task ?? '', reason, hold.hold_id),
        )
      }
      onDone={onChanged}
    />
  )
}
