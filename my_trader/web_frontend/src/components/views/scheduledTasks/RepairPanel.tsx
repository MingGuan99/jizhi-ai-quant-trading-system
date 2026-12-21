/**
 * 「修复建议」面板：把派发器/登记/体检的阻塞聚合成有序的修复步骤。
 *
 * 只做分诊与入口聚合，不新增判据：可执行步骤复用 `OpsActionButton`（与运维操作区同一实现），
 * 需要管理员令牌的注册/恢复事务只给命令文本与注册窗口提示（本页不执行、不自行提权）。
 */
import { ClipboardCheck, Play, Siren, Wrench } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import type { Overview } from '@/lib/scheduledTasksApi'
import { startDispatcher, runSentinel } from '@/lib/scheduledTasksApi'
import type { JobHandle } from './useJob'
import { OpsActionButton } from './OpsActionButton'
import { CommandBlock } from './StatusBadges'
import { buildRepairPlan, type RepairActionStep, type RepairStep } from './repairPlan'

interface Props {
  overview: Overview
  isAdmin: boolean
  verifyJob: JobHandle
  /** 写操作成功后让页面重取一次数据。 */
  onChanged: () => void
}

const ACTION_ICONS = {
  'start-dispatcher': Play,
  'verify-registration': ClipboardCheck,
  'run-sentinel': Siren,
} as const

function ActionStep({ step, isAdmin, verifyJob, onChanged }: { step: RepairActionStep; isAdmin: boolean; verifyJob: JobHandle; onChanged: () => void }) {
  const Icon = ACTION_ICONS[step.action]
  if (step.action === 'verify-registration') {
    return (
      <OpsActionButton
        label={step.title}
        icon={Icon}
        isAdmin={isAdmin}
        mode="job"
        testId={`repair-${step.id}`}
        disabledReason={step.disabledReason}
        successText="体检已开始"
        conflictText="体检正在进行，请稍后再试"
        onSubmit={() => verifyJob.start()}
        onDone={onChanged}
      />
    )
  }
  const action = step.action === 'start-dispatcher' ? startDispatcher : runSentinel
  return (
    <OpsActionButton
      label={step.title}
      icon={Icon}
      isAdmin={isAdmin}
      mode="action"
      testId={`repair-${step.id}`}
      disabledReason={step.disabledReason}
      impact={
        step.action === 'start-dispatcher'
          ? '将通过 Windows 任务计划拉起派发器；与哨兵共用每日 6 次、间隔 10 分钟的上限，已拉起的次数不可撤销。'
          : '将立即运行一次哨兵任务，副作用与每分钟的定时运行相同（含可能的自愈与重跑）。'
      }
      confirmLabel="执行"
      successText={step.action === 'start-dispatcher' ? '已请求拉起派发器' : '已请求立即巡检'}
      onSubmit={action}
      onDone={onChanged}
    />
  )
}

function Step({ step, index, isAdmin, verifyJob, onChanged }: { step: RepairStep; index: number; isAdmin: boolean; verifyJob: JobHandle; onChanged: () => void }) {
  return (
    <li className="space-y-1 rounded-md border px-3 py-2" data-testid={`st-repair-step-${step.id}`} data-kind={step.kind}>
      <p className="font-medium">
        <span className="mr-2 tabular-nums text-muted-foreground">{index}.</span>
        {step.title}
      </p>
      <p className="text-muted-foreground">{step.detail}</p>
      {step.kind === 'action' ? (
        <div className="pt-1">
          <ActionStep step={step} isAdmin={isAdmin} verifyJob={verifyJob} onChanged={onChanged} />
        </div>
      ) : (
        <div className="space-y-1 pt-1">
          <CommandBlock command={step.command} />
          <p className="text-muted-foreground">{step.note}</p>
        </div>
      )}
    </li>
  )
}

export function RepairPanel({ overview, isAdmin, verifyJob, onChanged }: Props) {
  const plan = buildRepairPlan(overview, verifyJob.active)
  if (!isAdmin || !plan.needed) return null
  return (
    <Card data-testid="st-repair-panel" data-severity={plan.severity}>
      <CardHeader className="pb-2">
        <CardTitle className="flex items-center gap-2 text-sm">
          <Wrench className="size-3.5" aria-hidden /> 修复建议
          <span className="text-xs font-normal text-muted-foreground">{plan.summary}</span>
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-2 text-xs">
        <ol className="space-y-2">
          {plan.steps.map((step, index) => (
            <Step key={step.id} step={step} index={index + 1} isAdmin={isAdmin} verifyJob={verifyJob} onChanged={onChanged} />
          ))}
        </ol>
        <p className="text-muted-foreground">
          可执行步骤与「运维操作」区同名按钮等价；注册/恢复事务需要管理员令牌，本页只给命令文本，不在页面内执行。
        </p>
      </CardContent>
    </Card>
  )
}
