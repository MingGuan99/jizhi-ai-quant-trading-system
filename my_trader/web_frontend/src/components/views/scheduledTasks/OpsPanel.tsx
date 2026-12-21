/**
 * 运维操作区（仅管理员）：立即体检登记、拉起派发器、立即巡检一次与操作记录。
 *
 * 写操作都经 `OpsActionButton`；「拉起派发器」「立即巡检一次」受特性开关控制，后端端点
 * 合入前不渲染、不发请求。
 */
import { useCallback, useEffect, useRef, useState } from 'react'
import { ClipboardCheck, History, Play, Siren } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import {
  getOperations,
  runSentinel,
  startDispatcher,
  type AuditEntry,
  type OperationsData,
  type Overview,
} from '@/lib/scheduledTasksApi'
import { fmtBeijing } from './beijingTime'
import { VerifyResultView } from './JobResultView'
import { OpsActionButton } from './OpsActionButton'
import {
  AUDIT_ACTION_LABELS,
  AUDIT_ERROR_LABELS,
  DISPATCHER_ACTIONS_ENABLED,
  dispatcherStartDisabledReason,
  sentinelRunDisabledReason,
  verifyDisabledReason,
} from './opsActions'
import type { JobHandle } from './useJob'

function auditWho(entry: AuditEntry): string {
  const user = typeof entry.args.user === 'string' ? entry.args.user : '—'
  const reason = typeof entry.args.reason === 'string' && entry.args.reason ? ` · 原因：${entry.args.reason}` : ''
  return `${user}${reason}`
}

function OperationsLog({ refreshKey }: { refreshKey: number }) {
  const [data, setData] = useState<OperationsData | null>(null)
  const [failed, setFailed] = useState(false)
  useEffect(() => {
    const controller = new AbortController()
    getOperations(controller.signal)
      .then(({ ok, data: next }) => {
        if (controller.signal.aborted) return
        setFailed(!(ok && next))
        if (ok && next) setData(next)
      })
      .catch(() => {
        if (!controller.signal.aborted) setFailed(true)
      })
    return () => controller.abort()
  }, [refreshKey])
  if (!data) {
    return <p className="text-xs text-muted-foreground">{failed ? '操作记录读取失败。' : '加载中…'}</p>
  }
  return (
    <div className="space-y-3 text-xs" data-testid="ops-log">
      {failed ? <p className="text-destructive">最近一次刷新失败，显示的是上一次的记录。</p> : null}
      <section className="space-y-1">
        <h4 className="font-medium">本页写操作（最近 {data.audit.length} 条）</h4>
        {!data.audit_readable ? <p className="text-muted-foreground">审计日志不可读。</p> : null}
        {data.audit_readable && data.audit.length === 0 ? <p className="text-muted-foreground">暂无记录。</p> : null}
        <ul className="space-y-0.5">
          {data.audit.map((entry, index) => (
            <li key={`${entry.ts}-${index}`} className="flex flex-wrap gap-x-2" data-success={entry.success}>
              <span className="tabular-nums text-muted-foreground">{fmtBeijing(entry.ts)}</span>
              <span>{AUDIT_ACTION_LABELS[entry.action] ?? entry.action}</span>
              <span className={entry.success ? 'text-muted-foreground' : 'font-medium text-destructive'}>
                {entry.success ? '成功' : `失败${entry.error ? `：${AUDIT_ERROR_LABELS[entry.error] ?? entry.error}` : ''}`}
              </span>
              <span className="text-muted-foreground">{auditWho(entry)}</span>
            </li>
          ))}
        </ul>
      </section>
      <section className="space-y-1">
        <h4 className="font-medium">人工结清留痕（最近 {data.settlements.length} 条）</h4>
        {!data.settlements_readable ? <p className="text-muted-foreground">结清留痕不可读。</p> : null}
        {data.settlements_readable && data.settlements.length === 0 ? <p className="text-muted-foreground">暂无记录。</p> : null}
        <ul className="space-y-0.5 font-mono text-[11px]">
          {data.settlements.map((entry, index) => (
            <li key={index} className="break-all">
              {[entry.at, entry.kind, entry.task, entry.slot, entry.decision]
                .filter((part): part is string => typeof part === 'string' && part !== '')
                .join(' · ')}
            </li>
          ))}
        </ul>
      </section>
    </div>
  )
}

interface Props {
  overview: Overview
  isAdmin: boolean
  verifyJob: JobHandle
  /** 体检结束或写操作成功后让页面重取一次数据。 */
  onChanged: () => void
  /** 默认取模块常量；测试用它覆盖开关两态。 */
  dispatcherActions?: boolean
}

export function OpsPanel({ overview, isAdmin, verifyJob, onChanged, dispatcherActions = DISPATCHER_ACTIONS_ENABLED }: Props) {
  const [logOpen, setLogOpen] = useState(false)
  const [logKey, setLogKey] = useState(0)
  const bump = useCallback(() => {
    setLogKey((value) => value + 1)
    onChanged()
  }, [onChanged])

  // 体检从运行中转为结束时，让页面状态（含第 8 行判定）立即跟上；进入页面时读到的旧结果不触发。
  const wasActive = useRef(false)
  useEffect(() => {
    if (wasActive.current && !verifyJob.active) onChanged()
    wasActive.current = verifyJob.active
  }, [verifyJob.active, onChanged])

  if (!isAdmin) return null
  const { dispatcher, sentinel } = overview
  return (
    <Card data-testid="st-ops-panel">
      <CardHeader className="pb-2">
        <CardTitle className="text-sm">运维操作</CardTitle>
      </CardHeader>
      <CardContent className="space-y-3 text-xs">
        <div className="flex flex-wrap items-center gap-2">
          <OpsActionButton
            label="立即体检登记"
            icon={ClipboardCheck}
            isAdmin={isAdmin}
            mode="job"
            testId="op-verify"
            disabledReason={verifyDisabledReason(overview, verifyJob.active)}
            successText="体检已开始"
            conflictText="体检正在进行，请稍后再试"
            onSubmit={() => verifyJob.start()}
            onDone={() => setLogKey((value) => value + 1)}
          />
          {dispatcherActions ? (
            <>
              <OpsActionButton
                label="拉起派发器"
                icon={Play}
                isAdmin={isAdmin}
                mode="action"
                testId="op-dispatcher-start"
                disabledReason={dispatcherStartDisabledReason(dispatcher, sentinel, overview.observed_at)}
                impact="将通过 Windows 任务计划拉起派发器；与哨兵共用每日 6 次、间隔 10 分钟的上限，已拉起的次数不可撤销。"
                confirmLabel="拉起"
                successText="已请求拉起派发器"
                onSubmit={startDispatcher}
                onDone={bump}
              />
              <OpsActionButton
                label="立即巡检一次"
                icon={Siren}
                isAdmin={isAdmin}
                mode="action"
                testId="op-sentinel-run"
                disabledReason={sentinelRunDisabledReason(sentinel)}
                impact="将立即运行一次哨兵任务，副作用与每分钟的定时运行相同（含可能的自愈与重跑）。"
                confirmLabel="立即巡检"
                successText="已请求立即巡检"
                onSubmit={runSentinel}
                onDone={bump}
              />
            </>
          ) : null}
          <Button size="sm" variant="ghost" aria-expanded={logOpen} onClick={() => setLogOpen((value) => !value)}>
            <History className="size-3" aria-hidden /> 操作记录
          </Button>
        </div>
        <VerifyResultView job={verifyJob} />
        {logOpen ? <OperationsLog refreshKey={logKey} /> : null}
      </CardContent>
    </Card>
  )
}
