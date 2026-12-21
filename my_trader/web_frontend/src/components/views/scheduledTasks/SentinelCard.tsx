import { useEffect, useState } from 'react'
import { Bell, History } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Dialog } from '@/components/ui/dialog'
import { getSentinelAlerts, type SentinelCardData } from '@/lib/scheduledTasksApi'
import { fmtBeijing } from './beijingTime'
import { physicalLabel, sentinelMeta } from './statusLabels'
import { AgeText, Field, ToneBadge } from './StatusBadges'

function AlertsBody() {
  const [result, setResult] = useState<{ ok: boolean; lines: string[] } | null>(null)
  useEffect(() => {
    const controller = new AbortController()
    getSentinelAlerts(controller.signal)
      .then((value) => {
        if (!controller.signal.aborted) setResult(value)
      })
      .catch(() => {
        if (!controller.signal.aborted) setResult({ ok: false, lines: [] })
      })
    return () => controller.abort()
  }, [])
  return (
    <div className="space-y-1 text-xs" data-testid="st-sentinel-alerts">
      {!result ? <p className="text-muted-foreground">加载中…</p> : null}
      {result && !result.ok ? <p className="text-destructive">告警流水读取失败，未显示推断内容。</p> : null}
      {result?.ok && result.lines.length === 0 ? (
        <p className="text-muted-foreground">告警流水尾部没有哨兵告警（完整流水见门禁健康页）。</p>
      ) : null}
      {result?.lines.map((line, index) => (
        <div key={`${index}:${line}`} className="break-all text-muted-foreground">
          {line}
        </div>
      ))}
    </div>
  )
}

/** 对话框关闭时不挂载，每次打开重新读取。 */
function AlertsDialog({ open, onClose }: { open: boolean; onClose: () => void }) {
  if (!open) return null
  return (
    <Dialog open onClose={onClose} title="哨兵最近告警" className="max-w-2xl">
      <AlertsBody />
    </Dialog>
  )
}

function SelfhealDialog({ open, onClose, selfheal }: { open: boolean; onClose: () => void; selfheal: SentinelCardData['selfheal'] }) {
  return (
    <Dialog open={open} onClose={onClose} title="哨兵自愈记录" className="max-w-md">
      <div className="space-y-1 text-xs" data-testid="st-sentinel-selfheal">
        {selfheal.readable ? (
          <>
            <Field label="记录日期">{selfheal.date ?? '—'}</Field>
            <Field label="今日拉起派发器">
              {selfheal.starts ?? 0} / {selfheal.limit} 次
            </Field>
            <Field label="最近一次拉起">{selfheal.last_start ? fmtBeijing(selfheal.last_start) : '今日没有'}</Field>
            <p className="pt-2 text-muted-foreground">每日至多 {selfheal.limit} 次，间隔不少于 10 分钟；次数用尽后须人工查派发器日志。</p>
          </>
        ) : (
          <p className="text-muted-foreground">自愈记录文件不可读，次数未知（不代表没有拉起过）。</p>
        )}
      </div>
    </Dialog>
  )
}

export function SentinelCard({ sentinel }: { sentinel: SentinelCardData }) {
  const [dialog, setDialog] = useState<'alerts' | 'selfheal' | null>(null)
  const meta = sentinelMeta(sentinel.state)
  const stalled = sentinel.state === 'stalled'
  const { selfheal } = sentinel
  return (
    <Card data-testid="st-sentinel-card" data-state={sentinel.state} className={stalled ? 'border-destructive' : undefined}>
      <CardHeader className="pb-2">
        <CardTitle className="flex flex-wrap items-center justify-between gap-2 text-sm">
          <span className="flex items-center gap-2">
            哨兵 <ToneBadge meta={meta} testId="st-sentinel-state" />
          </span>
          <span className="text-xs font-normal text-muted-foreground">
            上次巡检 <AgeText seconds={sentinel.last_run_age_s} at={sentinel.last_run} />
          </span>
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-2 text-xs">
        {stalled ? (
          <p className="font-medium text-destructive">哨兵停摆：当前无人盯派发器，本页是发现它的唯一入口。</p>
        ) : null}
        {sentinel.state === 'unknown' ? <p className="text-muted-foreground">状态未知，不能当作正常。</p> : null}
        <div className="space-y-1">
          <Field label="物理任务">{physicalLabel(sentinel.physical)}</Field>
          <Field label="上次运行">{sentinel.last_run ? fmtBeijing(sentinel.last_run) : '—'}</Field>
          <Field label="停摆阈值">{Math.round(sentinel.stall_after_s)} 秒</Field>
          <Field label="今日自愈">
            {selfheal.readable ? `${selfheal.starts ?? 0} / ${selfheal.limit}` : '不可读'}
          </Field>
        </div>
        <div className="flex flex-wrap gap-2 pt-1">
          <Button size="sm" variant="outline" onClick={() => setDialog('alerts')}>
            <Bell className="size-3" aria-hidden /> 最近告警
          </Button>
          <Button size="sm" variant="outline" onClick={() => setDialog('selfheal')}>
            <History className="size-3" aria-hidden /> 自愈记录
          </Button>
        </div>
      </CardContent>
      <AlertsDialog open={dialog === 'alerts'} onClose={() => setDialog(null)} />
      <SelfhealDialog open={dialog === 'selfheal'} onClose={() => setDialog(null)} selfheal={selfheal} />
    </Card>
  )
}
