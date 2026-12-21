import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import type { useMarketRunEvidence } from '@/hooks/useMarketRunEvidence'
import type { CollectionSlots } from '@/lib/intelCollectionApi'
import { fields, isMarketDate } from '@/lib/marketStateApi'
import type { MarketSnapshot } from '@/lib/marketStateApi'
import { snapshotText, snapshotTimestamp } from './MarketStatePanel.helpers'

const RUN_LABELS: Record<string, string> = {
  not_due: '未到计划时点',
  not_started: '尚未启动',
  running: '运行中',
  succeeded: '执行成功',
  degraded: '降级完成',
  failed: '执行失败',
  skipped: '已跳过',
  unknown: '待核',
}

function publicationLabel(slots: CollectionSlots, snapshot?: MarketSnapshot): string {
  const day = slots.day_context
  const expected = day?.expected_snapshot_date
  if (!isMarketDate(expected)) return '期望日待核'
  if (snapshot?.date === expected) {
    const thermo = fields(fields(snapshot.data_readiness)?.thermometer)
    const quality = fields(snapshot.data_quality)
    const degraded = [quality?.missing_faces, quality?.stale_faces].some(value => Array.isArray(value) && value.length > 0)
    if (thermo?.ready === false || degraded) return '已发布 · 输入降级'
    // 就绪度非布尔 = 未标注/待核: 不得与同卡的「温度计就绪 待核」矛盾地说「已发布」
    if (thermo?.ready !== true) return '已发布 · 就绪待核'
    return '已发布'
  }
  if (day.calendar_state === 'non_trading') return '非交易日 · 期望上一交易日快照'
  const row = slots.rows[0]
  if (row?.registration_state === 'disabled' || row?.registration_state === 'excluded') return '任务未启用'
  const observed = Date.parse(slots.observed_at ?? '')
  const scheduled = Date.parse(day.scheduled_at ?? '')
  if (Number.isFinite(observed) && Number.isFinite(scheduled) && observed < scheduled) return '等待当日批次'
  if (row?.run_state === 'failed') return '日批失败 · 未见所查日快照'
  if (row?.run_state === 'skipped') return '日批已跳过 · 未见所查日快照'
  if (row?.run_state === 'succeeded' || row?.run_state === 'degraded') return '日批已结束 · 未见所查日快照'
  if (Number.isFinite(scheduled) && Number.isFinite(observed) && observed >= scheduled) return '等待产物 · 产物截止待核'
  return '所查日尚无可核快照'
}

export function MarketStateRunBar({ date, evidence, readable, snapshot, onOpenCollection }: {
  date: string | null
  evidence: ReturnType<typeof useMarketRunEvidence>
  readable: boolean
  snapshot?: MarketSnapshot
  onOpenCollection?: (date: string) => void
}) {
  const slots = evidence?.slots
  const day = slots?.day_context
  const row = slots?.rows[0]
  const observedDay = slots?.requested_date ?? (isMarketDate(date) ? date : null)
  const thermo = fields(fields(snapshot?.data_readiness)?.thermometer)

  return (
    <Card>
      <CardHeader className="flex-row flex-wrap items-center justify-between gap-2 space-y-0 pb-2">
        <CardTitle className="text-sm">日批运行</CardTitle>
        {onOpenCollection && observedDay && (
          <Button size="sm" variant="outline" data-research-focus="market-collection" onClick={() => onOpenCollection(observedDay)}>定位采集批次</Button>
        )}
      </CardHeader>
      <CardContent className="space-y-2 text-sm">
        <p>{slots ? publicationLabel(slots, snapshot) : evidence?.error ?? (readable ? '采集批次待核' : '采集批次不可用')}</p>
        <dl className="flex flex-wrap gap-x-5 gap-y-1 text-muted-foreground">
          <div className="flex gap-1"><dt>所查业务日</dt><dd>{observedDay ?? '待核'}</dd></div>
          <div className="flex gap-1"><dt>期望快照日</dt><dd>{snapshotText(day?.expected_snapshot_date, '待核')}</dd></div>
          <div className="flex gap-1"><dt>已发布快照日</dt><dd>{snapshot?.date ?? '未见'}</dd></div>
          <div className="flex gap-1"><dt>生成时间</dt><dd>{snapshotTimestamp(snapshot?.generated_at)}</dd></div>
          <div className="flex gap-1"><dt>计划时点</dt><dd>{snapshotTimestamp(day?.scheduled_at)}</dd></div>
          <div className="flex gap-1"><dt>执行</dt><dd>{row?.run_state ? (RUN_LABELS[row.run_state] ?? row.run_state) : '待核'}</dd></div>
          <div className="flex gap-1"><dt>温度计就绪</dt><dd>{snapshotText(thermo?.ready, '待核')}</dd></div>
          <div className="flex gap-1"><dt>温度计输入日</dt><dd>{snapshotText(thermo?.reading_date)}</dd></div>
        </dl>
        {slots?.state && slots.state !== 'ok' && <p className="text-muted-foreground">采集证据状态 {slots.state} · {snapshotText(slots.reason_code, '原因待核')}</p>}
        {row?.reason_code && <p className="text-muted-foreground">批次证据 {row.reason_code}</p>}
      </CardContent>
    </Card>
  )
}
