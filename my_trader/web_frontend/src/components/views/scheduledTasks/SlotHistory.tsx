import { useEffect, useState } from 'react'
import { getHistory, type History, type Slot } from '@/lib/scheduledTasksApi'
import { fmtBeijing } from './beijingTime'
import { healthMeta, slotMeta } from './statusLabels'
import { SlotBlock, ToneBadge } from './StatusBadges'

/** 槽位明细：`detail` 是台账原文，后端只对管理员返回，非管理员这里自然为空。 */
export function SlotDetail({ slot, isAdmin }: { slot: Slot; isAdmin: boolean }) {
  return (
    <div className="space-y-0.5 rounded-md border bg-muted/40 p-2 text-xs" data-testid="st-slot-detail">
      <div>
        槽位 <span className="tabular-nums">{fmtBeijing(slot.slot)}</span> · {slotMeta(slot.status).label}
      </div>
      <div className="text-muted-foreground">
        认领 {slot.claimed_at ? fmtBeijing(slot.claimed_at) : '—'} · 结束 {slot.finished_at ? fmtBeijing(slot.finished_at) : '—'}
      </div>
      {isAdmin && slot.detail ? <pre className="max-h-40 overflow-auto whitespace-pre-wrap break-all font-mono text-[11px]">{slot.detail}</pre> : null}
    </div>
  )
}

/** 近 7 个业务日 × 当日槽位的色块；点色块看明细。 */
export function SlotHistory({ task, recent, isAdmin }: { task: string; recent: Slot[]; isAdmin: boolean }) {
  const [history, setHistory] = useState<History | null>(null)
  const [failed, setFailed] = useState(false)
  const [picked, setPicked] = useState<Slot | null>(null)

  useEffect(() => {
    const controller = new AbortController()
    getHistory(task, 7, controller.signal)
      .then(({ ok, data }) => {
        if (controller.signal.aborted) return
        if (ok && data) setHistory(data)
        else setFailed(true)
      })
      .catch(() => {
        if (!controller.signal.aborted) setFailed(true)
      })
    return () => controller.abort()
  }, [task])

  if (failed) return <p className="text-xs text-destructive">历史读取失败，未显示推断内容。</p>
  if (!history) return <p className="text-xs text-muted-foreground">加载中…</p>
  return (
    <div className="space-y-3 text-xs" data-testid="st-history">
      <ul className="space-y-1">
        {history.days.map((day) => (
          <li key={day.day} className="flex items-center gap-2" data-day={day.day}>
            <span className="w-20 shrink-0 tabular-nums text-muted-foreground">{day.day.slice(5)}</span>
            <span className="w-16 shrink-0">
              <ToneBadge meta={healthMeta(day.health)} />
            </span>
            <span className="flex min-w-0 flex-wrap gap-0.5">
              {!day.readable ? (
                <span className="text-muted-foreground">台账不可读</span>
              ) : day.slots.length === 0 ? (
                <span className="text-muted-foreground">无槽位</span>
              ) : (
                day.slots.map((slot) => (
                  <SlotBlock
                    key={slot.slot}
                    slot={slot.slot}
                    status={slot.status}
                    selected={picked?.slot === slot.slot}
                    onClick={() => setPicked(slot)}
                  />
                ))
              )}
            </span>
          </li>
        ))}
      </ul>
      {picked ? <SlotDetail slot={picked} isAdmin={isAdmin} /> : null}
      <div>
        <h4 className="mb-1 font-medium">最近 10 个槽位</h4>
        {recent.length === 0 ? (
          <p className="text-muted-foreground">没有已派发的槽位记录。</p>
        ) : (
          <table className="w-full border-collapse text-left">
            <tbody>
              {recent.map((slot) => (
                <tr key={slot.slot} className="border-b border-border/50">
                  <td className="py-1 pr-3 tabular-nums">{fmtBeijing(slot.slot, 'datetime')}</td>
                  <td className="py-1 pr-3">{slotMeta(slot.status).label}</td>
                  <td className="py-1 tabular-nums text-muted-foreground">
                    {slot.finished_at ? fmtBeijing(slot.finished_at, 'hm') : '—'}
                  </td>
                  <td className="py-1 text-right">
                    <button type="button" className="text-primary hover:underline" onClick={() => setPicked(slot)}>
                      明细
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </div>
  )
}
