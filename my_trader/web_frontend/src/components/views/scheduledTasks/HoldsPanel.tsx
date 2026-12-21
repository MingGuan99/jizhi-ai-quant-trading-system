import type { HistoryEvent, HoldsData } from '@/lib/scheduledTasksHoldsApi'
import { fmtBeijing, type TimeValue } from './beijingTime'
import { fmtRemaining } from './holdTime'

const EVENT_LABEL: Record<string, string> = {
  placed: '登记',
  released: '撤销',
  superseded: '被新登记取代',
  expired: '到期失效',
}

function targetOf(item: { scope?: string; task?: string | null }): string {
  return item.scope === 'dispatcher' ? '派发器' : (item.task ?? '—')
}

function historyWho(item: HistoryEvent): string {
  if (item.event === 'released' || item.event === 'superseded') {
    return item.released_by ?? item.web_user ?? item.operator ?? '—'
  }
  return item.web_user ?? item.operator ?? '—'
}

/**
 * `holds` 列表面板：当前有效登记与最近 50 条历史（新 → 旧）。
 * 登记不可读时如实显示，不渲染成「没有登记」。
 */
export function HoldsPanel({ holds, now }: { holds: HoldsData | null; now: TimeValue }) {
  if (holds === null) {
    return <p className="p-3 text-xs text-muted-foreground">人工停用登记尚未加载。</p>
  }
  const active = [...(holds.dispatcher ? [holds.dispatcher] : []), ...holds.tasks]
  return (
    <div className="space-y-3 text-xs" data-testid="holds-panel">
      {!holds.readable ? (
        <p role="alert" className="rounded-md border border-destructive/50 bg-destructive/10 px-3 py-2">
          人工停用登记不可读，下表不代表当前没有登记。
        </p>
      ) : null}
      <section aria-label="当前有效登记">
        <h3 className="mb-1 font-medium">当前有效登记（{holds.readable ? active.length : '未知'}）</h3>
        {holds.readable && active.length === 0 ? (
          <p className="text-muted-foreground">当前没有人工停用登记。</p>
        ) : null}
        {holds.readable && active.length > 0 ? (
          <table className="w-full text-left">
            <thead className="text-muted-foreground">
              <tr>
                <th className="py-1 pr-2 font-normal">对象</th>
                <th className="py-1 pr-2 font-normal">操作人</th>
                <th className="py-1 pr-2 font-normal">原因</th>
                <th className="py-1 pr-2 font-normal">到期（北京时间）</th>
                <th className="py-1 font-normal">剩余</th>
              </tr>
            </thead>
            <tbody>
              {active.map((hold) => (
                <tr key={hold.hold_id} className="border-t">
                  <td className="py-1 pr-2">{targetOf(hold)}</td>
                  <td className="py-1 pr-2">{hold.web_user ?? hold.operator}</td>
                  <td className="py-1 pr-2">{hold.reason}</td>
                  <td className="py-1 pr-2 tabular-nums">{fmtBeijing(hold.expires_at, 'mdhm')}</td>
                  <td className="py-1 tabular-nums">{fmtRemaining(hold.expires_at, now)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        ) : null}
      </section>
      <section aria-label="最近历史">
        <h3 className="mb-1 font-medium">最近历史（最多 50 条）</h3>
        {!holds.history_readable ? (
          <p className="text-muted-foreground">历史记录不可读。</p>
        ) : holds.history.length === 0 ? (
          <p className="text-muted-foreground">暂无历史。</p>
        ) : (
          <ul className="space-y-0.5" data-testid="holds-history">
            {holds.history.map((item, index) => (
              <li key={`${item.at}-${item.hold_id ?? index}-${item.event}`} className="flex gap-2">
                <span className="w-24 shrink-0 tabular-nums text-muted-foreground">
                  {fmtBeijing(item.at, 'mdhm')}
                </span>
                <span className="w-24 shrink-0">{EVENT_LABEL[item.event] ?? item.event}</span>
                <span className="w-28 shrink-0 truncate">{targetOf(item)}</span>
                <span className="w-20 shrink-0 truncate">{historyWho(item)}</span>
                <span className="min-w-0 flex-1 truncate" title={item.reason}>
                  {item.reason ?? ''}
                </span>
              </li>
            ))}
          </ul>
        )}
      </section>
    </div>
  )
}
