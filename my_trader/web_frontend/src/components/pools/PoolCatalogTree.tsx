import { cn } from '@/lib/utils'
import type { Lane, PoolNode } from './poolTypes'

// RD-03：后端 SLA 对不可用/降级/无法判定的产物不再投影成「准时」，这些态同样需提醒。
const SLA_ALERT_STATES = new Set(['迟到', '缺失', '不可用', '降级', '不可判定', '研究陈旧', '逾期'])

function slaTone(state: string): string {
  return SLA_ALERT_STATES.has(state) ? 'text-amber-700' : 'text-muted-foreground'
}

export function PoolCatalogTree({
  nodes,
  selectedId,
  onSelect,
  lane,
}: {
  nodes: PoolNode[]
  selectedId: string
  onSelect: (id: string) => void
  lane: Lane
}) {
  const families = new Map<string, PoolNode[]>()
  for (const n of nodes) {
    const arr = families.get(n.family) ?? []
    arr.push(n)
    families.set(n.family, arr)
  }
  const order = lane === 'live_candidate'
    ? ['chain', 'watchlist']
    : lane === 'sim'
      ? ['paper', 'mc', 'ebb']
      : [lane]

  return (
    <div className="space-y-3 p-2">
      {order.map((fam) => {
        const items = families.get(fam)
        if (!items?.length) return null
        const sorted = fam === 'chain'
          ? [...items].sort((a, b) => (a.pool_id === 'chain.deployed' ? -1 : b.pool_id === 'chain.deployed' ? 1 : 0))
          // 冰川：初筛（bc.scan）固定在前，观察池（bc.watch）紧随其后（SPEC 20261130 §11.1）
          : fam === 'bc'
            ? [...items].sort((a, b) => (a.pool_id === 'bc.scan' ? -1 : b.pool_id === 'bc.scan' ? 1 : 0))
            : items
        return (
          <div key={fam}>
            <div className="mb-1 px-1 text-[10px] uppercase tracking-wide text-muted-foreground">
              {fam === 'chain' ? '情报主链' : fam === 'paper' ? 'Paper' : fam === 'mc' ? '动能确认' : fam === 'ebb' ? '退潮' : fam === 'watchlist' ? '看盘' : fam === 'lt' ? '长线' : fam === 'mt' ? '中线' : fam === 'ms' ? '中短线' : fam === 'st' ? '短线' : fam === 'bc' ? '冰川' : '研究'}
            </div>
            {fam === 'watchlist' ? (
              <p className="mb-1 px-1 text-[10px] text-muted-foreground">
                {items[0]?.engine_watched_note || '引擎订阅为运行期缓存，不在此展示'}
              </p>
            ) : null}
            <ul className="space-y-0.5">
              {sorted.map((n) => (
                <li key={n.pool_id}>
                  <button
                    type="button"
                    onClick={() => onSelect(n.pool_id)}
                    className={cn(
                      'flex w-full items-center justify-between rounded px-2 py-1 text-left text-xs',
                      selectedId === n.pool_id ? 'bg-primary/10 text-foreground' : 'hover:bg-muted/60',
                    )}
                  >
                    <span className="truncate">
                      {n.label}
                      {n.version_label ? <span className="ml-1 text-[10px] text-muted-foreground">{n.version_label}</span> : null}
                      {n.review_pending ? <span className="ml-1 text-[10px] text-amber-700">待复核</span> : null}
                      {n.d1_pending ? <span className="ml-1 text-[10px] text-amber-700">待 Worker 接入</span> : null}
                      {n.degraded ? <span className="ml-1 text-[10px] text-amber-700">降级</span> : null}
                      {n.note === 'bc_research_stale' ? <span className="ml-1 rounded border border-destructive/40 bg-destructive/10 px-1 text-[10px] text-destructive">研究批陈旧</span> : null}
                      {n.carried_from && n.sla_state === '逾期' ? <span className="ml-1 rounded border border-destructive/40 bg-destructive/10 px-1 text-[10px] text-destructive">逾期·沿用 {n.carried_from.slice(5)}</span> : null}
                      {/* bc 熔断角标 (SPEC 20260912 §7.1): 后端按 bc_primary 载荷 env.fusing_state
                          非 normal 打 bc_fusing_degraded 标记 (pools_ui.BC_FUSING_NOTE) */}
                      {n.note === 'bc_fusing_degraded' ? <span className="ml-1 text-[10px] text-destructive">熔断</span> : null}
                      {n.source_family ? <span className="ml-1 text-[10px] text-muted-foreground">←{n.source_family}</span> : null}
                    </span>
                    <span className={cn('ml-2 shrink-0 tabular-nums', slaTone(n.sla_state))}>
                      {n.exists ? n.count : '—'} · {n.sla_state}
                      {n.content_hash ? ` · ${n.content_hash.slice(0, 8)}` : ''}
                    </span>
                  </button>
                </li>
              ))}
            </ul>
          </div>
        )
      })}
    </div>
  )
}
