import { useEffect, useState } from 'react'
import type { AppView } from '@/components/Sidebar.routes'
import { todayYmdCst } from './poolActions'
import { fetchCatalog } from './poolApi'

export function PoolsWorkspaceMini({ onSwitchView }: { onSwitchView?: (view: AppView) => void }) {
  const [count, setCount] = useState<number | null>(null)
  useEffect(() => {
    let cancelled = false
    void fetchCatalog(todayYmdCst(), 'live_candidate')
      .then((body) => {
        if (cancelled) return
        const high = body.nodes.find((n) => n.pool_id === 'chain.high')
        setCount(high?.exists ? high.count : 0)
      })
      .catch(() => {
        if (!cancelled) setCount(null)
      })
    return () => { cancelled = true }
  }, [])
  return (
    <div className="flex items-center gap-2 border-b px-3 py-1 text-[11px]" data-testid="pools-workspace-mini">
      <span className="text-muted-foreground">高级池 {count == null ? '—' : count} 只</span>
      <button
        type="button"
        className="rounded border px-1.5 py-0.5"
        onClick={() => { onSwitchView?.('pools') }}
      >
        股票池
      </button>
    </div>
  )
}
