/**
 * ebb 盘中池 vs 三级高级池对比面板 (只读)
 *
 * 数据源: GET /api/ebb/compare (data/intel/ebb/compare_YYYYMMDD.json)
 */
import { useEffect, useState } from 'react'
import { Scale } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { authHeaders, apiUrl, handleAuthError } from '@/lib/auth'
import { EmptyState } from '@/components/ui/empty-state'
import { fmtPct, winnerLabel } from './EbbComparePanel.helpers'

export interface EbbCompareVerdict {
  selection_winner?: string
  account_winner?: string
  overall?: string
  overall_basis?: string
}

export interface EbbComparePool {
  name?: string
  admitted_n?: number
  equal_weight_pct?: number | null
}

export interface EbbCompareResp {
  available: boolean
  date?: string
  day_mode?: string
  verdict?: EbbCompareVerdict
  pools?: { ebb?: EbbComparePool; high_pool?: EbbComparePool }
  overlap?: { n?: number }
  note?: string
}

export function EbbComparePanel() {
  const [data, setData] = useState<EbbCompareResp | null>(null)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    let cancelled = false
    void (async () => {
      try {
        const res = await fetch(apiUrl('/api/ebb/compare'), {
          headers: await authHeaders(),
        })
        if (await handleAuthError(res)) return
        if (!res.ok) throw new Error(`HTTP ${res.status}`)
        const payload = (await res.json()) as EbbCompareResp
        if (cancelled) return
        setData(payload)
        setError(null)
      } catch (e) {
        if (cancelled) return
        setError(e instanceof Error ? e.message : String(e))
        setData(null)
      }
    })()
    return () => {
      cancelled = true
    }
  }, [])

  if (!data || !data.available) {
    if (error) return null
    return (
      <Card className="mb-3">
        <CardContent className="pt-4">
          <EmptyState
            title="暂无盘中对比数据"
            description="09:35 管线与 15:05 对账后自动对比 ebb 动量池与三级高级池"
          />
        </CardContent>
      </Card>
    )
  }

  const ebb = data.pools?.ebb
  const high = data.pools?.high_pool
  const ver = data.verdict
  return (
    <Card className="mb-3">
      <CardHeader className="py-2.5">
        <div className="flex items-center gap-2">
          <Scale className="h-4 w-4 text-muted-foreground" />
          <CardTitle className="text-sm">盘中对比 · ebb vs 三级池</CardTitle>
          <span className="text-xs text-muted-foreground">
            {data.date} · {data.day_mode === 'ebb_divergence' ? '退潮分歧日' : '日常观察'}
          </span>
        </div>
        <div className="mt-1.5 flex flex-wrap gap-x-5 gap-y-1 text-xs text-muted-foreground">
          <span>
            ebb {ebb?.admitted_n ?? 0} 只 · 等权 {fmtPct(ebb?.equal_weight_pct)}
          </span>
          <span>
            高级池 {high?.admitted_n ?? 0} 只 · 等权 {fmtPct(high?.equal_weight_pct)}
          </span>
          <span>
            重叠 <b className="text-foreground">{data.overlap?.n ?? 0}</b>
          </span>
          <span>
            综合胜者 <b className="text-foreground">{winnerLabel(ver?.overall)}</b>
          </span>
        </div>
      </CardHeader>
    </Card>
  )
}
