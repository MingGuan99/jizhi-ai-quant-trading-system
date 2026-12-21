/**
 * 退潮分歧日逐分钟回放账本面板 (只读展示)
 *
 * 数据源: GET /api/ebb/minute-loop (data/intel/ebb/minute_loop_YYYYMMDD.json
 * 落盘产物, 与 NT 引擎账户无关的内存纸面账本 SIM-EBB-MIN-001)。
 * 挂载于持仓页顶部, 折叠展示: 汇总统计 + 持仓表 + 逐笔成交明细。
 */
import { useEffect, useMemo, useState } from 'react'
import { ChevronDown, ChevronRight, History } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { authHeaders, apiUrl, handleAuthError } from '@/lib/auth'
import { cn } from '@/lib/utils'
import { getInstrumentName } from '@/lib/format'
import { EmptyState } from '@/components/ui/empty-state'

interface FillRow {
  minute: string
  code: string
  strategy: string
  side: string
  shares: number
  price: number
  cost: number
  status: string
  t1_sellable?: string
}

interface MinuteBlock {
  minute: string
  primary_n: number
  mid_n: number
  admitted: string[]
  fills: FillRow[]
  filter_mode?: string
}

interface FinalState {
  cash_remaining: number
  total_cost: number
  fills_n: number
  positions: Record<string, Record<string, number>>
}

interface MinuteLoopResp {
  available: boolean
  date?: string
  account?: string
  final?: FinalState
  minutes?: MinuteBlock[]
  note?: string
}

const STRATEGY_LABEL: Record<string, string> = {
  tick_momentum: 'tick动量',
  orb_breakout: 'ORB突破',
  limit_up_chaser: '涨停追逐',
}

function fmtMoney(n: number | null | undefined): string {
  if (n == null || !Number.isFinite(n)) return '--'
  return n.toLocaleString('zh-CN', { maximumFractionDigits: 0 })
}

export function EbbMinuteLoopPanel() {
  const [open, setOpen] = useState(false)
  const [data, setData] = useState<MinuteLoopResp | null>(null)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    let cancelled = false
    void (async () => {
      try {
        const res = await fetch(apiUrl('/api/ebb/minute-loop'), {
          headers: await authHeaders(),
        })
        if (await handleAuthError(res)) return
        if (!res.ok) throw new Error(`HTTP ${res.status}`)
        const payload = (await res.json()) as MinuteLoopResp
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

  const fills = useMemo(() => {
    const out: (FillRow & { minuteBlock: string })[] = []
    for (const m of data?.minutes ?? []) {
      for (const f of m.fills ?? []) {
        if (f.status === 'filled') out.push({ ...f, minuteBlock: m.minute })
      }
    }
    return out
  }, [data])

  const holdings = useMemo(() => {
    const map = new Map<string, { shares: number; cost: number; buys: number }>()
    for (const f of fills) {
      const cur = map.get(f.code) ?? { shares: 0, cost: 0, buys: 0 }
      cur.shares += f.shares ?? 0
      cur.cost += f.cost ?? 0
      cur.buys += 1
      map.set(f.code, cur)
    }
    return [...map.entries()].sort((a, b) => b[1].cost - a[1].cost)
  }, [fills])

  if (!data || !data.available) {
    if (error) return null // 接口不可用时静默隐藏, 不打扰主视图
    return (
      <Card className="mb-3">
        <CardContent className="pt-4">
          <EmptyState
            title="暂无退潮分歧日逐分钟回放数据"
            description="工作日 09:36 回放任务或手工 python -m intel.ebb.minute_loop 落盘后展示"
          />
        </CardContent>
      </Card>
    )
  }

  const fin = data.final
  return (
    <Card className="mb-3">
      <CardHeader className="py-2.5">
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-2">
            <History className="h-4 w-4 text-muted-foreground" />
            <CardTitle className="text-sm">退潮分歧日逐分钟回放账本</CardTitle>
            <span className="text-xs text-muted-foreground">
              {data.date} · {data.account}
            </span>
          </div>
          <Button variant="ghost" size="sm" onClick={() => setOpen(!open)}>
            {open ? <ChevronDown className="h-4 w-4" /> : <ChevronRight className="h-4 w-4" />}
            {open ? '收起' : '展开'}
          </Button>
        </div>
        {fin && (
          <div className="mt-1.5 flex flex-wrap gap-x-5 gap-y-1 text-xs text-muted-foreground">
            <span>
              成交 <b className="text-foreground">{fin.fills_n}</b> 笔
            </span>
            <span>
              总成本 <b className="text-foreground">{fmtMoney(fin.total_cost)}</b>
            </span>
            <span>
              剩余现金 <b className="text-foreground">{fmtMoney(fin.cash_remaining)}</b>
            </span>
            <span>
              持仓标的 <b className="text-foreground">{Object.keys(fin.positions ?? {}).length}</b> 只
            </span>
          </div>
        )}
      </CardHeader>
      {open && (
        <CardContent className="pt-0">
          <div className="text-xs font-medium text-muted-foreground mb-1.5">
            持仓（成本口径, 每笔 1000 股 · T+1 次日可卖）
          </div>
          <div className="overflow-x-auto rounded-md border">
            <table className="w-full text-xs">
              <thead>
                <tr className="border-b bg-muted/40 text-left text-muted-foreground">
                  <th className="px-2 py-1.5 font-medium">代码</th>
                  <th className="px-2 py-1.5 font-medium">名称</th>
                  <th className="px-2 py-1.5 text-right font-medium">笔数</th>
                  <th className="px-2 py-1.5 text-right font-medium">股数</th>
                  <th className="px-2 py-1.5 text-right font-medium">成本(元)</th>
                  <th className="px-2 py-1.5 text-right font-medium">均价(元)</th>
                </tr>
              </thead>
              <tbody>
                {holdings.map(([code, h]) => (
                  <tr key={code} className="border-b last:border-0 hover:bg-muted/30">
                    <td className="px-2 py-1 font-mono">{code}</td>
                    <td className="px-2 py-1">{getInstrumentName(code)}</td>
                    <td className="px-2 py-1 text-right">{h.buys}</td>
                    <td className="px-2 py-1 text-right">{h.shares.toLocaleString()}</td>
                    <td className="px-2 py-1 text-right font-mono">{fmtMoney(h.cost)}</td>
                    <td className="px-2 py-1 text-right font-mono">
                      {(h.cost / Math.max(h.shares, 1)).toFixed(2)}
                    </td>
                  </tr>
                ))}
                {holdings.length === 0 && (
                  <tr>
                    <td colSpan={6} className="px-2 py-3 text-center text-muted-foreground">
                      无持仓（空池合法）
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
          <div className="text-xs font-medium text-muted-foreground mb-1.5 mt-3">
            逐笔成交明细（{fills.length} 笔）
          </div>
          <div className="max-h-64 overflow-y-auto rounded-md border">
            <table className="w-full text-xs">
              <thead className="sticky top-0 bg-background">
                <tr className="border-b text-left text-muted-foreground">
                  <th className="px-2 py-1.5 font-medium">分钟</th>
                  <th className="px-2 py-1.5 font-medium">代码</th>
                  <th className="px-2 py-1.5 font-medium">策略</th>
                  <th className="px-2 py-1.5 text-right font-medium">股数</th>
                  <th className="px-2 py-1.5 text-right font-medium">价格</th>
                  <th className="px-2 py-1.5 text-right font-medium">金额(元)</th>
                </tr>
              </thead>
              <tbody>
                {fills.map((f, i) => (
                  <tr key={`${f.minuteBlock}-${f.code}-${f.strategy}-${i}`} className="border-b last:border-0 hover:bg-muted/30">
                    <td className="px-2 py-1 font-mono">
                      {f.minuteBlock.slice(0, 2)}:{f.minuteBlock.slice(2)}
                    </td>
                    <td className="px-2 py-1 font-mono">{f.code}</td>
                    <td className="px-2 py-1">{STRATEGY_LABEL[f.strategy] ?? f.strategy}</td>
                    <td className="px-2 py-1 text-right">{f.shares.toLocaleString()}</td>
                    <td className="px-2 py-1 text-right font-mono">{Number(f.price).toFixed(2)}</td>
                    <td className="px-2 py-1 text-right font-mono">{fmtMoney(f.cost)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className={cn('mt-2 text-[11px] text-muted-foreground')}>
            回放口径: 三策略信号用 xtquant 本地 1m 分钟线近似; 纸面撮合, 与真实/引擎账户相互独立。
          </div>
        </CardContent>
      )}
    </Card>
  )
}
