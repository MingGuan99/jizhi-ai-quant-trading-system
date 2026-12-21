import { useEffect, useMemo, useState } from 'react'
import { PieChart, Layers as LayersIcon, Database } from 'lucide-react'
import { Card, CardHeader, CardTitle } from '@/components/ui/card'
import { Select } from '@/components/ui/select'
import { Badge } from '@/components/ui/badge'
import { useAppStore } from '@/stores/app'
import { fmtPnl, fmtPct, fmtAmt, getInstrumentName } from '@/lib/format'
import { fetchWithAuth } from '@/lib/auth'
import { cn } from '@/lib/utils'
import { FamaFrenchPanel } from './FamaFrenchPanel'

interface ServerSnapshot {
  snapshot_at_ms: number
  trade_date: string
  total_pnl: number
  realized_pnl: number
  unrealized_pnl: number
  long_pnl: number
  short_pnl: number
  by_strategy: Record<string, { pnl: number; count: number }>
  by_symbol: Record<string, { pnl: number; count: number }>
  by_sector: Record<string, { pnl: number; count: number }>
}

/**
 * PnL 归因 / 分解
 *
 * 把当前账户盈亏按多个维度切片，让基金经理能回答：
 *   "这单日的盈亏，哪部分来自策略 A？哪部分来自创业板敞口？哪部分来自买方？"
 *
 * 维度：
 *   - 按策略
 *   - 按方向（多/空）
 *   - 按板块（沪/深主板/创业/科创）
 *   - 按标的（Top 20）
 *   - 实现 vs 浮动
 */

type Dim = 'strategy' | 'side' | 'sector' | 'symbol' | 'realized'

function inferSector(id: string): string {
  if (id.endsWith('.SH')) {
    if (id.startsWith('60')) return '上交所主板'
    if (id.startsWith('68')) return '科创板'
    return '上交所'
  }
  if (id.endsWith('.SZ')) {
    if (id.startsWith('00')) return '深交所主板'
    if (id.startsWith('30')) return '创业板'
    return '深交所'
  }
  if (id.endsWith('.BJ')) return '北交所'
  return '其他'
}

interface Bucket { key: string; label: string; pnl: number; count: number; weight: number }

function pieColors(n: number): string[] {
  const palette = ['#3b82f6', '#10b981', '#f59e0b', '#ef4444', '#8b5cf6', '#06b6d4', '#ec4899', '#84cc16', '#f97316', '#14b8a6']
  const out: string[] = []
  for (let i = 0; i < n; i++) out.push(palette[i % palette.length])
  return out
}

function describeArc(cx: number, cy: number, r: number, startA: number, endA: number) {
  const start = polarToCartesian(cx, cy, r, endA)
  const end = polarToCartesian(cx, cy, r, startA)
  const largeArc = endA - startA > Math.PI ? 1 : 0
  return `M ${cx} ${cy} L ${start.x} ${start.y} A ${r} ${r} 0 ${largeArc} 0 ${end.x} ${end.y} Z`
}

function polarToCartesian(cx: number, cy: number, r: number, angle: number) {
  return { x: cx + r * Math.cos(angle), y: cy + r * Math.sin(angle) }
}

export function AttributionView() {
  const positions = useAppStore((s) => s.positions)
  const orders = useAppStore((s) => s.orders)
  const strategies = useAppStore((s) => s.strategies)
  const dashboard = useAppStore((s) => s.dashboard)
  const [dim, setDim] = useState<Dim>('symbol')
  const [pnlType, setPnlType] = useState<'total' | 'realized' | 'unrealized'>('total')
  const [serverSnap, setServerSnap] = useState<ServerSnapshot | null>(null)
  const [serverError, setServerError] = useState<string | null>(null)

  useEffect(() => {
    let active = true
    async function load() {
      try {
        const { data, ok } = await fetchWithAuth<{ snapshot: ServerSnapshot | null }>(
          '/api/attribution/current',
        )
        if (!active) return
        if (ok && data?.snapshot) {
          setServerSnap(data.snapshot)
          setServerError(null)
        } else {
          setServerSnap(null)
          setServerError('暂无后端归因快照（Engine 启动 30s 后自动出现）')
        }
      } catch (e) {
        if (active) setServerError(`归因 API 拉取失败: ${e instanceof Error ? e.message : String(e)}`)
      }
    }
    load()
    const id = setInterval(load, 15_000)
    return () => { active = false; clearInterval(id) }
  }, [])

  const buckets = useMemo<Bucket[]>(() => {
    const acc = new Map<string, { label: string; pnl: number; count: number }>()
    const valOf = (p: { unrealized_pnl?: number | null; realized_pnl?: number | null }) => {
      const u = p.unrealized_pnl ?? 0
      const r = p.realized_pnl ?? 0
      if (pnlType === 'realized') return r
      if (pnlType === 'unrealized') return u
      return u + r
    }
    if (dim === 'strategy') {
      for (const s of strategies) {
        const v = s.total_pnl ?? 0
        acc.set(s.strategy_id, { label: s.strategy_name || s.strategy_id, pnl: v, count: s.position_count ?? 0 })
      }
    } else if (dim === 'side') {
      for (const p of positions) {
        const isLong = p.side === 'LONG' || p.side === 'BUY_LONG'
        const k = isLong ? 'LONG' : 'SHORT'
        const cur = acc.get(k) || { label: isLong ? '多头' : '空头', pnl: 0, count: 0 }
        cur.pnl += valOf(p); cur.count++
        acc.set(k, cur)
      }
    } else if (dim === 'sector') {
      for (const p of positions) {
        const sec = inferSector(p.instrument_id)
        const cur = acc.get(sec) || { label: sec, pnl: 0, count: 0 }
        cur.pnl += valOf(p); cur.count++
        acc.set(sec, cur)
      }
    } else if (dim === 'symbol') {
      for (const p of positions) {
        const cur = acc.get(p.instrument_id) || { label: getInstrumentName(p.instrument_id), pnl: 0, count: 0 }
        cur.pnl += valOf(p); cur.count++
        acc.set(p.instrument_id, cur)
      }
    } else {
      // realized vs unrealized
      let r = 0, u = 0, cR = 0, cU = 0
      for (const p of positions) {
        r += p.realized_pnl ?? 0
        u += p.unrealized_pnl ?? 0
        if ((p.realized_pnl ?? 0) !== 0) cR++
        if ((p.unrealized_pnl ?? 0) !== 0) cU++
      }
      acc.set('REALIZED', { label: '已实现', pnl: r, count: cR })
      acc.set('UNREALIZED', { label: '浮动', pnl: u, count: cU })
    }
    const totalAbs = [...acc.values()].reduce((s, v) => s + Math.abs(v.pnl), 0) || 1
    return [...acc.entries()]
      .map(([key, v]) => ({ key, label: v.label, pnl: v.pnl, count: v.count, weight: Math.abs(v.pnl) / totalAbs }))
      .sort((a, b) => Math.abs(b.pnl) - Math.abs(a.pnl))
      .slice(0, dim === 'symbol' ? 20 : 30)
  }, [dim, pnlType, positions, strategies])

  // 注：totalPnl / winCount / loseCount / pieData 由后端 fallback 时的 effective* 替代

  const filledOrders = useMemo(() => orders.filter((o) => o.status === 'FILLED').slice(0, 100), [orders])
  const orderSummary = useMemo(() => {
    let buys = 0, sells = 0
    let buyVol = 0, sellVol = 0
    for (const o of filledOrders) {
      if (o.side === 'BUY') { buys++; buyVol += (o.filled_quantity || 0) * (o.avg_fill_price || 0) }
      else { sells++; sellVol += (o.filled_quantity || 0) * (o.avg_fill_price || 0) }
    }
    return { buys, sells, buyVol, sellVol }
  }, [filledOrders])

  // 后端快照按维度展开成 Bucket（与前端 buckets 同形状）
  const serverBuckets = useMemo<Bucket[] | null>(() => {
    if (!serverSnap) return null
    let raw: Record<string, { pnl: number; count: number }>
    if (dim === 'strategy') raw = serverSnap.by_strategy
    else if (dim === 'symbol') raw = serverSnap.by_symbol
    else if (dim === 'sector') raw = serverSnap.by_sector
    else if (dim === 'side') {
      raw = {
        LONG: { pnl: serverSnap.long_pnl, count: 0 },
        SHORT: { pnl: serverSnap.short_pnl, count: 0 },
      }
    } else {
      raw = {
        REALIZED: { pnl: serverSnap.realized_pnl, count: 0 },
        UNREALIZED: { pnl: serverSnap.unrealized_pnl, count: 0 },
      }
    }
    const totalAbs = Object.values(raw).reduce((s, v) => s + Math.abs(v.pnl), 0) || 1
    const labels: Record<string, string> = { LONG: '多头', SHORT: '空头', REALIZED: '已实现', UNREALIZED: '浮动' }
    return Object.entries(raw)
      .map(([key, v]) => ({
        key,
        label: labels[key] ?? (dim === 'symbol' ? getInstrumentName(key) : key),
        pnl: v.pnl,
        count: v.count,
        weight: Math.abs(v.pnl) / totalAbs,
      }))
      .sort((a, b) => Math.abs(b.pnl) - Math.abs(a.pnl))
      .slice(0, dim === 'symbol' ? 20 : 30)
  }, [serverSnap, dim])

  // 优先用后端 buckets；后端没数据时退回前端启发式
  const effectiveBuckets = serverBuckets && serverBuckets.length > 0 ? serverBuckets : buckets
  const effectivePieData = useMemo(() => {
    const total = effectiveBuckets.reduce((s, b) => s + Math.abs(b.pnl), 0) || 1
    const colors = pieColors(effectiveBuckets.length)
    const start0 = -Math.PI / 2
    // 预先算每段的累积偏移再做 .map,避免在 .map 回调内累加 (React Compiler 把 .map 视作纯函数).
    const offsets: number[] = new Array(effectiveBuckets.length)
    {
      let prefix = 0
      for (let i = 0; i < effectiveBuckets.length; i++) {
        offsets[i] = prefix
        prefix += Math.abs(effectiveBuckets[i].pnl)
      }
    }
    return effectiveBuckets.map((b, i) => {
      const start = start0 + (offsets[i] / total) * Math.PI * 2
      const end = start + (Math.abs(b.pnl) / total) * Math.PI * 2
      return { ...b, start, end, color: colors[i] }
    })
  }, [effectiveBuckets])
  const effectiveTotalPnl = effectiveBuckets.reduce((s, b) => s + b.pnl, 0)
  const effectiveWinCount = effectiveBuckets.filter((b) => b.pnl > 0).length
  const effectiveLoseCount = effectiveBuckets.filter((b) => b.pnl < 0).length

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex flex-wrap items-center gap-3 border-b bg-card px-3 py-1.5">
        <PieChart className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">PnL 归因</span>
        {serverSnap ? (
          <span className="inline-flex items-center gap-1 font-mono text-[10px] text-up">
            <Database className="h-3 w-3" /> 后端实时归因 ·
            更新于 {new Date(serverSnap.snapshot_at_ms).toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })}
          </span>
        ) : (
          <span className="font-mono text-[10px] text-muted-foreground">本地 store 启发式</span>
        )}
        {serverError && <span className="text-[10px] text-amber-500">{serverError}</span>}
        <Select
          value={dim}
          onChange={(e) => setDim(e.target.value as Dim)}
          options={[
            { value: 'symbol', label: '按标的' },
            { value: 'strategy', label: '按策略' },
            { value: 'side', label: '按方向' },
            { value: 'sector', label: '按板块' },
            { value: 'realized', label: '已实现 vs 浮动' },
          ]}
          className="h-7 w-32 text-[11px]"
        />
        <Select
          value={pnlType}
          onChange={(e) => setPnlType(e.target.value as 'total' | 'realized' | 'unrealized')}
          options={[
            { value: 'total', label: '合计盈亏' },
            { value: 'realized', label: '仅已实现' },
            { value: 'unrealized', label: '仅浮动' },
          ]}
          className="h-7 w-28 text-[11px]"
        />
        <span className="ml-auto font-mono text-[10px] text-muted-foreground">
          合计 <b className={cn(effectiveTotalPnl > 0 ? 'text-up' : effectiveTotalPnl < 0 ? 'text-down' : '')}>{fmtPnl(effectiveTotalPnl)}</b>
          {' · '}盈 <b className="text-up">{effectiveWinCount}</b> · 亏 <b className="text-down">{effectiveLoseCount}</b>
          {dashboard?.total_pnl != null && (
            <span> · 账户总 PnL {fmtPnl(dashboard.total_pnl)}</span>
          )}
        </span>
        {/* [Phase 3 PR-G] 嵌入 AskAI — 归因切片交给 AI 解读, 给出对标 + 提升建议 */}
              </div>

      <div className="flex-1 overflow-auto p-4 space-y-4">
        <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
          <Card>
            <CardHeader className="space-y-2 p-3">
              <CardTitle className="flex items-center gap-2 text-xs">
                <LayersIcon className="h-3 w-3" />
                贡献分布
              </CardTitle>
              {effectivePieData.length === 0 ? (
                <div className="flex h-40 items-center justify-center text-[11px] text-muted-foreground">
                  暂无数据
                </div>
              ) : (
                <div className="flex items-start gap-3">
                  <svg width={180} height={180} viewBox="0 0 200 200" role="img" aria-label="贡献分布饼图">
                    <g>
                      {effectivePieData.length === 1 ? (
                        <circle
                          cx={100} cy={100} r={90}
                          fill={effectivePieData[0].color}
                          opacity={effectivePieData[0].pnl >= 0 ? 0.85 : 0.55}
                        />
                      ) : effectivePieData.map((d) => {
                        const angle = d.end - d.start
                        if (angle < 1e-6) return null
                        return (
                          <path
                            key={d.key}
                            d={describeArc(100, 100, 90, d.start, d.end)}
                            fill={d.color}
                            opacity={d.pnl >= 0 ? 0.85 : 0.55}
                            stroke="hsl(var(--background))"
                            strokeWidth={1}
                          />
                        )
                      })}
                      <circle cx={100} cy={100} r={48} fill="hsl(var(--background))" />
                      <text x={100} y={96} textAnchor="middle" className="fill-current" style={{ fontSize: 10 }}>合计</text>
                      <text x={100} y={112} textAnchor="middle" className={cn('fill-current font-mono', effectiveTotalPnl > 0 ? 'text-up' : effectiveTotalPnl < 0 ? 'text-down' : '')} style={{ fontSize: 14, fontWeight: 600 }}>
                        {effectiveTotalPnl >= 0 ? '+' : ''}{Math.abs(effectiveTotalPnl) >= 10000 ? `${(effectiveTotalPnl / 10000).toFixed(1)}万` : effectiveTotalPnl.toFixed(0)}
                      </text>
                    </g>
                  </svg>
                  <div className="flex-1 space-y-1">
                    {effectivePieData.slice(0, 10).map((d) => (
                      <div key={d.key} className="flex items-center gap-2 text-[10px]">
                        <span className="h-2 w-2 rounded-sm" style={{ background: d.color }} />
                        <span className="flex-1 truncate">{d.label}</span>
                        <span className="font-mono">{fmtPct(d.weight * 100)}</span>
                        <span className={cn('w-16 text-right font-mono', d.pnl > 0 ? 'text-up' : d.pnl < 0 ? 'text-down' : '')}>{fmtPnl(d.pnl)}</span>
                      </div>
                    ))}
                  </div>
                </div>
              )}
            </CardHeader>
          </Card>

          <Card>
            <CardHeader className="space-y-2 p-3">
              <CardTitle className="text-xs">逐项明细</CardTitle>
              <table className="w-full text-[10px] tabular-nums">
                <thead>
                  <tr className="text-muted-foreground">
                    <th className="py-1 text-left font-medium">键</th>
                    <th className="py-1 text-right font-medium">PnL</th>
                    <th className="py-1 text-right font-medium">权重</th>
                    <th className="py-1 text-right font-medium">数量</th>
                  </tr>
                </thead>
                <tbody>
                  {effectiveBuckets.map((b) => (
                    <tr key={b.key} className="border-t border-border/30">
                      <td className="py-1">
                        <span className="font-mono">{b.key}</span>
                        {b.label !== b.key && <span className="ml-1 text-muted-foreground">{b.label}</span>}
                      </td>
                      <td className={cn('py-1 text-right font-mono', b.pnl > 0 ? 'text-up' : b.pnl < 0 ? 'text-down' : '')}>
                        {fmtPnl(b.pnl)}
                      </td>
                      <td className="py-1 text-right font-mono">{fmtPct(b.weight * 100)}</td>
                      <td className="py-1 text-right font-mono">{b.count}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </CardHeader>
          </Card>
        </div>

        <Card>
          <CardHeader className="space-y-2 p-3">
            <CardTitle className="text-xs">瀑布图（按 PnL 降序）</CardTitle>
            {/* V6 (2026-08-07): 瀑布图数据源与饼图/明细表对齐为 effectiveBuckets —
                此前直接用本地 buckets, 有后端快照时三个图数据源不一致 */}
            {effectiveBuckets.length === 0 ? (
              <div className="text-[11px] text-muted-foreground">暂无数据</div>
            ) : (
              <div className="space-y-0.5">
                {effectiveBuckets.map((b) => {
                  const max = Math.max(...effectiveBuckets.map((x) => Math.abs(x.pnl)), 1)
                  const w = (Math.abs(b.pnl) / max) * 100
                  return (
                    <div key={b.key} className="flex items-center gap-2 text-[10px]">
                      <span className="w-32 truncate">
                        <span className="font-mono">{b.key}</span>
                        <span className="ml-1 text-muted-foreground">{b.label}</span>
                      </span>
                      <div className="flex flex-1 items-center gap-1">
                        <div className="flex-1 h-3 overflow-hidden rounded bg-muted">
                          <div
                            className={cn('h-full', b.pnl >= 0 ? 'bg-up/70' : 'bg-down/70')}
                            style={{ width: `${w}%` }}
                          />
                        </div>
                        <span className={cn('w-16 text-right font-mono', b.pnl > 0 ? 'text-up' : b.pnl < 0 ? 'text-down' : '')}>
                          {fmtPnl(b.pnl)}
                        </span>
                      </div>
                    </div>
                  )
                })}
              </div>
            )}
          </CardHeader>
        </Card>

        {filledOrders.length > 0 && (
          <Card>
            <CardHeader className="space-y-2 p-3">
              <CardTitle className="text-xs">最近成交订单分解（最多 100 条）</CardTitle>
              <div className="grid grid-cols-2 gap-2 text-[11px] md:grid-cols-4">
                <div className="rounded border bg-muted/30 px-2 py-1.5">
                  <div className="text-[10px] text-muted-foreground">买入笔数</div>
                  <div className="font-mono text-up">{orderSummary.buys}</div>
                </div>
                <div className="rounded border bg-muted/30 px-2 py-1.5">
                  <div className="text-[10px] text-muted-foreground">卖出笔数</div>
                  <div className="font-mono text-down">{orderSummary.sells}</div>
                </div>
                <div className="rounded border bg-muted/30 px-2 py-1.5">
                  <div className="text-[10px] text-muted-foreground">买入金额</div>
                  <div className="font-mono">{fmtAmt(orderSummary.buyVol)}</div>
                </div>
                <div className="rounded border bg-muted/30 px-2 py-1.5">
                  <div className="text-[10px] text-muted-foreground">卖出金额</div>
                  <div className="font-mono">{fmtAmt(orderSummary.sellVol)}</div>
                </div>
              </div>
              <div className="mt-2 flex flex-wrap gap-1">
                {[...new Set(filledOrders.map((o) => o.instrument_id))].slice(0, 12).map((sym) => {
                  const sub = filledOrders.filter((o) => o.instrument_id === sym)
                  const pnl = positions.find((p) => p.instrument_id === sym)?.realized_pnl ?? 0
                  return (
                    <Badge key={sym} variant="secondary" className="font-mono">
                      {sym} ({sub.length}) {pnl !== 0 && (
                        <span className={cn('ml-1', pnl > 0 ? 'text-up' : 'text-down')}>{fmtPnl(pnl)}</span>
                      )}
                    </Badge>
                  )
                })}
              </div>
            </CardHeader>
          </Card>
        )}

        {/* L-17 R8 修复 (2026-07-21): Fama-French 三因子归因 */}
        <FamaFrenchPanel positions={positions} serverSnap={serverSnap} />
      </div>
    </div>
  )
}
