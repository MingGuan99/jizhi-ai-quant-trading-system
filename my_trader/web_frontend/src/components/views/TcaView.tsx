import { useEffect, useMemo, useState } from 'react'
import { Activity, TrendingDown, Target, Gauge, Database } from 'lucide-react'
import { Card, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { useAppStore } from '@/stores/app'
import { fmtAmt, fmtPct, getInstrumentName } from '@/lib/format'
import { fetchWithAuth } from '@/lib/auth'
import { cn } from '@/lib/utils'

interface TcaRecord {
  order_id: string
  symbol: string
  side: 'BUY' | 'SELL'
  filled_qty: number
  avg_fill_price: number
  decision_price: number | null
  vwap_in_window: number | null
  is_bps: number | null
  vwap_slippage_bps: number | null
  effective_spread_bps: number | null
  commission: number | null
  notional: number | null
  finished_at_ms: number
}

interface TcaSummary {
  count: number
  filled_qty?: number
  notional?: number
  commission?: number
  is_bps?: number
  vwap_slippage_bps?: number
  effective_spread_bps?: number
}

/**
 * TCA — 交易成本分析（Transaction Cost Analysis）
 *
 * 指标：
 *  - Implementation Shortfall：(决策价 - 实际成交均价) / 决策价
 *    简化：决策价取订单首条事件价（暂用 avg_fill_price 作 proxy；后端 wire 加 decision_price 后切换）。
 *  - VWAP Slippage：(成交均价 - 当日 VWAP) / VWAP
 *    需要后端逐笔；这里用 quote.turnover/volume 推算近似 VWAP。
 *  - Effective Spread：|fill_price - mid| × 2 / mid
 *    取最新 quote 的 mid（(bid+ask)/2）。
 *  - 拒单率 / 成交率 / 平均滑点
 *  - 按标的分布（top 10）
 */
export function TcaView() {
  const orders = useAppStore((s) => s.orders)
  const quotes = useAppStore((s) => s.quotes)
  const [serverRecords, setServerRecords] = useState<TcaRecord[]>([])
  const [serverSummary, setServerSummary] = useState<TcaSummary | null>(null)
  const [serverError, setServerError] = useState<string | null>(null)

  useEffect(() => {
    let active = true
    // XFU-122 (2026-08-19, S-cand-8): 轮询请求序号 —— 弱网下慢的旧响应晚于新响应
    // 到达时会回写旧数据（records/summary 回退）；序号守卫丢弃被顶替的旧响应
    let seq = 0
    async function load() {
      const mySeq = ++seq
      try {
        const { data, ok } = await fetchWithAuth<{ records: TcaRecord[]; summary: TcaSummary }>(
          '/api/tca/recent?limit=200',
        )
        if (!active || mySeq !== seq) return
        if (ok && data) {
          setServerRecords(data.records ?? [])
          setServerSummary(data.summary ?? null)
          setServerError(null)
        } else {
          setServerError('TCA 后端数据不可用，下方为基于本地 store 的近似计算')
        }
      } catch (e) {
        if (active && mySeq === seq) setServerError(`TCA 拉取失败: ${e instanceof Error ? e.message : String(e)}`)
      }
    }
    load()
    const id = setInterval(load, 10_000)
    return () => { active = false; clearInterval(id) }
  }, [])

  const stats = useMemo(() => {
    const filled = orders.filter((o) => o.status === 'FILLED' || o.status === 'PARTIALLY_FILLED')
    const rejected = orders.filter((o) => o.status === 'REJECTED').length
    let totalImpactBps = 0
    let totalSlippageAbs = 0
    let totalNotional = 0
    let totalCommission = 0
    let totalSpreadBps = 0
    let countWithVWAP = 0
    let countWithMid = 0
    const bySymbol = new Map<string, { name: string; notional: number; impactBps: number; count: number }>()

    for (const o of filled) {
      const q = quotes.get(o.instrument_id)
      const fillPx = o.avg_fill_price
      const qty = o.filled_quantity
      if (fillPx == null || !Number.isFinite(fillPx) || fillPx <= 0 || !Number.isFinite(qty) || qty <= 0) continue
      const notional = fillPx * qty
      totalNotional += notional
      totalCommission += o.commission ?? 0
      totalSlippageAbs += o.slippage ?? 0

      // Implementation Shortfall vs VWAP（quote 的近似 VWAP = turnover / volume）
      const turnover = q?.turnover ?? null
      const volume = q?.volume ?? null
      if (q && turnover != null && volume != null && Number.isFinite(turnover) && Number.isFinite(volume) && volume > 0) {
        const vwap = turnover / volume
        if (vwap > 0) {
          const sign = o.side === 'BUY' ? 1 : -1
          const impactBps = ((fillPx - vwap) / vwap) * 10_000 * sign
          totalImpactBps += impactBps * notional
          countWithVWAP++
          const cur = bySymbol.get(o.instrument_id) ?? { name: getInstrumentName(o.instrument_id), notional: 0, impactBps: 0, count: 0 }
          cur.notional += notional
          cur.impactBps += impactBps * notional
          cur.count += 1
          bySymbol.set(o.instrument_id, cur)
        }
      }

      // Effective spread vs mid
      const bid = q?.bid_price ?? 0
      const ask = q?.ask_price ?? 0
      if (q && bid > 0 && ask > 0) {
        const mid = (bid + ask) / 2
        if (mid > 0) {
          totalSpreadBps += (Math.abs(fillPx - mid) * 2 / mid) * 10_000
          countWithMid++
        }
      }
    }

    return {
      filled: filled.length,
      rejected,
      total: orders.length,
      avgImpactBps: totalNotional > 0 ? totalImpactBps / totalNotional : 0,
      avgSpreadBps: countWithMid > 0 ? totalSpreadBps / countWithMid : 0,
      totalNotional,
      totalCommission,
      totalSlippageAbs,
      bySymbol: [...bySymbol.entries()]
        .map(([id, v]) => ({ id, name: v.name, notional: v.notional, avgImpactBps: v.notional > 0 ? v.impactBps / v.notional : 0, count: v.count }))
        .sort((a, b) => b.notional - a.notional)
        .slice(0, 10),
      coverageVWAP: filled.length > 0 ? countWithVWAP / filled.length : 0,
      fillRate: orders.length > 0 ? filled.length / orders.length : 0,
      rejectRate: orders.length > 0 ? rejected / orders.length : 0,
    }
  }, [orders, quotes])

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <Activity className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">交易成本分析 (TCA)</span>
        {serverSummary && serverSummary.count > 0 ? (
          <span className="ml-1 inline-flex items-center gap-1 font-mono text-[10px] text-up">
            <Database className="h-3 w-3" /> 后端实时计算 · {serverSummary.count} 笔
          </span>
        ) : (
          <span className="ml-1 font-mono text-[10px] text-muted-foreground">本地 store 近似 · {stats.filled} 笔成交</span>
        )}
        {serverError && <span className="ml-2 text-[10px] text-amber-500">{serverError}</span>}
        {/* [Phase 3 PR-G] 嵌入 AskAI — TCA 摘要交给 AI 解读, 给出执行质量改进建议 */}
              </div>

      {serverSummary && serverSummary.count > 0 && (
        <div className="border-b bg-card/60 px-3 py-2 text-[11px]">
          <div className="grid grid-cols-2 gap-x-4 gap-y-1 md:grid-cols-4 lg:grid-cols-6">
            <div className="flex justify-between"><span className="text-muted-foreground">完成笔数</span><span className="font-mono tabular-nums">{serverSummary.count}</span></div>
            <div className="flex justify-between"><span className="text-muted-foreground">成交金额</span><span className="font-mono tabular-nums">{fmtAmt(serverSummary.notional ?? 0)}</span></div>
            <div className="flex justify-between"><span className="text-muted-foreground">总佣金</span><span className="font-mono tabular-nums">{fmtAmt(serverSummary.commission ?? 0)}</span></div>
            <div className="flex justify-between">
              <span className="text-muted-foreground">IS（加权）</span>
              <span className={cn('font-mono tabular-nums', (serverSummary.is_bps ?? 0) > 0 ? 'text-down' : (serverSummary.is_bps ?? 0) < 0 ? 'text-up' : '')}>
                {(serverSummary.is_bps ?? 0).toFixed(1)} bps
              </span>
            </div>
            <div className="flex justify-between">
              <span className="text-muted-foreground">VWAP slip</span>
              <span className={cn('font-mono tabular-nums', (serverSummary.vwap_slippage_bps ?? 0) > 0 ? 'text-down' : (serverSummary.vwap_slippage_bps ?? 0) < 0 ? 'text-up' : '')}>
                {(serverSummary.vwap_slippage_bps ?? 0).toFixed(1)} bps
              </span>
            </div>
            <div className="flex justify-between"><span className="text-muted-foreground">有效价差</span><span className="font-mono tabular-nums">{(serverSummary.effective_spread_bps ?? 0).toFixed(1)} bps</span></div>
          </div>
          {serverRecords.length > 0 && (
            <details className="mt-2">
              <summary className="cursor-pointer text-[10px] text-muted-foreground hover:text-foreground">
                展开最近 {serverRecords.length} 笔订单 TCA 明细
              </summary>
              <div className="mt-1 max-h-60 overflow-auto">
                <table className="w-full text-[10px] tabular-nums">
                  <thead className="sticky top-0 bg-card text-muted-foreground">
                    <tr className="border-b">
                      <th className="py-1 text-left font-medium">完成时间</th>
                      <th className="py-1 text-left font-medium">代码 / 方向</th>
                      <th className="py-1 text-right font-medium">数量</th>
                      <th className="py-1 text-right font-medium">成交均价</th>
                      <th className="py-1 text-right font-medium">决策价</th>
                      <th className="py-1 text-right font-medium">VWAP</th>
                      <th className="py-1 text-right font-medium">IS</th>
                      <th className="py-1 text-right font-medium">VWAP slip</th>
                    </tr>
                  </thead>
                  <tbody>
                    {serverRecords.slice(0, 50).map((r) => {
                      const isCls = r.is_bps == null ? '' : r.is_bps > 0 ? 'text-down' : r.is_bps < 0 ? 'text-up' : ''
                      const vwapCls = r.vwap_slippage_bps == null ? '' : r.vwap_slippage_bps > 0 ? 'text-down' : r.vwap_slippage_bps < 0 ? 'text-up' : ''
                      const finishedAt = new Date(r.finished_at_ms).toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
                      return (
                        <tr key={r.order_id} className="border-b border-border/20">
                          <td className="py-0.5 font-mono">{finishedAt}</td>
                          <td className="py-0.5 font-mono">
                            {r.symbol} <span className={r.side === 'BUY' ? 'text-up' : 'text-down'}>{r.side}</span>
                          </td>
                          <td className="py-0.5 text-right font-mono">{r.filled_qty}</td>
                          <td className="py-0.5 text-right font-mono">{r.avg_fill_price.toFixed(4)}</td>
                          <td className="py-0.5 text-right font-mono text-muted-foreground">{r.decision_price?.toFixed(4) ?? '—'}</td>
                          <td className="py-0.5 text-right font-mono text-muted-foreground">{r.vwap_in_window?.toFixed(4) ?? '—'}</td>
                          <td className={cn('py-0.5 text-right font-mono', isCls)}>{r.is_bps != null ? `${r.is_bps.toFixed(1)}` : '—'}</td>
                          <td className={cn('py-0.5 text-right font-mono', vwapCls)}>{r.vwap_slippage_bps != null ? `${r.vwap_slippage_bps.toFixed(1)}` : '—'}</td>
                        </tr>
                      )
                    })}
                  </tbody>
                </table>
              </div>
            </details>
          )}
        </div>
      )}

      <div className="flex-1 space-y-4 overflow-auto p-4">
        <div className="grid grid-cols-2 gap-3 md:grid-cols-3 lg:grid-cols-6">
          {[
            { label: '成交金额', value: fmtAmt(stats.totalNotional), icon: TrendingDown, cls: '' },
            { label: '总佣金', value: fmtAmt(stats.totalCommission), icon: Gauge, cls: '' },
            { label: '总滑点', value: fmtAmt(stats.totalSlippageAbs), icon: TrendingDown, cls: 'text-amber-500' },
            { label: 'IS vs VWAP', value: `${stats.avgImpactBps.toFixed(1)} bps`, icon: Target, cls: stats.avgImpactBps > 5 ? 'text-down' : stats.avgImpactBps < -5 ? 'text-up' : '' },
            { label: '有效价差', value: `${stats.avgSpreadBps.toFixed(1)} bps`, icon: Activity, cls: '' },
            { label: '拒单率', value: fmtPct(stats.rejectRate * 100), icon: TrendingDown, cls: stats.rejectRate > 0.05 ? 'text-down' : '' },
          ].map((c) => {
            const Icon = c.icon
            return (
              <Card key={c.label}>
                <CardHeader className="space-y-1 p-2.5">
                  <div className="flex items-center justify-between">
                    <CardDescription className="text-[10px]">{c.label}</CardDescription>
                    <Icon className="h-3 w-3 text-muted-foreground" />
                  </div>
                  <CardTitle className={cn('font-mono text-lg tabular-nums', c.cls)}>{c.value}</CardTitle>
                </CardHeader>
              </Card>
            )
          })}
        </div>

        <Card>
          <CardHeader className="space-y-2 p-3">
            <CardTitle className="text-xs">按标的分布（成交金额 Top 10）</CardTitle>
            {stats.bySymbol.length === 0 ? (
              <div className="text-[11px] text-muted-foreground">暂无成交数据</div>
            ) : (
              <table className="w-full text-[11px] tabular-nums">
                <thead className="text-muted-foreground">
                  <tr className="border-b">
                    <th className="py-1 text-left font-medium">代码</th>
                    <th className="py-1 text-right font-medium">成交金额</th>
                    <th className="py-1 text-right font-medium">笔数</th>
                    <th className="py-1 text-right font-medium">IS vs VWAP</th>
                    <th className="py-1 font-medium">分布</th>
                  </tr>
                </thead>
                <tbody>
                  {stats.bySymbol.map((s) => {
                    const cls = s.avgImpactBps > 0 ? 'text-down' : s.avgImpactBps < 0 ? 'text-up' : ''
                    const total = stats.bySymbol[0]?.notional || 1
                    const pct = (s.notional / total) * 100
                    return (
                      <tr key={s.id} className="border-b border-border/20">
                        <td className="py-1 font-mono">
                          {s.id} <span className="text-muted-foreground">{s.name}</span>
                        </td>
                        <td className="py-1 text-right font-mono">{fmtAmt(s.notional)}</td>
                        <td className="py-1 text-right font-mono">{s.count}</td>
                        <td className={cn('py-1 text-right font-mono', cls)}>{s.avgImpactBps.toFixed(1)} bps</td>
                        <td className="py-1">
                          <div className="h-1.5 overflow-hidden rounded-full bg-muted">
                            <div className="h-full bg-primary" style={{ width: `${Math.min(100, pct)}%` }} />
                          </div>
                        </td>
                      </tr>
                    )
                  })}
                </tbody>
              </table>
            )}
          </CardHeader>
        </Card>

        <Card>
          <CardHeader className="space-y-2 p-3">
            <CardTitle className="text-xs">质量摘要</CardTitle>
            <div className="grid grid-cols-2 gap-x-4 gap-y-1 text-[11px] md:grid-cols-3">
              <div className="flex justify-between"><span className="text-muted-foreground">VWAP 覆盖率</span><span className="font-mono">{fmtPct(stats.coverageVWAP * 100)}</span></div>
              <div className="flex justify-between"><span className="text-muted-foreground">成交率</span><span className="font-mono">{fmtPct(stats.fillRate * 100)}</span></div>
              <div className="flex justify-between"><span className="text-muted-foreground">总订单数</span><span className="font-mono">{stats.total}</span></div>
              <div className="flex justify-between"><span className="text-muted-foreground">已成交</span><span className="font-mono">{stats.filled}</span></div>
              <div className="flex justify-between"><span className="text-muted-foreground">已拒单</span><span className="font-mono text-down">{stats.rejected}</span></div>
              <div className="flex justify-between"><span className="text-muted-foreground">平均滑点 / 笔</span><span className="font-mono">{stats.filled > 0 ? fmtAmt(stats.totalSlippageAbs / stats.filled) : '—'}</span></div>
            </div>
            <p className="text-[10px] text-muted-foreground">
              IS vs VWAP 用 quote.turnover/volume 近似当日 VWAP；接入逐笔成交后会更精确。
              <br />
              负 bps = 优于市场（买更便宜 / 卖更贵），正 bps = 差于市场。
            </p>
          </CardHeader>
        </Card>
      </div>
    </div>
  )
}
