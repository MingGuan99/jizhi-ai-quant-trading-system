import { useMemo } from 'react'
import { TrendingUp, TrendingDown, Activity, Award, AlertCircle, Calendar as CalendarIcon } from 'lucide-react'
import { Card, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { useAppStore } from '@/stores/app'
import { fmtAmt, fmtPct } from '@/lib/format'
import { cn } from '@/lib/utils'
import {
  returnsFromEquity, sharpeRatio, sortinoRatio, calmarRatio, annualizedReturn,
  annualizedVolatility, maxDrawdown, monthlyReturnMatrix,
} from '@/lib/analytics'

const MONTH_LABELS = ['1月', '2月', '3月', '4月', '5月', '6月', '7月', '8月', '9月', '10月', '11月', '12月']

function colorForRet(r: number | null): string {
  if (r == null) return 'bg-muted/30 text-muted-foreground'
  if (r > 0.05) return 'bg-up text-white'
  if (r > 0.02) return 'bg-up/70 text-white'
  if (r > 0) return 'bg-up/30'
  if (r > -0.02) return 'bg-down/30'
  if (r > -0.05) return 'bg-down/70 text-white'
  return 'bg-down text-white'
}

export function PerformanceView() {
  const dashboard = useAppStore((s) => s.dashboard)
  const strategies = useAppStore((s) => s.strategies)
  const orders = useAppStore((s) => s.orders)

  const curve = useMemo(() => dashboard?.equity_curve ?? [], [dashboard?.equity_curve])

  const stats = useMemo(() => {
    const rets = returnsFromEquity(curve)
    // P3 修复：无收益数据时指标置 NaN（fmt 层渲染 '—'），
    // 修复前累计/年化/波动/回撤在空曲线上渲染 0.00%，空数据伪装成「零收益零波动」
    const hasData = rets.length > 0
    return {
      annReturn: hasData ? annualizedReturn(rets) : NaN,
      annVol: hasData ? annualizedVolatility(rets) : NaN,
      sharpe: hasData ? sharpeRatio(rets) : NaN,
      sortino: hasData ? sortinoRatio(rets) : NaN,
      calmar: hasData ? calmarRatio(rets, curve) : NaN,
      mdd: hasData ? maxDrawdown(curve).dd : NaN,
      total: curve.length >= 2 && curve[0].value > 0
        ? (curve[curve.length - 1].value - curve[0].value) / curve[0].value
        : NaN,
      n: rets.length,
    }
  }, [curve])

  const monthly = useMemo(() => monthlyReturnMatrix(curve), [curve])

  const yearStats = useMemo(() => {
    return monthly.years.map((y) => {
      const months = monthly.matrix[y] || []
      let prod = 1
      let count = 0
      for (const m of months) {
        if (m == null) continue
        prod *= 1 + m
        count++
      }
      return { year: y, total: count > 0 ? prod - 1 : null, count }
    })
  }, [monthly])

  const tradeMetrics = useMemo(() => {
    // P3 修复：与 TradesView 口径一致 —— 部分成交也是真实成交（成交量/佣金/滑点/金额均计入）
    const filled = orders.filter((o) => o.status === 'FILLED' || o.status === 'PARTIALLY_FILLED')
    const totalVol = filled.reduce((s, o) => s + (o.filled_quantity || 0) * (o.avg_fill_price || 0), 0)
    const totalCommission = filled.reduce((s, o) => s + (o.commission || 0), 0)
    const totalSlippage = filled.reduce((s, o) => s + (o.slippage || 0), 0)
    const rejected = orders.filter((o) => o.status === 'REJECTED').length
    return { count: filled.length, totalVol, totalCommission, totalSlippage, rejected, total: orders.length }
  }, [orders])

  const stratLeaderboard = useMemo(() => {
    return [...strategies]
      .sort((a, b) => (b.total_pnl ?? 0) - (a.total_pnl ?? 0))
      .slice(0, 10)
  }, [strategies])

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <Award className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">业绩分析</span>
        <span className="ml-2 font-mono text-[10px] text-muted-foreground">基于权益曲线 {stats.n} 个观测点</span>
        {/* [Phase 3 PR-E] AskAI — 业绩归因 / 对标 / 提升建议 */}
              </div>

      <div className="flex-1 overflow-auto p-4 space-y-4">
        <div className="grid grid-cols-2 gap-3 md:grid-cols-4 lg:grid-cols-7">
          {[
            { label: '累计收益率', value: fmtPct(stats.total * 100), cls: Number.isFinite(stats.total) ? (stats.total >= 0 ? 'text-up' : 'text-down') : '', icon: TrendingUp },
            { label: '年化收益率', value: fmtPct(stats.annReturn * 100), cls: Number.isFinite(stats.annReturn) ? (stats.annReturn >= 0 ? 'text-up' : 'text-down') : '', icon: TrendingUp },
            { label: '年化波动率', value: fmtPct(stats.annVol * 100), cls: '', icon: Activity },
            { label: '最大回撤', value: fmtPct(stats.mdd * 100), cls: 'text-down', icon: TrendingDown },
            { label: '夏普比率', value: Number.isFinite(stats.sharpe) ? stats.sharpe.toFixed(2) : '—', cls: Number.isFinite(stats.sharpe) && stats.sharpe >= 1 ? 'text-up' : '', icon: Award },
            { label: 'Sortino', value: Number.isFinite(stats.sortino) ? stats.sortino.toFixed(2) : '—', cls: Number.isFinite(stats.sortino) && stats.sortino >= 1 ? 'text-up' : '', icon: Award },
            { label: 'Calmar', value: Number.isFinite(stats.calmar) ? stats.calmar.toFixed(2) : '—', cls: Number.isFinite(stats.calmar) && stats.calmar >= 1 ? 'text-up' : '', icon: Award },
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
            <div className="flex items-center gap-2">
              <CalendarIcon className="h-3.5 w-3.5 text-primary" />
              <CardTitle className="text-xs">月度收益矩阵</CardTitle>
              {monthly.years.length === 0 && (
                <span className="text-[10px] text-muted-foreground">暂无足够的历史数据</span>
              )}
            </div>
            {monthly.years.length > 0 && (
              <div className="overflow-x-auto">
                <table className="w-full text-[10px] tabular-nums">
                  <thead>
                    <tr className="text-muted-foreground">
                      <th className="px-2 py-1 text-left font-medium">年份</th>
                      {MONTH_LABELS.map((m) => (
                        <th key={m} className="px-1 py-1 text-center font-medium">{m}</th>
                      ))}
                      <th className="px-2 py-1 text-right font-semibold">合计</th>
                    </tr>
                  </thead>
                  <tbody>
                    {monthly.years.map((y) => {
                      const row = monthly.matrix[y] || []
                      const yt = yearStats.find((x) => x.year === y)?.total ?? null
                      return (
                        <tr key={y} className="border-t border-border/30">
                          <td className="px-2 py-1 font-mono">{y}</td>
                          {row.map((r, i) => (
                            <td key={i} className="p-0.5">
                              <div className={cn('rounded px-1 py-1 text-center font-mono', colorForRet(r))}>
                                {r == null ? '—' : `${(r * 100).toFixed(1)}%`}
                              </div>
                            </td>
                          ))}
                          <td className={cn(
                            'px-2 py-1 text-right font-mono font-semibold',
                            yt != null && yt > 0 ? 'text-up' : yt != null && yt < 0 ? 'text-down' : '',
                          )}>
                            {yt == null ? '—' : `${(yt * 100).toFixed(2)}%`}
                          </td>
                        </tr>
                      )
                    })}
                  </tbody>
                </table>
              </div>
            )}
          </CardHeader>
        </Card>

        <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
          <Card>
            <CardHeader className="space-y-2 p-3">
              <CardTitle className="text-xs">交易统计</CardTitle>
              <div className="grid grid-cols-2 gap-x-4 gap-y-1.5 text-[11px]">
                <div className="flex justify-between"><span className="text-muted-foreground">总订单</span><span className="font-mono">{tradeMetrics.total}</span></div>
                <div className="flex justify-between"><span className="text-muted-foreground">成交订单</span><span className="font-mono">{tradeMetrics.count}</span></div>
                <div className="flex justify-between"><span className="text-muted-foreground">拒单数</span><span className="font-mono text-down">{tradeMetrics.rejected}</span></div>
                <div className="flex justify-between"><span className="text-muted-foreground">拒单率</span><span className="font-mono">{tradeMetrics.total > 0 ? `${(tradeMetrics.rejected / tradeMetrics.total * 100).toFixed(1)}%` : '—'}</span></div>
                <div className="flex justify-between"><span className="text-muted-foreground">成交金额</span><span className="font-mono">{fmtAmt(tradeMetrics.totalVol)}</span></div>
                <div className="flex justify-between"><span className="text-muted-foreground">总佣金</span><span className="font-mono">{fmtAmt(tradeMetrics.totalCommission)}</span></div>
                <div className="flex justify-between"><span className="text-muted-foreground">总滑点</span><span className="font-mono">{fmtAmt(tradeMetrics.totalSlippage)}</span></div>
                <div className="flex justify-between"><span className="text-muted-foreground">平均交易额</span><span className="font-mono">{tradeMetrics.count > 0 ? fmtAmt(tradeMetrics.totalVol / tradeMetrics.count) : '—'}</span></div>
              </div>
            </CardHeader>
          </Card>

          <Card>
            <CardHeader className="space-y-2 p-3">
              <CardTitle className="text-xs">策略排行榜（按总盈亏）</CardTitle>
              {stratLeaderboard.length === 0 ? (
                <div className="flex items-center gap-2 text-[11px] text-muted-foreground">
                  <AlertCircle className="h-3 w-3" />
                  暂无策略数据
                </div>
              ) : (
                <table className="w-full text-[10px] tabular-nums">
                  <thead>
                    <tr className="text-muted-foreground">
                      <th className="py-1 text-left font-medium">#</th>
                      <th className="py-1 text-left font-medium">策略</th>
                      <th className="py-1 text-right font-medium">总盈亏</th>
                      <th className="py-1 text-right font-medium">胜率</th>
                      <th className="py-1 text-right font-medium">夏普</th>
                    </tr>
                  </thead>
                  <tbody>
                    {stratLeaderboard.map((s, i) => {
                      const cls = (s.total_pnl ?? 0) > 0 ? 'text-up' : (s.total_pnl ?? 0) < 0 ? 'text-down' : ''
                      return (
                        <tr key={s.strategy_id} className="border-t border-border/30">
                          <td className="py-1 font-mono">{i + 1}</td>
                          <td className="py-1">{s.strategy_name}</td>
                          <td className={cn('py-1 text-right font-mono', cls)}>{fmtAmt(s.total_pnl ?? 0)}</td>
                          <td className="py-1 text-right font-mono">{fmtPct((s.win_rate ?? 0) * 100)}</td>
                          <td className="py-1 text-right font-mono">{s.sharpe_ratio != null && Number.isFinite(s.sharpe_ratio) ? s.sharpe_ratio.toFixed(2) : '—'}</td>
                        </tr>
                      )
                    })}
                  </tbody>
                </table>
              )}
            </CardHeader>
          </Card>
        </div>
      </div>
    </div>
  )
}
