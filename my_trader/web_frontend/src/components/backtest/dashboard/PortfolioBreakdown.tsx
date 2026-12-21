import type { BacktestResult } from '@/types/backtest'
import { useMemo } from 'react'
import { EChartsWrapper } from '@/lib/echarts-loader'
import { CHART_COLORS } from '@/lib/chart-theme'

interface PortfolioBreakdownProps {
  byInstrument: NonNullable<BacktestResult['by_instrument']>
}

function safeNum(v: unknown): number {
  return typeof v === 'number' && Number.isFinite(v) ? v : 0
}

function fmtWinRate(v: unknown): string {
  // I1-075: 区分「真实 0% 胜率（全亏标的）」与「无数据」—— 旧实现 0 一律渲染 '-'
  if (typeof v !== 'number' || !Number.isFinite(v)) return '-'
  return v >= 0 ? `${v.toFixed(1)}%` : '-'
}

function fmtPnl(v: unknown): string {
  // BUG-BT-F502: 对齐 I1-075 的 win_rate 口径 —— 真实 PnL=0（平进平出）渲染 0.00，
  // 仅缺失/非有限值渲染 '-'（旧实现 0 一律渲染 '-'，误当无数据）
  if (typeof v !== 'number' || !Number.isFinite(v)) return '-'
  return v.toFixed(2)
}

export function PortfolioBreakdown({ byInstrument }: PortfolioBreakdownProps) {
  const symbols = useMemo(() => Object.keys(byInstrument ?? {}), [byInstrument])

  const chartOption = useMemo(() => {
    if (symbols.length === 0) return null
    const data = symbols.map((sym) => safeNum(byInstrument[sym]?.pnl))
    return {
      tooltip: { trigger: 'axis' as const },
      grid: { left: 40, right: 20, top: 30, bottom: 30 },
      xAxis: { type: 'category' as const, data: symbols },
      yAxis: { type: 'value' as const },
      series: [{
        type: 'bar' as const,
        data,
        itemStyle: {
          color: (params: { value?: unknown }) => {
            const v = typeof params.value === 'number' ? params.value : 0
            // F-08: A股红涨绿跌 — 赚→up(红)，亏→down(绿)，色值统一走 chart-theme
            return v < 0 ? CHART_COLORS.down : CHART_COLORS.up
          },
        },
      }],
    }
  }, [symbols, byInstrument])

  if (symbols.length === 0) {
    return <div className="rounded border p-4 text-center text-xs text-muted-foreground">无多标的数据</div>
  }

  return (
    <div className="space-y-3">
      <div className="text-xs font-semibold">多标的组合分析</div>
      {chartOption && (
        <div className="rounded border p-2">
          <EChartsWrapper
            option={chartOption}
            style={{ height: 'var(--bt-chart-h, 300px)' }}
            aria-label="组合构成图: 按标的展示盈亏占比"
          />
        </div>
      )}
      <div className="overflow-x-auto">
        <table className="w-full text-xs">
          <thead>
            <tr className="border-b">
              <th className="px-3 py-2 text-left font-medium text-muted-foreground">标的</th>
              <th className="px-3 py-2 text-right font-medium text-muted-foreground">交易次数</th>
              <th className="px-3 py-2 text-right font-medium text-muted-foreground">胜率</th>
              <th className="px-3 py-2 text-right font-medium text-muted-foreground">PnL</th>
            </tr>
          </thead>
          <tbody>
            {symbols.map((sym) => {
              const info = byInstrument[sym]
              return (
                <tr key={sym} className="border-b last:border-0 hover:bg-muted/30">
                  <td className="px-3 py-2 font-mono">{sym}</td>
                  <td className="px-3 py-2 text-right font-mono">{safeNum(info?.trades)}</td>
                  <td className="px-3 py-2 text-right font-mono">{fmtWinRate(info?.win_rate)}</td>
                  <td className="px-3 py-2 text-right font-mono">{fmtPnl(info?.pnl)}</td>
                </tr>
              )
            })}
          </tbody>
        </table>
      </div>
    </div>
  )
}