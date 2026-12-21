import { Card, CardContent } from '@/components/ui/card'
import { cn } from '@/lib/utils'
import { fmtPct } from '@/lib/format'
import type { BacktestStats } from '../shared/types'

// L-35 (2026-07-21): 9 指标横排无主次 — 拆为 primary (4 个大卡) + secondary (5 个 chip).
// Primary 选取交易评价最关注的四项: 累计收益 / 年化收益 / 最大回撤 / Sharpe.
// Secondary: Sortino / Calmar / 总交易 / 胜率 / 盈亏比 (修正项, 辅助参考).

interface KpiRowProps {
  stats: BacktestStats
}

interface KpiDef {
  label: string
  value: string
  cls: string
  /** 是否为主指标 (大卡显示); 缺省 false 进入次级 chip 区 */
  primary?: boolean
}

function buildKpis(stats: BacktestStats): KpiDef[] {
  return [
    {
      label: '累计收益',
      value: fmtPct(stats.total_return_pct),
      cls: stats.total_return_pct >= 0 ? 'text-up' : 'text-down',
      primary: true,
    },
    {
      label: '年化收益',
      value: fmtPct(stats.annualized_return_pct),
      cls: stats.annualized_return_pct >= 0 ? 'text-up' : 'text-down',
      primary: true,
    },
    {
      label: '最大回撤',
      value: fmtPct(stats.max_drawdown_pct),
      cls: 'text-down',
      primary: true,
    },
    {
      label: 'Sharpe',
      value: Number.isFinite(stats.sharpe_ratio) ? stats.sharpe_ratio.toFixed(2) : '—',
      cls: stats.sharpe_ratio >= 1 ? 'text-up' : stats.sharpe_ratio < 0 ? 'text-down' : '',
      primary: true,
    },
    {
      label: 'Sortino',
      value: Number.isFinite(stats.sortino_ratio) ? stats.sortino_ratio.toFixed(2) : '—',
      cls: '',
    },
    {
      label: 'Calmar',
      value: Number.isFinite(stats.calmar_ratio) ? stats.calmar_ratio.toFixed(2) : '—',
      cls: '',
    },
    {
      label: '总交易',
      value: stats.total_trades.toLocaleString(),
      cls: '',
    },
    {
      label: '胜率',
      value: fmtPct(stats.win_rate_pct),
      cls: stats.win_rate_pct >= 50 ? 'text-up' : 'text-down',
    },
    {
      label: '盈亏比',
      value: Number.isFinite(stats.profit_factor) ? stats.profit_factor.toFixed(2) : '—',
      cls: stats.profit_factor >= 1 ? 'text-up' : 'text-down',
    },
  ]
}

export function KpiRow({ stats }: KpiRowProps) {
  const kpis = buildKpis(stats)
  const primary = kpis.filter((k) => k.primary)
  const secondary = kpis.filter((k) => !k.primary)

  return (
    <div data-testid="kpi-row" className="flex flex-col gap-3 tabular-nums">
      {/* L-35: 主指标区 — 4 个大卡 (字号更大, 视觉权重最高) */}
      <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
        {primary.map((kpi) => (
          <Card key={kpi.label} data-testid={`kpi-primary-${kpi.label}`}>
            <CardContent className="px-4 py-3">
              <div className="text-xs text-muted-foreground">{kpi.label}</div>
              <div className={cn('font-mono text-base font-bold', kpi.cls)}>{kpi.value}</div>
            </CardContent>
          </Card>
        ))}
      </div>
      {/* L-35: 次指标区 — 紧凑 chip 行 (字号小, 仅作修正项参考) */}
      <div className="flex flex-wrap items-center gap-2">
        {secondary.map((kpi) => (
          <div
            key={kpi.label}
            data-testid={`kpi-secondary-${kpi.label}`}
            className="flex items-center gap-1.5 rounded border bg-card px-2 py-1 text-xs"
          >
            <span className="text-muted-foreground">{kpi.label}</span>
            <span className={cn('font-mono font-semibold', kpi.cls)}>{kpi.value}</span>
          </div>
        ))}
      </div>
    </div>
  )
}
