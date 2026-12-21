import { cstDateKey } from '@/lib/format'
import { useMemo, useState, useCallback, useEffect, useRef } from 'react'
import { ShieldAlert, ShieldCheck, TriangleAlert, Activity, Gauge, AlertOctagon, FileText, RefreshCw, Wifi, WifiOff, Hand, Layers, ListX, ArrowUpCircle, ArrowDownCircle, Waves, FlaskConical } from 'lucide-react'
import { Card, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { useAppStore } from '@/stores/app'
import { fmtAmt, fmtPct, getInstrumentName, parseNumberInput } from '@/lib/format'
import { cn, devNoop } from '@/lib/utils'
import { fetchWithAuth, authHeaders, apiUrl, handleAuthError } from '@/lib/auth'
import { historicalTailRisk, returnsFromEquity, maxDrawdown } from '@/lib/analytics'
import { toast } from 'sonner'
import { EmergencyStopDialog } from '@/components/layouts/EmergencyStopDialog'
import { consumeRiskTab, RISK_TAB_EVENT, type RiskTab } from '@/lib/navIntent'
import type { RiskSummaryData } from '@/types'

interface RiskLimits {
  maxExposurePct: number
  maxMarginPct: number
  maxSinglePosPct: number
  maxDailyLossPct: number
  varConfidence: number
}

// C3 修复 (2026-08-07)：本地 RiskSummary 接口删除，统一用 types 的 RiskSummaryData
// （与后端 web_monitor/risk_summary.py compute_risk_summary 响应同构）。

interface VarHistoryPoint {
  time: number
  var: number
  cvar: number
  confidence: number
}

interface StressScenario {
  name: string
  description: string
  scenario_type: string
  index_shock_pct: number
  volatility_multiplier: number
  correlation_uplift: number
  liquidity_spread_multiplier: number
  has_sector_shocks: boolean
}

interface StressPositionResult {
  instrument_id: string
  market_value_before: number
  market_value_after: number
  pnl: number
  pnl_pct: number
  shock_applied_pct: number
}

interface StressScenarioResult {
  scenario_name: string
  scenario_description: string
  total_exposure_before: number
  total_exposure_after: number
  total_pnl: number
  total_pnl_pct: number
  worst_position: StressPositionResult | null
  best_position: StressPositionResult | null
  breach_threshold: boolean
  position_results: StressPositionResult[]
}

interface StressTestReport {
  scenario_results: StressScenarioResult[]
  worst_scenario: StressScenarioResult | null
  best_scenario: StressScenarioResult | null
  avg_pnl_pct: number
  breach_count: number
  warnings: string[]
}

interface FullRiskReport {
  var_historical: number | null
  var_parametric: number | null
  var_monte_carlo: number | null
  cvar: number | null
  max_drawdown: number | null
  max_drawdown_duration: number | null
  sharpe_ratio: number | null
  sortino_ratio: number | null
  beta: number | null
  annualized_volatility: number | null
  portfolio_var: number | null
  portfolio_cvar: number | null
  position_count: number
  total_exposure: number | null
  concentration_top1: number | null
  concentration_top5: number | null
  warnings: string[]
}

const LS_KEY = 'hx-risk-limits'

function loadLimits(): RiskLimits {
  try {
    const raw = localStorage.getItem(LS_KEY)
    if (raw) {
      const parsed = JSON.parse(raw)
      return {
        maxExposurePct: parsed.maxExposurePct ?? 200,
        maxMarginPct: parsed.maxMarginPct ?? 80,
        maxSinglePosPct: parsed.maxSinglePosPct ?? 30,
        maxDailyLossPct: parsed.maxDailyLossPct ?? 5,
        varConfidence: parsed.varConfidence ?? 0.95,
      }
    }
  } catch { devNoop('RiskView:loadLimits') }
  return { maxExposurePct: 200, maxMarginPct: 80, maxSinglePosPct: 30, maxDailyLossPct: 5, varConfidence: 0.95 }
}

function saveLimits(l: RiskLimits) {
  try { localStorage.setItem(LS_KEY, JSON.stringify(l)) } catch { devNoop('RiskView:saveLimits') }
}

function EmergencyStopButton({ onExecuted }: { onExecuted?: () => void }) {
  const [dialogOpen, setDialogOpen] = useState(false)

  return (
    <>
      <Card className="border-l-4 border-l-destructive bg-destructive/5">
        <CardHeader className="space-y-2 p-3">
          <div className="flex items-center justify-between">
            <div className="flex items-center gap-2">
              <AlertOctagon className="h-5 w-5 text-destructive" />
              <CardTitle className="text-sm text-destructive">紧急停止 (Kill Switch)</CardTitle>
            </div>
            <button
              onClick={() => setDialogOpen(true)}
              className="rounded bg-destructive px-4 py-2 text-sm font-bold text-destructive-foreground hover:bg-destructive/90 transition-colors"
            >
              ⚡ 立即执行
            </button>
          </div>
          <CardDescription className="text-[10px]">
            撤销所有未决订单 · 停止所有策略 · 审计日志记录
          </CardDescription>
        </CardHeader>
      </Card>
      <EmergencyStopDialog
        open={dialogOpen}
        onClose={() => setDialogOpen(false)}
        onExecuted={onExecuted ?? (() => {})}
      />
    </>
  )
}

function VarSparkline({ data, color = '#f59e0b', height = 60 }: { data: VarHistoryPoint[]; color?: string; height?: number }) {
  if (data.length < 2) return <div className="text-[10px] text-muted-foreground">数据不足（&lt; 2 期）</div>
  const w = 320
  const vals = data.map((d) => d.var)
  const cvals = data.map((d) => d.cvar)
  const all = [...vals, ...cvals]
  const min = all.reduce((m, v) => Math.min(m, v), Infinity)
  const max = all.reduce((m, v) => Math.max(m, v), -Infinity)
  const range = max - min || 1
  const toPath = (arr: number[]) =>
    arr.map((v, i) => {
      const x = (i / (arr.length - 1)) * w
      const y = height - ((v - min) / range) * (height - 4) - 2
      return `${i === 0 ? 'M' : 'L'} ${x.toFixed(1)} ${y.toFixed(1)}`
    }).join(' ')

  return (
    <svg width="100%" viewBox={`0 0 ${w} ${height}`} preserveAspectRatio="none" className="block" role="img" aria-label="VaR/CVaR 历史趋势图">
      <path d={toPath(cvals)} fill="none" stroke="#ef4444" strokeWidth="1" strokeDasharray="2 2" opacity="0.7" />
      <path d={toPath(vals)} fill="none" stroke={color} strokeWidth="1.5" />
    </svg>
  )
}

// F-052: /api/risk/report 当前数据源未接线时全部指标恒 0/None
// （returns 无源、构造持仓 market_value=0.0，见 extras.py:2508,2520），
// 全空报告与真实数据无法区分 → 显式横幅提示，防误判安全。
function isReportEmpty(report: FullRiskReport): boolean {
  const fields: Array<number | null> = [
    report.var_historical, report.var_parametric, report.var_monte_carlo, report.cvar,
    report.max_drawdown, report.max_drawdown_duration, report.sharpe_ratio, report.sortino_ratio,
    report.beta, report.annualized_volatility, report.portfolio_var, report.portfolio_cvar,
    report.total_exposure, report.concentration_top1, report.concentration_top5,
  ]
  return fields.every((v) => v == null || v === 0)
}

function FullReportCard({ report, loading, onGenerate, confidence }: {
  report: FullRiskReport | null
  loading: boolean
  onGenerate: () => void
  confidence: number
}) {
  function exportCsv() {
    if (!report) return
    const rows: Array<[string, string]> = [
      ['置信度', `${(confidence * 100).toFixed(1)}%`],
      ['VaR (历史模拟)', report.var_historical != null ? report.var_historical.toFixed(6) : '—'],
      ['VaR (参数法)', report.var_parametric != null ? report.var_parametric.toFixed(6) : '—'],
      ['VaR (蒙特卡洛)', report.var_monte_carlo != null ? report.var_monte_carlo.toFixed(6) : '—'],
      ['CVaR (期望损失)', report.cvar != null ? report.cvar.toFixed(6) : '—'],
      ['最大回撤', report.max_drawdown != null ? `${(report.max_drawdown * 100).toFixed(2)}%` : '—'],
      ['最大回撤持续期', report.max_drawdown_duration != null ? String(report.max_drawdown_duration) : '—'],
      ['夏普比率', report.sharpe_ratio != null ? report.sharpe_ratio.toFixed(4) : '—'],
      ['索提诺比率', report.sortino_ratio != null ? report.sortino_ratio.toFixed(4) : '—'],
      ['Beta', report.beta != null ? report.beta.toFixed(4) : '—'],
      ['年化波动率', report.annualized_volatility != null ? `${(report.annualized_volatility * 100).toFixed(2)}%` : '—'],
      ['持仓数', String(report.position_count)],
      ['总敞口', report.total_exposure != null ? report.total_exposure.toFixed(2) : '—'],
      ['集中度 Top1', report.concentration_top1 != null ? `${(report.concentration_top1 * 100).toFixed(2)}%` : '—'],
      ['集中度 Top5', report.concentration_top5 != null ? `${(report.concentration_top5 * 100).toFixed(2)}%` : '—'],
      ['组合 VaR', report.portfolio_var != null ? report.portfolio_var.toFixed(6) : '—'],
      ['组合 CVaR', report.portfolio_cvar != null ? report.portfolio_cvar.toFixed(6) : '—'],
    ]
    const csv = '指标,值\n' + rows.map(([k, v]) => `${k},${v}`).join('\n')
    const blob = new Blob([csv], { type: 'text/csv;charset=utf-8' })
    const url = URL.createObjectURL(blob)
    const a = document.createElement('a')
    a.href = url
    a.download = `risk_report_${cstDateKey(Date.now())}.csv`
    a.click()
    URL.revokeObjectURL(url)
  }

  return (
    <Card>
      <CardHeader className="space-y-2 p-3">
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-2">
            <FileText className="h-4 w-4 text-primary" />
            <CardTitle className="text-xs">完整风险报告</CardTitle>
            <span className="text-[10px] text-muted-foreground">置信度 {(confidence * 100).toFixed(0)}%</span>
          </div>
          <div className="flex items-center gap-2">
            <Button size="sm" variant="default" className="h-7 px-2 text-[11px]" onClick={onGenerate} disabled={loading}>
              {loading ? <RefreshCw className="h-3 w-3 animate-spin" /> : '生成报告'}
            </Button>
            {report && (
              <Button size="sm" variant="outline" className="h-7 px-2 text-[11px]" onClick={exportCsv}>导出 CSV</Button>
            )}
            {/* [Phase 3 PR-E] AskAI — 风险解读 / 反事实 / 限额预警 */}
                      </div>
        </div>
        {report ? (
          <>
            {isReportEmpty(report) && (
              <div
                role="alert"
                className="rounded border-l-2 border-amber-500/40 bg-amber-500/5 px-2 py-1 text-[10px] text-amber-600"
              >
                数据不完整：核心指标均为空/零（后端风险数据源未就绪），报告仅作结构预览，请勿据此决策。
              </div>
            )}
            {report.warnings.length > 0 && (
              <div className="rounded border-l-2 border-amber-500/40 bg-amber-500/5 px-2 py-1 text-[10px]">
                <span className="text-[9px] font-semibold uppercase tracking-wider text-amber-600">警告</span>
                <ul className="mt-0.5 list-disc pl-4">
                  {report.warnings.map((w) => <li key={w}>{w}</li>)}
                </ul>
              </div>
            )}
            <div className="grid grid-cols-2 gap-x-4 gap-y-1 text-[11px] md:grid-cols-3 lg:grid-cols-4">
              {([
                ['VaR (历史)', report.var_historical, 'pct6'],
                ['VaR (参数)', report.var_parametric, 'pct6'],
                ['VaR (MC)', report.var_monte_carlo, 'pct6'],
                ['CVaR', report.cvar, 'pct6'],
                ['最大回撤', report.max_drawdown, 'pct'],
                ['回撤持续期', report.max_drawdown_duration, 'int'],
                ['夏普', report.sharpe_ratio, 'num4'],
                ['索提诺', report.sortino_ratio, 'num4'],
                ['Beta', report.beta, 'num4'],
                ['年化波动率', report.annualized_volatility, 'pct'],
                ['集中度 Top1', report.concentration_top1, 'pct'],
                ['集中度 Top5', report.concentration_top5, 'pct'],
                ['组合 VaR', report.portfolio_var, 'pct6'],
                ['组合 CVaR', report.portfolio_cvar, 'pct6'],
                ['持仓数', report.position_count, 'int'],
                ['总敞口', report.total_exposure, 'amt'],
              ] as const).map(([label, val, kind]) => {
                let display = '—'
                if (val != null) {
                  if (kind === 'pct') display = `${(val * 100).toFixed(2)}%`
                  else if (kind === 'pct6') display = `${(val * 100).toFixed(4)}%`
                  else if (kind === 'amt') display = fmtAmt(val)
                  else if (kind === 'int') display = String(Math.round(val))
                  else display = (val as number).toFixed(4)
                }
                return (
                  <div key={label} className="flex items-baseline justify-between border-b border-border/30 py-0.5">
                    <span className="text-[10px] text-muted-foreground">{label}</span>
                    <span className="font-mono tabular-nums">{display}</span>
                  </div>
                )
              })}
            </div>
          </>
        ) : (
          <p className="text-[10px] text-muted-foreground">点击「生成报告」基于当前持仓 + 历史收益率计算 VaR/CVaR/夏普/最大回撤等指标。</p>
        )}
      </CardHeader>
    </Card>
  )
}

// ───── Pre-Trade 守卫聚合 ────────────────────────────────────
interface GuardCommon {
  available: boolean
  name: string
  description: string
  error?: string
}

interface FatFingerGuard extends GuardCommon {
  config?: { multiplier: number; min_samples: number; window_size: number; abs_max_qty: number }
  tracked_instruments?: number
}

interface DailyLossGuard extends GuardCommon {
  max_daily_loss?: number | string
  realized_pnl?: number | string
  unrealized_pnl?: number | string
  total_pnl?: number | string
  loss_pct?: number
  breached?: boolean
  breach_time?: number
  auto_stop?: boolean
}

interface NetExposureGuard extends GuardCommon {
  enabled?: boolean
  breached?: boolean
  breach_reason?: string | null
  net_exposure?: number
  gross_exposure?: number
  realized_pnl?: number
  unrealized_pnl?: number
  current_equity?: number
  peak_equity?: number
  drawdown_pct?: number
  sector_exposures?: Record<string, number>
  limits?: {
    max_net_exposure: number
    max_gross_exposure: number
    max_drawdown_pct: number
    max_drawdown_abs: number
    max_sector_pct: number
  }
}

interface SectorExposureGuard extends GuardCommon {
  snapshot_at?: string
  total_market_value?: number
  sector_count?: number
  sectors?: Record<string, { max_weight: number; current_weight: number; current_market_value: number; position_count: number; utilization: number }>
  violations?: string[]
}

interface RestrictedListGuard extends GuardCommon {
  snapshot_at?: string
  total_entries?: number
  buy_ban_count?: number
  sell_ban_count?: number
  trade_ban_count?: number
  watch_count?: number
  entries?: Array<{ instrument_id: string; type: string; reason: string; added_at: string; expires: string | null }>
}

interface PriceLimitGuard extends GuardCommon {
  tracked_instruments?: number
  limit_up_count?: number
  limit_down_count?: number
  limit_up_instruments?: string[]
  limit_down_instruments?: string[]
  /** 绝对容差（元，默认 0.005 = 最小价位半档） */
  tolerance_abs?: number
  /** 相对容差（比例，默认 0.001 = 0.1%）；判定取 abs/rel 两者较大者 */
  tolerance_rel?: number
}

interface VolatilitySizerGuard extends GuardCommon {
  enabled?: boolean
  base_quantity?: number
  adjusted_quantity?: number
  current_atr?: number
  baseline_atr?: number
  volatility_ratio?: number
  scaling_factor?: number
}

interface GuardsResponse {
  ts: number
  guards: {
    fat_finger: FatFingerGuard
    daily_loss: DailyLossGuard
    net_exposure: NetExposureGuard
    sector_exposure: SectorExposureGuard
    restricted_list: RestrictedListGuard
    price_limit_tracker: PriceLimitGuard
    volatility_sizer: VolatilitySizerGuard
  }
}

function StatusBadge({ available, breached, error }: { available: boolean; breached?: boolean; error?: string }) {
  if (!available) return <Badge variant="outline" className="text-[8px] h-3.5">{error ? '错误' : '不可用'}</Badge>
  if (breached) return <Badge variant="destructive" className="text-[8px] h-3.5">已触发</Badge>
  return <Badge variant="success" className="text-[8px] h-3.5">就绪</Badge>
}

function FatFingerCard({ g }: { g: FatFingerGuard }) {
  return (
    <Card>
      <CardHeader className="space-y-2 p-3">
        <div className="flex items-center gap-2">
          <Hand className="h-4 w-4 text-primary" />
          <CardTitle className="text-xs">{g.name}</CardTitle>
          <StatusBadge available={g.available} error={g.error} />
        </div>
        <CardDescription className="text-[10px]">{g.description}</CardDescription>
        {g.available && g.config ? (
          <div className="grid grid-cols-2 gap-x-3 gap-y-0.5 text-[10px]">
            <div className="flex justify-between"><span className="text-muted-foreground">异常倍数</span><span className="font-mono tabular-nums">{g.config.multiplier}x</span></div>
            <div className="flex justify-between"><span className="text-muted-foreground">绝对上限</span><span className="font-mono tabular-nums">{g.config.abs_max_qty.toLocaleString('zh-CN')}</span></div>
            <div className="flex justify-between"><span className="text-muted-foreground">最小样本</span><span className="font-mono tabular-nums">{g.config.min_samples}</span></div>
            <div className="flex justify-between"><span className="text-muted-foreground">滑动窗口</span><span className="font-mono tabular-nums">{g.config.window_size}</span></div>
            <div className="col-span-2 flex justify-between border-t pt-1 mt-1">
              <span className="text-muted-foreground">已追踪标的</span>
              <span className="font-mono tabular-nums">{g.tracked_instruments ?? 0}</span>
            </div>
          </div>
        ) : (
          <p className="text-[10px] text-muted-foreground">{g.error || '单例尚未初始化'}</p>
        )}
      </CardHeader>
    </Card>
  )
}

function DailyLossCard({ g }: { g: DailyLossGuard }) {
  const max = Number(g.max_daily_loss ?? 0)
  const total = Number(g.total_pnl ?? 0)
  const loss = -total
  // P3 修复：盈利时 usage 为负，展示口径钳到 0（进度条宽度已有 min(max(pct,0),100) 兜底）
  const pct = max > 0 ? Math.max(0, (loss / max) * 100) : 0
  return (
    <Card className={cn(g.breached && 'border-l-4 border-l-destructive bg-destructive/5')}>
      <CardHeader className="space-y-2 p-3">
        <div className="flex items-center gap-2">
          <AlertOctagon className="h-4 w-4 text-primary" />
          <CardTitle className="text-xs">{g.name}</CardTitle>
          <StatusBadge available={g.available} breached={g.breached} error={g.error} />
        </div>
        <CardDescription className="text-[10px]">{g.description}</CardDescription>
        {g.available ? (
          <>
            <div className="grid grid-cols-2 gap-x-3 gap-y-0.5 text-[10px]">
              <div className="flex justify-between"><span className="text-muted-foreground">已实现 PnL</span><span className="font-mono tabular-nums">{fmtAmt(Number(g.realized_pnl ?? 0))}</span></div>
              <div className="flex justify-between"><span className="text-muted-foreground">未实现 PnL</span><span className="font-mono tabular-nums">{fmtAmt(Number(g.unrealized_pnl ?? 0))}</span></div>
              <div className="flex justify-between"><span className="text-muted-foreground">总 PnL</span><span className={cn('font-mono tabular-nums', total >= 0 ? 'text-up' : 'text-down')}>{fmtAmt(total)}</span></div>
              <div className="flex justify-between"><span className="text-muted-foreground">日内上限</span><span className="font-mono tabular-nums">{fmtAmt(max)}</span></div>
            </div>
            {max > 0 && (
              <>
                <div className="text-[10px] text-muted-foreground">已使用 {pct.toFixed(1)}%</div>
                <div className="h-1.5 overflow-hidden rounded-full bg-muted">
                  <div
                    className={cn('h-full', pct >= 100 ? 'bg-destructive' : pct >= 80 ? 'bg-amber-500' : 'bg-up')}
                    style={{ width: `${Math.min(Math.max(pct, 0), 100)}%` }}
                  />
                </div>
              </>
            )}
            <div className="flex justify-between text-[10px]">
              <span className="text-muted-foreground">自动紧急停止</span>
              <span className="font-mono">{g.auto_stop ? '开' : '关'}</span>
            </div>
          </>
        ) : (
          <p className="text-[10px] text-muted-foreground">{g.error || '需 Engine IPC 桥透传（cmd_risk_guards_status）。'}</p>
        )}
      </CardHeader>
    </Card>
  )
}

function NetExposureCard({ g }: { g: NetExposureGuard }) {
  const sectors = useMemo(() => Object.entries(g.sector_exposures || {}).sort((a, b) => b[1] - a[1]).slice(0, 8), [g.sector_exposures])
  return (
    <Card className={cn(g.breached && 'border-l-4 border-l-destructive bg-destructive/5')}>
      <CardHeader className="space-y-2 p-3">
        <div className="flex items-center gap-2">
          <Layers className="h-4 w-4 text-primary" />
          <CardTitle className="text-xs">{g.name}</CardTitle>
          <StatusBadge available={g.available} breached={g.breached} error={g.error} />
        </div>
        <CardDescription className="text-[10px]">{g.description}</CardDescription>
        {g.available && g.limits ? (() => {
          const { max_net_exposure, max_gross_exposure, max_drawdown_pct, max_sector_pct } = g.limits || {}
          return (
          <>
            <div className="grid grid-cols-2 gap-x-3 gap-y-0.5 text-[10px]">
              <div className="flex justify-between"><span className="text-muted-foreground">净敞口</span><span className="font-mono tabular-nums">{fmtAmt(g.net_exposure ?? 0)}</span></div>
              <div className="flex justify-between"><span className="text-muted-foreground">总敞口</span><span className="font-mono tabular-nums">{fmtAmt(g.gross_exposure ?? 0)}</span></div>
              <div className="flex justify-between"><span className="text-muted-foreground">净上限</span><span className="font-mono tabular-nums">{fmtAmt(max_net_exposure)}</span></div>
              <div className="flex justify-between"><span className="text-muted-foreground">总上限</span><span className="font-mono tabular-nums">{fmtAmt(max_gross_exposure)}</span></div>
              <div className="flex justify-between"><span className="text-muted-foreground">当前权益</span><span className="font-mono tabular-nums">{fmtAmt(g.current_equity ?? 0)}</span></div>
              <div className="flex justify-between"><span className="text-muted-foreground">峰值权益</span><span className="font-mono tabular-nums">{fmtAmt(g.peak_equity ?? 0)}</span></div>
              <div className="flex justify-between"><span className="text-muted-foreground">回撤</span><span className={cn('font-mono tabular-nums', (g.drawdown_pct ?? 0) > max_drawdown_pct ? 'text-destructive' : '')}>{(g.drawdown_pct ?? 0).toFixed(2)}%</span></div>
              <div className="flex justify-between"><span className="text-muted-foreground">回撤上限</span><span className="font-mono tabular-nums">{max_drawdown_pct}%</span></div>
            </div>
            {sectors.length > 0 && (
              <div className="border-t pt-1.5">
                <div className="mb-1 text-[10px] text-muted-foreground">行业敞口（Top 8 · 上限 {max_sector_pct}%）</div>
                <div className="space-y-0.5">
                  {sectors.map(([sec, pct]) => (
                    <div key={sec} className="space-y-0.5">
                      <div className="flex justify-between text-[10px]">
                        <span>{sec}</span>
                        {/* F-045: net_exposure_guard.sector_exposures 已是百分数
                            （mv/total_equity*100），勿再 ×100；sector_exposure 守卫的
                            current_weight 才是小数 0~1（见 SectorExposureCard 的 *100）。 */}
                        <span className="font-mono tabular-nums">{Number(pct).toFixed(2)}%</span>
                      </div>
                      <div className="h-1 overflow-hidden rounded-full bg-muted">
                        <div className={cn('h-full', pct > max_sector_pct ? 'bg-destructive' : 'bg-primary/60')} style={{ width: `${Math.min(pct, 100)}%` }} />
                      </div>
                    </div>
                  ))}
                </div>
              </div>
            )}
            {g.breach_reason && <p className="text-[10px] text-destructive">触发原因：{g.breach_reason}</p>}
          </>
          )
        })() : (
          <p className="text-[10px] text-muted-foreground">{g.error || '单例尚未初始化'}</p>
        )}
      </CardHeader>
    </Card>
  )
}

function SectorExposureCard({ g }: { g: SectorExposureGuard }) {
  const sectors = useMemo(() => Object.entries(g.sectors || {}).sort((a, b) => b[1].current_weight - a[1].current_weight), [g.sectors])
  return (
    <Card>
      <CardHeader className="space-y-2 p-3">
        <div className="flex items-center gap-2">
          <Layers className="h-4 w-4 text-primary" />
          <CardTitle className="text-xs">{g.name}</CardTitle>
          <StatusBadge available={g.available} breached={(g.violations?.length ?? 0) > 0} error={g.error} />
        </div>
        <CardDescription className="text-[10px]">{g.description}</CardDescription>
        {g.available ? (
          <>
            <div className="grid grid-cols-2 gap-x-3 text-[10px]">
              <div className="flex justify-between"><span className="text-muted-foreground">总市值</span><span className="font-mono tabular-nums">{fmtAmt(g.total_market_value ?? 0)}</span></div>
              <div className="flex justify-between"><span className="text-muted-foreground">行业数</span><span className="font-mono tabular-nums">{g.sector_count ?? 0}</span></div>
            </div>
            {g.violations && g.violations.length > 0 && (
              <ul className="rounded border-l-2 border-destructive bg-destructive/5 px-2 py-1 text-[10px]">
                {g.violations.map((v) => <li key={v} className="font-mono text-destructive">{v}</li>)}
              </ul>
            )}
            {sectors.length > 0 && (
              <div className="space-y-0.5 border-t pt-1.5">
                {sectors.slice(0, 8).map(([sec, info]) => (
                  <div key={sec} className="space-y-0.5">
                    <div className="flex justify-between text-[10px]">
                      <span>{sec} <span className="text-[9px] text-muted-foreground">({info.position_count})</span></span>
                      <span className="font-mono tabular-nums">{(info.current_weight * 100).toFixed(2)}% / {(info.max_weight * 100).toFixed(0)}%</span>
                    </div>
                    <div className="h-1 overflow-hidden rounded-full bg-muted">
                      <div className={cn('h-full', info.utilization > 1 ? 'bg-destructive' : info.utilization > 0.8 ? 'bg-amber-500' : 'bg-primary/60')} style={{ width: `${Math.min(info.utilization * 100, 100)}%` }} />
                    </div>
                  </div>
                ))}
              </div>
            )}
          </>
        ) : (
          <p className="text-[10px] text-muted-foreground">{g.error || '需 Engine IPC 桥透传（实例由策略持有）'}</p>
        )}
      </CardHeader>
    </Card>
  )
}

function RestrictedListCard({ g }: { g: RestrictedListGuard }) {
  return (
    <Card>
      <CardHeader className="space-y-2 p-3">
        <div className="flex items-center gap-2">
          <ListX className="h-4 w-4 text-primary" />
          <CardTitle className="text-xs">{g.name}</CardTitle>
          <StatusBadge available={g.available} error={g.error} />
        </div>
        <CardDescription className="text-[10px]">{g.description}</CardDescription>
        {g.available ? (
          <>
            <div className="grid grid-cols-4 gap-2 text-[10px]">
              <div className="rounded border bg-card p-1.5">
                <div className="text-[9px] text-muted-foreground">总计</div>
                <div className="font-mono tabular-nums">{g.total_entries ?? 0}</div>
              </div>
              <div className="rounded border bg-card p-1.5">
                <div className="text-[9px] text-muted-foreground">禁买</div>
                <div className="font-mono tabular-nums text-destructive">{g.buy_ban_count ?? 0}</div>
              </div>
              <div className="rounded border bg-card p-1.5">
                <div className="text-[9px] text-muted-foreground">禁卖</div>
                <div className="font-mono tabular-nums text-amber-500">{g.sell_ban_count ?? 0}</div>
              </div>
              <div className="rounded border bg-card p-1.5">
                <div className="text-[9px] text-muted-foreground">观察</div>
                <div className="font-mono tabular-nums">{g.watch_count ?? 0}</div>
              </div>
            </div>
            {g.entries && g.entries.length > 0 && (
              <div className="border-t pt-1.5">
                <div className="mb-1 text-[10px] text-muted-foreground">最近条目（最多 10）</div>
                <table className="w-full text-[9px] tabular-nums">
                  <thead>
                    <tr className="text-muted-foreground">
                      <th className="py-0.5 text-left font-medium">标的</th>
                      <th className="py-0.5 text-left font-medium">类型</th>
                      <th className="py-0.5 text-left font-medium">原因</th>
                    </tr>
                  </thead>
                  <tbody>
                    {g.entries.slice(0, 10).map((e, i) => (
                      <tr key={i} className="border-t border-border/30">
                        <td className="py-0.5 font-mono">{e.instrument_id}</td>
                        <td className="py-0.5 font-mono">{e.type}</td>
                        <td className="py-0.5 truncate max-w-[180px]">{e.reason || '—'}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </>
        ) : (
          <p className="text-[10px] text-muted-foreground">{g.error || '单例尚未初始化'}</p>
        )}
      </CardHeader>
    </Card>
  )
}

function PriceLimitCard({ g }: { g: PriceLimitGuard }) {
  return (
    <Card>
      <CardHeader className="space-y-2 p-3">
        <div className="flex items-center gap-2">
          <Waves className="h-4 w-4 text-primary" />
          <CardTitle className="text-xs">{g.name}</CardTitle>
          <StatusBadge available={g.available} error={g.error} />
        </div>
        <CardDescription className="text-[10px]">{g.description}</CardDescription>
        {g.available ? (
          <>
            <div className="grid grid-cols-3 gap-2 text-[10px]">
              <div className="rounded border bg-card p-1.5">
                <div className="text-[9px] text-muted-foreground">已追踪</div>
                <div className="font-mono tabular-nums">{g.tracked_instruments ?? 0}</div>
              </div>
              <div className="rounded border bg-card p-1.5">
                <div className="flex items-center gap-1 text-[9px] text-up"><ArrowUpCircle className="h-2.5 w-2.5" />涨停</div>
                <div className="font-mono tabular-nums text-up">{g.limit_up_count ?? 0}</div>
              </div>
              <div className="rounded border bg-card p-1.5">
                <div className="flex items-center gap-1 text-[9px] text-down"><ArrowDownCircle className="h-2.5 w-2.5" />跌停</div>
                <div className="font-mono tabular-nums text-down">{g.limit_down_count ?? 0}</div>
              </div>
            </div>
            {((g.limit_up_instruments?.length ?? 0) > 0 || (g.limit_down_instruments?.length ?? 0) > 0) && (
              <div className="space-y-1 border-t pt-1.5 text-[10px]">
                {g.limit_up_instruments && g.limit_up_instruments.length > 0 && (
                  <div>
                    <span className="text-up">↑ </span>
                    <span className="font-mono">{g.limit_up_instruments.join(' · ')}</span>
                  </div>
                )}
                {g.limit_down_instruments && g.limit_down_instruments.length > 0 && (
                  <div>
                    <span className="text-down">↓ </span>
                    <span className="font-mono">{g.limit_down_instruments.join(' · ')}</span>
                  </div>
                )}
              </div>
            )}
            <div className="text-[9px] text-muted-foreground">
              封板判定容差 ±{(g.tolerance_abs ?? 0).toFixed(3)}元 / ±{((g.tolerance_rel ?? 0) * 100).toFixed(2)}%
            </div>
          </>
        ) : (
          <p className="text-[10px] text-muted-foreground">{g.error || '单例尚未初始化'}</p>
        )}
      </CardHeader>
    </Card>
  )
}

function VolatilitySizerCard({ g }: { g: VolatilitySizerGuard }) {
  return (
    <Card>
      <CardHeader className="space-y-2 p-3">
        <div className="flex items-center gap-2">
          <Activity className="h-4 w-4 text-primary" />
          <CardTitle className="text-xs">{g.name}</CardTitle>
          <StatusBadge available={g.available} error={g.error} />
        </div>
        <CardDescription className="text-[10px]">{g.description}</CardDescription>
        {g.available ? (
          <div className="grid grid-cols-2 gap-x-3 gap-y-0.5 text-[10px]">
            <div className="flex justify-between"><span className="text-muted-foreground">基础数量</span><span className="font-mono tabular-nums">{g.base_quantity ?? 0}</span></div>
            <div className="flex justify-between"><span className="text-muted-foreground">调整后</span><span className="font-mono tabular-nums">{g.adjusted_quantity ?? 0}</span></div>
            <div className="flex justify-between"><span className="text-muted-foreground">当前 ATR</span><span className="font-mono tabular-nums">{g.current_atr ?? '—'}</span></div>
            <div className="flex justify-between"><span className="text-muted-foreground">基线 ATR</span><span className="font-mono tabular-nums">{g.baseline_atr ?? '—'}</span></div>
            <div className="flex justify-between"><span className="text-muted-foreground">波动率比</span><span className="font-mono tabular-nums">{g.volatility_ratio ?? '—'}</span></div>
            <div className="flex justify-between"><span className="text-muted-foreground">缩放系数</span><span className="font-mono tabular-nums">{g.scaling_factor ?? '—'}</span></div>
          </div>
        ) : (
          <p className="text-[10px] text-muted-foreground">{g.error || '由各策略持有 sizer 实例，需 Engine 透传聚合状态'}</p>
        )}
      </CardHeader>
    </Card>
  )
}

function GuardsTab() {
  const [data, setData] = useState<GuardsResponse | null>(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  // XFU-125 (2026-08-19, R-cand-5): in-flight 互斥 —— engine 离线时单请求挂满
  // COMMAND_TIMEOUT 12s > 10s 轮询间隔, 稳态 2 个并发请求堆叠
  const inFlightRef = useRef(false)

  async function refresh() {
    if (inFlightRef.current) return
    inFlightRef.current = true
    setLoading(true)
    // XFU-125: 失败不再整体替换为错误卡片 —— 保留最后已知守卫快照并标注陈旧
    // （风控观测面「最后已知状态」优于「一失败就清屏」）; 仅从未拿到过数据时才显示错误卡
    let nextError: string | null = null
    try {
      const { data: d, ok, status } = await fetchWithAuth<GuardsResponse>('/api/risk/guards')
      if (ok && d) {
        setData(d)
      } else {
        nextError = `HTTP ${status}`
      }
    } catch {
      nextError = '网络错误'
    } finally {
      inFlightRef.current = false
      setError(nextError)
      setLoading(false)
    }
  }

  useEffect(() => {
    // 初始拉取 + 10s 轮询守卫状态 — refresh 内 setState 在 await 之后, 不构成 cascading render
    // eslint-disable-next-line react-hooks/set-state-in-effect
    void refresh()
    const id = setInterval(refresh, 10000)
    return () => clearInterval(id)
  }, [])

  if (error && !data) {
    return (
      <div className="space-y-3 p-4">
        <Card className="border-l-4 border-l-destructive bg-destructive/5">
          <CardHeader className="space-y-1 p-3">
            <CardTitle className="text-xs text-destructive">守卫状态查询失败</CardTitle>
            <CardDescription className="text-[10px]">{error}</CardDescription>
          </CardHeader>
        </Card>
      </div>
    )
  }

  if (!data) {
    return (
      <div className="flex h-32 items-center justify-center text-[11px] text-muted-foreground">
        {loading ? '加载中…' : '等待守卫数据'}
      </div>
    )
  }

  const g = data.guards
  const availableCount = Object.values(g).filter((x) => x.available).length
  const breachedCount = (
    [g.daily_loss.breached, g.net_exposure.breached].filter(Boolean).length +
    ((g.sector_exposure.violations?.length ?? 0) > 0 ? 1 : 0)
  )

  return (
    <div className="space-y-3 p-4">
      <div className="flex flex-wrap items-center gap-2 text-[11px]">
        <span className="font-semibold">Pre-Trade 守卫</span>
        <Badge variant="info">{availableCount}/7 可用</Badge>
        {error && data && (
          <span className="font-mono text-[10px] text-amber-500" title={error}>
            刷新失败（{error}）· 以下为最后已知状态
          </span>
        )}
        {breachedCount > 0 ? (
          <Badge variant="destructive">{breachedCount} 已触发</Badge>
        ) : (
          <Badge variant="success">无触发</Badge>
        )}
        <span className="ml-auto font-mono text-[10px] text-muted-foreground">
          /api/risk/guards · 10s
        </span>
        <Button
          size="sm"
          variant="ghost"
          className="h-6 px-2"
          onClick={refresh}
          disabled={loading}
          aria-label="刷新风险守卫指标"
          title="刷新"
        >
          <RefreshCw className={cn('h-3 w-3', loading && 'animate-spin')} aria-hidden="true" />
        </Button>
      </div>

      <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
        <DailyLossCard g={g.daily_loss} />
        <NetExposureCard g={g.net_exposure} />
        <SectorExposureCard g={g.sector_exposure} />
        <FatFingerCard g={g.fat_finger} />
        <PriceLimitCard g={g.price_limit_tracker} />
        <RestrictedListCard g={g.restricted_list} />
        <VolatilitySizerCard g={g.volatility_sizer} />
      </div>

      <p className="text-[10px] text-muted-foreground">
        守卫数据经 IPC 桥透传 cmd_risk_guards_status 查 Engine 真实实例（四进程架构下 web 进程直读模块单例只会得到空实例）；
        Engine 离线或某守卫读取失败时，该段显示「不可用」。
      </p>
    </div>
  )
}

function StressTestTab({ positions }: { positions: Array<{ id: string; mv: number; isLong: boolean }> }) {
  const [scenarios, setScenarios] = useState<StressScenario[]>([])
  const [selected, setSelected] = useState<Set<string>>(new Set())
  const [customIndexShock, setCustomIndexShock] = useState<number>(-10)  // %
  const [customLiqMult, setCustomLiqMult] = useState<number>(1.0)
  const [customEnabled, setCustomEnabled] = useState<boolean>(false)
  const [breachThresholdPct, setBreachThresholdPct] = useState<number>(-10)  // %
  const [report, setReport] = useState<StressTestReport | null>(null)
  const [running, setRunning] = useState(false)

  // 拉取情景列表
  useEffect(() => {
    let active = true
    async function load() {
      try {
        const { data, ok } = await fetchWithAuth<{ success: boolean; scenarios: StressScenario[] }>(
          '/api/risk/stress-test/scenarios'
        )
        if (!active) return
        if (ok && data?.scenarios) {
          setScenarios(data.scenarios)
          // 默认全选
          setSelected(new Set(data.scenarios.map((s) => s.name)))
        }
      } catch {
        if (active) toast.error('加载情景库失败')
      }
    }
    void load()
    return () => { active = false }
  }, [])

  const toggleScenario = useCallback((name: string) => {
    setSelected((prev) => {
      const next = new Set(prev)
      if (next.has(name)) next.delete(name)
      else next.add(name)
      return next
    })
  }, [])

  const selectAll = useCallback(() => {
    setSelected(new Set(scenarios.map((s) => s.name)))
  }, [scenarios])

  const selectNone = useCallback(() => {
    setSelected(new Set())
  }, [])

  const runStressTest = useCallback(async () => {
    if (positions.length === 0) {
      toast.error('当前无持仓')
      return
    }
    if (selected.size === 0 && !customEnabled) {
      toast.error('请至少选择一个情景，或启用自定义 shock')
      return
    }
    setRunning(true)
    try {
      const body: Record<string, unknown> = {
        positions: positions.map((p) => ({
          instrument_id: p.id,
          quantity: 0,
          market_value: Math.abs(p.mv),  // 压测看绝对敞口
          // BUG-R1 修复：传多空方向，空头 PnL 反转 shock（市场跌时空头盈利）
          side: p.isLong ? 'LONG' : 'SHORT',
        })),
        breach_threshold: breachThresholdPct / 100,
      }
      if (selected.size > 0) {
        body.historical_names = Array.from(selected)
      }
      if (customEnabled) {
        body.custom_shocks = [{
          name: `custom_index_${customIndexShock.toFixed(1)}`,
          description: `自定义：指数 ${customIndexShock.toFixed(1)}%，spread ×${customLiqMult.toFixed(1)}`,
          index_shock_pct: customIndexShock / 100,
          liquidity_spread_multiplier: customLiqMult,
        }]
      }
      const res = await fetch(apiUrl('/api/risk/stress-test'), {
        method: 'POST',
        headers: { ...await authHeaders(true), 'Content-Type': 'application/json' },
        credentials: 'include',
        body: JSON.stringify(body),
      })
      // R40-02：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      if (!res.ok) {
        toast.error(`压测失败: HTTP ${res.status}`)
        return
      }
      const data = await res.json() as { success: boolean; report: StressTestReport }
      setReport(data.report)
      toast.success(`已运行 ${data.report.scenario_results.length} 个情景`)
    } catch (e) {
      toast.error(`网络错误: ${e}`)
    } finally {
      setRunning(false)
    }
  }, [positions, selected, customEnabled, customIndexShock, customLiqMult, breachThresholdPct])

  return (
    <div className="space-y-3 p-4">
      {/* 情景选择 */}
      <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
        <Card>
          <CardHeader className="space-y-2 p-3">
            <div className="flex items-center justify-between">
              <CardTitle className="text-xs">历史情景库（{scenarios.length}）</CardTitle>
              <div className="flex gap-1">
                <Button size="sm" variant="ghost" className="h-6 px-2 text-[10px]" onClick={selectAll}>
                  全选
                </Button>
                <Button size="sm" variant="ghost" className="h-6 px-2 text-[10px]" onClick={selectNone}>
                  清空
                </Button>
              </div>
            </div>
            {scenarios.length === 0 ? (
              <CardDescription className="text-[10px]">加载情景库中…</CardDescription>
            ) : (
              <div className="space-y-1">
                {scenarios.map((s) => (
                  <label key={s.name} className="flex cursor-pointer items-start gap-2 rounded border border-border/40 p-2 text-[11px] hover:bg-accent/30">
                    <input
                      type="checkbox"
                      checked={selected.has(s.name)}
                      onChange={() => toggleScenario(s.name)}
                      className="mt-0.5"
                    />
                    <div className="flex-1 min-w-0">
                      <div className="font-mono text-[10px] truncate">{s.name}</div>
                      <div className="text-[10px] text-muted-foreground">{s.description}</div>
                      <div className="mt-0.5 flex flex-wrap gap-2 text-[9px] text-muted-foreground">
                        <span>指数 {(s.index_shock_pct * 100).toFixed(1)}%</span>
                        <span>波动率 ×{s.volatility_multiplier.toFixed(1)}</span>
                        <span>spread ×{s.liquidity_spread_multiplier.toFixed(1)}</span>
                        {s.has_sector_shocks && <Badge variant="info" className="h-3 px-1 text-[8px]">含行业 shock</Badge>}
                      </div>
                    </div>
                  </label>
                ))}
              </div>
            )}
          </CardHeader>
        </Card>

        {/* 自定义 shock + 执行 */}
        <Card>
          <CardHeader className="space-y-2 p-3">
            <CardTitle className="text-xs">自定义 shock + 执行</CardTitle>
            <label className="flex items-center gap-2 text-[11px]">
              <input
                type="checkbox"
                checked={customEnabled}
                onChange={(e) => setCustomEnabled(e.target.checked)}
              />
              <span>启用自定义 shock</span>
            </label>
            <div className={cn('grid grid-cols-2 gap-2 text-[11px]', !customEnabled && 'opacity-50 pointer-events-none')}>
              <label className="flex flex-col gap-1">
                <span className="text-muted-foreground">指数 shock %</span>
                <Input
                  type="number"
                  step={0.5}
                  min={-99}
                  max={99}
                  value={customIndexShock}
                  onChange={(e) => { const v = parseNumberInput(e.target.value); setCustomIndexShock(Number.isFinite(v) ? v : 0) }}
                  className="h-7 font-mono text-[11px]"
                />
              </label>
              <label className="flex flex-col gap-1">
                <span className="text-muted-foreground">spread 倍数</span>
                <Input
                  type="number"
                  step={0.5}
                  min={1}
                  max={20}
                  value={customLiqMult}
                  onChange={(e) => { const v = parseNumberInput(e.target.value); setCustomLiqMult(Number.isFinite(v) ? v : 1) }}
                  className="h-7 font-mono text-[11px]"
                />
              </label>
            </div>
            <div className="border-t pt-2 space-y-2">
              <label className="flex items-center gap-2 text-[11px]">
                <span className="text-muted-foreground">击穿阈值 %（总组合 P&L &lt; 此值视为击穿）</span>
                <Input
                  type="number"
                  step={0.5}
                  min={-99}
                  max={0}
                  value={breachThresholdPct}
                  onChange={(e) => { const v = parseNumberInput(e.target.value); setBreachThresholdPct(Number.isFinite(v) ? v : 0) }}
                  className="h-7 w-20 font-mono text-[11px]"
                />
              </label>
              <p className="text-[10px] text-muted-foreground">
                持仓数：{positions.length} · 总敞口：{fmtAmt(positions.reduce((s, p) => s + Math.abs(p.mv), 0))}
              </p>
              <Button
                onClick={runStressTest}
                disabled={running || (selected.size === 0 && !customEnabled)}
                size="sm"
                className="w-full h-8"
              >
                {running ? <RefreshCw className="h-3 w-3 animate-spin mr-1" /> : <FlaskConical className="h-3 w-3 mr-1" />}
                运行压测（{selected.size + (customEnabled ? 1 : 0)} 情景）
              </Button>
            </div>
          </CardHeader>
        </Card>
      </div>

      {/* 摘要 */}
      {report && (
        <>
          {report.warnings.length > 0 && (
            <Card className="border-l-4 border-l-amber-500 bg-amber-500/5">
              <CardHeader className="space-y-1 p-3">
                <CardTitle className="text-xs text-amber-600">压测警告</CardTitle>
                <ul className="text-[11px] list-disc pl-4">
                  {report.warnings.map((w) => <li key={w}>{w}</li>)}
                </ul>
              </CardHeader>
            </Card>
          )}

          <div className="grid grid-cols-2 gap-3 md:grid-cols-4">
            <Card>
              <CardHeader className="space-y-1 p-2.5">
                <CardDescription className="text-[10px]">最坏情景 P&L</CardDescription>
                <CardTitle className="font-mono text-lg tabular-nums text-down">
                  {report.worst_scenario ? fmtPct(report.worst_scenario.total_pnl_pct * 100) : '—'}
                </CardTitle>
                {report.worst_scenario && (
                  <p className="text-[9px] text-muted-foreground truncate">{report.worst_scenario.scenario_name}</p>
                )}
              </CardHeader>
            </Card>
            <Card>
              <CardHeader className="space-y-1 p-2.5">
                <CardDescription className="text-[10px]">最好情景 P&L</CardDescription>
                <CardTitle className={cn('font-mono text-lg tabular-nums', report.best_scenario && report.best_scenario.total_pnl >= 0 ? 'text-up' : 'text-down')}>
                  {report.best_scenario ? fmtPct(report.best_scenario.total_pnl_pct * 100) : '—'}
                </CardTitle>
                {report.best_scenario && (
                  <p className="text-[9px] text-muted-foreground truncate">{report.best_scenario.scenario_name}</p>
                )}
              </CardHeader>
            </Card>
            <Card>
              <CardHeader className="space-y-1 p-2.5">
                <CardDescription className="text-[10px]">平均 P&L</CardDescription>
                <CardTitle className={cn('font-mono text-lg tabular-nums', report.avg_pnl_pct >= 0 ? 'text-up' : 'text-down')}>
                  {fmtPct(report.avg_pnl_pct * 100)}
                </CardTitle>
              </CardHeader>
            </Card>
            <Card>
              <CardHeader className="space-y-1 p-2.5">
                <CardDescription className="text-[10px]">击穿次数</CardDescription>
                <CardTitle className={cn('font-mono text-lg tabular-nums', report.breach_count > 0 ? 'text-destructive' : '')}>
                  {report.breach_count} / {report.scenario_results.length}
                </CardTitle>
              </CardHeader>
            </Card>
          </div>

          {/* 结果表 */}
          <Card>
            <CardHeader className="space-y-2 p-3">
              <CardTitle className="text-xs">情景明细（按 P&L% 升序）</CardTitle>
              <div className="overflow-x-auto">
                <table className="w-full text-[10px] tabular-nums">
                  <thead>
                    <tr className="text-muted-foreground border-b">
                      <th className="py-1 text-left font-medium">情景</th>
                      <th className="py-1 text-right font-medium">敞口前</th>
                      <th className="py-1 text-right font-medium">敞口后</th>
                      <th className="py-1 text-right font-medium">P&L</th>
                      <th className="py-1 text-right font-medium">P&L %</th>
                      <th className="py-1 text-right font-medium">最差持仓</th>
                      <th className="py-1 text-center font-medium">击穿</th>
                    </tr>
                  </thead>
                  <tbody>
                    {[...report.scenario_results]
                      .sort((a, b) => a.total_pnl_pct - b.total_pnl_pct)
                      .map((s) => (
                        <tr key={s.scenario_name} className="border-t border-border/30">
                          <td className="py-1 font-mono truncate max-w-[180px]" title={s.scenario_description}>
                            {s.scenario_name}
                          </td>
                          <td className="py-1 text-right font-mono">{fmtAmt(s.total_exposure_before)}</td>
                          <td className="py-1 text-right font-mono">{fmtAmt(s.total_exposure_after)}</td>
                          <td className={cn('py-1 text-right font-mono', s.total_pnl >= 0 ? 'text-up' : 'text-down')}>
                            {fmtAmt(s.total_pnl)}
                          </td>
                          <td className={cn('py-1 text-right font-mono', s.total_pnl_pct >= 0 ? 'text-up' : 'text-down')}>
                            {fmtPct(s.total_pnl_pct * 100)}
                          </td>
                          <td className="py-1 text-right font-mono text-down">
                            {s.worst_position
                              ? `${s.worst_position.instrument_id} ${fmtPct(s.worst_position.pnl_pct * 100)}`
                              : '—'}
                          </td>
                          <td className="py-1 text-center">
                            {s.breach_threshold ? (
                              <Badge variant="destructive" className="h-4 text-[8px]">击穿</Badge>
                            ) : (
                              <Badge variant="success" className="h-4 text-[8px]">通过</Badge>
                            )}
                          </td>
                        </tr>
                      ))}
                  </tbody>
                </table>
              </div>
            </CardHeader>
          </Card>
        </>
      )}

      {!report && (
        <div className="flex h-32 items-center justify-center text-[11px] text-muted-foreground">
          点击"运行压测"开始
        </div>
      )}
    </div>
  )
}


export function RiskView() {
  const [activeTab, setActiveTab] = useState<RiskTab>(() => consumeRiskTab('metrics'))

  useEffect(() => {
    function onTabIntent(e: Event) {
      const tab = (e as CustomEvent<{ tab?: RiskTab }>).detail?.tab
      if (!tab) return
      setActiveTab(tab)
      consumeRiskTab(tab)
    }
    window.addEventListener(RISK_TAB_EVENT, onTabIntent)
    return () => window.removeEventListener(RISK_TAB_EVENT, onTabIntent)
  }, [])

  const dashboard = useAppStore((s) => s.dashboard)
  const positions = useAppStore((s) => s.positions)
  const quotes = useAppStore((s) => s.quotes)
  // Kill Switch 执行后立即触发 fetchSummary 刷新 (effect 内赋值, 避免 cascading render)
  const refreshSummaryRef = useRef<() => Promise<void>>(async () => {})
  const [limits, setLimits] = useState<RiskLimits>(loadLimits)
  // C3 修复 (2026-08-07)：风险摘要由 WS 'risk' 频道 1Hz 推送进 store（与
  // /api/risk/summary 同一后端实现），不再 5s 盲轮询；mount / WS 重连时
  // 补一次 REST 暖场。Engine 离线无 dashboard tick 时 riskSummary 为 null，
  // view 自动退到本地估算（localExposure）。
  const summary = useAppStore((s) => s.riskSummary)
  const riskSummaryUpdatedAt = useAppStore((s) => s.riskSummaryUpdatedAt)
  const connected = useAppStore((s) => s.connected)
  const [summaryError, setSummaryError] = useState<string | null>(null)
  const [varError, setVarError] = useState<string | null>(null)
  const [varHistory, setVarHistory] = useState<VarHistoryPoint[]>([])
  const [report, setReport] = useState<FullRiskReport | null>(null)
  const [reportLoading, setReportLoading] = useState(false)
  // XFU-110 (2026-08-19): Engine 崩溃而 web_monitor 存活时 WS risk 1Hz 流断而
  // connected 恒 true、riskSummary 保留最后一帧 —— 旧 badge 持续声称「后端实时」。
  // 5s tick + 10s 陈旧阈值把断流显性化（1Hz 流正常时阈值宽松不误报）。
  const [nowTick, setNowTick] = useState(() => Date.now())
  useEffect(() => {
    const id = setInterval(() => setNowTick(Date.now()), 5_000)
    return () => clearInterval(id)
  }, [])
  const RISK_STALE_MS = 10_000
  const summaryStale =
    summary != null && riskSummaryUpdatedAt > 0 && nowTick - riskSummaryUpdatedAt > RISK_STALE_MS

  function updateLimit<K extends keyof RiskLimits>(k: K, v: number) {
    const next = { ...limits, [k]: v }
    setLimits(next)
    saveLimits(next)
  }

  // 拉取实时风险摘要（REST 暖场/校正；实时流走 WS 'risk' 频道）
  useEffect(() => {
    let active = true
    async function fetchSummary() {
      try {
        const { data, ok } = await fetchWithAuth<RiskSummaryData | { error: string }>('/api/risk/summary')
        if (!active) return
        if (ok && data && !('error' in data)) {
          useAppStore.getState().setRiskSummary(data as RiskSummaryData)
          setSummaryError(null)
        } else if (data && 'error' in data) {
          setSummaryError(String((data as { error: string }).error))
        } else {
          // XFU-125 (R-cand-4): summary 非 null 时数字仍是上一轮 WS 推的陈旧后端值,
          // 文案声称「已切换至本地估算」与 badge「后端实时」同屏自相矛盾 —— 如实标注陈旧
          setSummaryError(
            useAppStore.getState().riskSummary != null
              ? '后端未就绪，当前显示为最后收到的后端数据（可能陈旧）'
              : '后端未就绪，已切换至本地估算',
          )
        }
      } catch {
        if (active) {
          setSummaryError(
            useAppStore.getState().riskSummary != null
              ? '网络错误，当前显示为最后收到的后端数据（可能陈旧）'
              : '网络错误，已切换至本地估算',
          )
        }
      }
    }
    // 暴露给 Kill Switch onExecuted — 执行后立即刷新风控摘要, 不必等下轮 WS 推送
    refreshSummaryRef.current = fetchSummary
    fetchSummary()
    return () => {
      active = false
      refreshSummaryRef.current = async () => {}
    }
  }, [connected])

  // 拉取 VaR 历史
  useEffect(() => {
    let active = true
    async function fetchVar() {
      try {
        const { data, ok } = await fetchWithAuth<{ var_history: VarHistoryPoint[] } | { error: string }>(
          `/api/risk/var-history?confidence=${limits.varConfidence}&window=100`
        )
        if (!active) return
        if (!ok || !data) {
          setVarError('VaR 历史数据不可用')
          return
        }
        if ('var_history' in data && Array.isArray(data.var_history)) {
          setVarHistory(data.var_history)
          setVarError(null)
        }
      } catch {
        // P3 修复：无权益曲线/后端不可达时给出可见提示，不再静默
        if (active) setVarError('VaR 历史数据不可用')
      }
    }
    fetchVar()
    const id = setInterval(fetchVar, 30000)
    return () => { active = false; clearInterval(id) }
  }, [limits.varConfidence])

  // 本地降级计算（后端不可达时使用）
  const localExposure = useMemo(() => {
    const equity = dashboard?.total_equity ?? 0
    const items = positions.map((p) => {
      const q = quotes.get(p.instrument_id)
      const px = (q?.last_price != null && Number.isFinite(q.last_price)) ? q.last_price : (p.avg_entry_price != null && Number.isFinite(p.avg_entry_price)) ? p.avg_entry_price : 0
      const mv = (p.quantity || 0) * px
      const isLong = p.side === 'LONG' || p.side === 'BUY_LONG'
      return { id: p.instrument_id, side: p.side, mv, isLong, pnl: p.unrealized_pnl ?? 0 }
    })
    const long = items.filter((i) => i.isLong).reduce((s, i) => s + i.mv, 0)
    const short = items.filter((i) => !i.isLong).reduce((s, i) => s + i.mv, 0)
    return { equity, long, short, gross: long + short, net: long - short, items }
  }, [positions, quotes, dashboard?.total_equity])

  // 统一视图 —— summary 优先，缺失时退到 localExposure
  const view = useMemo(() => {
    if (summary) {
      const equity = summary.account.equity
      const hasEq = equity > 0
      return {
        source: 'backend' as const,
        equity,
        hasEq,
        balance: summary.account.balance,
        long: summary.positions.long_exposure,
        short: summary.positions.short_exposure,
        gross: summary.positions.gross_exposure,
        net: summary.positions.net_exposure,
        margin: summary.positions.total_margin,
        marginPct: summary.positions.margin_ratio_pct,
        netExposurePct: summary.positions.net_exposure_pct,
        unrealized: summary.positions.total_unrealized_pnl,
        realized: summary.positions.total_realized_pnl,
        totalPnl: summary.positions.total_pnl,
        dailyLoss: summary.account.daily_loss,
        breakdown: summary.positions.breakdown.map((b) => ({
          id: b.instrument_id,
          side: b.side,
          mv: b.market_value,
          isLong: b.side === 'LONG' || b.side === 'BUY_LONG',
          pnl: b.unrealized_pnl,
        })),
      }
    }
    return {
      source: 'local' as const,
      equity: localExposure.equity,
      hasEq: localExposure.equity > 0,
      balance: localExposure.equity,
      long: localExposure.long,
      short: localExposure.short,
      gross: localExposure.gross,
      net: localExposure.net,
      margin: positions.reduce((s, p) => s + (p.margin_used || 0), 0),
      marginPct: localExposure.equity > 0 ? (positions.reduce((s, p) => s + (p.margin_used || 0), 0) / localExposure.equity) * 100 : 0,
      netExposurePct: localExposure.equity > 0 ? (localExposure.net / localExposure.equity) * 100 : 0,
      unrealized: positions.reduce((s, p) => s + (p.unrealized_pnl ?? 0), 0),
      realized: positions.reduce((s, p) => s + (p.realized_pnl ?? 0), 0),
      totalPnl: positions.reduce((s, p) => s + (p.unrealized_pnl ?? 0) + (p.realized_pnl ?? 0), 0),
      dailyLoss: 0,
      breakdown: localExposure.items,
    }
  }, [summary, localExposure, positions])

  const concentration = useMemo(() => {
    const total = view.gross || 1
    const sorted = [...view.breakdown].sort((a, b) => b.mv - a.mv)
    return sorted.slice(0, 10).map((i) => ({ ...i, pct: (i.mv / total) * 100 }))
  }, [view])

  // VaR：优先用后端 var-history 最后一点；否则退到本地估算
  const var95 = useMemo(() => {
    if (varHistory.length > 0) {
      const last = varHistory[varHistory.length - 1]
      return { var: last.var, cvar: last.cvar, n: varHistory.length, source: 'backend' as const }
    }
    const rets = returnsFromEquity(dashboard?.equity_curve ?? [])
    if (rets.length < 30) return { var: 0, cvar: 0, n: rets.length, source: 'local' as const }
    const tailRisk = historicalTailRisk(rets, limits.varConfidence)
    return {
      var: tailRisk.var * (view.equity || 0),
      cvar: tailRisk.cvar * (view.equity || 0),
      n: rets.length,
      source: 'local' as const,
    }
  }, [varHistory, dashboard?.equity_curve, limits.varConfidence, view.equity])

  const stress = useMemo(() => {
    const scenarios = [
      { label: '市场跌 1%', shock: -0.01 },
      { label: '市场跌 3%', shock: -0.03 },
      { label: '市场跌 5%', shock: -0.05 },
      { label: '市场跌 10%（黑天鹅）', shock: -0.10 },
      { label: '市场涨 5%', shock: 0.05 },
    ]
    return scenarios.map((s) => ({
      ...s,
      pnl: view.long * s.shock + view.short * (-s.shock),
      after: view.equity + view.long * s.shock + view.short * (-s.shock),
    }))
  }, [view])

  const exposurePct = view.hasEq ? (view.gross / view.equity) * 100 : 0
  const dailyLossPct = view.hasEq ? (view.totalPnl / view.equity) * 100 : 0
  const mdd = useMemo(() => maxDrawdown(dashboard?.equity_curve ?? []).dd * 100, [dashboard?.equity_curve])

  const breaches = useMemo(() => {
    const out: { label: string; severity: 'warn' | 'breach'; detail: string }[] = []
    // P3 修复：限额为 0 表示未配置/输入清空，跳过对应预警，避免空输入瞬间触发整版误警报
    if (limits.maxExposurePct > 0) {
      if (exposurePct > limits.maxExposurePct) out.push({ label: '总敞口超限', severity: 'breach', detail: `${exposurePct.toFixed(1)}% > ${limits.maxExposurePct}%` })
      else if (exposurePct > limits.maxExposurePct * 0.8) out.push({ label: '总敞口接近限额', severity: 'warn', detail: `${exposurePct.toFixed(1)}% / ${limits.maxExposurePct}%` })
    }
    if (limits.maxMarginPct > 0) {
      if (view.marginPct > limits.maxMarginPct) out.push({ label: '保证金超限', severity: 'breach', detail: `${view.marginPct.toFixed(1)}% > ${limits.maxMarginPct}%` })
      else if (view.marginPct > limits.maxMarginPct * 0.8) out.push({ label: '保证金接近限额', severity: 'warn', detail: `${view.marginPct.toFixed(1)}% / ${limits.maxMarginPct}%` })
    }
    if (limits.maxSinglePosPct > 0) {
      for (const c of concentration) {
        if (c.pct > limits.maxSinglePosPct) {
          out.push({ label: `单一持仓集中度过高: ${c.id}`, severity: 'breach', detail: `${c.pct.toFixed(1)}% > ${limits.maxSinglePosPct}%` })
          break
        }
      }
    }
    // F-046: summary.positions.total_pnl 是持仓事件浮盈亏+已实现之和（非当日口径，
    // 见 risk_summary.py:62-74；account.daily_loss 因引擎心跳缺键恒 0），
    // 标签如实改为「持仓盈亏占权益」，避免与 Pre-Trade 守卫的日内亏损口径混淆
    if (limits.maxDailyLossPct > 0 && dailyLossPct < -limits.maxDailyLossPct) out.push({ label: '持仓盈亏占权益超限', severity: 'breach', detail: `${dailyLossPct.toFixed(2)}% < -${limits.maxDailyLossPct}%` })
    return out
  }, [exposurePct, view.marginPct, dailyLossPct, concentration, limits])

  const generateReport = useCallback(async () => {
    setReportLoading(true)
    try {
      const { data, ok } = await fetchWithAuth<{ success: boolean; report: FullRiskReport }>(
        `/api/risk/report?confidence=${limits.varConfidence}`
      )
      if (!ok || !data?.report) {
        toast.error('风险报告生成失败')
        return
      }
      setReport(data.report)
      toast.success('风险报告已生成')
    } catch {
      toast.error('网络错误')
    } finally {
      setReportLoading(false)
    }
  }, [limits.varConfidence])

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <ShieldAlert className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">风险监控</span>
        {/* XFU-110: 三态徽章 —— 后端实时 / 数据陈旧（断流但保留最后一帧）/ 本地估算 */}
        {summaryStale ? (
          <Badge variant="warning" className="text-[8px] h-4 gap-1" title={`最后更新 ${new Date(riskSummaryUpdatedAt).toLocaleTimeString('zh-CN', { timeZone: 'Asia/Shanghai',  hour12: false })}（WS risk 流中断 >10s）`}>
            <WifiOff className="h-2.5 w-2.5" />
            数据陈旧 · {new Date(riskSummaryUpdatedAt).toLocaleTimeString('zh-CN', { timeZone: 'Asia/Shanghai',  hour12: false })}
          </Badge>
        ) : (
          <Badge variant={view.source === 'backend' ? 'success' : 'warning'} className="text-[8px] h-4 gap-1">
            {view.source === 'backend' ? <Wifi className="h-2.5 w-2.5" /> : <WifiOff className="h-2.5 w-2.5" />}
            {view.source === 'backend' ? '后端实时' : '本地估算'}
          </Badge>
        )}
        {summaryError && <span className="font-mono text-[10px] text-amber-500">{summaryError}</span>}
        <span className="ml-auto font-mono text-[10px] text-muted-foreground">
          WS risk · 1Hz{summaryStale ? ' · 断流' : ''}
        </span>
      </div>

      <Tabs value={activeTab} onValueChange={(v) => setActiveTab(v as RiskTab)} className="flex flex-1 flex-col overflow-hidden">
        <TabsList className="mx-3 mt-2 w-auto justify-start">
          <TabsTrigger value="metrics" className="text-[11px] gap-1"><Gauge className="h-3 w-3" />风险指标</TabsTrigger>
          <TabsTrigger value="guards" className="text-[11px] gap-1"><ShieldAlert className="h-3 w-3" />Pre-Trade 守卫</TabsTrigger>
          <TabsTrigger value="stress" className="text-[11px] gap-1"><FlaskConical className="h-3 w-3" />情景压测</TabsTrigger>
        </TabsList>

        <TabsContent value="metrics" className="flex-1 overflow-auto p-4 space-y-4 mt-0">
        {breaches.length > 0 && (
          <Card className={cn('border-l-4', breaches.some((b) => b.severity === 'breach') ? 'border-l-destructive bg-destructive/5' : 'border-l-amber-500 bg-amber-500/5')}>
            <CardHeader className="space-y-2 p-3">
              <div className="flex items-center gap-2">
                <TriangleAlert className={cn('h-4 w-4', breaches.some((b) => b.severity === 'breach') ? 'text-destructive' : 'text-amber-500')} />
                <CardTitle className="text-xs">风险预警 ({breaches.length})</CardTitle>
              </div>
              <ul className="space-y-1 text-[11px]">
                {breaches.map((b) => (
                  <li key={`${b.label}-${b.severity}`} className="flex items-center gap-2">
                    <span className={cn('rounded px-1.5 py-0.5 text-[9px] font-semibold', b.severity === 'breach' ? 'bg-destructive/20 text-destructive' : 'bg-amber-500/20 text-amber-600')}>
                      {b.severity === 'breach' ? '突破' : '警戒'}
                    </span>
                    <span>{b.label}</span>
                    <span className="ml-auto font-mono text-muted-foreground">{b.detail}</span>
                  </li>
                ))}
              </ul>
            </CardHeader>
          </Card>
        )}

        <div className="grid grid-cols-2 gap-3 md:grid-cols-3 lg:grid-cols-6">
          {[
            { label: '总权益', value: view.hasEq ? fmtAmt(view.equity) : '—', cls: '', icon: ShieldCheck },
            { label: '总敞口', value: fmtAmt(view.gross), cls: '', sub: view.hasEq ? `${exposurePct.toFixed(1)}%` : '', icon: Gauge },
            { label: '净敞口', value: fmtAmt(view.net), cls: view.net >= 0 ? 'text-up' : 'text-down', sub: view.hasEq ? `${view.netExposurePct.toFixed(1)}%` : '', icon: Activity },
            {
              label: '保证金占用',
              // F-047: margin_used 发布链恒 0（A 股/CTP 均未上报，见 C 组预审报告）→
              // margin_ratio_pct 恒 0；有持仓却恒 0 时显式提示，避免把缺数据误读为「无杠杆风险」
              value: view.margin === 0 && view.breakdown.length > 0 ? '—' : fmtPct(view.marginPct),
              cls: view.marginPct > limits.maxMarginPct * 0.8 ? 'text-amber-500' : '',
              sub: view.margin === 0 && view.breakdown.length > 0 ? '暂无数据（margin 未上报）' : fmtAmt(view.margin),
              icon: Gauge,
            },
            {
              label: 'VaR（' + (limits.varConfidence * 100).toFixed(0) + '%）',
              value: var95.n >= 30 ? fmtAmt(var95.var) : '—',
              cls: 'text-amber-500',
              sub: varError ?? (var95.n >= 30 ? `${var95.n} 期 · ${var95.source === 'backend' ? '后端' : '本地'}` : '不足 30 期'),
              icon: TriangleAlert,
            },
            { label: '最大回撤', value: fmtPct(mdd), cls: 'text-down', icon: TriangleAlert },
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
                  {c.sub && <p className="text-[9px] text-muted-foreground">{c.sub}</p>}
                </CardHeader>
              </Card>
            )
          })}
        </div>

        <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
          <Card>
            <CardHeader className="space-y-2 p-3">
              <CardTitle className="text-xs">集中度（Top 10 持仓占比）</CardTitle>
              {concentration.length === 0 ? (
                <div className="text-[11px] text-muted-foreground">暂无持仓</div>
              ) : concentration.map((c) => (
                <div key={c.id} className="space-y-0.5">
                  <div className="flex items-center justify-between text-[10px]">
                    <span className="truncate">
                      <span className="font-mono">{c.id}</span>
                      <span className="ml-1 text-muted-foreground">{getInstrumentName(c.id)}</span>
                    </span>
                    <span className="font-mono">{c.pct.toFixed(1)}%</span>
                  </div>
                  <div className="h-1.5 overflow-hidden rounded-full bg-muted">
                    <div
                      className={cn('h-full', c.pct > limits.maxSinglePosPct ? 'bg-destructive' : c.pct > limits.maxSinglePosPct * 0.8 ? 'bg-amber-500' : c.isLong ? 'bg-up' : 'bg-down')}
                      style={{ width: `${Math.min(c.pct, 100)}%` }}
                    />
                  </div>
                </div>
              ))}
            </CardHeader>
          </Card>

          <Card>
            <CardHeader className="space-y-2 p-3">
              <CardTitle className="text-xs">VaR 历史曲线（{(limits.varConfidence * 100).toFixed(0)}%，滚动 100 期）</CardTitle>
              <VarSparkline data={varHistory} />
              <div className="flex items-center gap-3 text-[10px] text-muted-foreground">
                <span><span className="inline-block h-0.5 w-3 bg-amber-500" /> VaR</span>
                <span><span className="inline-block h-0.5 w-3 border-t border-dashed border-destructive" /> CVaR</span>
                <span className="ml-auto font-mono">{varHistory.length} 期</span>
              </div>
              <CardTitle className="text-xs pt-2">压力测试（市场冲击场景）</CardTitle>
              <table className="w-full text-[10px] tabular-nums">
                <thead>
                  <tr className="text-muted-foreground">
                    <th className="py-1 text-left font-medium">情景</th>
                    <th className="py-1 text-right font-medium">PnL 影响</th>
                    <th className="py-1 text-right font-medium">权益变化</th>
                    <th className="py-1 text-right font-medium">权益占比</th>
                  </tr>
                </thead>
                <tbody>
                  {stress.map((s) => {
                    const pct = view.hasEq ? (s.pnl / view.equity) * 100 : 0
                    return (
                      <tr key={s.label} className="border-t border-border/30">
                        <td className="py-1">{s.label}</td>
                        <td className={cn('py-1 text-right font-mono', s.pnl >= 0 ? 'text-up' : 'text-down')}>{fmtAmt(s.pnl)}</td>
                        <td className={cn('py-1 text-right font-mono', s.pnl >= 0 ? 'text-up' : 'text-down')}>{fmtAmt(s.after)}</td>
                        <td className={cn('py-1 text-right font-mono', pct >= 0 ? 'text-up' : 'text-down')}>{fmtPct(pct)}</td>
                      </tr>
                    )
                  })}
                </tbody>
              </table>
            </CardHeader>
          </Card>
        </div>

        <FullReportCard
          report={report}
          loading={reportLoading}
          onGenerate={generateReport}
          confidence={limits.varConfidence}
        />

        <EmergencyStopButton onExecuted={() => { void refreshSummaryRef.current() }} />

        <Card>
          <CardHeader className="space-y-2 p-3">
            <CardTitle className="text-xs">风险限额（本地配置 · 实时刷新）</CardTitle>
            <div className="grid grid-cols-2 gap-x-4 gap-y-2 text-[11px] md:grid-cols-5">
              {([
                ['最大总敞口 %', 'maxExposurePct'],
                ['最大保证金 %', 'maxMarginPct'],
                ['单一持仓 %', 'maxSinglePosPct'],
                ['盈亏占权益 %', 'maxDailyLossPct'],
                ['VaR 置信度', 'varConfidence'],
              ] as const).map(([label, key]) => (
                <label key={key} className="flex flex-col gap-1">
                  <span className="text-muted-foreground">{label}</span>
                  <Input
                    type="number"
                    step={key === 'varConfidence' ? 0.01 : 1}
                    min={0}
                    max={key === 'varConfidence' ? 0.999 : 1000}
                    value={limits[key]}
                    onChange={(e) => { const v = parseNumberInput(e.target.value); updateLimit(key, Number.isFinite(v) ? v : 0) }}
                    className="h-7 font-mono text-[11px]"
                  />
                </label>
              ))}
            </div>
            <p className="text-[10px] text-muted-foreground">
              限额仅在本浏览器生效，用于 UI 预警。真实的 Engine 风控由后端熔断器 / 价格保护强制执行（见上方"风险预警"）。
            </p>
          </CardHeader>
        </Card>
        </TabsContent>

        <TabsContent value="guards" className="flex-1 overflow-auto mt-0">
          <GuardsTab />
        </TabsContent>

        <TabsContent value="stress" className="flex-1 overflow-auto mt-0">
          <StressTestTab positions={view.breakdown} />
        </TabsContent>
      </Tabs>
    </div>
  )
}
