import { useMemo } from 'react'
import { Wallet, TrendingUp, Briefcase, ListChecks, Bot, Radio, DollarSign, Percent, BarChart3, Download, LayoutGrid, Cpu, MemoryStick, Clock, TriangleAlert } from 'lucide-react'
import { useAppStore } from '@/stores/app'
import { resolveDashboardCache } from '@/lib/dashboardCache'
import { Button } from '@/components/ui/button'
import { EquityCurveChart } from '@/components/layouts/EquityCurveChart'
import { Sparkline } from '@/components/common/Sparkline'
import type { AppView } from '@/components/Sidebar.routes'
import { fmtAmt, fmtPnl, fmtPct } from '@/lib/format'
import { cn } from '@/lib/utils'
import { exportToCSV } from '@/lib/export'
import { toast } from 'sonner'
import { useClock } from '@/hooks/useClock'

function safePnl(v: number | null | undefined): string {
  if (v == null || !isFinite(v)) return '—'
  return fmtPnl(v)
}

/** 账户接入 banner 明细文案（含缓存 / 未配置 profile / 已配但客户端未连三种口径）。 */
function accountBannerDetail(args: {
  showStale: boolean
  staleLabel: string
  traderReason: string
  bigqmtSourceLabel: string
}): string {
  const tail = '行情、K 线与策略不受影响。'
  const reasonNote =
    args.traderReason === 'trader_client_disconnected'
      ? `launcher 已解析到大QMT执行 profile（来源：${args.bigqmtSourceLabel}），但引擎未挂上交易执行客户端。`
      : args.traderReason === 'trader_not_configured'
        ? 'launcher 启动期在进程环境 / .env / HKCU 用户环境 / 用户状态根均未解析到大QMT执行 profile。'
        : ''
  if (args.showStale) {
    const asOf = args.staleLabel ? `（截至 ${args.staleLabel}）` : ''
    return `引擎当前没有挂上交易执行客户端。${reasonNote}总权益 / 可用资金 / 持仓 / 浮动盈亏显示最近一次已知数据${asOf}，交易客户端恢复接入后会自动覆盖。请确认交易账号已配置（大QMT 部署需设置 BIGQMT_CONFIG 并启动执行桥 / MiniQMT 部署需登录交易端）后重启终端；${tail}`
  }
  if (args.traderReason === 'trader_not_configured') {
    return `launcher 启动期在进程环境 / .env / HKCU 用户环境 / 用户状态根均未解析到大QMT执行 profile，本次引擎以 data-only 启动，总权益 / 可用资金 / 持仓 / 浮动盈亏没有数据源，因此显示「—」。请配置 BIGQMT_CONFIG（或在 STATE 根放置 account_id 匹配的 bigqmt_profile*.toml）并重启终端；${tail}`
  }
  if (args.traderReason === 'trader_client_disconnected') {
    return `已解析到大QMT执行 profile（来源：${args.bigqmtSourceLabel}），但引擎未挂上交易执行客户端（执行桥/客户端未连接），总权益 / 可用资金 / 持仓 / 浮动盈亏没有数据源，因此显示「—」。请确认大QMT 执行桥已启动并登录后重启终端；${tail}`
  }
  return `引擎当前没有挂上交易执行客户端，总权益 / 可用资金 / 持仓 / 浮动盈亏没有数据源，因此显示「—」。请确认交易账号已配置（大QMT 部署需设置 BIGQMT_CONFIG 并启动执行桥 / MiniQMT 部署需登录交易端）后重启终端；${tail}`
}

/** launcher 启动期留痕的 bigqmt_source → 中文来源说明（banner 归因用）。 */
const BIGQMT_SOURCE_LABELS: Record<string, string> = {
  env: '进程环境变量',
  hkcu: 'HKCU 用户环境回退',
  state_profile: 'STATE 根 profile 自动发现',
  none: '无',
}

interface Props {
  /** 顶层路由跳转（首页挂「市场概览」入口；独立页承担榜单阅读） */
  onNavigate?: (view: AppView) => void
}

/**
 * 首页仪表盘（2026-12-09 用户裁决：更紧凑 + 权益曲线完整展示 + 市场概览移出）
 *
 * 布局契约（`.trae/rules/frontend_layout.md`）：
 *   - 页面根壳锁视口，正文恰好一个滚动容器；旧实现的 KPI 网格自带一层内层滚动区，
 *     与根壳 `overflow-hidden` 叠加后把权益曲线挤到 180px 并在底部溢出（现场截图：
 *     榜单压住曲线坐标轴）。现在全部内容走同一个滚动容器，曲线高度由
 *     `--dash-equity-h` 决定（图表高度禁写死像素）。
 *   - 权益曲线紧贴 KPI 之后，`--dash-equity-h` 下限 240px，保证首屏完整可见。
 */
export function DashboardView({ onNavigate }: Props) {
  const dashboard = useAppStore((s) => s.dashboard)
  const positions = useAppStore((s) => s.positions)
  const quotes = useAppStore((s) => s.quotes)
  const systemMetrics = useAppStore((s) => s.systemMetrics)
  const cashHistory = useAppStore((s) => s.cashHistory)
  const cpuHistory = useAppStore((s) => s.cpuHistory)
  const memHistory = useAppStore((s) => s.memHistory)
  const latencyHistory = useAppStore((s) => s.latencyHistory)
  const { clock: timeStr, date: dateStr } = useClock()

  // ── last-known-good 缓存展示（2026-12-03 用户现场）─────────────────────────
  // 后端在 live 资金字段缺失时回填缓存并标 stale=true + as_of；一旦 WS 推来更新的
  // 资金快照（fund_as_of 晚于缓存 as_of）即视为已恢复，徽标自动消失，避免恢复后
  // 还长期挂着「缓存」标记。缓存持仓仅在实时持仓为空且 stale 时兜底「浮动盈亏」。
  const {
    showStale: showStaleBadge,
    asOfLabel: staleAsOfLabel,
    cachedPositions,
    traderReason,
    bigqmtSource,
  } = useMemo(() => resolveDashboardCache(dashboard, positions), [dashboard, positions])
  const effectivePositions = cachedPositions.length > 0 ? cachedPositions : positions
  // launcher 启动期留痕透传：区分「未配置可用执行 profile」与「profile 已配但客户端未连」。
  const bigqmtSourceLabel = BIGQMT_SOURCE_LABELS[bigqmtSource] ?? '未知来源'

  const pnlAnalysis = useMemo(() => {
    const totalUnrealized = effectivePositions.reduce((s, p) => s + (p.unrealized_pnl ?? 0), 0)
    const totalRealized = effectivePositions.reduce((s, p) => s + (p.realized_pnl ?? 0), 0)
    const longPnl = effectivePositions.filter((p) => p.side === 'LONG' || p.side === 'BUY_LONG').reduce((s, p) => s + (p.unrealized_pnl ?? 0), 0)
    const shortPnl = effectivePositions.filter((p) => p.side === 'SHORT' || p.side === 'SELL_SHORT').reduce((s, p) => s + (p.unrealized_pnl ?? 0), 0)
    const longCount = effectivePositions.filter((p) => p.side === 'LONG' || p.side === 'BUY_LONG').length
    const shortCount = effectivePositions.filter((p) => p.side === 'SHORT' || p.side === 'SELL_SHORT').length
    const winCount = effectivePositions.filter((p) => (p.unrealized_pnl || 0) > 0).length
    const totalMargin = effectivePositions.reduce((s, p) => s + (p.margin_used || 0), 0)
    return { totalUnrealized, totalRealized, longPnl, shortPnl, longCount, shortCount, winCount, totalMargin, winRate: effectivePositions.length > 0 ? (winCount / effectivePositions.length) * 100 : 0 }
  }, [effectivePositions])

  const riskExposure = useMemo(() => {
    const totalMargin = effectivePositions.reduce((s, p) => s + (p.margin_used || 0), 0)
    const marketValue = (p: (typeof effectivePositions)[number]) => {
      const q = quotes.get(p.instrument_id)
      const marketPrice = (q?.last_price != null && Number.isFinite(q.last_price)) ? q.last_price : (p.avg_entry_price != null && Number.isFinite(p.avg_entry_price)) ? p.avg_entry_price : 0
      return (p.quantity || 0) * marketPrice
    }
    const totalExposure = effectivePositions.reduce((s, p) => s + marketValue(p), 0)
    const equity = dashboard?.total_equity
    const hasEquity = equity != null && equity > 0 && isFinite(equity)
    const longExposure = effectivePositions.filter((p) => p.side === 'LONG' || p.side === 'BUY_LONG').reduce((s, p) => s + marketValue(p), 0)
    const shortExposure = effectivePositions.filter((p) => p.side === 'SHORT' || p.side === 'SELL_SHORT').reduce((s, p) => s + marketValue(p), 0)
    const exposurePct = hasEquity && Number.isFinite(totalExposure) ? (totalExposure / equity) * 100 : 0
    const marginPct = hasEquity && Number.isFinite(totalMargin) ? (totalMargin / equity) * 100 : 0
    // J-014: 未 clamp 的多空占比, 供占比条按合计归一 (合计可能 >100%: 杠杆/双边持仓)
    const longPct = hasEquity && Number.isFinite(longExposure) ? (longExposure / equity) * 100 : 0
    const shortPct = hasEquity && Number.isFinite(shortExposure) ? (shortExposure / equity) * 100 : 0
    return { totalMargin, totalExposure, equity: hasEquity ? equity : 0, hasEquity, longExposure, shortExposure, longPct: Number.isFinite(longPct) ? longPct : 0, shortPct: Number.isFinite(shortPct) ? shortPct : 0, exposurePct: Number.isFinite(exposurePct) ? exposurePct : 0, marginPct: Number.isFinite(marginPct) ? marginPct : 0 }
  }, [effectivePositions, quotes, dashboard?.total_equity])

  const riskWarning = useMemo(() => {
    const maxExposurePct = 200
    const maxMarginPct = 80
    const exposureWarning = riskExposure.exposurePct > maxExposurePct * 0.8
    const marginWarning = riskExposure.marginPct > maxMarginPct * 0.8
    return { exposureWarning, marginWarning, maxExposurePct, maxMarginPct }
  }, [riskExposure])

  const pnlColor = useMemo(() => dashboard?.total_pnl == null ? '' : dashboard.total_pnl > 0 ? 'text-up' : dashboard.total_pnl < 0 ? 'text-down' : '', [dashboard])

  // equity_curve 后端推送的 60 点序列：拆出 value（总权益）和 pnl（总盈亏）两条 sparkline
  // 同步留 timestamps，让 hover tooltip 显示真实时间
  const { equityValueSpark, equityPnlSpark, equityTimestamps, equityPointCount, latestEquity } = useMemo(() => {
    const curve = dashboard?.equity_curve ?? []
    return {
      equityValueSpark: curve.map((p) => p.value).filter((v) => Number.isFinite(v)),
      equityPnlSpark: curve.map((p) => p.pnl).filter((v) => Number.isFinite(v)),
      equityTimestamps: curve.map((p) => p.time),
      equityPointCount: curve.length,
      latestEquity: curve.length > 0 && Number.isFinite(curve[curve.length - 1]?.value) ? curve[curve.length - 1].value : null,
    }
  }, [dashboard?.equity_curve])

  type CardSpec = {
    label: string
    value: string
    hint: string
    color: string
    icon: typeof Wallet
    /** sparkline 数据（≥2 才画）*/
    spark?: number[]
    /** sparkline 色调；不传走 'auto' 按起末判断 */
    sparkTone?: 'auto' | 'up' | 'down' | 'neutral'
    /** 起点参考线（baseline 虚线）—— PnL 用 0 */
    sparkBaseline?: number
    /** sparkline hover tooltip 用的时间戳数组（与 spark 同长） */
    sparkTimestamps?: number[]
    /** sparkline hover tooltip 数字格式化（默认 toFixed(2)） */
    sparkFormatValue?: (v: number) => string
  }

  // DQ-XTA-8: 资金新鲜度 —— 纯渲染推导 (无 Date.now/hook): fund_as_of (秒 epoch)
  // 与 store 的 lastDataUpdate (毫秒, 行情/订单驱动) 对比, 其他数据仍流动而资金
  // 停推 >10s 即判陈旧。整体断连由 WS WifiOff 横幅兜底。
  const lastDataUpdate = useAppStore((s) => s.lastDataUpdate)
  const fundAsOf = dashboard?.fund_as_of ?? 0
  const fundStale = lastDataUpdate > 0 && fundAsOf > 0 && lastDataUpdate / 1000 - fundAsOf > 10

  // 实盘账户接入状态（2026-12-02 修复）：WS 'dashboard' 的 Engine metrics 透出
  // trader_attached —— false 表示引擎没有挂上任何执行客户端（大QMT 交易桥未接通，
  // 或按 data-only 启动），此时资金/持仓/盈亏没有 live 数据源，必须**显式说明**
  // 接入状态与原因，而不是让总权益/可用资金只剩一个 '—' 让人以为 UI 坏了。
  // 2026-12-03：后端在断连时回填 last-known-good 缓存并标 stale，卡片显示缓存值；
  // 接入原因提示补充「当前为截至 HH:MM 的缓存数据」，banner 语义（账户未接入）不变。
  const traderAttached = dashboard?.trader_attached
  const accountDisconnected = traderAttached === false
  const staleSuffix = showStaleBadge
    ? staleAsOfLabel
      ? `（以下为截至 ${staleAsOfLabel} 的最近一次已知数据）`
      : '（以下为最近一次已知数据）'
    : ''
  const accountReason = accountDisconnected
    ? `实盘交易账户未接入：未挂上交易执行客户端${staleSuffix}`
    : ''
  const fundSnapshotPending = traderAttached === true && dashboard?.total_equity == null

  const cards = useMemo<CardSpec[]>(() => {
    if (!dashboard) return []
    // G4 修复 (2026-08): CPU/内存/延迟指标优先取 WS systemMetrics, 缺失时回退
    // REST /api/dashboard 内嵌字段 (后端已把 metrics collector 结果 merge 进
    // summary); 两路都无 → 明确降级文案"指标未采集"而非「—」(区分"零"与"无源").
    const fundHint = fundStale
      ? '不含挂单冻结 · 资金已陈旧（可能断连/停推）'
      : '不含挂单冻结（旧引擎回退 cash 含冻结）'
    const cpuVal = systemMetrics?.cpu_percent ?? dashboard.cpu_percent ?? null
    const memVal = systemMetrics?.memory_rss_mb ?? dashboard.memory_rss_mb ?? null
    const latVal = systemMetrics?.latency_p99_ns ?? dashboard.latency_p99_ns ?? null
    return [
      { label: '总权益', value: dashboard.total_equity != null ? fmtAmt(dashboard.total_equity) : '—', hint: accountReason || '账户净值（保证金+持仓市值）', color: '', icon: Wallet,
        spark: equityValueSpark, sparkTimestamps: equityTimestamps, sparkFormatValue: (v) => fmtAmt(v) },
      { label: '总盈亏', value: safePnl(dashboard.total_pnl), hint: '当日累计浮动盈亏', color: pnlColor, icon: TrendingUp,
        spark: equityPnlSpark, sparkBaseline: 0,
        sparkTimestamps: equityTimestamps,
        sparkFormatValue: (v) => fmtAmt(v),
        sparkTone: dashboard.total_pnl != null && dashboard.total_pnl > 0 ? 'up' : dashboard.total_pnl != null && dashboard.total_pnl < 0 ? 'down' : 'auto' },
      { label: '浮动盈亏', value: safePnl(pnlAnalysis.totalUnrealized), hint: showStaleBadge ? '当前持仓未实现盈亏（缓存数据）' : '当前持仓未实现盈亏', color: Number.isFinite(pnlAnalysis.totalUnrealized) && pnlAnalysis.totalUnrealized > 0 ? 'text-up' : Number.isFinite(pnlAnalysis.totalUnrealized) && pnlAnalysis.totalUnrealized < 0 ? 'text-down' : '', icon: DollarSign },
      { label: '已实现盈亏', value: safePnl(pnlAnalysis.totalRealized), hint: showStaleBadge ? '当日已平仓盈亏（缓存数据）' : '当日已平仓盈亏', color: Number.isFinite(pnlAnalysis.totalRealized) && pnlAnalysis.totalRealized > 0 ? 'text-up' : Number.isFinite(pnlAnalysis.totalRealized) && pnlAnalysis.totalRealized < 0 ? 'text-down' : '', icon: Percent },
      { label: '可用资金', value: dashboard.available_cash != null ? fmtAmt(dashboard.available_cash) : dashboard.cash != null ? fmtAmt(dashboard.cash) : '—', hint: accountReason || fundHint, color: fundStale ? 'text-warn' : '', icon: Wallet,
        spark: cashHistory, sparkTone: 'neutral' },
      { label: '在册持仓', value: dashboard.position_count != null ? String(dashboard.position_count) : '—', hint: '当前持有的不同标的数量', color: '', icon: Briefcase },
      { label: '挂单中', value: dashboard.pending_orders != null ? String(dashboard.pending_orders) : '—', hint: '已报未成交委托', color: '', icon: ListChecks },
      { label: '活跃策略', value: String(dashboard.active_strategies), hint: '运行中的策略实例', color: '', icon: Bot },
      { label: '行情订阅', value: String(dashboard.quote_count), hint: '当前接收行情的标的数', color: '', icon: Radio },
      { label: '今日订单', value: String(dashboard.orders_today ?? 0), hint: '今日提交的委托总数', color: '', icon: ListChecks },
      { label: 'CPU', value: cpuVal != null ? `${cpuVal.toFixed(1)}%` : '指标未采集', hint: '进程 CPU 使用率', color: cpuVal != null && cpuVal > 80 ? 'text-amber-500' : cpuVal == null ? 'text-muted-foreground' : '', icon: Cpu,
        spark: cpuHistory, sparkTone: 'neutral' },
      { label: '内存', value: memVal != null ? `${memVal.toFixed(0)} MB` : '指标未采集', hint: '进程 RSS 内存', color: memVal != null && memVal > 1536 ? 'text-amber-500' : memVal == null ? 'text-muted-foreground' : '', icon: MemoryStick,
        spark: memHistory, sparkTone: 'neutral' },
      { label: '延迟 P99', value: latVal != null ? `${(latVal / 1000).toFixed(0)} μs` : '指标未采集', hint: '行情回调 P99 延迟', color: latVal != null && latVal > 100000 ? 'text-destructive' : latVal == null ? 'text-muted-foreground' : '', icon: Clock,
        spark: latencyHistory, sparkTone: 'neutral' },
    ]
  }, [dashboard, pnlColor, pnlAnalysis, systemMetrics, equityValueSpark, equityPnlSpark, equityTimestamps, cashHistory, cpuHistory, memHistory, latencyHistory, fundStale, accountReason, showStaleBadge])

  const pnlDistribution = useMemo(() => {
    if (effectivePositions.length === 0) return null
    const buckets = [
      { label: '<-5%', min: -Infinity, max: -0.05 },
      { label: '-5~-2%', min: -0.05, max: -0.02 },
      { label: '-2~0%', min: -0.02, max: 0 },
      { label: '0~2%', min: 0, max: 0.02 },
      { label: '2~5%', min: 0.02, max: 0.05 },
      { label: '>5%', min: 0.05, max: Infinity },
    ]
    const avgCost = effectivePositions.filter((p) => p.avg_entry_price != null && p.avg_entry_price > 0 && p.quantity > 0)
    const bucketCounts = buckets.map((b) => {
      return avgCost.filter((p) => {
        const ap = p.avg_entry_price ?? 0
        const denominator = ap * p.quantity
        const ret = Number.isFinite(denominator) && denominator !== 0 ? (p.unrealized_pnl ?? 0) / denominator : 0
        return ret >= b.min && ret < b.max
      }).length
    })
    const maxCount = bucketCounts.reduce((m, c) => Math.max(m, c), 1)
    return { buckets, bucketCounts, maxCount }
  }, [effectivePositions])

  if (!dashboard) {
    return (
      <div className="flex h-full items-center justify-center text-sm text-muted-foreground">
        等待仪表盘数据…
      </div>
    )
  }

  const equityCurve = dashboard.equity_curve ?? []

  return (
    <div className="flex h-full flex-col overflow-hidden">
      {/* ── 工具栏（shrink-0，不参与滚动）────────────────────────────── */}
      <div className="flex shrink-0 items-center gap-2 border-b bg-card px-3 py-1.5">
        <LayoutGrid className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">仪表盘</span>
        <span className="font-mono text-[10px] text-muted-foreground">{dateStr} {timeStr}</span>
        {showStaleBadge && (
          <span
            role="status"
            aria-label="持仓权益数据为最近一次缓存"
            className="ml-1 inline-flex items-center gap-1 rounded border border-amber-500/40 bg-amber-500/10 px-1.5 py-0.5 font-mono text-[10px] text-amber-600 dark:text-amber-400"
            title="交易客户端未连接；恢复接入后会自动覆盖为实时数据"
          >
            <Clock className="h-3 w-3" />
            {staleAsOfLabel ? `数据截至 ${staleAsOfLabel}（交易客户端未连接）` : '缓存数据（交易客户端未连接）'}
          </span>
        )}
        <div className="ml-auto flex items-center gap-1.5">
          {onNavigate && (
            <Button
              size="sm"
              variant="ghost"
              className="h-6 gap-1 px-2 text-[10px]"
              onClick={() => onNavigate('marketOverview')}
              title="涨跌家数与三类榜单已移至独立页面"
            >
              <BarChart3 className="h-3 w-3" />
              市场概览
            </Button>
          )}
          <Button
            size="sm"
            variant="outline"
            className="h-6 px-2 text-[10px]"
            onClick={() => {
              const rows = effectivePositions.map((p) => ({
                合约: p.instrument_id,
                方向: p.side,
                数量: p.quantity,
                均价: p.avg_entry_price,
                浮动盈亏: p.unrealized_pnl,
                已实现盈亏: p.realized_pnl,
              }))
              if (rows.length === 0) { toast.info('暂无数据可导出'); return }
              exportToCSV(rows, 'dashboard-export')
              toast.success('已导出')
            }}
          >
            <Download className="mr-1 h-3 w-3" />
            导出持仓
          </Button>
        </div>
      </div>

      {/* ── 唯一滚动容器：状态条 → KPI → 权益曲线 → 分析面板 ────────── */}
      <div className="min-h-0 flex-1 overflow-y-auto">
        <div className="flex flex-col gap-2 p-2">
          {accountDisconnected && (
            <div
              role="status"
              aria-label="实盘交易账户未接入"
              className="flex items-start gap-2 rounded border border-amber-500/40 bg-amber-500/5 px-2.5 py-1.5"
            >
              <TriangleAlert className="mt-0.5 h-3.5 w-3.5 shrink-0 text-amber-500" />
              <div className="text-[11px]">
                <div className="font-semibold text-amber-600 dark:text-amber-400">
                  实盘交易账户未接入（未挂上交易执行客户端）
                </div>
                <div className="mt-0.5 text-[10px] text-muted-foreground">
                  {accountBannerDetail({
                    showStale: showStaleBadge,
                    staleLabel: staleAsOfLabel,
                    traderReason,
                    bigqmtSourceLabel,
                  })}
                </div>
              </div>
            </div>
          )}
          {fundSnapshotPending && (
            <div
              role="status"
              aria-label="等待资金快照"
              className="flex items-center gap-2 rounded border border-border/50 bg-card px-2.5 py-1.5 text-[11px] text-muted-foreground"
            >
              <Clock className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
              交易通道已接入，正在等待首个资金快照…
            </div>
          )}

          {/* KPI 紧凑瓦片：单瓦片约 60px 高（旧 Card 约 130px）；13 项在 ≥1280px 宽下
              两行收口（7 + 6），避免出现第三行孤块把内容再次撑高 */}
          <div className="grid grid-cols-2 gap-1.5 sm:grid-cols-3 lg:grid-cols-5 xl:grid-cols-7">
            {cards.map((c) => {
              const Icon = c.icon
              const hasSpark = c.spark && c.spark.length >= 2
              return (
                <div
                  key={c.label}
                  role="region"
                  aria-label={c.label}
                  title={c.hint}
                  className="flex min-w-0 flex-col gap-0.5 rounded border bg-card px-2 py-1.5"
                >
                  <div className="flex items-center justify-between gap-1">
                    <span className="truncate text-[10px] text-muted-foreground">{c.label}</span>
                    <Icon className="h-3 w-3 shrink-0 text-muted-foreground/70" />
                  </div>
                  <div className="flex items-end justify-between gap-1">
                    <span className={cn('truncate font-mono text-[15px] font-semibold leading-none tabular-nums', c.color)}>
                      {c.value}
                    </span>
                    {hasSpark && (
                      <Sparkline
                        data={c.spark!}
                        timestamps={c.sparkTimestamps}
                        formatValue={c.sparkFormatValue}
                        width={52}
                        height={16}
                        tone={c.sparkTone ?? 'auto'}
                        baseline={c.sparkBaseline}
                        className="mb-0.5 opacity-80"
                      />
                    )}
                  </div>
                  <p className="truncate text-[9px] leading-3 text-muted-foreground">{c.hint}</p>
                </div>
              )
            })}
          </div>

          {(riskWarning.exposureWarning || riskWarning.marginWarning) && (
            <div className="flex items-center gap-2 rounded border border-amber-500/30 bg-amber-500/5 px-2.5 py-1">
              <TriangleAlert className="h-3.5 w-3.5 shrink-0 text-amber-500" />
              <span className="text-[11px] text-amber-600 dark:text-amber-400">
                {riskWarning.exposureWarning && `风险敞口已达 ${riskExposure.exposurePct.toFixed(0)}%（阈值 ${riskWarning.maxExposurePct}%）`}
                {riskWarning.exposureWarning && riskWarning.marginWarning && '；'}
                {riskWarning.marginWarning && `保证金占用已达 ${riskExposure.marginPct.toFixed(0)}%（阈值 ${riskWarning.maxMarginPct}%）`}
              </span>
            </div>
          )}

          {/* 权益曲线：高度走 CSS 变量（下限 240px），首屏完整展示，不再被下方面板挤压 */}
          <section aria-label="权益曲线" className="flex flex-col overflow-hidden rounded border bg-card" style={{ height: 'var(--dash-equity-h)' }}>
            <div className="flex shrink-0 items-center gap-2 border-b border-border/50 px-2 py-1">
              <span className="text-[11px] font-semibold">权益曲线</span>
              <span className="font-mono text-[10px] text-muted-foreground">
                {equityPointCount} 点{latestEquity != null ? ` · 最新 ${fmtAmt(latestEquity)}` : ''}
              </span>
              <div className="ml-auto flex items-center gap-3 font-mono text-[10px] text-muted-foreground">
                <span>P99 延迟: {dashboard.latency_p99_ns != null ? (dashboard.latency_p99_ns / 1000).toFixed(1) : '—'} μs</span>
                <span>吞吐: {dashboard.throughput_per_sec != null ? Math.round(dashboard.throughput_per_sec) : '—'}/s</span>
              </div>
            </div>
            <EquityCurveChart data={equityCurve} className="relative min-h-0 flex-1 overflow-hidden" />
          </section>

          {/* 分析面板：三栏紧凑卡片，窄屏纵向堆叠 */}
          <div className="grid gap-2 xl:grid-cols-3">
            <section aria-label="盈亏分析" className="rounded border bg-card p-2">
              <div className="mb-1 flex items-center gap-1.5">
                <BarChart3 className="h-3.5 w-3.5 text-primary" />
                <span className="text-[11px] font-semibold">盈亏分析</span>
              </div>
              <div className="grid grid-cols-2 gap-1">
                {[
                  { label: '多头盈亏', value: fmtPnl(pnlAnalysis.longPnl), cls: pnlAnalysis.longPnl >= 0 ? 'text-up' : 'text-down', sub: `${pnlAnalysis.longCount} 个持仓` },
                  { label: '空头盈亏', value: fmtPnl(pnlAnalysis.shortPnl), cls: pnlAnalysis.shortPnl >= 0 ? 'text-up' : 'text-down', sub: `${pnlAnalysis.shortCount} 个持仓` },
                  { label: '持仓胜率', value: fmtPct(pnlAnalysis.winRate), cls: '', sub: `${pnlAnalysis.winCount}/${effectivePositions.length}` },
                  { label: '保证金占用', value: fmtAmt(pnlAnalysis.totalMargin), cls: '', sub: `杠杆率 ${riskExposure.marginPct.toFixed(1)}%` },
                ].map((item) => (
                  <div key={item.label} className="rounded border bg-card/50 px-2 py-1">
                    <div className="text-[10px] text-muted-foreground">{item.label}</div>
                    <div className={cn('font-mono text-xs font-semibold tabular-nums', item.cls)}>{item.value}</div>
                    <div className="text-[9px] text-muted-foreground">{item.sub}</div>
                  </div>
                ))}
              </div>
            </section>

            <section aria-label="风险敞口" className="rounded border bg-card p-2">
              <div className="mb-1 flex items-center gap-1.5">
                <span className="text-[11px] font-semibold">风险敞口</span>
              </div>
              {!riskExposure.hasEquity ? (
                <div className="text-[10px] text-muted-foreground">
                  {accountDisconnected
                    ? '实盘交易账户未接入（未挂上交易执行客户端），无法计算风险指标'
                    : '权益数据不可用，无法计算风险指标'}
                </div>
              ) : (
                <div className="space-y-1">
                  <div className="flex items-center gap-2 text-[10px]">
                    <span className="w-12 shrink-0 text-muted-foreground">总敞口</span>
                    <div className="flex-1">
                      <div className="h-2.5 overflow-hidden rounded-full bg-muted">
                        <div className="flex h-full">
                          {/* J-014: 多空占比合计 >100% (杠杆/双边) 时按合计归一, 避免短段被压失真 */}
                          <div className="bg-up/60" style={{ width: `${(riskExposure.longPct / Math.max(100, riskExposure.longPct + riskExposure.shortPct)) * 100}%` }} />
                          <div className="bg-down/60" style={{ width: `${(riskExposure.shortPct / Math.max(100, riskExposure.longPct + riskExposure.shortPct)) * 100}%` }} />
                        </div>
                      </div>
                    </div>
                    <span className="w-14 shrink-0 text-right font-mono">{riskExposure.exposurePct.toFixed(1)}%</span>
                  </div>
                  <div className="flex items-center gap-2 text-[10px]">
                    <span className="w-12 shrink-0 text-muted-foreground">保证金</span>
                    <div className="flex-1">
                      <div className="h-2 overflow-hidden rounded-full bg-muted">
                        <div className="h-full bg-amber-500/60" style={{ width: `${Math.min(riskExposure.marginPct, 100)}%` }} />
                      </div>
                    </div>
                    <span className="w-14 shrink-0 text-right font-mono">{riskExposure.marginPct.toFixed(1)}%</span>
                  </div>
                  <div className="flex flex-wrap gap-x-3 gap-y-0.5 text-[10px] text-muted-foreground">
                    <span>多头 <b className="text-up">{fmtAmt(riskExposure.longExposure)}</b></span>
                    <span>空头 <b className="text-down">{fmtAmt(riskExposure.shortExposure)}</b></span>
                    <span>净敞口 <b className={riskExposure.longExposure - riskExposure.shortExposure >= 0 ? 'text-up' : 'text-down'}>{fmtAmt(riskExposure.longExposure - riskExposure.shortExposure)}</b></span>
                  </div>
                </div>
              )}
              {(riskWarning.exposureWarning || riskWarning.marginWarning) && (
                <div className="mt-1.5 rounded border border-amber-500/30 bg-amber-500/5 px-2 py-1 text-[10px]">
                  <span className="font-semibold text-amber-500">⚠ 风险预警</span>
                  {riskWarning.exposureWarning && (
                    <span className="ml-2 text-muted-foreground">
                      总敞口 {riskExposure.exposurePct.toFixed(1)}% 接近限额 {riskWarning.maxExposurePct}%
                    </span>
                  )}
                  {riskWarning.marginWarning && (
                    <span className="ml-2 text-muted-foreground">
                      保证金占用 {riskExposure.marginPct.toFixed(1)}% 接近限额 {riskWarning.maxMarginPct}%
                    </span>
                  )}
                </div>
              )}
            </section>

            {pnlDistribution && (
              <section aria-label="盈亏分布" className="rounded border bg-card p-2">
                <div className="mb-1 text-[11px] font-semibold">盈亏分布</div>
                <div className="flex h-11 items-end gap-1">
                  {pnlDistribution.buckets.map((b, i) => (
                    <div key={b.label} className="flex flex-1 flex-col items-center">
                      <div
                        className={cn(
                          'w-full rounded-t',
                          i < 3 ? 'bg-down/40' : 'bg-up/40',
                        )}
                        style={{ height: `${(pnlDistribution.bucketCounts[i] / pnlDistribution.maxCount) * 34}px` }}
                        title={`${b.label}: ${pnlDistribution.bucketCounts[i]} 个持仓`}
                      />
                      <span className="mt-0.5 text-[7px] text-muted-foreground">{b.label}</span>
                    </div>
                  ))}
                </div>
              </section>
            )}
          </div>
        </div>
      </div>
    </div>
  )
}
