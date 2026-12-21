import { useState, useEffect, useMemo } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { BarChart3, RefreshCw } from 'lucide-react'
import { runMonteCarlo } from '../shared/backtestApi'
import type { MonteCarloDistribution } from '../shared/backtestApi'
import { EChartsWrapper } from '@/lib/echarts-loader'
import type { EChartsOption } from 'echarts'
// M-P2-3: grid/noChange/info 一律走 chart-theme token
import { CHART_COLORS } from '@/lib/chart-theme'
import { asTooltipParams } from '@/lib/echarts-types'

/**
 * G-09 (2026-07-17): Monte Carlo 模拟结果面板.
 *
 * 调用 `POST /api/backtest/monte_carlo/{job_id}` (extras.py backtest_monte_carlo,
 * 后端 compute_monte_carlo 基于日收益率重抽样生成 n_sims 条模拟路径), 渲染:
 * - 终值分位数分布直方图 (P5 / P25 / P50 / P75 / P95, ECharts bar)
 * - 关键指标卡: 中位数终值 / 均值终值 / 5%-95% 分位区间 / 盈利概率
 * - 模拟路径数 + 模拟方法说明
 *
 * 状态机: loading (骨架屏) / error (错误 + 重试) / insufficient (数据不足提示) / ok.
 * jobId 为空时不渲染 (回测未完成无结果).
 *
 * 防竞态: AbortController + mounted 旗标, 切换 job / 重试时旧请求被 abort,
 * unmount 后不 setState (与 BaselineComparePanel 同模式).
 */

interface MonteCarloPanelProps {
  jobId: string
}

/** 直方图展示的分位点 (后端 percentiles dict 的键) */
const PCT_KEYS = ['p5', 'p25', 'p50', 'p75', 'p95'] as const
const PCT_LABELS = ['P5', 'P25', 'P50', 'P75', 'P95']

function fmtMoney(v: number | undefined | null): string {
  if (v == null || !Number.isFinite(v)) return '—'
  return Math.round(v).toLocaleString('zh-CN')
}

export function MonteCarloPanel({ jobId }: MonteCarloPanelProps) {
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [dist, setDist] = useState<MonteCarloDistribution | null>(null)
  const [insufficient, setInsufficient] = useState<string | null>(null)
  const [reloadToken, setReloadToken] = useState(0)
  const [nSims, setNSims] = useState(1000)
  // I1-068: 受控输入中间态本地缓冲 —— 清空/逐位输入不被立即回跳旧值
  const [nSimsText, setNSimsText] = useState('1000')
  // I1-068: 防抖后的模拟次数 —— 输入稳定 600ms 才触发 POST
  const [debouncedNSims, setDebouncedNSims] = useState(1000)
  useEffect(() => {
    const t = setTimeout(() => setDebouncedNSims(nSims), 600)
    return () => clearTimeout(t)
  }, [nSims])

  useEffect(() => {
    if (!jobId) return
    const controller = new AbortController()
    let mounted = true
    setLoading(true)
    setError(null)
    setInsufficient(null)
    runMonteCarlo(jobId, debouncedNSims, controller.signal)
      .then(({ data: payload, ok, status }) => {
        if (!mounted) return
        if (!ok) throw new Error(`HTTP ${status}`)
        if (!payload) throw new Error('空响应')
        const mc = payload.monte_carlo
        if (!mc || mc.error || !mc.terminal_value_distribution) {
          // 后端数据不足 (日收益率 < 5) 时 monte_carlo = { error: ... }
          setInsufficient(mc?.error ?? '返回数据缺少 terminal_value_distribution')
          setLoading(false)
          return
        }
        setDist(mc.terminal_value_distribution)
        setLoading(false)
      })
      .catch((err: unknown) => {
        if (!mounted) return
        if (err instanceof DOMException && err.name === 'AbortError') return
        const msg = err instanceof Error ? err.message : String(err)
        setError(msg)
        setLoading(false)
      })
    return () => {
      mounted = false
      controller.abort()
    }
  // I1-068: nSims 变更防抖 600ms 再触发 POST（旧实现每次合法变更立即发请求）
  }, [jobId, reloadToken, debouncedNSims])

  const histogramOption = useMemo<EChartsOption | null>(() => {
    if (!dist) return null
    const values = PCT_KEYS.map((k) => dist.percentiles[k]).filter(
      (v): v is number => typeof v === 'number' && Number.isFinite(v),
    )
    if (values.length !== PCT_KEYS.length) return null
    return {
      tooltip: {
        trigger: 'axis',
        axisPointer: { type: 'shadow' },
        formatter: (params: unknown) => {
          const list = asTooltipParams(params)
          const p0 = list[0]
          if (!p0) return ''
          return `<div class="text-xs">${p0.name}<br/>终值: ${fmtMoney(Number(p0.value))}</div>`
        },
      },
      grid: { left: 56, right: 16, top: 16, bottom: 24 },
      xAxis: {
        type: 'category',
        data: PCT_LABELS,
        axisLabel: { fontSize: 11 },
      },
      yAxis: {
        type: 'value',
        axisLabel: {
          fontSize: 11,
          formatter: (v: number) => `${(v / 10_000).toFixed(0)}万`,
        },
        splitLine: { lineStyle: { type: 'dashed', color: CHART_COLORS.grid } },
      },
      series: [
        {
          name: '终值分位数',
          type: 'bar',
          data: values,
          barMaxWidth: 36,
          itemStyle: { color: CHART_COLORS.info, borderRadius: [2, 2, 0, 0] },
          markLine: {
            silent: true,
            symbol: 'none',
            lineStyle: { color: CHART_COLORS.noChange, type: 'dashed', width: 1 },
            label: { show: true, fontSize: 11, formatter: '初始资金' },
            data: [{ yAxis: dist.initial_value }],
          },
        },
      ],
    }
  }, [dist])

  // jobId 为空 (回测未完成 / 无结果) 时不渲染
  if (!jobId) return null

  const renderContent = () => {
    if (loading) {
      // 骨架屏
      return (
        <div data-testid="mc-loading" className="space-y-2">
          <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
            {Array.from({ length: 4 }, (_, i) => (
              <div key={i} className="h-12 animate-pulse rounded bg-muted/30" />
            ))}
          </div>
          <div className="h-[220px] animate-pulse rounded bg-muted/30" />
        </div>
      )
    }
    if (error) {
      return (
        <div className="flex h-32 flex-col items-center justify-center gap-2 text-xs text-muted-foreground">
          <span>加载失败: {error}</span>
          <Button
            variant="outline"
            size="sm"
            className="h-7 px-2 text-xs"
            onClick={() => setReloadToken((t) => t + 1)}
          >
            <RefreshCw className="mr-1 h-3 w-3" />
            重试
          </Button>
        </div>
      )
    }
    if (insufficient) {
      return (
        <div className="flex h-32 items-center justify-center text-xs text-muted-foreground">
          数据不足，无法进行蒙特卡洛模拟（{insufficient}）
        </div>
      )
    }
    if (!dist) return null

    const pcts = dist.percentiles
    return (
      <div className="space-y-2">
        {/* 关键指标卡 */}
        <div className="grid grid-cols-2 gap-2 text-xs tabular-nums sm:grid-cols-4">
          <div className="rounded bg-muted/20 px-2 py-1.5">
            <span className="text-muted-foreground">中位数终值 (P50)</span>
            <div className="font-mono font-semibold">{fmtMoney(pcts.p50)}</div>
          </div>
          <div className="rounded bg-muted/20 px-2 py-1.5">
            <span className="text-muted-foreground">均值终值</span>
            <div className="font-mono font-semibold">{fmtMoney(dist.mean_terminal)}</div>
          </div>
          <div className="rounded bg-muted/20 px-2 py-1.5">
            <span className="text-muted-foreground">5% – 95% 分位区间</span>
            <div className="font-mono font-semibold">
              {fmtMoney(pcts.p5)} ~ {fmtMoney(pcts.p95)}
            </div>
          </div>
          <div className="rounded bg-muted/20 px-2 py-1.5">
            <span className="text-muted-foreground">盈利概率</span>
            <div
              className={`font-mono font-semibold ${dist.prob_profit >= 0.5 ? 'text-up' : 'text-down'}`}
            >
              {(dist.prob_profit * 100).toFixed(1)}%
            </div>
          </div>
        </div>
        {/* 终值分位数分布直方图 */}
        {histogramOption && (
          <div data-testid="mc-histogram-container" className="min-h-[220px]">
            <EChartsWrapper
              option={histogramOption}
              style={{ height: 'var(--bt-chart-h, 300px)' }}
              aria-label="蒙特卡洛终值分布直方图: 横轴为组合终值, 纵轴为模拟路径频数"
            />
          </div>
        )}
        {/* 模拟路径数 + 模拟方法说明 */}
        <div className="text-xs text-muted-foreground">
          {dist.n_sims} 条模拟路径 · 模拟方法：日收益率重抽样 (daily returns
          bootstrap)，基于 {dist.n_days} 个日收益率 · 初始资金 {fmtMoney(dist.initial_value)}
        </div>
      </div>
    )
  }

  return (
    <Card>
      <CardHeader className="pb-2">
        <div className="flex items-center justify-between">
          <CardTitle className="flex items-center gap-2 text-xs">
            <BarChart3 className="h-4 w-4" />
            蒙特卡洛模拟
          </CardTitle>
          <div className="flex items-center gap-2">
            <span className="text-[var(--bt-font-xs)] text-muted-foreground">模拟次数</span>
            <Input
              type="number"
              min={100}
              max={10000}
              step={100}
              value={nSimsText}
              onChange={(e) => {
                // I1-068: 文本态自由编辑，合法时（含防抖）才提交到 nSims
                setNSimsText(e.target.value)
                const v = parseInt(e.target.value, 10)
                if (Number.isFinite(v) && v >= 100 && v <= 10000) {
                  setNSims(v)
                }
              }}
              onBlur={() => {
                // I1-289 (2026-08-17 盲核): 非法终态（如 50/10500/空）停留在输入框
                // 且无任何反馈，用户误以为已生效 —— 失焦时回写当前有效值
                const v = parseInt(nSimsText, 10)
                if (!Number.isFinite(v) || v < 100 || v > 10000) {
                  setNSimsText(String(nSims))
                }
              }}
              onClick={(e) => e.currentTarget.select()}
              className="w-24 h-6 text-xs"
              data-testid="mc-n-sims"
            />
            <Button
              variant="outline"
              size="sm"
              className="h-6 px-2 text-xs"
              onClick={() => setReloadToken((t) => t + 1)}
              disabled={loading}
            >
              <RefreshCw className="mr-1 h-3 w-3" />
              刷新
            </Button>
          </div>
        </div>
      </CardHeader>
      <CardContent>{renderContent()}</CardContent>
    </Card>
  )
}
