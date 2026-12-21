import { useState, useEffect, useMemo } from 'react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { EChartsWrapper } from '@/lib/echarts-loader'
import { getBaselineTrend } from '../shared/backtestApi'
import type { BaselineTrendResponse } from '../shared/backtestApi'
import type { EChartsOption } from 'echarts'
import { AlertTriangle, TrendingUp } from 'lucide-react'
// F5 修复 (2026-07-18): 语义单色统一引用 CHART_COLORS token（Sharpe→up、回撤/退化点→down、
// 网格线→grid）；退化点白色描边 '#fff' 无语义 token 对应，保留原值并就地注释。
import { CHART_COLORS } from '@/lib/chart-theme'
// 安全审计 (2026-07-18): escapeHtml 提升为 @/lib/format 共享实现, 删除本地副本.
import { escapeHtml } from '@/lib/format'
import { asTooltipParams } from '@/lib/echarts-types'

interface BaselineTrendPanelProps {
  strategyId: string
  symbol?: string
}

/**
 * FE-16 修复 (2026-07-17-R2): HTML 转义防 ECharts tooltip XSS.
 *
 * ECharts tooltip formatter 返回 HTML 字符串, ECharts 内部用 innerHTML 渲染.
 * overall_grade 是服务端字符串, 未转义拼入会被注入载荷 (如 job_id 含
 * `<img src=x onerror=...>`) → XSS 执行. 实现见 @/lib/format escapeHtml
 * (2026-07-18 起共享, 原本地副本已删除).
 */

export function BaselineTrendPanel({ strategyId, symbol = '600519.SH' }: BaselineTrendPanelProps) {
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState<string | null>(null)
  const [data, setData] = useState<BaselineTrendResponse | null>(null)

  useEffect(() => {
    let cancelled = false
    setLoading(true)
    setError(null)
    // C-P2-7: 经 backtestApi.getBaselineTrend（内部已带认证头）
    getBaselineTrend(strategyId, symbol)
      .then(({ data, ok, status }) => {
        if (!cancelled) {
          if (!ok) throw new Error(`HTTP ${status}`)
          setData(data)
          setLoading(false)
        }
      })
      .catch((err: Error) => {
        if (!cancelled) {
          setError(err.message)
          setLoading(false)
        }
      })
    return () => { cancelled = true }
  }, [strategyId, symbol])

  const option = useMemo<EChartsOption | null>(() => {
    if (!data?.points || data.points.length === 0) return null

    const points = data.points
    const labels = points.map((p) => {
      try {
        return new Date(p.created_at).toLocaleDateString('zh-CN', { timeZone: 'Asia/Shanghai',  month: '2-digit', day: '2-digit' })
      } catch {
        return p.created_at
      }
    })

    const sharpeSeries = {
      name: 'Sharpe Ratio',
      type: 'line' as const,
      data: points.map((p) => p.sharpe_ratio ?? null),
      smooth: true,
      lineStyle: { color: CHART_COLORS.up, width: 2 },
      itemStyle: { color: CHART_COLORS.up },
    }

    const drawdownSeries = {
      name: '最大回撤 (%)',
      type: 'line' as const,
      data: points.map((p) => (p.max_drawdown_pct != null ? -p.max_drawdown_pct : null)),
      smooth: true,
      lineStyle: { color: CHART_COLORS.down, width: 2 },
      itemStyle: { color: CHART_COLORS.down },
    }

    const degradedIndices = points
      .map((p, i) => (p.degraded ? i : -1))
      .filter((i) => i >= 0)

    const degradedMarkSeries = {
      name: '退化点',
      type: 'scatter' as const,
      data: degradedIndices.map((i) => ({
        name: labels[i],
        value: points[i].sharpe_ratio ?? 0,
      })),
      symbolSize: 10,
      // F5: 退化点填充→down token；'#fff' 描边为纯装饰白边（同 chart-theme 中 '#fff' 用法），无 token，保留
      itemStyle: { color: CHART_COLORS.down, borderColor: '#fff', borderWidth: 1 },
    }

    return {
      tooltip: {
        trigger: 'axis',
        formatter: (params: unknown) => {
          const arr = asTooltipParams(params)
          const p0 = arr[0]
          const idx = p0?.dataIndex ?? -1
          const pt = points[idx]
          if (!pt) return ''
          let html = `<div class="text-[var(--bt-font-sm)] font-semibold mb-1">${pt.created_at ? new Date(pt.created_at).toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai',  hour12: false }) : ''}</div>`
          html += `<div>综合评级: <b>${escapeHtml(pt.overall_grade)}</b></div>`
          if (pt.sharpe_ratio != null) html += `<div>Sharpe: ${pt.sharpe_ratio.toFixed(3)}</div>`
          if (pt.total_return_pct != null) html += `<div>总收益: ${pt.total_return_pct.toFixed(2)}%</div>`
          if (pt.max_drawdown_pct != null) html += `<div>最大回撤: ${pt.max_drawdown_pct.toFixed(2)}%</div>`
          if (pt.win_rate_pct != null) html += `<div>胜率: ${pt.win_rate_pct.toFixed(1)}%</div>`
          if (pt.profit_factor != null) html += `<div>盈亏比: ${pt.profit_factor.toFixed(2)}</div>`
          if (pt.degraded) html += `<div class="text-down font-semibold">⚠️ 退化</div>`
          return html
        },
      },
      legend: {
        data: ['Sharpe Ratio', '最大回撤 (%)', '退化点'],
        top: 0,
        textStyle: { fontSize: 10 },
      },
      grid: { left: 60, right: 20, top: 30, bottom: 30 },
      xAxis: {
        type: 'category',
        data: labels,
        axisLabel: { fontSize: 9, rotate: 30 },
      },
      yAxis: [
        {
          type: 'value',
          name: 'Sharpe',
          axisLabel: { fontSize: 9 },
          splitLine: { lineStyle: { type: 'dashed', color: CHART_COLORS.grid } },
        },
        {
          type: 'value',
          name: '回撤 %',
          axisLabel: { fontSize: 9 },
          splitLine: { show: false },
        },
      ],
      series: [
        sharpeSeries,
        drawdownSeries,
        degradedMarkSeries,
      ],
    }
  }, [data])

  const degradedPoints = useMemo(() => {
    if (!data?.points) return []
    return data.points.filter((p) => p.degraded)
  }, [data])

  const renderContent = () => {
    if (loading) {
      return (
        <div className="flex h-48 items-center justify-center text-xs text-muted-foreground">
          加载中...
        </div>
      )
    }
    if (error) {
      return (
        <div className="flex h-48 items-center justify-center text-xs text-muted-foreground">
          加载失败: {error}
        </div>
      )
    }
    if (!data || data.points.length === 0) {
      return (
        <div className="flex h-48 items-center justify-center text-xs text-muted-foreground">
          暂无 CI 回归检测数据，请先运行回测
        </div>
      )
    }
    return (
      <div className="space-y-3">
        <div className="h-48">
          {option && (
            <EChartsWrapper
              option={option}
              style={{ width: '100%', height: '100%' }}
              aria-label="基线趋势图: Sharpe 与回撤随时间变化, 红点为最近退化警告"
            />
          )}
        </div>
        {degradedPoints.length > 0 && (
          <div className="rounded-md border border-down/30 bg-down/10 p-3">
            <div className="mb-2 flex items-center gap-1 text-xs font-semibold text-down">
              <AlertTriangle className="h-3 w-3" />
              最近退化警告
            </div>
            <div className="space-y-1">
              {degradedPoints.slice(0, 5).map((pt) => (
                <div key={pt.job_id} className="flex items-center justify-between text-[var(--bt-font-sm)] text-down">
                  <span className="truncate font-mono">{pt.job_id.slice(0, 12)}</span>
                  <span className="shrink-0 ml-2">
                    {pt.created_at ? new Date(pt.created_at).toLocaleDateString('zh-CN', { timeZone: 'Asia/Shanghai' }) : ''}
                  </span>
                  <span className="shrink-0 ml-2">评级 {pt.overall_grade}</span>
                </div>
              ))}
            </div>
          </div>
        )}
      </div>
    )
  }

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle className="flex items-center gap-2 text-sm">
          <TrendingUp className="h-4 w-4" />
          CI 回归检测
        </CardTitle>
      </CardHeader>
      <CardContent>
        {renderContent()}
      </CardContent>
    </Card>
  )
}