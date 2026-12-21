import { useEffect, useMemo, useState } from 'react'
import type { EChartsOption } from 'echarts'
import { EChartsWrapper } from '@/lib/echarts-loader'
import { comparisonLabel } from '../shared/backtestManifest'
import { postCorrelationMatrix } from '../shared/backtestApi'
import { escapeHtml } from '@/lib/format'
import { CHART_COLORS } from '@/lib/chart-theme'

// T-P3-3 (2026-07-24): 自 ComparisonView 抽出的相关性矩阵区——method 切换 state、
// 数据获取 effect、热力图 option 与渲染逐字迁移, DOM 结构不变; 主装配根瘦身.

type CorrelationMethod = 'pearson' | 'spearman' | 'kendall'

interface CorrelationMatrixProps {
  jobIds: string[]
}

export function CorrelationMatrix({ jobIds }: CorrelationMatrixProps) {
  // G-10 P2 (2026-07-17): 相关性矩阵数据获取.
  // jobIds.length < 2 时不请求不渲染; jobIds 为父组件 props, 引用随父级 state 稳定,
  // 可直接作依赖. 结果带 key (请求时的 jobIds 指纹), 渲染时仅展示与当前 jobIds
  // 匹配的结果, 避免切换对比任务后旧矩阵残留; loading 态由 key 不匹配推导,
  // 无需 effect 内同步 setState.
  const [corrMethod, setCorrMethod] = useState<CorrelationMethod>('pearson')
  const [corr, setCorr] = useState<{
    key: string
    method: CorrelationMethod
    error: string | null
    matrix: Record<string, Record<string, number>> | null
    ids: string[]
  } | null>(null)

  useEffect(() => {
    if (jobIds.length < 2) return
    const key = `${jobIds.join('|')}|${corrMethod}`
    let cancelled = false
    postCorrelationMatrix(jobIds, corrMethod)
      .then((resp) => {
        if (cancelled) return
        const data = resp.data
        if (!resp.ok || data?.statistical_comparison_allowed !== true) {
          setCorr({ key, method: corrMethod, error: comparisonLabel(data?.comparison_differences ?? data?.detail?.comparison_differences), matrix: null, ids: [] })
          return
        }
        if (!data?.correlation_matrix) {
          setCorr({ key, method: corrMethod, error: '请求失败', matrix: null, ids: [] })
          return
        }
        setCorr({
          key,
          method: corrMethod,
          error: null,
          matrix: data.correlation_matrix,
          ids: Array.isArray(data.job_ids) && data.job_ids.length > 0 ? data.job_ids : jobIds,
        })
      })
      .catch((e: unknown) => {
        if (cancelled) return
        setCorr({
          key,
          method: corrMethod,
          error: e instanceof Error ? e.message : String(e),
          matrix: null,
          ids: [],
        })
      })
    return () => {
      cancelled = true
    }
  }, [jobIds, corrMethod])

  const jobIdsKey = jobIds.join('|')
  const currentCorrKey = `${jobIdsKey}|${corrMethod}`
  const corrLoading = jobIds.length >= 2 && (!corr || corr.key !== currentCorrKey)
  const corrError = corr && corr.key === currentCorrKey ? corr.error : null

  // 相关性热力图 option: x/y 轴均为 job_id, 发散色带 蓝(-1)→白(0)→红(+1).
  const correlationOption = useMemo((): EChartsOption | null => {
    if (!corr || corr.key !== currentCorrKey || !corr.matrix || corr.ids.length < 2) return null
    const ids = corr.ids
    const labels = ids.map((j) => (j.length > 10 ? `${j.slice(0, 10)}...` : j))
    const data: Array<[number, number, number]> = []
    for (let y = 0; y < ids.length; y++) {
      for (let x = 0; x < ids.length; x++) {
        const v = corr.matrix[ids[y]]?.[ids[x]]
        if (typeof v === 'number' && Number.isFinite(v)) {
          data.push([x, y, v])
        }
      }
    }
    if (data.length === 0) return null
    return {
      tooltip: {
        formatter: (params: unknown) => {
          const p = params as { data: [number, number, number] }
          const [x, y, v] = p.data
          return `${escapeHtml(ids[y])} vs ${escapeHtml(ids[x])}<br/>相关系数: ${v.toFixed(4)}`
        },
      },
      grid: { left: 100, right: 30, top: 20, bottom: 60 },
      xAxis: {
        type: 'category',
        data: labels,
        axisLabel: { fontSize: 10, rotate: ids.length > 5 ? 30 : 0 },
        splitArea: { show: true },
      },
      yAxis: {
        type: 'category',
        data: labels,
        axisLabel: { fontSize: 10 },
        splitArea: { show: true },
      },
      visualMap: {
        min: -1,
        max: 1,
        calculable: true,
        orient: 'horizontal',
        left: 'center',
        bottom: 0,
        precision: 2,
        inRange: {
          // I1-098: CSS var() 在 ECharts canvas 不解析 → 改 chart-theme hex token
          color: [CHART_COLORS.corrNeg, CHART_COLORS.corrZero, CHART_COLORS.corrPos],
        },
        textStyle: { fontSize: 10 },
      },
      series: [
        {
          type: 'heatmap',
          data,
          label: {
            show: true,
            fontSize: 10,
            formatter: (params: unknown) => {
              const p = params as { data: [number, number, number] }
              return p.data[2].toFixed(2)
            },
          },
          emphasis: {
            itemStyle: { shadowBlur: 10, shadowColor: 'rgba(0,0,0,0.5)' },
          },
        },
      ],
    }
  }, [corr, currentCorrKey])

  if (jobIds.length < 2) return null

  // G-10 P2: 相关性矩阵 (多回测净值序列相关性热力图, jobIds >= 2 时渲染)
  return (
    <div className="mt-4">
      <div className="flex items-center gap-2 mb-1.5">
        <span className="text-[var(--bt-font-sm)] font-semibold text-muted-foreground">相关性矩阵</span>
        <div className="flex rounded border overflow-hidden">
          {(['pearson', 'spearman', 'kendall'] as const).map((m) => (
            <button
              key={m}
              type="button"
              onClick={() => setCorrMethod(m)}
              className={`px-2 py-0.5 text-[var(--bt-font-xs)] transition-colors ${
                corrMethod === m
                  ? 'bg-primary text-primary-foreground'
                  : 'bg-background text-muted-foreground hover:bg-accent'
              }`}
            >
              {m.charAt(0).toUpperCase() + m.slice(1)}
            </button>
          ))}
        </div>
      </div>
      {corrLoading ? (
        <div className="flex items-center justify-center rounded border text-xs text-muted-foreground" style={{ height: 'var(--bt-chart-h, 300px)' }}>
          加载相关性矩阵中…
        </div>
      ) : corrError ? (
        <div className="rounded border px-3 py-4 text-center text-xs text-muted-foreground">
          相关性矩阵加载失败: {corrError}
        </div>
      ) : correlationOption ? (
        <div style={{ height: 'var(--bt-chart-h, 300px)' }}>
          <EChartsWrapper
            option={correlationOption}
            aria-label="多任务收益相关性热力图"
          />
        </div>
      ) : null}
    </div>
  )
}
