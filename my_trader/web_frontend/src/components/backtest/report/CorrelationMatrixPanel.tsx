/**
 * L-24 R8 修复 (2026-07-21): 相关性矩阵独立面板.
 *
 * 此前相关性矩阵仅在 ComparisonView 中作为子区块渲染, 用户须进入对比模式才能查看.
 * 本面板提供独立入口, 可在单回测页面直接切换 Tab 查看多任务相关性, 无需进入对比视图.
 *
 * 数据源: POST /api/backtest/correlation { job_ids: string[], method: 'pearson'|'spearman'|'kendall' }
 * 渲染: ECharts heatmap, 发散色带 蓝(-1)→白(0)→红(+1).
 */
import { useEffect, useMemo, useState } from 'react'
import type { EChartsOption } from 'echarts'
import { EChartsWrapper } from '@/lib/echarts-loader'
import { escapeHtml } from '@/lib/format'
import { CHART_COLORS } from '@/lib/chart-theme'
import { listBacktestJobs, postCorrelationMatrix } from '../shared/backtestApi'
import type { BacktestJob } from '../shared/types'

type CorrelationMethod = 'pearson' | 'spearman' | 'kendall'

/**
 * 动态审计 P1 修复 (2026-07-25): 稳定空数组默认参。
 * 此前 `preselectedIds = []` 每次渲染都新建数组 → effect 依赖抖动 →
 * setSelectedIds(新数组) → 重渲染 → 依赖又变 → 无限循环（页面冻结）。
 * 生产挂载点 BacktestTabContent.tsx 恰不传该 prop，属线上活跃缺陷。
 */
const EMPTY_PRESELECTED: string[] = []

/** 同内容数组复用旧引用，阻断 effect → setState → effect 的回路 */
function sameIds(prev: string[], next: string[]): string[] {
  return prev.length === next.length && prev.every((v, i) => v === next[i]) ? prev : next
}

interface CorrelationMatrixPanelProps {
  /** 可选: 当前所有 jobs, 用于选择面板. 如不传则从 /api/backtest/jobs 加载. */
  jobs?: BacktestJob[]
  /** 可选: 预选 job_ids, 默认空 (用户从面板勾选). */
  preselectedIds?: string[]
  /** 最大可选数, 默认 8 (避免热力图过密). */
  maxSelected?: number
}

export function CorrelationMatrixPanel({
  jobs: jobsProp,
  preselectedIds = EMPTY_PRESELECTED,
  maxSelected = 8,
}: CorrelationMatrixPanelProps) {
  const [jobs, setJobs] = useState<BacktestJob[]>(jobsProp ?? [])
  const [selectedIds, setSelectedIds] = useState<string[]>(preselectedIds)
  const [method, setMethod] = useState<CorrelationMethod>('pearson')
  const [matrix, setMatrix] = useState<Record<string, Record<string, number>> | null>(null)
  const [ids, setIds] = useState<string[]>([])
  const [error, setError] = useState<string | null>(null)
  const [loading, setLoading] = useState(false)

  // 加载 jobs 列表 (若未通过 props 传入)
  useEffect(() => {
    if (jobsProp && jobsProp.length > 0) {
      setJobs(jobsProp)
      return
    }
    let cancelled = false
    // S-P2-1: 经 backtestApi，禁止直调 DataService
    void listBacktestJobs()
      .then(({ ok, data }) => {
        if (cancelled) return
        if (ok && data?.jobs) setJobs(data.jobs)
      })
      .catch(() => {
        // 静默失败, 用户能看到空选择列表
      })
    return () => { cancelled = true }
  }, [jobsProp])

  // 默认预选最近 5 个 DONE 任务
  useEffect(() => {
    if (preselectedIds.length > 0) {
      // P1 修复：同内容复用旧引用，防止父组件内联数组导致的 effect 回路
      setSelectedIds((prev) => sameIds(prev, preselectedIds))
      return
    }
    if (jobs.length === 0) return
    // I1-108: 仅在用户从未勾选过（空选择）时自动预选前 5 个 DONE ——
    // 旧实现 jobs 引用变化（轮询/刷新）即覆盖用户自定义勾选
    const done = jobs.filter((j) => j.status === 'DONE').slice(0, 5).map((j) => j.job_id)
    setSelectedIds((prev) => (prev.length > 0 ? prev : sameIds(prev, done)))
  }, [jobs, preselectedIds])

  // 加载相关性矩阵
  useEffect(() => {
    if (selectedIds.length < 2) {
      setMatrix(null)
      setIds([])
      setError(null)
      return
    }
    let cancelled = false
    setLoading(true)
    postCorrelationMatrix(selectedIds, method)
      .then((resp) => {
        if (cancelled) return
        const data = resp.data
        if (!data?.correlation_matrix) {
          setError('请求失败')
          setMatrix(null)
          setIds([])
          return
        }
        setError(null)
        setMatrix(data.correlation_matrix)
        setIds(Array.isArray(data.job_ids) ? data.job_ids : selectedIds)
      })
      .catch((e: unknown) => {
        if (cancelled) return
        setError(e instanceof Error ? e.message : String(e))
        setMatrix(null)
        setIds([])
      })
      .finally(() => {
        if (!cancelled) setLoading(false)
      })
    return () => { cancelled = true }
  }, [selectedIds, method])

  const option = useMemo((): EChartsOption | null => {
    if (!matrix || ids.length < 2) return null
    const labels = ids.map((j) => (j.length > 10 ? `${j.slice(0, 10)}...` : j))
    const data: Array<[number, number, number]> = []
    for (let y = 0; y < ids.length; y++) {
      for (let x = 0; x < ids.length; x++) {
        const v = matrix[ids[y]]?.[ids[x]]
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
      grid: { left: 110, right: 30, top: 20, bottom: 60 },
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
            show: ids.length <= 6,
            fontSize: 9,
            formatter: (p: unknown) => {
              const v = (p as { data: [number, number, number] }).data[2]
              return Math.abs(v) < 0.01 ? '0' : v.toFixed(2)
            },
          },
          emphasis: {
            itemStyle: { shadowBlur: 10, shadowColor: 'rgba(0,0,0,0.3)' },
          },
        },
      ],
    }
  }, [matrix, ids])

  const toggleJob = (jid: string) => {
    setSelectedIds((prev) => {
      if (prev.includes(jid)) return prev.filter((x) => x !== jid)
      if (prev.length >= maxSelected) return prev
      return [...prev, jid]
    })
  }

  return (
    <div className="space-y-3 p-2">
      <div className="rounded-md border bg-card p-3 space-y-2">
        <div className="flex items-center justify-between">
          <div className="text-sm font-semibold">相关性矩阵</div>
          <div className="flex rounded border overflow-hidden">
            {(['pearson', 'spearman', 'kendall'] as const).map((m) => (
              <button
                key={m}
                type="button"
                onClick={() => setMethod(m)}
                className={`px-2 py-0.5 text-[var(--bt-font-xs)] transition-colors ${
                  method === m
                    ? 'bg-primary text-primary-foreground'
                    : 'bg-background text-muted-foreground hover:bg-accent'
                }`}
              >
                {m.charAt(0).toUpperCase() + m.slice(1)}
              </button>
            ))}
          </div>
        </div>
        <p className="text-xs text-muted-foreground">
          勾选 2-{maxSelected} 个回测任务查看其净值序列相关性. 仅 DONE 状态任务有有效结果.
        </p>

        {/* 任务选择列表 */}
        <div className="max-h-[200px] overflow-auto rounded border">
          {jobs.length === 0 ? (
            <div className="px-3 py-4 text-center text-xs text-muted-foreground">
              暂无可选任务
            </div>
          ) : (
            <ul className="divide-y">
              {jobs.map((j) => {
                const checked = selectedIds.includes(j.job_id)
                const disabled = !checked && selectedIds.length >= maxSelected
                return (
                  <li key={j.job_id} className="flex items-center gap-2 px-2 py-1.5">
                    <input
                      type="checkbox"
                      className="mt-0.5"
                      checked={checked}
                      disabled={disabled}
                      onChange={() => toggleJob(j.job_id)}
                    />
                    <div className="flex-1 min-w-0">
                      <div className="text-xs truncate">
                        <span className="font-medium">{j.strategy_id}</span>
                        <span className="text-muted-foreground"> / {j.symbol}</span>
                      </div>
                      <div className="text-[var(--bt-font-xs)] text-muted-foreground truncate">
                        {j.job_id.slice(0, 14)}… · {j.status}
                      </div>
                    </div>
                  </li>
                )
              })}
            </ul>
          )}
        </div>

        {/* 已选计数 */}
        <div className="text-xs text-muted-foreground">
          已选 {selectedIds.length} / {maxSelected}
          {selectedIds.length < 2 && <span className="ml-2">（至少选 2 个任务才能计算相关性）</span>}
        </div>
      </div>

      {/* 矩阵渲染 */}
      <div className="rounded-md border bg-card p-3">
        {loading ? (
          <div className="flex items-center justify-center text-xs text-muted-foreground" style={{ height: 'var(--bt-chart-h, 300px)' }}>
            加载相关性矩阵中…
          </div>
        ) : error ? (
          <div className="rounded border px-3 py-4 text-center text-xs text-muted-foreground">
            相关性矩阵加载失败: {error}
          </div>
        ) : option ? (
          <div style={{ height: 'var(--bt-chart-h, 300px)' }}>
            <EChartsWrapper option={option} aria-label="相关性矩阵热力图: 蓝(-1)→白(0)→红(+1)表示相关强度" />
          </div>
        ) : (
          <div className="flex items-center justify-center text-xs text-muted-foreground" style={{ height: 'var(--bt-chart-h, 300px)' }}>
            请选择至少 2 个任务以查看相关性矩阵
          </div>
        )}
      </div>
    </div>
  )
}
