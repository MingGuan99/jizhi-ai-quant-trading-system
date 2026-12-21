import { useEffect, useState } from 'react'
import { comparisonLabel } from '../shared/backtestManifest'
import { postStatisticalSignificance } from '../shared/backtestApi'
import type { SignificanceMatrixEntry } from '../shared/backtestApi'

// T-P3-3 (2026-07-24): 自 ComparisonView 抽出的统计显著性区——数据获取 state/effect
// 与渲染逐字迁移, DOM 结构不变; 主装配根瘦身, god-component 棘轮上限随之下调.

interface SignificanceMatrixProps {
  jobIds: string[]
}

export function SignificanceMatrix({ jobIds }: SignificanceMatrixProps) {
  // P1-3: 统计显著性检验数据获取
  const [significance, setSignificance] = useState<{
    key: string
    error: string | null
    matrix: Record<string, Record<string, SignificanceMatrixEntry>> | null
    ids: string[]
  } | null>(null)

  useEffect(() => {
    if (jobIds.length < 2) return
    const key = jobIds.join('|')
    let cancelled = false
    postStatisticalSignificance(jobIds)
      .then((resp) => {
        if (cancelled) return
        const data = resp.data
        if (!resp.ok || data?.statistical_comparison_allowed !== true) {
          setSignificance({ key, error: comparisonLabel(data?.comparison_differences ?? data?.detail?.comparison_differences), matrix: null, ids: [] })
          return
        }
        if (!data?.significance_matrix) {
          setSignificance({ key, error: '请求失败', matrix: null, ids: [] })
          return
        }
        setSignificance({
          key,
          error: null,
          matrix: data.significance_matrix,
          ids: Array.isArray(data.job_ids) && data.job_ids.length > 0 ? data.job_ids : jobIds,
        })
      })
      .catch((e: unknown) => {
        if (cancelled) return
        setSignificance({
          key,
          error: e instanceof Error ? e.message : String(e),
          matrix: null,
          ids: [],
        })
      })
    return () => {
      cancelled = true
    }
  }, [jobIds])

  const jobIdsKey = jobIds.join('|')
  const sigLoading = jobIds.length >= 2 && (!significance || significance.key !== jobIdsKey)
  const sigError = significance && significance.key === jobIdsKey ? significance.error : null

  if (jobIds.length < 2) return null

  // P1-3: 统计显著性检验 (两两 t-test, >=2 个任务时渲染)
  return (
    <div className="mt-4">
      <div className="mb-1.5 text-[var(--bt-font-sm)] font-semibold text-muted-foreground">统计显著性 (t-test)</div>
      {sigLoading ? (
        <div className="flex h-[200px] items-center justify-center rounded border text-xs text-muted-foreground">
          计算显著性检验中…
        </div>
      ) : sigError ? (
        <div className="rounded border px-3 py-4 text-center text-xs text-muted-foreground">
          显著性检验加载失败: {sigError}
        </div>
      ) : significance?.matrix && significance.ids.length >= 2 ? (
        <div className="overflow-x-auto">
          <table className="w-full text-xs">
            <thead>
              <tr className="border-b">
                <th className="px-2 py-1 text-left font-medium text-muted-foreground">vs</th>
                {significance.ids.map((jid) => (
                  <th key={jid} className="px-2 py-1 text-center font-medium text-muted-foreground">
                    <span className="font-mono" title={jid}>{jid.length > 8 ? `${jid.slice(0, 8)}...` : jid}</span>
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {significance.ids.map((j1) => (
                <tr key={j1} className="border-b last:border-0">
                  <td className="px-2 py-1 font-mono text-muted-foreground">
                    {j1.length > 8 ? `${j1.slice(0, 8)}...` : j1}
                  </td>
                  {significance.ids.map((j2) => {
                    // I1-103: 对角格（自身对自身）为后端占位值 t=0.00/p=1.0000，
                    // 渲染成检验结果误导 —— 渲染「—」
                    if (j1 === j2) return <td key={j2} className="px-2 py-1 text-center text-muted-foreground">—</td>
                    const cell = significance.matrix?.[j1]?.[j2]
                    if (!cell) return <td key={j2} className="px-2 py-1 text-center">-</td>
                    const { t_statistic, p_value, significant } = cell
                    const isSignificant = significant === 1
                    return (
                      <td key={j2} className={`px-2 py-1 text-center font-mono ${isSignificant ? 'bg-red-100 dark:bg-red-950/30' : ''}`}>
                        <div className={`text-right ${isSignificant ? 'text-destructive' : ''}`}>
                          {t_statistic.toFixed(2)}
                        </div>
                        <div className="text-[var(--bt-font-xs)] text-muted-foreground">
                          p={p_value.toFixed(4)}
                        </div>
                      </td>
                    )
                  })}
                </tr>
              ))}
            </tbody>
          </table>
          <div className="mt-1 text-[var(--bt-font-xs)] text-muted-foreground">
            红色背景表示 p-value &lt; 0.05（差异统计显著），显示 t-statistic 和 p-value
          </div>
        </div>
      ) : null}
    </div>
  )
}
