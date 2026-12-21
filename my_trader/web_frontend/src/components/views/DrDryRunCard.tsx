import { useEffect, useState } from 'react'
import { ShieldCheck, ShieldAlert, ShieldQuestion } from 'lucide-react'
import { fetchWithAuth } from '@/lib/auth'

// R5-17①（2026-09-20）：DR/演练只读面板卡片。
// 真实 DR 仍是 R3 续验 BLOCKED 项；本卡片只读 dry-run 组件预检产物，不构成真实 DR 证据。
interface DrDryRunReport {
  available: boolean
  path?: string
  mtime?: number
  note?: string
  report?: {
    scenarios_total?: number
    scenarios_passed?: number
    passed?: number
    total?: number
    status?: string
    [key: string]: unknown
  }
  error?: string
}

function extractCounts(report: DrDryRunReport['report']): { passed: number; total: number } | null {
  if (!report) return null
  const total = report.scenarios_total ?? report.total
  const passed = report.scenarios_passed ?? report.passed
  if (typeof total === 'number' && typeof passed === 'number') return { passed, total }
  return null
}

export function DrDryRunCard() {
  const [data, setData] = useState<DrDryRunReport | null>(null)

  useEffect(() => {
    let active = true
    async function load() {
      try {
        const { data: d, ok } = await fetchWithAuth<DrDryRunReport>('/api/dr/dry_run_latest')
        if (active && ok && d) setData(d)
      } catch {
        // 端点不可达静默（下一轮不轮询——dry-run 产物低频）
      }
    }
    load()
    return () => { active = false }
  }, [])

  const counts = data ? extractCounts(data.report) : null
  const Icon = !data?.available ? ShieldQuestion : counts && counts.passed === counts.total ? ShieldCheck : ShieldAlert
  const tone = !data?.available
    ? 'text-muted-foreground'
    : counts && counts.passed === counts.total
      ? 'text-emerald-500'
      : 'text-amber-500'

  return (
    <div className="rounded-md border bg-card p-3" data-testid="dr-dryrun-card">
      <div className="flex items-center gap-2">
        <Icon className={`h-4 w-4 ${tone}`} aria-hidden="true" />
        <span className="text-xs font-semibold">DR 灾备演练（dry-run 预检）</span>
      </div>
      <div className="mt-2 text-[11px] text-muted-foreground">
        {!data && '加载中…'}
        {data && !data.available && (data.note === 'no dry-run artifact found' ? '暂无 dry-run 演练产物' : `产物不可用: ${data.error ?? data.note ?? '未知'}`)}
        {data?.available && (
          <>
            <div>
              场景通过: {counts ? `${counts.passed}/${counts.total}` : '未知'}
              {data.path && <span className="ml-2 font-mono text-[10px]">{data.path}</span>}
            </div>
            <div className="mt-1 text-[10px] text-amber-600 dark:text-amber-400">
              组件预检产物，不构成真实 DR 证据（真实 Windows DR 为发布阻断项，见 R3 续验）
            </div>
          </>
        )}
      </div>
    </div>
  )
}
