/**
 * ABLiveSLOPanel — Sprint 2-C followup (2026-05-19) 本周 SLO 卡.
 *
 * 在 ABLiveView 上方挂一行 <ABLiveSLOPanel /> 即可; 独立 fetch /api/ab/slo,
 * 不与既有 today/week reports 路径耦合 — 这样 PR #110 的 git blame 不被污染.
 *
 * 字段对齐 python/ab_live/report.py:format_slo_summary:
 *   champion / candidate: { n_decisions, n_outcomes, win_rate, avg_pnl, sum_pnl,
 *                            latency_ms_p99, n_errors }
 *   deltas: { win_rate, avg_pnl, latency_ms_p99 }
 *   decision_share: { champion, candidate }
 *
 * 4 项核心 SLO (用户需求):
 *   1. champion vs candidate p99 latency
 *   2. 成交滑点 (用 avg_pnl 代表, 真实数据接入 broker 滑点字段后替换)
 *   3. decision share (candidate 流量占比)
 *   4. 7 日 win_rate delta
 *
 * 红线: 仅 GET; 单独组件; mount 失败不影响 ABLiveView 主体.
 */
import { useEffect, useState, useCallback } from 'react'
import { Activity, AlertTriangle, TrendingUp, TrendingDown } from 'lucide-react'
import { Card, CardHeader, CardTitle, CardContent, CardDescription } from '@/components/ui/card'
import { Badge } from '@/components/ui/badge'
import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { devNoop } from '@/lib/utils'

interface SLOVariant {
  n_decisions: number
  n_outcomes: number
  win_rate: number | null
  avg_pnl: number | null
  sum_pnl: number | null
  latency_ms_p99: number | null
  n_errors: number
}

interface SLODeltas {
  win_rate: number | null
  avg_pnl: number | null
  latency_ms_p99: number | null
}

interface SLOEntry {
  experiment_id: string
  generated_at: string
  days: number | null
  status: string
  traffic_pct: number
  description: string
  total_decisions: number
  total_outcomes: number
  champion: SLOVariant
  candidate: SLOVariant
  decision_share: {
    champion: number | null
    candidate: number | null
  }
  deltas: SLODeltas
  forced_reasons: Record<string, number>
}

interface SLOResponse {
  success: boolean
  days: number
  experiments: SLOEntry[]
  total?: number
  warning?: string
}

export interface ABLiveSLOPanelProps {
  days?: number
}

function fmtPct(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return '—'
  return `${(v * 100).toFixed(1)}%`
}

function fmtNum(v: number | null | undefined, digits = 2): string {
  if (v == null || !Number.isFinite(v)) return '—'
  return v.toFixed(digits)
}

function fmtDeltaPct(v: number | null | undefined): { text: string; tone: 'up' | 'down' | 'flat' } {
  if (v == null || !Number.isFinite(v)) return { text: '—', tone: 'flat' }
  const t = `${v >= 0 ? '+' : ''}${(v * 100).toFixed(1)}%`
  if (v > 0.005) return { text: t, tone: 'up' }
  if (v < -0.005) return { text: t, tone: 'down' }
  return { text: t, tone: 'flat' }
}

function fmtDeltaNum(v: number | null | undefined, digits = 2): { text: string; tone: 'up' | 'down' | 'flat' } {
  if (v == null || !Number.isFinite(v)) return { text: '—', tone: 'flat' }
  const t = `${v >= 0 ? '+' : ''}${v.toFixed(digits)}`
  if (v > 0.05) return { text: t, tone: 'up' }
  if (v < -0.05) return { text: t, tone: 'down' }
  return { text: t, tone: 'flat' }
}

export function ABLiveSLOPanel({ days = 7 }: ABLiveSLOPanelProps) {
  const [entries, setEntries] = useState<SLOEntry[]>([])
  const [warning, setWarning] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [loading, setLoading] = useState(false)

  const fetchSLO = useCallback(async () => {
    setLoading(true)
    setError(null)
    setWarning(null)
    try {
      const res = await fetch(apiUrl(`/api/ab/slo?days=${days}`), {
        credentials: 'include',
        headers: await authHeaders(),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        setError(`SLO 接口 ${res.status}`)
        return
      }
      const data = (await res.json()) as SLOResponse
      setEntries(Array.isArray(data.experiments) ? data.experiments : [])
      if (data.warning) setWarning(data.warning)
    } catch (e) {
      const msg = e instanceof Error ? e.message : '网络异常'
      setError(msg)
      devNoop('ABLiveSLOPanel:fetchSLO')
    } finally {
      setLoading(false)
    }
  }, [days])

  // eslint-disable-next-line react-hooks/set-state-in-effect -- 初次加载 fetch, 与 ABLiveView refresh 同 pattern
  useEffect(() => { void fetchSLO() }, [fetchSLO])

  return (
    <Card data-testid="ablive-slo-panel">
      <CardHeader className="pb-2">
        <CardTitle className="flex items-center gap-2 text-xs">
          <Activity className="h-3.5 w-3.5 text-primary" />
          本周 SLO ({days} 日窗口)
          <Badge variant="outline" className="text-[10px]">read-only</Badge>
          {loading && <Badge variant="secondary" className="text-[10px]">加载中</Badge>}
        </CardTitle>
        <CardDescription className="text-[10px]">
          champion vs candidate p99 latency / 成交滑点 (avg_pnl) / decision share / 7 日 win_rate delta;
          archived 实验默认不在此; 数据来源 <code>/api/ab/slo</code>.
        </CardDescription>
      </CardHeader>
      <CardContent className="p-0">
        {error && (
          <div className="px-3 py-2 text-[11px] text-destructive flex items-center gap-1">
            <AlertTriangle className="h-3.5 w-3.5" /> {error}
          </div>
        )}
        {!error && warning && (
          <div className="px-3 py-2 text-[11px] text-muted-foreground">
            {warning === 'no_ab_journal_files'
              ? '尚无 ab_decisions.jsonl — 等 active 实验跑出首批决策后即有数据.'
              : warning}
          </div>
        )}
        {!error && entries.length === 0 && !warning && (
          <div className="px-3 py-2 text-[11px] text-muted-foreground" data-testid="ablive-slo-empty">
            尚无 active / draft / paused 实验.
          </div>
        )}
        {entries.length > 0 && (
          <div className="overflow-x-auto">
            <table className="w-full text-[11px]">
              <thead className="bg-muted/40">
                <tr>
                  <th className="px-2 py-1 text-left">实验</th>
                  <th className="px-2 py-1 text-left">状态</th>
                  <th className="px-2 py-1 text-right">candidate share</th>
                  <th className="px-2 py-1 text-right">champ p99</th>
                  <th className="px-2 py-1 text-right">cand p99</th>
                  <th className="px-2 py-1 text-right">Δ win_rate</th>
                  <th className="px-2 py-1 text-right">Δ avg_pnl</th>
                </tr>
              </thead>
              <tbody>
                {entries.map((e) => <SLORow key={e.experiment_id} entry={e} />)}
              </tbody>
            </table>
          </div>
        )}
      </CardContent>
    </Card>
  )
}

function SLORow({ entry }: { entry: SLOEntry }) {
  const winDelta = fmtDeltaPct(entry.deltas.win_rate)
  const pnlDelta = fmtDeltaNum(entry.deltas.avg_pnl)
  return (
    <tr className="border-t hover:bg-muted/20" data-testid={`ablive-slo-row-${entry.experiment_id}`}>
      <td className="px-2 py-1">
        <div className="font-mono">{entry.experiment_id}</div>
        <div className="text-[10px] text-muted-foreground">{entry.description}</div>
      </td>
      <td className="px-2 py-1">
        <Badge variant="outline" className="text-[10px]">{entry.status}</Badge>
        <span className="ml-1 text-[10px] text-muted-foreground">{entry.traffic_pct}%</span>
      </td>
      <td className="px-2 py-1 text-right tabular-nums">{fmtPct(entry.decision_share.candidate)}</td>
      <td className="px-2 py-1 text-right tabular-nums">{fmtNum(entry.champion.latency_ms_p99)}</td>
      <td className="px-2 py-1 text-right tabular-nums">{fmtNum(entry.candidate.latency_ms_p99)}</td>
      <td className={`px-2 py-1 text-right tabular-nums ${
        winDelta.tone === 'up'
          ? 'text-emerald-600 dark:text-emerald-400'
          : winDelta.tone === 'down'
            ? 'text-destructive'
            : ''
      }`}>
        <span className="inline-flex items-center justify-end gap-0.5">
          {winDelta.tone === 'up' && <TrendingUp className="h-3 w-3" />}
          {winDelta.tone === 'down' && <TrendingDown className="h-3 w-3" />}
          {winDelta.text}
        </span>
      </td>
      <td className={`px-2 py-1 text-right tabular-nums ${
        pnlDelta.tone === 'up'
          ? 'text-emerald-600 dark:text-emerald-400'
          : pnlDelta.tone === 'down'
            ? 'text-destructive'
            : ''
      }`}>{pnlDelta.text}</td>
    </tr>
  )
}
