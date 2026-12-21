import { useCallback, useEffect, useState } from 'react'
import { Activity, CheckCircle2, CircleAlert, RefreshCw, ShieldCheck } from 'lucide-react'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { fetchWithAuth } from '@/lib/auth'
import { useAppStore } from '@/stores/app'
import { IntelCatchupCard } from './IntelCatchupCard'

type OpsDomain = {
  domain: string
  blocker_id: string
  status: 'passed' | 'deferred' | 'blocked' | string
  enabled_by_default?: boolean
  consumer_policy?: string
  output_policy?: string
  owner?: string
  activation_predicate?: string
  evidence_ref?: string | null
  reason_code?: string | null
}

type OpsStatus = {
  schema_version?: number
  generated_at?: string | null
  source_revision?: string | null
  candidate_id?: string | null
  platform_scope?: string
  core_ready: boolean
  full_ready: boolean
  core?: {
    status?: string
    reason_code?: string | null
    owner?: string
    activation_predicate?: string
    evidence_ref?: string | null
  }
  domains: OpsDomain[]
  state?: {
    readiness_file?: string
    domains_file?: string
    read_only?: boolean
    reason_code?: string | null
  }
}

type CoreSummary = {
  state: 'healthy' | 'empty' | 'blocked' | string
  source?: string
  observed_at?: string | null
  error_code?: string | null
  data?: {
    candidate_id?: string
    task_counts?: Record<string, number>
    source_counts?: Record<string, number>
    run_counts?: Record<string, number>
    artifact_count?: number
    latest_run?: { run_id?: string; status?: string; quality_state?: string } | null
  }
}

function countLabel(value: unknown) {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : '未知'
}

function sourceCount(counts: Record<string, number> | undefined) {
  if (!counts || typeof counts !== 'object' || Array.isArray(counts)) return '未知'
  const values = Object.values(counts)
  if (values.some(value => !Number.isSafeInteger(value) || value < 0)) return '未知'
  const total = values.reduce((sum, value) => sum + value, 0)
  return countLabel(total)
}

function ReadinessBadge({ ready, label, status }: { ready: boolean; label: string; status?: string }) {
  const deferred = status === 'deferred'
  const isReady = ready && !deferred && status !== 'blocked'
  return (
    <Badge variant={isReady ? 'default' : deferred ? 'outline' : 'destructive'} className="gap-1">
      {isReady ? <CheckCircle2 className="size-3" /> : <CircleAlert className="size-3" />}
      {label}: {deferred ? '待验收' : isReady ? 'READY' : 'BLOCKED'}
    </Badge>
  )
}

function DomainBadge({ status }: { status: string }) {
  const label = status === 'passed' ? '已通过' : status === 'blocked' ? '阻断' : status === 'deferred' ? '后置' : '未知'
  return <Badge variant={status === 'passed' ? 'default' : status === 'blocked' ? 'destructive' : 'outline'}>{label}</Badge>
}

export function IntelOpsView() {
  const [summary, setSummary] = useState<OpsStatus | null>(null)
  const [coreSummary, setCoreSummary] = useState<CoreSummary | null>(null)
  const [loading, setLoading] = useState(true)
  const [failed, setFailed] = useState(false)
  const isAdmin = useAppStore((s) => s.userRole === 'admin')

  const applyResponse = useCallback(({ data, ok }: { data: OpsStatus | null; ok: boolean }) => {
    if (ok && data && Array.isArray(data.domains)) {
      setSummary(data)
      setFailed(false)
    } else {
      setSummary(null)
      setFailed(true)
    }
  }, [])

  const applyCoreResponse = useCallback(({ data, ok }: { data: CoreSummary | null; ok: boolean }) => {
    setCoreSummary(ok && data && typeof data.state === 'string' ? data : null)
  }, [])

  const load = useCallback(async () => {
    setLoading(true)
    try {
      const [statusResponse, coreResponse] = await Promise.all([
        fetchWithAuth<OpsStatus>('/api/intel/ops/status'),
        fetchWithAuth<CoreSummary>('/api/intel/ops/core/summary').catch(() => ({ ok: false, data: null })),
      ])
      applyResponse(statusResponse)
      applyCoreResponse(coreResponse)
    } catch {
      setSummary(null)
      setCoreSummary(null)
      setFailed(true)
    } finally {
      setLoading(false)
    }
  }, [applyCoreResponse, applyResponse])

  useEffect(() => {
    let alive = true
    Promise.all([
      fetchWithAuth<OpsStatus>('/api/intel/ops/status'),
      fetchWithAuth<CoreSummary>('/api/intel/ops/core/summary').catch(() => ({ ok: false, data: null })),
    ])
      .then(([statusResponse, coreResponse]) => {
        if (alive) {
          applyResponse(statusResponse)
          applyCoreResponse(coreResponse)
        }
      })
      .catch(() => {
        if (alive) {
          setSummary(null)
          setCoreSummary(null)
          setFailed(true)
        }
      })
      .finally(() => {
        if (alive) setLoading(false)
      })
    return () => {
      alive = false
    }
  }, [applyCoreResponse, applyResponse])

  return (
    <div className="flex h-full flex-col overflow-hidden" data-testid="intel-ops-view">
      <header className="flex shrink-0 items-center justify-between border-b px-4 py-3">
        <div>
          <h2 className="flex items-center gap-2 text-base font-semibold">
            <Activity className="size-4 text-primary" /> 投研平台运维
          </h2>
          <p className="mt-1 text-xs text-muted-foreground">核心运行账本与验收收据（只读）</p>
        </div>
        <Button variant="outline" size="sm" onClick={() => void load()} disabled={loading} aria-label="刷新运维状态">
          <RefreshCw className={loading ? 'mr-1 size-3 animate-spin' : 'mr-1 size-3'} /> 刷新
        </Button>
      </header>

      <div className="min-h-0 flex-1 overflow-auto p-4">
        {isAdmin ? (
          <div className="mb-4">
            <IntelCatchupCard />
          </div>
        ) : null}
        {loading && !summary ? <div className="text-sm text-muted-foreground">加载中…</div> : null}
        {failed ? (
          <Card>
            <CardContent className="flex items-center gap-2 py-6 text-sm text-destructive">
              <CircleAlert className="size-4" /> 运维状态接口不可用，未显示推断数据。
            </CardContent>
          </Card>
        ) : null}
        {summary ? (
          <div className="space-y-4">
            <Card>
              <CardHeader className="pb-3"><CardTitle className="text-sm">运行事实与验收范围</CardTitle></CardHeader>
              <CardContent className="space-y-2 text-xs text-muted-foreground">
                <p>当前页面读取核心运行账本和验收收据，不提供逐任务的当日调度诊断。</p>
                <p>账本可读不代表任务成功；缺少运行、质量或产物证据时保持未知。验收收据缺失不等于业务执行失败。</p>
              </CardContent>
            </Card>
            <Card>
              <CardHeader className="pb-3">
                <CardTitle className="flex flex-wrap items-center gap-2 text-sm">
                  <ShieldCheck className="size-4" /> 验收收据（非当前运行状态）
                  <ReadinessBadge ready={summary.core_ready} label="核心" status={summary.core?.status} />
                  <ReadinessBadge
                    ready={summary.full_ready}
                    label="全域"
                    status={
                      summary.core?.status === 'blocked' || summary.domains.some((item) => item.status === 'blocked')
                        ? 'blocked'
                        : summary.core?.status
                    }
                  />
                </CardTitle>
              </CardHeader>
              <CardContent className="grid gap-2 text-xs text-muted-foreground sm:grid-cols-2 lg:grid-cols-4">
                <div>范围：<span className="text-foreground">{summary.platform_scope ?? '未知'}</span></div>
                <div>候选：<span className="text-foreground">{summary.candidate_id ?? '未生成'}</span></div>
                <div>版本：<span className="text-foreground">{summary.source_revision ?? '未生成'}</span></div>
                <div>收据：<span className="text-foreground">{summary.generated_at ?? '未生成'}</span></div>
                <div className="sm:col-span-2 lg:col-span-4">来源：{summary.state?.readiness_file || '未提供'}；后置域：{summary.state?.domains_file || '未提供'}</div>
                {summary.core?.reason_code ? <div className="sm:col-span-2 lg:col-span-4 text-destructive">核心原因：{summary.core.reason_code}</div> : null}
              </CardContent>
            </Card>

            <Card data-testid="intel-core-summary">
              <CardHeader className="pb-3">
                <CardTitle className="flex items-center gap-2 text-sm">
                  <Activity className="size-4" /> 核心运行账本
                  <Badge variant={coreSummary?.state === 'healthy' ? 'default' : 'outline'}>
                    {coreSummary?.state === 'healthy' ? '账本可读' : coreSummary?.state ?? '不可用'}
                  </Badge>
                </CardTitle>
              </CardHeader>
              <CardContent className="grid gap-2 text-xs text-muted-foreground sm:grid-cols-2 lg:grid-cols-4">
                <div>任务：<span className="text-foreground">{coreSummary?.data?.task_counts ? JSON.stringify(coreSummary.data.task_counts) : '未知'}</span></div>
                <div>运行：<span className="text-foreground">{coreSummary?.data?.run_counts ? JSON.stringify(coreSummary.data.run_counts) : '未知'}</span></div>
                <div>来源登记：<span className="text-foreground">{sourceCount(coreSummary?.data?.source_counts)}</span></div>
                <div>产物：<span className="text-foreground">{countLabel(coreSummary?.data?.artifact_count)}</span></div>
                <div>最新运行：<span className="text-foreground">{coreSummary?.data?.latest_run === null ? '未记录运行' : coreSummary?.data?.latest_run?.run_id ?? '未知'}</span></div>
                <div>运行状态：<span className="text-foreground">{coreSummary?.data?.latest_run?.status?.trim() || '未知'}</span></div>
                <div>质量状态：<span className="text-foreground">{coreSummary?.data?.latest_run?.quality_state?.trim() || '未知'}</span></div>
                <div>观察时间：<span className="text-foreground">{coreSummary?.observed_at?.trim() || '未知'}</span></div>
                <div>数据来源：<span className="text-foreground">{coreSummary?.source?.trim() || '未知'}</span></div>
                <p className="sm:col-span-2 lg:col-span-4">账本可读仅说明读取状态；最新运行结果与质量分别列示。</p>
                {!coreSummary ? <div className="sm:col-span-2 lg:col-span-4 text-destructive">运行账本接口不可用，运行次数与产物数量未知。</div> : null}
                {coreSummary?.error_code ? <div className="sm:col-span-2 lg:col-span-4 text-destructive">账本原因：{coreSummary.error_code}</div> : null}
              </CardContent>
            </Card>

            <div className="grid gap-4 lg:grid-cols-2 xl:grid-cols-3">
              {summary.domains.map((item) => (
                <Card key={item.domain}>
                  <CardHeader className="pb-3">
                    <CardTitle className="flex items-center justify-between gap-2 text-sm">
                      <span>{item.domain}</span>
                      <DomainBadge status={item.status} />
                    </CardTitle>
                  </CardHeader>
                  <CardContent className="space-y-2 text-xs">
                    <div className="text-muted-foreground">阻断项：<span className="font-mono text-foreground">{item.blocker_id}</span></div>
                    <div>责任方：{item.owner?.trim() || '未登记'}</div>
                    <div className="text-muted-foreground">解除条件：{item.activation_predicate ?? '未登记'}</div>
                    <div className="text-muted-foreground">证据：{item.evidence_ref ?? '未生成'}</div>
                    {item.reason_code ? <div className="text-destructive">原因：{item.reason_code}</div> : null}
                  </CardContent>
                </Card>
              ))}
            </div>

            <p className="text-xs text-muted-foreground">
              后置域状态为“已通过”前，不得作为生产 reader/writer 或研究、回测输入。本页除管理员可见的「当日补跑」外只消费运行期收据，不执行写操作。
            </p>
          </div>
        ) : null}
      </div>
    </div>
  )
}

