/**
 * 门禁健康页 (CI SPEC R17/AR-04, 2026-08-27)
 *
 * 只读消费 /api/gate/summary：L3 每日兜底裁决/心跳、增量门禁 junit 汇总、
 * 周频与真连三班历史尾。无产物时 degraded 渲染（不报错不空转）。
 */
import { useEffect, useState } from 'react'
import { Activity, FileClock, ShieldCheck } from 'lucide-react'
import { Badge } from '@/components/ui/badge'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { fetchWithAuth } from '@/lib/auth'

interface GateSummary {
  /** R11-A-1: 本机是否有门禁环境（门禁页仅开发/值守机可用） */
  available?: boolean
  reason?: string
  detail?: string
  daily_latest: { status?: string; verdict?: string; date?: string } | null
  daily_heartbeat: { at?: string; status?: string } | null
  gate_junit: { tests?: number; fail?: number } | null
  history_tail: Array<{ kind?: string; status?: string; date?: string }>
  slow_history_tail: Array<{ status?: string; date?: string }>
  xtquant_live_tail: Array<{ slot?: string; status?: string; date?: string }>
  // AW-4b: l3_alert 本地轨（CI_ALERTS.log）尾部行 —— 看门狗/哨兵告警从
  // 「写而不读」转正为页面可见
  ci_alerts_tail: string[]
}

function StatusBadge({ status }: { status: string | undefined }) {
  if (!status) return <span className="text-muted-foreground">—</span>
  const ok = status === 'PASS'
  return <Badge variant={ok ? 'default' : 'destructive'}>{status}</Badge>
}

// 与后端 gate_health._ALERT_SOURCES / _ALERT_LEVELS 对齐：只列 l3_alert 写入面
// 真实登记的标签，避免下拉项筛出空结果。
const ALERT_SOURCES = [
  'task-sentinel',
  'intel-watchdog',
  'batch-output-sentinel',
  'slow周频',
  'project-scheduler',
  'L3兜底',
] as const
const ALERT_LEVELS = ['critical', 'info'] as const

function summaryUrl(source: string, level: string): string {
  const params = new URLSearchParams()
  if (source) params.set('source', source)
  if (level) params.set('level', level)
  const query = params.toString()
  return query ? `/api/gate/summary?${query}` : '/api/gate/summary'
}

function AlertFilters({
  source,
  level,
  onSourceChange,
  onLevelChange,
  onClear,
}: {
  source: string
  level: string
  onSourceChange: (value: string) => void
  onLevelChange: (value: string) => void
  onClear: () => void
}) {
  return (
    <div className="flex flex-wrap items-end gap-3 text-sm" data-testid="gate-health-alert-filters">
      <div className="flex flex-col gap-1">
        <label htmlFor="gate-alert-source" className="text-xs text-muted-foreground">
          告警来源
        </label>
        <select
          id="gate-alert-source"
          className="h-8 rounded-md border bg-background px-2 text-xs"
          value={source}
          onChange={(e) => onSourceChange(e.target.value)}
        >
          <option value="">全部来源</option>
          {ALERT_SOURCES.map((item) => (
            <option key={item} value={item}>
              {item}
            </option>
          ))}
        </select>
      </div>
      <div className="flex flex-col gap-1">
        <label htmlFor="gate-alert-level" className="text-xs text-muted-foreground">
          告警级别
        </label>
        <select
          id="gate-alert-level"
          className="h-8 rounded-md border bg-background px-2 text-xs"
          value={level}
          onChange={(e) => onLevelChange(e.target.value)}
        >
          <option value="">全部级别</option>
          {ALERT_LEVELS.map((item) => (
            <option key={item} value={item}>
              {item}
            </option>
          ))}
        </select>
      </div>
      <button
        type="button"
        className="h-8 rounded-md border px-3 text-xs text-muted-foreground"
        onClick={onClear}
      >
        清空告警筛选
      </button>
    </div>
  )
}

export function GateHealthView() {
  const [summary, setSummary] = useState<GateSummary | null>(null)
  const [failed, setFailed] = useState(false)
  const [source, setSource] = useState('')
  const [level, setLevel] = useState('')

  useEffect(() => {
    let alive = true
    fetchWithAuth<GateSummary>(summaryUrl(source, level)).then(({ data, ok }) => {
      if (!alive) return
      if (ok && data) {
        setSummary(data)
        setFailed(false)
      } else {
        setFailed(true)
      }
    })
    return () => {
      alive = false
    }
  }, [source, level])

  if (failed) {
    return <div className="p-4 text-sm text-muted-foreground">门禁健康数据不可用（Web 未连引擎或后端未就绪）</div>
  }
  if (!summary) {
    return <div className="p-4 text-sm text-muted-foreground">加载中…</div>
  }
  const filters = (
    <AlertFilters
      source={source}
      level={level}
      onSourceChange={setSource}
      onLevelChange={setLevel}
      onClear={() => {
        setSource('')
        setLevel('')
      }}
    />
  )
  // R11-A-1: 本机无门禁环境（非开发/值守机）——如实说明，不再让客户以为是后端故障
  // 2026-11-25：客户机无门禁环境，但任务哨兵等告警仍落 STATE 根；降级态照样展示告警流水，
  // 否则「计划任务被物理禁用」这类故障只落盘、界面无处可看。
  if (summary.available === false) {
    return (
      <div className="space-y-4 p-4" data-testid="gate-health-unavailable">
        <div className="text-sm text-muted-foreground">
          本机无门禁环境，门禁部分仅开发/值守机可用。
          {summary.detail ? <div className="mt-1 text-xs">{summary.detail}</div> : null}
        </div>
        {filters}
        <AlertsTailCard lines={summary.ci_alerts_tail ?? []} />
      </div>
    )
  }
  const daily = summary.daily_latest
  const hb = summary.daily_heartbeat
  const junit = summary.gate_junit
  // 防御：载荷缺键（后端降级/版本错配）时按空列表渲染，避免渲染期 TypeError
  const historyTail = summary.history_tail ?? []
  const slowTail = summary.slow_history_tail ?? []
  const liveTail = summary.xtquant_live_tail ?? []
  const alertsTail = summary.ci_alerts_tail ?? []
  return (
    <div className="space-y-4 p-4">
      {filters}
      <div className="grid gap-4 md:grid-cols-2" data-testid="gate-health">
        <Card>
        <CardHeader>
          <CardTitle className="flex items-center gap-2 text-sm">
            <Activity className="size-4" /> L3 每日兜底
          </CardTitle>
        </CardHeader>
        <CardContent className="space-y-1 text-sm">
          <div>
            最近裁决：<StatusBadge status={daily?.status} />
            {daily?.verdict ? <div className="mt-1 text-xs text-muted-foreground">{daily.verdict}</div> : null}
          </div>
          <div>
            最近成功心跳：
            {hb ? (
              <>
                {hb.at ?? '—'} <StatusBadge status={hb.status} />
              </>
            ) : (
              <span>从未成功</span>
            )}
          </div>
        </CardContent>
      </Card>
      <Card>
        <CardHeader>
          <CardTitle className="flex items-center gap-2 text-sm">
            <ShieldCheck className="size-4" /> 增量门禁 junit
          </CardTitle>
        </CardHeader>
        <CardContent className="text-sm">
          {junit
            ? `用例 ${junit.tests ?? '?'} · 失败 ${junit.fail ?? '?'}`
            : '暂无增量门禁产物'}
        </CardContent>
      </Card>
      <Card>
        <CardHeader>
          <CardTitle className="flex items-center gap-2 text-sm">
            <FileClock className="size-4" /> 历史尾部（近 5 轮）
          </CardTitle>
        </CardHeader>
        <CardContent className="space-y-1 text-sm">
          {historyTail.length === 0 ? (
            <span className="text-muted-foreground">无记录</span>
          ) : (
            historyTail.map((e, i) => (
              <div key={i} className="flex items-center justify-between text-xs">
                <span>{e.date ?? e.kind ?? '—'}</span>
                <StatusBadge status={e.status} />
              </div>
            ))
          )}
        </CardContent>
      </Card>
      <Card>
        <CardHeader>
          <CardTitle className="flex items-center gap-2 text-sm">
            <FileClock className="size-4" /> 真连三班 / 周频（尾 3）
          </CardTitle>
        </CardHeader>
        <CardContent className="space-y-1 text-sm">
          {liveTail.length === 0 ? (
            <div className="text-xs text-muted-foreground">真连三班：无记录</div>
          ) : (
            liveTail.map((e, i) => (
              <div key={`x${i}`} className="flex items-center justify-between text-xs">
                <span>
                  {e.slot} {e.date}
                </span>
                <StatusBadge status={e.status} />
              </div>
            ))
          )}
          {slowTail.length === 0 ? (
            <div className="mt-1 text-xs text-muted-foreground">周频门禁：无记录</div>
          ) : (
            slowTail.map((e, i) => (
              <div key={`s${i}`} className="flex items-center justify-between text-xs">
                <span>{e.date}</span>
                <StatusBadge status={e.status} />
              </div>
            ))
          )}
        </CardContent>
      </Card>
      <AlertsTailCard lines={alertsTail} />
      </div>
    </div>
  )
}

function AlertsTailCard({ lines }: { lines: string[] }) {
  return (
    <Card data-testid="gate-health-alerts">
      <CardHeader>
        <CardTitle className="flex items-center gap-2 text-sm">
          <FileClock className="size-4" /> 告警流水（CI_ALERTS 尾 20）
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-1 text-sm">
        {lines.length === 0 ? (
          <span className="text-muted-foreground">暂无告警</span>
        ) : (
          lines.map((line, i) => (
            <div key={`c${i}`} className="break-all text-xs text-muted-foreground">
              {line}
            </div>
          ))
        )}
      </CardContent>
    </Card>
  )
}
