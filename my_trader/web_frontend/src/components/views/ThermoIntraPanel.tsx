/**
 * 盘中温度计（战术层）面板 (只读)
 *
 * 数据源: GET /api/thermo/intra (data/intel/thermometer_intra/thermo_intra_*.json 最新快照)
 *        + GET /api/thermo/intra/events (当日事件台账, open 红点)
 * SPEC: docs/盘中温度计战术层_SPEC_20260907.md §7 注记档 —— uncalibrated 段位零行为消费
 */
import { useEffect, useState } from 'react'
import { Thermometer } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { authHeaders, apiUrl, handleAuthError } from '@/lib/auth'
import { EmptyState } from '@/components/ui/empty-state'
import { fmtScore } from './ThermoIntraPanel.helpers'

export interface ThermoIndicator {
  id: string
  name: string
  value?: number | null
  status?: string
  z?: number
}

export interface ThermoIntraResp {
  available: boolean
  date?: string
  slot?: string
  score?: number | null
  stage?: string | null
  stage_status?: string
  message?: string
  indicators?: ThermoIndicator[]
  data_quality?: { coverage?: number; universe?: number; coverage_pct?: number }
  gate?: { state?: string; reason?: string }
  note?: string
}

interface ThermoEventsResp {
  available: boolean
  open_n?: number
  total?: number
}

function scoreTone(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return 'text-muted-foreground'
  if (v >= 5) return 'text-red-500'
  if (v >= 1) return 'text-orange-500'
  if (v > -5) return 'text-emerald-600'
  return 'text-blue-600'
}

export function ThermoIntraPanel() {
  const [data, setData] = useState<ThermoIntraResp | null>(null)
  const [events, setEvents] = useState<ThermoEventsResp | null>(null)
  const [error, setError] = useState<string | null>(null)

  useEffect(() => {
    let cancelled = false
    const load = async () => {
      try {
        const [res, evRes] = await Promise.all([
          fetch(apiUrl('/api/thermo/intra'), { headers: await authHeaders() }),
          fetch(apiUrl('/api/thermo/intra/events'), { headers: await authHeaders() }),
        ])
        if (await handleAuthError(res)) return
        if (!res.ok) throw new Error(`HTTP ${res.status}`)
        const payload = (await res.json()) as ThermoIntraResp
        const evPayload = evRes.ok ? ((await evRes.json()) as ThermoEventsResp) : null
        if (cancelled) return
        setData(payload)
        setEvents(evPayload)
        setError(null)
      } catch (e) {
        if (cancelled) return
        setError(e instanceof Error ? e.message : String(e))
        setData(null)
      }
    }
    void load()
    const timer = window.setInterval(() => void load(), 60_000) // REST 轮询 (SPEC §7 注记档)
    return () => {
      cancelled = true
      window.clearInterval(timer)
    }
  }, [])

  if (!data || !data.available) {
    if (error) return null
    return (
      <Card className="mb-3">
        <CardContent className="pt-4">
          <EmptyState
            title="暂无盘中温度计数据"
            description="交易日 09:35-15:00 每 5 分钟快照; 计划任务 mynautilustrader_intel_thermo_intra"
          />
        </CardContent>
      </Card>
    )
  }

  const dq = data.data_quality
  const openN = events?.open_n ?? 0
  return (
    <Card className="mb-3">
      <CardHeader className="py-2.5">
        <div className="flex items-center gap-2">
          <Thermometer className="h-4 w-4 text-muted-foreground" />
          <CardTitle className="text-sm">盘中温度计</CardTitle>
          <span className="text-xs text-muted-foreground">
            {data.date} {data.slot}
          </span>
          {data.stage_status && data.stage_status !== 'calibrated' ? (
            <span className="rounded bg-muted px-1.5 py-0.5 text-[10px] text-muted-foreground">
              {data.stage_status === 'v1' ? 'v1 映射' : 'uncalibrated'}
            </span>
          ) : null}
          {openN > 0 ? (
            <span
              className="ml-1 inline-flex h-4 min-w-4 items-center justify-center rounded-full bg-red-500 px-1 text-[10px] font-bold text-white"
              aria-label={`${openN} 条未确认事件`}
            >
              {openN}
            </span>
          ) : null}
        </div>
        <div className="mt-1.5 flex flex-wrap gap-x-5 gap-y-1 text-xs text-muted-foreground">
          <span>
            温度 <b className={`text-base ${scoreTone(data.score)}`}>{fmtScore(data.score)}</b>
            {data.stage ? ` · ${data.stage}` : ''}
          </span>
          <span>
            覆盖 <b className="text-foreground">{dq?.coverage ?? '--'}</b>
            {dq?.coverage_pct != null ? ` (${(dq.coverage_pct * 100).toFixed(0)}%)` : ''}
          </span>
          <span>
            开仓闸{' '}
            <b className={data.gate?.state === 'pause' ? 'text-red-500' : 'text-emerald-600'}>
              {data.gate?.state === 'pause' ? '暂停' : '正常'}
            </b>
          </span>
          {data.score == null ? <span>基线缺失, 分位不可得</span> : null}
        </div>
      </CardHeader>
    </Card>
  )
}
