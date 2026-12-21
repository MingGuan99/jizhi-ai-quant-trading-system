import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { Activity, Clock as ClockIcon, Wifi, ShieldCheck, AlertTriangle, Download } from 'lucide-react'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Switch } from '@/components/ui/switch'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { useAppStore } from '@/stores/app'
import { cn } from '@/lib/utils'
import { apiUrl, authHeaders, fetchWithAuth, handleAuthError } from '@/lib/auth'
import {
  fetchXtquantStatus,
  hasRepairCompleted,
  matchedAppliedRepair,
  repairAckMessage,
  requestXtquantRepair,
  setXtquantDataEnabled,
  XTQUANT_REPAIR_POLL_ATTEMPTS,
  XTQUANT_REPAIR_POLL_INTERVAL_MS,
  type XtquantEngineState,
  type XtquantQuoteState,
  type XtquantStatus,
} from '@/lib/xtquantAdmin'
import { filenameFromContentDisposition, saveBlobPreferDialog } from '@/lib/export'
import { normalizeTimestamp } from '@/lib/format'
import { CircuitBreakerStatus } from '@/components/layouts/CircuitBreakerStatus'
import { KernelStatusPanel } from '@/components/views/diagnostics/KernelStatusPanel'
import { DrDryRunCard } from '@/components/views/DrDryRunCard'
import { wsManager } from '@/stores/websocket'
import { useFontZoom } from '@/contexts/font-zoom.hooks'
import { consumeDiagnosticsTab, DIAG_TAB_EVENT, type DiagnosticsTab } from '@/lib/navIntent'
import type { SystemMetrics } from '@/types'
import type { KernelSummary } from '@/types/diagnostics'

interface MetricsHistoryPoint {
  ts: number
  cpu: number | null
  mem: number | null
  latency: number | null
  throughput: number | null
}

interface InfraHealth {
  ts: number
  clock_skew: {
    available: boolean
    ewma_seconds?: number | null
    samples?: number
    last_sample_age_seconds?: number | null
    status?: 'healthy' | 'unhealthy' | 'unknown' | 'stale'
  }
  quote_degradation: {
    available: boolean
    /** 通道不适用（如 xtquant 无 tier 分级降级语义）时后端给的说明码。 */
    reason?: string
    tier?: string
    auto_degrade_enabled?: boolean
    degrade_count?: number
    last_degrade_time?: number
    last_upgrade_time?: number
    level2_unhealthy_seconds?: number
  }
  /** O-2（2026-09-17）：xtquant 行情通道健康（真实信号，非 tier 分级语义）。 */
  xtdata_channel: {
    available: boolean
    /** XtQuantLiveDataClient.get_subscription_status()：订阅丢失/全推失败/待重订阅。 */
    subscription?: {
      active?: string[]
      subscriptions_lost?: boolean
      pending_resubscribe?: string[]
      whole_market_failed?: boolean
      l2_active?: Array<[string, string]>
      /** 2026-09-29：全推供数三态（唯一权威判活出口；旧引擎缺省 ⇒ 不渲染）。
       * `UNKNOWN`（二轮盲审 P2）= 后端原始位不可读 / 健康度计算异常 ⇒ 不可判活，
       * 必须渲染「未知」而**不得**落「正常」。 */
      whole_quote_state?: 'DISABLED' | 'DRY' | 'HEALTHY' | 'UNKNOWN'
      /** 距上次全推回调秒数；null = 未启用 / 从未收到 / 不可判（语义由 state 区分）。 */
      whole_quote_age_sec?: number | null
      whole_quote_reason?: string
      /** 全推范围：全市场 / D-12c 子集池。 */
      whole_quote_scope?: 'whole_market' | 'subset_pool'
      /** 白名单池外标的累计过滤计数 / 白名单规模。 */
      whole_quote_filtered_count?: number
      whole_quote_filter_set_size?: number
      /**
       * 2026-09-29 盲审 P2：是否在「可据此判异常」的交易时段（后端唯一时段权威源
       * `_is_a_share_trading_session` 派生）。午休/收盘后/夜间/周末全推本就停推
       * ⇒ 三态恒为 DRY，而告警通道按设计不发；故 DRY **只在 true 时**才算异常。
       *
       * 缺失形态（二轮盲审 P3 写清，两种后果不同）：
       * · **整族缺失**（旧引擎真实 shape：后端没有本组字段，`state` 也一起缺）
       *   ⇒ 本式 `!== false` 为 true，落回既有行为（DRY 仍计异常），不静默消红；
       * · **畸形部分字段**（`state` 有而本字段缺）—— 后端两者同点构造、不可能只产出
       *   一个，出现即模具被人为破坏 ⇒ 同样按 true 处理（宁可误红不可假绿）。
       */
      whole_quote_in_session?: boolean
    }
    /** XtdataConnectionHub.snapshot()：连接态/port/owner。 */
    hub?: { connected?: boolean; port?: number; owners?: string[] }
    /** get_last_tick_age_seconds()：最近 tick 年龄（秒）。 */
    tick_age_seconds?: number
    /** J8-06（2026-09-22）：是否已收到过 tick —— 后端 0.0 哨兵二义消除；false 时不带 tick_age_seconds，前端不得渲染绿色「正常」。 */
    tick_received?: boolean
    /** 断流自愈重连已触发次数。 */
    stale_reconnect_strikes?: number
    /** 深度模式（当前恒 L1 —— L2 权限未开通）。 */
    depth_mode?: string
    error?: string
  }
  /** INT-9 + 同批补 router 映射：CTP 交易连接健康快照。 */
  ctp_connection: {
    available: boolean
    connected?: boolean
    degraded?: boolean
    disconnect_count?: number
    error?: string
    [k: string]: unknown
  }
  vpn: {
    available: boolean
    state?: string
    attempt?: number
    last_reconnect_time?: number
    offline_cache?: { enabled?: boolean; queue_size?: number; total_cached?: number }
  }
  dr: {
    available: boolean
    active_drill?: Record<string, unknown> | null
    recent_drills?: Array<Record<string, unknown>>
  }
}

function MiniSparkline({ data, color, height = 24 }: { data: number[]; color: string; height?: number }) {
  const fontZoom = useFontZoom()
  if (data.length < 2) return <span className="text-[10px] text-muted-foreground">{'\u2014'}</span>
  const min = data.reduce((m, v) => Math.min(m, v), data[0])
  const max = data.reduce((m, v) => Math.max(m, v), data[0])
  const range = max - min || 1
  const w = 80
  const scaledW = Math.round(w * fontZoom)
  const scaledH = Math.round(height * fontZoom)
  const points = data.map((v, i) => `${(i / (data.length - 1)) * scaledW},${scaledH - ((v - min) / range) * (scaledH - 2 * fontZoom) - fontZoom}`).join(' ')
  return (
    <svg width={scaledW} height={scaledH} className="inline-block" role="img" aria-label={`趋势图: ${data[data.length - 1]?.toFixed(1)}`}>
      <polyline fill="none" stroke={color} strokeWidth={1.5 * fontZoom} points={points} />
    </svg>
  )
}

const MAX_HISTORY = 120

function fmtAge(s: number | null | undefined): string {
  if (s == null || s < 0 || !Number.isFinite(s)) return '—'
  if (s < 60) return `${s.toFixed(1)}s 前`
  if (s < 3600) return `${(s / 60).toFixed(1)} 分钟前`
  return `${(s / 3600).toFixed(1)} 小时前`
}

function InfraHealthPanel({ infra }: { infra: InfraHealth | null }) {
  if (!infra) {
    return (
      <div className="space-y-4">
        <div className="rounded border bg-card p-3 text-[11px] text-muted-foreground">
          基础设施健康端点 /api/infra/health 暂未响应；请确认后端已启动。
        </div>
      </div>
    )
  }

  const cs = infra.clock_skew
  const qd = infra.quote_degradation
  const vpn = infra.vpn
  const dr = infra.dr

  const csSkewMs = (cs.ewma_seconds ?? 0) * 1000
  const csHasSample = (cs.samples ?? 0) > 0 && cs.ewma_seconds != null && Number.isFinite(cs.ewma_seconds)
  const csUnknown = cs.status === 'unknown' || !csHasSample
  const csStale = cs.status === 'stale'
  const csSkewSeverity = !cs.available || csUnknown ? 'muted' : csStale ? 'warning' : cs.status === 'unhealthy' || Math.abs(csSkewMs) > 1000 ? 'destructive' : Math.abs(csSkewMs) > 100 ? 'warning' : 'success'
  const csLabel = !cs.available ? '不可用' : csStale ? '采样过期' : csUnknown ? '等待采样' : cs.status === 'unhealthy' ? '时钟异常' : csSkewSeverity === 'success' ? '正常' : csSkewSeverity === 'warning' ? '偏移' : '严重偏移'

  const xd = infra.xtdata_channel
  const ctp = infra.ctp_connection

  const qdTier = qd.tier ?? '—'
  // O-2 修复（2026-09-17）：生产端 tier 实际值是 'level2_primary' / 'level1_fallback' /
  // 'degraded_offline'（market/quote_degradation.py），而旧实现只比 'level2' / 'level1'
  // → 即使华鑫通道接通，健康态也会渲染成 destructive 红徽。此处两种词汇都接受，
  // 未知值一律 outline（**禁**回退到 destructive，避免未知态被误报成故障）。
  //
  // 「本通道不适用」的判据：`quote_degradation` 段缺失 **且** xtdata 段在线
  // （后者证明 Engine 在线）→ 缺段的原因是本通道无 tier 语义，而非 Engine 离线。
  // 盲审指出：若依赖后端产出 `reason=channel_no_tier_degradation`，则因无生产方
  // 而是**死代码**；改由两段联合派生后该分支在生产可达（xtquant 节点即命中）。
  const qdUnsupported = qd.available === false && xd.available
  const qdSeverity = !qd.available
    ? 'muted'
    : qdTier === 'level2' || qdTier === 'level2_primary'
      ? 'success'
      : qdTier === 'level1' || qdTier === 'level1_fallback'
        ? 'warning'
        : qdTier === 'degraded_offline'
          ? 'destructive'
          : 'outline'

  // xtquant 通道健康严重度：采集异常/hub 断连/订阅丢失/全推失败 = 异常；
  // tick 年龄 > 5s = warning（5s 与 /api/health 的 quote.state 阈值同期）。
  // J8-06（2026-09-22）：tick_received === false（启动后从未收到 tick）不得落
  // success —— 旧实现把哨兵 0.0 当真实年龄，「0.0s 正常」绿色徽章是假绿。
  const xdError = typeof xd.error === 'string' && xd.error.length > 0
  const xdHubDown = xd.hub?.connected === false
  const xdStale = typeof xd.tick_age_seconds === 'number' && xd.tick_age_seconds > 5
  const xdNoTick = xd.tick_received === false
  // 2026-09-29（全推干旱可见性）：`whole_market_failed` 只反映**订阅调用**失败，
  // 「订阅成功但零回调」（DRY）时恒为 false ⇒ 干旱曾被渲染成「正常」。
  const xdWholeState = xd.subscription?.whole_quote_state
  // 2026-09-29 盲审 P2：三态判活是**纯 age 判据** —— 午休（11:31–13:00）/ 收盘后 /
  // 夜间 / 周末全推本就停推 ⇒ 恒判 DRY，而告警通道有交易时段闸（按设计不发）
  // ⇒ 只看 age 的旧渲染每日复现「干旱 + warning」，与告警口径分叉。故 DRY 只在
  // 交易时段内计为异常/显「干旱」；非交易时段中性化。
  //
  // 缺失形态 × 渲染后果（二轮盲审 P3 逐形态写清，替代笼统的「字段缺失」）：
  //   ① **整族缺失**（旧引擎真实 shape：后端整节产出都没有）⇒ `state` 为 undefined，
  //      「全推订阅」落回 `whole_market_failed` 二态（false ⇒ 「正常」），不显「干旱」、
  //      不计 issue —— 旧引擎本就没有三态信息可用，这是既有的向后兼容面；
  //   ② **畸形部分字段**（`state` 有、`in_session` 缺）⇒ 按 true 处理（仍计异常）：
  //      后端两者同点构造、不可能只产出一个，出现即模具被人为破坏，宁可误红不可假绿；
  //   ③ **不可判**（`state === 'UNKNOWN'`：原始位不可读 / 健康度异常）⇒ 渲染「未知」，
  //      **不落正常、不计 issue** —— 与 ① 的区别是后端显式告知「无法判活」，
  //      而非「没有这个维度」。
  const xdWholeInSession = xd.subscription?.whole_quote_in_session !== false
  const xdWholeDry = xdWholeState === 'DRY' && xdWholeInSession
  const xdWholeDryOffSession = xdWholeState === 'DRY' && !xdWholeInSession
  const xdSubIssue =
    xdWholeDry ||
    xd.subscription?.whole_market_failed === true ||
    xd.subscription?.subscriptions_lost === true ||
    (xd.subscription?.pending_resubscribe?.length ?? 0) > 0
  const xdSeverity = !xd.available
    ? 'muted'
    : xdError
      ? 'destructive'
      : xdHubDown || xdSubIssue || xdStale || xdNoTick
        ? 'warning'
        : 'success'
  const ctpError = typeof ctp.error === 'string' && ctp.error.length > 0
  const ctpSeverity = !ctp.available
    ? 'muted'
    : ctpError || ctp.connected === false || ctp.degraded === true
      ? 'destructive'
      : 'success'

  const vpnState = vpn.state ?? '—'
  const vpnSeverity = !vpn.available ? 'muted' : vpnState === 'connected' ? 'success' : vpnState === 'reconnecting' ? 'warning' : 'destructive'

  return (
    <div className="space-y-3">
      <div className="grid gap-3 md:grid-cols-2">
        {/* 时钟偏移 */}
        <div className="rounded border bg-card p-3">
          <div className="mb-2 flex items-center gap-2">
            <ClockIcon className="h-4 w-4 text-primary" />
            <span className="text-[11px] font-semibold">时钟偏移</span>
            <Badge variant={csSkewSeverity === 'success' ? 'success' : csSkewSeverity === 'warning' ? 'warning' : csSkewSeverity === 'destructive' ? 'destructive' : 'outline'} className="text-[8px] h-3.5">
              {csLabel}
            </Badge>
          </div>
          {cs.available ? (
            <div className="grid grid-cols-2 gap-2 text-[11px]">
              <div className="flex items-baseline justify-between">
                <span className="text-muted-foreground">EWMA 偏移</span>
                <span className={cn('font-mono tabular-nums', Math.abs(csSkewMs) > 100 ? 'text-amber-500' : '')}>
                  {csHasSample ? `${csSkewMs.toFixed(2)} ms` : '—'}
                </span>
              </div>
              <div className="flex items-baseline justify-between">
                <span className="text-muted-foreground">观测样本数</span>
                <span className="font-mono tabular-nums">{cs.samples ?? 0}</span>
              </div>
              <div className="col-span-2 flex items-baseline justify-between">
                <span className="text-muted-foreground">最近样本</span>
                <span className="font-mono tabular-nums text-[10px]">{fmtAge(cs.last_sample_age_seconds)}</span>
              </div>
            </div>
          ) : (
            <p className="text-[10px] text-muted-foreground">clock_skew 模块未上报数据。</p>
          )}
        </div>

        {/* 行情降级 */}
        <div className="rounded border bg-card p-3">
          <div className="mb-2 flex items-center gap-2">
            <Activity className="h-4 w-4 text-primary" />
            <span className="text-[11px] font-semibold">行情降级</span>
            <Badge variant={qdSeverity === 'success' ? 'success' : qdSeverity === 'warning' ? 'warning' : qdSeverity === 'destructive' ? 'destructive' : 'outline'} className="text-[8px] h-3.5">
              {!qd.available ? (qdUnsupported ? '本通道不适用' : '未连接 Engine') : qdTier.toUpperCase()}
            </Badge>
          </div>
          {qd.available ? (
            <div className="grid grid-cols-2 gap-2 text-[11px]">
              <div className="flex items-baseline justify-between">
                <span className="text-muted-foreground">当前层级</span>
                <span className="font-mono">{qdTier}</span>
              </div>
              <div className="flex items-baseline justify-between">
                <span className="text-muted-foreground">自动降级</span>
                <span className="font-mono">{qd.auto_degrade_enabled ? '开' : '关'}</span>
              </div>
              <div className="flex items-baseline justify-between">
                <span className="text-muted-foreground">降级次数</span>
                <span className="font-mono tabular-nums">{qd.degrade_count ?? 0}</span>
              </div>
              <div className="flex items-baseline justify-between">
                <span className="text-muted-foreground">L2 不健康</span>
                <span className="font-mono tabular-nums">{((qd.level2_unhealthy_seconds ?? 0)).toFixed(1)} s</span>
              </div>
            </div>
          ) : (
            <p className="text-[10px] text-muted-foreground">
              {qdUnsupported
                ? '本通道无 tier 分级降级语义（xtquant 恒 L1，L2 权限未开通）—— 行情健康请看「数据通道健康」。'
                : 'Engine 未连接或该段无 provider。'}
            </p>
          )}
        </div>

        {/* 数据通道健康（xtquant, O-2） */}
        <div className="rounded border bg-card p-3">
          <div className="mb-2 flex items-center gap-2">
            <Activity className="h-4 w-4 text-primary" />
            <span className="text-[11px] font-semibold">数据通道健康</span>
            <Badge variant={xdSeverity === 'success' ? 'success' : xdSeverity === 'warning' ? 'warning' : 'outline'} className="text-[8px] h-3.5">
              {!xd.available ? '未接入' : xdHubDown ? '连接断开' : xdSubIssue ? '订阅异常' : xdStale ? 'tick 陈旧' : xdNoTick ? '尚未收到 tick' : '正常'}
            </Badge>
          </div>
          {xd.available ? (
            xdError ? (
              // 盲审改进：provider 抛异常时后端写 {"error": ...}，此前不渲染 →
              // 界面显示「正常」的假绿。此处显式暴露采集异常。
              <p className="text-[10px] text-muted-foreground">采集异常: {xd.error}</p>
            ) : (
            <div className="grid grid-cols-2 gap-2 text-[11px]">
              <div className="flex items-baseline justify-between">
                <span className="text-muted-foreground">tick 年龄</span>
                <span className="font-mono tabular-nums">
                  {/* J8-06：未收到 tick（后端不带 tick_age_seconds）显示占位，不渲染 "0.0 s" 假象 */}
                  {typeof xd.tick_age_seconds === 'number' ? `${xd.tick_age_seconds.toFixed(1)} s` : xdNoTick ? '尚无 tick' : '—'}
                </span>
              </div>
              <div className="flex items-baseline justify-between">
                <span className="text-muted-foreground">活跃订阅</span>
                <span className="font-mono tabular-nums">{xd.subscription?.active?.length ?? 0}</span>
              </div>
              <div className="flex items-baseline justify-between">
                <span className="text-muted-foreground">待重订阅</span>
                <span className="font-mono tabular-nums">{xd.subscription?.pending_resubscribe?.length ?? 0}</span>
              </div>
              <div className="flex items-baseline justify-between">
                <span className="text-muted-foreground">重连次数</span>
                <span className="font-mono tabular-nums">{xd.stale_reconnect_strikes ?? 0}</span>
              </div>
              <div className="flex items-baseline justify-between">
                <span className="text-muted-foreground">全推订阅</span>
                <span className="font-mono">
                  {/* 2026-09-29：优先读三态（DRY 干旱此前被渲染成「正常」）；三态字段
                      缺失（旧引擎）时落回 whole_market_failed 二态，保持向后兼容。
                      盲审 P2 同日修订：非交易时段的 DRY 是预期态（告警通道按设计不发），
                      显示为中性「非交易时段」，不显「干旱」。
                      二轮盲审 P2（2026-09-29）：后端「不可判」时显式产 `UNKNOWN`
                      ⇒ 此处必须渲染「未知」，**绝不落「正常」**（否则假绿按构造可复发）；
                      `whole_quote_reason` 说明被拒/异常原因（见下方「全推回调」行 title）。 */}
                  {xd.subscription?.whole_market_failed === true
                    ? '失败'
                    : xdWholeState === 'DRY'
                      ? xdWholeDryOffSession
                        ? '非交易时段'
                        : '干旱'
                      : xdWholeState === 'DISABLED'
                        ? '未启用'
                        : xdWholeState === 'HEALTHY'
                          ? '正常'
                          : xdWholeState === 'UNKNOWN'
                            ? '未知'
                            : '正常'}
                </span>
              </div>
              {xdWholeState !== undefined && (
                <div className="flex items-baseline justify-between">
                  <span className="text-muted-foreground">
                    全推回调
                    {xd.subscription?.whole_quote_scope === 'subset_pool'
                      ? '（子集池）'
                      : xd.subscription?.whole_quote_scope === 'whole_market'
                        ? '（全市场）'
                        : ''}
                  </span>
                  <span
                    className="font-mono tabular-nums text-[10px]"
                    title={xd.subscription?.whole_quote_reason}
                  >
                    {typeof xd.subscription?.whole_quote_age_sec === 'number'
                      ? fmtAge(xd.subscription.whole_quote_age_sec)
                      : '—'}
                  </span>
                </div>
              )}
              {typeof xd.subscription?.whole_quote_filtered_count === 'number' && (
                <div className="flex items-baseline justify-between">
                  <span className="text-muted-foreground">池外过滤</span>
                  <span className="font-mono tabular-nums">
                    {xd.subscription.whole_quote_filtered_count}
                    {typeof xd.subscription?.whole_quote_filter_set_size === 'number'
                      ? ` / 白名单 ${xd.subscription.whole_quote_filter_set_size}`
                      : ''}
                  </span>
                </div>
              )}
              <div className="flex items-baseline justify-between">
                <span className="text-muted-foreground">深度模式</span>
                <span className="font-mono">{xd.depth_mode ?? '—'}</span>
              </div>
            </div>
            )
          ) : (
            <p className="text-[10px] text-muted-foreground">Engine 未连接或非 xtquant 行情通道。</p>
          )}
        </div>

        {/* CTP 交易连接（INT-9，同批补 router 映射后首次可见） */}
        <div className="rounded border bg-card p-3">
          <div className="mb-2 flex items-center gap-2">
            <Wifi className="h-4 w-4 text-primary" />
            <span className="text-[11px] font-semibold">CTP 交易连接</span>
            <Badge variant={ctpSeverity === 'success' ? 'success' : ctpSeverity === 'destructive' ? 'destructive' : 'outline'} className="text-[8px] h-3.5">
              {!ctp.available ? '未接入' : ctpError ? '采集异常' : ctp.connected === false ? '断开' : ctp.degraded === true ? '降级' : '正常'}
            </Badge>
          </div>
          {ctp.available ? (
            ctpError ? (
              <p className="text-[10px] text-muted-foreground">采集异常: {ctp.error}</p>
            ) : (
            <div className="grid grid-cols-2 gap-2 text-[11px]">
              <div className="flex items-baseline justify-between">
                <span className="text-muted-foreground">连接</span>
                <span className="font-mono">{ctp.connected === false ? '断开' : '已连接'}</span>
              </div>
              <div className="flex items-baseline justify-between">
                <span className="text-muted-foreground">断线次数</span>
                <span className="font-mono tabular-nums">{ctp.disconnect_count ?? 0}</span>
              </div>
            </div>
            )
          ) : (
            <p className="text-[10px] text-muted-foreground">非 CTP 部署或 Engine 未连接。</p>
          )}
        </div>

        {/* VPN 重连 */}
        <div className="rounded border bg-card p-3">
          <div className="mb-2 flex items-center gap-2">
            <Wifi className="h-4 w-4 text-primary" />
            <span className="text-[11px] font-semibold">VPN 重连</span>
            <Badge variant={vpnSeverity === 'success' ? 'success' : vpnSeverity === 'warning' ? 'warning' : vpnSeverity === 'destructive' ? 'destructive' : 'outline'} className="text-[8px] h-3.5">
              {!vpn.available ? '未连接 Engine' : vpnState}
            </Badge>
          </div>
          {vpn.available ? (
            <div className="grid grid-cols-2 gap-2 text-[11px]">
              <div className="flex items-baseline justify-between">
                <span className="text-muted-foreground">连接状态</span>
                <span className="font-mono">{vpnState}</span>
              </div>
              <div className="flex items-baseline justify-between">
                <span className="text-muted-foreground">重连次数</span>
                <span className="font-mono tabular-nums">{vpn.attempt ?? 0}</span>
              </div>
              {vpn.offline_cache && (
                <>
                  <div className="flex items-baseline justify-between">
                    <span className="text-muted-foreground">离线缓存</span>
                    <span className="font-mono">{vpn.offline_cache.enabled ? '开' : '关'}</span>
                  </div>
                  <div className="flex items-baseline justify-between">
                    <span className="text-muted-foreground">缓存条数</span>
                    <span className="font-mono tabular-nums">{vpn.offline_cache.queue_size ?? 0}</span>
                  </div>
                </>
              )}
            </div>
          ) : (
            <p className="text-[10px] text-muted-foreground">Engine 未连接或 VPN 重连 provider 未注入。</p>
          )}
        </div>

        {/* DR 演练 */}
        <div className="rounded border bg-card p-3">
          <div className="mb-2 flex items-center gap-2">
            <ShieldCheck className="h-4 w-4 text-primary" />
            <span className="text-[11px] font-semibold">灾备 / DR 演练</span>
            {dr.available && dr.active_drill ? (
              <Badge variant="warning" className="text-[8px] h-3.5">演练进行中</Badge>
            ) : dr.available ? (
              <Badge variant="success" className="text-[8px] h-3.5">空闲</Badge>
            ) : (
              <Badge variant="outline" className="text-[8px] h-3.5">不可用</Badge>
            )}
          </div>
          {dr.available ? (
            <div className="space-y-1 text-[11px]">
              {dr.active_drill ? (
                <div className="rounded border-l-2 border-amber-500/40 bg-amber-500/5 px-2 py-1 text-[10px]">
                  <div className="flex items-center gap-1">
                    <AlertTriangle className="h-3 w-3 text-amber-500" />
                    <span className="font-mono">{String(dr.active_drill.scenario ?? '—')}</span>
                  </div>
                </div>
              ) : (
                <span className="text-[10px] text-muted-foreground">无进行中的演练。</span>
              )}
              {dr.recent_drills && dr.recent_drills.length > 0 && (
                <div>
                  <div className="mt-2 mb-1 text-[10px] text-muted-foreground">最近 {dr.recent_drills.length} 次演练</div>
                  <ul className="space-y-0.5 text-[10px]">
                    {dr.recent_drills.slice(0, 5).map((d, i) => (
                      <li key={i} className="flex items-baseline justify-between font-mono">
                        <span>{String(d.scenario ?? '?')}</span>
                        <span className={cn(d.status === 'success' || d.status === 'PASSED' ? 'text-up' : 'text-down')}>
                          {String(d.status ?? '?')}
                        </span>
                      </li>
                    ))}
                  </ul>
                </div>
              )}
            </div>
          ) : (
            <p className="text-[10px] text-muted-foreground">dr_orchestrator 未初始化。</p>
          )}
        </div>
      </div>
      <p className="text-[10px] text-muted-foreground">
        数据源：/api/diagnostics/summary（10s 刷新，聚合 engine_status + connections + infra/health）。clock_skew、行情降级和 VPN 取自 Engine IPC 透传；DR 取自 Web 进程本地。若显示“未连接 Engine”，说明 IPC 桥当前不可用。
      </p>
    </div>
  )
}

// ── xtquant 数据开关 + 自动修复（2026-12-03）─────────────────────────────────
// 数据源：GET /api/xtquant/status（launcher 自愈状态文件 + 同进程 health/env 摘要）。
// 开关/修复只写文件控制面（<data>/xtquant/control.json），launcher 下一轮轮询生效；
// 失败一律显式提示，不把「已提交请求」渲染成「已生效」。

const ENGINE_STATE_LABEL: Record<XtquantEngineState, string> = {
  started: '已启动',
  failed: '启动失败',
  restarting: '重启中',
  unknown: '未知',
}

const QUOTE_STATE_LABEL: Record<XtquantQuoteState, string> = {
  active: '活跃',
  stale: '陈旧',
  none: '无数据',
  unknown: '未知',
}

function fmtXtquantTime(iso: string | null): string {
  if (!iso) return '—'
  const ms = Date.parse(iso)
  if (!Number.isFinite(ms)) return iso
  return new Date(ms).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
}

function fmtXtquantAge(sec: number | null): string {
  if (sec == null || !Number.isFinite(sec)) return '—'
  if (sec < 60) return `${sec.toFixed(1)}s 前`
  if (sec < 3600) return `${(sec / 60).toFixed(1)} 分钟前`
  return `${(sec / 3600).toFixed(1)} 小时前`
}

function XtquantDataPanel() {
  const [status, setStatus] = useState<XtquantStatus | null>(null)
  const [loadError, setLoadError] = useState<string | null>(null)
  const [switching, setSwitching] = useState(false)
  const [switchNote, setSwitchNote] = useState<string | null>(null)
  const [repairing, setRepairing] = useState(false)
  const [repairNote, setRepairNote] = useState<string | null>(null)
  const [pollAttempt, setPollAttempt] = useState(0)
  const pollTimerRef = useRef<ReturnType<typeof setInterval> | null>(null)

  const stopPolling = useCallback(() => {
    if (pollTimerRef.current !== null) {
      clearInterval(pollTimerRef.current)
      pollTimerRef.current = null
    }
  }, [])

  const loadStatus = useCallback(async () => {
    const result = await fetchXtquantStatus()
    if (result.ok) {
      setStatus(result.data)
      setLoadError(null)
    } else {
      setLoadError(result.message)
    }
  }, [])

  useEffect(() => {
    // 首屏拉一次；经微任务调用避免 react-hooks/set-state-in-effect 的同步 setState 告警。
    void Promise.resolve().then(loadStatus)
    return stopPolling
  }, [loadStatus, stopPolling])

  // 待消费请求优先：开关视觉跟随「已提交但 launcher 未消费」的目标值。
  const switchChecked = status?.pending_control?.data_enabled ?? status?.data_enabled ?? false

  const onToggle = useCallback(
    async (enabled: boolean) => {
      if (switching) return
      setSwitching(true)
      setSwitchNote(null)
      const result = await setXtquantDataEnabled(enabled)
      setSwitching(false)
      if (!result.ok) {
        setSwitchNote(`切换失败：${result.message}`)
        return
      }
      setSwitchNote(
        `已提交：数据开关 → ${enabled ? '开' : '关'}（等待 launcher 生效，request_id ${result.data.request_id.slice(0, 8)}）`,
      )
      await loadStatus()
    },
    [switching, loadStatus],
  )

  const onRepair = useCallback(async () => {
    if (repairing) return
    setRepairing(true)
    setRepairNote(null)
    setPollAttempt(0)
    const before = status
    const requested = await requestXtquantRepair()
    if (!requested.ok) {
      setRepairing(false)
      setRepairNote(`提交自动修复失败：${requested.message}`)
      return
    }
    const requestId = requested.data.request_id
    let attempt = 0
    pollTimerRef.current = setInterval(() => {
      attempt += 1
      setPollAttempt(attempt)
      void (async () => {
        const result = await fetchXtquantStatus()
        if (result.ok) {
          setStatus(result.data)
          setLoadError(null)
          // 新后端：launcher 已回写同一 request_id 的 applied_at ⇒ 已处理；
          // 至于「重启」还是「只重探环境」，由 applied_action 决定，不再靠计数猜。
          const applied = matchedAppliedRepair(result.data, requestId)
          if (applied !== null) {
            stopPolling()
            setRepairing(false)
            setRepairNote(repairAckMessage(applied))
            return
          }
          // 旧后端（无 last_control）：保留「重启计数/时间变化」口径，避免误报未确认。
          if (result.data.last_control == null && hasRepairCompleted(before, result.data)) {
            stopPolling()
            setRepairing(false)
            setRepairNote(
              `自动修复已确认：累计 ${result.data.repair_count} 次，行情状态「${QUOTE_STATE_LABEL[result.data.quote_state]}」`,
            )
            return
          }
        }
        if (attempt >= XTQUANT_REPAIR_POLL_ATTEMPTS) {
          stopPolling()
          setRepairing(false)
          setRepairNote(
            result.ok
              ? '自动修复已提交，但 60 秒内未收到 launcher 回执（launcher 可能未运行）；请稍后刷新重试'
              : `修复状态轮询失败：${result.message}`,
          )
        }
      })()
    }, XTQUANT_REPAIR_POLL_INTERVAL_MS)
  }, [repairing, status, stopPolling])

  const health = status?.health
  const pending = status?.pending_control ?? null

  return (
    <div className="rounded border bg-card p-3" data-testid="xtquant-data-panel">
      <div className="mb-2 flex items-center gap-2">
        <Activity className="h-4 w-4 text-primary" />
        <span className="text-[11px] font-semibold">xtquant 数据</span>
        <Badge variant={switchChecked ? 'success' : 'outline'} className="text-[8px] h-3.5">
          {switchChecked ? '已启用' : '已停用'}
        </Badge>
        {pending && (
          <Badge variant="warning" className="text-[8px] h-3.5">
            等待 launcher 生效
          </Badge>
        )}
        <span className="ml-auto flex items-center gap-1.5">
          <span className="text-[10px] text-muted-foreground">{switching ? '提交中…' : '数据开关'}</span>
          <Switch
            checked={switchChecked}
            onCheckedChange={onToggle}
            disabled={switching || status === null}
            label="xtquant 数据开关"
          />
        </span>
      </div>
      {loadError && <p className="mb-2 text-[10px] text-destructive">读取状态失败：{loadError}</p>}
      {status && (
        <div className="grid grid-cols-2 gap-2 text-[11px]">
          <div className="flex items-baseline justify-between">
            <span className="text-muted-foreground">userdata 目录</span>
            <span
              className="max-w-[220px] truncate font-mono text-[10px]"
              title={status.userdata_dir || undefined}
            >
              {status.userdata_dir || '—'}
            </span>
          </div>
          <div className="flex items-baseline justify-between">
            <span className="text-muted-foreground">引擎自愈状态</span>
            <span className="font-mono">{ENGINE_STATE_LABEL[status.engine_state]}</span>
          </div>
          <div className="flex items-baseline justify-between">
            <span className="text-muted-foreground">行情状态</span>
            <span className="font-mono">
              {QUOTE_STATE_LABEL[status.quote_state]}
              {status.quote_source ? `（${status.quote_source}）` : ''}
            </span>
          </div>
          <div className="flex items-baseline justify-between">
            <span className="text-muted-foreground">最近修复</span>
            <span className="font-mono text-[10px] tabular-nums">
              {status.last_repair_at
                ? `${fmtXtquantTime(status.last_repair_at)}${
                    status.repair_count > 0 ? `（累计 ${status.repair_count} 次）` : ''
                  }`
                : '从未'}
            </span>
          </div>
          <div className="flex items-baseline justify-between">
            <span className="text-muted-foreground">实时行情</span>
            <span className="font-mono">
              {health ? `${QUOTE_STATE_LABEL[health.quote_state]} · ${fmtXtquantAge(health.quote_age_sec)}` : '—'}
            </span>
          </div>
          <div className="flex items-baseline justify-between">
            <span className="text-muted-foreground">引擎在线</span>
            <span className={cn('font-mono', health?.engine_online ? 'text-up' : 'text-muted-foreground')}>
              {health?.engine_online ? '在线' : '离线'}
            </span>
          </div>
          <div className="col-span-2 flex items-baseline justify-between">
            <span className="text-muted-foreground">自愈状态文件</span>
            <span className="font-mono text-[10px]">
              {status.status_file_present
                ? `已读取（${fmtXtquantTime(status.checked_at)}）`
                : '不存在（launcher 未启动或未到首轮自检）'}
            </span>
          </div>
          {status.status_file_error && (
            <p className="col-span-2 text-[10px] text-amber-500">{status.status_file_error}</p>
          )}
          {status.last_error && (
            <p className="col-span-2 break-all text-[10px] text-destructive">
              最近错误：{status.last_error}
            </p>
          )}
          <div className="col-span-2 mt-1 flex items-center gap-2">
            <Button variant="outline" size="sm" onClick={onRepair} disabled={repairing}>
              <ShieldCheck className="h-3.5 w-3.5" />
              {repairing ? `正在修复…（${pollAttempt}/${XTQUANT_REPAIR_POLL_ATTEMPTS}）` : '自动修复'}
            </Button>
            <span className="text-[10px] text-muted-foreground">
              修复 = 让 launcher 重探 QMT / 重启行情引擎，不改变数据开关
            </span>
          </div>
          {repairNote && (
            <p
              role="status"
              className={cn(
                'col-span-2 text-[10px]',
                repairNote.includes('失败') ||
                repairNote.includes('未确认') ||
                repairNote.includes('未执行') ||
                repairNote.includes('异常')
                  ? 'text-amber-500'
                  : 'text-muted-foreground',
              )}
            >
              {repairNote}
            </p>
          )}
          {switchNote && (
            <p
              role="status"
              className={cn(
                'col-span-2 text-[10px]',
                switchNote.includes('失败') ? 'text-amber-500' : 'text-muted-foreground',
              )}
            >
              {switchNote}
            </p>
          )}
        </div>
      )}
    </div>
  )
}

export function DiagnosticsView() {
  const systemMetrics = useAppStore((s) => s.systemMetrics)
  const dashboard = useAppStore((s) => s.dashboard)
  const connected = useAppStore((s) => s.connected)
  const [activeTab, setActiveTab] = useState<DiagnosticsTab>(() => consumeDiagnosticsTab('metrics'))
  const [history, setHistory] = useState<MetricsHistoryPoint[]>([])
  const [wsStats, setWsStats] = useState({ latencyMs: 0, latencyP99: 0, msgPerSec: 0 })
  const [engineStatus, setEngineStatus] = useState<{ connected: boolean; ipc_bridge_active: boolean; last_event_ts: number | null } | null>(null)
  const [wsConnStats, setWsConnStats] = useState<{ total_connections: number; active_connections: number; max_connections: number } | null>(null)
  const [infra, setInfra] = useState<InfraHealth | null>(null)
  const [kernel, setKernel] = useState<KernelSummary | null>(null)
  // G2 修复 (2026-08): WS 'metrics' 消息依赖 Engine 主动推 EVT 系统指标,
  // Engine 不推时 systemMetrics 恒 null → 视图永久卡「等待系统指标…」.
  // 兜底: store 无指标时主动轮询 /api/system/metrics; 端点返回空对象
  // (collector 未初始化/无数据) 或请求失败 → 明确降级文案而非无限等待.
  const [metricsUnavailable, setMetricsUnavailable] = useState(false)
  // R9-B-4 / P1-13：客户面「一键导出诊断包」。下载落盘复用 lib/export 的唯一实现
  // （Tauri 走原生另存为、浏览器走 <a download>），本组件不自己造下载通道。
  const [exporting, setExporting] = useState(false)
  const [exportMsg, setExportMsg] = useState<string | null>(null)

  const onExportDiagnostics = useCallback(async () => {
    if (exporting) return
    setExporting(true)
    setExportMsg(null)
    try {
      // 二进制响应不能走 fetchWithAuth（它按 JSON 解析）；鉴权头/401 处理仍复用同一实现。
      const res = await fetch(apiUrl('/api/diagnostics/export'), {
        headers: await authHeaders(),
        credentials: 'include',
      })
      if (await handleAuthError(res)) {
        setExportMsg('登录已失效，请重新登录后重试')
        return
      }
      if (res.status === 403) {
        // C2：端点用 require_admin_or_open_read（开鉴权 admin-only），viewer/只读 API key 会 403。
        setExportMsg('无权限导出诊断包（需要管理员账号）')
        return
      }
      if (res.status === 429) {
        setExportMsg('诊断包正在生成，请稍后重试')
        return
      }
      if (!res.ok) {
        setExportMsg(`导出失败（HTTP ${res.status}）`)
        return
      }
      const blob = await res.blob()
      if (blob.size === 0) {
        setExportMsg('导出失败：服务端返回空文件')
        return
      }
      const filename =
        filenameFromContentDisposition(res.headers.get('content-disposition')) ??
        `diagnostics-${Date.now()}.zip`
      const saved = await saveBlobPreferDialog(blob, filename)
      if (saved) {
        setExportMsg('诊断包已保存（含脱敏；凭证文件不入包，不会自动上传）')
      }
    } catch (e) {
      setExportMsg(e instanceof Error ? `导出失败：${e.message}` : '导出失败')
    } finally {
      setExporting(false)
    }
  }, [exporting])

  useEffect(() => {
    function onTabIntent(e: Event) {
      const tab = (e as CustomEvent<{ tab?: DiagnosticsTab }>).detail?.tab
      if (!tab) return
      setActiveTab(tab)
      consumeDiagnosticsTab(tab)
    }
    window.addEventListener(DIAG_TAB_EVENT, onTabIntent)
    return () => window.removeEventListener(DIAG_TAB_EVENT, onTabIntent)
  }, [])

  useEffect(() => {
    // C5 修复 (2026-08-07)：三个端点（engine_status / connections / infra_health）
    // 各起一条 10s 轮询 → 合并为 /api/diagnostics/summary 单请求单定时器；
    // 子口径与各独立端点一致（后端聚合复用同一实现），infra 故障由后端独立降级。
    let active = true
    interface DiagnosticsSummary {
      engine_status: typeof engineStatus
      connections: typeof wsConnStats
      infra: InfraHealth
      kernel?: KernelSummary
    }
    async function fetchSummary() {
      try {
        const { data, ok } = await fetchWithAuth<DiagnosticsSummary>('/api/diagnostics/summary')
        if (!active || !ok || !data) return
        if (data.engine_status) setEngineStatus(data.engine_status)
        if (data.connections) setWsConnStats(data.connections)
        if (data.infra) setInfra(data.infra)
        if (data.kernel) setKernel(data.kernel)
      } catch {
        // 聚合端点暂时不可达（Engine 重启 / Web 重连）静默忽略；
        // 10s 后下一轮 setInterval 会再试。
      }
    }
    fetchSummary()
    const id = setInterval(fetchSummary, 10000)
    return () => { active = false; clearInterval(id) }
  }, [])

  useEffect(() => {
    const id = setInterval(() => {
      setWsStats({
        latencyMs: wsManager.latencyMs,
        latencyP99: wsManager.latencyP99,
        msgPerSec: wsManager.msgPerSec,
      })
    }, 2000)
    return () => clearInterval(id)
  }, [])

  useEffect(() => {
    // G2 修复: 仅当 WS/初始 fetch 都没拿到指标时才轮询兜底; 拿到后停轮询.
    if (systemMetrics) return
    let active = true
    async function poll() {
      try {
        const { data, ok } = await fetchWithAuth<Partial<SystemMetrics>>('/api/system/metrics')
        if (!active) return
        if (ok && data && Object.keys(data).length > 0) {
          useAppStore.getState().setSystemMetrics({ timestamp: Date.now(), ...data })
          setMetricsUnavailable(false)
        } else {
          setMetricsUnavailable(true)
        }
      } catch {
        if (active) setMetricsUnavailable(true)
      }
    }
    void poll()
    const id = setInterval(poll, 5000)
    return () => { active = false; clearInterval(id) }
  }, [systemMetrics])

  useEffect(() => {
    if (!systemMetrics) return
    // eslint-disable-next-line react-hooks/set-state-in-effect
    setHistory((prev) => {
      const next = [
        ...prev,
        {
          ts: systemMetrics.timestamp ?? Date.now(),
          cpu: systemMetrics.cpu_percent ?? null,
          mem: systemMetrics.memory_percent ?? null,
          latency: systemMetrics.latency_p99_ns != null ? systemMetrics.latency_p99_ns / 1000 : null,
          throughput: systemMetrics.throughput_per_sec ?? null,
        },
      ]
      if (next.length > MAX_HISTORY) next.splice(0, next.length - MAX_HISTORY)
      return next
    })
  }, [systemMetrics])

  const cpuData = useMemo(() => history.map((h) => h.cpu).filter((v): v is number => v != null), [history])
  const memData = useMemo(() => history.map((h) => h.mem).filter((v): v is number => v != null), [history])
  const latData = useMemo(() => history.map((h) => h.latency).filter((v): v is number => v != null), [history])
  const tpsData = useMemo(() => history.map((h) => h.throughput).filter((v): v is number => v != null), [history])

  // J-005: 不再整视图 early-return —— Connections/Engine/Infra 三个 tab 的数据源
  // (/api/diagnostics/summary) 独立于 metrics, 等指标时也必须可进入; 等待块下沉到
  // metrics tab 内。sections 计算用空对象哨兵, metrics tab 内三元才渲染真实值。
  const m = systemMetrics ?? ({} as SystemMetrics)
  const uptimeH = Math.floor((m.uptime_seconds ?? 0) / 3600)
  const uptimeM = Math.floor(((m.uptime_seconds ?? 0) % 3600) / 60)
  const uptimeS = Math.floor((m.uptime_seconds ?? 0) % 60)

  const sections = [
    {
      title: '进程',
      items: [
        ['CPU 使用率', `${(m.cpu_percent ?? 0).toFixed(1)}%`, (m.cpu_percent ?? 0) > 80 ? 'text-amber-500' : ''],
        ['内存 RSS', `${(m.memory_rss_mb ?? 0).toFixed(0)} MB`, ''],
        ['内存占比', `${(m.memory_percent ?? 0).toFixed(1)}%`, (m.memory_percent ?? 0) > 80 ? 'text-amber-500' : ''],
        ['VMS', `${(m.memory_vms_mb ?? 0).toFixed(0)} MB`, ''],
        ['线程数', String(m.threads ?? 0), ''],
        ['打开文件', String(m.open_files ?? 0), ''],
        ['运行时间', `${uptimeH}h ${uptimeM}m ${uptimeS}s`, ''],
      ],
    },
    {
      title: '延迟 & 吞吐',
      items: [
        ['P99 延迟', m.latency_p99_ns != null ? `${(m.latency_p99_ns / 1000).toFixed(1)} \u03BCs` : '—', m.latency_p99_ns != null && m.latency_p99_ns > 50000 ? 'text-amber-500' : ''],
        ['吞吐量', `${Math.round(m.throughput_per_sec ?? 0)}/s`, ''],
      ],
    },
    {
      title: '系统负载',
      items: [
        ['CPU 核数', String(m.cpu_cores), ''],
        ['Load 1m', m.load_1m != null ? m.load_1m.toFixed(2) : '\u2014', ''],
        ['Load 5m', m.load_5m != null ? m.load_5m.toFixed(2) : '\u2014', ''],
        ['Load 15m', m.load_15m != null ? m.load_15m.toFixed(2) : '\u2014', ''],
      ],
    },
  ]

  if (dashboard) {
    sections.push({
      title: '业务',
      items: [
        ['行情订阅', String(dashboard.quote_count), ''],
        ['持仓数', String(dashboard.position_count), ''],
        ['挂单数', String(dashboard.pending_orders), ''],
        ['活跃策略', String(dashboard.active_strategies), ''],
        ['今日订单', String(dashboard.orders_today ?? 0), ''],
        ['总权益', dashboard.total_equity != null ? dashboard.total_equity.toFixed(2) : '\u2014', ''],
      ],
    })
  }

  const sparklines = [
    { label: 'CPU', data: cpuData, color: '#f59e0b' },
    { label: '内存', data: memData, color: '#3b82f6' },
    { label: '延迟(\u03BCs)', data: latData, color: '#ef4444' },
    { label: '吞吐', data: tpsData, color: '#10b981' },
  ]

  return (
    <div className="flex h-full flex-col bg-background">
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <Activity className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">系统诊断</span>
        <div className="ml-auto flex items-center gap-2">
          {exportMsg && (
            <span
              role="status"
              className={cn(
                'text-[10px]',
                exportMsg.includes('失败') || exportMsg.includes('稍后')
                  ? 'text-amber-500'
                  : 'text-muted-foreground',
              )}
            >
              {exportMsg}
            </span>
          )}
          <Button
            variant="outline"
            size="sm"
            onClick={onExportDiagnostics}
            disabled={exporting}
            title="导出脱敏诊断包（需管理员账号；凭证文件不入包，不会自动上传）"
          >
            <Download className="h-3.5 w-3.5" />
            {exporting ? '正在打包…' : '导出诊断包（含脱敏）'}
          </Button>
        </div>
      </div>
      <Tabs value={activeTab} onValueChange={(v) => setActiveTab(v as DiagnosticsTab)} className="flex-1 flex flex-col">
        <TabsList className="mx-3 mt-2 w-auto justify-start">
          <TabsTrigger value="metrics" className="text-[11px]">系统指标</TabsTrigger>
          <TabsTrigger value="connections" className="text-[11px]">连接状态</TabsTrigger>
          <TabsTrigger value="engine" className="text-[11px]">Engine</TabsTrigger>
          <TabsTrigger value="infra" className="text-[11px]">基础设施</TabsTrigger>
        </TabsList>
        <ScrollArea className="flex-1">
          <TabsContent value="metrics" className="p-4 mt-0">
            {!systemMetrics ? (
              <div className="flex items-center justify-center py-16 text-sm text-muted-foreground">
                {metricsUnavailable
                  ? '系统指标暂不可用（后端 metrics collector 未返回数据，每 5s 自动重试）'
                  : '等待系统指标…'}
              </div>
            ) : (
              <>
                <div className="mb-4 grid grid-cols-2 gap-3 sm:grid-cols-4">
              {sparklines.map((s) => (
                <div key={s.label} className="rounded border bg-card p-2">
                  <div className="mb-1 text-[10px] text-muted-foreground">{s.label} 趋势</div>
                  <MiniSparkline data={s.data} color={s.color} />
                  <div className="mt-0.5 font-mono text-xs tabular-nums">
                    {s.data.length > 0 ? s.data[s.data.length - 1]?.toFixed(1) : '\u2014'}
                  </div>
                </div>
              ))}
            </div>
            <div className="grid gap-4 sm:grid-cols-2 lg:grid-cols-4">
              {sections.map((sec) => (
                <div key={sec.title} className="rounded border bg-card">
                  <div className="border-b px-3 py-1.5 text-[11px] font-semibold">{sec.title}</div>
                  <div className="px-3 py-2">
                    {sec.items.map(([label, value, cls]) => (
                      <div key={label} className="flex items-baseline justify-between py-0.5 text-[11px]">
                        <span className="text-muted-foreground">{label}</span>
                        <span className={cn('font-mono tabular-nums', cls)}>{value}</span>
                      </div>
                    ))}
                  </div>
                </div>
              ))}
            </div>
              </>
            )}
          </TabsContent>
          <TabsContent value="connections" className="p-4 mt-0">
            <div className="space-y-4">
              <div className="rounded border bg-card p-3">
                <div className="mb-2 text-[11px] font-semibold">WebSocket 服务端</div>
                <div className="grid grid-cols-2 gap-2 text-[11px]">
                  <div className="flex items-baseline justify-between">
                    <span className="text-muted-foreground">活跃连接</span>
                    <span className="font-mono tabular-nums">{wsConnStats?.active_connections ?? '-'}</span>
                  </div>
                  <div className="flex items-baseline justify-between">
                    <span className="text-muted-foreground">最大连接</span>
                    <span className="font-mono tabular-nums">{wsConnStats?.max_connections ?? '-'}</span>
                  </div>
                  <div className="flex items-baseline justify-between">
                    <span className="text-muted-foreground">连接利用率</span>
                    <span className="font-mono tabular-nums">
                      {wsConnStats && wsConnStats.max_connections > 0 ? `${Math.round((wsConnStats.active_connections / wsConnStats.max_connections) * 100)}%` : '-'}
                    </span>
                  </div>
                  <div className="flex items-baseline justify-between">
                    <span className="text-muted-foreground">消息速率</span>
                    <span className="font-mono tabular-nums">{wsStats.msgPerSec.toFixed(1)}/s</span>
                  </div>
                </div>
              </div>
              <div className="rounded border bg-card p-3">
                <div className="mb-2 text-[11px] font-semibold">客户端连接</div>
                <div className="grid grid-cols-2 gap-2 text-[11px]">
                  <div className="flex items-baseline justify-between">
                    <span className="text-muted-foreground">延迟</span>
                    <span className={cn(
                      'font-mono tabular-nums',
                      wsStats.latencyMs < 50 ? 'text-up' : wsStats.latencyMs < 200 ? 'text-amber-500' : 'text-destructive',
                    )}>
                      {wsStats.latencyMs} ms
                    </span>
                  </div>
                  <div className="flex items-baseline justify-between">
                    <span className="text-muted-foreground">P99 延迟</span>
                    <span className="font-mono tabular-nums">{wsStats.latencyP99} ms</span>
                  </div>
                  <div className="flex items-baseline justify-between">
                    <span className="text-muted-foreground">消息速率</span>
                    <span className="font-mono tabular-nums">{wsStats.msgPerSec.toFixed(1)}/s</span>
                  </div>
                  <div className="flex items-baseline justify-between">
                    <span className="text-muted-foreground">状态</span>
                    <span className={cn('font-mono', connected ? 'text-up' : 'text-muted-foreground')}>
                      {connected ? '已连接' : '离线'}
                    </span>
                  </div>
                </div>
              </div>
            </div>
          </TabsContent>
          <TabsContent value="infra" className="p-4 mt-0">
            <InfraHealthPanel infra={infra} />
            {/* 2026-12-03：xtquant 数据开关 + 自动修复（launcher 自愈文件控制面） */}
            <div className="mt-4">
              <XtquantDataPanel />
            </div>
            {/* R5-17①（2026-09-20）：DR dry-run 演练只读卡片（真实 DR 仍是 R3 续验 BLOCKED 项） */}
            <div className="mt-4">
              <DrDryRunCard />
            </div>
          </TabsContent>
          <TabsContent value="engine" className="p-4 mt-0">
            <div className="space-y-4">
              <div className="rounded border bg-card p-3">
                <div className="mb-2 text-[11px] font-semibold">Engine 状态</div>
                <div className="space-y-2 text-[11px]">
                  <div className="flex items-baseline justify-between">
                    <span className="text-muted-foreground">主 HFT 事件通道</span>
                    <Badge variant={engineStatus?.connected ? 'success' : 'destructive'}>
                      {engineStatus?.connected ? '已连接' : '离线'}
                    </Badge>
                  </div>
                  <div className="flex items-baseline justify-between">
                    <span className="text-muted-foreground">Web IPC 桥进程</span>
                    <Badge
                      variant={
                        engineStatus?.ipc_bridge_active
                          ? (engineStatus.connected ? 'success' : 'outline')
                          : 'warning'
                      }
                    >
                      {engineStatus?.ipc_bridge_active
                        ? (engineStatus.connected ? '活跃' : '进程在')
                        : '未连接'}
                    </Badge>
                  </div>
                  {engineStatus?.last_event_ts != null && Number.isFinite(engineStatus.last_event_ts) && (
                    <div className="flex items-baseline justify-between">
                      <span className="text-muted-foreground">最后事件</span>
                      <span className="font-mono tabular-nums text-[10px]">
                        {(() => {
                          const ms = normalizeTimestamp(engineStatus.last_event_ts as number)
                          return ms > 0 ? new Date(ms).toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' }) : '—'
                        })()}
                      </span>
                    </div>
                  )}
                  <p className="text-[10px] leading-relaxed text-muted-foreground">
                    「进程在」只表示 Web 侧桥对象已创建，不等于主 HFT 已连接。
                  </p>
                </div>
              </div>
              <KernelStatusPanel kernel={kernel} />
              <CircuitBreakerStatus />
            </div>
          </TabsContent>
        </ScrollArea>
      </Tabs>
    </div>
  )
}
