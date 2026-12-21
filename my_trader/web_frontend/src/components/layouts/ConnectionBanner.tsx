import { useEffect, useState } from 'react'
import { AlertTriangle, Clock } from 'lucide-react'
import { useAppStore } from '@/stores/app'
import type { TradingSessionState } from '@/lib/tradingSession'
import { apiUrl, fetchWithAuth } from '@/lib/auth'

/**
 * D-2 同源信号 (后端 #2990): /api/health 的 engine.cmd_state 四态。
 * 事件通道在线 (engine.online=true) 不代表命令管道可用 ——
 * E2E 实测 backtest/run 间歇 502 / HMAC 握手失败时 online 恒 true。
 */
type CmdState = 'ok' | 'stale' | 'error' | 'unknown'

interface CmdChannelHealth {
  cmd_state: CmdState
  last_cmd_error: string | null
  engine_online: boolean | null
  miniqmt_launch: MiniQmtLaunchHealth | null
  start_failure: EngineStartFailure | null
}

/**
 * 2026-12-03（现场 P1）：引擎异常退出原因由 launcher 落在 STATE 根，
 * /api/health 的 engine.start_failure 只读回显。stderr_tail 已在服务端脱敏。
 */
interface EngineStartFailure {
  time: string
  returncode: number
  reason: string
  stderr_tail: string[]
}

const miniqmtLabels = {
  status_unavailable: 'MiniQMT 启动状态暂不可用',
  probing: '正在探测 MiniQMT',
  not_ready: 'MiniQMT 未就绪',
  probe_failed: 'MiniQMT 探测失败',
  engine_starting: '正在启动引擎',
  engine_started: '引擎已启动，等待连接',
  engine_failed: '引擎已退出或启动失败',
}

interface MiniQmtLaunchHealth {
  state: keyof typeof miniqmtLabels
  retry_remaining: number
  can_retry: boolean
}

/**
 * 任务 #20 增量 (2026-08-05): 轻量轮询 /api/health 读 engine.cmd_state。
 * 10s 间隔（与 DiagnosticsView infra 轮询同档）；失败静默保持上次状态，
 * 下一轮自动恢复。仅 WS 已连接（enabled）时启用。
 */
function useCmdChannelHealth(enabled: boolean, refresh: number): CmdChannelHealth | null {
  const [health, setHealth] = useState<CmdChannelHealth | null>(null)
  const waitingForEngine = Boolean(health?.miniqmt_launch && !health.engine_online)
  useEffect(() => {
    if (!enabled) return
    let cancelled = false
    async function load() {
      try {
        const r = await fetch(apiUrl('/api/health'), { credentials: 'include' })
        if (!r.ok) return
        const body = (await r.json()) as {
          engine?: {
            online?: boolean
            cmd_state?: CmdState
            last_cmd_error?: string | null
            start_failure?: EngineStartFailure | null
          }
          miniqmt_launch?: MiniQmtLaunchHealth | null
        }
        const eng = body?.engine
        if (cancelled || !eng) return
        const cmdState = eng.cmd_state
        if (cmdState === 'ok' || cmdState === 'stale' || cmdState === 'error' || cmdState === 'unknown') {
          setHealth({
            cmd_state: cmdState,
            last_cmd_error: eng.last_cmd_error ?? null,
            engine_online: typeof eng.online === 'boolean' ? eng.online : null,
            miniqmt_launch: body.miniqmt_launch ?? null,
            start_failure: eng.start_failure ?? null,
          })
        }
      } catch {
        // 后端瞬断/重启: 保持上次状态, 下一轮轮询自动恢复
      }
    }
    void load()
    const timer = setInterval(() => void load(), waitingForEngine ? 2_000 : 10_000)
    return () => {
      cancelled = true
      clearInterval(timer)
    }
  }, [enabled, refresh, waitingForEngine])
  return health
}

function MiniQmtStartupBanner({
  launch,
  startFailure,
  refresh,
}: {
  launch: MiniQmtLaunchHealth
  startFailure: EngineStartFailure | null
  refresh: () => void
}) {
  const isAdmin = useAppStore((s) => s.userRole === 'admin')
  const [requesting, setRequesting] = useState(false)
  const [error, setError] = useState('')
  const retryableState = launch.state === 'not_ready' || launch.state === 'probe_failed' || launch.state === 'engine_failed'

  async function retry() {
    setRequesting(true)
    setError('')
    try {
      const response = await fetchWithAuth('/api/miniqmt/retry', {
        method: 'POST',
        body: JSON.stringify({ retry_remaining: launch.retry_remaining }),
        signal: AbortSignal.timeout(5_000),
      })
      if (!response.ok) {
        setError(response.status === 409 ? '重试状态已变化，请查看当前状态。' : '提交重试失败，请稍后再试。')
      }
    } catch {
      setError('提交重试失败，请稍后再试。')
    } finally {
      setRequesting(false)
      refresh()
    }
  }

  return (
    <div
      role="status"
      aria-live="polite"
      className="flex flex-wrap items-center gap-3 border-b bg-amber-500/10 px-4 py-1.5 text-xs text-amber-600 dark:text-amber-400"
    >
      <AlertTriangle className="h-4 w-4 shrink-0" aria-hidden="true" />
      <span className="font-semibold">{miniqmtLabels[launch.state]}</span>
      {launch.state === 'not_ready' && <span>请启动并登录 MiniQMT。</span>}
      {launch.state === 'engine_failed' && startFailure && (
        <details className="w-full min-w-0">
          <summary className="cursor-pointer select-none break-words text-muted-foreground">
            退出原因（rc={startFailure.returncode}）：{startFailure.reason}
            <span className="ml-2 underline">展开原始输出</span>
          </summary>
          <pre className="mt-1 max-h-48 overflow-auto whitespace-pre-wrap break-all text-[10px] text-muted-foreground">
            {startFailure.stderr_tail.length > 0 ? startFailure.stderr_tail.join('\n') : '（无输出）'}
          </pre>
        </details>
      )}
      {launch.state === 'engine_failed' && !startFailure && (
        <span className="text-muted-foreground">未找到引擎退出原因记录，请查看启动器日志。</span>
      )}
      {isAdmin && retryableState && launch.retry_remaining === 0 && <span>本次启动无剩余重试次数。</span>}
      {isAdmin && launch.can_retry && (
        <button
          type="button"
          className="rounded border px-2 py-0.5 disabled:opacity-50"
          disabled={requesting}
          onClick={() => void retry()}
        >
          {requesting ? '正在提交重试…' : `重试 MiniQMT（剩余 ${launch.retry_remaining} 次）`}
        </button>
      )}
      {error && <span>{error}</span>}
    </div>
  )
}

interface SessionStatusProps {
  session: TradingSessionState
}

export function MarketSessionBadge({ session }: SessionStatusProps) {
  const connected = useAppStore((s) => s.connected)
  const source = useAppStore((s) => s.dashboard?.quote_channel?.source)
  if (!connected || session.isTradingNow || session.source === 'pending') return null

  const label = session.session === 'lunch' ? '午间休市' : '非交易时段'
  const todayOpen = session.source === 'api' && session.isTradingDay
    ? session.session === 'lunch' ? '今日 13:00（北京时间）'
      : session.session === 'pre_open' ? '今日 09:30（北京时间）' : null
    : null
  const detail = `下次开市：${todayOpen ?? '未确认'} · 行情来源：${source || '未知'}`
  return (
    <span
      role="status"
      aria-live="polite"
      title={detail}
      className="inline-flex shrink-0 items-center gap-1 whitespace-nowrap border-l border-border/40 pl-3"
    >
      <Clock className="h-3 w-3" aria-hidden="true" />
      <span>{label}</span>
      <span className="sr-only">{detail}</span>
    </span>
  )
}

// 顶部条带保留行情、启动、命令和背压告警。正常休市进入底部状态位。
export function ConnectionBanner({ session }: SessionStatusProps) {
  const connected = useAppStore((s) => s.connected)
  const authenticated = useAppStore((s) => s.authenticated)
  const quoteChannel = useAppStore((s) => s.dashboard?.quote_channel ?? null)
  // X-006 (2026-08-16): 服务端背压暂停 → 展示「行情数据降级中」提示(消费速率不足)
  const backpressurePaused = useAppStore((s) => s.backpressurePaused)
  const backpressureQueueFill = useAppStore((s) => s.backpressureQueueFill)
  // 任务 #20 增量: 命令管道健康轮询 (hook 必须无条件调用)
  const [refresh, setRefresh] = useState(0)
  const cmdHealth = useCmdChannelHealth(connected || authenticated, refresh)
  const launch = cmdHealth?.miniqmt_launch

  if (launch && !cmdHealth?.engine_online) {
    return (
      <MiniQmtStartupBanner
        launch={launch}
        startFailure={cmdHealth?.start_failure ?? null}
        refresh={() => setRefresh((value) => value + 1)}
      />
    )
  }

  if (!connected) return null
  // X-006: 行情通道正常但本地消费速率不足, 服务端已暂停部分推送 — 优先展示降级提示
  if (backpressurePaused && quoteChannel && quoteChannel.state === 'active') {
    return (
      <div
        role="status"
        aria-live="polite"
        className="flex items-center gap-3 border-b bg-amber-500/10 px-4 py-1.5 text-xs text-amber-600 dark:text-amber-400"
      >
        <AlertTriangle className="h-4 w-4 shrink-0" aria-hidden="true" />
        <span className="font-semibold">行情数据降级中</span>
        <span className="text-muted-foreground">
          本窗口消费速率不足，服务端已暂停部分行情推送
          {backpressureQueueFill != null ? `（队列填充率 ${(backpressureQueueFill * 100).toFixed(0)}%）` : ''}；关闭其他窗口或减少订阅可恢复
        </span>
      </div>
    )
  }
  if (!quoteChannel || quoteChannel.state === 'active' || !session.isTradingNow) {
    // 行情通道正常时回退检查命令管道: cmd_state=error/stale 展示降级提示。
    // role=status + polite: 降级提示非紧急告警, 不打断屏幕阅读器。
    if (cmdHealth && (cmdHealth.cmd_state === 'error' || cmdHealth.cmd_state === 'stale')) {
      const engineOffline = cmdHealth.engine_online === false
      return (
        <div
          role="status"
          aria-live="polite"
          className="flex items-center gap-3 border-b bg-amber-500/10 px-4 py-1.5 text-xs text-amber-600 dark:text-amber-400"
        >
          <AlertTriangle className="h-4 w-4 shrink-0" aria-hidden="true" />
          <span className="font-semibold">
            {engineOffline ? 'Engine 离线且命令通道失败' : 'Engine 在线但命令通道异常'}
          </span>
          <span className="text-muted-foreground">
            {cmdHealth.cmd_state === 'error'
              ? `最近命令往返失败${cmdHealth.last_cmd_error ? `（${cmdHealth.last_cmd_error}）` : ''}，提交/回测等命令可能失败`
              : '命令通道长时间无成功往返，命令响应可能滞后或失败'}
          </span>
        </div>
      )
    }
    return null
  }

  const isStale = quoteChannel.state === 'stale'
  const ageStr =
    typeof quoteChannel.last_emit_age_sec === 'number'
      ? `${quoteChannel.last_emit_age_sec.toFixed(1)}s 前`
      : '尚无数据'
  return (
    <div
      // R34-01：行情断流是真实交易场景关键警告 — 屏幕阅读器需被打断式朗读
      // role=alert 隐式 aria-live=assertive + aria-atomic=true，且 ID 切换时 AT 再朗读一次
      role="alert"
      aria-live="assertive"
      className="flex items-center gap-3 border-b bg-amber-500/10 px-4 py-1.5 text-xs text-amber-600 dark:text-amber-400"
    >
      <AlertTriangle className="h-4 w-4 shrink-0" aria-hidden="true" />
      <span className="font-semibold">
        {isStale ? '行情断流' : 'Engine 未推送行情'}
      </span>
      <span className="text-muted-foreground">
        {isStale
          ? `最近一笔行情：${ageStr}（活跃标的 ${quoteChannel.active_instruments}）`
          : '后端在线但行情通道未接通，盘口数据可能不实时'}
      </span>
      {quoteChannel.source && (
        <span className="ml-auto text-[10px] text-muted-foreground">
          source: {quoteChannel.source}
        </span>
      )}
    </div>
  )
}
