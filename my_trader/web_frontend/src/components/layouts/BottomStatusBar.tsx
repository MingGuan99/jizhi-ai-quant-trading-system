/**
 * 底部状态栏（status bar）—— 专业终端典型组件。
 *
 * 单行 22-24px，从左到右展示：
 *   - 当前选中标的（实时跳动）
 *   - 当前 workspace 预设名
 *   - 仓位 / 委托数
 *   - 最近一次操作 / 提示（暂用静态 hint）
 *   - 服务器时间
 *   - 网络延迟 / 离线时的手动重连入口
 *
 * 数据全部走 zustand，不发额外请求。
 */
import { useCallback, useEffect, useState, type ReactNode } from 'react'
import { useAppStore } from '@/stores/app'
import { wsManager } from '@/stores/websocket'
import { useClock } from '@/hooks/useClock'
import { useConnectionRetry } from '@/hooks/useConnectionRetry'
import { getInstrumentName } from '@/lib/format'
import { cn } from '@/lib/utils'
import { useRowDensity } from '@/contexts/row-density.hooks'
import { RefreshCw, Rows3 } from 'lucide-react'
import { ACTIVE_ORDER_STATUSES } from '@/types'
import { safeGetLs } from '@/lib/safeLs'
import { apiUrl, authHeaders } from '@/lib/auth'
import { toast } from 'sonner'
import { useConfirm } from '@/hooks/useConfirm'
import {
  formatTradeChannelSwitchError,
  tradeChannelErrorDetail,
  withoutFrozenTradeChannels,
} from '@/lib/tradeChannel'

const PRESET_LABELS: Record<string, string> = {
  classic: '交易终端',
  dayTrading: '日内交易',
  research: '研究',
  risk: '风险',
}

// ─────────────────────────────────────────────────────────────
// 进程域状态 (P1-5) + 交易通道切换 (P1-6)
// 数据源 (全部既有只读端点, 5s 轮询):
//   - HFT 进程域:       GET /api/health (engine.online / quote.state / cmd_state)
//   - Strategy worker: GET /api/strategies (心跳 = 可拉到运行实例)
// DSH 迁移 (2026-08-17): AI Service LLM 状态灯随 /api/ai/llm/providers
// 端点删除一并移除, 不再轮询该端点.
// 通道切换走既有 GET/POST /api/trade-channel; 实盘通道二次确认 (useConfirm).
// ─────────────────────────────────────────────────────────────

interface HftDomainStatus {
  online: boolean
  quoteState: string
  lastEmitAgeSec: number | null
  cmdState: string
}

interface StrategyDomainStatus {
  ok: boolean
  running: number
  total: number
}

interface TradeChannelInfo {
  id: string
  label: string
  description?: string
  is_available: boolean
  /** 能否运行时切入；False 表示只能重启切换（restart-only）。 */
  switch_available?: boolean
  restart_required?: boolean
  restart_hint?: string
  is_default?: boolean
  unavailable_reason?: string
}

function DomainBadge({
  label,
  tone,
  title,
}: {
  label: string
  tone: 'ok' | 'warn' | 'err' | 'unknown'
  title: string
}) {
  const dotCls = {
    ok: 'bg-up',
    warn: 'bg-amber-500',
    err: 'bg-destructive',
    unknown: 'bg-muted-foreground/40',
  }[tone]
  return (
    <span className="flex items-center gap-1" title={title}>
      <span className={cn('inline-block h-1.5 w-1.5 rounded-full', dotCls)} aria-hidden="true" />
      <span>{label}</span>
    </span>
  )
}

/**
 * WS 离线时的重连入口（2026-12-09 顶部 HUD 移除后由底栏承接）：
 * 复用统一退避状态机，桌面端点击时还会幂等补拉一次后端。
 */
function WsReconnectButton() {
  const { retrying, retryCount, nextRetrySec, handleRetry } = useConnectionRetry()
  const countdown = retryCount > 0 && nextRetrySec > 0 ? nextRetrySec : null
  return (
    <button
      type="button"
      onClick={handleRetry}
      disabled={retrying}
      className="flex items-center gap-1 rounded px-1.5 py-0.5 text-destructive hover:bg-destructive/10 disabled:opacity-60"
      title={`WebSocket 离线：点击立即重连${
        retryCount > 0 ? `（第 ${retryCount} 次重试${countdown ? `，${countdown}s 后自动重试` : ''}）` : ''
      }`}
      aria-label="立即重连"
    >
      <span className="inline-block h-1.5 w-1.5 rounded-full bg-destructive" aria-hidden="true" />
      <span className="font-mono tabular-nums">离线</span>
      {countdown != null && (
        <span className="font-mono text-[10px] tabular-nums">{countdown}s</span>
      )}
      <RefreshCw className={cn('h-3 w-3', retrying && 'animate-spin')} aria-hidden="true" />
    </button>
  )
}

export function BottomStatusBar({ marketSession }: { marketSession?: ReactNode } = {}) {
  const selectedInst = useAppStore((s) => s.selectedInstrument)
  const positions = useAppStore((s) => s.positions)
  const orders = useAppStore((s) => s.orders)
  const connected = useAppStore((s) => s.connected)
  const { clock } = useClock()
  const { label: densityLabel, cycle: cycleDensity } = useRowDensity()
  const [wsLatency, setWsLatency] = useState(0)
  const [preset, setPreset] = useState<string>('')

  // ── 进程域状态轮询 (P1-5): 全部只读端点, 失败静默降级为 unknown ──
  const [hftDomain, setHftDomain] = useState<HftDomainStatus | null>(null)
  const [strategyDomain, setStrategyDomain] = useState<StrategyDomainStatus | null>(null)

  useEffect(() => {
    let cancelled = false
    // K2-074: in-flight 互斥 — 慢端点下上一轮未完成时跳过本轮, 避免轮询堆积压垮后端
    let inflight = false
    const pollProcessDomains = async () => {
      if (inflight) return
      inflight = true
      try {
        // HFT 进程域: /api/health 免鉴权只读
        try {
          const res = await fetch(apiUrl('/api/health'), { credentials: 'include' })
          if (res.ok) {
            const j = (await res.json()) as {
              engine?: { online?: boolean; cmd_state?: string }
              quote?: { state?: string; last_emit_age_sec?: number | null }
            }
            if (!cancelled) {
              setHftDomain({
                online: Boolean(j.engine?.online),
                quoteState: String(j.quote?.state || 'none'),
                lastEmitAgeSec:
                  typeof j.quote?.last_emit_age_sec === 'number' ? j.quote.last_emit_age_sec : null,
                cmdState: String(j.engine?.cmd_state || 'unknown'),
              })
            }
          } else if (!cancelled) {
            setHftDomain(null)
          }
        } catch {
          if (!cancelled) setHftDomain(null)
        }
        // Strategy worker 心跳: /api/strategies (不用 handleAuthError — 轮询不能触发登出)
        try {
          const res = await fetch(apiUrl('/api/strategies'), { credentials: 'include', headers: await authHeaders(false) })
          if (res.ok) {
            const arr = (await res.json()) as Array<Record<string, unknown>> | unknown
            const list = Array.isArray(arr) ? arr : []
            // K2-079: 活跃实例判定对齐 wire STRATEGY_STATUS_VALUES 语义 —
            // RUNNING/STARTING/RESUMING 是运行期实例, READY = 已注册进 worker 等待启动的
            // 活跃实例 (NT 语义: READY_TO_RUN 实例由 worker 管理、心跳可达), 一并计入;
            // PAUSED 亦属活跃实例但保持与后端口径保守一致不计入 (见注释), STOPPED/DISPOSED/FAULTED 不计入
            const running = list.filter((s) =>
              ['running', 'starting', 'resuming', 'ready'].includes(String(s?.status ?? s?.state ?? '').toLowerCase()),
            ).length
            if (!cancelled) setStrategyDomain({ ok: true, running, total: list.length })
          } else if (!cancelled) {
            setStrategyDomain({ ok: false, running: 0, total: 0 })
          }
        } catch {
          if (!cancelled) setStrategyDomain({ ok: false, running: 0, total: 0 })
        }
      } finally {
        inflight = false
      }
    }
    void pollProcessDomains()
    const id = setInterval(() => void pollProcessDomains(), 5000)
    return () => {
      cancelled = true
      clearInterval(id)
    }
  }, [])

  // ── 交易通道切换 (P1-6): GET 初始快照 + POST 切换 (实盘二次确认) ──
  const [tradeChannels, setTradeChannels] = useState<TradeChannelInfo[]>([])
  const [channelSwitching, setChannelSwitching] = useState(false)
  const { confirm, ConfirmDialog } = useConfirm()
  // XTFE-004 (2026-08-17): select 受控于 app store.tradeChannel（单一数据源）——
  // 顶栏切换 / WS trade_channel_changed / REST 校正任一来源变化, 底栏立即收敛,
  // 双入口不再各自维护本地态分叉; GET 快照作为权威校正写回 store
  const tradeChannel = useAppStore((s) => s.tradeChannel)
  const setTradeChannel = useAppStore((s) => s.setTradeChannel)

  useEffect(() => {
    let cancelled = false
    const loadTradeChannel = async () => {
      try {
        const res = await fetch(apiUrl('/api/trade-channel'), { credentials: 'include', headers: await authHeaders(false) })
        if (!res.ok) return
        const j = (await res.json()) as {
          active_channel?: string
          available_channels?: TradeChannelInfo[]
        }
        if (cancelled) return
        setTradeChannels(withoutFrozenTradeChannels(j.available_channels))
        // 与 TradeChannelSwitcher 挂载同步同款语义: REST 是权威, 不一致时校正 store
        // (闭包捕获挂载时初值, 至多多写一次幂等 set, 无害)
        if (j.active_channel && j.active_channel !== tradeChannel) {
          setTradeChannel(j.active_channel)
        }
      } catch {
        /* 通道端点未就绪 → 隐藏切换器 */
      }
    }
    void loadTradeChannel()
    return () => {
      cancelled = true
    }
    // 仅挂载时同步一次; 后续以 WS trade_channel_changed / 顶栏切换写 store 为准
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  // XTFE-004: store.tradeChannel 变化 (WS 广播 / 顶栏切换 / REST 校正) 时同步底栏 select
  const switchChannel = useCallback(
    async (channelId: string) => {
      if (!channelId || channelId === tradeChannel) return
      const target = tradeChannels.find((c) => c.id === channelId)
      // 实盘通道二次确认: paper = 纸交易 (不发真实订单) 免确认;
      // 其余通道（迅投 MiniQMT）均可能走真实资金, 必须确认.
      if (channelId !== 'paper') {
        const ok = await confirm({
          title: '确认切换交易通道',
          message: `即将把交易通道切换到「${target?.label || channelId}」。切换会影响真实下单与行情路由路径，确认继续？`,
          confirmLabel: '确认切换',
          variant: 'destructive',
        })
        if (!ok) return
      }
      setChannelSwitching(true)
      toast.info(`正在切换到${target?.label || channelId}，请稍候…`)
      try {
        const res = await fetch(apiUrl('/api/trade-channel'), {
          credentials: 'include',
          method: 'POST',
          headers: { 'Content-Type': 'application/json', ...(await authHeaders(true)) },
          body: JSON.stringify({ channel: channelId }),
        })
        const j = (await res.json().catch(() => ({}))) as {
          // F4: 409 倒向分叉 detail 为 {message,...} dict, 非 string
          detail?: unknown
          active_channel?: string
          warnings?: string[]
        }
        if (!res.ok) {
          toast.error(
            `通道切换失败: ${formatTradeChannelSwitchError(res.status, tradeChannelErrorDetail(j.detail), channelId)}`,
          )
          return
        }
        // K2-076: 后端未返回 active_channel 时不做乐观回退 (不把本地值改成请求目标),
        // 避免展示与实际生效通道不一致; 提示用户刷新确认
        if (!j.active_channel) {
          toast.warning('通道切换结果未知，请刷新确认')
          return
        }
        // XTFE-004: REST 成功即权威, 同步写 store —— WS 广播可能尚未到达 (或 WS 离线),
        // 顶栏标签 / OrderEntry 止损单能力判定立即拿到新通道, 底栏 select 随 store 收敛
        setTradeChannel(String(j.active_channel))
        if (j.warnings && j.warnings.length > 0) {
          toast.warning(`通道已切换 (带告警): ${j.warnings.join('; ')}`)
        } else {
          toast.success(`交易通道已切换至 ${target?.label || channelId}`)
        }
      } catch (e) {
        toast.error(`通道切换失败: ${e instanceof Error ? e.message : '网络异常'}`)
      } finally {
        setChannelSwitching(false)
      }
    },
    [tradeChannel, tradeChannels, confirm, setTradeChannel],
  )

  useEffect(() => {
    const id = setInterval(() => setWsLatency(wsManager.latencyMs), 2000)
    return () => clearInterval(id)
  }, [])

  // workspace 预设来自 LS（WorkspaceView 写入），底栏只读不改；用 storage 事件 + 间隔轮询同步
  useEffect(() => {
    const read = () => {
      setPreset(safeGetLs('hx-workspace-preset') || 'classic')
    }
    read()
    const onStorage = (e: StorageEvent) => { if (e.key === 'hx-workspace-preset') read() }
    window.addEventListener('storage', onStorage)
    const id = setInterval(read, 3000)
    return () => { window.removeEventListener('storage', onStorage); clearInterval(id) }
  }, [])

  const pendingCount = orders.filter((o) => ACTIVE_ORDER_STATUSES.has(o.status)).length

  return (
    <div
      className="flex h-6 shrink-0 items-center gap-3 border-t bg-card px-3 text-[10px] text-muted-foreground"
    >
      {/* 选中标的 */}
      <span className="flex items-center gap-1">
        <span>选中</span>
        {selectedInst ? (
          <span className="font-mono font-semibold text-foreground">
            {selectedInst}
            <span className="ml-1 text-muted-foreground">{getInstrumentName(selectedInst)}</span>
          </span>
        ) : (
          <span className="text-muted-foreground">—</span>
        )}
      </span>

      {/* 当前预设 */}
      <span className="border-l border-border/40 pl-3">
        预设 <span className="font-semibold text-foreground">{PRESET_LABELS[preset] ?? preset}</span>
      </span>

      {/* 仓位/委托计数 */}
      <span className="border-l border-border/40 pl-3">
        仓位 <span className="font-mono tabular-nums text-foreground">{positions.length}</span>
      </span>
      <span>
        未决 <span className="font-mono tabular-nums text-foreground">{pendingCount}</span>
      </span>

      {marketSession}

      {/* 快捷键提示 */}
      <span className="hidden border-l border-border/40 pl-3 md:inline">
        <kbd className="rounded border border-border/60 bg-muted px-1 font-mono">Ctrl</kbd>
        +
        <kbd className="rounded border border-border/60 bg-muted px-1 font-mono">K</kbd>
        <span className="ml-1">命令面板</span>
      </span>
      <span className="hidden md:inline">
        <kbd className="rounded border border-border/60 bg-muted px-1 font-mono">?</kbd>
        <span className="ml-1">快捷键</span>
      </span>

      {/* 进程域状态 (P1-5): HFT / Strategy worker; AI Service 状态灯已随 DSH 迁移移除 */}
      <span
        className="hidden items-center gap-2 border-l border-border/40 pl-3 lg:flex"
        data-testid="process-domain-status"
        aria-label="进程域状态"
      >
        <DomainBadge
          label={`HFT ${
            hftDomain
              ? hftDomain.online
                ? hftDomain.quoteState === 'active' && hftDomain.lastEmitAgeSec !== null
                  ? `${Math.round(hftDomain.lastEmitAgeSec * 1000)}ms`
                  : `行情${hftDomain.quoteState}`
                : '离线'
              : '—'
          }`}
          tone={
            hftDomain
              ? hftDomain.online
                ? hftDomain.quoteState === 'active'
                  ? // K2-075: 行情 active 时按新鲜度分 tone — age<=5s ok, 5~30s warn,
                    // >30s 或 age 缺失 (null) 视为 err (行情已断流)
                    hftDomain.lastEmitAgeSec === null
                    ? 'err'
                    : hftDomain.lastEmitAgeSec <= 5
                      ? 'ok'
                      : hftDomain.lastEmitAgeSec <= 30
                        ? 'warn'
                        : 'err'
                  : 'warn'
                : 'err'
              : 'unknown'
          }
          title={`HFT 进程域: engine.online=${hftDomain?.online ?? '未知'}, quote=${hftDomain?.quoteState ?? '未知'}, cmd=${hftDomain?.cmdState ?? '未知'} (行情新鲜度, 非 p99 口径)`}
        />
        <DomainBadge
          label={`Strategy ${strategyDomain ? `${strategyDomain.running}/${strategyDomain.total}` : '—'}`}
          tone={strategyDomain ? (strategyDomain.ok ? 'ok' : 'err') : 'unknown'}
          title={`Strategy worker 心跳: ${
            strategyDomain?.ok ? `运行 ${strategyDomain.running} / 共 ${strategyDomain.total}` : '端点不可达'
          }`}
        />
      </span>

      {/* 交易通道切换 (P1-6): 实盘通道二次确认 */}
      {tradeChannels.length > 0 && (
        <span
          className="flex items-center gap-1 border-l border-border/40 pl-3"
          title="通道切换: 实盘通道需二次确认; 默认通道不被本 UI 改变"
          data-testid="trade-channel-switch"
        >
          <span>通道</span>
          <select
            value={tradeChannel}
            disabled={channelSwitching || tradeChannels.length === 0}
            onChange={(e) => void switchChannel(e.target.value)}
            className="h-5 max-w-[120px] rounded border bg-background px-0.5 text-[10px]"
            aria-label="通道切换"
          >
            {tradeChannels.map((c) => {
              // 底栏与顶栏同口径：restart-only 下非激活项禁选（否则点了必 502）
              const switchBlocked = c.is_available === false || c.switch_available === false
              return (
                <option
                  key={c.id}
                  value={c.id}
                  disabled={switchBlocked}
                  title={
                    switchBlocked
                      ? c.restart_hint || c.unavailable_reason || '需重启引擎后切换'
                      : c.description
                  }
                >
                  {c.label}
                  {c.id === 'paper' ? ' (模拟)' : ' (实盘)'}
                </option>
              )
            })}
          </select>
        </span>
      )}

      {/* 右侧：行密度切换 + 延迟 + 时钟 */}
      <span className="ml-auto flex items-center gap-3">
        <button
          type="button"
          onClick={cycleDensity}
          className="flex items-center gap-1 rounded px-1.5 py-0.5 hover:bg-muted hover:text-foreground"
          title="切换行密度（紧凑 / 标准 / 宽松）"
        >
          <Rows3 className="h-3 w-3" />
          <span className="font-mono">{densityLabel}</span>
        </button>
        {connected ? (
          <span
            className="flex items-center gap-1"
            title={`WebSocket ${wsLatency}ms`}
          >
            <span
              className={cn(
                'inline-block h-1.5 w-1.5 rounded-full',
                wsLatency < 50
                  ? 'bg-up'
                  : wsLatency < 200
                  ? 'bg-amber-500'
                  : 'bg-destructive',
              )}
              aria-hidden="true"
            />
            <span className="font-mono tabular-nums">{wsLatency}ms</span>
          </span>
        ) : (
          <WsReconnectButton />
        )}
        <span
          className="font-mono tabular-nums text-foreground"
          // K2-077: 时钟每秒跳变, 对 AT 屏蔽避免读屏轰炸 (移除整栏 role=status 后同步处理)
          aria-hidden="true"
        >
          {clock}
        </span>
      </span>
      {/* 通道切换二次确认对话框 (useConfirm portal) */}
      <ConfirmDialog />
    </div>
  )
}
