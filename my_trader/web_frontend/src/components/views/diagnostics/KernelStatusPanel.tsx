import { useState } from 'react'
import { Badge } from '@/components/ui/badge'
import { cn } from '@/lib/utils'
import { RC8_UNAVAILABLE_REASON } from '@/types/diagnostics'
import type { KernelClientRow, KernelComponentState, KernelSummary } from '@/types/diagnostics'

const ERROR_TEXT: Record<string, string> = {
  engine_offline: 'Engine 未连接，无内核快照',
  ipc_timeout: '内核快照超时',
  ipc_error: '内核快照失败',
  introspect_error: '内核内省失败',
}

const COMPONENT_LABELS: Array<{
  key: 'data_engine' | 'exec_engine' | 'risk_engine' | 'emulator' | 'trader'
  label: string
}> = [
  { key: 'data_engine', label: 'DataEngine' },
  { key: 'exec_engine', label: 'ExecutionEngine' },
  { key: 'risk_engine', label: 'RiskEngine' },
  { key: 'emulator', label: 'Emulator' },
  { key: 'trader', label: 'Trader' },
]

function stateBadge(state: string | null | undefined): 'success' | 'warning' | 'destructive' | 'outline' {
  if (state === 'RUNNING') return 'success'
  if (state === 'STARTING' || state === 'RESUMING' || state === 'DEGRADING' || state === 'DEGRADED') return 'warning'
  if (state === 'FAULTED' || state === 'FAULTING') return 'destructive'
  return 'outline'
}

function formatStarted(tsNs: number | null | undefined): string {
  if (tsNs == null || !Number.isFinite(tsNs) || tsNs <= 0) return '—'
  const ms = tsNs > 1e15 ? tsNs / 1e6 : tsNs / 1e6
  const date = new Date(ms)
  if (Number.isNaN(date.getTime())) return '—'
  return date.toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
}

function runningCount(states: Record<string, string> | undefined): number {
  if (!states) return 0
  return Object.values(states).filter((s) => s === 'RUNNING').length
}

function StateList({ title, states }: { title: string; states: Record<string, string> | undefined }) {
  const [open, setOpen] = useState(false)
  const entries = Object.entries(states ?? {})
  const running = runningCount(states)
  return (
    <div className="rounded border bg-card/50 p-2">
      <button
        type="button"
        className="flex w-full items-center justify-between text-left text-[11px]"
        onClick={() => setOpen((v) => !v)}
      >
        <span className="text-muted-foreground">{title}</span>
        <span className="font-mono tabular-nums">RUNNING {running}/{entries.length}</span>
      </button>
      {open && (
        <ul className="mt-2 space-y-1 text-[10px]">
          {entries.length === 0 ? (
            <li className="text-muted-foreground">无</li>
          ) : (
            entries.map(([id, st]) => (
              <li key={id} className="flex items-center justify-between gap-2">
                <span className="font-mono truncate">{id}</span>
                <Badge variant={stateBadge(st)} className="h-3.5 text-[8px]">{st}</Badge>
              </li>
            ))
          )}
        </ul>
      )}
    </div>
  )
}

function ComponentRow({ label, comp }: { label: string; comp: KernelComponentState | undefined }) {
  const available = Boolean(comp?.available)
  const state = available ? (comp?.state ?? '—') : '—'
  // rc8 上组件表无公开读面：如实标「无公开读面」，不画成红「不可用」冒充故障。
  const unavailableText = comp?.reason === RC8_UNAVAILABLE_REASON ? 'rc8 无公开读面' : '不可用'
  return (
    <div className="flex items-center justify-between gap-2 text-[11px]">
      <span className="text-muted-foreground">{label}</span>
      <div className="flex items-center gap-1.5">
        {available && comp?.is_running != null && (
          <span className="text-[10px] text-muted-foreground">{comp.is_running ? 'run' : 'stop'}</span>
        )}
        {available && comp?.trading_state && (
          <span className="font-mono text-[10px]">{comp.trading_state}</span>
        )}
        <Badge variant={available ? stateBadge(comp?.state) : 'outline'} className="h-3.5 text-[8px]">
          {available ? state : unavailableText}
        </Badge>
      </div>
    </div>
  )
}

export function KernelStatusPanel({ kernel }: { kernel: KernelSummary | null }) {
  if (!kernel || !kernel.available || !kernel.snapshot) {
    const err = kernel?.error ?? 'engine_offline'
    const text = ERROR_TEXT[err] ?? ERROR_TEXT.engine_offline
    const phase = err === 'engine_offline' || kernel == null ? '未连接' : '采集失败'
    return (
      <div className="rounded border bg-card p-3" data-testid="kernel-status-panel">
        <div className="mb-2 flex items-center justify-between">
          <span className="text-[11px] font-semibold">NT 内核</span>
          <Badge variant="outline" className="h-3.5 text-[8px]">{phase}</Badge>
        </div>
        <p className="text-[11px] text-muted-foreground">{text}</p>
        {kernel?.detail && (
          <p className="mt-1 font-mono text-[10px] text-muted-foreground">{kernel.detail}</p>
        )}
        <p className="mt-3 text-[10px] leading-relaxed text-muted-foreground">
          本快照仅覆盖 Web 已连接的主 HFT Engine（hx_cmds.sock）。不含 Paper / MC / EBB 仿真户。
          只读快照，10s 刷新，非功能开关。
          <a href="?view=positions" className="ml-1 text-primary underline-offset-2 hover:underline">去看仿真账户</a>
        </p>
      </div>
    )
  }

  const snap = kernel.snapshot
  const node = snap.node
  const cache = snap.cache
  const kernelRunning = snap.kernel.is_running === true
  const kernelStopped = snap.kernel.is_running === false
  // rc8 显式标志：组件段带 reason=rc8_unavailable 才是 rc8 无读面，不能用 ts_started_ns==null 反推
  //（1.231 未启动/读不到时同样为 null，会被误标成 rc8）。
  const isRc8 = snap.components.data_engine?.reason === RC8_UNAVAILABLE_REASON
  return (
    <div className="space-y-3" data-testid="kernel-status-panel">
      <div className="rounded border bg-card p-3">
        <div className="mb-2 flex items-center justify-between">
          <span className="text-[11px] font-semibold">NT 内核</span>
          <Badge variant={kernelRunning ? 'success' : 'outline'} className="h-3.5 text-[8px]">
            {kernelRunning ? '运行中' : kernelStopped ? '已停止' : '未就绪'}
          </Badge>
        </div>
        <div className="grid grid-cols-2 gap-2 text-[11px]">
          <div className="flex items-baseline justify-between">
            <span className="text-muted-foreground">environment</span>
            <span className="font-mono">{node.environment ?? '—'}</span>
          </div>
          <div className="flex items-baseline justify-between">
            <span className="text-muted-foreground">Kernel</span>
            <span className={cn('font-mono', kernelRunning ? 'text-up' : 'text-muted-foreground')}>
              {kernelRunning ? 'running' : kernelStopped ? 'stopped' : '—'}
            </span>
          </div>
          <div className="flex items-baseline justify-between">
            <span className="text-muted-foreground">trader_id</span>
            <span className="font-mono truncate">{node.trader_id ?? '—'}</span>
          </div>
          <div className="flex items-baseline justify-between">
            <span className="text-muted-foreground">启动</span>
            <span className="font-mono text-[10px]">{formatStarted(node.ts_started_ns)}</span>
          </div>
          <div className="flex items-baseline justify-between">
            <span className="text-muted-foreground">node_state</span>
            <span className="font-mono">{node.node_state ?? '—'}</span>
          </div>
        </div>
        {isRc8 && node.ts_started_ns == null && (
          <p className="mt-1 text-[10px] text-muted-foreground">rc8 不提供内核启动时间戳</p>
        )}
      </div>

      <div className="rounded border bg-card p-3">
        <div className="mb-2 text-[11px] font-semibold">组件</div>
        <div className="space-y-1.5">
          {COMPONENT_LABELS.map(({ key, label }) => (
            <ComponentRow key={key} label={label} comp={snap.components[key]} />
          ))}
        </div>
      </div>

      <div className="rounded border bg-card p-3">
        <div className="mb-2 text-[11px] font-semibold">Cache</div>
        {cache.available ? (
          <div className="grid grid-cols-2 gap-1.5 text-[11px]">
            <Row k="orders open/total" v={`${cache.orders_open ?? 0}/${cache.orders_total ?? 0}`} />
            <Row k="closed / inflight / emu" v={`${cache.orders_closed ?? 0}/${cache.orders_inflight ?? 0}/${cache.orders_emulated ?? 0}`} />
            <Row k="positions open/total" v={`${cache.positions_open ?? 0}/${cache.positions_total ?? 0}`} />
            <Row k="closed" v={String(cache.positions_closed ?? 0)} />
            <Row k="instruments" v={String(cache.instruments ?? 0)} />
            <Row k="accounts" v={String(cache.accounts ?? 0)} />
            <Row k="has_backing" v={cache.has_backing ? 'yes' : 'no'} />
          </div>
        ) : (
          <p className="text-[11px] text-muted-foreground">Cache 段不可用</p>
        )}
      </div>

      <div className="rounded border bg-card p-3">
        <div className="mb-2 text-[11px] font-semibold">Clients</div>
        {snap.clients.available ? (
          <div className="grid gap-2 md:grid-cols-2">
            <ClientCol title="data" rows={snap.clients.data} />
            <ClientCol title="exec" rows={snap.clients.exec} />
          </div>
        ) : (
          <p className="text-[11px] text-muted-foreground">Client 段不可用</p>
        )}
      </div>

      <div className="space-y-2">
        <StateList title="策略" states={snap.trader.strategy_states} />
        <StateList title="Actor" states={snap.trader.actor_states} />
        <StateList title="ExecAlgo" states={snap.trader.exec_algorithm_states} />
      </div>

      <div className="rounded border bg-card p-3 text-[11px]">
        <div className="mb-1 font-semibold">Live 队列</div>
        {snap.live_queues.available ? (
          <div className="grid grid-cols-2 gap-1.5">
            <span className="text-muted-foreground">data {JSON.stringify(snap.live_queues.data_engine)}</span>
            <span className="text-muted-foreground">exec {JSON.stringify(snap.live_queues.exec_engine)}</span>
          </div>
        ) : (
          <p className="text-muted-foreground">
            {snap.live_queues.reason === RC8_UNAVAILABLE_REASON ? 'rc8 无公开读面' : '非 Live 引擎，无队列'}
          </p>
        )}
      </div>

      <div className="rounded border bg-card p-3 text-[11px]">
        <div className="mb-1 font-semibold">MessageBus</div>
        {snap.msgbus.available ? (
          <div className="flex items-baseline justify-between">
            <span className="text-muted-foreground">topics / subscriptions</span>
            <span className="font-mono tabular-nums">
              {snap.msgbus.topic_count ?? 0}/{snap.msgbus.subscription_count ?? 0}
            </span>
          </div>
        ) : (
          <p className="text-muted-foreground">
            {snap.msgbus.reason === RC8_UNAVAILABLE_REASON ? 'rc8 无公开读面' : 'MessageBus 段不可用'}
          </p>
        )}
      </div>

      <p className="text-[10px] leading-relaxed text-muted-foreground">
        本快照仅覆盖 Web 已连接的主 HFT Engine（hx_cmds.sock）。不含 Paper / MC / EBB 仿真户。
        只读快照，10s 刷新，非功能开关。
        <a href="?view=positions" className="ml-1 text-primary underline-offset-2 hover:underline">去看仿真账户</a>
      </p>
    </div>
  )
}

function Row({ k, v }: { k: string; v: string }) {
  return (
    <div className="flex items-baseline justify-between gap-2">
      <span className="text-muted-foreground">{k}</span>
      <span className="font-mono tabular-nums">{v}</span>
    </div>
  )
}

function ClientCol({ title, rows }: { title: string; rows: KernelClientRow[] }) {
  return (
    <div>
      <div className="mb-1 text-[10px] text-muted-foreground">{title}</div>
      {rows.length === 0 ? (
        <div className="text-[10px] text-muted-foreground">无</div>
      ) : (
        rows.map((row) => (
          <div key={`${title}-${row.client_id}`} className="flex items-center justify-between gap-1 text-[10px]">
            <span className="font-mono truncate">{row.client_id}</span>
            <span>{row.connected == null ? '—' : row.connected ? 'connected' : 'down'}</span>
            {row.state ? <Badge variant={stateBadge(row.state)} className="h-3.5 text-[8px]">{row.state}</Badge> : null}
          </div>
        ))
      )}
    </div>
  )
}
