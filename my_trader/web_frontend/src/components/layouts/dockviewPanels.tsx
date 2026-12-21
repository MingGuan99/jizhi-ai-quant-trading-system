import { useEffect, useState, useMemo, type ReactNode } from 'react'
import type { IDockviewPanelProps, IDockviewHeaderActionsProps } from 'dockview-react'
import { ExternalLink } from 'lucide-react'
import { toast } from 'sonner'

import { useAppStore } from '@/stores/app'
import { ErrorBoundary } from '@/components/ErrorBoundary'
import { fmt } from '@/lib/format'
import { getIsTauri, openSymbolWindow } from '@/lib/tauri'
import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import type { OrderType } from '@/types'
import type { AppView } from '@/components/Sidebar'

import { Watchlist } from './Watchlist'
import { KLineChart } from './KLineChart'
import { DepthPanel } from './DepthPanel'
import { Level2Panel } from './Level2Panel'
import { Level2MetricsPanel } from './Level2MetricsPanel'
import { Level2ImagePanel } from './Level2ImagePanel'
import { OrderEntry } from './OrderEntry'
import { DrawdownWaterfall } from './DrawdownWaterfall'
import { CompareView } from '@/components/views/CompareView'
import { TimeSalesView } from '@/components/views/TimeSalesView'
import { TcaView } from '@/components/views/TcaView'
import { DomLadderView } from '@/components/views/DomLadderView'
import { NewsView } from '@/components/views/NewsView'
import { ScannerView } from '@/components/views/ScannerView'
import { HeatmapView } from '@/components/views/HeatmapView'
import { AttributionView } from '@/components/views/AttributionView'
import { AlgoOrdersView } from '@/components/views/AlgoOrdersView'
import { IntradayChart } from './IntradayChart'
import { ReplayBar } from './ReplayBar'

import {
  SwitchViewContext,
  OrderEntryContext,
  useOrderEntryCtx,
  useSwitchView,
  type OrderCtx,
} from './dockviewPanels.contexts'

// 为既有 `import { type OrderCtx, ... } from '@/components/layouts/dockviewPanels'`
// 的消费方保留兼容入口（type-only 重新导出不触发 react-refresh/only-export-components；
// runtime hook 已迁移到 ``./dockviewPanels.contexts``，registry 已迁移到 ``./dockviewPanels.registry``）。
export type { OrderCtx } from './dockviewPanels.contexts'

export function SwitchViewProvider({ onSwitchView, children }: { onSwitchView: (view: AppView) => void; children: ReactNode }) {
  const stable = useMemo(() => onSwitchView, [onSwitchView])
  return <SwitchViewContext.Provider value={stable}>{children}</SwitchViewContext.Provider>
}

export function OrderEntryProvider({ children }: { children: ReactNode }) {
  const [side, setSide] = useState<'BUY' | 'SELL'>('BUY')
  const [price, setPrice] = useState('')
  const [qty, setQty] = useState(100)
  const [orderType, setOrderType] = useState<OrderType>('LIMIT')
  const value = useMemo<OrderCtx>(
    () => ({ side, setSide, price, setPrice, qty, setQty, orderType, setOrderType }),
    [side, setSide, price, setPrice, qty, setQty, orderType, setOrderType],
  )
  return <OrderEntryContext.Provider value={value}>{children}</OrderEntryContext.Provider>
}

// ── Panel 统一壳：滚动 + 错误边界 + 一致背景 ─────────────────────────────
function PanelShell({ scope, children, scroll = false }: { scope: string; children: ReactNode; scroll?: boolean }) {
  return (
    <ErrorBoundary scope={scope}>
      <div className={`h-full w-full bg-card ${scroll ? 'overflow-auto' : 'overflow-hidden'}`}>{children}</div>
    </ErrorBoundary>
  )
}

// ── 4 个核心交易面板 ────────────────────────────────────────────────────
export function WatchlistPanel(_p: IDockviewPanelProps) {
  const selected = useAppStore((s) => s.selectedInstrument)
  const setSelected = useAppStore((s) => s.setSelectedInstrument)
  return (
    <PanelShell scope="行情">
      <Watchlist selected={selected} onSelect={setSelected} />
    </PanelShell>
  )
}

export function KLinePanel(_p: IDockviewPanelProps) {
  const selectedInst = useAppStore((s) => s.selectedInstrument)
  const quote = useAppStore((s) => (selectedInst ? s.quotes.get(selectedInst) : undefined))
  return (
    <PanelShell scope="K 线">
      <KLineChart instrumentId={selectedInst} quote={quote} />
    </PanelShell>
  )
}

export function DepthPanelDV(_p: IDockviewPanelProps) {
  const selectedInst = useAppStore((s) => s.selectedInstrument)
  const quote = useAppStore((s) => (selectedInst ? s.quotes.get(selectedInst) : undefined))
  const { setPrice } = useOrderEntryCtx()
  return (
    <PanelShell scope="盘口">
      <DepthPanel
        quote={quote}
        onPriceClick={(px) => {
          if (px != null && Number.isFinite(px) && px > 0) setPrice(fmt(px))
        }}
      />
    </PanelShell>
  )
}

export function Level2PanelDV(_p: IDockviewPanelProps) {
  const selectedInst = useAppStore((s) => s.selectedInstrument)
  const quote = useAppStore((s) => (selectedInst ? s.quotes.get(selectedInst) : undefined))
  return (
    <PanelShell scope="L2 聚合盘口">
      <Level2Panel quote={quote} />
    </PanelShell>
  )
}

export function Level2MetricsPanelDV(_p: IDockviewPanelProps) {
  const selectedInst = useAppStore((s) => s.selectedInstrument)
  const quote = useAppStore((s) => (selectedInst ? s.quotes.get(selectedInst) : undefined))
  return (
    <PanelShell scope="L2 衍生指标" scroll>
      <Level2MetricsPanel quote={quote} />
    </PanelShell>
  )
}

export function Level2ImagePanelDV(_p: IDockviewPanelProps) {
  const selectedInst = useAppStore((s) => s.selectedInstrument)
  const quote = useAppStore((s) => (selectedInst ? s.quotes.get(selectedInst) : undefined))
  return (
    <PanelShell scope="L2 深度图">
      <Level2ImagePanel quote={quote} />
    </PanelShell>
  )
}

export function OrderEntryPanel(_p: IDockviewPanelProps) {
  const selectedInst = useAppStore((s) => s.selectedInstrument)
  const quote = useAppStore((s) => (selectedInst ? s.quotes.get(selectedInst) : undefined))
  const positions = useAppStore((s) => s.positions)
  const ctx = useOrderEntryCtx()
  return (
    <PanelShell scope="下单" scroll>
      <OrderEntry
        instrumentId={selectedInst}
        quote={quote}
        positions={positions}
        side={ctx.side}
        setSide={ctx.setSide}
        price={ctx.price}
        setPrice={ctx.setPrice}
        qty={ctx.qty}
        setQty={ctx.setQty}
        orderType={ctx.orderType}
        setOrderType={ctx.setOrderType}
      />
    </PanelShell>
  )
}

// ── 7 个 workspace 扩展面板 ─────────────────────────────────────────────
export function ComparePanel(_p: IDockviewPanelProps) {
  return <PanelShell scope="多标的对比" scroll><CompareView /></PanelShell>
}
export function TimeSalesPanel(_p: IDockviewPanelProps) {
  return <PanelShell scope="逐笔成交" scroll><TimeSalesView /></PanelShell>
}
export function TcaPanel(_p: IDockviewPanelProps) {
  return <PanelShell scope="TCA" scroll><TcaView /></PanelShell>
}
export function CorrelationPanel(_p: IDockviewPanelProps) {
  // 已隐藏:人造相关性序列会误导,待后端提供真实相关性数据后恢复
  return (
    <PanelShell scope="相关性">
      <div className="flex h-full items-center justify-center text-xs text-muted-foreground">
        已隐藏:人造相关性序列会误导,待后端提供真实相关性数据后恢复
      </div>
    </PanelShell>
  )
}
export function DrawdownPanel(_p: IDockviewPanelProps) {
  return <PanelShell scope="回撤"><DrawdownWaterfall className="h-full" /></PanelShell>
}
export function DomPanel(_p: IDockviewPanelProps) {
  return <PanelShell scope="DOM 阶梯" scroll><DomLadderView /></PanelShell>
}
export function NewsPanel(_p: IDockviewPanelProps) {
  return <PanelShell scope="资讯" scroll><NewsView /></PanelShell>
}
export function ScannerPanel(_p: IDockviewPanelProps) {
  return <PanelShell scope="扫描器" scroll><ScannerView /></PanelShell>
}
export function HeatmapPanel(_p: IDockviewPanelProps) {
  return <PanelShell scope="热力图" scroll><HeatmapView /></PanelShell>
}
export function AttributionPanel(_p: IDockviewPanelProps) {
  return <PanelShell scope="PnL 归因" scroll><AttributionView /></PanelShell>
}

// PR-1：分时面板——挂接既有 IntradayChart 组件（此前从未挂载，导航断链）
export function IntradayPanel(_p: IDockviewPanelProps) {
  const selectedInst = useAppStore((s) => s.selectedInstrument)
  const quote = useAppStore((s) => (selectedInst ? s.quotes.get(selectedInst) : undefined))
  if (!selectedInst) {
    return (
      <PanelShell scope="分时">
        <div className="flex h-full items-center justify-center text-xs text-muted-foreground">
          请先在自选中选择一个标的
        </div>
      </PanelShell>
    )
  }
  return (
    <PanelShell scope="分时">
      <IntradayChart instrumentId={selectedInst} quote={quote} preClose={quote?.pre_close ?? 0} />
    </PanelShell>
  )
}

/** 待办审批条: 轮询 /api/ai/approvals?status=pending, 展示待审摘要并引导进入审批视图. */
export function ApprovalTodoPanel(_p: IDockviewPanelProps) {
  const switchView = useSwitchView()
  // K2-069: 未认证 (logout 后) 不再轮询审批端点
  const authenticated = useAppStore((s) => s.authenticated)
  const [pending, setPending] = useState<Array<{ id: string; tool_name: string; reason: string | null }>>([])
  const [loaded, setLoaded] = useState(false)
  // K2-069: 加载失败不再静默 — 错误态展示, 下一轮轮询自动重试
  const [error, setError] = useState<string | null>(null)
  useEffect(() => {
    if (!authenticated) return
    let active = true
    const load = async () => {
      try {
        const res = await fetch(apiUrl('/api/ai/approvals?status=pending'), {
          credentials: 'include',
          headers: await authHeaders(false),
        })
        if (!active) return
        if (await handleAuthError(res)) return
        if (!res.ok) {
          if (active) setError(`待办审批加载失败 (HTTP ${res.status})`)
          return
        }
        const j = await res.json()
        if (j?.success && active) {
          setPending(Array.isArray(j.approvals) ? j.approvals : [])
          setError(null)
        }
      } catch {
        if (active) setError('待办审批加载失败，网络异常，将自动重试')
      } finally {
        if (active) setLoaded(true)
      }
    }
    void load()
    const t = setInterval(() => void load(), 5000)
    return () => { active = false; clearInterval(t) }
  }, [authenticated])
  return (
    <PanelShell scope="待办审批" scroll>
      <div className="flex flex-col gap-2 p-3" data-testid="approval-todo-panel">
        <div className="flex items-center gap-2 text-xs">
          <span className="font-semibold">待办审批</span>
          <span className="rounded bg-amber-500/15 px-1.5 py-0.5 font-mono text-[10px] text-amber-600 dark:text-amber-400">
            {pending.length} 待审
          </span>
          <button
            type="button"
            className="ml-auto rounded border px-2 py-0.5 text-[10px] text-muted-foreground hover:bg-muted"
            onClick={() => switchView('approvals')}
            aria-label="进入审批视图"
          >
            进入审批视图
          </button>
        </div>
        {error && (
          <div
            role="alert"
            className="rounded border border-destructive/40 bg-destructive/5 px-3 py-1.5 text-[11px] text-destructive"
          >
            {error}
          </div>
        )}
        {!loaded ? (
          <div className="text-[11px] text-muted-foreground" role="status">加载待办审批…</div>
        ) : pending.length === 0 ? (
          <div className="rounded border border-dashed border-border p-3 text-center text-[11px] text-muted-foreground">
            暂无待审批的 AI 工具调用
          </div>
        ) : (
          pending.slice(0, 8).map((it, idx) => (
            <div
              // K2-071: id 缺失时兜底 tool_name → idx, 避免 undefined/重复 key
              key={it.id ?? it.tool_name ?? String(idx)}
              className="rounded border-l-4 border-l-amber-500 bg-amber-500/5 px-2 py-1.5 text-[11px]"
            >
              <span className="font-mono font-semibold">{it.tool_name}</span>
              {it.reason && <span className="ml-2 text-muted-foreground">{it.reason}</span>}
            </div>
          ))
        )}
      </div>
    </PanelShell>
  )
}

export function AlgoOrdersPanelDV(_p: IDockviewPanelProps) {
  return <PanelShell scope="算法订单" scroll><AlgoOrdersView /></PanelShell>
}

// ── [P1-4 审计修复 2026-08-05] Agent 协作图 (agentGraph 面板) ─────────────
export function ReplayPanel(_p: IDockviewPanelProps) {
  return <PanelShell scope="回放" scroll><ReplayBar /></PanelShell>
}

// ── 浮动窗口入口（每个 group 右上角的"撕出"按钮）─────────────────────────
//
// 浏览器模式：调 dockview 原生 addPopoutGroup → window.open 一个独立浏览器窗，
//             dockview 通过 portal 把当前 group 的 React tree 移过去，状态同步。
// Tauri 模式：window.open 会被 webview 拦截到外部浏览器，dockview 拿不到目标
//             window 对象 → popout 失败。降级为 Tauri 自家的 openSymbolWindow，
//             用当前 selectedInstrument 撕出一个聚焦标的窗口。
export function PopoutHeaderAction(props: IDockviewHeaderActionsProps) {
  function handleClick() {
    if (getIsTauri()) {
      const inst = useAppStore.getState().selectedInstrument
      if (!inst) {
        toast.info('请先在自选中选择一个标的，再撕出窗口')
        return
      }
      void openSymbolWindow(inst)
      return
    }
    const target = props.activePanel ?? props.group
    if (!target) return
    // K2-070: addPopoutGroup 可能 reject (浏览器环境异常), 补 catch 提示而非 unhandled rejection
    void props.containerApi.addPopoutGroup(target)
      .then((ok) => {
        if (!ok) toast.error('打开浮动窗口失败：可能被浏览器弹窗拦截')
      })
      .catch(() => {
        toast.error('打开浮动窗口失败：浏览器环境异常')
      })
  }
  return (
    <button
      type="button"
      onClick={handleClick}
      title={getIsTauri() ? '撕出当前标的到独立 Tauri 窗口' : '撕出为浮动浏览器窗口'}
      aria-label="撕出窗口"
      className="dv-popout-action mx-1 inline-flex h-5 w-5 items-center justify-center rounded text-muted-foreground hover:bg-muted hover:text-foreground"
    >
      <ExternalLink className="h-3 w-3" />
    </button>
  )
}

// 注册表（dockviewPanels const / PANEL_TITLES / DockviewPanelId type）已
// 迁移到 ``./dockviewPanels.registry``，仅做 type-only 再导出以保持兼容。
export type { DockviewPanelId } from './dockviewPanels.registry'
