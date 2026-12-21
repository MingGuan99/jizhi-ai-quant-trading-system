/**
 * 多屏布局预设 + 一键恢复
 *
 * Workspace = N 个 Tauri 子窗口的初始配置（label / url / 视图 / 标的 / 屏幕坐标）。
 * 用 Tauri 命令 ``open_window`` 一次性 spawn 所有子窗口；浏览器降级用 ``window.open``。
 *
 * 内置 3 个预设：
 *   1. intraday  日内交易：DOM Ladder + 焦点标的图 + 订单/持仓
 *   2. research  研究：回测 + 多标的对比 + 新闻
 *   3. risk      风控：风险面板 + 持仓 + 审计 + 告警
 *
 * 可扩展：用户自定义 layout 存 localStorage（key=hx-workspace:custom:<name>）。
 */

import { invokeRequired, getIsTauri, getWindowStates } from '@/lib/tauri'
import { safeSetLs, safeRemoveLs } from '@/lib/safeLs'

export interface WorkspaceWindow {
  /** Tauri 子窗口 label，必须唯一；已存在则 focus 不重开。 */
  label: string
  /** 标的代码，可选；带 ?inst=XXX 后子窗口会启用 FocusedSymbolLayout。 */
  instrument?: string
  /** 视图 ID（与 LS_VIEW 一致：dashboard/quotes/positions/...）。 */
  view?: string
  /** 窗口标题（默认 = instrument）。 */
  title?: string
  /** 像素尺寸（默认 1280x800）。 */
  width?: number
  height?: number
  /** 屏幕坐标 x（多屏布局恢复用）。 */
  x?: number
  /** 屏幕坐标 y（多屏布局恢复用）。 */
  y?: number
  /** 是否聚焦标的（FocusedSymbolLayout）；带 instrument 时建议 true。 */
  focus?: boolean
}

export interface Workspace {
  id: string
  name: string
  description: string
  windows: WorkspaceWindow[]
}

/** 内置预设 —— 适配最常见的 2-4 屏交易员桌面。 */
export const BUILTIN_WORKSPACES: Workspace[] = [
  {
    id: 'intraday',
    name: '日内交易',
    description: '主屏看 K 线 / 订单簿，副屏看持仓和订单',
    windows: [
      {
        label: 'symbol-600519',
        instrument: '600519.SH',
        view: 'dom',
        title: '600519.SH 贵州茅台 · DOM Ladder',
        width: 1280,
        height: 900,
        focus: true,
      },
      {
        label: 'positions-window',
        view: 'positions',
        title: '持仓',
        width: 1100,
        height: 720,
      },
      {
        label: 'orders-window',
        view: 'orders',
        title: '委托',
        width: 1100,
        height: 720,
      },
    ],
  },
  {
    id: 'research',
    name: '研究',
    description: '回测 + 多标的对比 + 新闻聚合',
    windows: [
      {
        label: 'backtest-window',
        view: 'backtest',
        title: '回测',
        width: 1400,
        height: 900,
      },
      {
        label: 'compare-window',
        view: 'compare',
        title: '多标的对比',
        width: 1280,
        height: 800,
      },
      {
        label: 'news-window',
        view: 'news',
        title: '资讯',
        width: 900,
        height: 1000,
      },
    ],
  },
  {
    id: 'risk',
    name: '风控',
    description: '风险敞口 + 持仓 + 审计日志 + 告警',
    windows: [
      {
        label: 'risk-window',
        view: 'risk',
        title: '风险面板',
        width: 1280,
        height: 900,
      },
      {
        label: 'positions-window',
        view: 'positions',
        title: '持仓',
        width: 1100,
        height: 720,
      },
      {
        label: 'audit-window',
        view: 'audit',
        title: '审计日志',
        width: 1100,
        height: 720,
      },
      {
        label: 'alerts-window',
        view: 'alerts',
        title: '告警',
        width: 900,
        height: 600,
      },
    ],
  },
]

/** 自定义 workspace 在 localStorage 的 key 前缀。 */
const LS_PREFIX = 'hx-workspace:custom:'

export function loadCustomWorkspaces(): Workspace[] {
  if (typeof localStorage === 'undefined') return []
  const out: Workspace[] = []
  // V11 (2026-08-07): localStorage.length / key(i) 在隐私模式下同样可能抛
  // SecurityError, 整体包 try/catch —— 否则 listAllWorkspaces 抛错会让 WorkspaceView 渲染崩溃
  try {
    for (let i = 0; i < localStorage.length; i++) {
      const key = localStorage.key(i)
      if (!key || !key.startsWith(LS_PREFIX)) continue
      try {
        const raw = localStorage.getItem(key)
        if (!raw) continue
        const ws = JSON.parse(raw) as Workspace
        if (ws.id && ws.name && Array.isArray(ws.windows)) {
          out.push(ws)
        }
      } catch {
        // 损坏的条目跳过
      }
    }
  } catch {
    // localStorage 访问整体不可用(隐私模式) → 返回空
  }
  return out
}

export function saveCustomWorkspace(ws: Workspace): void {
  if (typeof localStorage === 'undefined') return
  if (!ws.id || !ws.name || !Array.isArray(ws.windows)) {
    throw new Error('invalid workspace')
  }
  // R31-02：safeSetLs 现在返回 boolean —— 持久化失败必须抛错，调用方 (WorkspaceView.handleSaveCustom) 才能 toast.error
  if (!safeSetLs(LS_PREFIX + ws.id, JSON.stringify(ws))) {
    throw new Error('localStorage 不可用（隐私模式或配额已满）')
  }
}

export function deleteCustomWorkspace(id: string): void {
  if (typeof localStorage === 'undefined') return
  safeRemoveLs(LS_PREFIX + id)
}

export function listAllWorkspaces(): Workspace[] {
  return [...BUILTIN_WORKSPACES, ...loadCustomWorkspaces()]
}

function buildUrl(w: WorkspaceWindow): string {
  const params = new URLSearchParams()
  if (w.instrument) params.set('inst', w.instrument)
  if (w.focus || w.instrument) params.set('focus', '1')
  if (w.view) params.set('view', w.view)
  const qs = params.toString()
  return qs ? `/?${qs}` : '/'
}

export interface RestoreResult {
  total: number
  opened: number
  errors: Array<{ label: string; error: string }>
}

/** 一次性恢复一个 workspace。返回每个窗口的成败统计。 */
export async function restoreWorkspace(workspace: Workspace): Promise<RestoreResult> {
  const result: RestoreResult = { total: workspace.windows.length, opened: 0, errors: [] }
  for (const win of workspace.windows) {
    const title = win.title || win.instrument || win.view || win.label
    const url = buildUrl(win)
    try {
      if (getIsTauri()) {
        // K2-013：改用 invokeRequired——普通 invoke 吞掉一切 RPC 错误返回 null，
        // 导致「打开失败也 opened++」的假成功统计（多屏布局静默残缺）。
        // invokeRequired 非 Tauri 抛、RPC 失败原样抛，均落入下方 errors。
        await invokeRequired('open_window', {
          label: win.label,
          url,
          title,
          width: win.width ?? 1280,
          height: win.height ?? 800,
          x: win.x ?? null,
          y: win.y ?? null,
        })
      } else {
        const left = win.x ?? undefined
        const top = win.y ?? undefined
        const features = [`width=${win.width ?? 1280}`, `height=${win.height ?? 800}`]
        if (left != null) features.push(`left=${left}`)
        if (top != null) features.push(`top=${top}`)
        // noopener+noreferrer：阻断 reverse-tabnabbing
        features.push('noopener', 'noreferrer')
        const w = window.open(
          `${location.origin}${location.pathname}?${url.split('?')[1] ?? ''}`,
          win.label,
          features.join(','),
        )
        // K2-013：弹窗被拦截时 window.open 返回 null——同样不得计为成功。
        if (!w) {
          result.errors.push({ label: win.label, error: '窗口打开被浏览器拦截（请允许弹窗后重试）' })
          continue
        }
      }
      result.opened++
    } catch (e) {
      result.errors.push({ label: win.label, error: e instanceof Error ? e.message : String(e) })
    }
  }
  return result
}

export function getWorkspaceById(id: string): Workspace | null {
  return listAllWorkspaces().find((w) => w.id === id) ?? null
}

/**
 * 捕获当前所有打开的 Tauri 窗口状态，构造为可保存的 Workspace。
 * 浏览器模式下降级为空 workspace。
 *
 * 主窗口 (label === 'main') 被跳过 —— 它的角色由用户在 workspace 页面手动切换，
 * 恢复时不需要重开主窗口。
 */
export async function captureCurrentLayout(name: string): Promise<Workspace | null> {
  const id = `custom-${Date.now()}`
  const states = await getWindowStates()
  if (states.length === 0) return null

  const windows: WorkspaceWindow[] = []
  for (const st of states) {
    if (st.label === 'main') continue
    const params = st.url ? parseWindowUrl(st.url) : {}
    windows.push({
      label: st.label,
      instrument: params.inst,
      view: params.view,
      focus: params.focus === '1' || !!params.inst,
      width: st.width ?? undefined,
      height: st.height ?? undefined,
      x: st.x ?? undefined,
      y: st.y ?? undefined,
    })
  }
  if (windows.length === 0) return null

  return { id, name, description: `${windows.length} 个窗口`, windows }
}

function parseWindowUrl(url: string): Record<string, string> {
  const result: Record<string, string> = {}
  try {
    const u = new URL(url)
    for (const [k, v] of u.searchParams.entries()) {
      result[k] = v
    }
  } catch {
    const qs = url.split('?')[1]
    if (qs) {
      for (const pair of qs.split('&')) {
        const [k, v] = pair.split('=')
        if (k) result[k] = decodeURIComponent(v ?? '')
      }
    }
  }
  return result
}
