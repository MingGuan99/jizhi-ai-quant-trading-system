import { useCallback, useEffect, useRef, useState } from 'react'
import {
  DockviewReact,
  type DockviewReadyEvent,
  type DockviewApi,
} from 'dockview-react'
import 'dockview-react/dist/styles/dockview.css'
import '@/components/layouts/dockview-theme.css'

import { LayoutGrid, Save, RotateCcw, Monitor, Trash2, Plus } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Select } from '@/components/ui/select'
import { Dialog } from '@/components/ui/dialog'
import { toast } from 'sonner'

import { useTheme } from '@/hooks/useTheme'
import { cn } from '@/lib/utils'
import {
  BUILTIN_WORKSPACES,
  restoreWorkspace,
  listAllWorkspaces,
  saveCustomWorkspace,
  deleteCustomWorkspace,
  loadCustomWorkspaces,
  captureCurrentLayout,
  type Workspace,
} from '@/lib/workspaces'
import {
  OrderEntryProvider,
  SwitchViewProvider,
  PopoutHeaderAction,
} from '@/components/layouts/dockviewPanels'
import {
  dockviewPanels,
  PANEL_TITLES,
  type DockviewPanelId,
} from '@/components/layouts/dockviewPanels.registry'
import type { AppView } from '@/components/Sidebar'
import { PoolsWorkspaceMini } from '@/components/pools/PoolsWorkspaceMini'

import { WORKSPACE_LAYOUT_KEY as LS_LAYOUT, WORKSPACE_PRESET_KEY as LS_PRESET } from '@/lib/dockview-layouts'
import { safeGetLs, safeSetLs, safeRemoveLs } from '@/lib/safeLs'
import {
  consumePendingPanel,
  PENDING_PANEL_KEY,
  WORKSPACE_PANEL_EVENT,
} from '@/lib/navIntent'

type PresetKey = 'classic' | 'dayTrading' | 'research' | 'risk'

const PRESET_LABELS: Record<PresetKey, string> = {
  classic: '交易终端',
  dayTrading: '日内交易',
  research: '研究',
  risk: '风险',
}

const ALL_PRESETS: readonly PresetKey[] = ['classic', 'dayTrading', 'research', 'risk']

function readPreset(): PresetKey {
  const v = safeGetLs(LS_PRESET)
  return v && ALL_PRESETS.includes(v as PresetKey) ? (v as PresetKey) : 'classic'
}

// ── 预设：用 dockview API 直接搭，比 mosaic 的嵌套 split 更易读 ─────────────
function applyPresetClassic(api: DockviewApi): void {
  api.clear()
  api.addPanel({ id: 'watchlist', component: 'watchlist', title: PANEL_TITLES.watchlist, initialWidth: 280 })
  api.addPanel({
    id: 'kline', component: 'kline', title: PANEL_TITLES.kline,
    position: { referencePanel: 'watchlist', direction: 'right' },
  })
  api.addPanel({
    id: 'depth', component: 'depth', title: PANEL_TITLES.depth, initialWidth: 320,
    position: { referencePanel: 'kline', direction: 'right' },
  })
  api.addPanel({
    id: 'orderEntry', component: 'orderEntry', title: PANEL_TITLES.orderEntry,
    position: { referencePanel: 'depth', direction: 'below' },
  })
}

function applyPresetDayTrading(api: DockviewApi): void {
  api.clear()
  api.addPanel({ id: 'watchlist', component: 'watchlist', title: PANEL_TITLES.watchlist, initialWidth: 260 })
  api.addPanel({
    id: 'kline', component: 'kline', title: PANEL_TITLES.kline,
    position: { referencePanel: 'watchlist', direction: 'right' },
  })
  api.addPanel({
    id: 'depth', component: 'depth', title: PANEL_TITLES.depth, initialWidth: 300,
    position: { referencePanel: 'kline', direction: 'right' },
  })
  api.addPanel({
    id: 'orderEntry', component: 'orderEntry', title: PANEL_TITLES.orderEntry,
    position: { referencePanel: 'depth', direction: 'below' },
  })
  api.addPanel({
    id: 'timeSales', component: 'timeSales', title: PANEL_TITLES.timeSales,
    position: { referencePanel: 'kline', direction: 'below' },
  })
}

function applyPresetResearch(api: DockviewApi): void {
  api.clear()
  api.addPanel({ id: 'compare', component: 'compare', title: PANEL_TITLES.compare })
  api.addPanel({
    id: 'correlation', component: 'correlation', title: PANEL_TITLES.correlation,
    position: { referencePanel: 'compare', direction: 'right' },
  })
  api.addPanel({
    id: 'drawdown', component: 'drawdown', title: PANEL_TITLES.drawdown,
    position: { referencePanel: 'compare', direction: 'below' },
  })
  api.addPanel({
    id: 'tca', component: 'tca', title: PANEL_TITLES.tca,
    position: { referencePanel: 'drawdown', direction: 'right' },
  })
}

function applyPresetRisk(api: DockviewApi): void {
  api.clear()
  api.addPanel({ id: 'drawdown', component: 'drawdown', title: PANEL_TITLES.drawdown })
  api.addPanel({
    id: 'correlation', component: 'correlation', title: PANEL_TITLES.correlation,
    position: { referencePanel: 'drawdown', direction: 'below' },
  })
  api.addPanel({
    id: 'tca', component: 'tca', title: PANEL_TITLES.tca,
    position: { referencePanel: 'drawdown', direction: 'right' },
  })
  api.addPanel({
    id: 'news', component: 'news', title: PANEL_TITLES.news,
    position: { referencePanel: 'tca', direction: 'below' },
  })
}

const PRESET_FNS: Record<PresetKey, (api: DockviewApi) => void> = {
  classic: applyPresetClassic,
  dayTrading: applyPresetDayTrading,
  research: applyPresetResearch,
  risk: applyPresetRisk,
}

interface WorkspaceViewProps {
  onSwitchView?: (view: AppView) => void
}

export function WorkspaceView({ onSwitchView }: WorkspaceViewProps = {}) {
  const apiRef = useRef<DockviewApi | null>(null)
  const [preset, setPreset] = useState<PresetKey>(readPreset)
  const { theme } = useTheme()

  // ── 多屏布局保存 ──────────────────────────────────────────────────────
  const [saveOpen, setSaveOpen] = useState(false)
  const [saveName, setSaveName] = useState('')
  const [customWs, setCustomWs] = useState<Workspace[]>(() => {
    try { return loadCustomWorkspaces() } catch { return [] }
  })

  // ── 面板级键盘快捷键 ─────────────────────────────────────────────────
  useEffect(() => {
    function handler(e: KeyboardEvent) {
      const tag = (e.target as HTMLElement | null)?.tagName
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return
      const api = apiRef.current
      if (!api) return

      // Ctrl+W → 关闭当前活跃面板
      if (e.ctrlKey && !e.shiftKey && !e.altKey && e.key.toLowerCase() === 'w') {
        e.preventDefault()
        const active = api.activePanel
        if (active) active.api.close()
        return
      }

      // Ctrl+Shift+] → 切换到下一面板
      if (e.ctrlKey && e.shiftKey && !e.altKey && e.key === ']') {
        e.preventDefault()
        api.moveToNext()
        return
      }

      // Ctrl+Shift+[ → 切换到上一面板
      if (e.ctrlKey && e.shiftKey && !e.altKey && e.key === '[') {
        e.preventDefault()
        api.moveToPrevious()
        return
      }
    }

    window.addEventListener('keydown', handler)
    return () => window.removeEventListener('keydown', handler)
  }, [])

  const onReady = useCallback((event: DockviewReadyEvent) => {
    apiRef.current = event.api
    let restored = false
    try {
      const saved = localStorage.getItem(LS_LAYOUT)
      if (saved) {
        event.api.fromJSON(JSON.parse(saved))
        restored = event.api.panels.length > 0
      }
    } catch { restored = false }
    if (!restored) {
      PRESET_FNS[readPreset()](event.api)
    }
    event.api.onDidLayoutChange(() => {
      safeSetLs(LS_LAYOUT, JSON.stringify(event.api.toJSON()))
    })
    // 布局就绪后再消费 TopTabBar 写入的 pending panel
    const pending = consumePendingPanel()
    if (pending) {
      const existing = event.api.getPanel(pending)
      if (existing) {
        existing.api.setActive()
      } else {
        event.api.addPanel({ id: pending, component: pending, title: PANEL_TITLES[pending] })
      }
    }
  }, [])

  function applyPreset(key: PresetKey) {
    setPreset(key)
    safeSetLs(LS_PRESET, key)
    safeRemoveLs(LS_LAYOUT)
    if (apiRef.current) PRESET_FNS[key](apiRef.current)
    toast.info(`已切换到 ${PRESET_LABELS[key]} 预设`)
  }

  function saveLayout() {
    if (!apiRef.current) return
    // R31-02：safeSetLs 现在返回 boolean — 此前 safeSetLs 静默吞 quota / privacy mode 错误，
    // 导致即使 localStorage 写入失败也照常 toast.success("已保存") 欺骗用户。
    let payload: string
    try {
      payload = JSON.stringify(apiRef.current.toJSON())
    } catch (e) {
      toast.error(`序列化布局失败: ${e instanceof Error ? e.message : String(e)}`)
      return
    }
    if (safeSetLs(LS_LAYOUT, payload)) {
      toast.success('布局已保存到本地')
    } else {
      toast.error('保存失败：localStorage 不可用（隐私模式或配额已满）')
    }
  }

  function resetLayout() {
    if (!apiRef.current) return
    safeRemoveLs(LS_LAYOUT)
    PRESET_FNS[preset](apiRef.current)
    toast.info(`已恢复 ${PRESET_LABELS[preset]} 默认布局`)
  }

  function addPanel(id: DockviewPanelId) {
    if (!apiRef.current) return
    if (apiRef.current.getPanel(id)) {
      apiRef.current.getPanel(id)!.api.setActive()
      return
    }
    apiRef.current.addPanel({ id, component: id, title: PANEL_TITLES[id] })
  }

  // TopTabBar 等入口写入的 pending panel：若 Workspace 已挂载则立即 ensure
  useEffect(() => {
    function onPanelIntent(e: Event) {
      const detail = (e as CustomEvent<{ panel?: string }>).detail
      const id = detail?.panel
      if (!id || !apiRef.current) return
      // 事件路径：LS 可能尚未写入完成，直接用 detail；同时清掉 LS 避免 onReady 重复
      safeRemoveLs(PENDING_PANEL_KEY)
      const panelId = id as DockviewPanelId
      if (!(panelId in PANEL_TITLES)) return
      const existing = apiRef.current.getPanel(panelId)
      if (existing) {
        existing.api.setActive()
        return
      }
      apiRef.current.addPanel({ id: panelId, component: panelId, title: PANEL_TITLES[panelId] })
    }
    window.addEventListener(WORKSPACE_PANEL_EVENT, onPanelIntent)
    return () => window.removeEventListener(WORKSPACE_PANEL_EVENT, onPanelIntent)
  }, [])

  async function spawnMultiWindow(workspaceId: string) {
    const ws = listAllWorkspaces().find((w) => w.id === workspaceId)
    if (!ws) {
      toast.error(`未找到布局 ${workspaceId}`)
      return
    }
    const result = await restoreWorkspace(ws)
    if (result.errors.length) {
      toast.warning(
        `${ws.name}: 已开 ${result.opened}/${result.total} 个窗口，${result.errors.length} 个失败`,
      )
    } else {
      toast.success(`${ws.name}: 已开 ${result.opened} 个窗口`)
    }
  }

  async function handleSaveMultiWindow() {
    const name = saveName.trim() || `布局 ${new Date().toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })}`
    const ws = await captureCurrentLayout(name)
    if (!ws) {
      toast.error('未检测到可捕获的子窗口（请先在多屏上撕出窗口）')
      return
    }
    try {
      saveCustomWorkspace({ ...ws, name })
      setCustomWs(loadCustomWorkspaces())
      toast.success(`多屏布局「${name}」已保存`)
    } catch (e) {
      toast.error(`保存失败: ${e instanceof Error ? e.message : String(e)}`)
    }
    setSaveOpen(false)
    setSaveName('')
  }

  function handleDeleteCustom(id: string) {
    deleteCustomWorkspace(id)
    setCustomWs(loadCustomWorkspaces())
    toast.info('已删除自定义布局')
  }

  // ── 所有可用多屏布局 = 内置 + 自定义 ─────────────────────────────────
  const allMultiWs = [...BUILTIN_WORKSPACES, ...customWs]

  return (
    <SwitchViewProvider onSwitchView={onSwitchView ?? (() => {})}>
    <OrderEntryProvider>
      <div className="flex h-full flex-col overflow-hidden">
        <PoolsWorkspaceMini onSwitchView={onSwitchView} />
        <div className="flex flex-wrap items-center gap-2 border-b bg-card px-3 py-1.5">
          <LayoutGrid className="h-4 w-4 text-primary" />
          <span className="text-xs font-semibold">工作区</span>
          <Select
            value={preset}
            onChange={(e) => applyPreset(e.target.value as PresetKey)}
            options={ALL_PRESETS.map((k) => ({ value: k, label: PRESET_LABELS[k] }))}
            className="h-7 w-32 text-xs"
          />
          <Button variant="outline" size="sm" className="h-7 px-2 text-[10px]" onClick={saveLayout}>
            <Save className="mr-1 h-3 w-3" />保存当前布局
          </Button>
          <Button variant="outline" size="sm" className="h-7 px-2 text-[10px]" onClick={resetLayout}>
            <RotateCcw className="mr-1 h-3 w-3" />恢复默认
          </Button>

          <div className="ml-3 flex items-center gap-1 border-l pl-3">
            <span className="text-[10px] text-muted-foreground">添加面板：</span>
            {(Object.keys(PANEL_TITLES) as DockviewPanelId[]).map((id) => (
              <Button
                key={id}
                variant="ghost"
                size="sm"
                className="h-7 px-2 text-[10px]"
                onClick={() => addPanel(id)}
                title={PANEL_TITLES[id]}
              >
                {PANEL_TITLES[id]}
              </Button>
            ))}
          </div>

          {/* 多屏布局预设 */}
          <div className="ml-3 flex items-center gap-1 border-l pl-3">
            <Monitor className="h-3.5 w-3.5 text-muted-foreground" />
            <span className="text-[10px] text-muted-foreground">多屏：</span>
            {allMultiWs.map((w) => (
              <div key={w.id} className="flex items-center">
                <Button
                  variant="outline"
                  size="sm"
                  className="h-7 px-2 text-[10px] rounded-r-none"
                  title={`${w.description}（开 ${w.windows.length} 个子窗口）`}
                  onClick={() => void spawnMultiWindow(w.id)}
                >
                  {w.name}
                </Button>
                {customWs.some((c) => c.id === w.id) && (
                  <Button
                    variant="outline"
                    size="sm"
                    className="h-7 w-6 rounded-l-none border-l-0 px-0 text-[10px] text-destructive hover:bg-destructive/10"
                    onClick={() => handleDeleteCustom(w.id)}
                    title="删除此布局"
                    aria-label={`删除布局 ${w.name}`}
                  >
                    <Trash2 className="h-3 w-3" />
                  </Button>
                )}
              </div>
            ))}
            <Button
              variant="ghost"
              size="sm"
              className="h-7 px-2 text-[10px] text-muted-foreground hover:text-foreground"
              onClick={() => setSaveOpen(true)}
              title="保存当前所有窗口位置和尺寸为多屏布局预设"
            >
              <Plus className="mr-1 h-3 w-3" />保存多屏布局
            </Button>
          </div>
        </div>
        <div className="flex-1 min-h-0 overflow-hidden bg-background">
          <DockviewReact
            components={dockviewPanels}
            rightHeaderActionsComponent={PopoutHeaderAction}
            onReady={onReady}
            className={cn('h-full w-full', theme === 'light' ? 'dockview-theme-light' : 'dockview-theme-dark')}
          />
        </div>
      </div>

      {/* 保存多屏布局对话框 */}
      <Dialog open={saveOpen} onClose={() => { setSaveOpen(false); setSaveName('') }} title="保存多屏布局">
        <div className="flex flex-col gap-3">
          <p className="text-xs text-muted-foreground">
            将当前所有已打开的 Tauri 子窗口（尺寸、位置、视图）保存为一个多屏布局预设，之后可一键恢复。
          </p>
          <input
            value={saveName}
            onChange={(e) => setSaveName(e.target.value)}
            placeholder="输入布局名称（如：三屏交易）"
            className="h-8 w-full rounded border border-input bg-background px-3 text-xs outline-none focus:border-ring focus:ring-1 focus:ring-ring"
            onKeyDown={(e) => { if (e.key === 'Enter') void handleSaveMultiWindow() }}
          />
          <div className="flex justify-end gap-2">
            <Button variant="outline" size="sm" onClick={() => { setSaveOpen(false); setSaveName('') }}>
              取消
            </Button>
            <Button size="sm" onClick={() => void handleSaveMultiWindow()}>
              保存
            </Button>
          </div>
        </div>
      </Dialog>
    </OrderEntryProvider>
    </SwitchViewProvider>
  )
}
