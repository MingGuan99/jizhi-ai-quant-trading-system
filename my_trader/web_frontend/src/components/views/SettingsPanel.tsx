import { trapTabFocus } from '@/lib/focusTrap'
import { useState, useEffect, useRef, useCallback } from 'react'
import { createPortal } from 'react-dom'
import { X, Palette, Wifi, Type, Bell, Plus, Trash2, Volume2, VolumeX, LayoutGrid, RotateCcw, Info } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Switch } from '@/components/ui/switch'
import { useAppStore } from '@/stores/app'
import { useTheme } from '@/hooks/useTheme'
import { wsManager } from '@/stores/websocket'
import { isSoundEnabled, setSoundEnabled, getSoundVolume, setSoundVolume } from '@/hooks/useNotifications'
import { toast } from 'sonner'
import { cn, devNoop } from '@/lib/utils'
import { parseNumberInput } from '@/lib/format'
import { useFontZoomState } from '@/contexts/font-zoom.hooks'
import { usePriceAlerts } from '@/hooks/usePriceAlerts'
import { getIsTauri, startSshTunnel, stopSshTunnel, tunnelStatus, type TunnelConfig } from '@/lib/tauri'
import { saveTunnelConfig, loadTunnelConfig, saveTunnelCredential, type TunnelSecureConfig } from '@/lib/secureStore'
import { resetAllDockviewLayouts } from '@/lib/dockview-layouts'
import { useConfirm } from '@/hooks/useConfirm'
import { safeGetLs } from '@/lib/safeLs'
// R10-D-7（2026-09-22 第十轮复核）：设置面板新增「关于 / 数据管理」区块 ——
// 版本/构建提交/支持联系方式（报障三件套）+ 数据盘水位 + 换机迁移导出入口。
import AboutView from '@/components/views/AboutView'
// R11-A-3（2026-09-24 裁决）：设置面板新增「可选能力」区块 —— Strategy Worker /
// AI Service 两个开关（此前只有命令行开关，设置页无入口）。读写走后端单一权威。
import OptionalServicesSettings from '@/components/views/OptionalServicesSettings'
import ReviewCredentialsSettings from '@/components/views/ReviewCredentialsSettings'

interface Props {
  open: boolean
  onClose: () => void
  onFontZoomChange?: (v: number) => void
}

const FONT_ZOOM_OPTIONS = [
  { label: '紧凑', value: 0.9 },
  { label: '标准', value: 1.0 },
  { label: '大', value: 1.1 },
  { label: '特大', value: 1.25 },
] as const

export function SettingsPanel({ open, onClose, onFontZoomChange }: Props) {
  const connected = useAppStore((s) => s.connected)
  // [A6 审计修复 2026-08-05] 色盲友好模式 UI 入口: 状态与 toggleColorblindMode 定义在
  // stores/app.ts, App.tsx 根据 colorblindMode 挂 .colorblind-mode class; 此前全仓无消费方.
  const colorblindMode = useAppStore((s) => s.colorblindMode) ?? false
  const toggleColorblindMode = useAppStore((s) => s.toggleColorblindMode)
  const panelRef = useRef<HTMLDivElement>(null)
  const previousFocusRef = useRef<HTMLElement | null>(null)
  const { alerts, addAlert, removeAlert } = usePriceAlerts()
  const [newInst, setNewInst] = useState('')
  const [newPrice, setNewPrice] = useState('')
  const [newCondition, setNewCondition] = useState<'above' | 'below'>('above')
  const [newNote, setNewNote] = useState('')
  const [soundOn, setSoundOn] = useState(isSoundEnabled)
  const [soundVol, setSoundVol] = useState(getSoundVolume)
  const { confirm, ConfirmDialog } = useConfirm()

  const handleResetLayout = useCallback(async () => {
    const ok = await confirm({
      title: '恢复默认布局',
      message: '将清除当前交易终端和工作区的自定义布局，并重新加载页面。已保存的预设不受影响。',
      confirmLabel: '恢复并重载',
    })
    if (!ok) return
    resetAllDockviewLayouts()
    toast.success('布局已重置，正在重新加载…')
    setTimeout(() => window.location.reload(), 300)
  }, [confirm])

  // SSH 隧道配置（Tauri 桌面壳）
  // SEC-10 fix: 敏感凭证走 OS Keychain，非敏感配置走 Tauri Store；浏览器 fallback 到 localStorage
  const [tunnel, setTunnel] = useState<TunnelConfig>(() => {
    // 同步初始化：优先从 localStorage 读取（Tauri Store 是异步的，在 useEffect 中补充）
    try {
      const raw = safeGetLs('hx-ssh-tunnel-v2')
      if (raw) return JSON.parse(raw) as TunnelConfig
    } catch { devNoop('SettingsPanel:loadTunnel') }
    return { user_host: '', local_port: 8000, remote_port: 8000, remote_host: '127.0.0.1' }
  })
  // 异步加载 Tauri Store / Keyring 数据覆盖初始值
  useEffect(() => {
    if (!getIsTauri()) return
    let active = true
    ;(async () => {
      const cfg = await loadTunnelConfig()
      if (active && cfg) setTunnel(cfg)
    })()
    return () => { active = false }
  }, [])
  const [tunnelRunning, setTunnelRunning] = useState(false)
  useEffect(() => {
    if (!getIsTauri() || !open) return
    let active = true
    const refresh = async () => {
      const s = await tunnelStatus()
      if (active && s) setTunnelRunning(s.running)
    }
    refresh()
    const id = setInterval(refresh, 3000)
    return () => { active = false; clearInterval(id) }
  }, [open])

  const { mode, setTheme } = useTheme()
  const { fontZoom, setFontZoom } = useFontZoomState()
  const [wsUrl] = useState(() => {
    const env = import.meta.env as Record<string, string | undefined>
    return env.VITE_WS_URL || ''
  })

  useEffect(() => {
    if (open) {
      previousFocusRef.current = document.activeElement as HTMLElement
      // 同步聚焦关闭按钮（焦点陷阱初始焦点）。早先用 requestAnimationFrame 延后，
      // 但该 rAF 既未在卸载时取消（泄漏），又要 ~16ms 后才触发，会与测试里
      // userEvent 的逐字异步输入抢焦点 → SettingsPanel 价格预警单测 flaky（value 丢字符）。
      // useEffect 在 DOM 提交后运行，portal 已挂载、[data-close] 可聚焦，无需再延后。
      panelRef.current?.querySelector<HTMLElement>('[data-close]')?.focus()
    } else {
      previousFocusRef.current?.focus()
      previousFocusRef.current = null
    }
  }, [open])

  useEffect(() => {
    if (!open) return
    function onKey(e: KeyboardEvent) {
      if (e.key === 'Escape') { onClose(); return }
      if (e.key !== 'Tab') return
      trapTabFocus(panelRef.current, e)
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [open, onClose])

  function handleFontZoom(v: number) {
    setFontZoom(v)
    onFontZoomChange?.(v)
  }

  const handleAddAlert = useCallback(() => {
    if (!newInst.trim()) { toast.error('请输入标的代码'); return }
    const price = parseNumberInput(newPrice)
    if (!Number.isFinite(price) || price <= 0) { toast.error('请输入有效价格'); return }
    addAlert({
      instrumentId: newInst.trim().toUpperCase(),
      condition: newCondition,
      price,
      note: newNote.trim(),
    })
    setNewInst('')
    setNewPrice('')
    setNewNote('')
    toast.success(`已添加价格预警: ${newInst.trim().toUpperCase()} ${newCondition === 'above' ? '≥' : '≤'} ${price}`)
  }, [newInst, newPrice, newCondition, newNote, addAlert])

  if (!open) return null

  return createPortal(
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/50"
      style={fontZoom !== 1 ? { zoom: fontZoom } : undefined}
      role="dialog"
      aria-modal="true"
      aria-labelledby="settings-title"
    >
      <div ref={panelRef} className="max-h-[80vh] w-full max-w-md overflow-y-auto rounded-lg border bg-card shadow-xl">
        <div className="flex items-center justify-between border-b px-4 py-3">
          <span id="settings-title" className="text-sm font-semibold">设置</span>
          <Button variant="ghost" size="icon" className="h-7 w-7" onClick={onClose} data-close aria-label="关闭设置">
            <X className="h-4 w-4" />
          </Button>
        </div>

        <div className="space-y-4 p-4">
          <div>
            <div className="mb-2 flex items-center gap-2 text-xs font-semibold">
              <Palette className="h-3.5 w-3.5" />
              外观
            </div>
            <div className="flex gap-2">
              {(['dark', 'light', 'system'] as const).map((t) => (
                <Button
                  key={t}
                  variant={mode === t ? 'default' : 'outline'}
                  size="sm"
                  onClick={() => setTheme(t)}
                  className={mode === t ? 'flex-1 bg-primary' : 'flex-1'}
                >
                  {t === 'dark' ? '暗色' : t === 'light' ? '亮色' : '跟随系统'}
                </Button>
              ))}
            </div>
            <div className="mt-2 flex items-center justify-between">
              <span className="text-xs text-muted-foreground">色盲友好模式（红绿涨跌改为蓝橙 + 符号辅助）</span>
              <Switch
                checked={colorblindMode}
                onCheckedChange={() => toggleColorblindMode()}
                label="色盲友好模式"
              />
            </div>
          </div>

          <div>
            <div className="mb-2 flex items-center gap-2 text-xs font-semibold">
              <Type className="h-3.5 w-3.5" />
              字体大小
            </div>
            <div className="flex gap-2">
              {FONT_ZOOM_OPTIONS.map((opt) => (
                <Button
                  key={opt.value}
                  variant={Math.abs(fontZoom - opt.value) < 0.001 ? 'default' : 'outline'}
                  size="sm"
                  onClick={() => handleFontZoom(opt.value)}
                  className="flex-1 text-xs"
                >
                  {opt.label}
                </Button>
              ))}
            </div>
          </div>

          <div>
            <div className="mb-2 flex items-center gap-2 text-xs font-semibold">
              <LayoutGrid className="h-3.5 w-3.5" />
              布局
            </div>
            <Button
              size="sm"
              variant="outline"
              className="h-7 w-full text-xs"
              onClick={handleResetLayout}
            >
              <RotateCcw className="mr-1 h-3 w-3" />
              恢复默认布局
            </Button>
            <p className="mt-1 text-[10px] text-muted-foreground">
              清除交易终端和工作区的自定义面板布局（已保存的预设不变）。
            </p>
          </div>

          <div>
            <div className="mb-2 flex items-center gap-2 text-xs font-semibold">
              <Wifi className="h-3.5 w-3.5" />
              连接
            </div>
            <div className="space-y-2">
              <div className="flex items-center gap-2">
                <span className={cn(
                  'inline-block h-2 w-2 rounded-full',
                  connected ? 'bg-down' : 'bg-muted-foreground/40',
                )} />
                <span className="text-xs">{connected ? '已连接' : '离线'}</span>
              </div>
              <div className="flex gap-2">
                <Input
                  value={wsUrl}
                  readOnly
                  placeholder="WebSocket URL (留空自动)"
                  className="h-7 text-xs opacity-70"
                />
                <Button
                  size="sm"
                  variant="outline"
                  className="h-7 px-3 text-xs"
                  onClick={() => {
                    wsManager.forceReconnect()
                    toast.info('正在重连…')
                  }}
                >
                  重连
                </Button>
              </div>
              {getIsTauri() && (
                <div className="space-y-1.5 rounded border border-border/40 p-2">
                  <div className="flex items-center justify-between text-[11px]">
                    <span className="font-semibold">SSH 隧道</span>
                    <span className={cn('inline-flex items-center gap-1', tunnelRunning ? 'text-up' : 'text-muted-foreground')}>
                      <span className={cn('inline-block h-1.5 w-1.5 rounded-full', tunnelRunning ? 'bg-up' : 'bg-muted-foreground/40')} />
                      {tunnelRunning ? '运行中（断线自动重连）' : '未启动'}
                    </span>
                  </div>
                  <div className="grid grid-cols-2 gap-1.5">
                    <Input
                      value={tunnel.user_host}
                      onChange={(e) => setTunnel({ ...tunnel, user_host: e.target.value })}
                      placeholder="user@colo.example.com"
                      className="h-7 text-[11px]"
                      disabled={tunnelRunning}
                    />
                    <Input
                      type="number"
                      value={tunnel.local_port}
                      onChange={(e) => setTunnel({ ...tunnel, local_port: Number(e.target.value) || 8000 })}
                      placeholder="本地端口"
                      className="h-7 text-[11px]"
                      disabled={tunnelRunning}
                    />
                  </div>
                  <div className="flex gap-1.5">
                    <Button
                      size="sm"
                      variant={tunnelRunning ? 'outline' : 'default'}
                      className="h-7 px-3 text-[11px]"
                      onClick={async () => {
                        if (tunnelRunning) {
                          await stopSshTunnel()
                          setTunnelRunning(false)
                          toast.info('SSH 隧道已停止')
                          return
                        }
                        if (!tunnel.user_host.trim()) {
                          toast.error('请填写 user@host')
                          return
                        }
                        // SEC-10 fix: 非敏感配置 → Tauri Store，敏感凭证 → OS Keychain
                        // D-007: 浏览器模式下凭证明文落 localStorage（secureStore 浏览器
                        // fallback），保存前提示风险。
                        if (!getIsTauri()) {
                          toast.info('浏览器模式：隧道凭证将明文存储于本机浏览器 localStorage')
                        }
                        await saveTunnelConfig(tunnel as TunnelSecureConfig)
                        await saveTunnelCredential(tunnel.user_host)
                        const r = await startSshTunnel(tunnel)
                        if (r?.running) {
                          setTunnelRunning(true)
                          toast.success(`SSH 隧道已启动 (PID ${r.pid ?? '?'})`)
                        } else {
                          toast.error('启动失败，请检查 user_host / SSH key')
                        }
                      }}
                    >
                      {tunnelRunning ? '停止隧道' : '启动隧道'}
                    </Button>
                  </div>
                  <p className="text-[10px] text-muted-foreground">
                    `ssh -N -L ${tunnel.local_port}:${tunnel.remote_host || '127.0.0.1'}:${tunnel.remote_port} ${tunnel.user_host || 'user@host'}`
                    <br />
                    需先在系统 SSH agent 配好私钥（BatchMode=yes，不弹密码框）。
                  </p>
                </div>
              )}
            </div>
          </div>

          <div>
            <div className="mb-2 flex items-center gap-2 text-xs font-semibold">
              <Bell className="h-3.5 w-3.5" />
              价格预警
            </div>
            <div className="space-y-2">
              <div className="flex gap-1">
                <Input
                  value={newInst}
                  onChange={(e) => setNewInst(e.target.value)}
                  placeholder="标的代码"
                  className="h-7 w-24 text-xs"
                />
                <div className="flex gap-0.5">
                  <Button
                    size="sm"
                    variant={newCondition === 'above' ? 'default' : 'outline'}
                    className="h-7 px-2 text-[10px]"
                    onClick={() => setNewCondition('above')}
                  >
                    ≥
                  </Button>
                  <Button
                    size="sm"
                    variant={newCondition === 'below' ? 'default' : 'outline'}
                    className="h-7 px-2 text-[10px]"
                    onClick={() => setNewCondition('below')}
                  >
                    ≤
                  </Button>
                </div>
                <Input
                  value={newPrice}
                  onChange={(e) => setNewPrice(e.target.value)}
                  placeholder="价格"
                  type="number"
                  className="h-7 w-20 text-xs"
                />
                <Button
                  size="sm"
                  variant="outline"
                  className="h-7 px-2"
                  onClick={handleAddAlert}
                  aria-label="新增价格预警"
                  title="新增预警"
                >
                  <Plus className="h-3 w-3" aria-hidden="true" />
                </Button>
              </div>
              <Input
                value={newNote}
                onChange={(e) => setNewNote(e.target.value)}
                placeholder="备注（可选）"
                className="h-7 text-xs"
              />
              {alerts.length > 0 && (
                <div className="max-h-40 space-y-1 overflow-y-auto">
                  {alerts.map((a) => (
                    <div
                      key={a.id}
                      className={cn(
                        'flex items-center gap-2 rounded border px-2 py-1 text-[10px]',
                        a.triggered ? 'border-amber-500/30 bg-amber-500/5' : 'border-border',
                      )}
                    >
                      <span className="font-mono font-semibold">{a.instrumentId}</span>
                      <span className={a.condition === 'above' ? 'text-up' : 'text-down'}>
                        {a.condition === 'above' ? '≥' : '≤'} {a.price}
                      </span>
                      {a.note && <span className="truncate text-muted-foreground">{a.note}</span>}
                      {a.triggered && <span className="text-amber-500">已触发</span>}
                      <Button
                        variant="ghost"
                        size="sm"
                        className="ml-auto h-4 w-4 p-0 text-muted-foreground hover:text-destructive"
                        onClick={() => removeAlert(a.id)}
                        aria-label={`删除 ${a.instrumentId} 价格预警`}
                      >
                        <Trash2 className="h-2.5 w-2.5" />
                      </Button>
                    </div>
                  ))}
                </div>
              )}
            </div>
          </div>

          <div>
            <div className="mb-2 flex items-center gap-2 text-xs font-semibold">
              {soundOn ? <Volume2 className="h-3.5 w-3.5" /> : <VolumeX className="h-3.5 w-3.5" />}
              通知声音
            </div>
            <div className="space-y-2">
              <div className="flex items-center justify-between">
                <span className="text-xs text-muted-foreground">
                  {soundOn ? '已开启' : '已静音'}
                </span>
                <Switch
                  checked={soundOn}
                  onCheckedChange={(v) => {
                    setSoundOn(() => v)
                    setSoundEnabled(v)
                    toast.info(v ? '已开启通知声音' : '已静音')
                  }}
                  label="通知声音"
                />
              </div>
              {soundOn && (
                <div className="flex items-center gap-2">
                  <span className="text-[10px] text-muted-foreground">音量</span>
                  <input
                    type="range"
                    min={0}
                    max={100}
                    value={Math.round(soundVol * 100)}
                    aria-label="通知音量"
                    onChange={(e) => {
                      const v = parseInt(e.target.value, 10) / 100
                      setSoundVol(v)
                      setSoundVolume(v)
                    }}
                    className="h-1 flex-1 cursor-pointer appearance-none rounded bg-muted accent-primary"
                  />
                  <span className="w-8 text-right text-[10px] font-mono text-muted-foreground">
                    {Math.round(soundVol * 100)}%
                  </span>
                </div>
              )}
            </div>
          </div>

          <ReviewCredentialsSettings />

          <div data-testid="settings-optional-services-section">
            <OptionalServicesSettings />
          </div>

          <div data-testid="settings-about-section">
            <div className="mb-2 flex items-center gap-2 text-xs font-semibold">
              <Info className="h-3.5 w-3.5" />
              关于 / 数据管理
            </div>
            <div className="rounded border border-border/60">
              <AboutView />
            </div>
          </div>

        </div>
      </div>
      <ConfirmDialog />
    </div>,
    document.body
  )
}
