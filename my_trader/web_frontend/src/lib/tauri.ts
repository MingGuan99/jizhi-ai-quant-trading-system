/**
 * Tauri 桥
 *
 * 在桌面壳里返回 @tauri-apps/api 的 invoke；在普通浏览器里降级为 noop，
 * 让组件代码不必到处写 `if (window.__TAURI__)`。
 */

/**
 * Tauri 检测：v2 在 webview 注入 `__TAURI_INTERNALS__`，旧 v1 / 某些 dev 顺序下注入晚到，
 * 需要兼容多个特征。判断顺序：v2 internals → v2 metadata → v2 内置 `isTauri` → v1 全局
 * → 生产 webview host / protocol → user-agent fallback。
 */
function detectTauri(): boolean {
  if (typeof window === 'undefined') return false
  const w = window as unknown as Record<string, unknown>
  if (w.__TAURI_INTERNALS__) return true
  if (w.__TAURI_METADATA__) return true
  if (w.__TAURI__) return true
  if (w.isTauri === true) return true
  // 生产 Tauri 窗口的 webview host:Windows = `tauri.localhost`,
  // Linux/macOS 默认 `tauri://localhost`。dev 模式下 host 是 `localhost:1420`
  // 与浏览器同, 这两条仅给生产打包后兜底, 不影响 dev 检测。
  if (typeof location !== 'undefined') {
    if (location.host === 'tauri.localhost') return true
    if (location.protocol === 'tauri:') return true
  }
  if (typeof navigator !== 'undefined' && /Tauri/i.test(navigator.userAgent)) return true
  return false
}

// M18 (2026-05-17): isTauri 的"模块加载时一次性求值 + setTimeout 异步刷新"在
// 实践中仍会闪退 — 部分调用方 (LoginPage handleSubmit, authHeaders 等) 命中的
// 时机刚好夹在 detectTauri() 早期 false 和 setTimeout 回调之间, ES module 的
// live binding 在 Vite 打包/HMR + WebView2 上偶发会被冻成 false, 结果:
//   1) LoginPage 跳过 localStorage.setItem('hx_token') → 没存 Bearer
//   2) 后续 fetch 在 isTauri 真正回到 true 时 authHeaders 又试图读 hx_token, 拿不到
//   3) 所有 API 401 → logout → 闪回登录页 (用户看见"闪退")
//
// 改成 lock-once-true 的运行时 getter `getIsTauri()`: 关键调用方都走运行时探测,
// 一旦真正进入 Tauri 即缓存为 true, 后续 O(1)。`isTauri` 保留为 live binding
// 的 `let` 以兼容 22 处既有调用方, 内部由 getIsTauri 主动同步推平。
let _isTauriCached = detectTauri()

/** 运行时锁定一次为 true 的 Tauri 探测。关键路径 (登录/鉴权头/WS URL/API base)
 *  必须用本函数, 而不是 `isTauri` 变量, 以彻底避开模块加载期 race。 */
export function getIsTauri(): boolean {
  if (_isTauriCached) return true
  if (detectTauri()) {
    _isTauriCached = true
    isTauri = true
    return true
  }
  return false
}

export let isTauri = _isTauriCached

if (typeof window !== 'undefined' && !isTauri) {
  // 兜底:对老调用方 (`if (isTauri) ...`) 仍然安排几轮 setTimeout 把 let 推平,
  // 让没改的渲染分支 (WindowChrome 等) 拿到新值; 但关键路径不再依赖这条链。
  const refresh = (): void => { void getIsTauri() }
  try { queueMicrotask(refresh) } catch { /* legacy runtime */ }
  setTimeout(refresh, 0)
  setTimeout(refresh, 50)
  setTimeout(refresh, 200)
  setTimeout(refresh, 1000)
}

let _invoke: ((cmd: string, args?: Record<string, unknown>) => Promise<unknown>) | null = null

async function getInvoke() {
  if (!getIsTauri()) return null
  if (_invoke) return _invoke
  const mod = await import('@tauri-apps/api/core')
  _invoke = mod.invoke
  return _invoke
}

/** 浏览器中静默忽略，桌面壳中真发命令 */
export async function invoke<T = unknown>(cmd: string, args?: Record<string, unknown>): Promise<T | null> {
  const fn = await getInvoke()
  if (!fn) return null
  try {
    return (await fn(cmd, args)) as T
  } catch (err) {
    // console.warn 区分真实 RPC 失败与"浏览器 noop 降级"（后者在 getInvoke 返回 null 时已早返回，
    // 不会走到这里）。保留 null 返回值签名：调用方（App/websocket/dockviewPanels/LoginPage 等）
    // 大多按 null=noop 处理，这里只把真实失败可见化，便于 dev 期排查 Tauri 命令打不通的根因。
    if (import.meta.env.DEV) console.warn(`[Tauri] invoke("${cmd}") failed`, err)
    return null
  }
}

/**
 * R-P1-1: 桌面端必须成功的命令。
 * - 非 Tauri → throw（调用方应先 getIsTauri 或自行降级）
 * - RPC 失败 → 原样抛出（不吞为 null；Ok(()) 在 JS 侧常为 null/undefined，属成功）
 */
export async function invokeRequired<T = unknown>(
  cmd: string,
  args?: Record<string, unknown>,
): Promise<T> {
  const fn = await getInvoke()
  if (!fn) {
    throw new Error(`[Tauri] invokeRequired("${cmd}") 仅桌面可用`)
  }
  return (await fn(cmd, args)) as T
}

/** 撕出新窗口看某标的；label 必须唯一，已存在则只 focus */
export async function openSymbolWindow(instrumentId: string, name?: string) {
  if (!getIsTauri()) {
    const url = `${location.origin}${location.pathname}?inst=${encodeURIComponent(instrumentId)}&focus=1`
    // noopener+noreferrer：阻断 reverse-tabnabbing，新窗口拿不到 window.opener
    window.open(url, `huaxin-${instrumentId}`, 'width=1100,height=720,noopener,noreferrer')
    return
  }
  try {
    await invoke('open_window', {
      label: `symbol-${instrumentId.replace(/[^a-zA-Z0-9]/g, '-')}`,
      url: `/?inst=${encodeURIComponent(instrumentId)}&focus=1`,
      title: name ? `${instrumentId} · ${name}` : instrumentId,
      width: 1100,
      height: 720,
    })
  } catch {
    if (import.meta.env.DEV) console.error('[Tauri] openSymbolWindow failed')
  }
}

/** 关闭某 label 的窗口 */
export async function closeWindow(label: string) {
  try {
    await invoke('close_window', { label })
  } catch {
    if (import.meta.env.DEV) console.error('[Tauri] closeWindow failed')
  }
}

/** 列出当前所有窗口 label（main + symbol-* …） */
export async function listWindows(): Promise<string[]> {
  const r = await invoke<string[]>('list_windows')
  return r ?? []
}

export interface WindowState {
  label: string
  x: number | null
  y: number | null
  width: number | null
  height: number | null
  url: string | null
}

/** 获取所有当前打开的 Tauri 窗口状态（位置 + 尺寸 + URL）。浏览器模式返回空数组。 */
export async function getWindowStates(): Promise<WindowState[]> {
  if (!getIsTauri()) return []
  const r = await invoke<WindowState[]>('get_window_state')
  return r ?? []
}


/** 推送托盘 tooltip / title 文本（PnL / 连接状态等）。每秒一次足够。 */
export async function setTrayStatus(text: string): Promise<void> {
  await invoke('set_tray_status', { text })
}

export interface TunnelConfig {
  user_host: string
  local_port: number
  remote_port: number
  remote_host?: string
  extra_args?: string[]
}

export async function startSshTunnel(config: TunnelConfig): Promise<{ running: boolean; pid?: number } | null> {
  return await invoke('start_ssh_tunnel', { config })
}

export async function stopSshTunnel(): Promise<void> {
  await invoke('stop_ssh_tunnel')
}

export async function tunnelStatus(): Promise<{ running: boolean; config: TunnelConfig | null } | null> {
  return await invoke('tunnel_status')
}

/** 监听 tray "紧急停止" 菜单事件（在 App 入口订阅一次）。 */
export async function onTrayEmergencyStop(handler: () => void): Promise<() => void> {
  if (!getIsTauri()) return () => {}
  const { listen } = await import('@tauri-apps/api/event')
  const unlisten = await listen('tray-emergency-stop', handler)
  return unlisten
}

// ============================================================
// 自绘标题栏的窗口控制（decorations: false 之后由 TopTabBar 调用）
// ============================================================

async function getCurrentWebviewWindow() {
  if (!getIsTauri()) return null
  try {
    const mod = await import('@tauri-apps/api/window')
    return mod.getCurrentWindow()
  } catch {
    if (import.meta.env.DEV) console.error('[Tauri] getCurrentWindow failed')
    return null
  }
}

/** 当前窗口 label（main / backtest-window / symbol-* …）；浏览器降级 null */
export async function getCurrentWindowLabel(): Promise<string | null> {
  const win = await getCurrentWebviewWindow()
  if (!win) return null
  try {
    return win.label
  } catch {
    return null
  }
}

/** 最小化当前窗口 */
export async function minimizeWindow(): Promise<void> {
  const win = await getCurrentWebviewWindow()
  if (!win) return
  try { await win.minimize() } catch (e) { if (import.meta.env.DEV) console.warn('[Tauri] minimize failed', e) }
}

/** 切换最大化 / 还原 */
export async function toggleMaximizeWindow(): Promise<void> {
  const win = await getCurrentWebviewWindow()
  if (!win) return
  try { await win.toggleMaximize() } catch (e) { if (import.meta.env.DEV) console.warn('[Tauri] maximize failed', e) }
}

/** 关闭主窗口（main 窗的关闭由 Rust 端拦截为隐藏到托盘）。 */
export async function closeMainWindow(): Promise<void> {
  const win = await getCurrentWebviewWindow()
  if (!win) return
  try { await win.close() } catch (e) { if (import.meta.env.DEV) console.warn('[Tauri] close failed', e) }
}

/** 当前窗口是否处于最大化状态（用于切换按钮图标） */
export async function isWindowMaximized(): Promise<boolean> {
  const win = await getCurrentWebviewWindow()
  if (!win) return false
  try { return await win.isMaximized() } catch { return false }
}

// P2-2 修复 (2026-07-22): 统一窗口拖动入口, 替代 TopTabBar 直接 import @tauri-apps/api/window.
// 浏览器中 getCurrentWebviewWindow 返回 null, 静默降级, 不破坏统一桥设计.
/** 开始拖动当前窗口（自绘标题栏 data-tauri-drag-region 的 programmatic 入口） */
export async function startDraggingWindow(): Promise<void> {
  const win = await getCurrentWebviewWindow()
  if (!win) return
  try { await win.startDragging() } catch (e) { if (import.meta.env.DEV) console.warn('[Tauri] startDragging failed', e) }
}

// ============================================================
// QMT 探测与后端进程管理 (Tauri v2 invoke)
// ============================================================

/**
 * 调用 Python qmt_finder 模块探测本机 MiniQMT 安装。
 * 返回 QmtDetectionResult JSON。
 */
export async function detectQmt() {
  // 必须走 invokeRequired：普通 invoke 失败会吞成 null，
  // 调用方再读 .installs 会报 Cannot read properties of null。
  return invokeRequired<Record<string, unknown>>('detect_qmt')
}

/**
 * 启动后端服务 (Web Monitor + HFT Engine)。
 * @param symbols 监盘标的列表
 * @param webPort Web Monitor 端口，默认 8765
 * @param account 交易资金账号（XTQUANT_ACCOUNT_ID，可选；不填保持 dry-run 跳过交易登录）
 * @param force 是否强制重启（true=先停后起，用于 SetupView 配置变更后的手动重启；
 *              false=幂等，端口已被后端占用时直接复用，用于启动时自动拉起）
 */
export async function startBackend(
  symbols?: string[],
  webPort?: number,
  account?: string,
  force = false,
): Promise<Record<string, unknown> | null> {
  if (!getIsTauri()) return null
  const args: Record<string, unknown> = {
    symbols: symbols ?? ['600000.SH'],
    webPort: webPort ?? 8765,
    force,
  }
  if (account && account.trim()) {
    args.account = account.trim()
  }
  // 必须走 invokeRequired：普通 invoke 吞掉 Rust Err 返回 null，
  // 设置页会假成功、登录页只能看到笼统「网络错误」。
  return invokeRequired('start_backend', args)
}

/** 停止后端服务。 */
export async function stopBackend() {
  return invoke('stop_backend')
}
