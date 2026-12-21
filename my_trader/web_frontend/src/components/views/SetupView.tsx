/**
 * 首次运行配置向导 / 系统设置页面。
 *
 * 在 Tauri 桌面壳中：探测 QMT 安装、配置账户、启动/停止后端服务。
 * 在普通浏览器中：降级为 Web Monitor 连接状态面板。
 */

import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import {
  Activity,
  AlertTriangle,
  ArrowRight,
  CheckCircle2,
  Loader2,
  Play,
  Power,
  RefreshCw,
  Search,
  Server,
  Settings,
  XCircle,
} from 'lucide-react'
import { toast } from 'sonner'
import { cn } from '@/lib/utils'
import { detectQmt, startBackend, stopBackend, getIsTauri } from '@/lib/tauri'
import { safeSetLs, safeGetLs } from '@/lib/safeLs'
import { apiUrl, authHeaders } from '@/lib/auth'
import { Button } from '@/components/ui/button'
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card'
import { Badge } from '@/components/ui/badge'
import { ScrollArea } from '@/components/ui/scroll-area'
import { previewMonitorSymbols, DEFAULT_MONITOR_SYMBOL } from '@/lib/monitorSymbols'
import { useAppStore } from '@/stores/app'
// R11-C-9（2026-09-24 裁决）：向导完成页补「30 分钟上手」三选一引导 —— 三选一各自
// 复用既有 API 真跑通（paper 演示单 / 示例池 / 行情心跳），成功/失败都可见。
import { OnboardingGuide } from '@/components/views/OnboardingGuide'

interface QmtInstall {
  root_dir: string
  userdata_dir: string
  datadir: string
  source: string
}

interface QmtDetectionResult {
  installs: QmtInstall[]
  env: Record<string, string> | null
  text: string
}

function parseDetectResult(raw: unknown): QmtDetectionResult {
  if (raw == null || typeof raw !== 'object') {
    throw new Error('探测未返回结果（桌面命令失败或被忽略）')
  }
  const obj = raw as Record<string, unknown>
  if (!Array.isArray(obj.installs)) {
    throw new Error('探测结果缺少 installs 列表')
  }
  return {
    installs: obj.installs as QmtInstall[],
    env: (obj.env as Record<string, string> | null) ?? null,
    text: typeof obj.text === 'string' ? obj.text : '',
  }
}

type BackendStatus = 'idle' | 'detecting' | 'detected' | 'starting' | 'running' | 'stopping' | 'error'

const SOURCE_LABELS: Record<string, string> = {
  registry: '注册表',
  disk_scan: '磁盘扫描',
  process: '运行进程',
  xtquant_pkg: 'xtquant 包推断',
}

export function SetupView() {
  const isTauri = getIsTauri()
  const engineOnline = useAppStore((s) => s.connected)
  const isFirstLaunch = isTauri && !safeGetLs('hx-setup-completed')

  const [status, setStatus] = useState<BackendStatus>('idle')
  const [detectResult, setDetectResult] = useState<QmtDetectionResult | null>(null)
  const [selectedInstall, setSelectedInstall] = useState<number>(0)
  const [backendPort, setBackendPort] = useState(8765)
  const [symbols, setSymbols] = useState('600000.SH')
  const [account, setAccount] = useState('')
  const [backendRunning, setBackendRunning] = useState(false)
  // R10-D-6（批次 7）：真实资金风险揭示同意 —— 勾选是完成向导的前置条件；同意动作与
  // 协议版本留痕到后端（append-only），失败只提示不阻断（防接口抖动把客户锁在向导里）。
  const [riskAck, setRiskAck] = useState(false)
  const [consentWarn, setConsentWarn] = useState<string | null>(null)
  const [detectError, setDetectError] = useState<string | null>(null)
  const [backendLogs, setBackendLogs] = useState<string[]>([])
  const autoDetected = useRef(false)

  // P3 可观测性（2026-09-30）：监盘标的是自由文本，后端（run_xtquant_launcher
  // `_sanitize_symbols`）会剔除一切以 `-` 开头的片段防 CLI 注入 —— 修前该剔除
  // 只在后端日志面板留 warning，客户在向导上看不到自己填的标的被丢了。
  // 这里实时回显「会被剔除的片段」+「实际会启动的标的」；提交内容与后端闸都不变。
  const symbolPreview = useMemo(() => previewMonitorSymbols(symbols), [symbols])

  // 监听来自 Tauri Rust 后端的后端状态事件
  useEffect(() => {
    if (!isTauri) return

    const unlistenFns: Array<() => void> = []

    const events = [
      { name: 'backend-started', handler: () => setBackendRunning(true) },
      { name: 'backend-exit', handler: () => setBackendRunning(false) },
      {
        name: 'backend-start-failed',
        handler: (e: unknown) => {
          setBackendRunning(false)
          setStatus('error')
          const err = e as { error: string }
          toast.error(`后端启动失败: ${err?.error ?? '未知错误'}`)
        },
      },
      {
        name: 'backend-log',
        handler: (e: unknown) => {
          setBackendLogs((prev) => [...prev.slice(-200), e as string])
        },
      },
    ]

    // Tauri listen API
    Promise.all(
      events.map(({ name, handler }) =>
        // @ts-expect-error __TAURI__ is injected by Tauri runtime
        window.__TAURI__?.event
          ?.listen(name, (event: { payload: unknown }) => handler(event.payload))
          .then((fn: () => void) => unlistenFns.push(fn))
          .catch(() => {}),
      ),
    )

    return () => unlistenFns.forEach((fn) => fn())
  }, [isTauri])

  // 探测 QMT
  const handleDetect = useCallback(async () => {
    if (!isTauri) {
      setDetectError('QMT 探测仅支持 Tauri 桌面版')
      return
    }
    setStatus('detecting')
    setDetectError(null)
    try {
      const parsed = parseDetectResult(await detectQmt())
      setDetectResult(parsed)
      if (parsed.installs.length > 0) {
        setStatus('detected')
        toast.success(`检测到 ${parsed.installs.length} 个 MiniQMT 安装`)
      } else {
        setStatus('idle')
        toast.warning('未检测到 MiniQMT 安装')
      }
    } catch (e) {
      setStatus('error')
      const msg = e instanceof Error ? e.message : String(e)
      setDetectError(msg)
      toast.error(`QMT 探测失败: ${msg}`)
    }
  }, [isTauri])

  // 启动后端
  const handleStart = useCallback(async () => {
    // XTFE-009 (2026-08-17): force:true 会先杀再起 —— 引擎在线时点启动等于强杀现有
    // 后端会话 (真实资金风险), 必须拦截; 仅在确认无运行后端时才允许带 force 启动
    if (engineOnline) {
      toast.warning('检测到后端已在运行（可能由本会话之外启动）。请先停止后再修改配置重启')
      return
    }
    setStatus('starting')
    setBackendLogs([])
    try {
      // P3：被剔除的片段在向导上直接提示（不再只落后端日志面板）。提交内容照旧 ——
      // 后端 `_sanitize_symbols` 仍是唯一执行权威。
      if (symbolPreview.dropped.length > 0) {
        toast.warning(
          `已剔除疑似命令行开关的监盘标的：${symbolPreview.dropped.join('、')}（不会作为标的启动）`,
        )
      }
      const syms = symbols
        .split(/[,;\s]+/)
        .map((s) => s.trim())
        .filter(Boolean)
      await startBackend(
        syms.length > 0 ? syms : [DEFAULT_MONITOR_SYMBOL],
        backendPort,
        account.trim() || undefined,
        true,
      )
      setStatus('running')
      const effective =
        symbolPreview.accepted.length > 0 ? symbolPreview.accepted : [DEFAULT_MONITOR_SYMBOL]
      // 措辞与预览同口径：这是**前端预览**值，不是引擎实际订阅集合
      // （引擎侧还有 resolve_launch_plan 的默认回落 / --safe 强制默认等）。
      toast.success(
        `后端已启动，Web 端口: ${backendPort}，预计监盘标的: ${effective.join(', ')}（实际以后端为准）`,
      )
    } catch (e) {
      setStatus('error')
      const msg = e instanceof Error ? e.message : String(e)
      toast.error(`启动失败: ${msg}`)
    }
  }, [symbols, symbolPreview, backendPort, account, engineOnline])

  // 停止后端
  const handleStop = useCallback(async () => {
    setStatus('stopping')
    try {
      await stopBackend()
      setBackendRunning(false)
      setStatus('detected')
      toast.success('后端已停止')
    } catch (e) {
      // XTFE-008 (2026-08-17): 恢复状态 —— 旧实现失败后卡 'stopping', 停止按钮永久禁用
      setStatus('running')
      const msg = e instanceof Error ? e.message : String(e)
      toast.error(`停止失败: ${msg}`)
    }
  }, [])

  // R10-D-9：首启状态以**用户目录文件**为准（localStorage 只是快路径）——
  // 清缓存/换 WebView2 profile 后不再反复把客户拉回向导。
  useEffect(() => {
    if (!isTauri) return
    if (safeGetLs('hx-setup-completed')) return
    let cancelled = false
    const checkServerState = async () => {
      try {
        const resp = await fetch(apiUrl('/api/setup/state'), { headers: await authHeaders() })
        if (!resp.ok) return
        const data = await resp.json()
        if (!cancelled && data?.completed) safeSetLs('hx-setup-completed', '1')
      } catch {
        /* 后端未起时保持首启流程 */
      }
    }
    void checkServerState()
    return () => {
      cancelled = true
    }
  }, [isTauri])

  // 首次启动: 自动探测 QMT
  useEffect(() => {
    if (isFirstLaunch && isTauri && !autoDetected.current) {
      autoDetected.current = true
      // 延迟触发以确保 Tauri 事件监听已就绪
      const timer = setTimeout(() => {
        handleDetect()
      }, 500)
      return () => clearTimeout(timer)
    }
  }, [isFirstLaunch, isTauri, handleDetect])

  // 进入交易终端：**只有**留痕成功、或客户显式选择「仍要进入」时才落完成标记。
  const enterTerminal = useCallback(() => {
    safeSetLs('hx-setup-completed', '1')
    window.dispatchEvent(new CustomEvent('hx:navigate', { detail: { view: 'workspace' } }))
  }, [])

  // 标记设置完成（R10-D-6 同意留痕 + R10-D-9 首启状态落用户目录）
  //
  // 2026-09-23 24h 审计修复：修前是「先写本地完成标记 → 再 await 上报（best-effort）
  // → 无论成败都 toast.success + 导航」。而本视图随导航**立即卸载**，于是：
  //   ① 失败警告渲染在一个正在卸载的视图里，客户实际看不见；
  //   ② 本地完成标记已写 ⇒ 第 213 行的服务端状态回补（R10-D-9 的恢复通道）永不执行；
  //   ③ 无任何重试 ⇒ 真实资金风险揭示的**取证留痕**与首启上报永久缺失。
  // 即「失败只提示不阻断」这句设计意图完全落空（失败既没提示到人，也没留痕）。
  // 修后：留痕未成功则**不落完成标记、不导航**，就地给出可重试的可见警告；客户仍可
  // 显式点「仍要进入终端」继续 —— 仍然不阻断，但不再静默。
  const completeSetup = useCallback(async () => {
    if (!riskAck) {
      toast.error('请先阅读并勾选风险揭示，再进入交易终端')
      return
    }
    setConsentWarn(null)
    let pendingReason = ''
    // 留痕是否**已写入**：文案必须按阶段分支，否则「首启上报失败」被误述成「留痕缺失」
    let consentRecorded = false
    try {
      const headers = await authHeaders(true)
      const consent = await fetch(apiUrl('/api/consent'), {
        method: 'POST',
        headers,
        body: JSON.stringify({ kind: 'risk_disclosure', text_version: '2026-09-22' }),
      })
      consentRecorded = consent.ok
      if (!consent.ok) {
        // 409 = 资产不可读（fail-closed 拒写）：把后端 detail 透出来，客户与支持都少猜一轮
        let detail = ''
        try {
          const body = await consent.json()
          if (body && typeof body.detail === 'string') detail = `：${body.detail}`
        } catch {
          /* 响应体不是 JSON：状态码本身已足够 */
        }
        pendingReason = `风险揭示同意留痕失败（HTTP ${consent.status}${detail}）`
      } else {
        const setupState = await fetch(apiUrl('/api/setup/complete'), {
          method: 'POST',
          headers,
          body: JSON.stringify({
            steps_done: ['detect', 'port', 'login'],
            miniqmt_detected: detectResult ? detectResult.installs.length > 0 : null,
          }),
        })
        if (!setupState.ok) pendingReason = `首启状态上报失败（HTTP ${setupState.status}）`
      }
    } catch (e) {
      pendingReason = e instanceof Error ? `留痕上报失败：${e.message}` : '留痕上报失败'
    }
    if (pendingReason) {
      // 文案必须与行为**逐阶段**一致（两轮独立盲审各抓到一处失实，都不是文案风格问题）：
      //   · round-1 曾写「下次启动仍会自动补报」—— 错：修后**不会**自动重投 consent，
      //     不落完成标记只是让服务端状态回补通道（挂载时读 /api/setup/state）保持打开，
      //     而它只做 local←server 的单向补写；
      //   · round-2 曾在「留痕已成功、仅首启上报失败」时也写「留痕未成功/留痕缺失」
      //     —— 错：那种情况台账**已经写入**，说缺失既不实又不可证伪。
      setConsentWarn(
        consentRecorded
          ? `${pendingReason}。风险揭示留痕**已写入**，只是未标记设置完成 —— 请点「重试」` +
              '补报首启状态；若选择「仍要进入终端」，请把该提示告知支持。'
          : `${pendingReason}。留痕未成功，因此不会标记设置完成 —— 请点「重试」重新上报；` +
              '若选择「仍要进入终端」，这次留痕即为缺失，请把该提示告知支持。',
      )
      toast.error(pendingReason)
      return
    }
    enterTerminal()
    toast.success('设置完成！正在进入交易终端...')
  }, [riskAck, detectResult, enterTerminal])
  useEffect(() => {
    if (isTauri) return
    // 在浏览器中通过 API 检查
    const check = async () => {
      try {
        // P3 修复：走当前源 apiUrl('/api/health') —— 修复前硬编码 http://127.0.0.1:8765，
        // https 页面 mixed-content 被拒、远程访问无效
        const resp = await fetch(apiUrl('/api/health'))
        if (resp.ok) {
          const data = await resp.json()
          setBackendRunning(data?.engine?.online === true || data?.status === 'ok')
        }
      } catch {
        setBackendRunning(false)
      }
    }
    check()
    const interval = setInterval(check, 5000)
    return () => clearInterval(interval)
  }, [isTauri, backendPort])

  return (
    <div className="flex h-full flex-col bg-background">
      {/* 顶栏 */}
      <div className="flex items-center gap-2 border-b bg-card px-3 py-1.5">
        <Settings className="h-4 w-4 text-muted-foreground" />
        <span className="text-[13px] font-medium">系统设置 &middot; QMT 通道配置</span>
        <div className="flex-1" />
        <Badge
          variant="outline"
          className={cn(
            'text-[10px]',
            isTauri ? 'border-blue-600/20 text-blue-600' : 'border-amber-600/20 text-amber-600',
          )}
        >
          {isTauri ? 'Tauri 桌面' : '浏览器'}
        </Badge>
      </div>

      <ScrollArea className="flex-1">
        <div className="space-y-4 p-4">
          {/* 首次启动欢迎横幅 */}
          {isFirstLaunch && (
            <Card className="border-blue-500/30 bg-gradient-to-r from-blue-50 to-indigo-50">
              <CardContent className="py-4">
                <div className="flex items-start gap-3">
                  <div className="flex h-10 w-10 shrink-0 items-center justify-center rounded-full bg-blue-100">
                    <Settings className="h-5 w-5 text-blue-600" />
                  </div>
                  <div className="space-y-1">
                    <h2 className="text-sm font-semibold text-blue-900">欢迎使用极智AI量化交易终端</h2>
                    <p className="text-[12px] text-blue-700">
                      首次使用需要完成以下步骤：
                    </p>
                    <ol className="list-decimal pl-4 text-[11px] text-blue-600 space-y-0.5">
                      <li>自动探测本机迅投 MiniQMT 安装位置</li>
                      <li>配置 Web 端口和监盘标的</li>
                      <li>启动后端服务 (Web Monitor + HFT Engine)</li>
                      {isTauri && <li>进入交易终端，开始量化交易</li>}
                    </ol>
                  </div>
                </div>
              </CardContent>
            </Card>
          )}

          {/* 后端状态卡片 */}
          <Card>
            <CardHeader className="pb-2">
              <CardTitle className="flex items-center gap-2 text-sm">
                <Server className="h-4 w-4" />
                后端服务
              </CardTitle>
              <CardDescription className="text-[11px]">
                Web Monitor + HFT Engine 运行状态
              </CardDescription>
            </CardHeader>
            <CardContent>
              <div className="flex items-center gap-2">
                {backendRunning || engineOnline ? (
                  <>
                    <Activity className="h-4 w-4 animate-pulse text-green-500" />
                    <span className="text-[13px] font-medium text-green-600">运行中</span>
                  </>
                ) : (
                  <>
                    <XCircle className="h-4 w-4 text-muted-foreground" />
                    <span className="text-[13px] text-muted-foreground">未启动</span>
                  </>
                )}
                {engineOnline && (
                  <Badge variant="outline" className="ml-2 text-[10px] border-green-600/20 text-green-600">
                    Engine 在线
                  </Badge>
                )}
              </div>
            </CardContent>
          </Card>

          {/* QMT 探测卡片 */}
          <Card>
            <CardHeader className="pb-2">
              <CardTitle className="flex items-center gap-2 text-sm">
                <Search className="h-4 w-4" />
                MiniQMT 安装探测
              </CardTitle>
              <CardDescription className="text-[11px]">
                自动扫描本机迅投极速策略交易系统安装位置
              </CardDescription>
            </CardHeader>
            <CardContent className="space-y-3">
              <div className="flex gap-2">
                <Button
                  size="sm"
                  variant="outline"
                  onClick={handleDetect}
                  disabled={status === 'detecting' || !isTauri}
                  className="text-[12px] h-7"
                >
                  {status === 'detecting' ? (
                    <Loader2 className="mr-1 h-3 w-3 animate-spin" />
                  ) : (
                    <Search className="mr-1 h-3 w-3" />
                  )}
                  探测 QMT 安装
                </Button>
                {!isTauri && (
                  <span className="text-[10px] text-muted-foreground self-center">
                    (仅桌面版支持)
                  </span>
                )}
              </div>

              {detectError && (
                <div className="flex items-start gap-2 rounded border border-red-600/20 bg-red-50 px-2 py-1.5 text-[11px] text-red-700">
                  <AlertTriangle className="mt-0.5 h-3 w-3 shrink-0" />
                  {detectError}
                </div>
              )}

              {detectResult && detectResult.installs.length > 0 && (
                <div className="space-y-2">
                  <p className="text-[12px] font-medium">
                    检测到 {detectResult.installs.length} 个安装:
                  </p>
                  {/* XTFE-007 (2026-08-17): 多安装选择此前是死状态 —— start_backend 未接收
                      安装参数, qmt_finder 只会启用主安装。如实禁用非首个选项, 不再留无声无效选择 */}
                  {detectResult.installs.length > 1 && (
                    <div className="rounded border border-blue-600/20 bg-blue-50 px-2 py-1.5 text-[10px] text-blue-700">
                      检测到多个 MiniQMT 安装：当前版本仅支持使用第一个安装（主安装）。选择其它安装暂不生效，已禁用。
                    </div>
                  )}
                  {detectResult.installs.map((inst, i) => (
                    <div
                      key={inst.root_dir}
                      className={cn(
                        i === 0 ? 'cursor-pointer' : 'cursor-not-allowed opacity-60',
                        'rounded border px-3 py-2 transition-colors',
                        selectedInstall === i
                          ? 'border-blue-500 bg-blue-50'
                          : 'border-border hover:bg-accent',
                      )}
                      onClick={() => {
                        if (i === 0) setSelectedInstall(i)
                      }}
                    >
                      <div className="flex items-center gap-1.5">
                        {selectedInstall === i && (
                          <CheckCircle2 className="h-3.5 w-3.5 shrink-0 text-blue-500" />
                        )}
                        <span className="text-[12px] font-medium truncate">
                          {inst.root_dir}
                        </span>
                        {i > 0 && (
                          <span className="text-[9px] px-1 rounded bg-muted text-muted-foreground">
                            暂不支持
                          </span>
                        )}
                      </div>
                      <div className="mt-1 space-y-0.5 text-[10px] text-muted-foreground">
                        <div>userdata_mini: {inst.userdata_dir}</div>
                        <div>来源: {SOURCE_LABELS[inst.source] ?? inst.source}</div>
                      </div>
                    </div>
                  ))}
                </div>
              )}

              {detectResult && detectResult.installs.length === 0 && (
                <div className="flex items-start gap-2 rounded border border-amber-600/20 bg-amber-50 px-2 py-1.5 text-[11px] text-amber-700">
                  <AlertTriangle className="mt-0.5 h-3 w-3 shrink-0" />
                  未检测到 MiniQMT 安装。请确保已安装迅投极速策略交易系统，并至少完成一次登录。
                </div>
              )}
            </CardContent>
          </Card>

          {/* 启动配置 */}
          <Card>
            <CardHeader className="pb-2">
              <CardTitle className="flex items-center gap-2 text-sm">
                <Play className="h-4 w-4" />
                启动配置
              </CardTitle>
            </CardHeader>
            <CardContent className="space-y-3">
              <div className="grid grid-cols-2 gap-3">
                <div>
                  <label className="text-[11px] font-medium text-muted-foreground">
                    Web 端口
                  </label>
                  <input
                    type="number"
                    value={backendPort}
                    onChange={(e) => {
                      // P3 修复：清空/非法输入不落 0（Number("")=0 会以端口 0 启动后端）
                      const n = Number(e.target.value)
                      if (Number.isFinite(n) && n >= 1 && n <= 65535) setBackendPort(Math.trunc(n))
                    }}
                    className="mt-1 w-full rounded border px-2 py-1 text-[12px]"
                    min={1024}
                    max={65535}
                  />
                </div>
                <div>
                  <label className="text-[11px] font-medium text-muted-foreground">
                    监盘标的
                  </label>
                  <input
                    type="text"
                    value={symbols}
                    onChange={(e) => setSymbols(e.target.value)}
                    className="mt-1 w-full rounded border px-2 py-1 text-[12px]"
                    placeholder="600000.SH,000001.SZ"
                  />
                  {/* P3 可观测性（2026-09-30）：被后端剔除的片段必须在向导上可见 ——
                      修前只在后端日志面板留 warning，客户看不到自己填的标的被丢了。
                      提交内容不变，后端 `_sanitize_symbols` 仍是唯一执行权威。 */}
                  {symbolPreview.dropped.length > 0 && (
                    <div
                      className="mt-1 space-y-0.5 rounded border border-amber-600/20 bg-amber-50 px-2 py-1 text-[10px] text-amber-700"
                      data-testid="monitor-symbols-dropped"
                      role="alert"
                    >
                      <div>
                        已剔除疑似命令行开关的片段：
                        {symbolPreview.dropped.map((s) => (
                          <code key={s} className="mx-0.5 rounded bg-amber-100 px-1">
                            {s}
                          </code>
                        ))}
                        （不会作为监盘标的启动）
                      </div>
                      <div>
                        预计启动的监盘标的（实际以后端为准）：
                        {(symbolPreview.accepted.length > 0
                          ? symbolPreview.accepted
                          : [DEFAULT_MONITOR_SYMBOL]
                        ).join(', ')}
                      </div>
                    </div>
                  )}
                </div>
              </div>
              <div>
                <label className="text-[11px] font-medium text-muted-foreground">
                  交易账号（可选）
                </label>
                <input
                  type="text"
                  value={account}
                  onChange={(e) => setAccount(e.target.value)}
                  className="mt-1 w-full rounded border px-2 py-1 text-[12px]"
                  placeholder="资金账号 (XTQUANT_ACCOUNT_ID)"
                />
                <p className="mt-1 text-[10px] text-muted-foreground">
                  不填写时使用自动探测到的账号；未探测到则跳过交易登录（dry-run，行情与监控正常）。
                </p>
              </div>

              <div className="flex gap-2">
                {!backendRunning && !engineOnline ? (
                  <Button
                    size="sm"
                    onClick={handleStart}
                    disabled={status === 'starting' || status === 'stopping'}
                    className="text-[12px] h-7 bg-green-600 hover:bg-green-700"
                  >
                    {status === 'starting' ? (
                      <Loader2 className="mr-1 h-3 w-3 animate-spin" />
                    ) : (
                      <Play className="mr-1 h-3 w-3" />
                    )}
                    启动后端
                  </Button>
                ) : !backendRunning && engineOnline ? (
                  // XTFE-009: 前端探测到引擎在线但未收到 backend-started 事件 (后端由
                  // 本会话之外启动) —— 禁用启动按钮并说明, 避免 force 重启强杀现有会话
                  <span className="text-[11px] text-muted-foreground self-center">
                    检测到后端已在运行（本会话之外启动）。如需修改端口/标的，请先到任务管理器停止现有后端进程。
                  </span>
                ) : (
                  <Button
                    size="sm"
                    variant="destructive"
                    onClick={handleStop}
                    disabled={status === 'stopping'}
                    className="text-[12px] h-7"
                  >
                    {status === 'stopping' ? (
                      <Loader2 className="mr-1 h-3 w-3 animate-spin" />
                    ) : (
                      <Power className="mr-1 h-3 w-3" />
                    )}
                    停止后端
                  </Button>
                )}
              </div>

              {backendRunning && (
                <div className="space-y-2">
                  <div className="rounded border border-green-600/20 bg-green-50 px-2 py-1 text-[11px] text-green-700">
                    <CheckCircle2 className="mr-1 inline h-3 w-3" />
                    后端运行中 —{' '}
                    <a
                      href={`http://127.0.0.1:${backendPort}`}
                      target="_blank"
                      rel="noopener noreferrer"
                      className="underline"
                    >
                      打开前端页面
                    </a>
                  </div>
                  {isFirstLaunch && (
                    <>
                      <label className="mb-3 flex items-start gap-2 text-xs text-muted-foreground">
                        <input
                          type="checkbox"
                          className="mt-0.5"
                          checked={riskAck}
                          onChange={(e) => setRiskAck(e.target.checked)}
                          data-testid="risk-ack"
                        />
                        <span>
                          我已阅读并理解真实资金交易风险揭示：本终端按我的配置自动下单，
                          行情中断、机器休眠、条件单行情盲区等情况下可能造成损失，需自行承担。
                        </span>
                      </label>
                      {consentWarn && (
                        <div className="mb-2 space-y-1" data-testid="consent-warn">
                          <p className="text-xs text-amber-600">{consentWarn}</p>
                          <div className="flex gap-3">
                            <button
                              type="button"
                              className="text-xs text-blue-600 underline"
                              data-testid="consent-retry"
                              onClick={() => void completeSetup()}
                            >
                              重试留痕上报
                            </button>
                            <button
                              type="button"
                              className="text-xs text-muted-foreground underline"
                              data-testid="consent-override"
                              onClick={() => {
                                enterTerminal()
                                toast.warning('已在留痕缺失的情况下进入终端（请把该提示告知支持）')
                              }}
                            >
                              仍要进入终端（留痕缺失）
                            </button>
                          </div>
                        </div>
                      )}
                      <Button
                        size="sm"
                        onClick={() => void completeSetup()}
                        disabled={!riskAck}
                        className="w-full text-[12px] h-8 bg-blue-600 hover:bg-blue-700"
                      >
                        <ArrowRight className="mr-1.5 h-3.5 w-3.5" />
                        完成设置，进入交易终端
                      </Button>
                    </>
                  )}
                </div>
              )}
            </CardContent>
          </Card>

          {/* R11-C-9：向导完成页「30 分钟上手」三选一引导（仅首启、后端已就绪时出现）。 */}
          {isFirstLaunch && (backendRunning || engineOnline) && <OnboardingGuide />}

          {/* 后端日志 */}
          {backendLogs.length > 0 && (
            <Card>
              <CardHeader className="pb-2">
                <CardTitle className="flex items-center gap-2 text-sm">
                  <RefreshCw className="h-4 w-4" />
                  后端日志
                </CardTitle>
              </CardHeader>
              <CardContent>
                <pre className="max-h-60 overflow-auto rounded bg-muted p-2 text-[10px] leading-relaxed whitespace-pre-wrap">
                  {backendLogs.join('')}
                </pre>
              </CardContent>
            </Card>
          )}
        </div>
      </ScrollArea>
    </div>
  )
}
