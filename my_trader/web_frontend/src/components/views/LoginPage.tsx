import { useEffect, useState, useRef } from 'react'
import { Eye, EyeOff } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'
import { isValidJwtFormat } from '@/lib/jwt'
import { apiUrl } from '@/lib/auth'
import { firstRunHintCopy } from '@/lib/firstRunHint'
import { LOGIN_NETWORK_ERROR, recoverFromLoginNetworkError } from '@/lib/loginBackendRecovery'
import { loadRememberedCredentials, saveRememberedCredentials, clearRememberedCredentials } from '@/lib/rememberLogin'
import { saveKeyringSecret } from '@/lib/secureStore'
import { getIsTauri } from '@/lib/tauri'
import { devNoop } from '@/lib/utils'
import { wsManager } from '@/stores/websocket'
import { WindowChrome } from '@/components/layouts/WindowChrome'

interface LoginResponse {
  access_token: string
  token_type: string
  expires_in: number
  // audit v11 P1 (b24dabd4a): 服务端可选返回的绝对过期时间戳(ms)，优先于客户端
  // Date.now()+expires_in 计算，规避客户端时钟偏差。字段缺失时回退到相对计算。
  expires_at?: number
  role: string
  // P1-27：首登必须改密（true 时先展示强制改密页，改密成功后才进主界面）。
  must_change_password?: boolean
}

interface Props {
  onLoginSuccess: (role: string) => void
}

// 首启登录信息落点权威 = `my_trader_pkg/_terminal_bootstrap.py::_write_first_run_hint` /
// `_load_or_create_web_credentials`：桌面版登录密码**随安装包预设**（2026-10-01 裁决：
// 出包脚本生成、交付方转发给客户）。配置根**不是写死的用户目录**：安装切换会经
// `MT_TASK_STATE_ROOT` 改道（2026-12-02 1.0.76 现场本机即改道），故本页不猜目录，
// 只给「真实路径由启动日志/首启登录信息.txt 打印」与两种机器状态的恢复分支。
const FIRST_RUN_HINT = firstRunHintCopy()

// 任务 #14：「记住用户名和密码」。勾选并登录成功后以混淆格式落盘，下次打开
// 登录页自动填充；默认不勾选（最小惊讶原则）。每次挂载读一次（登出后
// 重新进入登录页也能拿到最新凭证），故用 useState 惰性初始化而非模块层常量。
// D-001 (2026-08-16): 浏览器版禁用「记住密码」——混淆密钥内嵌前端代码，任何 XSS
// 都能离线还原明文密码（比 60 分钟 TTL 的 token 更长期），与 M13 的威胁模型矛盾。
// 仅 Tauri 桌面版保留（webview 无跨域 XSS 路径 + 严格 CSP）。
export function LoginPage({ onLoginSuccess }: Props) {
  // D-001 (master, 2026-08-16): 浏览器版禁用记住密码(混淆密钥可被 XSS 离线还原),
  // 仅 Tauri 桌面版保留. X-012: 凭证读取改为异步(Keychain), 故不再同步惰性初始化.
  const canRemember = getIsTauri()
  const [username, setUsername] = useState(() => localStorage.getItem('hx_username') ?? '')
  const [password, setPassword] = useState('')
  const [rememberMe, setRememberMe] = useState(false)
  // 2026-12-02：密码是否由「记住密码」自动回填。每次出包都会生成**新的随机预设密码**，
  // 自动回填的旧密码必然 401；此时要显式提示版本预设已更换，并清掉本机存的旧凭证，
  // 否则客户会反复试错直到账号被锁（现场已发生）。
  const rememberedPrefillRef = useRef(false)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [showPassword, setShowPassword] = useState(false)
  // 后端自动拉起恢复链（2026-08-28）：登录页在鉴权门控下渲染，用户到不了
  // 设置页 —— 恢复期间的后端日志尾部直接内嵌在登录页展示，失败后登录按钮
  // 变「重试登录」（重新提交即重走「拉起后端 → 等就绪 → 自动登录」全链路）。
  const [backendLogTail, setBackendLogTail] = useState<string[]>([])
  const [showBackendRetry, setShowBackendRetry] = useState(false)
  // P1-27：首登强制改密（强制页内完成旧密码校验 + 新密码强度 + 确认）。
  const [mustChange, setMustChange] = useState(false)
  const [pendingToken, setPendingToken] = useState('')
  const [pendingRole, setPendingRole] = useState('')
  const [newPassword, setNewPassword] = useState('')
  const [confirmPassword, setConfirmPassword] = useState('')
  const [changeLoading, setChangeLoading] = useState(false)
  const [changeError, setChangeError] = useState<string | null>(null)
  const [changeSuccess, setChangeSuccess] = useState(false)

  // 持续订阅后端日志（与 SetupView 同模式）：订阅必须在恢复动作发生前建立，
  // 否则会漏掉冷启动早期的关键输出（import 崩溃的 traceback 在最前面）。
  useEffect(() => {
    if (!getIsTauri()) return
    const unlistenFns: Array<() => void> = []
    void Promise.all(
      (['backend-log'] as const).map((name) =>
        // @ts-expect-error __TAURI__ is injected by Tauri runtime
        window.__TAURI__?.event
          ?.listen(name, (event: { payload: unknown }) => {
            const line = typeof event.payload === 'string' ? event.payload : ''
            if (!line) return
            setBackendLogTail((prev) => [...prev.slice(-9), line.slice(0, 200)])
          })
          .then((fn: () => void) => unlistenFns.push(fn))
          .catch(() => {}),
      ),
    )
    return () => unlistenFns.forEach((fn) => fn())
  }, [])

  // X-012 (2026-08-16): Tauri 下凭证读取改为异步(Keychain), 挂载后立即填充一次,
  // 用户已输入的值优先(prev 判断), 避免旧值被异步结果覆盖.
  // D-001 + AD-011 (#3484): 浏览器版挂载清历史存量, 但延迟 1s 二次确认 ——
  // getIsTauri() 在 Tauri dev/HMR 期可能瞬时返回 false(lib/tauri 只缓存 true
  // 不缓存 false), 立即清会误删桌面版已存凭证; 稳定期后仍非 Tauri 才清.
  useEffect(() => {
    if (getIsTauri()) {
      let cancelled = false
      void loadRememberedCredentials().then((cred) => {
        if (cancelled || !cred || !cred.username) return
        setUsername((prev) => prev || cred.username)
        if (cred.password) rememberedPrefillRef.current = true
        setPassword((prev) => prev || cred.password)
        setRememberMe(true)
      })
      return () => { cancelled = true }
    }
    const t = setTimeout(() => {
      if (!getIsTauri()) void clearRememberedCredentials()
    }, 1000)
    return () => clearTimeout(t)
  }, [])

  function finishLogin(role: string) {
    onLoginSuccess(role)
    wsManager.forceReconnect()
    // 登录/改密成功后立即加载全量数据（含全市场股票列表），
    // 不依赖 WebSocket auth_success（WS 可能因 cookie 问题连接失败）
    import('@/lib/initialData').then(({ fetchInitialData, resetFetchRetryCount }) => {
      resetFetchRetryCount()
      fetchInitialData()
    }).catch(() => {
      import('sonner').then(({ toast }) => {
        toast.warning('初始化数据加载失败，请刷新重试')
      }).catch(() => { /* sonner 不可用 */ })
    })
  }

  async function handleChangePassword(e: React.FormEvent) {
    e.preventDefault()
    setChangeError(null)
    if (newPassword.length < 12) {
      setChangeError('新密码至少 12 个字符')
      return
    }
    if (newPassword !== confirmPassword) {
      setChangeError('两次输入的新密码不一致')
      return
    }
    setChangeLoading(true)
    try {
      const headers: Record<string, string> = { 'Content-Type': 'application/json' }
      if (pendingToken) headers.Authorization = `Bearer ${pendingToken}`
      const res = await fetch(apiUrl('/api/auth/change-password'), {
        method: 'POST',
        headers,
        credentials: 'include',
        body: JSON.stringify({ old_password: password, new_password: newPassword }),
      })
      if (!res.ok) {
        let detail = '改密失败'
        try {
          const j = await res.json()
          if (typeof j?.detail === 'string') {
            // eslint-disable-next-line no-control-regex
            detail = j.detail.replace(/[\x00-\x1f\x7f]/g, '').slice(0, 200)
          }
        } catch { devNoop('LoginPage:changePasswordParse') }
        setChangeError(detail)
        return
      }
      setChangeSuccess(true)
      setPassword('')
      setNewPassword('')
      setConfirmPassword('')
      finishLogin(pendingRole)
    } catch {
      setChangeError('网络错误，请重试')
    } finally {
      setChangeLoading(false)
    }
  }
  async function handleSubmit(e: React.FormEvent) {
    e.preventDefault()
    if (!username.trim() || !password.trim()) {
      setError('请输入用户名和密码')
      return
    }
    setLoading(true)
    setError(null)

    const postLogin = async (): Promise<'ok' | 'http' | 'network'> => {
      try {
        const res = await fetch(apiUrl('/api/auth/login'), {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ username: username.trim(), password }),
          // 让浏览器接收 Set-Cookie（HttpOnly hx_token），后续请求/WS 自动带 cookie。
          credentials: 'include',
        })
        if (!res.ok) {
          if (res.status === 429) {
            let lockedMsg = '登录尝试过于频繁，请稍后再试'
            try {
              const j = await res.json()
              const d = j?.detail
              const msg = typeof d === 'string' ? d : typeof d?.message === 'string' ? d.message : ''
              if (msg) lockedMsg = msg
            } catch { devNoop('LoginPage:lockoutParse') }
            setError(lockedMsg)
            return 'http'
          }
          let detail = '登录失败'
          try {
            const j = await res.json()
            // 关键：不要在这里手动 HTML 转义 —— React 渲染 {error} 时已经
            // 默认对文本节点做转义。手动 replace 后用户看到的是 `&lt;script&gt;`
            // 这种二次转义结果，UX 很糟。仅做长度限幅 + 控制字符过滤。
            if (typeof j?.detail === 'string') {
              // 故意 match 控制字符以剥离，no-control-regex 误判
              // eslint-disable-next-line no-control-regex
              detail = j.detail.replace(/[\x00-\x1f\x7f]/g, '').slice(0, 200)
            }
          } catch { devNoop('LoginPage:jsonParse') }
          // 2026-12-02 现场：每次出包都会生成**新的随机预设密码**，而「记住密码」会把
          // 上一版的旧密码自动回填，用户看到的就是「密码明明对却进不去」，并反复试错
          // 直到账号被锁。故：本次失败若用的是自动回填的旧凭证 ⇒ 明示版本预设已更换，
          // 并清掉本机保存的旧密码（下次不再回填）。
          if (rememberedPrefillRef.current) {
            detail =
              '本机保存的旧密码已失效：每版安装包都会重新生成预设密码，请用随包《登录凭证.txt》里的这组密码。' +
              '（已清除本机记住的旧密码，请手动输入新版密码）'
            rememberedPrefillRef.current = false
            setRememberMe(false)
            void clearRememberedCredentials()
          }
          setError(detail)
          return 'http'
        }
        const data: LoginResponse = await res.json()
        if (!data.access_token) {
          setError('登录响应异常，缺少令牌')
          return 'http'
        }
        if (!isValidJwtFormat(data.access_token)) {
          setError('登录响应异常，令牌格式无效')
          return 'http'
        }
        // 安全（M13）：浏览器版 JWT 不写入 localStorage——XSS 可读，改用 HttpOnly cookie。
        // M16 (2026-05-16)：Tauri 桌面端例外。webview 源 (tauri://localhost / dev
        // 的 localhost:1420) 与 API 目标 127.0.0.1:8765 是 cross-site，浏览器按
        // SameSite=Strict 规则直接拒收 Set-Cookie，导致登录后所有 fetch 401 → 登出
        // → 死循环。Tauri 下回退到 localStorage + Authorization Bearer 头；Tauri
        // webview 没有跨域 XSS 路径，CSP 也已严格限制，XSS 风险面远小于浏览器。
        try { localStorage.setItem('hx_role', data.role) } catch { /* privacy mode */ }
        try { localStorage.setItem('hx_username', username.trim()) } catch { /* privacy mode */ }
        try {
          if (data.expires_in) {
            // audit v11 P1: 使用服务端返回的 expires_at (绝对时间戳) 替代客户端 Date.now()
            // 避免客户端时钟偏差导致 token 过早/过晚过期
            const expiresAt = data.expires_at ?? Date.now() + data.expires_in * 1000
            localStorage.setItem('hx_expires_at', String(expiresAt))
          }
        } catch { /* privacy mode */ }
        try { localStorage.removeItem('hx_expires_in') } catch { /* privacy mode */ }
        // M18 (2026-05-17): 用运行时 getIsTauri() 而非模块层 isTauri let。
        // M19 (2026-05-21): 不再在 else 分支删除 hx_token。getIsTauri() 在 Tauri
        // dev/HMR 场景下可能暂时返回 false，此时 else 分支会把刚写入的 token 清掉，
        // 导致后续 authHeaders 拿不到 Bearer → REST API 401 → logout → 闪退登录页。
        // 只写不删：Tauri 环境写入，非 Tauri 环境保留 cookie 路径不做额外操作。
        if (getIsTauri()) {
          try { localStorage.setItem('hx_token', data.access_token) } catch { /* privacy mode */ }
          // X-013 (2026-08-16): 桌面端 token 权威落 OS Keychain; localStorage 副本
          // 仅作 Keychain 读取失败时的旧版兼容兜底.
          void saveKeyringSecret('hx_token', data.access_token)
        }
        // 任务 #14：「记住用户名和密码」。X-012 (2026-08-16): Tauri 下密码落 OS
        // Keychain; 浏览器版由 D-001 禁用(canRemember=false, 只走清除分支);
        // 保存为异步 fire-and-forget, 失败仅提示.
        if (rememberMe && canRemember) {
          void saveRememberedCredentials(username.trim(), password).then((ok) => {
            if (!ok) setError('凭证保存失败（隐私模式或存储已满），将不会自动填充')
          })
        } else {
          void clearRememberedCredentials()
        }
        if (data.must_change_password) {
          // P1-27：首登强制改密——先停在强制改密页，改密成功后才进入主界面。
          setPendingToken(data.access_token)
          setPendingRole(data.role)
          setPassword('')
          setMustChange(true)
          return 'ok'
        }
        finishLogin(data.role)
        setPassword('')
        return 'ok'
      } catch {
        return 'network'
      }
    }

    try {
      setShowBackendRetry(false)
      const first = await postLogin()
      if (first !== 'network') return
      // 后端未起/冷启动：桌面端自动拉起后端，等就绪后自动重试一次登录。
      setBackendLogTail([])
      setError('正在启动后端服务，请稍候…')
      const recovered = await recoverFromLoginNetworkError()
      if (!recovered.ok) {
        setError(recovered.message)
        setShowBackendRetry(true)
        return
      }
      const second = await postLogin()
      if (second === 'network') {
        setError(LOGIN_NETWORK_ERROR)
        setShowBackendRetry(true)
      }
    } finally {
      setLoading(false)
    }
  }

  if (mustChange) {
    return (
      <div className="flex h-screen w-screen flex-col bg-background">
        <WindowChrome title="极智AI量化交易终端" />
        <div className="flex flex-1 items-center justify-center">
          <Card className="w-full max-w-sm">
            <CardHeader className="text-center">
              <CardTitle className="text-xl">首次登录：请修改密码</CardTitle>
              <CardDescription>为保障账户安全，首次登录必须修改初始密码后才能进入系统。</CardDescription>
            </CardHeader>
            <CardContent>
              <form onSubmit={handleChangePassword} className="space-y-4">
                <div className="space-y-2">
                  <label htmlFor="change-old-password" className="text-xs text-muted-foreground">当前密码</label>
                  <Input id="change-old-password" type="password" value={password} onChange={(e) => setPassword(e.target.value)} autoComplete="current-password" disabled={changeLoading} />
                </div>
                <div className="space-y-2">
                  <label htmlFor="change-new-password" className="text-xs text-muted-foreground">新密码（至少 12 个字符）</label>
                  <Input id="change-new-password" type="password" value={newPassword} onChange={(e) => setNewPassword(e.target.value)} autoComplete="new-password" disabled={changeLoading} />
                </div>
                <div className="space-y-2">
                  <label htmlFor="change-confirm-password" className="text-xs text-muted-foreground">确认新密码</label>
                  <Input id="change-confirm-password" type="password" value={confirmPassword} onChange={(e) => setConfirmPassword(e.target.value)} autoComplete="new-password" disabled={changeLoading} />
                </div>
                {changeError && <p className="text-xs text-destructive" role="alert">{changeError}</p>}
                {changeSuccess && <p className="text-xs text-emerald-600" role="status">密码修改成功，正在进入系统…</p>}
                <Button type="submit" className="w-full" disabled={changeLoading}>
                  {changeLoading ? '提交中…' : '修改密码并进入'}
                </Button>
                <p className="text-xs text-muted-foreground">修改成功后，首启登录信息文件会被自动删除，初始密码不再可用。</p>
              </form>
            </CardContent>
          </Card>
        </div>
      </div>
    )
  }
  return (
    <div className="flex h-screen w-screen flex-col bg-background">
      <WindowChrome title="极智AI量化交易终端" />
      <div className="flex flex-1 items-center justify-center">
      <Card className="w-full max-w-sm">
        <CardHeader className="text-center">
          <CardTitle className="text-xl">极智AI量化交易终端</CardTitle>
          <CardDescription>请登录以访问交易系统</CardDescription>
        </CardHeader>
        <CardContent>
          <form onSubmit={handleSubmit} className="space-y-4">
            <div className="space-y-2">
              <label htmlFor="login-username" className="text-xs text-muted-foreground">用户名</label>
              <Input
                id="login-username"
                value={username}
                onChange={(e) => setUsername(e.target.value)}
                placeholder="请输入用户名"
                autoComplete="username"
                autoFocus
                disabled={loading}
              />
            </div>
            <div className="space-y-2">
              <label htmlFor="login-password" className="text-xs text-muted-foreground">密码</label>
              <div className="relative">
                <Input
                  id="login-password"
                  type={showPassword ? 'text' : 'password'}
                  value={password}
                  onChange={(e) => { rememberedPrefillRef.current = false; setPassword(e.target.value) }}
                  placeholder="请输入密码"
                  autoComplete="current-password"
                  disabled={loading}
                  className="pr-9"
                />
                <button
                  type="button"
                  className="absolute right-2 top-1/2 -translate-y-1/2 text-muted-foreground hover:text-foreground"
                  onClick={() => setShowPassword((v) => !v)}
                  tabIndex={-1}
                  aria-label={showPassword ? '隐藏密码' : '显示密码'}
                >
                  {showPassword ? <EyeOff className="h-4 w-4" /> : <Eye className="h-4 w-4" />}
                </button>
              </div>
            </div>
            <div className="flex items-center gap-2">
              <input
                id="login-remember"
                type="checkbox"
                checked={rememberMe}
                onChange={(e) => setRememberMe(e.target.checked)}
                disabled={loading || !canRemember}
                className="h-3.5 w-3.5 accent-primary"
              />
              <label htmlFor="login-remember" className="text-xs text-muted-foreground">
                {canRemember ? '记住用户名和密码' : '记住用户名和密码（仅桌面版可用）'}
              </label>
            </div>
            {error && (
              <div role="alert" className="rounded border border-destructive/50 bg-destructive/10 px-3 py-2 text-xs text-destructive">
                {error}
              </div>
            )}
            {/* 首启登录引导（2026-10-01 客户实录 + 同日裁决）：**密码随包预设**、
                由交付方提供 —— 只发 Setup.exe 时客户到登录页无从得知，只能来问。
                主行对**所有部署形态**成立；路径行只对桌面版（官方用户面）有意义，故显式标注。 */}
            <div
              data-testid="first-run-hint"
              className="rounded border border-border/60 bg-muted/40 px-3 py-2 text-[11px] leading-5 text-muted-foreground"
            >
              <div className="mt-1">{FIRST_RUN_HINT.summary}</div>
              <div className="mt-1">{FIRST_RUN_HINT.location}</div>
              <div className="mt-1">{FIRST_RUN_HINT.recovery}</div>
            </div>
            {showBackendRetry && backendLogTail.length > 0 && (
              <pre
                data-testid="backend-log-tail"
                aria-label="后端日志尾部"
                className="max-h-32 overflow-hidden whitespace-pre-wrap break-all rounded border bg-muted/50 px-3 py-2 font-mono text-[10px] leading-4 text-muted-foreground"
              >
                {backendLogTail.join('\n')}
              </pre>
            )}
            <Button type="submit" className="w-full" disabled={loading}>
              {loading ? '登录中…' : showBackendRetry ? '重试登录（自动拉起后端）' : '登录'}
            </Button>
            {import.meta.env.DEV && (
              <p className="text-center text-[11px] text-muted-foreground">
                开发模式：在 .env 中设置 MT_ADMIN_PASSWORD 后可用 admin 登录
              </p>
            )}
          </form>
        </CardContent>
      </Card>
      </div>
    </div>
  )
}
