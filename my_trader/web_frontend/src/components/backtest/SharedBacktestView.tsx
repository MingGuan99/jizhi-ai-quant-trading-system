/**
 * L-23 R8 修复 (2026-07-21): 公开分享链接查看页.
 *
 * 后端 backtest_jobs.py 已实现:
 *   - POST /api/backtest/share/{job_id} (鉴权, 生成 24h token)
 *   - GET  /api/backtest/shared/{token} (公开, 仅返回 _SHARED_SAFE_FIELDS 脱敏字段)
 *
 * 前端此前缺失独立查看页 — 用户拿到分享 URL 后无法在浏览器中直接查看回测结果.
 *
 * 本组件接收 share token, 拉取公开只读数据并展示:
 *   - 元信息 (策略 / 标的 / 时间区间)
 *   - 关键指标卡片 (收益率 / Sharpe / 最大回撤 / 胜率)
 *   - 脱敏后无 equity_curve / trades 明细, 仅展示 metrics dict
 *
 * URL 形式: /?share=TOKEN
 * App.tsx 检测到 ?share= 参数时绕过鉴权直接渲染本组件.
 */
import { useCallback, useEffect, useRef, useState, type CSSProperties } from 'react'
import { ArrowLeft, BarChart3, Calendar, Database, Loader2, Lock, Tag } from 'lucide-react'
import { WindowChrome } from '@/components/layouts/WindowChrome'
import { fetchSharedBacktest } from './shared/backtestApi'
import { manifestLabel } from './shared/backtestManifest'
import type { BacktestEvidence } from '@/types/backtest'
import { DataQualityBanner } from './shared/DataQualityBanner'
import type { DataQualityInfo } from './shared/types'

interface SharedBacktestData extends BacktestEvidence {
  job_id: string
  strategy_id?: string
  symbol?: string
  status?: string
  created_at?: number
  finished_at?: number
  start_date?: string
  end_date?: string
  metrics?: Record<string, number>
  notes?: string
  /** PR-4 修复 3: 后端数据质量契约字段 (旧分享无此字段, 缺失时不渲染警示条) */
  data_quality?: DataQualityInfo
  data_period?: string | null
}

interface SharedBacktestViewProps {
  token: string
  /** 返回登录页 / 主应用 */
  onExit?: () => void
}

type LoadState =
  | { status: 'loading' }
  | { status: 'error'; message: string }
  // 2026-07-22: 密码保护分享 — 401 password_required / password_invalid 时
  // 渲染密码输入流程; invalid=true 表示上次提交的密码错误.
  | { status: 'password'; invalid: boolean }
  | { status: 'ok'; data: SharedBacktestData }

const METRIC_LABELS: Record<string, { label: string; fmt: 'pct' | 'num' | 'ratio'; desc: string }> = {
  total_return_pct: { label: '总收益率', fmt: 'pct', desc: '回测区间累计收益率' },
  total_return: { label: '总收益率', fmt: 'pct', desc: '回测区间累计收益率' },
  annualized_return: { label: '年化收益', fmt: 'pct', desc: '年化复合收益率' },
  annualized_return_pct: { label: '年化收益', fmt: 'pct', desc: '年化复合收益率' },
  sharpe_ratio: { label: 'Sharpe', fmt: 'num', desc: '风险调整后收益 (夏普比率)' },
  sortino_ratio: { label: 'Sortino', fmt: 'num', desc: '下行风险调整后收益' },
  calmar_ratio: { label: 'Calmar', fmt: 'num', desc: '年化收益 / 最大回撤' },
  max_drawdown: { label: '最大回撤', fmt: 'pct', desc: '历史最大回撤幅度' },
  max_drawdown_pct: { label: '最大回撤', fmt: 'pct', desc: '历史最大回撤幅度' },
  win_rate_pct: { label: '胜率', fmt: 'pct', desc: '盈利交易占比' },
  win_rate: { label: '胜率', fmt: 'pct', desc: '盈利交易占比' },
  profit_factor: { label: '盈亏比', fmt: 'ratio', desc: '总盈利 / 总亏损' },
  total_trades: { label: '交易笔数', fmt: 'num', desc: '总成交笔数' },
}

export function formatMetric(key: string, value: number): string {
  const meta = METRIC_LABELS[key]
  if (!meta) return value.toFixed(4)
  if (meta.fmt === 'pct') {
    // BUG-BT-F101 (2026-08-19): 按 key 后缀判定单位 —— `_pct` 键后端输出已是
    // 百分数（helpers: (end/start-1)*100），微幅收益 1.2 表示 1.2% 而非 120%；
    // 旧 `Math.abs(v)>1.5` 数值启发式把 -1.5%~+1.5% 的真实百分数误乘 100。
    // 非 _pct 键（win_rate/max_drawdown/total_return/annualized_return）为 0-1 比例 ×100。
    const pct = key.endsWith('_pct') ? value : value * 100
    return `${pct > 0 ? '+' : ''}${pct.toFixed(2)}%`
  }
  if (meta.fmt === 'ratio') return value.toFixed(2)
  return value.toFixed(3)
}

export function SharedBacktestView({ token, onExit }: SharedBacktestViewProps) {
  const [state, setState] = useState<LoadState>({ status: 'loading' })
  const [password, setPassword] = useState('')
  const [passwordSubmitting, setPasswordSubmitting] = useState(false)
  const mountedRef = useRef(true)

  useEffect(() => {
    mountedRef.current = true
    return () => { mountedRef.current = false }
  }, [])

  // 公开访问页 (无 JWT); P2-5: 端点下沉 backtestApi.fetchSharedBacktest.
  // 设密码的 token 经 X-Share-Password 头重试 (后端仍兼容 ?password=)。
  const load = useCallback(async (pw?: string) => {
    try {
      const res = await fetchSharedBacktest(token, pw)
      if (res.status === 404) {
        const body = await res.json().catch(() => ({}))
        throw new Error(body.detail ?? '分享链接无效或已过期')
      }
      if (res.status === 401) {
        // 2026-07-22: 密码保护分享 — 401 专用于密码流程 (缺失/错误), 与 detail 文案解耦:
        // 按「本次请求是否已带密码」判定 required(缺密码) vs invalid(密码错误),
        // 避免后端调整 detail 文案时破坏前端分支逻辑 (RISK_FUND_CHAIN_AUDIT_2026-08-08)。
        if (!mountedRef.current) return
        if (!pw) {
          setState({ status: 'password', invalid: false })
          return
        }
        setState({ status: 'password', invalid: true })
        return
      }
      if (!res.ok) throw new Error(`服务器错误 (${res.status})`)
      const data = await res.json()
      if (!mountedRef.current) return
      setState({ status: 'ok', data: data as SharedBacktestData })
    } catch (e) {
      if (!mountedRef.current) return
      setState({
        status: 'error',
        message: e instanceof Error ? e.message : String(e),
      })
    }
  }, [token])

  // fetch-on-mount: token 变化时重置 loading 并重新拉取 (与 BacktestPage 同模式,
  // 详见 react.dev/learn/you-might-not-need-an-effect 的 fetch-on-mount 例外).
  useEffect(() => {
    setState({ status: 'loading' })
    void load()
  }, [load])

  const handlePasswordSubmit = useCallback(async (e: React.FormEvent) => {
    e.preventDefault()
    const pw = password.trim()
    if (!pw || passwordSubmitting) return
    setPasswordSubmitting(true)
    try {
      await load(pw)
    } finally {
      if (mountedRef.current) setPasswordSubmitting(false)
    }
  }, [password, passwordSubmitting, load])

  // R-P2-5: 语义 token + 无边框窗拖拽区；R-P3-1: 本组件为旁路入口实现，
  // View 后缀为例外（路由壳仍用 *View；装配根用 *Page），勿再扩散此命名。
  // S-P3-2: 旁路页无 TopTabBar，接入 WindowChrome 补窗口控制按钮（浏览器下为 null）。
  return (
    <div
      className="min-h-screen bg-background text-foreground"
      // 分享页无 BacktestPage 密度上下文；提供 normal 默认字号 token
      style={{
        '--bt-font-xs': '11px',
        '--bt-font-sm': '12px',
        '--bt-font-lg': '14px',
      } as CSSProperties}
    >
      <WindowChrome title="回测结果分享" />
      {/* 顶部栏（桌面壳可拖动） */}
      <header
        className="border-b bg-card/80 backdrop-blur sticky top-0 z-10"
        data-tauri-drag-region
      >
        <div className="mx-auto max-w-5xl px-4 py-3 flex items-center gap-3">
          {onExit && (
            <button
              onClick={onExit}
              data-tauri-drag-region={false}
              className="inline-flex items-center gap-1 rounded-md px-2 py-1 text-xs text-muted-foreground hover:bg-muted hover:text-foreground transition-colors"
            >
              <ArrowLeft className="h-3 w-3" />
              返回
            </button>
          )}
          <BarChart3 className="h-4 w-4 text-primary" />
          <span className="text-sm font-semibold">回测结果分享</span>
          <span className="ml-auto font-mono text-[var(--bt-font-xs)] text-muted-foreground truncate max-w-[40%]">
            token: {token.slice(0, 8)}…
          </span>
        </div>
      </header>

      <main className="mx-auto max-w-5xl px-4 py-6">
        {state.status === 'loading' && (
          <div className="flex flex-col items-center justify-center py-20 text-center">
            <div className="h-8 w-8 animate-spin rounded-full border-2 border-primary border-t-transparent" />
            <p className="mt-3 text-xs text-muted-foreground">正在加载分享数据…</p>
          </div>
        )}

        {state.status === 'password' && (
          <div className="mx-auto max-w-sm rounded-lg border bg-card p-6 shadow-sm">
            <div className="flex flex-col items-center text-center">
              <div className="flex h-10 w-10 items-center justify-center rounded-full bg-primary/10">
                <Lock className="h-5 w-5 text-primary" />
              </div>
              <h2 className="mt-3 text-sm font-semibold">此分享受密码保护</h2>
              <p className="mt-1 text-xs text-muted-foreground">
                请输入分享者提供的访问密码以查看回测结果
              </p>
            </div>
            <form onSubmit={handlePasswordSubmit} className="mt-4 space-y-3">
              <input
                type="password"
                value={password}
                onChange={(e) => setPassword(e.target.value)}
                placeholder="访问密码"
                aria-label="访问密码"
                autoFocus
                className="w-full rounded-md border border-input bg-background px-3 py-2 text-sm focus:outline-none focus:ring-1 focus:ring-primary"
              />
              {state.invalid && (
                <p role="alert" className="text-xs text-destructive">
                  密码错误，请重试
                </p>
              )}
              <button
                type="submit"
                disabled={!password.trim() || passwordSubmitting}
                className="inline-flex w-full items-center justify-center gap-1.5 rounded-md bg-primary px-3 py-2 text-sm text-primary-foreground transition-opacity hover:opacity-90 disabled:opacity-50"
              >
                {passwordSubmitting && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
                查看分享
              </button>
            </form>
          </div>
        )}

        {state.status === 'error' && (
          <div className="rounded-lg border border-amber-300 bg-amber-50 dark:bg-amber-950/30 p-6 text-center">
            <h2 className="text-sm font-semibold text-amber-700 dark:text-amber-300">无法查看分享内容</h2>
            <p className="mt-2 text-xs text-amber-600 dark:text-amber-400">{state.message}</p>
            <p className="mt-3 text-[var(--bt-font-sm)] text-muted-foreground">
              分享链接有有效期限制，超时后需重新生成。
            </p>
            {onExit && (
              <button
                onClick={onExit}
                className="mt-4 inline-flex items-center gap-1 rounded-md bg-primary px-3 py-1.5 text-xs text-primary-foreground hover:opacity-90"
              >
                返回登录
              </button>
            )}
          </div>
        )}

        {state.status === 'ok' && (
          <SharedContent data={state.data} />
        )}
      </main>

      <footer className="border-t mt-12 py-4 text-center text-[var(--bt-font-xs)] text-muted-foreground">
        本页面为只读分享视图 · 数据脱敏 · 不含交易明细 · 链接过期后失效
      </footer>
    </div>
  )
}

function SharedContent({ data }: { data: SharedBacktestData }) {
  const metrics = data.metrics ?? {}
  // 按预定义顺序展示, 缺失的字段跳过
  const orderedKeys = [
    'total_return_pct', 'total_return',
    'annualized_return_pct', 'annualized_return',
    'sharpe_ratio', 'sortino_ratio', 'calmar_ratio',
    'max_drawdown_pct', 'max_drawdown',
    'win_rate_pct', 'win_rate',
    'profit_factor', 'total_trades',
  ]
  const shown: Array<{ key: string; label: string; value: number; desc: string }> = []
  const seen = new Set<string>()
  for (const k of orderedKeys) {
    if (metrics[k] != null && !seen.has(METRIC_LABELS[k]?.label ?? k)) {
      const meta = METRIC_LABELS[k]
      shown.push({ key: k, label: meta?.label ?? k, value: metrics[k], desc: meta?.desc ?? '' })
      seen.add(meta?.label ?? k)
    }
  }
  // R-P3-2: 非白名单 metrics 不展示原始内部字段名（脱敏分享页）

  return (
    <div className="space-y-5">
      {/* PR-4 修复 3: 合成数据/告警警示条 (字段缺失时不渲染) */}
      <p role="status" className="text-xs text-muted-foreground">{manifestLabel(data)}</p>
      <DataQualityBanner result={{ data_quality: data.data_quality }} />

      {/* 元信息卡 */}
      <section className="rounded-lg border bg-card p-4 shadow-sm">
        <h2 className="text-sm font-semibold mb-3 flex items-center gap-2">
          <Tag className="h-3.5 w-3.5" />
          回测信息
        </h2>
        <div className="grid grid-cols-2 gap-3 text-xs md:grid-cols-4">
          <InfoItem label="策略" value={data.strategy_id ?? '—'} mono />
          <InfoItem label="标的" value={data.symbol ?? '—'} mono />
          <InfoItem
            label="时间区间"
            value={
              data.start_date && data.end_date
                ? `${data.start_date} → ${data.end_date}`
                : data.start_date ?? data.end_date ?? '—'
            }
            icon={<Calendar className="h-3 w-3" />}
          />
          <InfoItem
            label="状态"
            value={data.status ?? '—'}
          />
          <InfoItem
            label="创建时间"
            value={data.created_at ? new Date(data.created_at).toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai',  hour12: false }) : '—'}
          />
          <InfoItem
            label="完成时间"
            value={data.finished_at ? new Date(data.finished_at).toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai',  hour12: false }) : '—'}
          />
          <InfoItem label="Job ID" value={data.job_id.slice(0, 16) + '…'} mono />
        </div>
      </section>

      {/* 指标卡 */}
      <section className="rounded-lg border bg-card p-4 shadow-sm">
        <h2 className="text-sm font-semibold mb-3 flex items-center gap-2">
          <Database className="h-3.5 w-3.5" />
          关键指标
        </h2>
        {shown.length === 0 ? (
          <div className="text-xs text-muted-foreground py-6 text-center">
            暂无指标数据
          </div>
        ) : (
          <div className="grid grid-cols-2 gap-2 md:grid-cols-3 lg:grid-cols-4">
            {shown.map((m) => (
              <div
                key={m.key}
                className="rounded-md border bg-muted/30 px-3 py-2"
                title={m.desc || m.key}
              >
                <div className="text-[var(--bt-font-xs)] text-muted-foreground truncate">
                  {m.label}
                </div>
                <div className="mt-1 font-mono text-sm font-semibold tabular-nums">
                  {formatMetric(m.key, m.value)}
                </div>
              </div>
            ))}
          </div>
        )}
      </section>

      {/* 备注 (脱敏字段) */}
      {data.notes && (
        <section className="rounded-lg border bg-card p-4 shadow-sm">
          <h2 className="text-sm font-semibold mb-2">备注</h2>
          <p className="text-xs whitespace-pre-wrap text-muted-foreground">
            {data.notes}
          </p>
        </section>
      )}

      {/* 说明 */}
      <section className="rounded-md border-l-2 border-blue-400 bg-blue-50/50 dark:bg-blue-950/20 px-3 py-2 text-[var(--bt-font-sm)] text-muted-foreground">
        本页面由回测系统生成分享链接 · 仅展示脱敏后的指标摘要 ·
        不包含权益曲线 / 交易明细等敏感数据 ·
        如需查看完整回测结果请登录系统.
      </section>
    </div>
  )
}

function InfoItem({
  label,
  value,
  mono,
  icon,
}: {
  label: string
  value: string
  mono?: boolean
  icon?: React.ReactNode
}) {
  return (
    <div>
      <div className="text-[var(--bt-font-xs)] text-muted-foreground flex items-center gap-1">
        {icon}
        {label}
      </div>
      <div className={`mt-0.5 text-xs ${mono ? 'font-mono' : ''} truncate`}>
        {value}
      </div>
    </div>
  )
}
