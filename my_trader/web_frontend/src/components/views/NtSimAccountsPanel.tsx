/**
 * NT 引擎仿真账户面板 (只读)
 *
 * 数据源: GET /api/nt-sim-accounts
 * 逐户名单/户数由后端 ACCOUNT_CATALOG 派生 (动能确认 / 退潮分歧日 / 逐分钟纸面账本 /
 * Paper 组合 / 中短线 / 短线池), 本面板不写死户数 —— 扩户自动多一行。
 * 独立进程落盘聚合, 不是主引擎 IPC 账户。
 * 仅纸交易通道展示：MiniQMT / 华鑫下这些户不属于当前下单路由，挂着会误导。
 */
import { useEffect, useState } from 'react'
import { ChevronDown, ChevronRight, Landmark, RefreshCw } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { authHeaders, apiUrl, handleAuthError } from '@/lib/auth'
import { fmtCny, fmtPnl, getInstrumentName } from '@/lib/format'
import { cn } from '@/lib/utils'
import { EmptyState } from '@/components/ui/empty-state'
import { useAppStore } from '@/stores/app'
import { pnlClass, sideLabel, statusLabel } from './NtSimAccountsPanel.helpers'

export interface NtSimPosition {
  code: string
  qty?: number | null
  avg_px?: number | null
  last?: number | null
  unrealized?: number | null
}

export interface NtSimAccount {
  id: string
  family: string
  family_label: string
  name: string
  buy_window?: string | null
  initial_cash?: number | null
  cash?: number | null
  nav?: number | null
  pnl?: number | null
  pnl_pct?: number | null
  positions_n?: number
  fills_n?: number
  status: string
  engine_alive?: boolean
  source?: string | null
  note?: string
  positions?: NtSimPosition[]
}

export interface NtSimTotals {
  accounts_n: number
  with_data_n: number
  alive_n: number
  nav?: number | null
  pnl?: number | null
  positions_n: number
}

export interface NtSimAccountsResp {
  date?: string
  as_of?: string
  accounts: NtSimAccount[]
  totals?: NtSimTotals
  note?: string
}

export interface NtSimFill {
  ts?: string
  code?: string
  side?: string
  qty?: number | null
  price?: number | null
  amount?: number | null
  fee?: number | null
  trade_id?: string
  note?: string
}

export interface NtSimFillsResp {
  date?: string
  as_of?: string
  account_id?: string
  family_label?: string
  /** ledger = 池账本 JSON; journal = NT 成交库; null = 该户无逐笔口径 */
  source?: string | null
  fills: NtSimFill[]
  fills_n?: number
  note?: string
}

async function fetchNtSimAccounts(): Promise<NtSimAccountsResp | null> {
  const res = await fetch(apiUrl('/api/nt-sim-accounts'), {
    headers: await authHeaders(),
  })
  if (await handleAuthError(res)) return null
  if (!res.ok) throw new Error(`HTTP ${res.status}`)
  return (await res.json()) as NtSimAccountsResp
}

async function fetchNtSimFills(accountId: string): Promise<NtSimFillsResp | null> {
  const res = await fetch(
    apiUrl(`/api/nt-sim-accounts/fills?account_id=${encodeURIComponent(accountId)}`),
    { headers: await authHeaders() },
  )
  if (await handleAuthError(res)) return null
  if (!res.ok) throw new Error(`HTTP ${res.status}`)
  return (await res.json()) as NtSimFillsResp
}

export function NtSimAccountsPanel() {
  const tradeChannel = useAppStore((s) => s.tradeChannel)
  const isPaper = tradeChannel === 'paper'
  const [open, setOpen] = useState(true)
  const [data, setData] = useState<NtSimAccountsResp | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [expanded, setExpanded] = useState<string | null>(null)
  const [loading, setLoading] = useState(false)
  // 成交明细按户惰性拉取 (快照本身只有笔数, 逐笔在 /fills); 缓存避免每次展开都打接口
  const [fills, setFills] = useState<Record<string, NtSimFillsResp | null>>({})
  const [fillsError, setFillsError] = useState<Record<string, string>>({})

  useEffect(() => {
    if (!isPaper || !expanded || fills[expanded] !== undefined) return
    let cancelled = false
    void fetchNtSimFills(expanded)
      .then((payload) => {
        if (cancelled) return
        setFills((prev) => ({ ...prev, [expanded]: payload }))
        setFillsError((prev) => {
          const next = { ...prev }
          delete next[expanded]
          return next
        })
      })
      .catch((e: unknown) => {
        if (cancelled) return
        setFillsError((prev) => ({
          ...prev,
          [expanded]: e instanceof Error ? e.message : String(e),
        }))
      })
    return () => {
      cancelled = true
    }
  }, [isPaper, expanded, fills])

  useEffect(() => {
    if (!isPaper) return
    let cancelled = false
    const pull = async () => {
      try {
        const payload = await fetchNtSimAccounts()
        if (cancelled || payload == null) return
        setData(payload)
        setError(null)
      } catch (e) {
        if (cancelled) return
        setError(e instanceof Error ? e.message : String(e))
      } finally {
        if (!cancelled) setLoading(false)
      }
    }
    void pull()
    const timer = window.setInterval(() => {
      void pull()
    }, 30_000)
    return () => {
      cancelled = true
      window.clearInterval(timer)
    }
  }, [isPaper])

  if (!isPaper) return null

  if (error && !data) {
    return (
      <Card className="mb-3" data-testid="nt-sim-accounts-panel">
        <CardContent className="pt-4">
          <EmptyState
            title="无法加载 NT 引擎仿真账户"
            description="接口暂不可用, 不影响主引擎持仓"
          />
        </CardContent>
      </Card>
    )
  }

  const accounts = data?.accounts ?? []
  const totals = data?.totals
  return (
    <Card className="mb-3" data-testid="nt-sim-accounts-panel">
      <CardHeader className="py-2.5">
        <div className="flex items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <Landmark className="h-4 w-4 text-muted-foreground" />
            <CardTitle className="text-sm">NT 引擎仿真账户</CardTitle>
            <span className="text-xs text-muted-foreground">
              {data?.date ?? '—'} · {accounts.length} 户
            </span>
          </div>
          <div className="flex items-center gap-1">
            <Button
              variant="ghost"
              size="sm"
              onClick={() => {
                setLoading(true)
                void fetchNtSimAccounts()
                  .then((payload) => {
                    if (payload == null) return
                    setData(payload)
                    setError(null)
                  })
                  .catch((e: unknown) => {
                    setError(e instanceof Error ? e.message : String(e))
                  })
                  .finally(() => setLoading(false))
              }}
              disabled={loading}
              aria-label="刷新仿真账户"
            >
              <RefreshCw className={cn('h-4 w-4', loading && 'animate-spin')} />
            </Button>
            <Button variant="ghost" size="sm" onClick={() => setOpen(!open)}>
              {open ? <ChevronDown className="h-4 w-4" /> : <ChevronRight className="h-4 w-4" />}
              {open ? '收起' : '展开'}
            </Button>
          </div>
        </div>
        {totals && (
          <div className="mt-1.5 flex flex-wrap gap-x-5 gap-y-1 text-xs text-muted-foreground">
            <span>
              运行中 <b className="text-foreground">{totals.alive_n}</b>
            </span>
            <span>
              有数据 <b className="text-foreground">{totals.with_data_n}</b>
            </span>
            <span>
              合计 NAV <b className="text-foreground">{fmtCny(totals.nav)}</b>
            </span>
            <span>
              合计盈亏{' '}
              <b className={cn('text-foreground', pnlClass(totals.pnl))}>
                {totals.pnl == null ? '—' : fmtPnl(totals.pnl)}
              </b>
            </span>
            <span>
              持仓 <b className="text-foreground">{totals.positions_n}</b> 只
            </span>
          </div>
        )}
      </CardHeader>
      {open && (
        <CardContent className="pt-0">
          <div className="overflow-x-auto rounded-md border">
            <table className="w-full text-xs">
              <thead>
                <tr className="border-b bg-muted/40 text-left text-muted-foreground">
                  <th className="px-2 py-1.5 font-medium">账户</th>
                  <th className="px-2 py-1.5 font-medium">家族</th>
                  <th className="px-2 py-1.5 font-medium">状态</th>
                  <th className="px-2 py-1.5 text-right font-medium">初始资金</th>
                  <th className="px-2 py-1.5 text-right font-medium">现金</th>
                  <th className="px-2 py-1.5 text-right font-medium">NAV</th>
                  <th className="px-2 py-1.5 text-right font-medium">盈亏</th>
                  <th className="px-2 py-1.5 text-right font-medium">持仓</th>
                  <th className="px-2 py-1.5 text-right font-medium">成交</th>
                </tr>
              </thead>
              <tbody>
                {accounts.map((a) => {
                  // 展开不再以「有持仓」为前提: 成交明细是独立接口, 当日 0 持仓
                  // 仍可能有成交 (持仓当日即平), 旧条件会把这些人挡在门外。
                  const canExpand = true
                  return (
                    <tr
                      key={a.id}
                      className="border-b last:border-0 hover:bg-muted/30"
                      data-testid={`nt-sim-row-${a.id}`}
                    >
                      <td className="px-2 py-1">
                        <button
                          type="button"
                          className={cn(
                            'text-left font-mono',
                            canExpand && 'underline-offset-2 hover:underline',
                          )}
                          disabled={!canExpand}
                          onClick={() => setExpanded(expanded === a.id ? null : a.id)}
                        >
                          {a.id}
                        </button>
                        <div className="text-[11px] text-muted-foreground">
                          {a.name}
                          {a.buy_window ? ` · ${a.buy_window}` : ''}
                        </div>
                      </td>
                      <td className="px-2 py-1">{a.family_label}</td>
                      <td className="px-2 py-1">
                        <span
                          className={cn(
                            a.status === 'running' && 'text-up',
                            a.status === 'idle' && 'text-muted-foreground',
                          )}
                        >
                          {statusLabel(a.status)}
                        </span>
                      </td>
                      <td className="px-2 py-1 text-right font-mono">{fmtCny(a.initial_cash)}</td>
                      <td className="px-2 py-1 text-right font-mono">{fmtCny(a.cash)}</td>
                      <td className="px-2 py-1 text-right font-mono">{fmtCny(a.nav)}</td>
                      <td className={cn('px-2 py-1 text-right font-mono', pnlClass(a.pnl))}>
                        {a.pnl == null ? '—' : fmtPnl(a.pnl)}
                        {a.pnl_pct != null && Number.isFinite(a.pnl_pct) ? (
                          <span className="ml-1 text-[11px] text-muted-foreground">
                            {a.pnl_pct > 0 ? '+' : ''}
                            {a.pnl_pct.toFixed(2)}%
                          </span>
                        ) : null}
                      </td>
                      <td className="px-2 py-1 text-right">{a.positions_n ?? 0}</td>
                      <td className="px-2 py-1 text-right">{a.fills_n ?? 0}</td>
                    </tr>
                  )
                })}
                {accounts.length === 0 && (
                  <tr>
                    <td colSpan={9} className="px-2 py-3 text-center text-muted-foreground">
                      暂无仿真账户目录
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
          {expanded && (
            <>
              <div className="mt-2 overflow-x-auto rounded-md border">
                <div className="px-2 py-1.5 text-xs font-medium text-muted-foreground">
                  {expanded} 持仓明细
                </div>
                <table className="w-full text-xs">
                  <thead>
                    <tr className="border-b bg-muted/40 text-left text-muted-foreground">
                      <th className="px-2 py-1.5 font-medium">代码</th>
                      <th className="px-2 py-1.5 font-medium">名称</th>
                      <th className="px-2 py-1.5 text-right font-medium">股数</th>
                      <th className="px-2 py-1.5 text-right font-medium">成本</th>
                      <th className="px-2 py-1.5 text-right font-medium">未实现</th>
                    </tr>
                  </thead>
                  <tbody>
                    {(accounts.find((a) => a.id === expanded)?.positions ?? []).map((p) => (
                      <tr key={`${expanded}-${p.code}`} className="border-b last:border-0">
                        <td className="px-2 py-1 font-mono">{p.code}</td>
                        <td className="px-2 py-1">{getInstrumentName(p.code)}</td>
                        <td className="px-2 py-1 text-right">{p.qty ?? '—'}</td>
                        <td className="px-2 py-1 text-right font-mono">
                          {p.avg_px == null ? '—' : p.avg_px.toFixed(3)}
                        </td>
                        <td className={cn('px-2 py-1 text-right font-mono', pnlClass(p.unrealized))}>
                          {p.unrealized == null ? '—' : fmtPnl(p.unrealized)}
                        </td>
                      </tr>
                    ))}
                    {(accounts.find((a) => a.id === expanded)?.positions?.length ?? 0) === 0 && (
                      <tr>
                        <td colSpan={5} className="px-2 py-2 text-center text-muted-foreground">
                          当前无持仓
                        </td>
                      </tr>
                    )}
                  </tbody>
                </table>
              </div>
              <div
                className="mt-2 overflow-x-auto rounded-md border"
                data-testid={`nt-sim-fills-${expanded}`}
              >
                <div className="flex items-center justify-between gap-2 px-2 py-1.5">
                  <span className="text-xs font-medium text-muted-foreground">
                    {expanded} 当日成交明细
                  </span>
                  <span className="text-[11px] text-muted-foreground">
                    {fills[expanded]?.fills_n != null
                      ? `${fills[expanded]?.fills_n} 笔`
                      : fillsError[expanded]
                        ? '读取失败'
                        : '加载中…'}
                  </span>
                </div>
                {fillsError[expanded] ? (
                  <div className="px-2 pb-2 text-[11px] text-muted-foreground">
                    明细接口不可用 ({fillsError[expanded]}), 汇总数据不受影响
                  </div>
                ) : fills[expanded] && (fills[expanded]?.fills?.length ?? 0) > 0 ? (
                  <table className="w-full text-xs">
                    <thead>
                      <tr className="border-b bg-muted/40 text-left text-muted-foreground">
                        <th className="px-2 py-1.5 font-medium">时间</th>
                        <th className="px-2 py-1.5 font-medium">方向</th>
                        <th className="px-2 py-1.5 font-medium">代码</th>
                        <th className="px-2 py-1.5 font-medium">名称</th>
                        <th className="px-2 py-1.5 text-right font-medium">数量</th>
                        <th className="px-2 py-1.5 text-right font-medium">价格</th>
                        <th className="px-2 py-1.5 text-right font-medium">金额</th>
                        <th className="px-2 py-1.5 text-right font-medium">费用</th>
                      </tr>
                    </thead>
                    <tbody>
                      {(fills[expanded]?.fills ?? []).map((f, i) => (
                        <tr key={`${f.trade_id || f.code}-${i}`} className="border-b last:border-0">
                          <td className="px-2 py-1 font-mono">{f.ts || '—'}</td>
                          <td className={cn('px-2 py-1', f.side === 'BUY' ? 'text-up' : 'text-down')}>
                            {sideLabel(f.side)}
                          </td>
                          <td className="px-2 py-1 font-mono">{f.code}</td>
                          <td className="px-2 py-1">{getInstrumentName(f.code ?? '')}</td>
                          <td className="px-2 py-1 text-right">{f.qty ?? '—'}</td>
                          <td className="px-2 py-1 text-right font-mono">
                            {f.price == null ? '—' : f.price.toFixed(3)}
                          </td>
                          <td className="px-2 py-1 text-right font-mono">{fmtCny(f.amount)}</td>
                          <td className="px-2 py-1 text-right font-mono">{fmtCny(f.fee)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                ) : fills[expanded] ? (
                  // 空表必须给原因: 该户可能根本没有逐笔口径 (ebb 回放户/未启用户),
                  // 也可能 journal 缺表 —— 静默空白会被读成「今天没成交」。
                  <div className="px-2 pb-2 text-[11px] text-muted-foreground">
                    {fills[expanded]?.note || '当日无成交'}
                  </div>
                ) : null}
              </div>
            </>
          )}
          <div className="mt-2 text-[11px] text-muted-foreground">
            {data?.note ||
              '独立进程 NT Sandbox 账户, 与主引擎实盘/dry-run 户资金互不划转。ebb 无独立账本不编造 NAV。'}
          </div>
        </CardContent>
      )}
    </Card>
  )
}
