/**
 * 首启「30 分钟上手」三选一引导（R11-C-9）。
 *
 * 缺口（R11 发现版 §3 W11-C-9）：向导完成直接落 workspace，客户指南自认「股票池为空、
 * 历史数据不回补」—— 新客户 30 分钟内大概率面对一堆空面板，文档救不了首日流失。
 *
 * 本组件给三选一**真能跑通**的上手动作（都不是摆设按钮）：
 * 1. **paper 演示单**：切到 paper 通道（本地模拟、不产生真实委托）→ 走既有
 *    ``POST /api/commands/submit_order`` 发一笔 100 股演示单（**复用既有下单路径**，
 *    不自造第二条）；
 * 2. **示例池**：把仓内既有的示例标的表（``DEFAULT_WATCHLIST``）写进自选并喂进引擎
 *    watch-list（既有通道 ``POST /api/quotes/subscribe``）；
 * 3. **行情心跳**：读既有 ``GET /api/health``，把「引擎在线 / 行情状态 / 已推送条数」
 *    摆给客户看。
 *
 * 每一项都有**成功/失败可见结果** + 「看哪里的下一步」指引；失败一律上屏，不静默。
 */

import { useCallback, useState } from 'react'
import { Activity, LineChart, ListPlus, AlertTriangle, CheckCircle2, Loader2 } from 'lucide-react'
import { apiUrl, authHeaders, detailText, handleAuthError } from '@/lib/auth'
import { DEFAULT_WATCHLIST, saveWatchlistInstruments } from '@/lib/watchlist'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from '@/components/ui/card'

/** 演示单标的与数量：100 股低价主板股，金额小、走 paper 通道不产生真实委托。 */
const DEMO_SYMBOL = '600000.SH'
const DEMO_QUANTITY = 100

type StepKey = 'paper' | 'pool' | 'heartbeat'

interface StepState {
  running: boolean
  ok: boolean | null
  text: string
}

const IDLE: StepState = { running: false, ok: null, text: '' }

export function OnboardingGuide() {
  const [paper, setPaper] = useState<StepState>(IDLE)
  const [pool, setPool] = useState<StepState>(IDLE)
  const [heartbeat, setHeartbeat] = useState<StepState>(IDLE)

  const states: Record<StepKey, StepState> = { paper, pool, heartbeat }

  const run = useCallback(async (key: StepKey, task: () => Promise<StepState>) => {
    // setState 函数本身稳定（React 保证），故依赖数组可以为空 —— 不用 eslint-disable。
    const apply = (s: StepState) => {
      if (key === 'paper') setPaper(s)
      else if (key === 'pool') setPool(s)
      else setHeartbeat(s)
    }
    apply({ running: true, ok: null, text: '' })
    try {
      apply(await task())
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e)
      apply({ running: false, ok: false, text: `执行失败：${msg}` })
    }
  }, [])

  /** ① paper 演示单：切通道 + 复用既有下单端点。 */
  const runPaperDemo = useCallback(
    () =>
      run('paper', async () => {
        const headers = await authHeaders(true)
        const switchRes = await fetch(apiUrl('/api/trade-channel'), {
          method: 'POST',
          headers,
          body: JSON.stringify({ channel: 'paper' }),
        })
        if (await handleAuthError(switchRes)) {
          return { running: false, ok: false, text: '会话已失效，请重新登录后再试。' }
        }
        if (!switchRes.ok) {
          const body = (await switchRes.json().catch(() => null)) as { detail?: unknown } | null
          return {
            running: false,
            ok: false,
            text: `切换到 paper 通道失败：${detailText(body?.detail, `HTTP ${switchRes.status}`)}`,
          }
        }
        const orderRes = await fetch(apiUrl('/api/commands/submit_order'), {
          method: 'POST',
          headers,
          body: JSON.stringify({
            symbol: DEMO_SYMBOL,
            side: 'BUY',
            order_type: 'MARKET',
            quantity: DEMO_QUANTITY,
          }),
        })
        if (await handleAuthError(orderRes)) {
          return { running: false, ok: false, text: '会话已失效，请重新登录后再试。' }
        }
        const ack = (await orderRes.json().catch(() => null)) as
          | { success?: boolean; message?: string; detail?: unknown }
          | null
        if (!orderRes.ok || ack?.success === false) {
          const reason = detailText(ack?.detail, ack?.message || `HTTP ${orderRes.status}`)
          return { running: false, ok: false, text: `演示单被拒：${reason}` }
        }
        return {
          running: false,
          ok: true,
          text:
            `已切到 paper 通道并发出演示单：${DEMO_SYMBOL} 买入 ${DEMO_QUANTITY} 股（市价，本地模拟）。` +
            '下一步：到左侧「委托」页看这笔单的状态。',
        }
      }),
    [run],
  )

  /** ② 示例池：既有自选写入通道（前端自选 + 引擎 watch-list）。 */
  const runSamplePool = useCallback(
    () =>
      run('pool', async () => {
        const codes = DEFAULT_WATCHLIST.slice()
        saveWatchlistInstruments(codes)
        const res = await fetch(apiUrl('/api/quotes/subscribe'), {
          method: 'POST',
          headers: await authHeaders(true),
          body: JSON.stringify({ instruments: codes }),
        })
        if (await handleAuthError(res)) {
          return { running: false, ok: false, text: '会话已失效，请重新登录后再试。' }
        }
        if (!res.ok) {
          const body = (await res.json().catch(() => null)) as { detail?: unknown } | null
          return {
            running: false,
            ok: false,
            text: `载入示例池失败：${detailText(body?.detail, `HTTP ${res.status}`)}`,
          }
        }
        const body = (await res.json().catch(() => null)) as { count?: number } | null
        return {
          running: false,
          ok: true,
          text:
            `已载入示例池（${body?.count ?? codes.length} 只）：${codes.join('、')}。` +
            '下一步：到左侧「自选 / 行情」页看这组标的开始跳价。',
        }
      }),
    [run],
  )

  /** ③ 行情心跳：既有健康端点。 */
  const runHeartbeat = useCallback(
    () =>
      run('heartbeat', async () => {
        const res = await fetch(apiUrl('/api/health'), { headers: await authHeaders() })
        if (await handleAuthError(res)) {
          return { running: false, ok: false, text: '会话已失效，请重新登录后再试。' }
        }
        if (!res.ok) {
          return { running: false, ok: false, text: `读取行情心跳失败（HTTP ${res.status}）` }
        }
        const data = (await res.json()) as {
          engine?: { online?: boolean }
          quote?: { state?: string; emit_count?: number; active_instruments?: number }
        }
        const online = data?.engine?.online === true
        const quoteState = data?.quote?.state ?? 'unknown'
        const emitted = data?.quote?.emit_count ?? 0
        const text =
          `引擎${online ? '在线' : '离线'} · 行情状态：${quoteState} · 已推送 ${emitted} 条 · ` +
          `活跃标的 ${data?.quote?.active_instruments ?? 0} 只。` +
          (online && emitted > 0
            ? '下一步：行情已通，可继续用上面两项。'
            : '下一步：若长时间「未推送」，见客户指南「安装与使用指南」故障排查一节（或先执行上面两项）。')
        return { running: false, ok: online, text }
      }),
    [run],
  )

  const rows: Array<{
    key: StepKey
    title: string
    desc: string
    icon: typeof Activity
    action: () => void
    buttonText: string
  }> = [
    {
      key: 'paper',
      title: '① 发一笔 paper 演示单',
      desc: '切到 paper 通道（本地模拟，不产生真实委托）并发一笔 100 股演示单，验证下单链路是通的。',
      icon: LineChart,
      action: runPaperDemo,
      buttonText: '发 paper 演示单',
    },
    {
      key: 'pool',
      title: '② 载入示例池',
      desc: '把内置示例标的写进自选并喂进引擎行情订阅，先把空面板填上数据。',
      icon: ListPlus,
      action: runSamplePool,
      buttonText: '载入示例池',
    },
    {
      key: 'heartbeat',
      title: '③ 看行情心跳',
      desc: '读一次引擎/行情健康，确认行情有没有推送过来。',
      icon: Activity,
      action: runHeartbeat,
      buttonText: '检查行情心跳',
    },
  ]

  return (
    <Card data-testid="onboarding-guide">
      <CardHeader className="pb-2">
        <CardTitle className="flex items-center gap-2 text-sm">
          <CheckCircle2 className="h-4 w-4" />
          30 分钟上手：任选一项，马上看到系统在动
        </CardTitle>
        <CardDescription className="text-[11px]">
          三选一即可，每项都会给出成功/失败结果与下一步去处；详情见客户指南《5 分钟上手》。
        </CardDescription>
      </CardHeader>
      <CardContent className="space-y-3">
        {rows.map((row) => {
          const st = states[row.key]
          const Icon = row.icon
          return (
            <div
              key={row.key}
              className="rounded border border-border/60 px-2 py-2"
              data-testid={`onboarding-${row.key}`}
            >
              <div className="flex items-center gap-2">
                <Icon className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                <span className="text-[12px] font-medium">{row.title}</span>
                <div className="flex-1" />
                <Button
                  size="sm"
                  variant="outline"
                  className="h-7 text-[11px]"
                  data-testid={`onboarding-${row.key}-action`}
                  disabled={st.running}
                  onClick={row.action}
                >
                  {st.running ? (
                    <Loader2 className="mr-1 h-3 w-3 animate-spin" />
                  ) : null}
                  {row.buttonText}
                </Button>
              </div>
              <p className="mt-1 text-[10px] text-muted-foreground">{row.desc}</p>
              {st.ok !== null && (
                <div
                  className={
                    st.ok
                      ? 'mt-1 flex items-start gap-1 rounded border border-green-600/20 bg-green-50 px-2 py-1 text-[10px] text-green-700'
                      : 'mt-1 flex items-start gap-1 rounded border border-amber-600/20 bg-amber-50 px-2 py-1 text-[10px] text-amber-700'
                  }
                  data-testid={`onboarding-${row.key}-result`}
                >
                  {st.ok ? (
                    <CheckCircle2 className="mt-0.5 h-3 w-3 shrink-0" />
                  ) : (
                    <AlertTriangle className="mt-0.5 h-3 w-3 shrink-0" />
                  )}
                  <span>{st.text}</span>
                </div>
              )}
            </div>
          )
        })}
      </CardContent>
    </Card>
  )
}

export default OnboardingGuide
