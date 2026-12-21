import { useEffect, useState } from 'react'
import { ExternalLink, Radio } from 'lucide-react'
import { Badge } from '@/components/ui/badge'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { safeHref } from '@/lib/utils'
import { apiUrl } from '@/lib/auth'

/**
 * R12-e O-1 裁决 B（2026-09-24 执行单元 E9）：盘中政策快讯卡。
 *
 * 消费**既有公开**端点 ``GET /api/intel/s_level?limit=20``（在 PUBLIC_PATHS 白名单内，
 * `intel_morning.py:76`），数据源 ``s_level_events`` 表，live_scan 盘中每分钟写入。
 * **不新造端点、不新造数据源**。
 *
 * ## 同名混淆消解（裁决 B 的设计约束，必须做）
 *
 * 与晨报卡（`DecisionDailyCard`）的「S/A 级事件」**同名不同义**：
 * - 本卡 = 按**政策文号 / 国家级关键词硬判**的 T+0 实时快讯；
 * - 晨报 = 综合分定级的 T+1 入池事件。
 *
 * 故：① 卡片标题用「**盘中政策快讯**」，**禁用「S 级事件」字样**；② 副标题一次性说清
 * 两套体系；③ 后续任何改动不得把「S 级事件」引回卡片文案（`SLevelCard.test.tsx` 有钉）。
 *
 * ## 低密度坦承设计
 *
 * 信息密度低是端点本性 ⇒ 只做「最近 20 条 + 外链」，**不造任何聚合/排行**，不假装高密度。
 */

interface SLevelEvent {
  ts: string
  url: string
  code: string | null
  title: string
  direction: string
}

type State =
  | { kind: 'loading' }
  | { kind: 'ready'; events: SLevelEvent[] }
  | { kind: 'error' }

const LIMIT = 20

/**
 * 轮询间隔（G8 审计 P3 补全）：数据源 live_scan 盘中**每分钟**写入，卡片原先只在
 * 挂载时 fetch 一次 —— Dashboard 是常驻默认视图，整天驻留的用户看到的永远是进页
 * 快照，空态文案「命中即显示」名不副实。同频 60s 轮询 + 页签可见性门（隐藏时跳过
 * 本轮，回来后下一轮补上），不新造推送通道、不加重后端。
 */
const REFRESH_MS = 60_000

function isEvent(v: unknown): v is SLevelEvent {
  if (!v || typeof v !== 'object') return false
  const e = v as Record<string, unknown>
  return (
    typeof e.ts === 'string' &&
    typeof e.url === 'string' &&
    typeof e.title === 'string' &&
    typeof e.direction === 'string' &&
    (e.code === null || typeof e.code === 'string')
  )
}

/** 利好方向 → 红（A 股口径）；其余 → 中性灰。 */
function directionClass(direction: string): string {
  return /利好|利多|正面|positive/i.test(direction)
    ? 'border-red-500/50 text-red-600'
    : 'border-muted-foreground/40 text-muted-foreground'
}

function directionLabel(direction: string): string {
  return /利好|利多|正面|positive/i.test(direction) ? '利好' : '其他'
}

export function SLevelCard({ fullPage = false }: { fullPage?: boolean }) {
  const [state, setState] = useState<State>({ kind: 'loading' })
  /** 最近一次成功拉取的时刻（HH:MM:SS）——常驻卡片必须让陈旧度可感知 */
  const [fetchedAt, setFetchedAt] = useState<string | null>(null)

  useEffect(() => {
    let cancelled = false
    const load = async (): Promise<void> => {
      // 页签隐藏时跳过本轮（Dashboard 常驻，切走时的轮询只是空打后端）
      if (document.visibilityState !== 'visible') return
      try {
        // 公开端点（无需 authHeaders）；带 credentials 与传统 fetch 惯例一致
        const res = await fetch(apiUrl(`/api/intel/s_level?limit=${LIMIT}`), {
          method: 'GET',
          credentials: 'include',
        })
        if (cancelled) return
        if (!res.ok) {
          setState({ kind: 'error' })
          return
        }
        const payload = (await res.json()) as unknown
        if (!payload || typeof payload !== 'object') {
          setState({ kind: 'error' })
          return
        }
        const events = (payload as { events?: unknown }).events
        if (!Array.isArray(events)) {
          // 载荷形态异常一律当「不可用」，不放行半截数据
          setState({ kind: 'error' })
          return
        }
        setState({ kind: 'ready', events: events.filter(isEvent) })
        setFetchedAt(fmtTs(new Date().toISOString()))
      } catch {
        if (!cancelled) setState({ kind: 'error' })
      }
    }
    void load()
    const timer = window.setInterval(() => { void load() }, REFRESH_MS)
    return () => {
      cancelled = true
      window.clearInterval(timer)
    }
  }, [])

  return (
    <Card data-testid="s-level-card" className={fullPage ? "min-h-full rounded-none border-0 shadow-none" : undefined}>
      <CardHeader className="space-y-1 p-3">
        <div className="flex items-center gap-2">
          <Radio className="h-3.5 w-3.5 text-primary" aria-hidden="true" />
          <CardTitle className="text-base">盘中政策快讯</CardTitle>
          {state.kind === 'ready' && (
            <span className="font-mono text-sm text-muted-foreground">
              {state.events.length} 条
            </span>
          )}
          {fetchedAt && (
            <span
              className="font-mono text-sm text-muted-foreground"
              data-testid="s-level-fetched-at"
              title="最近一次成功拉取时刻"
            >
              更新于 {fetchedAt}
            </span>
          )}
        </div>
        {/* 一次性说清与晨报「S/A 级事件」的两套体系，避免同名混淆 */}
        <p className="text-sm leading-relaxed text-muted-foreground">
          实时政策级快讯（按政策文号 / 国家级关键词判定，非晨报 S/A 级的综合分定级）。
        </p>
      </CardHeader>
      <CardContent className="p-3 pt-0">
        {state.kind === 'loading' && (
          <div className="py-2 text-base text-muted-foreground">加载中…</div>
        )}
        {state.kind === 'error' && (
          <div className="py-2 text-base text-muted-foreground">
            盘中政策快讯数据不可用：无法从后端读取（不展示历史或占位内容）。
          </div>
        )}
        {state.kind === 'ready' && state.events.length === 0 && (
          <div className="py-2 text-base text-muted-foreground">
            暂无盘中政策快讯：当前没有符合政策筛选条件的事件。普通财经新闻请查看“财经资讯”。
          </div>
        )}
        {state.kind === 'ready' && state.events.length > 0 && (
          <ul className="space-y-5">
            {state.events.map((e, i) => (
              <li key={`${e.ts}-${i}`} className="flex items-start gap-2 text-base leading-relaxed">
                <span className="shrink-0 font-mono text-sm text-muted-foreground">
                  {fmtTs(e.ts)}
                </span>
                <span className="min-w-0 flex-1">
                  <span className="block">{e.title}</span>
                  <span className="mt-0.5 flex items-center gap-1.5">
                    <Badge
                      variant="outline"
                      className={`text-[9px] ${directionClass(e.direction)}`}
                    >
                      {directionLabel(e.direction)}
                    </Badge>
                    {e.code && (
                      <span className="font-mono text-sm text-muted-foreground">{e.code}</span>
                    )}
                    {e.url && (
                      <a
                        className="inline-flex items-center gap-0.5 text-sm text-primary hover:underline"
                        href={safeHref(e.url)}
                        target="_blank"
                        rel="noopener noreferrer"
                      >
                        原文
                        <ExternalLink className="h-2.5 w-2.5" aria-hidden="true" />
                      </a>
                    )}
                  </span>
                </span>
              </li>
            ))}
          </ul>
        )}
      </CardContent>
    </Card>
  )
}

/** ISO/epoch 时间戳 → `HH:MM:SS`；不可解析原样返回。 */
// eslint-disable-next-line react-refresh/only-export-components -- 测试需要复用纯格式化函数。
export function fmtTs(ts: string): string {
  const d = new Date(ts)
  if (Number.isFinite(d.getTime())) {
    return d.toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
  }
  return ts
}
