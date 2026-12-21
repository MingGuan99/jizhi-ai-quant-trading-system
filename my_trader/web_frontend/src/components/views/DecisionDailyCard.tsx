import { useEffect, useState } from 'react'
import { ExternalLink, Newspaper } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { ReportDocument } from './ReportDocument'
import { apiUrl } from '@/lib/auth'

/**
 * R11 ⚖B-7（2026-09-24 裁决「做 v1」）：首页「今日决策日报」卡片。
 *
 * 消费**既有**端点 ``GET /api/intel/morning``（晨报批产出的研究产物，只读），
 * 以卡片形态展示要点 + 时间戳 + 全文入口。**不新造端点、不新造数据源**。
 *
 * 诚实降级（本仓反复强调的口径）：
 * - 端点不可达 / 非 2xx ⇒ 明说「数据不可用」，**不展示历史或占位内容**；
 * - ``exists=false``（晨报批尚未产出）⇒ 明说「暂无」，不装作有数据。
 */

interface MorningReport {
  date: string | null
  path: string | null
  exists: boolean
  markdown: string
}

type State =
  | { kind: 'loading' }
  | { kind: 'ready'; report: MorningReport; fetchedAt: number }
  | { kind: 'error' }

const MAX_HIGHLIGHTS = 6
const MAX_HIGHLIGHT_CHARS = 160

/** 从晨报 markdown 抽取要点：优先项目符号行，无则以首个非标题行兜底。 */
// eslint-disable-next-line react-refresh/only-export-components -- 测试需要复用纯解析函数。
export function extractHighlights(markdown: string, max = MAX_HIGHLIGHTS): string[] {
  const lines = markdown
    .split(/\r?\n/)
    .map((l) => l.trim())
    .filter(Boolean)
  const bullets = lines
    .filter((l) => /^[-*•]\s+/.test(l))
    .map((l) => l.replace(/^[-*•]\s+/, '').trim())
    .filter(Boolean)
  const picked = bullets.length > 0 ? bullets : lines.filter((l) => !l.startsWith('#'))
  return picked
    .slice(0, Math.max(1, max))
    .map((l) => (l.length > MAX_HIGHLIGHT_CHARS ? `${l.slice(0, MAX_HIGHLIGHT_CHARS)}…` : l))
}

function fmtClock(ms: number): string {
  const d = new Date(ms)
  return Number.isFinite(d.getTime())
    ? d.toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
    : '—'
}

export function DecisionDailyCard({ fullPage = false }: { fullPage?: boolean }) {
  const [state, setState] = useState<State>({ kind: 'loading' })

  useEffect(() => {
    let cancelled = false
    async function load() {
      try {
        // 既有端点（公开只读研究产物）；方法默认 GET
        const res = await fetch(apiUrl('/api/intel/morning'), {
          method: 'GET',
          credentials: 'include',
        })
        if (cancelled) return
        if (!res.ok) {
          setState({ kind: 'error' })
          return
        }
        const report = (await res.json()) as MorningReport
        if (cancelled) return
        if (
          !report ||
          typeof report !== 'object' ||
          typeof report.exists !== 'boolean' ||
          typeof report.markdown !== 'string'
        ) {
          // 载荷形态异常一律当「不可用」，不放行半截数据
          setState({ kind: 'error' })
          return
        }
        setState({ kind: 'ready', report, fetchedAt: Date.now() })
      } catch {
        if (!cancelled) setState({ kind: 'error' })
      }
    }
    void load()
    const timer = window.setInterval(() => { if (document.visibilityState === 'visible') void load() }, 60_000)
    return () => {
      window.clearInterval(timer)
      cancelled = true
    }
  }, [])

  return (
    <Card data-testid="decision-daily-card" className={fullPage ? "min-h-full rounded-none border-0 shadow-none" : undefined}>
      <CardHeader className="space-y-1 p-3">
        <div className="flex items-center gap-2">
          <Newspaper className="h-3.5 w-3.5 text-primary" aria-hidden="true" />
          <CardTitle className="text-sm">决策日报</CardTitle>
          {state.kind === 'ready' && state.report.exists && (
            <span className="font-mono text-[10px] text-muted-foreground">
              {state.report.date ?? '日期未知'} · 读取于 {fmtClock(state.fetchedAt)}
            </span>
          )}
          {state.kind === 'ready' && state.report.exists && (
            <a
              className="ml-auto inline-flex items-center gap-1 text-[10px] text-primary hover:underline"
              href={apiUrl('/api/intel/morning/page')}
              target="_blank"
              rel="noopener noreferrer"
            >
              查看全文
              <ExternalLink className="h-3 w-3" aria-hidden="true" />
            </a>
          )}
        </div>
      </CardHeader>
      <CardContent className="p-3 pt-0">
        {state.kind === 'loading' && (
          <div className="py-2 text-sm text-muted-foreground">加载中…</div>
        )}
        {state.kind === 'error' && (
          <div className="py-2 text-sm text-muted-foreground">
            决策日报数据不可用：无法从后端读取（不展示历史或占位内容）。
          </div>
        )}
        {state.kind === 'ready' && !state.report.exists && (
          <div className="py-2 text-sm text-muted-foreground">
            暂无决策日报：报告尚未生成，可稍后刷新。
          </div>
        )}
        {state.kind === 'ready' && state.report.exists && (
          fullPage ? <ReportDocument markdown={state.report.markdown} /> : <Highlights markdown={state.report.markdown} />
        )}
      </CardContent>
    </Card>
  )
}

function Highlights({ markdown }: { markdown: string }) {
  const points = extractHighlights(markdown)
  if (points.length === 0) {
    return (
      <div className="py-2 text-sm text-muted-foreground">
        决策日报为空：报告文件存在但无要点内容。
      </div>
    )
  }
  return (
    <ul className="space-y-1">
      {points.map((p, i) => (
        <li key={`${i}-${p}`} className="flex gap-1.5 text-sm leading-snug">
          <span className="text-primary" aria-hidden="true">
            •
          </span>
          <span>{p}</span>
        </li>
      ))}
    </ul>
  )
}
