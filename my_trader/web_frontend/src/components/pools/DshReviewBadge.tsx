// DSH 中级池评审状态角标（《前端UI与DSH集成接缝_SPEC_20260828.md》裁-C）。
// 只读消费 17:30 dsh_midpool_review 任务的心跳（/api/pools/dsh_review_status），
// 不拉评审全文；缺心跳 / 拉取失败 / 非最近一期心跳一律灰色（「无评审记录」/
// 「评审未更新」），不打断股票池主流程（日期口径与新鲜度判定见 dshReviewStatus.ts）。

import { useEffect, useState } from 'react'
import { Bot } from 'lucide-react'
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip'
import { fetchDshReviewStatus } from '@/components/pools/poolApi'
import { formatReviewYmd, latestReviewYmdCst, normalizeReviewYmd } from '@/components/pools/dshReviewStatus'
import type { DshReviewStatus } from '@/components/pools/poolTypes'

const STATE_STYLE: Record<string, { text: string; cls: string }> = {
  ok: { text: 'AI 评审完成', cls: 'text-up border-up/40 bg-up/10' },
  failed: { text: 'AI 评审失败', cls: 'text-destructive border-destructive/40 bg-destructive/10' },
  skipped: { text: 'AI 评审跳过', cls: 'text-muted-foreground border-muted bg-muted/30' },
  running: { text: 'AI 评审中', cls: 'text-amber-600 border-amber-500/40 bg-amber-500/10' },
  unknown: { text: '无评审记录', cls: 'text-muted-foreground border-muted bg-muted/30' },
}

const DEFAULT_TOOLTIP = 'DSH 中级池评审（17:30 任务）心跳状态'

const REFRESH_MS = 60_000

export interface DshReviewBadgeProps {
  /** 当前时刻；仅测试注入固定时钟，生产不传（每次刷新取真实时间）。 */
  now?: Date
}

export function DshReviewBadge({ now }: DshReviewBadgeProps = {}) {
  const [status, setStatus] = useState<DshReviewStatus | null>(null)

  useEffect(() => {
    let alive = true
    const load = () => {
      fetchDshReviewStatus()
        .then((s) => {
          if (alive) setStatus(s)
        })
        .catch(() => {
          if (alive) setStatus(null)
        })
    }
    load()
    const timer = window.setInterval(load, REFRESH_MS)
    return () => {
      alive = false
      window.clearInterval(timer)
    }
  }, [])

  // 心跳 date 生产口径是 yyyyMMdd（ps1 Get-Date -Format），旧实现按 ISO slice(5)
  // 把 20261008 显示成「008」。归一化后只在「最近一期」按真实状态呈现；过期心跳
  // 不按当日失败呈现，但 tooltip 保留最近一次心跳明细（不隐藏事实）。
  const heartbeatYmd = normalizeReviewYmd(status?.date)
  const hasHeartbeat = Boolean(status && status.state !== 'unknown' && heartbeatYmd)
  const isCurrent = hasHeartbeat && heartbeatYmd === latestReviewYmdCst(now)
  const style = isCurrent && status ? (STATE_STYLE[status.state] ?? STATE_STYLE.unknown) : STATE_STYLE.unknown

  let label = '评审状态未知'
  let tooltip = DEFAULT_TOOLTIP
  if (status) {
    if (isCurrent) {
      label = `${style.text} · ${formatReviewYmd(heartbeatYmd).slice(5)}`
      tooltip = status.note || DEFAULT_TOOLTIP
    } else if (hasHeartbeat) {
      // 过期心跳不当日失败/完成：中性「评审未更新」+ 最近一次心跳日期，明细留 tooltip。
      const lastStateText = STATE_STYLE[status.state]?.text ?? STATE_STYLE.unknown.text
      const lastNote = status.note ? `：${status.note}` : ''
      label = `评审未更新 · ${formatReviewYmd(heartbeatYmd).slice(5)}`
      tooltip = `最近心跳 ${formatReviewYmd(heartbeatYmd)} · ${lastStateText}${lastNote}（非最近一期）`
    } else {
      label = STATE_STYLE.unknown.text
      tooltip = status.note || DEFAULT_TOOLTIP
    }
  }

  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <span
          data-testid="dsh-review-badge"
          className={`inline-flex items-center gap-1 rounded border px-1.5 py-0.5 text-[11px] ${style.cls}`}
        >
          <Bot className="h-3 w-3" />
          <span>{label}</span>
        </span>
      </TooltipTrigger>
      <TooltipContent>{tooltip}</TooltipContent>
    </Tooltip>
  )
}
