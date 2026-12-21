import type { ReactNode } from 'react'
import { CircleAlert, PauseCircle } from 'lucide-react'
import type { Hold, HoldsData } from '@/lib/scheduledTasksHoldsApi'
import { fmtBeijing, type TimeValue } from './beijingTime'
import { fmtRemaining } from './holdTime'

const RANGE_LABEL = { scheduled_only: '仅定时业务批', all: '全部（含分钟级）' } as const

function who(hold: Hold): string {
  const webUser = hold.web_user ? `${hold.web_user}（本机 ${hold.operator}）` : hold.operator
  return webUser
}

/**
 * 人工停用横幅：有有效登记时常驻页顶，逐条列出对象、操作人、原因与剩余时长。
 * 登记文件读不出时不能当作「没有登记」：派发器按全范围暂停处理，横幅如实告警。
 *
 * `renderAction` 给每条登记挂「恢复 / 启用」直达按钮；按钮本身由调用方用写按钮封装提供，
 * 本组件只做呈现，不发请求。
 */
export function OperatorHoldBanner({
  holds,
  now,
  renderAction,
}: {
  holds: HoldsData | null
  now: TimeValue
  renderAction?: (hold: Hold) => ReactNode
}) {
  if (holds === null) return null
  if (!holds.readable) {
    return (
      <div
        role="alert"
        data-testid="hold-banner-unreadable"
        className="flex flex-wrap items-center gap-2 rounded-md border border-destructive/50 bg-destructive/10 px-3 py-2 text-xs"
      >
        <CircleAlert className="size-4 shrink-0" aria-hidden />
        <span className="sr-only">错误：</span>
        <span className="min-w-0 flex-1">
          人工停用登记不可读，派发已停止（按派发器全范围暂停处理）。须人工核对后修复或删除登记文件，
          期间无法在页面上暂停、恢复或禁用任务。
          {holds.unreadable_since ? `不可读自 ${fmtBeijing(holds.unreadable_since)}。` : ''}
        </span>
      </div>
    )
  }
  const entries = [...(holds.dispatcher ? [holds.dispatcher] : []), ...holds.tasks]
  if (entries.length === 0) return null
  return (
    <div
      role="status"
      data-testid="hold-banner"
      className="space-y-1.5 rounded-md border border-amber-500/50 bg-amber-500/10 px-3 py-2 text-xs"
    >
      <div className="flex items-center gap-2 font-medium">
        <PauseCircle className="size-4 shrink-0" aria-hidden />
        <span>人工停用 {entries.length} 项</span>
      </div>
      <ul className="space-y-1">
        {entries.map((hold) => (
          <li
            key={hold.hold_id}
            data-hold={hold.hold_id}
            className="flex flex-wrap items-center gap-x-2 gap-y-1"
          >
            <span className="font-medium">
              {hold.scope === 'dispatcher' ? '派发器' : hold.task}
            </span>
            {hold.scope === 'dispatcher' && hold.pause_range ? (
              <span className="text-muted-foreground">{RANGE_LABEL[hold.pause_range]}</span>
            ) : null}
            <span className="min-w-0 flex-1">
              {who(hold)}，{hold.reason}，
              <span title={`到期 ${fmtBeijing(hold.expires_at)}（北京时间）`}>
                剩 {fmtRemaining(hold.expires_at, now)}
              </span>
            </span>
            {renderAction ? renderAction(hold) : null}
          </li>
        ))}
      </ul>
    </div>
  )
}
