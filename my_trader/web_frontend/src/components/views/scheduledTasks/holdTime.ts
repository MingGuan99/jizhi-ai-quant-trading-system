/**
 * 人工停用登记的时间口径：剩余时长与到期时刻快捷项。
 *
 * 一律北京时间；到期时刻快捷项只产出带时区的时刻，不让人手输。
 * 「到下一交易日 24:00」前端无法可靠判定交易日，所以该项不带时刻（`expiresAt = null`），
 * 由后端按交易日历给出默认值（响应里 `expiry_defaulted` 为真）。
 */
import { beijingDay, instantMs, type TimeValue } from './beijingTime'

const MINUTE_MS = 60_000
const HOUR_MS = 3_600_000
const DAY_MS = 86_400_000
/** 收盘后：A 股 15:00 收盘，留 30 分钟余量，与注册业务窗口起点一致。 */
const AFTER_CLOSE = '15:30:00'

export type HoldScope = 'dispatcher' | 'task'
export type ExpiryChoiceId = 'one_hour' | 'after_close' | 'midnight' | 'next_trading_day'

export interface ExpiryChoice {
  id: ExpiryChoiceId
  label: string
  /** 带时区的 ISO 时刻；`null` 表示不传，由后端用默认到期。 */
  expiresAt: string | null
  /** 不可选时的原因（按钮置灰并显示）。 */
  disabledReason?: string
}

/** 剩余时长「3 小时 12 分」「1 天 2 小时」；已到期返回「已到期」，无法解析返回 `—`。 */
export function fmtRemaining(expiresAt: TimeValue, now: TimeValue): string {
  const end = instantMs(expiresAt)
  const current = instantMs(now)
  if (end === null || current === null) return '—'
  const left = end - current
  if (left <= 0) return '已到期'
  if (left < HOUR_MS) return `${Math.max(1, Math.ceil(left / MINUTE_MS))} 分钟`
  if (left < DAY_MS) {
    const hours = Math.floor(left / HOUR_MS)
    const minutes = Math.floor((left % HOUR_MS) / MINUTE_MS)
    return minutes > 0 ? `${hours} 小时 ${minutes} 分` : `${hours} 小时`
  }
  const days = Math.floor(left / DAY_MS)
  const hours = Math.floor((left % DAY_MS) / HOUR_MS)
  return hours > 0 ? `${days} 天 ${hours} 小时` : `${days} 天`
}

/** 到期时刻快捷项；派发器暂停上限 24 小时，快捷项都在上限内。 */
export function expiryChoices(scope: HoldScope, now: TimeValue): ExpiryChoice[] {
  const base = instantMs(now)
  if (base === null) return []
  const today = beijingDay(base)
  if (today === null) return []
  const closeMs = instantMs(`${today}T${AFTER_CLOSE}+08:00`)
  const midnightMs = (instantMs(`${today}T00:00:00+08:00`) ?? base) + DAY_MS
  const choices: ExpiryChoice[] = [
    { id: 'one_hour', label: '1 小时', expiresAt: new Date(base + HOUR_MS).toISOString() },
    {
      id: 'after_close',
      label: '到今日收盘后（15:30）',
      expiresAt: closeMs === null ? null : new Date(closeMs).toISOString(),
      ...(closeMs !== null && closeMs <= base ? { disabledReason: '今日收盘时点已过' } : {}),
    },
    { id: 'midnight', label: '到今日 24:00', expiresAt: new Date(midnightMs).toISOString() },
  ]
  if (scope === 'task') {
    choices.push({ id: 'next_trading_day', label: '到下一交易日 24:00', expiresAt: null })
  }
  return choices
}

/** 各范围的默认快捷项：与后端默认到期一致。 */
export const DEFAULT_EXPIRY: Record<HoldScope, ExpiryChoiceId> = {
  dispatcher: 'midnight',
  task: 'next_trading_day',
}
