/**
 * 计划任务页的时刻格式化：一律北京时间。
 *
 * 宿主机系统时区不是北京时间，台账槽位编号却带 `+08:00`；这里固定 `Asia/Shanghai`，
 * 不读浏览器本地时区。不带时区标记的时刻按北京时间解释（与后端 `parse_iso_cn` 同口径）。
 */

const PARTS = new Intl.DateTimeFormat('en-CA', {
  timeZone: 'Asia/Shanghai',
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hourCycle: 'h23',
})
const HAS_ZONE = /(Z|[+-]\d{2}:?\d{2})$/i
const DATE_ONLY = /^\d{4}-\d{2}-\d{2}$/
const DAY_MS = 86_400_000

export type TimeValue = string | number | Date | null | undefined
export type TimeStyle = 'time' | 'hm' | 'datetime' | 'mdhm'

function toDate(value: TimeValue): Date | null {
  if (value == null || value === '') return null
  let date: Date
  if (typeof value === 'string') {
    const text = value.trim()
    if (DATE_ONLY.test(text)) date = new Date(`${text}T00:00:00+08:00`)
    else date = new Date(HAS_ZONE.test(text) ? text : `${text}+08:00`)
  } else {
    date = new Date(value)
  }
  return Number.isNaN(date.getTime()) ? null : date
}

interface Parts {
  year: string
  month: string
  day: string
  hour: string
  minute: string
  second: string
}

function parts(value: TimeValue): Parts | null {
  const date = toDate(value)
  if (!date) return null
  const out: Record<string, string> = {}
  for (const part of PARTS.formatToParts(date)) out[part.type] = part.value
  return out as unknown as Parts
}

/** 时刻的毫秒值；无法解析返回 null。 */
export function instantMs(value: TimeValue): number | null {
  return toDate(value)?.getTime() ?? null
}

/** 北京时间格式化；无法解析时返回 `—`，不猜。 */
export function fmtBeijing(value: TimeValue, style: TimeStyle = 'datetime'): string {
  const p = parts(value)
  if (!p) return '—'
  if (style === 'time') return `${p.hour}:${p.minute}:${p.second}`
  if (style === 'hm') return `${p.hour}:${p.minute}`
  if (style === 'mdhm') return `${p.month}-${p.day} ${p.hour}:${p.minute}`
  return `${p.year}-${p.month}-${p.day} ${p.hour}:${p.minute}:${p.second}`
}

/** 北京时间的业务日 `YYYY-MM-DD`。 */
export function beijingDay(value: TimeValue): string | null {
  const p = parts(value)
  return p ? `${p.year}-${p.month}-${p.day}` : null
}

/** 北京时间当日已过的分钟数，用于时间线定位。 */
export function beijingMinuteOfDay(value: TimeValue): number | null {
  const p = parts(value)
  return p ? Number(p.hour) * 60 + Number(p.minute) : null
}

/** 从观测时刻起向前数的北京业务日（含当日），供时间线切换。 */
export function recentBeijingDays(now: TimeValue, count: number): string[] {
  const base = instantMs(now)
  if (base === null) return []
  const days: string[] = []
  for (let offset = 0; offset < count; offset += 1) {
    const day = beijingDay(base - offset * DAY_MS)
    if (day) days.push(day)
  }
  return days
}

/** 相对时长「3 秒前」；配合绝对时刻的悬停提示使用。 */
export function fmtAge(seconds: number | null | undefined): string {
  if (typeof seconds !== 'number' || !Number.isFinite(seconds) || seconds < 0) return '—'
  if (seconds < 60) return `${Math.floor(seconds)} 秒前`
  if (seconds < 3600) return `${Math.floor(seconds / 60)} 分钟前`
  if (seconds < 86_400) return `${Math.floor(seconds / 3600)} 小时前`
  return `${Math.floor(seconds / 86_400)} 天前`
}

/** 下次计划：同一业务日记「今」，次日记「明」，其余给月日。 */
export function fmtPlanned(value: TimeValue, now: TimeValue): string {
  const target = beijingDay(value)
  const today = beijingDay(now)
  if (!target) return '—'
  const hm = fmtBeijing(value, 'hm')
  if (today && target === today) return `今 ${hm}`
  const nowMs = instantMs(now)
  if (nowMs !== null && target === beijingDay(nowMs + DAY_MS)) return `明 ${hm}`
  return fmtBeijing(value, 'mdhm')
}
