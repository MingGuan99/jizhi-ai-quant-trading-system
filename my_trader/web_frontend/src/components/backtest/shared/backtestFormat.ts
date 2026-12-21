/** 回测展示格式权威；基础时间单位归一继续委托 lib/format。 */
import { normalizeTimestamp, cstDateKey } from '@/lib/format'

/** 回测进度用毫秒时长，保留四舍五入语义。 */
export function fmtDurationMs(ms: number): string {
  const seconds = Math.round(ms / 1000)
  if (seconds < 60) return `${seconds}s`
  const minutes = Math.floor(seconds / 60)
  const remainSec = seconds % 60
  return `${minutes}m${remainSec}s`
}

/** 图表年月按北京时间投影。 */
export const formatLocalYearMonth = (value: number) => {
  return cstDateKey(value).slice(0, 7)
}

/** 回测成交/事件时间兼容秒、毫秒、微秒、纳秒输入。 */
export function formatBacktestTimestamp(ts: number): string {
  const ms = normalizeTimestamp(ts)
  if (!ms) return '—'
  return new Date(ms).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
}

/** 图表月日按北京时间投影。 */
export const formatLocalMonthDay = (value: number) => {
  return cstDateKey(value).slice(5)
}
