import { cstDateKey } from '@/lib/format'
/**
 * 20260722 专项 P3-1：默认回测区间 / 默认标的共享工具。
 *
 * 背景：主向导草稿（useBacktestDrafts）用动态「近一年」区间，而
 * ScheduledBacktestPanel 硬编码 '2024-01-01'/'2024-06-30' 并随时间陈旧。
 * 提升为共享工具，两处（及未来任何表单）同一默认值语义。
 */

/** 默认回测区间滚动为「近一年」（调用方在模块加载或表单打开时计算一次即可）.
 * I1-018 (2026-08-17): 改用本地时区日界 —— toISOString 是 UTC，北京时间
 * 0:00-7:59 打开表单会把 end_date 取成昨天；与 TradesTable 的 Asia/Shanghai
 * 展示口径对齐。
 * I1-204 (2026-08-17 盲核): 旧实现 getFullYear/getMonth/getDate 仍走浏览器本地
 * 时区（非中国时区/系统 UTC 用户相对北京日界仍差一天），注释口径不成立 ——
 * 显式按 Asia/Shanghai 日界格式化。 */
export function defaultDateRange(): { start_date: string; end_date: string } {
  const end_date = cstDateKey(Date.now())
  const [year, month, day] = end_date.split('-').map(Number)
  const start = new Date(Date.UTC(year - 1, month - 1, day))
  return { start_date: cstDateKey(start.getTime()), end_date }
}

/** 默认标的（主向导草稿与定时面板历史双处硬编码，收敛单点） */
export const DEFAULT_SYMBOL = '600519.SH'
