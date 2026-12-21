/**
 * poolNewEntry.ts —— 「新入池」标记判定（SPEC §4.3 行内状态）
 *
 * 语义：`entered_at` 距「当前时间」足够近的行，视为**新入池**，行内渲染
 * 「新」徽章 + 左缘条，帮助用户在长名单里一眼定位刚进池的标的。
 *
 * 阈值取 **10 分钟**（`NEW_ENTRY_WINDOW_MS`）。理由：
 *   - 池产物多在盘前一次性生成；10 分钟窗口能覆盖「刚刷新出名单」的时段，
 *     又不至于把整批同时刻入池的行全标成「新」（那是池级产出时刻，不是逐条入池）。
 *   - 更大的窗口（如 30 分钟）在盘中浏览时几乎恒亮，退化为噪音。
 *
 * 时区纪律（与 `poolTime.ts` 一致）：后端 `entered_at` 是 `now_cn()` 口径的
 * **CST 墙上时间**字符串（`YYYY-MM-DDTHH:mm:ss` 或空格分隔）。本模块**不做**
 * 裸 `Date.parse`（会把无时区的字符串按本机时区解释，跨时区机器结果漂移），
 * 而是复用 `poolTime.parsePoolStamp`：无偏移按 UTC+8、带偏移先换算，保证判定
 * 与运行机器时区无关。
 */

import { parsePoolStamp } from './poolTime'

/** 「新入池」时间窗（10 分钟） */
export const NEW_ENTRY_WINDOW_MS = 10 * 60 * 1000

/** 折算出「新」标记的刻度桶（30s）：避免每秒重算导致整表重渲 */
export const NEW_ENTRY_BUCKET_MS = 30_000

/**
 * 把 CST 墙上时间字符串解析为 epoch 毫秒。
 *
 * @param value `YYYY-MM-DDTHH:mm:ss` / `YYYY-MM-DD HH:mm:ss`（可带毫秒/时区后缀）
 * @returns epoch 毫秒；仅日期或无法解析返回 `null`（仅日期不参与「新入池」判定）
 */
export function parseStampMs(value: string | null | undefined): number | null {
  const parsed = parsePoolStamp(value)
  return parsed?.hasTime ? parsed.ms : null
}

/**
 * 由当前时刻派生「新入池」下界（含桶对齐，避免每 tick 变化的抖动）。
 *
 * @param nowMs 当前毫秒（来自表级 `nowMs` state，非渲染期 `Date.now()`）
 */
export function newEntrySinceMs(nowMs: number): number {
  const bucketStart = Math.floor(nowMs / NEW_ENTRY_BUCKET_MS) * NEW_ENTRY_BUCKET_MS
  return bucketStart - NEW_ENTRY_WINDOW_MS
}

/**
 * 判定某行是否「新入池」。
 *
 * @param enteredAt 逐条入池时刻（CST 墙上时间）；缺失/不可解析 → 不标新
 * @param sinceMs   下界（`newEntrySinceMs(nowMs)`）
 */
export function isNewEntry(enteredAt: string | null | undefined, sinceMs: number): boolean {
  const ms = parseStampMs(enteredAt)
  if (ms == null) return false
  return ms >= sinceMs
}
