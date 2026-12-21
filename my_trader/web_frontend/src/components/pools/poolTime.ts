/**
 * poolTime.ts —— 入池时间格式化与兜底判定
 *
 * SPEC `docs/股票池界面前端优化设计_SPEC_20260918.md` §3.3。
 *
 * 统一口径（2026-12-08 用户裁决）：
 *  - 股票池的「入池时间」一律显示**北京时间（Asia/Shanghai）**的完整日期与时间
 *    `YYYY-MM-DD HH:mm:ss`，不再按「是否今日」省略日期；
 *  - 后端 `entered_at` 由 `now_cn()` 写入，通常为 `YYYY-MM-DDTHH:mm:ss+08:00`；
 *    历史数据也可能出现无偏移的 CST 墙上时间、`Z`/`+00:00` 等偏移。无偏移按北京时间
 *    解释，带偏移先换算到北京时间；**禁止**把无偏移字符串交给 `Date.parse` 按本机时区
 *    解释（本机为美国时区，会整体偏移）；
 *  - 仅记录到日的 `entered_at`（mt/st 常驻层的生效日语义）：显示
 *    `≈ YYYY-MM-DD 00:00:00`，hover 明示「时间为当日 00:00:00 占位」，不宣称精确；
 *  - 无逐条入池时间时回退池级 `generated_at`，并加 `≈` 前缀 + hover 说明。
 *
 * 后端 `entered_at` 与 `generated_at` 语义不同：前者是真实入池时刻，后者是
 * **产物生成时刻**（整批同时刻）。二者相等（或同一时刻的不同写法）判疑似兜底。
 */

export interface EnteredAtView {
  /** 完整北京时间 `YYYY-MM-DD HH:mm:ss`；无法判定为 '--' */
  text: string
  /** true → 渲染时加 '≈' 前缀 + hover 说明 */
  approximate: boolean
  /** hover 说明；始终带北京时间时区口径 */
  title?: string
}

/** 疑似兜底（非逐条真实入池时刻）时的 hover 说明 */
const APPROX_TITLE = '该池未记录逐条入池时间，此为整批产出时刻'
/** 仅日期记录时的 hover 说明 */
const DATE_ONLY_TITLE = '原始记录仅精确到日，时间按当日 00:00:00 占位'
/** 时区口径说明（所有单元格 hover 都带） */
const TZ_TITLE = '北京时间（Asia/Shanghai）'

/** 北京时间固定 UTC+8（无夏令时） */
const CST_OFFSET_MS = 8 * 60 * 60 * 1000

/**
 * `YYYY-MM-DD` 或 `YYYY-MM-DD[ T]HH:mm:ss[.fraction][Z|±HH:mm|±HHmm]`。
 * 时区后缀缺省 = 北京时间（不是本机时区）。
 */
const POOL_STAMP_RE =
  /^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2}):(\d{2})(?:\.\d+)?(Z|[+-]\d{2}:?\d{2})?)?$/

interface ParsedPoolStamp {
  /** epoch 毫秒 */
  ms: number
  /** 是否带时分秒（false = 仅日期） */
  hasTime: boolean
}

function pad2(value: number): string {
  return String(value).padStart(2, '0')
}

/** 把 epoch 毫秒格式化为北京时间 `YYYY-MM-DD HH:mm:ss`（不读本机时区） */
export function formatBeijingTimestamp(ms: number): string {
  const d = new Date(ms + CST_OFFSET_MS)
  return (
    `${d.getUTCFullYear()}-${pad2(d.getUTCMonth() + 1)}-${pad2(d.getUTCDate())} `
    + `${pad2(d.getUTCHours())}:${pad2(d.getUTCMinutes())}:${pad2(d.getUTCSeconds())}`
  )
}

function parseOffsetMs(zone: string): number {
  if (zone === 'Z') return 0
  const sign = zone.startsWith('-') ? -1 : 1
  const compact = zone.slice(1).replace(':', '')
  const hours = Number(compact.slice(0, 2))
  const minutes = Number(compact.slice(2, 4) || 0)
  if (!Number.isFinite(hours) || !Number.isFinite(minutes)) return Number.NaN
  return sign * (hours * 60 + minutes) * 60_000
}

/**
 * 解析池时间字符串为 epoch 毫秒。
 *
 * - 无偏移：按北京时间解释；
 * - `+08:00` / `Z` / `+0000`：按给定偏移换算；
 * - 仅日期：按北京时间当日 00:00:00 解析（`hasTime=false` 供调用方加占位说明）。
 *
 * @returns 无法解析返回 null
 */
export function parsePoolStamp(
  value: string | null | undefined,
): ParsedPoolStamp | null {
  if (!value) return null
  const match = POOL_STAMP_RE.exec(value.trim())
  if (!match) return null
  const [, y, mo, d, hh, mm, ss, zone] = match
  const year = Number(y)
  const month = Number(mo)
  const day = Number(d)
  const hasTime = hh != null
  const hour = Number(hh ?? 0)
  const minute = Number(mm ?? 0)
  const second = Number(ss ?? 0)
  if (
    month < 1 || month > 12
    || day < 1 || day > 31
    || hour > 23 || minute > 59 || second > 59
  ) {
    return null
  }
  const utcLike = Date.UTC(year, month - 1, day, hour, minute, second)
  if (!Number.isFinite(utcLike)) return null
  // Date.UTC 会把 2 月 30 日之类归一化到下月；回读校验拒绝这种输入。
  const check = new Date(utcLike)
  if (
    check.getUTCFullYear() !== year
    || check.getUTCMonth() !== month - 1
    || check.getUTCDate() !== day
  ) {
    return null
  }
  const offsetMs = zone ? parseOffsetMs(zone) : CST_OFFSET_MS
  if (!Number.isFinite(offsetMs)) return null
  return { ms: utcLike - offsetMs, hasTime }
}

/** 解析为 epoch 毫秒（仅日期按北京时间零点）；无法解析返回 null。 */
export function parsePoolTimestamp(value: string | null | undefined): number | null {
  return parsePoolStamp(value)?.ms ?? null
}

function withTz(title: string | undefined): string {
  return title ? `${title}；${TZ_TITLE}` : TZ_TITLE
}

/**
 * 入池时间视图。
 *
 * @param enteredAt        本行 entered_at（可能为 null/undefined）
 * @param poolGeneratedAt  池级 generated_at（node.generated_at）
 */
export function formatEnteredAt(
  enteredAt: string | null | undefined,
  poolGeneratedAt: string | null | undefined,
): EnteredAtView {
  const own = parsePoolStamp(enteredAt)
  const pool = parsePoolStamp(poolGeneratedAt)

  if (own) {
    const text = formatBeijingTimestamp(own.ms)
    if (!own.hasTime) {
      return { text, approximate: true, title: withTz(DATE_ONLY_TITLE) }
    }
    // 逐条时刻恰等于池级产出时刻（按瞬间比较，兼容不同时区写法）→ 疑似兜底
    const approximate = Boolean(pool && pool.hasTime && pool.ms === own.ms)
    return {
      text,
      approximate,
      title: withTz(approximate ? APPROX_TITLE : undefined),
    }
  }

  // 无逐条入池时间，但有池级产出时刻 → 回退显示并标 ≈
  if (pool) {
    return {
      text: formatBeijingTimestamp(pool.ms),
      approximate: true,
      title: withTz(pool.hasTime ? APPROX_TITLE : DATE_ONLY_TITLE),
    }
  }

  // 二者皆缺 → 不冒充时间
  return { text: '--', approximate: false, title: TZ_TITLE }
}
