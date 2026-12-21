import { ORDER_STATUS_ALIASES } from '@/types/wire-generated'

/**
 * 严格解析用户文本输入为有限数字。
 *
 * 与 `parseFloat` 的差别：parseFloat 是"贪心"解析器，会接受 `"100,50"`（停在逗号 → 100）、
 * `"100.50.25"`（截断到第二个小数点 → 100.5）、`"100abc"`（截断尾部 → 100）等**静默截断**
 * 输入；在金融终端的下单/改单/价格场景下，这种静默行为会让用户以为提交了 A 实际提交了 B，
 * 是真金白银错单的根因。本函数：
 *   - 先 trim 去空白；空串 → NaN
 *   - 用 `Number()` 严格解析（不接受任何非数字尾部 / 多余小数点 / 区域逗号）
 *   - 非有限值（NaN / Infinity）→ NaN
 *
 * 调用方应 `Number.isFinite(result)` 校验后再使用，与既有 `parseFloat + Number.isFinite` 的
 * 校验链兼容，只是把"宽松接受"换成"严格拒绝"。
 *
 * 测试覆盖参见 `format.test.ts` 的 parseNumberInput 用例。
 */
export function parseNumberInput(s: string): number {
  const trimmed = s.trim()
  if (trimmed === '') return NaN
  const n = Number(trimmed)
  return Number.isFinite(n) ? n : NaN
}

export function decimalsFromTickSize(tickSize: number): number {
  if (!isFinite(tickSize) || tickSize <= 0) return 3
  const d = -Math.floor(Math.log10(tickSize))
  return Math.max(0, Math.min(d, 8))
}

function safeToFixed(v: number, d: number): string {
  const factor = 10 ** d
  return (Math.round(v * factor) / factor).toFixed(d)
}

export function fmt(v: number | undefined | null, decimals: number = 3): string {
  if (v == null || !isFinite(v)) return '—'
  return safeToFixed(v, decimals)
}

export function fmtChange(v: number | null | undefined): string {
  if (v == null || !isFinite(v)) return '—'
  const sign = v > 0 ? '+' : ''
  const arrow = v > 0 ? '▲' : v < 0 ? '▼' : ''
  return sign + safeToFixed(v, 2) + arrow
}

export function fmtPct(v: number | undefined | null): string {
  if (v == null || !isFinite(v)) return '—'
  const sign = v > 0 ? '+' : ''
  const arrow = v > 0 ? '▲' : v < 0 ? '▼' : ''
  return `${sign}${safeToFixed(v, 2)}%${arrow}`
}

export function fmtPnl(v: number): string {
  if (!isFinite(v)) return '—'
  return (v > 0 ? '+' : '') + safeToFixed(v, 2)
}

export function fmtVol(v: number | undefined | null): string {
  if (v == null || !isFinite(v)) return '—'
  if (v >= 10_000) return safeToFixed(v / 10_000, 1) + '万'
  return String(Math.round(v))
}

export function fmtAmt(v: number | undefined | null): string {
  if (v == null || !isFinite(v)) return '—'
  if (v >= 1e8) return safeToFixed(v / 1e8, 2) + '亿'
  if (v >= 1e4) return safeToFixed(v / 1e4, 2) + '万'
  return safeToFixed(v, 0)
}

/**
 * 人民币金额精确格式化（千分位 + 固定两位小数 + ¥ 前缀）。
 * 与 fmtAmt（万/亿缩写，面向行情/成交额概览）互补：账户权益/可用/盈亏等
 * 需要「分毫不差」读数的场景一律走本函数，禁止各组件内联 toLocaleString。
 * signed=true 时正数带前导 +（盈亏口径）。
 */
export function fmtCny(v: number | undefined | null, opts?: { signed?: boolean }): string {
  if (v == null || !isFinite(v)) return '—'
  const core = v.toLocaleString('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 2 })
  return (opts?.signed && v > 0 ? '+' : '') + '¥' + core
}

export function fmtTime(ns: number | undefined | null): string {
  if (ns == null || !Number.isFinite(ns)) return '—'
  const ms = normalizeTimestamp(ns)
  if (!isFinite(ms) || ms <= 0) return '—'
  const d = new Date(ms)
  return d.toLocaleTimeString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
}

export function nsToDate(ns: number | undefined | null): Date | null {
  if (ns == null || !Number.isFinite(ns)) return null
  const ms = normalizeTimestamp(ns)
  if (!isFinite(ms) || ms <= 0) return null
  return new Date(ms)
}

export function normalizeTimestamp(ts: number): number {
  if (!Number.isFinite(ts) || ts <= 0) return 0
  // 四档归一到毫秒（调用方 `new Date(ms)` 依赖此契约；与 analytics.ts 同源）。
  // 旧实现 >1e15 一律 /1e6 会把微秒(μs≈1.7e15)误判为纳秒，结果错 1000 倍。
  if (ts > 1e16) return ts / 1e6   // 纳秒 → 毫秒
  if (ts > 1e15) return ts / 1e3   // 微秒 → 毫秒
  if (ts > 1e12) return ts          // 毫秒
  return ts * 1000                  // 秒 → 毫秒
}

/**
 * 转义 `&` `<>` `"` `'` 五个字符 (OWASP 推荐). 不在 React 中用 (React 自身
 * 已 escape), 仅用于拼 HTML 字符串场景 (如 ECharts tooltip formatter,
 * tooltip 以 innerHTML 渲染, 未转义插值即存储型 XSS).
 * 安全审计修复 (2026-07-18): 从 BaselineTrendPanel 本地实现提升为共享工具.
 */
export function escapeHtml(s: string): string {
  return String(s)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;')
}

const SIDE_LABEL_MAP: Record<string, string> = {
  BUY: '买入', SELL: '卖出', LONG: '多头', SHORT: '空头',
  BUY_LONG: '买多', SELL_SHORT: '卖空',
}
export function getSideLabel(side: string): string {
  return SIDE_LABEL_MAP[side] || side
}

// 与后端 OrderEventType (schemas.py) 严格对齐；权威拼写见 types/wire-generated.ts
// （CANCELED 单 L；CANCELLED / NEW 等历史别名由 ORDER_STATUS_ALIASES 归一化）
const STATUS_LABEL_MAP: Record<string, string> = {
  NEW: '新建',
  SUBMITTED: '已报',
  ACCEPTED: '已接受',
  REJECTED: '废单',
  CANCELED: '已撤',
  PARTIALLY_FILLED: '部成',
  FILLED: '已成',
  EXPIRED: '过期',
}
export function statusLabel(s: string): string {
  // 先用 wire 权威别名归一化（NEW→SUBMITTED、CANCELLED→CANCELED），再查中文映射
  const normalized = ORDER_STATUS_ALIASES[s] ?? s
  return STATUS_LABEL_MAP[normalized] || normalized
}

const NAME_MAP: Record<string, string> = {
  '600000.SH': '浦发银行',
  '600036.SH': '招商银行',
  '600519.SH': '贵州茅台',
  '600887.SH': '伊利股份',
  '601318.SH': '中国平安',
  '000001.SZ': '平安银行',
  // UX 巡检 2026-08-06: 默认自选股 (lib/watchlist.ts DEFAULT_WATCHLIST) 成员,
  // 缺失时名称列兜底显示代码本身.
  '000333.SZ': '美的集团',
  '000858.SZ': '五粮液',
  '300750.SZ': '宁德时代',
}

/**
 * 全市场合约名称表（代码 → 中文简称）。
 *
 * 首屏数据加载（`lib/initialData.ts`）取回名称表后登记（来源 `/api/instruments/list`，
 * 全市场五千余只）。此前 `getInstrumentName` 只认下方 9 只的内置表，其余标的在所有
 * 未显式传 `dynamicNames` 的调用点一律显示代码本身（2026-12-04 现场：股票池名称列
 * 全是代码）。名称表后端未核实时会用代码占位（name === id），这类条目不登记。
 */
const REGISTERED_NAMES = new Map<string, string>()

export function registerInstrumentNames(
  entries: Iterable<{ id: string; name?: string | null }>,
  opts?: { replace?: boolean },
): void {
  if (opts?.replace) REGISTERED_NAMES.clear()
  for (const { id, name } of entries) {
    const trimmed = typeof name === 'string' ? name.trim() : ''
    if (id && trimmed && trimmed !== id) REGISTERED_NAMES.set(id, trimmed)
  }
}

export function getInstrumentName(id: string, quoteName?: string | null, dynamicNames?: Record<string, string> | Map<string, { id: string; name: string; market: string }> | null): string {
  // 优先使用动态传入的名称映射（来自 store 的 instruments Map）
  if (dynamicNames) {
    if (dynamicNames instanceof Map) {
      const inst = dynamicNames.get(id)
      if (inst?.name) return inst.name
    } else if (dynamicNames[id]) {
      return dynamicNames[id]
    }
  }

  // 其次使用已登记的全市场名称表
  const registered = REGISTERED_NAMES.get(id)
  if (registered) return registered

  // 再次使用内置 NAME_MAP（名称表未加载时的首屏兜底）
  if (NAME_MAP[id]) return NAME_MAP[id]

  // 最后使用 quote 中携带的名称
  if (quoteName && quoteName.trim()) return quoteName.trim()
  
  // 都没有则返回 ID 本身
  return id
}

export function fmtDuration(seconds: number): string {
  if (!isFinite(seconds) || seconds < 0) return '—'
  const h = Math.floor(seconds / 3600)
  const m = Math.floor((seconds % 3600) / 60)
  const s = Math.floor(seconds % 60)
  if (h > 0) return `${h}h${m}m`
  if (m > 0) return `${m}m${s}s`
  return `${s}s`
}

export function fmtBytes(bytes: number): string {
  if (!isFinite(bytes) || bytes < 0) return '—'
  if (bytes >= 1e9) return (bytes / 1e9).toFixed(1) + ' GB'
  if (bytes >= 1e6) return (bytes / 1e6).toFixed(1) + ' MB'
  if (bytes >= 1e3) return (bytes / 1e3).toFixed(1) + ' KB'
  return bytes + ' B'
}

export function fmtLatency(ns: number): string {
  if (!isFinite(ns) || ns < 0) return '—'
  if (ns >= 1e6) return (ns / 1e6).toFixed(1) + ' ms'
  if (ns >= 1e3) return (ns / 1e3).toFixed(1) + ' μs'
  return ns + ' ns'
}

export function copyToClipboard(text: string): boolean {
  try {
    navigator.clipboard.writeText(text).catch(() => {})
    return true
  } catch {
    return false
  }
}

// 非沪市后缀集合 —— 与后端 `a_share_market_rules._SUFFIX_EXCHANGE` 的「非 SH」
// 分支**逐项对齐**（SZ/SZSE/XSHE/BJ/BSE）：多收或漏收都会造成跨语言判据分叉
// （第四批盲审 P3：多收 `BJE` 时 `688001.BJE` 前端判非 STAR 而后端判 STAR）。
const NON_SSE_SUFFIXES = new Set(['SZ', 'SZSE', 'XSHE', 'BJ', 'BSE'])

/**
 * 是否科创板标的（688 股票 + 689 存托凭证）—— 与后端
 * `a_share_market_rules.is_sse_star_instrument` 同构的前端唯一判定。
 *
 * R4-FRONT-2（第四批独立审计 2026-09-29）：旧实现只看 `split('.')[0]` 前缀、
 * 不看 venue 也不 trim —— `688001.SZ`/`688001.SZSE` 前端判 200（放行 201）而后端
 * 判非 STAR（201 非整手必拒）；`' 689009.SH'`（前导空白）前端判 100 而后端 strip
 * 后判 STAR（合法 250 被前端错拒）。裸码与未知后缀按前缀判，与权威同口径。
 */
export function isStarInstrument(instrumentId: string | unknown): boolean {
  if (!instrumentId || typeof instrumentId !== 'string') return false
  const raw = instrumentId.trim().toUpperCase()
  if (!raw) return false
  const code = raw.split('.')[0]
  if (!code) return false
  const suffix = raw.includes('.') ? (raw.split('.').pop() ?? '') : ''
  if (NON_SSE_SUFFIXES.has(suffix)) return false
  return code.startsWith('688') || code.startsWith('689')
}

/**
 * 根据证券代码推断每手数量（权威源唯一，OrderEntry 等下单路径统一复用）。
 *
 * 规则（与后端 get_lot_size / classify_instrument 对齐）：
 *   - 科创板（688 开头）与科创板存托凭证（689 开头，单位「份」）：200/手
 *   - 主板/创业板（000/001/002/003/300/301/600/601/603/605 开头）：100 股/手
 *   - 北交所（8/4 开头）：100 股/手（9 开头为沪市 B 股，走默认 100）
 *   - 债券现券/可转债（01/02/11/12/13 开头）：10 张/手
 *   - REITs（56/58 开头）：100 份/手
 *   - ETF/LOF（15/16/18/50/51/52 开头）：100 份/手
 *   - 默认：100
 *
 * @param instrumentId  证券代码，如 "600036.SH" / "688981.SH"
 * @param quote         可选行情快照；若携带 lot_size > 0 则优先采用（交易所真实值优于代码推断）
 */
export function getLotSize(
  instrumentId: string | unknown,
  quote?: { lot_size?: number | null } | null,
): number {
  if (quote?.lot_size && quote.lot_size > 0) return quote.lot_size
  if (!instrumentId || typeof instrumentId !== 'string' || !instrumentId.trim()) return 100
  const code = instrumentId.trim().split('.')[0]
  if (!code) return 100
  // 科创板 200 股/手；689 科创板存托凭证同口径 200 份/手（D5，2026-09-28，
  // 与后端 is_sse_star_instrument/xt_a_share_lot_size 权威对齐 —— 修前 689
  // 落默认 100，BUY 100 份可过 UI（低于 200 申报下限））
  if (isStarInstrument(instrumentId)) return 200
  // 主板/创业板 100 股/手
  if (/^(000|001|002|003|300|301|600|601|603|605)/.test(code)) return 100
  // 北交所 100 股/手（8/4 开头；9 开头为沪市 B 股，走默认 100）
  if (/^(8|4)/.test(code)) return 100
  // 债券现券（01/02）与可转债（11/12/13）均 10 张/手
  if (/^(01|02|11|12|13)/.test(code)) return 10
  // REITs 100 份/手
  if (/^(56|58)/.test(code)) return 100
  // ETF/LOF 100 份/手
  if (/^(15|16|18|50|51|52)/.test(code)) return 100
  return 100
}

/**
 * BUY 数量校验单源（D1，申报数量契约差集审计 2026-09-28）。
 *
 * 上交所 2026 年 41 号规则：科创板（lot=200 即 688/689）单笔 ≥200 后可 1 股/份
 * 递增（201/250/299 合法）；主板/创业板 lot=100 须整倍；可转债 lot=10 须整倍。
 * 旧 UI 一律 `% lot === 0` 会把 688 的 201/250/299 等合法申报错拒。
 * SELL 不适用整手约束（零股可一次性卖出）—— 由调用方跳过本函数。
 *
 * @returns 错误文案；null = 通过。
 */
export function buyQuantityError(qty: number, lotSize: number): string | null {
  if (!Number.isInteger(qty)) return '数量必须为整数'
  if (lotSize === 200 ? qty < lotSize : qty % lotSize !== 0) {
    return lotSize === 200
      ? `科创板买入数量最少 ${lotSize} 股/份（超出部分可 1 股递增）`
      : `买入数量必须为 ${lotSize} 的正整数倍`
  }
  return null
}

const CST_TZ: Intl.DateTimeFormatOptions = { timeZone: 'Asia/Shanghai' }

export function fmtDateTimeCST(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) return '—'
  return new Date(ms).toLocaleString('zh-CN', { hour12: false, ...CST_TZ })
}

export function fmtTimeCST(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) return '—'
  return new Date(ms).toLocaleTimeString('zh-CN', { hour12: false, ...CST_TZ })
}

export function fmtDateCST(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) return '—'
  return new Date(ms).toLocaleDateString('zh-CN', CST_TZ)
}

// K2-004：Intl.DateTimeFormat 构造开销大（~0.05-0.3ms/次），K 线日线聚合路径每 tick
// 对全量 1m 桶逐桶调用 dateKey/cstDateKey，原实现每调用新建 formatter → 10Hz 下主线程抖动。
// 时区固定，formatter 线程内可复用，提升为模块级单例。
const _cstDayFmt = new Intl.DateTimeFormat('zh-CN', { timeZone: 'Asia/Shanghai', year: 'numeric', month: '2-digit', day: '2-digit' })
const _cstMonthFmt = new Intl.DateTimeFormat('zh-CN', { timeZone: 'Asia/Shanghai', year: 'numeric', month: '2-digit' })

export function cstDateKey(tsMs: number): string {
  if (!Number.isFinite(tsMs)) return ''
  const parts = _cstDayFmt.formatToParts(new Date(tsMs))
  const y = parts.find((p) => p.type === 'year')?.value ?? ''
  const m = parts.find((p) => p.type === 'month')?.value ?? ''
  const day = parts.find((p) => p.type === 'day')?.value ?? ''
  return `${y}-${m}-${day}`
}

export function cstMonthKey(tsMs: number): string {
  if (!Number.isFinite(tsMs)) return ''
  const parts = _cstMonthFmt.formatToParts(new Date(tsMs))
  const y = parts.find((p) => p.type === 'year')?.value ?? ''
  const m = parts.find((p) => p.type === 'month')?.value ?? ''
  return `${y}-${m}`
}

/**
 * K2-001：把任意时间戳归一为其所属 CST 日历日的 00:00 毫秒值（CST 0 点 = UTC 前一日 16:00）。
 * 幂等：已是 CST 0 点的输入原样返回。用于统一 1d 日线的三套时间口径
 * （REST=UTC 0 点、WS=CST 0 点、本地兜底=当日首桶），避免同交易日出现重复柱。
 */
export function cstDayStartMs(tsMs: number): number {
  if (!Number.isFinite(tsMs) || tsMs <= 0) return tsMs
  const key = cstDateKey(tsMs)
  const [y, m, d] = key.split('-').map(Number)
  if (!Number.isFinite(y) || !Number.isFinite(m) || !Number.isFinite(d)) return tsMs
  return Date.UTC(y, m - 1, d) - 8 * 3600 * 1000
}
