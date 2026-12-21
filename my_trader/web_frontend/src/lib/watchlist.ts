import { safeGetLs, safeSetLs } from '@/lib/safeLs'

/** 自选股顺序 localStorage 键. Watchlist 组件与 initialData 同步, 改名要两处同步. */
export const WATCHLIST_ORDER_LS_KEY = 'hx-watchlist-order-v1'

/** 自选股开箱默认值. 首次启动 / localStorage 被清时兜底, 让 ConnectionBanner
 *  不会一直显示 "Engine 未推送行情". 6 只覆盖沪深主板 / 主板蓝筹 / 创业板代表股. */
export const DEFAULT_WATCHLIST: readonly string[] = [
  '600000.SH', '600519.SH', '600036.SH',
  '000001.SZ', '000333.SZ', '300750.SZ',
]

/** 标的代码格式校验, 与后端 _INSTRUMENT_ID_RE 对齐. */
const INSTRUMENT_ID_RE = /^[A-Za-z0-9_-]{1,32}\.(SH|SZ|BJ)$/

/** 读取当前 Watchlist 标的列表; localStorage 缺失或损坏走 DEFAULT_WATCHLIST 兜底,
 *  非法值过滤掉。仅返回合法标的代码。 */
export function loadWatchlistInstruments(): string[] {
  try {
    const raw = safeGetLs(WATCHLIST_ORDER_LS_KEY)
    if (raw === null) return DEFAULT_WATCHLIST.slice()
    if (!raw) return []
    const parsed = JSON.parse(raw)
    if (!Array.isArray(parsed)) return []
    return parsed.filter((x): x is string => typeof x === 'string' && INSTRUMENT_ID_RE.test(x))
  } catch {
    return []
  }
}

/** 写自选顺序。非法代码丢弃；返回是否落盘成功。 */
export function saveWatchlistInstruments(ids: string[]): boolean {
  const clean = ids.filter((x) => typeof x === 'string' && INSTRUMENT_ID_RE.test(x))
  return safeSetLs(WATCHLIST_ORDER_LS_KEY, JSON.stringify(clean))
}
