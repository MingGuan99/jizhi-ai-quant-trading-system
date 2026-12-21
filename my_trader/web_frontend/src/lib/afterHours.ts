/**
 * 盘后固定价格交易 —— 板块数量口径（与后端唯一权威同步）。
 *
 * 权威链: `web_monitor/routers/extras.py::_validate_after_hours_order`
 * （入口快拒）→ `my_trader_pkg/execution/after_hours_trading.py` Manager（Engine 终审）。
 * 科创板（688 股票 + 689 存托凭证，D5 2026-09-28 对齐后端 is_sse_star_instrument）
 * 盘后单 200~1,000,000 股/份、超出部分可 1 股/份递增（250 合法, BUG-J2-6R）；
 * 创业板（深市 30xxxx）等其他板块须为 100 的整数倍。
 *
 * R4-5（第四批独立审计 2026-09-29）：修前按 `code.startsWith('688'|'689')` 判板块、
 * 既不看 venue 也无上限 —— 实测 6 格与后端 DIFF：`689009.SZ`/`688001.SZ` 前端当
 * STAR（后端权威按非沪市后缀判非 STAR → 须 %100），`688001.SH 1000001` 前端放行
 * 而后端 400。现与 `is_sse_star_instrument` 同构：STAR = 「688/689 前缀 **且**
 * 非深市/北交所后缀」（裸码按前缀，与权威同口径），并补盘后上限档。
 */
import { isStarInstrument } from './format'

/** 科创板盘后收盘定价单笔申报上限（股/份，R-SSE-2026 §6.7）。 */
export const AFTER_HOURS_STAR_MAX_QTY = 1_000_000

export function afterHoursQtyError(instrumentId: string, qty: number): string | null {
  if (!Number.isFinite(qty) || qty <= 0 || !Number.isInteger(qty)) {
    return '数量必须为正整数'
  }
  if (isStarInstrument(instrumentId)) {
    if (qty < 200) return '科创板盘后单最低 200 股（超出部分可 1 股递增）'
    if (qty > AFTER_HOURS_STAR_MAX_QTY) {
      return `科创板盘后单单笔上限 ${AFTER_HOURS_STAR_MAX_QTY} 股/份`
    }
    return null
  }
  if (qty % 100 !== 0) {
    return '数量必须为 100 的整数倍（科创板最低 200 股、可 1 股递增）'
  }
  return null
}
