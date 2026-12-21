/**
 * 篮子下单 working buffer (OrderEntry → BasketView 二级入口).
 *
 * OrderEntry "加入篮子" 按钮把当前单笔下单 push 到 buffer; BasketView 启动时
 * 自动合并 buffer 到 legs (然后清空 buffer), 让用户可以在 OrderEntry 里
 * 逐笔累积构建篮子, 切到 BasketView 看到所有累积条目 + 整篮提交.
 *
 * 与算法订单 "执行方式" 二级下拉对应:
 *   - algo: OrderEntry 内即时启动算法切片 (单标的)
 *   - basket: OrderEntry "加入篮子" 缓冲多个标的 → BasketView 批量提交
 *
 * 数据契约
 * --------
 * - LS key: hx-basket-buffer-v1 (区别于 BasketView 已有的 'hx-baskets-v1' 模板)
 * - 仅缓存代码 / 方向 / 数量 / 限价; 状态字段由 BasketView 自己 init
 */

import { safeGetLs } from '@/lib/safeLs'

const BASKET_BUFFER_KEY = 'hx-basket-buffer-v1'

export interface BasketBufferLeg {
  symbol: string
  side: 'BUY' | 'SELL'
  qty: number
  priceLimit: number | null
}

function safeLoad(): BasketBufferLeg[] {
  // V11 (2026-08-07): 走 safeGetLs —— 隐私模式下 getItem 抛 SecurityError 时
  // 不再让 readBasketBuffer/appendBasketLeg 等全部调用方跟着抛错
  const raw = safeGetLs(BASKET_BUFFER_KEY)
  if (!raw) return []
  try {
    // M-28: base64 解码
    const parsed = JSON.parse(atob(raw))
    if (!Array.isArray(parsed)) return []
    return parsed.filter((x): x is BasketBufferLeg => (
      x != null
      && typeof x === 'object'
      && typeof x.symbol === 'string'
      && (x.side === 'BUY' || x.side === 'SELL')
      && Number.isFinite(x.qty) && x.qty > 0
      && (x.priceLimit == null || (Number.isFinite(x.priceLimit) && x.priceLimit > 0))
    ))
  } catch {
    // 兼容旧版明文格式
    try {
      const parsed = JSON.parse(raw)
      if (!Array.isArray(parsed)) return []
      return parsed.filter((x): x is BasketBufferLeg => (
        x != null
        && typeof x === 'object'
        && typeof x.symbol === 'string'
        && (x.side === 'BUY' || x.side === 'SELL')
        && Number.isFinite(x.qty) && x.qty > 0
        && (x.priceLimit == null || (Number.isFinite(x.priceLimit) && x.priceLimit > 0))
      ))
    } catch {
      return []
    }
  }
}

function safeSave(legs: BasketBufferLeg[]): void {
  try {
    // M-28: base64 编码存储，增加 XSS 读取难度
    const encoded = btoa(JSON.stringify(legs))
    localStorage.setItem(BASKET_BUFFER_KEY, encoded)
  } catch {
    // localStorage quota / private mode 静默
  }
}

export function readBasketBuffer(): BasketBufferLeg[] {
  return safeLoad()
}

export function appendBasketLeg(leg: BasketBufferLeg): BasketBufferLeg[] {
  const next = [...safeLoad(), leg]
  safeSave(next)
  return next
}

/** BasketView 启动时调用; 把 buffer 全部取出后清空, 下一次进入 BasketView 不再重复合并. */
export function drainBasketBuffer(): BasketBufferLeg[] {
  const legs = safeLoad()
  if (legs.length > 0) {
    safeSave([])
  }
  return legs
}

export function clearBasketBuffer(): void {
  safeSave([])
}

export function basketBufferCount(): number {
  return safeLoad().length
}
