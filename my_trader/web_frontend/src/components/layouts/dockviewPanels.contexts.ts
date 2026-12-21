// dockview 面板间共享的 React Context + 自定义 hook。
//
// 从 dockviewPanels.tsx 拆出，让 .tsx 只导出组件以满足
// react-refresh/only-export-components。Provider 仍留在 .tsx 中。

import { createContext, useContext } from 'react'
import type { OrderType } from '@/types'
import type { AppView } from '@/components/Sidebar'

// ── 视图切换共享：面板内部可导航到其他顶层视图 ────────────────────────────
export const SwitchViewContext = createContext<((view: AppView) => void) | null>(null)

export function useSwitchView(): (view: AppView) => void {
  const fn = useContext(SwitchViewContext)
  if (!fn) throw new Error('SwitchViewContext missing — wrap in <SwitchViewProvider>')
  return fn
}

// ── 下单状态共享：DepthPanel 点价格 → OrderEntry 自动回填 ─────────────────
export interface OrderCtx {
  side: 'BUY' | 'SELL'
  setSide: (s: 'BUY' | 'SELL') => void
  price: string
  setPrice: (s: string) => void
  qty: number
  setQty: (n: number) => void
  orderType: OrderType
  setOrderType: (t: OrderType) => void
}

export const OrderEntryContext = createContext<OrderCtx | null>(null)

export function useOrderEntryCtx(): OrderCtx {
  const ctx = useContext(OrderEntryContext)
  if (!ctx) throw new Error('OrderEntryContext missing — wrap in <OrderEntryProvider>')
  return ctx
}
