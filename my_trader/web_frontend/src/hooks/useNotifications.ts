import { useEffect, useRef } from 'react'
import { toast } from 'sonner'
import { useAppStore } from '@/stores/app'
import { isSoundEnabled, setSoundEnabled, getSoundVolume, setSoundVolume } from '@/lib/sound'
import { playSound } from '@/hooks/useSoundAlerts'

// Re-export for backward compatibility
export { isSoundEnabled, setSoundEnabled, getSoundVolume, setSoundVolume }

const SHOWN_THROTTLE_MS = 5000
const SHOWN_MAX_AGE_MS = 60_000
const shown = new Map<string, number>()

function shouldShow(key: string): boolean {
  const now = Date.now()
  for (const [k, t] of shown) { if (now - t > SHOWN_MAX_AGE_MS) shown.delete(k) }
  const last = shown.get(key) || 0
  if (now - last < SHOWN_THROTTLE_MS) return false
  shown.set(key, now)
  return true
}

export function useNotifications() {
  const orders = useAppStore((s) => s.orders)
  const seenIdsRef = useRef(new Set<string>())
  const isFirstMountRef = useRef(true)

  useEffect(() => {
    // V9 (2026-08-07): orders 清空(登出/断线清库)时同步重置首挂载标记 ——
    // 否则重登录后整批订单回灌会被当作"新订单"逐个弹通知刷屏
    if (orders.length === 0) {
      seenIdsRef.current.clear()
      isFirstMountRef.current = true
      return
    }

    const seen = seenIdsRef.current

    // 关键：以 (order_id, status) 为去重键，而不是仅 order_id。
    // store 的 prependOrder 会在原 idx 上覆盖订单状态（SUBMITTED→ACCEPTED→FILLED 都
    // 落在同一条记录上），如果按 order_id 去重，只有首次出现的状态会触发通知，
    // 后续 FILLED / CANCELED 等关键状态变化全部被静默丢掉。
    const keyOf = (order_id: string, status: string) => `${order_id}::${status}`

    if (isFirstMountRef.current) {
      for (const o of orders) {
        seen.add(keyOf(o.order_id, o.status))
      }
      isFirstMountRef.current = false
      return
    }

    const newOrders: typeof orders = []

    for (const o of orders) {
      const key = keyOf(o.order_id, o.status)
      if (!seen.has(key)) {
        seen.add(key)
        newOrders.push(o)
      }
    }

    if (seen.size > 3000) {
      const currentKeys = new Set(orders.map((o) => keyOf(o.order_id, o.status)))
      for (const k of seen) {
        if (!currentKeys.has(k)) seen.delete(k)
      }
    }

    for (const o of newOrders) {
      switch (o.status) {
        case 'FILLED':
          if (shouldShow(`filled-${o.order_id}`)) {
            playSound('orderFilled')
            toast.success(`成交: ${o.instrument_id} ${o.side === 'BUY' ? '买入' : '卖出'} ${o.filled_quantity}`, {
              // P3 修复：均价缺失时显示 '—' 而非模板串 "null"（数值保持原样渲染，避免精度口径变化）
              description: `均价 ${o.avg_fill_price != null ? o.avg_fill_price : '—'}`,
            })
          }
          break
        case 'REJECTED':
          if (shouldShow(`rejected-${o.order_id}`)) {
            playSound('orderRejected')
            toast.error(`废单: ${o.instrument_id}`, {
              description: o.rejection_reason || '未知原因',
            })
          }
          break
        case 'CANCELED':
          if (shouldShow(`canceled-${o.order_id}`)) {
            playSound('orderCancelled')
            toast.info(`撤单成功: ${o.instrument_id}`)
          }
          break
        case 'ACCEPTED':
          if (shouldShow(`accepted-${o.order_id}`)) {
            playSound('orderAccepted')
            toast.info(`委托已报: ${o.instrument_id} ${o.side === 'BUY' ? '买入' : '卖出'} ${o.quantity}`)
          }
          break
      }
    }
  }, [orders])
}
