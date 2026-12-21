import { useState, useEffect } from 'react'
import { Loader2 } from 'lucide-react'
import { Dialog, DialogFooter } from '@/components/ui/dialog'
import { Input } from '@/components/ui/input'
import { Button } from '@/components/ui/button'
import { authHeaders, apiUrl, handleAuthError, detailText } from '@/lib/auth'
import { toast } from 'sonner'
import type { OrderEventData } from '@/types'
import { fmt, buyQuantityError, getLotSize, parseNumberInput } from '@/lib/format'
import { useAppStore } from '@/stores/app'
import { useConfirm } from '@/hooks/useConfirm'

interface Props {
  open: boolean
  order: OrderEventData | null
  onClose: () => void
  onModified?: () => void
}

// F-020 (2026-08-16)：与 OrderEntry MAX_ORDER_PRICE 同口径的新价格护栏
const MAX_MODIFY_PRICE = 1_000_000

export function ModifyOrderDialog({ open, order, onClose, onModified }: Props) {
  const [price, setPrice] = useState('')
  const [qty, setQty] = useState('')
  const [submitting, setSubmitting] = useState(false)
  // F-022 (2026-08-16)：改单与撤单/平仓同标准 —— 资金路径一律二次确认
  const { confirm: confirmDialog, ConfirmDialog: ModifyConfirmDialog } = useConfirm()

  // order prop 切换时重置 price/qty, 避免残留上一委托的输入值被误用到新委托上导致错改单。
  useEffect(() => {
    /* eslint-disable react-hooks/set-state-in-effect -- 同步重置派生输入态, 仅在 order_id 变化时触发一次 */
    setPrice('')
    setQty('')
    /* eslint-enable react-hooks/set-state-in-effect */
  }, [order?.order_id])

  async function submit() {
    if (!order) return
    // XFU-131 (2026-08-19, M-4): 弹窗持有的是打开时的快照 —— 打开期间订单可能已被
    // WS 事件更新为终态（成交/已撤），提交必然被柜台拒。提交前以 store 最新状态校验。
    const latest = useAppStore.getState().orders.find((x) => x.order_id === order.order_id)
    const stillActive = latest
      ? ['SUBMITTED', 'ACCEPTED', 'PARTIALLY_FILLED'].includes(latest.status)
      : true // store 中找不到（如快照截断）时不阻止，交后端裁决
    if (!stillActive) {
      toast.error(`委托当前状态为 ${latest!.status}，已不可改单`)
      onClose()
      return
    }
    // R27-01：parseInt("100.5")=100 会静默截断小数，必须用浮点解析后 isInteger 校验。
    // R53-01：parseFloat 仍然过于宽松（"100,50"→100、"100.50.25"→100.5），改用 parseNumberInput
    //         严格解析，对任何非纯数字输入返回 NaN，让后续 Number.isFinite 校验直接拒收，
    //         彻底杜绝"用户以为改成了 100.50 实际改成了 100"的错改单风险。
    const newPrice = price.trim() ? parseNumberInput(price) : undefined
    const newQty = qty.trim() ? parseNumberInput(qty) : undefined
    if (newPrice === undefined && newQty === undefined) {
      toast.error('请至少修改价格或数量')
      return
    }
    if (newPrice !== undefined && (!Number.isFinite(newPrice) || newPrice <= 0)) {
      toast.error('价格无效')
      return
    }
    // F-020：新价格护栏与 OrderEntry 对齐
    if (newPrice !== undefined && newPrice > MAX_MODIFY_PRICE) {
      toast.error('价格超出合理上限，请检查是否多输了位数')
      return
    }
    const lotSize = getLotSize(order.instrument_id)
    // D1/D7（2026-09-28）：BUY 新量走 buyQuantityError 单源（科创 ≥200 可 1 股
    // 递增，旧 %lot 错拒 688 的 201/250）；SELL 改量允许零股（余额零头可一次
    // 性卖出），仅整数校验。
    if (newQty !== undefined && (!Number.isFinite(newQty) || newQty <= 0 || !Number.isInteger(newQty))) {
      toast.error(`数量必须为正整数`)
      return
    }
    if (newQty !== undefined && order.side === 'BUY') {
      const qtyErr = buyQuantityError(newQty, lotSize)
      if (qtyErr) { toast.error(qtyErr); return }
    }
    // F-021：改小到低于已成数量必被柜台拒 —— 前端预警
    if (newQty !== undefined && newQty < (order.filled_quantity || 0)) {
      toast.error(`新数量不能小于已成数量 ${order.filled_quantity}`)
      return
    }
    // F-022：改单二次确认（destructive, 与撤单路径同标准）
    const ok = await confirmDialog({
      title: '确认改单',
      message: `确认修改委托 ${order.order_id}？${newPrice !== undefined ? ` 新价格 ${newPrice}` : ''}${newQty !== undefined ? ` 新数量 ${newQty}` : ''}`,
      confirmLabel: '确认改单',
      variant: 'destructive',
    })
    if (!ok) return
    setSubmitting(true)
    try {
      const body: Record<string, unknown> = { order_id: order.order_id }
      if (newPrice !== undefined) body.new_price = newPrice
      if (newQty !== undefined) body.new_quantity = newQty
      // F6 修复 (2026-08-07)：多账户场景透传 activeAccountId（后端 extras.modify_order
      // 已支持可选 account_id 精确路由），缺省/'default' 不带，走全局兜底。
      // F-019 (2026-08-16)：优先使用委托自身的 account_id（列表可能未按账户过滤），
      // 缺失时回退当前活跃账户。
      const activeAccountId = useAppStore.getState().activeAccountId
      const accountId = order.account_id || activeAccountId
      if (accountId && accountId !== 'default') {
        body.account_id = accountId
      }
      const res = await fetch(apiUrl('/api/commands/modify_order'), {
        credentials: 'include',
        method: 'POST',
        headers: await authHeaders(true),
        body: JSON.stringify(body),
      })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      if (!res.ok) {
        if (res.status === 501 || res.status === 405) {
          toast.error('当前柜台不支持改单，请撤单后重新下单')
          return
        }
        const j = await res.json().catch(() => ({}))
        // F-002：detail 可能是结构化 {message, flags}, 统一取人话 message
        toast.error(`改单失败: ${detailText(j.detail, String(res.status))}`)
        return
      }
      toast.success(`已发送改单: ${order.order_id}`)
      setPrice('')
      setQty('')
      onModified?.()
      onClose()
    } catch (e) {
      toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      setSubmitting(false)
    }
  }

  if (!order) return null

  const lotSize = getLotSize(order.instrument_id)

  return (
    <Dialog open={open} onClose={onClose} title={`修改委托 ${order.order_id}`}>
      <div>
        <div className="space-y-3 text-xs">
          <div className="grid grid-cols-2 gap-2 rounded bg-muted/50 p-2 font-mono tabular-nums">
            <div>标的: {order.instrument_id}</div>
            <div>方向: {order.side}</div>
            {/* F6 修复 (2026-08-07)：「原价」指委托挂单价 order.price（改单改的就是它），
                旧实现错用 avg_fill_price —— 未成交挂单该值为 0/null，原价恒显 '—' 误导用户；
                挂单价缺失时回退成交均价，再缺显 '—'。 */}
            {/* XFU-131 (M-4b): fmt 默认 3 位小数 —— 转债价格不再被 toFixed(2) 截断失真 */}
            <div>原价: {order.price != null && order.price > 0
              ? fmt(order.price)
              : (order.avg_fill_price != null && order.avg_fill_price > 0 ? fmt(order.avg_fill_price) : '—')}</div>
            <div>数量: {order.quantity} (已成 {order.filled_quantity})</div>
          </div>
          <label className="block space-y-1">
            <span className="text-muted-foreground">新价格（留空则不改）</span>
            <Input value={price} onChange={(e) => setPrice(e.target.value)} placeholder="新价格" className="h-7 font-mono" />
          </label>
          <label className="block space-y-1">
            <span className="text-muted-foreground">
              新数量（留空则不改，{lotSize === 200 ? '科创 ≥200 可 1 股递增' : `${lotSize} 的整数倍`}）
            </span>
            <Input type="number" step={lotSize} value={qty} onChange={(e) => setQty(e.target.value)} placeholder="新数量" className="h-7 font-mono" />
          </label>
          <p className="text-[10px] text-muted-foreground">
            部分柜台不支持改单，会回退为「先撤后改」。请先确认 Engine 配置。
          </p>
        </div>
        <DialogFooter>
          <Button variant="ghost" size="sm" onClick={onClose}>取消</Button>
          <Button size="sm" disabled={submitting} onClick={submit}>
            {submitting ? <Loader2 className="mr-1 h-3 w-3 animate-spin" /> : null}
            提交改单
          </Button>
        </DialogFooter>
      </div>
      <ModifyConfirmDialog />
    </Dialog>
  )
}
