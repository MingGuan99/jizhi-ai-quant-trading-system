import { trapTabFocus } from '@/lib/focusTrap'
import { useEffect, useRef, useState } from 'react'
import { createPortal } from 'react-dom'
import { TriangleAlert, Bot } from 'lucide-react'
import { toast } from 'sonner'
import { Button } from '@/components/ui/button'
import { fmt, fmtAmt, getSideLabel, parseNumberInput } from '@/lib/format'
import { cn } from '@/lib/utils'
import { useFontZoom } from '@/contexts/font-zoom.hooks'
import type { OrderType } from '@/types'
import type { AlgoPreset } from '@/lib/algoPresets'

interface Props {
  open: boolean
  instrumentId: string
  side: 'BUY' | 'SELL'
  orderType: OrderType
  price: string
  qty: number
  /** 算法订单二级选项: 选定模板时显示算法参数预览, null = 普通下单 */
  algoPreset?: AlgoPreset | null
  /** 允许异步确认 — 提交期间按钮 disabled 防重复点击 */
  onConfirm: () => void | Promise<void>
  onCancel: () => void
}

export function OrderConfirmDialog({ open, instrumentId, side, orderType, price, qty, algoPreset, onConfirm, onCancel }: Props) {
  const dialogRef = useRef<HTMLDivElement>(null)
  const previousFocusRef = useRef<HTMLElement | null>(null)
  const [submitting, setSubmitting] = useState(false)
  const fontZoom = useFontZoom()

  useEffect(() => {
    if (open) {
      previousFocusRef.current = document.activeElement as HTMLElement
      requestAnimationFrame(() => {
        const firstBtn = dialogRef.current?.querySelector<HTMLElement>('button')
        firstBtn?.focus()
      })
    } else {
      previousFocusRef.current?.focus()
      previousFocusRef.current = null
    }
  }, [open])

  // 确认按钮 — 异步提交期间 disabled 防重复点击 (与 OrderEntryButton 的 disabled={submitting} 对齐)
  // 注意: 不在 open=false 时重置 submitting — dialog 关闭后由父组件卸载, 下次打开是新挂载, submitting 初始 false
  const handleConfirm = async () => {
    if (submitting) return
    setSubmitting(true)
    try {
      await onConfirm()
    } catch (e) {
      // 上游 onConfirm 抛错时（如网络失败/Engine 拒单）需显式提示，否则只有 submitting
      // 被 finally 重置，用户完全不知下单失败。
      toast.error(`下单失败: ${(e as Error)?.message || '未知错误'}`)
    } finally {
      setSubmitting(false)
    }
  }

  useEffect(() => {
    if (!open) return
    function onKey(e: KeyboardEvent) {
      // F-004 (2026-08-16)：提交中 Escape 只关窗但订单照发且无提示 —— 提交中改为明确提示，
      // 防止用户以为已取消而重复操作或放任错单。
      if (e.key === 'Escape') {
        if (submitting) {
          toast.warning('订单提交中，无法取消，请到委托列表撤单')
          return
        }
        onCancel()
        return
      }
      if (e.key !== 'Tab') return
      trapTabFocus(dialogRef.current, e)
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [open, onCancel, submitting])

  if (!open) return null

  // R53-01：与 OrderEntry 上游 validate / submit 同口径严格解析；上游已先校验，
  // 这里只是防御性兜底 — 若上游传入仍能被 parseFloat 静默接受的"半数字"，本处
  // 直接归零，避免对话框显示与实际提交不一致（先前 parseFloat("100,50")=100
  // 会在对话框里展示 100.000，而 +price 在 OrderEntry 摘要又是 NaN/"—"，体验割裂）。
  const parsed = parseNumberInput(price)
  const priceNum = Number.isFinite(parsed) && parsed > 0 ? parsed : 0
  const estimated = qty * priceNum
  const isBuy = side === 'BUY'
  const zoomStyle = fontZoom !== 1 ? { zoom: fontZoom } : undefined

  return createPortal(
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/50"
      style={zoomStyle}
      role="dialog"
      aria-modal="true"
      aria-labelledby="order-confirm-title"
      // R52-02：与 EmergencyStopDialog R51-01 同模式 — 把整段下单摘要块
      // 通过 aria-describedby 关联到 dialog，AT 用户在打开时即可听到
      // "标的 / 方向 / 类型 / 价格 / 数量 / 预估金额" 完整动作后果，
      // 而不仅仅是"确认下单"四个字。
      aria-describedby="order-confirm-summary"
    >
      <div ref={dialogRef} className="w-full max-w-xs rounded-lg border bg-card p-4 shadow-xl">
        <div className="mb-3 flex items-center gap-2">
          {/* R52-03：装饰性 TriangleAlert 挂 aria-hidden，避免 AT 朗读 "warning triangle 图标" 噪音 */}
          {algoPreset ? (
            <Bot className="h-5 w-5 text-blue-500" aria-hidden="true" />
          ) : (
            <TriangleAlert className={cn('h-5 w-5', isBuy ? 'text-up' : 'text-down')} aria-hidden="true" />
          )}
          <span id="order-confirm-title" className="text-sm font-semibold">
            {algoPreset ? '确认启动算法单' : '确认下单'}
          </span>
        </div>

        <dl
          id="order-confirm-summary"
          className="space-y-2 text-xs"
        >
          <div className="flex justify-between">
            <dt className="text-muted-foreground">标的</dt>
            <dd className="font-mono">{instrumentId}</dd>
          </div>
          <div className="flex justify-between">
            <dt className="text-muted-foreground">方向</dt>
            <dd className={cn('font-semibold', isBuy ? 'text-up' : 'text-down')}>{getSideLabel(side)}</dd>
          </div>
          {algoPreset ? (
            <>
              <div className="flex justify-between">
                <dt className="text-muted-foreground">执行</dt>
                <dd className="font-semibold text-blue-500 dark:text-blue-300">
                  {algoPreset.algo_type} · {algoPreset.label}
                </dd>
              </div>
              <div className="flex justify-between">
                <dt className="text-muted-foreground">切片 / 总时长</dt>
                <dd className="font-mono">
                  {algoPreset.slices} 片 / {Math.round(algoPreset.duration_sec / 60)} 分钟
                </dd>
              </div>
              {(algoPreset.algo_type === 'ICEBERG' || algoPreset.algo_type === 'POV') && (
                <div className="flex justify-between">
                  <dt className="text-muted-foreground">显露量</dt>
                  <dd className="font-mono">{algoPreset.display_qty} 股/片</dd>
                </div>
              )}
              <div className="flex justify-between">
                <dt className="text-muted-foreground">总数量</dt>
                <dd className="font-mono">{qty} 股</dd>
              </div>
              <div className="flex justify-between">
                <dt className="text-muted-foreground">价格上限</dt>
                <dd className="font-mono">{priceNum > 0 ? fmt(priceNum) : '市价兜底'}</dd>
              </div>
              {/* F-018 (2026-08-16)：算法单最大敞口提示 —— 冰山/POV 显露量只是切片, 真实
                  敞口是 总数量 × 价格上限（市价则无界），必须在确认弹窗显式呈现 */}
              <div className="flex justify-between">
                <dt className="text-muted-foreground">预估最大敞口</dt>
                <dd className="font-mono">{priceNum > 0 ? fmtAmt(qty * priceNum) : '市价（无上限保护）'}</dd>
              </div>
            </>
          ) : (
            <>
              <div className="flex justify-between">
                <dt className="text-muted-foreground">类型</dt>
                <dd>{orderType === 'LIMIT' ? '限价' : orderType === 'MARKET' ? '市价' : orderType === 'STOP_LOSS' ? '止损' : '止盈'}</dd>
              </div>
              {orderType !== 'MARKET' && (
                <div className="flex justify-between">
                  <dt className="text-muted-foreground">价格</dt>
                  {/* F-017 (2026-08-16)：上游校验已挡非法价格, 防御路径显示 — 而非误导性的 0.000 */}
                  <dd className="font-mono">{priceNum > 0 ? fmt(priceNum) : '—'}</dd>
                </div>
              )}
              <div className="flex justify-between">
                <dt className="text-muted-foreground">数量</dt>
                <dd className="font-mono">{qty}</dd>
              </div>
              {orderType !== 'MARKET' && estimated > 0 && (
                <div className="flex justify-between border-t pt-1">
                  <dt className="text-muted-foreground">预估金额</dt>
                  <dd className="font-mono font-semibold">{fmtAmt(estimated)}</dd>
                </div>
              )}
            </>
          )}
        </dl>

        <div className="mt-4 flex gap-2">
          {/* F-004 (2026-08-16)：提交中禁用取消 —— 旧行为提交中点取消只关窗、订单照发 */}
          <Button variant="outline" className="flex-1" disabled={submitting} onClick={onCancel}>
            取消
          </Button>
          <Button
            variant={algoPreset ? 'default' : (isBuy ? 'up' : 'down')}
            className="flex-1"
            disabled={submitting}
            onClick={handleConfirm}
          >
            {algoPreset ? '启动算法' : (isBuy ? '确认买入' : '确认卖出')}
          </Button>
        </div>
      </div>
    </div>,
    document.body,
  )
}
