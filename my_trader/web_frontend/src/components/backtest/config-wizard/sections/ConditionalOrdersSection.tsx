import { Plus, Trash2 } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Select } from '@/components/ui/select'
import type { ConditionalOrderConfig } from '../../shared/types'

interface ConditionalOrdersSectionProps {
  conditionalOrders?: ConditionalOrderConfig[]
  onConditionalOrdersChange: (orders: ConditionalOrderConfig[]) => void
}

// I1-251 (2026-08-17 盲核): crypto.randomUUID 在非安全上下文缺失时回退 Date.now(),
// 同毫秒添加两条会 key 冲突/删除串扰 —— 回退改计数器 + 随机串拼接
let coIdCounter = 0
function makeCoId(): string {
  return (
    crypto.randomUUID?.() ??
    `co_${Date.now().toString(36)}-${(coIdCounter++).toString(36)}-${Math.random().toString(36).slice(2, 8)}`
  )
}

/** 条件订单（止损/止盈）
 *
 * R2-08/T04 (2026-09-19): 前后端已接通，控件解禁。
 *
 * 语义（设计 §1.3 A1 裁决）：`trigger_percentage` / `quantity_percentage` 是**相对量**，
 * 唯一锚点 = 该策略**本笔入场成交价** —— 止损触发价 = 入场价×(1−pct/100)，
 * 止盈 = 入场价×(1+pct/100)；数量按入场成交量×pct 折算。
 *
 * `trailing_stop`（追踪止损）**不在选项内**：T04-P1 实测证否（柜台侧只到 ACCEPTED、
 * 价格回撤也不成交），服务端会以 `CONDITIONAL_ORDER_TRAILING_UNSUPPORTED` 明确 400。
 * 向导不提供该选项；存量草稿若仍带该类型，下方给出显式告警提示删除。
 */
export function ConditionalOrdersSection({
  conditionalOrders,
  onConditionalOrdersChange,
}: ConditionalOrdersSectionProps) {
  const orders = conditionalOrders ?? []
  const legacyTrailing = orders.filter((o) => o.type === 'trailing_stop')

  // A2-1（2026-07-24）：标题改由 StepAdvanced 的 CollapsibleSection 折叠头承担
  return (
    <div className="space-y-3">
      <div
        className="rounded border border-input bg-muted/30 p-2 text-xs text-muted-foreground"
        data-testid="conditional-orders-anchor-notice"
      >
        止损/止盈按**入场成交价**锚定：触发百分比是相对开仓价的涨跌幅，数量百分比是
        相对开仓成交量的比例。仅在回测产生入场成交后才会挂出。
      </div>
      {legacyTrailing.length > 0 && (
        <div
          className="rounded border border-destructive/50 bg-destructive/10 p-2 text-xs text-destructive"
          data-testid="conditional-orders-trailing-legacy-warning"
        >
          有 {legacyTrailing.length} 条追踪止损：该能力经实测不支持，提交会被拒绝
          （CONDITIONAL_ORDER_TRAILING_UNSUPPORTED）。请删除该条目后再提交。
        </div>
      )}
      <div className="flex items-center justify-end">
        <Button
          variant="outline"
          size="sm"
          className="h-6 text-xs px-2"
          onClick={() =>
            onConditionalOrdersChange([
              ...orders,
              {
                id: makeCoId(),
                type: 'stop_loss',
                side: 'sell',
                // 服务端强制：quantity 与 quantity_percentage 至少一项（§1.4）。
                // 默认整仓（100%），用户可改。
                quantity_percentage: 100,
                trigger_percentage: 2,
              },
            ])
          }
        >
          <Plus className="h-3 w-3 mr-1" />
          添加订单
        </Button>
      </div>
      {orders.map((order) => (
        <div key={order.id} className="rounded-lg border border-input p-3 space-y-2">
          <div className="flex items-center justify-between">
            <span className="text-xs font-medium text-muted-foreground">
              {order.type === 'stop_loss'
                ? '止损订单'
                : order.type === 'take_profit'
                  ? '止盈订单'
                  : '追踪止损（不支持）'}
            </span>
            <Button
              variant="ghost"
              size="icon"
              className="h-6 w-6 text-muted-foreground hover:text-destructive"
              onClick={() => {
                const next = [...orders]
                const idx = next.findIndex((o) => o.id === order.id)
                if (idx !== -1) next.splice(idx, 1)
                onConditionalOrdersChange(next)
              }}
            >
              <Trash2 className="h-3 w-3" />
            </Button>
          </div>
          <div className="grid grid-cols-2 gap-2">
            <div className="space-y-1">
              <label
                htmlFor={`co-${order.id}-type`}
                className="text-[var(--bt-font-xs)] text-muted-foreground"
              >
                订单类型
              </label>
              <Select
                id={`co-${order.id}-type`}
                options={[
                  { value: 'stop_loss', label: '止损 (Stop Loss)' },
                  { value: 'take_profit', label: '止盈 (Take Profit)' },
                ]}
                value={order.type}
                onChange={(e) => {
                  const next = [...orders]
                  const idx = next.findIndex((o) => o.id === order.id)
                  if (idx !== -1) {
                    next[idx] = {
                      ...next[idx],
                      type: e.target.value as 'stop_loss' | 'take_profit' | 'trailing_stop',
                    }
                  }
                  onConditionalOrdersChange(next)
                }}
                className="w-full"
              />
            </div>
            <div className="space-y-1">
              <label
                htmlFor={`co-${order.id}-side`}
                className="text-[var(--bt-font-xs)] text-muted-foreground"
              >
                方向
              </label>
              <Select
                id={`co-${order.id}-side`}
                options={[{ value: 'sell', label: '卖出' }]}
                value={order.side ?? 'sell'}
                onChange={(e) => {
                  const next = [...orders]
                  const idx = next.findIndex((o) => o.id === order.id)
                  if (idx !== -1) {
                    next[idx] = { ...next[idx], side: e.target.value as 'buy' | 'sell' }
                  }
                  onConditionalOrdersChange(next)
                }}
                className="w-full"
              />
            </div>
          </div>
          {order.type !== 'trailing_stop' && (
            <div className="grid grid-cols-2 gap-2">
              <div className="space-y-1">
                <label
                  htmlFor={`co-${order.id}-trigger`}
                  className="text-[var(--bt-font-xs)] text-muted-foreground"
                >
                  触发幅度 (%)
                </label>
                <Input
                  id={`co-${order.id}-trigger`}
                  type="text"
                  inputMode="decimal"
                  value={order.trigger_percentage?.toString() ?? ''}
                  onChange={(e) => {
                    const next = [...orders]
                    const idx = next.findIndex((o) => o.id === order.id)
                    if (idx === -1) return
                    // I1-055: 空串清空输入时保留 undefined 重输（旧 Number('')===0
                    // 立即写入 0，用户清空触发价想重输时已被污染）
                    const raw = e.target.value
                    if (raw === '') {
                      next[idx] = { ...next[idx], trigger_percentage: undefined }
                    } else {
                      const val = Number(raw)
                      if (!Number.isNaN(val)) next[idx] = { ...next[idx], trigger_percentage: val }
                    }
                    onConditionalOrdersChange(next)
                  }}
                  placeholder="2.0"
                  className="text-xs"
                />
              </div>
              <div className="space-y-1">
                <label
                  htmlFor={`co-${order.id}-qty`}
                  className="text-[var(--bt-font-xs)] text-muted-foreground"
                >
                  数量 (%)
                </label>
                <Input
                  id={`co-${order.id}-qty`}
                  type="text"
                  inputMode="decimal"
                  value={order.quantity_percentage?.toString() ?? ''}
                  onChange={(e) => {
                    const next = [...orders]
                    const idx = next.findIndex((o) => o.id === order.id)
                    if (idx === -1) return
                    const raw = e.target.value
                    if (raw === '') {
                      next[idx] = { ...next[idx], quantity_percentage: undefined }
                    } else {
                      const val = Number(raw)
                      if (!Number.isNaN(val)) next[idx] = { ...next[idx], quantity_percentage: val }
                    }
                    onConditionalOrdersChange(next)
                  }}
                  placeholder="100"
                  className="text-xs"
                />
              </div>
            </div>
          )}
          {order.type === 'trailing_stop' && (
            <div className="text-xs text-destructive">
              该条目不会被挂出，提交将被拒绝；请删除或改成止损/止盈。
            </div>
          )}
        </div>
      ))}
    </div>
  )
}
