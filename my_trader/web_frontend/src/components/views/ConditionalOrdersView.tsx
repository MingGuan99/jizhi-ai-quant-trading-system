import { useState, useEffect, useRef } from 'react'
import { GitBranch, RefreshCw, Plus, X, Clock, TrendingUp, TrendingDown, Percent } from 'lucide-react'
import { Card, CardHeader, CardTitle, CardDescription, CardContent } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Badge } from '@/components/ui/badge'
import { fetchWithAuth, apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { fmt, parseNumberInput } from '@/lib/format'
import { toast } from 'sonner'

/**
 * 条件单 — R11 ⚖B-5/B-8=b「恢复精简 UI」。
 *
 * 精简面：**简单条件单**（价格≥/价格≤/涨跌幅%/定时 触发 → 限价/市价单）。
 * 引擎侧 ConditionalService + 触发求值链路全链现成，本视图只是**薄层**：
 * 列表走 GET `/api/conditional/simple`，创建 / 取消走 POST 同名端点，全部复用既有通道。
 *
 * ⚖B-5b：涨跌幅 % 触发（PCT_ABOVE / PCT_BELOW）由引擎在**创建时**按**昨收**换算为
 * 绝对价后落回既有 PRICE_ABOVE/PRICE_BELOW 求值链路；昨收缓存缺失/陈旧时引擎
 * **fail-closed 拒建**，本视图原样把错误文案透出。
 */

interface SimpleConditionalOrder {
  id?: string
  order_id?: string
  instrument_id: string
  trigger_type: string
  trigger_price: number | null
  trigger_time: string | null
  action: string
  side: string
  quantity: number
  price: number | null
  status: string
  error_message?: string | null
  expire_at?: string | number | null
}

const STATUS_COLORS: Record<string, string> = {
  ACTIVE: 'bg-yellow-500/20 text-yellow-600',
  TRIGGERING: 'bg-orange-500/20 text-orange-600',
  TRIGGERED: 'bg-blue-500/20 text-blue-600',
  TRAILING: 'bg-cyan-500/20 text-cyan-600',
  COMPLETED: 'bg-green-500/20 text-green-600',
  BOTH_FILLED: 'bg-green-500/20 text-green-600',
  CANCELLING: 'bg-orange-500/20 text-orange-600',
  CANCELED: 'bg-gray-500/20 text-gray-500',
  FAILED: 'bg-red-500/20 text-red-600',
  EXPIRED: 'bg-gray-500/20 text-gray-500',
  PARTIAL_FAILED: 'bg-red-500/20 text-red-600',
}

const STATUS_LABELS: Record<string, string> = {
  ACTIVE: '待触发',
  TRIGGERING: '触发中',
  TRIGGERED: '已触发',
  TRAILING: '跟踪中',
  COMPLETED: '已完成',
  BOTH_FILLED: '双成交',
  CANCELLING: '撤销中',
  CANCELED: '已撤销',
  FAILED: '失败',
  EXPIRED: '已过期',
  PARTIAL_FAILED: '部分失败',
}

const TRIGGER_LABELS: Record<string, string> = {
  PRICE_ABOVE: '价格≥',
  PRICE_BELOW: '价格≤',
  TIME_AT: '定时',
}

const PCT_TRIGGER_TYPES = new Set(['PCT_ABOVE', 'PCT_BELOW'])
const ACTIVE_STATUSES = ['ACTIVE', 'TRAILING']

interface Draft {
  instrument_id: string
  trigger_type: string
  trigger_price: string
  trigger_pct: string
  trigger_time: string
  side: string
  quantity: string
  action: string
  price: string
  expire_at: string
}

const EMPTY_DRAFT: Draft = {
  instrument_id: '',
  trigger_type: 'PRICE_BELOW',
  trigger_price: '',
  trigger_pct: '',
  trigger_time: '',
  side: 'SELL',
  quantity: '',
  action: 'LIMIT_ORDER',
  price: '',
  expire_at: '',
}

function orderIdOf(o: SimpleConditionalOrder): string {
  return o.id || o.order_id || ''
}

// ---------- 创建表单（精简：单表单，触发类型驱动字段显隐） ----------
function CreateForm({ onCreated }: { onCreated: () => void }) {
  const [submitting, setSubmitting] = useState(false)
  const [draft, setDraft] = useState<Draft>(EMPTY_DRAFT)

  const isPct = PCT_TRIGGER_TYPES.has(draft.trigger_type)
  const isTime = draft.trigger_type === 'TIME_AT'

  async function handleSubmit() {
    if (!draft.instrument_id.trim()) {
      toast.error('请填写标的代码')
      return
    }
    const qty = parseNumberInput(draft.quantity)
    if (!Number.isFinite(qty) || qty <= 0 || !Number.isInteger(qty)) {
      toast.error('数量必须为正整数')
      return
    }
    if (!isTime && !isPct && !draft.trigger_price) {
      toast.error('价格触发条件需要填写触发价格')
      return
    }
    if (isPct && !draft.trigger_pct) {
      toast.error('涨跌幅触发需要填写百分比')
      return
    }
    if (isTime && !draft.trigger_time) {
      toast.error('时间触发条件需要填写触发时间')
      return
    }

    const body: Record<string, unknown> = {
      instrument_id: draft.instrument_id.trim().toUpperCase(),
      trigger_type: draft.trigger_type,
      side: draft.side,
      quantity: qty,
      action: draft.action,
    }
    if (!isTime && !isPct) {
      const tp = parseNumberInput(draft.trigger_price)
      if (!Number.isFinite(tp) || tp <= 0) {
        toast.error('触发价格无效')
        return
      }
      body.trigger_price = tp
    }
    if (isPct) {
      const pct = parseNumberInput(draft.trigger_pct)
      if (!Number.isFinite(pct) || pct <= 0) {
        toast.error('涨跌幅必须为正数')
        return
      }
      body.trigger_pct = pct
    }
    if (isTime) body.trigger_time = draft.trigger_time
    if (draft.action === 'LIMIT_ORDER') {
      const p = parseNumberInput(draft.price)
      if (!Number.isFinite(p) || p <= 0) {
        toast.error('限价单需填写有效委托价格')
        return
      }
      body.price = p
    }
    if (draft.expire_at) body.expire_at = draft.expire_at

    setSubmitting(true)
    try {
      const res = await fetch(apiUrl('/api/conditional/simple'), {
        method: 'POST',
        headers: await authHeaders(true),
        credentials: 'include',
        body: JSON.stringify(body),
      })
      if (await handleAuthError(res)) return
      const result = await res.json().catch(() => ({ success: false, detail: '响应解析失败' }))
      if (!res.ok || !result?.success) {
        // ⚖B-5b：昨收缓存陈旧等引擎 fail-closed 文案在此原样透出。
        toast.error(`创建失败: ${result?.detail || result?.error || `HTTP ${res.status}`}`)
        return
      }
      toast.success('条件单创建成功')
      setDraft(EMPTY_DRAFT)
      onCreated()
    } catch {
      toast.error('网络错误，无法创建条件单')
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <div className="space-y-2">
      <p className="text-[10px] text-muted-foreground">
        单一触发条件，到达后下一笔单。涨跌幅触发以 <b>昨收</b> 为基准，由引擎在创建时换算为绝对价。
      </p>
      <div className="grid grid-cols-3 gap-2">
        <div>
          <label className="text-[10px] text-muted-foreground" htmlFor="cond-instrument">标的代码</label>
          <Input
            id="cond-instrument"
            value={draft.instrument_id}
            onChange={(e) => setDraft({ ...draft, instrument_id: e.target.value.toUpperCase() })}
            className="h-6 text-[10px]"
            placeholder="如 600000.SH"
          />
        </div>
        <div>
          <label className="text-[10px] text-muted-foreground" htmlFor="cond-trigger-type">触发类型</label>
          <select
            id="cond-trigger-type"
            className="h-6 w-full rounded border bg-background px-1 text-[10px]"
            value={draft.trigger_type}
            onChange={(e) => setDraft({ ...draft, trigger_type: e.target.value })}
          >
            <option value="PRICE_BELOW">价格≤ (止损/跌破)</option>
            <option value="PRICE_ABOVE">价格≥ (止盈/突破)</option>
            <option value="PCT_BELOW">较昨收跌 X%</option>
            <option value="PCT_ABOVE">较昨收涨 X%</option>
            <option value="TIME_AT">定时触发</option>
          </select>
        </div>
        {isPct ? (
          <div>
            <label className="text-[10px] text-muted-foreground" htmlFor="cond-trigger-pct">涨跌幅 (%)</label>
            <Input
              id="cond-trigger-pct"
              type="number"
              value={draft.trigger_pct}
              onChange={(e) => setDraft({ ...draft, trigger_pct: e.target.value })}
              className="h-6 text-[10px]"
              placeholder="如 5 表示 5%"
            />
          </div>
        ) : isTime ? (
          <div>
            <label className="text-[10px] text-muted-foreground" htmlFor="cond-trigger-time">触发时间</label>
            <Input
              id="cond-trigger-time"
              type="text"
              value={draft.trigger_time}
              onChange={(e) => setDraft({ ...draft, trigger_time: e.target.value })}
              className="h-6 text-[10px]"
              placeholder="如 2026-09-24T14:50:00"
            />
          </div>
        ) : (
          <div>
            <label className="text-[10px] text-muted-foreground" htmlFor="cond-trigger-price">触发价格</label>
            <Input
              id="cond-trigger-price"
              type="number"
              value={draft.trigger_price}
              onChange={(e) => setDraft({ ...draft, trigger_price: e.target.value })}
              className="h-6 text-[10px]"
              placeholder="触发价"
            />
          </div>
        )}
        <div>
          <label className="text-[10px] text-muted-foreground" htmlFor="cond-side">方向</label>
          <select
            id="cond-side"
            className="h-6 w-full rounded border bg-background px-1 text-[10px]"
            value={draft.side}
            onChange={(e) => setDraft({ ...draft, side: e.target.value })}
          >
            <option value="SELL">卖出</option>
            <option value="BUY">买入</option>
          </select>
        </div>
        <div>
          <label className="text-[10px] text-muted-foreground" htmlFor="cond-quantity">数量</label>
          <Input
            id="cond-quantity"
            type="number"
            value={draft.quantity}
            onChange={(e) => setDraft({ ...draft, quantity: e.target.value })}
            className="h-6 text-[10px]"
            placeholder="股数"
          />
        </div>
        <div>
          <label className="text-[10px] text-muted-foreground" htmlFor="cond-action">下单方式</label>
          <select
            id="cond-action"
            className="h-6 w-full rounded border bg-background px-1 text-[10px]"
            value={draft.action}
            onChange={(e) => setDraft({ ...draft, action: e.target.value })}
          >
            <option value="LIMIT_ORDER">限价单</option>
            <option value="MARKET_ORDER">市价单</option>
          </select>
        </div>
        {draft.action === 'LIMIT_ORDER' && (
          <div>
            <label className="text-[10px] text-muted-foreground" htmlFor="cond-price">委托价格</label>
            <Input
              id="cond-price"
              type="number"
              value={draft.price}
              onChange={(e) => setDraft({ ...draft, price: e.target.value })}
              className="h-6 text-[10px]"
              placeholder="限价"
            />
          </div>
        )}
      </div>
      <div className="flex gap-2">
        <Button size="sm" className="h-6 text-[10px]" onClick={handleSubmit} disabled={submitting}>
          {submitting ? '提交中...' : '确认创建'}
        </Button>
      </div>
    </div>
  )
}

// ---------- 主视图 ----------
export function ConditionalOrdersView() {
  const [orders, setOrders] = useState<SimpleConditionalOrder[]>([])
  const [loading, setLoading] = useState(false)
  const [showForm, setShowForm] = useState(false)
  const [canceling, setCanceling] = useState<string | null>(null)

  // R39-05：卸载后 in-flight 请求 resolve 不再 setState
  const mountedRef = useRef(true)
  useEffect(() => {
    mountedRef.current = true
    return () => { mountedRef.current = false }
  }, [])

  async function refresh() {
    if (!mountedRef.current) return
    setLoading(true)
    try {
      const { data, ok, status } = await fetchWithAuth<{ success: boolean; orders: SimpleConditionalOrder[] }>(
        '/api/conditional/simple'
      )
      if (!mountedRef.current) return
      if (!ok) {
        if (status === 403) toast.error('查询条件单失败: 权限不足')
        else if (status === 503) toast.error('查询条件单失败: Engine 暂不可用')
        else if (status === 0) toast.error('查询条件单失败: 网络连接错误')
        else toast.error(`查询条件单失败 (HTTP ${status})`)
        return
      }
      if (data?.orders) setOrders(data.orders)
    } catch {
      if (mountedRef.current) toast.error('查询条件单失败')
    } finally {
      if (mountedRef.current) setLoading(false)
    }
  }

  async function handleCancel(orderId: string) {
    setCanceling(orderId)
    try {
      const res = await fetch(apiUrl('/api/conditional/simple/cancel'), {
        method: 'POST',
        headers: await authHeaders(true),
        credentials: 'include',
        body: JSON.stringify({ order_id: orderId }),
      })
      if (await handleAuthError(res)) return
      const result = await res.json().catch(() => ({ success: false, detail: '响应解析失败' }))
      if (!res.ok || !result?.success) {
        toast.error(`取消失败: ${result?.detail || result?.error || `HTTP ${res.status}`}`)
        return
      }
      toast.success('条件单已取消')
      void refresh()
    } catch {
      toast.error('网络错误，无法取消条件单')
    } finally {
      setCanceling(null)
    }
  }

  useEffect(() => {
    // 初始拉取 + 5s 轮询 —— refresh 内 setState 在 await 之后, 不构成 cascading render
    // eslint-disable-next-line react-hooks/set-state-in-effect
    void refresh()
    const t = setInterval(() => void refresh(), 5000)
    return () => clearInterval(t)
  }, [])

  const pendingCount = orders.filter((o) => ACTIVE_STATUSES.includes(o.status)).length

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <GitBranch className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">条件单</span>
        {pendingCount > 0 && (
          <Badge variant="outline" className="text-[8px] h-3">{pendingCount} 待触发</Badge>
        )}
        <div className="flex-1" />
        <Button
          variant="outline"
          size="sm"
          className="h-5 text-[10px]"
          onClick={() => setShowForm(!showForm)}
        >
          <Plus className="h-3 w-3 mr-1" />
          {showForm ? '收起' : '新建条件单'}
        </Button>
        <Button
          variant="ghost"
          size="sm"
          onClick={refresh}
          disabled={loading}
          aria-label="刷新条件单列表"
          title="刷新"
        >
          <RefreshCw className={`h-3 w-3 ${loading ? 'animate-spin' : ''}`} aria-hidden="true" />
        </Button>
      </div>

      <div className="flex-1 overflow-auto p-3 space-y-3">
        {showForm && (
          <Card>
            <CardHeader className="pb-1">
              <CardTitle className="text-[11px]">新建条件单</CardTitle>
              <CardDescription className="text-[10px]">
                提交后由引擎持久化；条件单在其他端（AI 编排 / 策略层）创建的记录同样出现在下方列表。
              </CardDescription>
            </CardHeader>
            <CardContent>
              <CreateForm onCreated={() => { setShowForm(false); void refresh() }} />
            </CardContent>
          </Card>
        )}

        {orders.length === 0 && !loading && (
          <div className="flex flex-col items-center justify-center py-12 text-muted-foreground">
            <GitBranch className="h-8 w-8 mb-2 opacity-50" />
            <p className="text-[11px]">暂无条件单</p>
            <p className="text-[10px]">点击「新建条件单」创建价格 / 涨跌幅 / 时间触发的委托</p>
          </div>
        )}

        {orders.map((order) => {
          const oid = orderIdOf(order)
          return (
            <Card key={oid || `${order.instrument_id}-${order.trigger_type}`}>
              <CardContent className="py-2 px-3">
                <div className="flex items-center justify-between mb-1">
                  <div className="flex items-center gap-2">
                    <span className="text-[11px] font-mono font-semibold">{order.instrument_id}</span>
                    <Badge variant="outline" className={`text-[8px] h-3 ${order.side === 'BUY' ? 'text-up' : 'text-down'}`}>
                      {order.side === 'BUY' ? '买入' : '卖出'}
                    </Badge>
                    <Badge variant="outline" className={`text-[8px] h-3 ${STATUS_COLORS[order.status] || ''}`}>
                      {STATUS_LABELS[order.status] || order.status}
                    </Badge>
                  </div>
                  {ACTIVE_STATUSES.includes(order.status) && oid && (
                    <Button
                      variant="ghost"
                      size="sm"
                      className="h-5 text-[10px] text-destructive"
                      onClick={() => handleCancel(oid)}
                      disabled={canceling === oid}
                      aria-label={`取消条件单 ${oid}`}
                    >
                      <X className="h-3 w-3 mr-1" />
                      取消
                    </Button>
                  )}
                </div>
                <div className="grid grid-cols-4 gap-2 text-[10px]">
                  <div>
                    <span className="text-muted-foreground">触发条件</span>
                    <p className="font-mono flex items-center gap-1">
                      {order.trigger_type === 'PRICE_ABOVE' && <TrendingUp className="h-3 w-3 text-up" />}
                      {order.trigger_type === 'PRICE_BELOW' && <TrendingDown className="h-3 w-3 text-down" />}
                      {order.trigger_type === 'TIME_AT' && <Clock className="h-3 w-3" />}
                      {TRIGGER_LABELS[order.trigger_type] || order.trigger_type}
                      {order.trigger_price != null ? fmt(order.trigger_price, 2) : ''}
                      {order.trigger_time || ''}
                    </p>
                  </div>
                  <div>
                    <span className="text-muted-foreground">数量</span>
                    <p className="font-mono">{order.quantity}</p>
                  </div>
                  <div>
                    <span className="text-muted-foreground">下单方式</span>
                    <p className="font-mono">
                      {order.action === 'LIMIT_ORDER'
                        ? `限价 ${order.price != null ? fmt(order.price, 2) : ''}`
                        : '市价'}
                    </p>
                  </div>
                  <div>
                    <span className="text-muted-foreground">过期</span>
                    <p className="font-mono">{order.expire_at ?? '永不过期'}</p>
                  </div>
                </div>
                {order.error_message && (
                  <p className="text-[10px] text-destructive mt-1">{order.error_message}</p>
                )}
              </CardContent>
            </Card>
          )
        })}

        <div className="text-[10px] text-muted-foreground space-y-0.5">
          <p><Percent className="inline h-3 w-3" /> 涨跌幅触发以昨收为基准：创建时由引擎换算为绝对价，昨收缓存缺失/陈旧一律拒建。</p>
          <p>价格 / 时间触发的条件单持久化到账本，Engine 重启后自动恢复。</p>
        </div>
      </div>
    </div>
  )
}
