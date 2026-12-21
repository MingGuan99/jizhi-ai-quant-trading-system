import { useState } from 'react'
import { Clock, Plus, AlertTriangle, ArrowUp, ArrowDown } from 'lucide-react'
import { Card, CardHeader, CardTitle, CardDescription, CardContent } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Badge } from '@/components/ui/badge'
import { StatusBadge } from '@/components/common/StatusBadge'
import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { afterHoursQtyError } from '@/lib/afterHours'
import { fmt, parseNumberInput } from '@/lib/format'
import { cn } from '@/lib/utils'
import { toast } from 'sonner'
import { useConfirm } from '@/hooks/useConfirm'
import { useClock } from '@/hooks/useClock'
import { useAppStore } from '@/stores/app'

interface AfterHoursOrder {
  instrument_id: string
  side: string
  quantity: number
  price: number | null
  status: string
  order_id: string | null
  filled_quantity: number | null
  error: string | null
}

export function AfterHoursView() {
  // 下单端点后端为 require_admin；非 admin 只读（按钮禁用 + handler 兜底拦截）
  const isAdmin = useAppStore((s) => s.userRole === 'admin')
  const [showForm, setShowForm] = useState(false)
  const [submitting, setSubmitting] = useState(false)
  const [batchMode, setBatchMode] = useState(false)
  const [draft, setDraft] = useState({
    instrument_id: '',
    side: 'BUY',
    quantity: '',
    price: '',
  })
  const [batchText, setBatchText] = useState('')
  const [recentOrders, setRecentOrders] = useState<AfterHoursOrder[]>([])

  // R58:统一用项目标准 useConfirm 替代 window.confirm
  const { confirm: confirmDialog, ConfirmDialog: AfterHoursConfirmDialog } = useConfirm()

  const { clock, date } = useClock()
  const [hours, minutes] = clock.split(':').map(Number)
  const weekday = new Date(`${date}T00:00:00Z`).getUTCDay()
  const isTradingHours = hours === 15 && minutes >= 5 && minutes <= 30
  const isWeekday = weekday >= 1 && weekday <= 5

  async function handleSubmit() {
    if (!isAdmin) {
      toast.error('无权限：仅 admin 可下单')
      return
    }
    if (!draft.instrument_id || !draft.quantity) {
      toast.error('请填写标的代码和数量')
      return
    }
    // R58:统一用项目标准 useConfirm 替代 window.confirm
    const qtyPreview = parseNumberInput(draft.quantity)
    const pricePreview = draft.price ? parseNumberInput(draft.price) : NaN
    const ok = await confirmDialog({
      title: '确认盘后委托',
      message: `确认以${Number.isFinite(pricePreview) ? ` ${pricePreview} 元` : '市价'}${draft.side === 'BUY' ? '买入' : '卖出'} ${draft.instrument_id} ${Number.isFinite(qtyPreview) ? qtyPreview : ''} 股?此为盘后固定价格交易,不可撤销。`,
      confirmLabel: '确认下单',
      variant: 'destructive',
    })
    if (!ok) return
    // R54-01：严格 parseNumberInput 拒绝 "100,50" / "100abc" 等"半数字"，避免静默截断
    const qty = parseNumberInput(draft.quantity)
    // 板块口径同步 (24h 审计发现⑨): 688 科创板 ≥200 股可 1 股递增, 其余 100 整数倍
    // R4-FRONT-2（第四批独立审计 2026-09-29）：先 trim 再判 —— 后端 REST 侧会
    // strip 后按权威判 STAR，前端未 trim 时 ' 689009.SH' 判 100（错拒合法 250）。
    const qtyError = afterHoursQtyError(draft.instrument_id.trim(), qty)
    if (qtyError) {
      toast.error(qtyError)
      return
    }
    setSubmitting(true)
    try {
      const body: Record<string, unknown> = {
        instrument_id: draft.instrument_id,
        side: draft.side,
        quantity: qty,
      }
      if (draft.price) {
        const p = parseNumberInput(draft.price)
        if (!Number.isFinite(p)) { toast.error('价格无效'); setSubmitting(false); return }
        body.price = p
      }
      const res = await fetch(apiUrl('/api/after_hours/place'), {
        method: 'POST',
        headers: await authHeaders(true),
        credentials: 'include',
        body: JSON.stringify(body),
      })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      const result = await res.json().catch(() => ({}))
      if (!res.ok) {
        toast.error(`下单失败: ${result?.detail || '未知错误'}`)
        return
      }
      if (result.success) {
        toast.success(`盘后委托成功: ${result.instrument_id}`)
        setRecentOrders((prev) => [result, ...prev])
        setShowForm(false)
        setDraft({ instrument_id: '', side: 'BUY', quantity: '', price: '' })
      } else {
        toast.error(`下单失败: ${result.error || '未知错误'}`)
      }
    } catch {
      toast.error('网络错误')
    } finally {
      setSubmitting(false)
    }
  }

  async function handleBatchSubmit() {
    if (!isAdmin) {
      toast.error('无权限：仅 admin 可下单')
      return
    }
    if (!batchText.trim()) {
      toast.error('请输入批量委托数据')
      return
    }
    // R58:P0 批量资金操作,统一走 useConfirm destructive
    const ok = await confirmDialog({
      title: '确认批量盘后下单',
      message: '确认批量提交盘后固定价格委托?输入的每一行将作为一笔独立委托执行,不可撤销。',
      confirmLabel: '确认批量下单',
      variant: 'destructive',
    })
    if (!ok) return
    setSubmitting(true)
    try {
      const lines = batchText.trim().split('\n').filter((l) => l.trim())
      let invalidCount = 0
      const orders = lines.flatMap((line) => {
        // P3 修复：分隔符同时支持半角/全角逗号（中文编辑器粘贴「，」常见）
        const parts = line.split(/[,，\t]+/).map((s) => s.trim())
        // R54-01：严格 parseNumberInput 拒绝 "100,50" / "100abc" / "100.50.25" 等"半数字"，
        // 避免批量 CSV 粘贴时静默把欧式逗号小数截断为整数下错单
        const qty = parseNumberInput(parts[2] || '')
        // 与后端一致: 板块口径 —— 688 科创板 ≥200 股可 1 股递增, 其余 100 整数倍
        const validQty = afterHoursQtyError(parts[0] || '', qty) === null
        if (!validQty) {
          invalidCount++
          return []
        }
        // P3 修复：价格字段存在但解析失败时整行剔除（修复前静默回落 undefined → 收盘价，
        // 用户输入垃圾价格无任何提示，卖出方向会以收盘价挂单）
        const priceParsed = parts[3] ? parseNumberInput(parts[3]) : NaN
        if (parts[3] != null && parts[3] !== '' && !Number.isFinite(priceParsed)) {
          invalidCount++
          return []
        }
        return [{
          instrument_id: parts[0] || '',
          side: (parts[1] || 'BUY').toUpperCase(),
          quantity: qty,
          price: Number.isFinite(priceParsed) ? priceParsed : undefined,
        }]
      })
      const valid = orders.filter((o) => o.instrument_id && o.quantity > 0)
      if (valid.length === 0) {
        toast.error('无有效委托数据')
        return
      }
      if (invalidCount > 0) {
        toast.warning(`已跳过 ${invalidCount} 行无效数据（科创板需≥200 股可 1 股递增、创业板需 100 整数倍，价格需为有效数字）`)
      }
      const res = await fetch(apiUrl('/api/after_hours/batch'), {
        method: 'POST',
        headers: await authHeaders(true),
        credentials: 'include',
        body: JSON.stringify({ orders: valid }),
      })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      const result = await res.json().catch(() => ({}))
      if (!res.ok) {
        toast.error(`批量下单失败: ${result?.detail || '未知错误'}`)
        return
      }
      if (result.success) {
        // 后端批量 ack 恒 success:true，逐笔结果在 success_count / results，
        // 只看 result.success 会把部分/全部失败误报为全部成功
        const perOrder: Array<{ success?: boolean; error?: string; reason?: string }> =
          Array.isArray(result.results) ? result.results : []
        const successCount = typeof result.success_count === 'number'
          ? result.success_count
          : perOrder.length > 0
            ? perOrder.filter((r) => r?.success !== false).length
            : valid.length
        const failCount = valid.length - successCount
        const firstFail = perOrder.find((r) => r && r.success === false)
        const firstReason = firstFail?.error || firstFail?.reason || ''
        const reasonSuffix = firstReason ? `（首个失败原因: ${firstReason}）` : ''
        if (failCount <= 0) {
          toast.success(`批量委托已提交: ${successCount} 笔全部成功`)
          setBatchText('')
          setShowForm(false)
        } else if (successCount > 0) {
          toast.warning(`批量委托部分成功: 成功 ${successCount} / 失败 ${failCount}${reasonSuffix}`)
        } else {
          toast.error(`批量委托全部失败: ${failCount} 笔${reasonSuffix}`)
        }
      } else {
        toast.error(`批量下单失败: ${result.error || '未知错误'}`)
      }
    } catch {
      toast.error('网络错误')
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <Clock className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">盘后固定价格交易</span>
        <Badge variant={isTradingHours && isWeekday ? 'default' : 'outline'} className="text-[8px] h-3">
          {isTradingHours && isWeekday ? '交易中' : '非交易时段'}
        </Badge>
        <div className="flex-1" />
        <Button variant="outline" size="sm" className="h-5 text-[10px]" disabled={!isAdmin} title={isAdmin ? undefined : '仅 admin 可下单'} onClick={() => { setShowForm(!showForm); setBatchMode(false) }}>
          <Plus className="h-3 w-3 mr-1" />
          单笔下单
        </Button>
        <Button variant="outline" size="sm" className="h-5 text-[10px]" disabled={!isAdmin} title={isAdmin ? undefined : '仅 admin 可下单'} onClick={() => { setShowForm(!showForm); setBatchMode(true) }}>
          <Plus className="h-3 w-3 mr-1" />
          批量下单
        </Button>
      </div>

      <div className="flex-1 overflow-auto p-3 space-y-3">
        {!isAdmin && (
          <div className="flex items-center gap-2 rounded border border-amber-500/30 bg-amber-500/10 p-2">
            <AlertTriangle className="h-3.5 w-3.5 text-amber-500 shrink-0" />
            <span className="text-[10px] text-amber-600">当前为只读：非 admin 无法提交盘后委托</span>
          </div>
        )}
        {!isWeekday && (
          <div className="flex items-center gap-2 rounded border border-amber-500/30 bg-amber-500/10 p-2">
            <AlertTriangle className="h-3.5 w-3.5 text-amber-500 shrink-0" />
            <span className="text-[10px] text-amber-600">今日非交易日</span>
          </div>
        )}
        {isWeekday && !isTradingHours && (
          <div className="flex items-center gap-2 rounded border border-blue-500/30 bg-blue-500/10 p-2">
            <Clock className="h-3.5 w-3.5 text-blue-500 shrink-0" />
            <span className="text-[10px] text-blue-600">盘后交易时段: 15:05 - 15:30（仅交易日）</span>
          </div>
        )}

        {showForm && !batchMode && (
          <Card>
            <CardHeader className="pb-1">
              <CardTitle className="text-[11px]">盘后固定价格委托</CardTitle>
              <CardDescription className="text-[10px]">仅科创板(688 股票/689 存托凭证)和创业板(30xxxx)支持</CardDescription>
            </CardHeader>
            <CardContent className="space-y-2">
              <div className="grid grid-cols-2 gap-2">
                <div>
                  <label htmlFor="ah-instrument" className="text-[10px] text-muted-foreground">标的代码</label>
                  <Input
                    id="ah-instrument"
                    value={draft.instrument_id}
                    onChange={(e) => setDraft({ ...draft, instrument_id: e.target.value.toUpperCase() })}
                    className="h-6 text-[10px]"
                    placeholder="如 688001.SH"
                  />
                </div>
                <div>
                  <label htmlFor="ah-side" className="text-[10px] text-muted-foreground">方向</label>
                  <select
                    id="ah-side"
                    className="h-6 w-full rounded border bg-background px-1 text-[10px]"
                    value={draft.side}
                    onChange={(e) => setDraft({ ...draft, side: e.target.value })}
                  >
                    <option value="BUY">买入</option>
                    <option value="SELL">卖出</option>
                  </select>
                </div>
                <div>
                  <label htmlFor="ah-quantity" className="text-[10px] text-muted-foreground">数量(科创≥200可1股递增/创业板100整数倍)</label>
                  <Input
                    id="ah-quantity"
                    type="number"
                    value={draft.quantity}
                    onChange={(e) => setDraft({ ...draft, quantity: e.target.value })}
                    className="h-6 text-[10px]"
                    placeholder="股数"
                  />
                </div>
                <div>
                  <label htmlFor="ah-price" className="text-[10px] text-muted-foreground">价格(可选)</label>
                  <Input
                    id="ah-price"
                    type="number"
                    value={draft.price}
                    onChange={(e) => setDraft({ ...draft, price: e.target.value })}
                    className="h-6 text-[10px]"
                    placeholder="默认收盘价"
                  />
                </div>
              </div>
              <div className="flex gap-2">
                <Button size="sm" className="h-5 text-[10px]" onClick={handleSubmit} disabled={submitting}>
                  {submitting ? '提交中...' : '确认下单'}
                </Button>
                <Button variant="ghost" size="sm" className="h-5 text-[10px]" onClick={() => setShowForm(false)}>
                  取消
                </Button>
              </div>
            </CardContent>
          </Card>
        )}

        {showForm && batchMode && (
          <Card>
            <CardHeader className="pb-1">
              <CardTitle className="text-[11px]">批量盘后委托</CardTitle>
              <CardDescription className="text-[10px]">每行一条: 代码,方向,数量,价格(可选)</CardDescription>
            </CardHeader>
            <CardContent className="space-y-2">
              <textarea
                className="w-full h-24 rounded border bg-background p-1.5 text-[10px] font-mono resize-none"
                value={batchText}
                onChange={(e) => setBatchText(e.target.value)}
                placeholder={"688001.SH,BUY,1000\n300001.SZ,SELL,500,15.50"}
              />
              <div className="flex gap-2">
                <Button size="sm" className="h-5 text-[10px]" onClick={handleBatchSubmit} disabled={submitting}>
                  {submitting ? '提交中...' : '批量提交'}
                </Button>
                <Button variant="ghost" size="sm" className="h-5 text-[10px]" onClick={() => setShowForm(false)}>
                  取消
                </Button>
              </div>
            </CardContent>
          </Card>
        )}

        {recentOrders.length > 0 && (
          <Card>
            <CardHeader className="pb-1">
              <CardTitle className="text-[11px]">最近委托</CardTitle>
            </CardHeader>
            <CardContent>
              <table className="w-full text-[10px]">
                <thead>
                  <tr className="border-b text-muted-foreground">
                    <th className="text-left py-1 font-normal">标的</th>
                    <th className="text-left py-1 font-normal">方向</th>
                    <th className="text-right py-1 font-normal">数量</th>
                    <th className="text-right py-1 font-normal">价格</th>
                    <th className="text-left py-1 font-normal">状态</th>
                  </tr>
                </thead>
                <tbody className="font-mono">
                  {recentOrders.map((o, i) => (
                    // 稳定 key：优先 order_id；无 order_id 时用字段组合 + 下标兜底
                    // （新单前插导致纯 index key 会整列重挂载，StatusBadge 状态闪烁）
                    <tr key={o.order_id ?? `${o.instrument_id}-${o.side}-${o.quantity}-${o.price ?? 'close'}-${o.status}-${i}`} className="border-b">
                      <td className="py-0.5">{o.instrument_id}</td>
                      <td className={cn('inline-flex items-center gap-0.5', o.side === 'BUY' ? 'text-up' : 'text-down')}>
                        {o.side === 'BUY'
                          ? <ArrowUp className="h-2.5 w-2.5" aria-hidden="true" />
                          : <ArrowDown className="h-2.5 w-2.5" aria-hidden="true" />}
                        {o.side === 'BUY' ? '买入' : '卖出'}
                      </td>
                      <td className="text-right">{o.quantity}</td>
                      <td className="text-right">{o.price != null ? fmt(o.price, 2) : '收盘价'}</td>
                      <td>
                        {o.status
                          ? <StatusBadge status={o.status} label={o.status} className="text-[8px] h-3" />
                          : <Badge variant="outline" className="text-[8px] h-3">--</Badge>}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </CardContent>
          </Card>
        )}

        <Card>
          <CardHeader className="pb-1">
            <CardTitle className="text-[11px]">交易规则</CardTitle>
          </CardHeader>
          <CardContent className="text-[10px] space-y-1 text-muted-foreground">
            <p>交易时间：交易日 15:05 - 15:30</p>
            <p>支持板块：科创板(688 股票/689 存托凭证)、创业板(30xxxx)</p>
            <p>成交价格：当日收盘价（固定价格）</p>
            {/* BUG-J2-3 方向同步 (24h 审计发现⑨): 买入须≥收盘价、卖出须≤收盘价,
                旧文案方向正好相反, 按 UI 指引操作 100% 被 Manager 拒 */}
            <p>买入价不能低于收盘价，卖出价不能高于收盘价</p>
            <p>科创板单笔 200~1,000,000 股/份、超出 200 部分可 1 股递增；创业板须为 100 股整数倍</p>
          </CardContent>
        </Card>
      </div>
      <AfterHoursConfirmDialog />
    </div>
  )
}
