import { useEffect } from 'react'
import { toast } from 'sonner'
import { apiUrl, authHeaders, handleAuthError, detailText } from '@/lib/auth'
import { useAppStore } from '@/stores/app'
import { useConfirm } from '@/hooks/useConfirm'
import { buyQuantityError, getLotSize } from '@/lib/format'
import { ACTIVE_ORDER_STATUSES, type PositionSide } from '@/types'

/**
 * F1 修复 (2026-08-07)：多账户过滤唯一口径。
 * activeAccountId 为空或 'default' 时不过滤（单账户/未选账户兼容）；
 * 否则仅匹配该账户的订单/持仓（缺省 account_id 视为 'default'）。
 */
function matchActiveAccount(accountId: string | undefined, activeAccountId: string): boolean {
  if (!activeAccountId || activeAccountId === 'default') return true
  return (accountId || 'default') === activeAccountId
}

/**
 * F12 修复 (2026-08-07)：断连门控。WS 断开时资金路径快捷键直接拒绝并提示，
 * 避免请求打到后端才 503/超时，让用户误以为已下单/已撤单。
 */
function ensureConnected(): boolean {
  if (useAppStore.getState().connected) return true
  toast.error('连接已断开，无法执行交易操作')
  return false
}

export type QuickQtyPreset = 100 | 200 | 500 | 1000 | 5000

let _tradingMode = false

export function isTradingMode(): boolean {
  return _tradingMode
}

export function setTradingMode(v: boolean) {
  _tradingMode = v
}

// 快捷键下单链路读 useAppStore.getState().selectedInstrument（F1/F2/F4 接线恢复）。
// 旧的模块级 _selectedSymbol / getSelectedSymbol / setSelectedSymbol 已移除：
// 它们在生产中无调用方，导致 _selectedSymbol 恒为 ''、F1/F2/F4 失效。
// 旧的 _onTradingModeChange / _onQuickQtyChange 订阅机制（仅 useTradingShortcutsInternal
// 测试用 hook 赋值）已随该 hook 一并移除：订阅器恒为 null，?.() 调用是 no-op 死代码。

let _quickQty: QuickQtyPreset = 100

export function getQuickQty(): QuickQtyPreset {
  return _quickQty
}

export function setQuickQty(q: QuickQtyPreset) {
  _quickQty = q
}

async function doQuickBuy() {
  const symbol = useAppStore.getState().selectedInstrument
  if (!symbol) {
    toast.warning('请先在行情列表中选中一个标的')
    return
  }
  const qty = getQuickQty()
  if (!Number.isFinite(qty) || qty <= 0) {
    toast.error('下单数量无效')
    return
  }
  // F-026 (2026-08-16)+D1(2026-09-28)：快速单与 OrderEntry 同口径 ——
  // buyQuantityError 单源（科创板 ≥200 可 1 股递增，主板整倍）。
  const lotSize = getLotSize(symbol)
  const qtyErr = buyQuantityError(qty, lotSize)
  if (qtyErr) {
    toast.error(`${symbol}: ${qtyErr}`)
    return
  }
  try {
    const res = await fetch(apiUrl('/api/commands/submit_order'), {
      method: 'POST',
      headers: await authHeaders(true),
      credentials: 'include',
      body: JSON.stringify({ symbol, side: 'BUY', order_type: 'MARKET', quantity: qty }),
      signal: AbortSignal.timeout(10_000),
    })
    // R40-01：session 过期需立刻踢登，否则用户在"假登录"状态下反复重试快捷键
    if (await handleAuthError(res)) return
    if (res.ok) {
      toast.success(`快速买入 ${symbol} ${qty}股 已提交`)
    } else {
      const j = await res.json().catch(() => ({}))
      // F-002：detail 可能是结构化 {message, flags}, 统一取人话 message
      toast.error(`买入失败: ${detailText(j.detail, res.statusText)}`)
    }
  } catch (e) {
    if ((e as { name?: string }).name === 'TimeoutError') {
      toast.error('买入请求超时（10s），请检查 Engine 连接')
    } else {
      toast.error('买入请求失败，Engine 可能离线')
    }
  }
}

async function doQuickSell() {
  const symbol = useAppStore.getState().selectedInstrument
  if (!symbol) {
    toast.warning('请先在行情列表中选中一个标的')
    return
  }
  const qty = getQuickQty()
  if (!Number.isFinite(qty) || qty <= 0) {
    toast.error('下单数量无效')
    return
  }
  // D7（申报数量契约差集审计 2026-09-28）：SELL 不适用整手约束 —— 零股余额
  // 可一次性申报卖出（与 OrderEntry 债-48 同口径，修前快捷键错拒合法零股卖）；
  // 仅保留整数校验。
  if (!Number.isInteger(qty)) {
    toast.error('数量必须为整数')
    return
  }
  try {
    const res = await fetch(apiUrl('/api/commands/submit_order'), {
      method: 'POST',
      headers: await authHeaders(true),
      credentials: 'include',
      body: JSON.stringify({ symbol, side: 'SELL', order_type: 'MARKET', quantity: qty }),
      signal: AbortSignal.timeout(10_000),
    })
    // R40-01：同 doQuickBuy
    if (await handleAuthError(res)) return
    if (res.ok) {
      toast.success(`快速卖出 ${symbol} ${qty}股 已提交`)
    } else {
      const j = await res.json().catch(() => ({}))
      // F-002：detail 可能是结构化 {message, flags}, 统一取人话 message
      toast.error(`卖出失败: ${detailText(j.detail, res.statusText)}`)
    }
  } catch (e) {
    if ((e as { name?: string }).name === 'TimeoutError') {
      toast.error('卖出请求超时（10s），请检查 Engine 连接')
    } else {
      toast.error('卖出请求失败，Engine 可能离线')
    }
  }
}

// F1 修复 (2026-08-07)：symbol / side 改由 handler 确认后传入。
// 旧实现 side 硬编码 'LONG'，空头持仓按 F4 会朝错误方向发平仓单（该 BUY 回补时发 SELL）。
// XFU-112 (2026-08-19)：显式携带 quantity —— xtquant 通道 close_position 要求显式
// 数量（None 不做全量兜底），不带则每次必 400。
async function doQuickClosePosition(symbol: string, side: PositionSide, quantity: number) {
  // S-007-followup-fix(2026-05-24 max-recall P0):多账户场景从 store 取
  // activeAccountId,显式发给后端避免 dispatcher 静默落第一账户.
  const activeAccountId = useAppStore.getState().activeAccountId
  const body: Record<string, unknown> = { symbol, side, quantity }
  if (activeAccountId && activeAccountId !== 'default') {
    body.account_id = activeAccountId
  }
  try {
    const res = await fetch(apiUrl('/api/commands/close_position'), {
      method: 'POST',
      headers: await authHeaders(true),
      credentials: 'include',
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(10_000),
    })
    // R40-01：同 doQuickBuy
    if (await handleAuthError(res)) return
    if (res.ok) {
      toast.success(`平仓 ${symbol} 已提交`)
    } else {
      const j = await res.json().catch(() => ({}))
      // F-002：detail 可能是结构化 {message, flags}, 统一取人话 message
      toast.error(`平仓失败: ${detailText(j.detail, res.statusText)}`)
    }
  } catch (e) {
    if ((e as { name?: string }).name === 'TimeoutError') {
      toast.error('平仓请求超时（10s），请检查 Engine 连接')
    } else {
      toast.error('平仓请求失败，Engine 可能离线')
    }
  }
}

async function doQuickCancelAll() {
  // S-007-followup-fix:多账户场景从 store 取 activeAccountId 透传顶层.
  const st = useAppStore.getState()
  const activeAccountId = st.activeAccountId
  // B5-001修复：从store读取真实挂单ID，避免发送空数组导致假成功
  // 新发现1修复：过滤条件改用 ACTIVE_ORDER_STATUSES（含 PARTIALLY_FILLED），
  //   部分成交挂单的剩余量仍挂着，按"全部撤单"语义应被撤掉（与 types 定义一致，DRY）。
  // F1 修复 (2026-08-07)：叠加 matchActiveAccount 账户过滤，
  //   多账户下 F3 不再误撤其他账户的挂单（与 handler 确认弹窗里的笔数同口径）。
  const allOrders = st.orders || []
  const pendingOrderIds = allOrders
    .filter(o => ACTIVE_ORDER_STATUSES.has(o.status) && matchActiveAccount(o.account_id, activeAccountId))
    .map(o => o.order_id)

  if (pendingOrderIds.length === 0) {
    toast.info('当前无挂单可撤')
    return
  }

  // F-031 (2026-08-16)：后端 batch_cancel 单次上限 100 笔（api.py order_ids > 100 → 400），
  // 前端按 100 分片顺序提交，避免整批被后端直接拒收。
  const BATCH_MAX = 100
  const chunks: string[][] = []
  for (let i = 0; i < pendingOrderIds.length; i += BATCH_MAX) {
    chunks.push(pendingOrderIds.slice(i, i + BATCH_MAX))
  }

  let totalCancelled = 0
  let totalFailed = 0
  try {
    for (const chunk of chunks) {
      const body: Record<string, unknown> = { order_ids: chunk }
      if (activeAccountId && activeAccountId !== 'default') {
        body.account_id = activeAccountId
      }
      const res = await fetch(apiUrl('/api/commands/batch_cancel'), {
        method: 'POST',
        headers: await authHeaders(true),
        credentials: 'include',
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(10_000),
      })
      // R40-01：同 doQuickBuy
      if (await handleAuthError(res)) return
      if (!res.ok) {
        toast.error('撤单失败')
        return
      }
      const data = await res.json().catch(() => ({}))
      // F-028 (2026-08-16)：响应缺 cancelled/failed 字段时不得兜底为"全部成功" —— 提示结果未知
      if (typeof data.cancelled !== 'number') {
        toast.warning('撤单请求已发出，结果未知，请刷新委托列表确认')
        return
      }
      totalCancelled += data.cancelled
      totalFailed += data.failed ?? 0
    }
  } catch (e) {
    if ((e as { name?: string }).name === 'TimeoutError') {
      toast.error('撤单请求超时（10s），请检查 Engine 连接')
    } else {
      toast.error('撤单请求失败')
    }
    return
  }
  if (totalFailed > 0) {
    toast.warning(`撤单完成：${totalCancelled} 笔成功，${totalFailed} 笔失败`)
  } else {
    toast.success(`全部撤单已提交：${totalCancelled} 笔`)
  }
}

export function useTradingShortcuts() {
  // R58 收尾：F1/F2 二次确认改用项目标准 useConfirm，替代原 window.confirm
  // （其他 view 已统一，useTradingShortcuts 是唯一遗漏的 P0 资金路径）。
  // 暴露 ConfirmDialog 让 App.tsx 在 JSX 渲染 portal 触发对话框可见。
  const { confirm: confirmDialog, ConfirmDialog: TradingShortcutsConfirmDialog } = useConfirm()

  useEffect(() => {
    async function handler(e: KeyboardEvent) {
      const tag = (e.target as HTMLElement | null)?.tagName
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return
      // K2-011: 快捷键帮助浮层等模态 UI 打开期间 (ShortcutsOverlay setTradingMode(true))
      // 阻断交易快捷键, 防 F1~F5/Alt+1~5 穿透触发真实交易
      if (isTradingMode()) return
      // F-027 (2026-08-16)：按住按键产生的自动重复事件直接忽略, 防确认弹窗反复闪/误确认
      if (e.repeat) return

      // R58 收尾：F1 快速买入加 useConfirm 二次确认（替代 window.confirm）
      if (e.key === 'F1' && !e.ctrlKey && !e.altKey && !e.shiftKey) {
        e.preventDefault()
        if (!ensureConnected()) return
        const ok = await confirmDialog({
          title: '快速买入',
          message: '确认以市价买入当前选中标的？此操作不可撤销。',
          confirmLabel: '确认买入',
          variant: 'destructive',
        })
        if (!ok) return
        doQuickBuy()
        return
      }

      // R58 收尾：F2 快速卖出加 useConfirm 二次确认（替代 window.confirm）
      if (e.key === 'F2' && !e.ctrlKey && !e.altKey && !e.shiftKey) {
        e.preventDefault()
        if (!ensureConnected()) return
        const ok = await confirmDialog({
          title: '快速卖出',
          message: '确认以市价卖出当前选中标的？此操作不可撤销。',
          confirmLabel: '确认卖出',
          variant: 'destructive',
        })
        if (!ok) return
        doQuickSell()
        return
      }

      // F1 修复 (2026-08-07)：F3 快速撤单补二次确认（资金路径与 F1/F2 同标准），
      // 且确认文案里的笔数与真实撤单范围都按 activeAccountId 过滤。
      if (e.key === 'F3' && !e.ctrlKey && !e.altKey && !e.shiftKey) {
        e.preventDefault()
        if (!ensureConnected()) return
        const st = useAppStore.getState()
        const pendingCount = (st.orders || []).filter(
          (o) => ACTIVE_ORDER_STATUSES.has(o.status) && matchActiveAccount(o.account_id, st.activeAccountId),
        ).length
        if (pendingCount === 0) {
          toast.info('当前无挂单可撤')
          return
        }
        const ok = await confirmDialog({
          title: '快速撤单',
          // F-029 (2026-08-16)：未选具体账户（''/default）时撤单范围是所有账户 —— 文案必须如实
          message: `确认撤销${st.activeAccountId && st.activeAccountId !== 'default' ? '当前账户' : '所有账户'} ${pendingCount} 笔挂单？此操作不可撤销。`,
          confirmLabel: '确认撤单',
          variant: 'destructive',
        })
        if (!ok) return
        doQuickCancelAll()
        return
      }

      // F1 修复 (2026-08-07)：F4 快速平仓补二次确认；按 (选中标的 + 当前账户)
      // 定位真实持仓，无持仓直接提示不发单；平仓方向取持仓自身 side，
      // 杜绝旧实现硬编码 'LONG' 导致空头持仓反向发单。
      if (e.key === 'F4' && !e.ctrlKey && !e.altKey && !e.shiftKey) {
        e.preventDefault()
        if (!ensureConnected()) return
        const st = useAppStore.getState()
        const symbol = st.selectedInstrument
        if (!symbol) {
          toast.warning('请先在行情列表中选中一个标的')
          return
        }
        const positions = (st.positions || []).filter(
          (p) => p.instrument_id === symbol && p.quantity > 0 && matchActiveAccount(p.account_id, st.activeAccountId),
        )
        if (positions.length === 0) {
          toast.warning('当前标的不存在持仓，无需平仓')
          return
        }
        const side = positions[0].side
        // F-030 (2026-08-16)：同标的多条持仓（含对锁）只平第一条 —— 文案如实提示剩余持仓
        const extraNote = positions.length > 1 ? `（另有 ${positions.length - 1} 条同标的持仓不会被平）` : ''
        const ok = await confirmDialog({
          title: '快速平仓',
          message: `确认以市价平掉 ${symbol} ${side === 'SHORT' || side === 'SELL_SHORT' ? '空头' : '多头'} 持仓？此操作不可撤销。${extraNote}`,
          confirmLabel: '确认平仓',
          variant: 'destructive',
        })
        if (!ok) return
        doQuickClosePosition(symbol, side, positions[0].quantity)
        return
      }

      // Ctrl+Shift+E 紧急停止统一由 App.tsx 的 defs[] 注册, 避免重复触发
      if (e.altKey && !e.ctrlKey && !e.shiftKey) {
        const qtyMap: Record<string, QuickQtyPreset> = {
          '1': 100,
          '2': 200,
          '3': 500,
          '4': 1000,
          '5': 5000,
        }
        if (qtyMap[e.key]) {
          e.preventDefault()
          setQuickQty(qtyMap[e.key])
          toast.info(`快速下单数量: ${qtyMap[e.key]}`, { duration: 1500 })
          return
        }
      }
    }

    window.addEventListener('keydown', handler)
    return () => window.removeEventListener('keydown', handler)
  }, [confirmDialog])

  return { ConfirmDialog: TradingShortcutsConfirmDialog }
}

