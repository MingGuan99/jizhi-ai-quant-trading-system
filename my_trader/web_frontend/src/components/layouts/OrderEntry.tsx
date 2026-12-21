import { useEffect, useId, useRef, useState, useCallback, memo } from 'react'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Select } from '@/components/ui/select'
import { fmt, parseNumberInput, buyQuantityError, getLotSize } from '@/lib/format'
import type { OrderType, QuoteData, PositionData } from '@/types'
import { toast } from 'sonner'
import { cn, devNoop } from '@/lib/utils'
import { OrderConfirmDialog } from './OrderConfirmDialog'
import { authHeaders, apiUrl, handleAuthError, detailText, detailFlags } from '@/lib/auth'
import { useConfirm } from '@/hooks/useConfirm'
import { useAppStore } from '@/stores/app'
import { pctChange } from '@/lib/quoteMath'
import { ShieldAlert, Bot } from 'lucide-react'
import {
  type AlgoPreset,
  fetchAlgoPresets,
  submitAlgoOrderByPreset,
} from '@/lib/algoPresets'
// [AI原生平台 2026-05-16] 篮子下单顶级 UI 已隐藏, OrderEntry "加入篮子" 按钮失去落地页, 也一并隐藏.
// basket.ts 文件保留供未来 feature flag 复用; AI 工具 submit_basket_order / RemoteStrategy.execute_basket() 仍可用.
// import { appendBasketLeg, basketBufferCount, clearBasketBuffer } from '@/lib/basket'

// ── 快速下单模式 ─────────────────────────────────────────────────────────────
const QUICK_MODE_KEY = 'hx_quick_order_mode'
const SUBMIT_TIMEOUT_MS = 10_000

function loadQuickMode(): boolean {
  try { return localStorage.getItem(QUICK_MODE_KEY) === 'true' } catch { return false }
}
function saveQuickMode(v: boolean): void {
  try { localStorage.setItem(QUICK_MODE_KEY, String(v)) } catch { devNoop('OrderEntry:saveQuickMode') }
}

interface Props {
  instrumentId: string
  quote: QuoteData | undefined
  positions: PositionData[]
  side: 'BUY' | 'SELL'
  setSide: (s: 'BUY' | 'SELL') => void
  price: string
  setPrice: (s: string) => void
  qty: number
  setQty: (n: number) => void
  orderType: OrderType
  setOrderType: (t: OrderType) => void
}

const ORDER_TYPES: { id: OrderType; label: string }[] = [
  { id: 'LIMIT', label: '限价' },
  { id: 'MARKET', label: '市价' },
  { id: 'STOP_LOSS', label: '止损' },
  { id: 'STOP_PROFIT', label: '止盈' },
]

// getLotSize 已统一到 @/lib/format（权威源唯一），支持可选 quote 参数优先采用
// 交易所真实 lot_size。下方下单路径统一调 lib/format.getLotSize(instrumentId, quote)。


const ORDER_COOLDOWN_MS = 500

// 数量/价格绝对上界 — 纯「防手滑」护栏, 只拦截多按几个 0 级别的荒谬输入;
// 交易所单笔申报上限 / 最小价位等业务规则由后端风控权威校验, 前端不硬编码。
// F-011 (2026-08-16)：与后端 cmd_submit_order 的 100 万股上限对齐（api.py
// quantity > 1_000_000 → 400）—— 护栏宽于后端时后端直接 400 且用户看不到护栏提示。
const MAX_ORDER_QTY = 1_000_000
const MAX_ORDER_PRICE = 1_000_000

// R40-03：原实现把 submittingRef.current / lastSubmitRef.current 作为 render-time 读取，
// 但 ref 变化不触发 re-render → 一旦 submit 开始或冷却中，按钮 disabled / ShieldAlert 视觉
// 状态延迟刷新（要等下一次外部 prop 变化才同步）。改为直接接收 boolean state，由父组件
// 在 ref 镜像更新时同步 setState — onClick 仍由父组件的 ref guard 把守同步性，UI 与
// 状态彻底一致。
const OrderEntryButton = memo(function OrderEntryButton({
  side,
  quickMode,
  submitting,
  coolingDown,
  disabled,
  disabledTitle,
  algoLabel,
  onClick,
}: {
  side: 'BUY' | 'SELL'
  quickMode: boolean
  submitting: boolean
  coolingDown: boolean
  disabled: boolean
  /** F12：disabled 时的悬停提示（如"连接断开，无法下单"），无则 undefined */
  disabledTitle?: string
  algoLabel?: string | null
  onClick: () => void
}) {
  const [clicked, setClicked] = useState(false)
  // 按下后 150ms "高亮"视觉态。原裸 setTimeout 无 cleanup,组件 unmount 后
  // 仍会触发 setClicked(false) on unmounted component → React act() warning,
  // 在 vitest 并行跑时污染下一个测试(SettingsPanel.test.tsx flaky 的根因)。
  // 用 ref 跟踪 timer,handleClick 重入时先清旧,unmount 时 cleanup。
  const clickTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null)
  useEffect(() => {
    return () => {
      if (clickTimerRef.current) {
        clearTimeout(clickTimerRef.current)
        clickTimerRef.current = null
      }
    }
  }, [])

  const handleClick = useCallback(() => {
    if (submitting || coolingDown) return
    setClicked(true)
    if (clickTimerRef.current) clearTimeout(clickTimerRef.current)
    clickTimerRef.current = setTimeout(() => {
      clickTimerRef.current = null
      setClicked(false)
    }, 150)
    onClick()
  }, [submitting, coolingDown, onClick])

  return (
    <Button
      variant={side === 'BUY' ? 'up' : 'down'}
      size="sm"
      onClick={handleClick}
      disabled={disabled || submitting || coolingDown}
      title={disabled ? disabledTitle : undefined}
      className={cn(
        'h-9 flex-1 text-sm font-bold tracking-wider transition-transform',
        quickMode && 'border-2 border-yellow-500',
        clicked && 'scale-95',
      )}
    >
      {algoLabel
        ? `启动算法 · ${algoLabel}`
        : side === 'BUY'
          ? '买入下单 (F1)'
          : '卖出下单 (F2)'}
      {(submitting || coolingDown) && (
        <ShieldAlert className="ml-1 h-3 w-3 animate-pulse" aria-label="防重锁" />
      )}
    </Button>
  )
})

export function OrderEntry({ instrumentId, quote, positions, side, setSide, price, setPrice, qty, setQty, orderType, setOrderType }: Props) {
  // F12 修复 (2026-08-07)：订阅 WS 连接态 —— 断连时禁用下单按钮并在键盘路径拦截，
  // 避免请求打到后端才 503/超时，用户误以为已下单。
  const connected = useAppStore((s) => s.connected)
  const tradeChannel = useAppStore((s) => s.tradeChannel)
  const stateRef = useRef({ instrumentId, qty, price, orderType, quote, side })
  useEffect(() => { stateRef.current = { instrumentId, qty, price, orderType, quote, side } })
  const [confirmOpen, setConfirmOpen] = useState(false)
  const [pendingSide, setPendingSide] = useState<'BUY' | 'SELL'>(side)
  const [quickMode, setQuickMode] = useState(loadQuickMode)
  // [算法订单二级选项] 'normal' 走 /api/commands/submit_order, 其它走 /api/algo/orders + preset_id
  const [algoPresetId, setAlgoPresetId] = useState<string>('normal')
  const [algoPresets, setAlgoPresets] = useState<AlgoPreset[]>([])
  // dockview 可同时挂多个下单面板, 用 useId 保证 label htmlFor 的控件 id 全局唯一
  const uid = useId().replace(/:/g, '')
  const algoPreset = algoPresetId === 'normal'
    ? null
    : algoPresets.find((p) => p.id === algoPresetId) ?? null
  // F-003 (2026-08-16)：xtquant 适配器仅支持 LIMIT/MARKET (xttrader_submit.py:539)，
  // 止损/止盈单在该通道必被柜台拒收 —— 直接隐藏选项，避免用户走完校验+确认全流程才拿柜台报错。
  // AU-004 (2026-08-16 审计)：华鑫通道同样必失败 —— NT_ORDER_TYPE_TO_HUAXIN 无
  // STOP 映射 (constants.py 抛 ValueError)。实盘通道一律不提供 STOP，仅 paper 保留。
  const stopTypesSupported = tradeChannel === 'paper'
  const visibleOrderTypes = stopTypesSupported
    ? ORDER_TYPES
    : ORDER_TYPES.filter((t) => t.id !== 'STOP_LOSS' && t.id !== 'STOP_PROFIT')
  // XTFE-010 (2026-08-17): 切通道后 STOP 单幽灵选中 —— F-003/AU-004 只隐藏了选项入口,
  // orderType 残留 STOP_* 时按钮死锁在 disabled、提交必被 validate 拦截。切换后自动回退
  // LIMIT 并提示, 与"通道不支持止损/止盈"的既有提示语义一致
  useEffect(() => {
    if (!stopTypesSupported && (orderType === 'STOP_LOSS' || orderType === 'STOP_PROFIT')) {
      setOrderType('LIMIT')
      toast.info('当前通道不支持止损/止盈单，已自动切换为限价单')
    }
  }, [tradeChannel, stopTypesSupported, orderType, setOrderType])
  // F-002：胖手指二次确认走项目标准 useConfirm（destructive）
  const { confirm: confirmDialog, ConfirmDialog: FatFingerConfirmDialog } = useConfirm()
  useEffect(() => {
    let active = true
    fetchAlgoPresets()
      .then((presets) => { if (active) setAlgoPresets(presets) })
      .catch(() => { /* presets 拉不到不影响普通下单 */ })
    return () => { active = false }
  }, [])
  // R40-03：ref 保持同步路径的"防重锁"语义（onClick / F1 / F2 / Enter 内 if guard 同步读取），
  // state 镜像驱动按钮的 disabled / ShieldAlert 视觉表现 — 两者一起更新避免视觉滞后。
  const submittingRef = useRef(false)
  const lastSubmitRef = useRef(0)
  const [submittingState, setSubmittingState] = useState(false)
  const [coolingDownState, setCoolingDownState] = useState(false)
  const cooldownTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null)
  const submitTimeoutRef = useRef<ReturnType<typeof setTimeout> | null>(null)

  const validate = useCallback((): boolean => {
    const { instrumentId: iid, qty: q, price: p, orderType: ot, quote: qt, side: sd } = stateRef.current
    if (!iid) { toast.warning('请先选择标的'); return false }
    // R53-01：严格解析 — 拒绝 "100,50" / "100.50.25" / "100abc" 等会被 parseFloat 静默
    // 截断的输入。金融终端下单不容忍"用户以为提交了 A 实际提交了 B"的解析歧义。
    const priceNum = parseNumberInput(p)
    const isAlgo = algoPreset !== null
    if (!isAlgo && (ot === 'LIMIT' || ot === 'STOP_LOSS' || ot === 'STOP_PROFIT')) {
      if (!p || !Number.isFinite(priceNum) || priceNum <= 0) {
        toast.error('请输入有效价格')
        return false
      }
      if (priceNum > MAX_ORDER_PRICE) {
        toast.error('价格超出合理上限，请检查是否多输了位数')
        return false
      }
    }
    if (isAlgo && p && (!Number.isFinite(priceNum) || priceNum <= 0 || priceNum > MAX_ORDER_PRICE)) {
      // 算法单价格 = price_limit(可选), 填了就要合法; 不填走市价兜底.
      toast.error('限价兜底无效;留空走市价')
      return false
    }
    // F-003：通道不支持止损/止盈时直接拒绝（选项已隐藏, 防切换通道前残留的 STOP 状态直达提交）
    if (!stopTypesSupported && (ot === 'STOP_LOSS' || ot === 'STOP_PROFIT')) {
      toast.error('当前通道不支持止损/止盈单')
      return false
    }
    const lotSize = getLotSize(iid, qt)
    const qtyNum = Number(q)
    if (!Number.isFinite(qtyNum) || qtyNum <= 0) {
      toast.error('数量必须为正数')
      return false
    }
    // D1（申报数量契约差集审计 2026-09-28）：BUY 校验收敛到 buyQuantityError
    // 单源 —— 科创板（lot=200 即 688/689）单笔 ≥200 后可 1 股/份递增，
    // 201/250/299 是合法申报，旧 `% lot` 校验会整单错拒；主板/转债仍整倍。
    // 债-48 (2026-09-14): A 股仅买入须整手; 卖出允许零股(持仓含零股须可
    // 一次性卖出; 平仓量回填的零头仓曾被本校验自拦)。
    if (sd === 'BUY') {
      const qtyErr = buyQuantityError(qtyNum, lotSize)
      if (qtyErr) { toast.error(qtyErr); return false }
    } else if (!Number.isInteger(qtyNum)) {
      // SELL 零股合法但仍须整数股（200.5 不是可申报数量）
      toast.error('数量必须为整数')
      return false
    }
    if (qtyNum > MAX_ORDER_QTY) {
      toast.error('数量超出合理上限，请检查是否多输了位数')
      return false
    }
    // 算法单价格上限不强制落在涨跌停区间 (price_limit 可以高于/低于涨跌停, AlgoExecutor 兜底)
    if (!isAlgo && qt && priceNum) {
      const upper = qt.upper_limit ?? 0
      const lower = qt.lower_limit ?? 0
      if (upper > 0 && priceNum > upper) {
        toast.error('价格超出涨停限制')
        return false
      }
      if (lower > 0 && priceNum < lower) {
        toast.error('价格低于跌停限制')
        return false
      }
    }
    return true
  }, [algoPreset, stopTypesSupported])

  const doSubmitWithSide = useCallback(async (s: 'BUY' | 'SELL') => {
    await doSubmitCore(s)
    // doSubmitCore 是组件内 function 声明,每 render 新引用; 加 deps 会让 useCallback 失效.
    // 行为依赖闭包内最新 props/state, 不需要也不应通过 deps 重新订阅.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  const requestSubmit = useCallback((s: 'BUY' | 'SELL') => {
    if (submittingRef.current) return
    // F12：键盘 Enter/快捷路径也要过断连门控（按钮 disabled 只挡得住点击）
    if (!useAppStore.getState().connected) {
      toast.error('连接已断开，无法下单')
      return
    }
    const now = Date.now()
    if (now - lastSubmitRef.current < ORDER_COOLDOWN_MS) return
    if (!validate()) return
    lastSubmitRef.current = now
    // R40-03：触发 cooldown 视觉态；到期或重新提交时由 timer/finally 重置
    setCoolingDownState(true)
    if (cooldownTimerRef.current) clearTimeout(cooldownTimerRef.current)
    cooldownTimerRef.current = setTimeout(() => {
      cooldownTimerRef.current = null
      setCoolingDownState(false)
    }, ORDER_COOLDOWN_MS)
    // 算法单一律弹确认 (审批一致性 — 不允许 quickMode 跳过)
    if (quickMode && algoPreset === null) {
      setPendingSide(s)
      void doSubmitWithSide(s)
    } else {
      setPendingSide(s)
      setConfirmOpen(true)
    }
  }, [validate, quickMode, doSubmitWithSide, algoPreset])

  // R40-03：组件卸载时清理 cooldown timer，避免对已卸载组件 setState 报警
  useEffect(() => {
    return () => {
      if (cooldownTimerRef.current) {
        clearTimeout(cooldownTimerRef.current)
        cooldownTimerRef.current = null
      }
      // F-015 (2026-08-16)：卸载时同步清理提交超时提示 timer，避免对已卸载组件弹 toast
      if (submitTimeoutRef.current) {
        clearTimeout(submitTimeoutRef.current)
        submitTimeoutRef.current = null
      }
    }
  }, [])

  useEffect(() => {
    function onKey(e: KeyboardEvent) {
      const tag = (e.target as HTMLElement | null)?.tagName
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return
      // F-016 (2026-08-16)：按住按键产生的自动重复事件直接忽略, 防误触发重复提交
      if (e.repeat) return
      // B2-CAND-01修复：移除F1/F2全局监听，避免与useTradingShortcuts双重绑定导致双重下单
      // F1/F2快捷键统一由useTradingShortcuts处理（市价快速单语义，与ShortcutsOverlay文档一致）
      if (quickMode && e.key === 'Enter') {
        e.preventDefault()
        const focusTag = (document.activeElement as HTMLElement | null)?.tagName
        if (focusTag !== 'INPUT' && focusTag !== 'TEXTAREA' && focusTag !== 'SELECT') {
          requestSubmit(side)
        }
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [requestSubmit, quickMode, side])

  async function doSubmitCore(
    submitSide: 'BUY' | 'SELL',
    fatFingerConfirmed = false,
    fatFingerConfirmToken: string | null = null,
  ) {
    const { instrumentId: iid, qty: q, price: p, orderType: ot } = stateRef.current
    if (submittingRef.current) return
    submittingRef.current = true
    // R40-03：state 镜像同步驱动 OrderEntryButton 视觉态
    setSubmittingState(true)

    // 超时保护：10秒后提示用户去委托列表确认 (避免后端慢响应时用户误以为未下单而重复点击; 不释放防重锁)
    if (submitTimeoutRef.current) clearTimeout(submitTimeoutRef.current)
    submitTimeoutRef.current = setTimeout(() => {
      // 超时保护：仅提示用户去委托列表确认, 不释放 submittingRef / setSubmittingState / lastSubmitRef。
      // 若释放防重锁, cooldown(ORDER_COOLDOWN_MS)过期后用户可再次点击, 而首单可能仍在后端处理中 → 重复下单。
      // 保持锁直到后端最终返回(doSubmitCore 的 finally 会释放 submittingRef / setSubmittingState)。
      toast.warning('下单请求超时,请到委托列表确认是否已成')
    }, SUBMIT_TIMEOUT_MS)

    try {
      // 算法单路径 — 走 /api/algo/orders + preset_id
      if (algoPreset !== null) {
        const priceLimit = p ? parseNumberInput(p) : NaN
        const result = await submitAlgoOrderByPreset({
          symbol: iid,
          side: submitSide,
          total_qty: q,
          preset_id: algoPreset.id,
          price_limit: Number.isFinite(priceLimit) && priceLimit > 0 ? priceLimit : null,
          notes: `from OrderEntry · ${algoPreset.label}`,
        })
        if (result.ok) {
          toast.success(`${algoPreset.label} 已启动: ${result.id}`)
        } else if (result.status !== 401) {
          toast.error(`算法单启动失败: ${result.detail}`)
        }
        return
      }
      // 普通下单路径
      const body: Record<string, unknown> = {
        symbol: iid,
        side: submitSide,
        order_type: ot,
        quantity: q,
      }
      if (ot !== 'MARKET' && p) {
        // R53-01：与 validate() 同口径 — 严格解析，拒绝任何 parseFloat 会静默接受的"半数字"输入。
        const pp = parseNumberInput(p)
        if (!Number.isFinite(pp)) { toast.error('价格无效'); return }
        body.price = pp
      }
      // F-006 (2026-08-16)：与其他资金路径（撤单/改单/平仓）对齐，显式携带 account_id
      // 精确路由，不再依赖 X-Account-Id 头（该头仅命中纯数字账户 id）。
      const activeAccountId = useAppStore.getState().activeAccountId
      if (activeAccountId && activeAccountId !== 'default') {
        body.account_id = activeAccountId
      }
      if (fatFingerConfirmed) body.fat_finger_confirmed = true
      if (fatFingerConfirmToken) body.fat_finger_confirm_token = fatFingerConfirmToken

      // F-002 (2026-08-16)：胖手指保护触发时引擎返回结构化 flags, 前端弹确认后带
      // fat_finger_confirmed 重提 —— 修复"确认流断裂、保护触发即死路"。
      // 24H-001 (2026-08-17)：引擎不再裸信任自报布尔 —— 重提必须携带拒绝 ack
      // 下发的一次性令牌 fat_finger_confirm_token (与订单上下文绑定, 用后即焚)。
      type SubmitOutcome =
        | { kind: 'done' }
        | { kind: 'fat_finger'; reason: string; token: string | null }
      const submitOnce = async (): Promise<SubmitOutcome> => {
        const res = await fetch(apiUrl('/api/commands/submit_order'), {
          credentials: 'include',
          method: 'POST',
          headers: await authHeaders(true),
          body: JSON.stringify(body),
        })
        // R40-01：session 过期需立刻踢登，而不是只 toast 让用户在"假登录"状态下反复重试
        if (await handleAuthError(res)) return { kind: 'done' }
        if (!res.ok) {
          if (res.status === 503) { toast.error('Engine 暂不可用，订单未发送'); return { kind: 'done' } }
          const err = await res.json().catch(() => ({}))
          const flags = detailFlags(err.detail)
          if (flags?.fat_finger_triggered) {
            return {
              kind: 'fat_finger',
              reason: typeof flags.fat_finger_reason === 'string'
                ? flags.fat_finger_reason
                : '数量或金额超出保护阈值',
              token: typeof flags.fat_finger_confirm_token === 'string'
                ? flags.fat_finger_confirm_token
                : null,
            }
          }
          toast.error(`下单失败: ${detailText(err.detail, `HTTP ${res.status}`)}`)
          return { kind: 'done' }
        }
        toast.success(`${submitSide === 'BUY' ? '买入' : '卖出'} ${iid} ${q} 股 已提交`)
        return { kind: 'done' }
      }

      const outcome = await submitOnce()
      if (outcome.kind === 'fat_finger' && !fatFingerConfirmed) {
        const ok = await confirmDialog({
          title: '胖手指保护触发',
          message: `引擎风控已拦截本单（${outcome.reason}）。确认仍要继续下单吗？`,
          confirmLabel: '确认继续下单',
          variant: 'destructive',
        })
        if (!ok) return
        body.fat_finger_confirmed = true
        if (outcome.token) body.fat_finger_confirm_token = outcome.token
        const retry = await submitOnce()
        // 24H-001：令牌被拒（过期/上下文不符/已用）时引擎会再次拒绝并下发新令牌 ——
        // 此时不再循环弹确认, 明确告知失败让用户重新发起。
        if (retry.kind === 'fat_finger') {
          toast.error(`二次确认无效（${retry.reason}），请重新发起下单`)
        }
      }
    } catch (e) {
      toast.error(`下单异常: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      submittingRef.current = false
      // R40-03：state 镜像同步释放，按钮视觉态立即从"防重锁"恢复
      setSubmittingState(false)
      if (submitTimeoutRef.current) {
        clearTimeout(submitTimeoutRef.current)
        submitTimeoutRef.current = null
      }
    }
  }

  /** 确认弹窗确认后提交 */
  async function doSubmit() {
    try {
      await doSubmitCore(pendingSide)
    } catch (e) {
      toast.error(`提交异常: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      setConfirmOpen(false)
    }
  }

  const presets = [
    { label: '买1', value: quote?.bid_price, cls: 'text-up' },
    { label: '卖1', value: quote?.ask_price, cls: 'text-down' },
    { label: '涨停', value: quote?.upper_limit, cls: 'text-up' },
    { label: '跌停', value: quote?.lower_limit, cls: 'text-down' },
  ]

  const isMarketOrder = orderType === 'MARKET'

  return (
    <div className="flex flex-col gap-2 overflow-auto p-2">
      <div className="grid grid-cols-2 gap-1">
        <Button
          variant={side === 'BUY' ? 'up' : 'outline'}
          size="sm"
          onClick={() => setSide('BUY')}
          className="h-8 text-xs"
        >
          买入 (F1)
        </Button>
        <Button
          variant={side === 'SELL' ? 'down' : 'outline'}
          size="sm"
          onClick={() => setSide('SELL')}
          className="h-8 text-xs"
        >
          卖出 (F2)
        </Button>
      </div>

      <div className="grid grid-cols-4 gap-1">
        {visibleOrderTypes.map((t) => (
          <Button
            key={t.id}
            variant={orderType === t.id ? 'default' : 'outline'}
            size="sm"
            disabled={algoPreset !== null}
            onClick={() => {
              setOrderType(t.id)
              if (t.id === 'MARKET') setPrice('')
            }}
            className="h-6 px-0 text-[10px]"
            title={algoPreset !== null ? '算法单类型由模板决定' : undefined}
          >
            {t.label}
          </Button>
        ))}
      </div>

      <div className="grid grid-cols-[40px_1fr] items-center gap-2">
        <label htmlFor={`oe-${uid}-algo`} className="text-[11px] text-muted-foreground">执行</label>
        <Select
          id={`oe-${uid}-algo`}
          value={algoPresetId}
          onChange={(e) => {
            const v = e.target.value
            setAlgoPresetId(v)
            // 切到算法模式时把价格清空 (走 price_limit 语义) 或保持; 二者皆合理.
            // 算法模式下 quickMode 不生效 — 提交一律弹确认 (审批一致性).
          }}
          options={[
            { value: 'normal', label: '普通 · 单笔下单' },
            ...algoPresets.map((p) => ({ value: p.id, label: `算法 · ${p.label}` })),
          ]}
          className="h-7 text-xs"
        />
      </div>
      {algoPreset && (
        <div className="flex items-start gap-1.5 rounded border border-blue-500/30 bg-blue-500/[0.06] px-2 py-1 text-[10px] text-blue-600 dark:text-blue-300">
          <Bot className="mt-0.5 h-3 w-3 shrink-0" aria-hidden="true" />
          <div className="flex-1 leading-tight">
            <span className="font-semibold">{algoPreset.algo_type}</span>{' '}
            {algoPreset.description}
            <span className="ml-1 font-mono opacity-80">
              ({algoPreset.slices}片 / {Math.round(algoPreset.duration_sec / 60)}分钟 / 显露{algoPreset.display_qty})
            </span>
          </div>
        </div>
      )}

      {!isMarketOrder && (
        <>
          <div className="grid grid-cols-[40px_1fr] items-center gap-2">
            <label htmlFor={`oe-${uid}-price`} className="text-[11px] text-muted-foreground">价格</label>
            <Input
              id={`oe-${uid}-price`}
              value={price}
              onChange={(e) => setPrice(e.target.value)}
              placeholder="点击五档填入"
              className="h-7 font-mono text-xs tabular-nums"
            />
          </div>

          <div className="grid grid-cols-4 gap-1">
            {presets.map((p) => (
              <Button
                key={p.label}
                variant="outline"
                size="sm"
                disabled={p.value == null}
                onClick={() => p.value != null && setPrice(fmt(p.value))}
                className={cn('h-6 px-0 text-[10px] font-mono', p.cls)}
              >
                {p.label} {p.value != null && p.value > 0 ? fmt(p.value) : ''}
              </Button>
            ))}
          </div>
        </>
      )}

      <div className="grid grid-cols-[40px_1fr] items-center gap-2">
        <label htmlFor={`oe-${uid}-qty`} className="text-[11px] text-muted-foreground">数量</label>
        <Input
          id={`oe-${uid}-qty`}
          type="number"
          min={getLotSize(instrumentId, quote)}
          step={getLotSize(instrumentId, quote)}
          value={qty}
          onChange={(e) => setQty(Number(e.target.value) || 0)}
          className="h-7 font-mono text-xs tabular-nums"
        />
      </div>

      <div className="grid grid-cols-4 gap-1">
        {(() => {
          const ls = getLotSize(instrumentId, quote)
          return [ls, ls * 5, ls * 10, ls * 20].map((n) => (
            <Button key={n} variant="outline" size="sm" onClick={() => setQty(n)} className="h-6 px-0 text-[10px]">
              {n}
            </Button>
          ))
        })()}
      </div>

      {(() => {
        // F-005 (2026-08-16)：持仓辅助按钮语义 = 平仓快捷量 —— 卖出侧匹配多头持仓、
        // 买入侧匹配空头持仓。旧实现方向写反：买侧挂"平仓量"却匹配多头(实为加仓)，
        // 卖侧平仓时按钮反而不出现。
        const existingPos = positions.find(
          (p) => p.instrument_id === instrumentId && (side === 'BUY' ? p.side === 'SHORT' : p.side === 'LONG'),
        )
        if (!existingPos || existingPos.quantity <= 0) return null
        // O4（2026-09-30）：半仓快捷量按板块合法申报粒度取整 —— 主板 floor 到
        // lot（非整百主动卖出非法）；科创（lot=200）≥200 后 1 股递增，half ≥ lot
        // 时精确使用（688 持仓 500 半仓 = 250 合法可卖，旧实现 floor 到 200 损失
        // 精度），不足 lot 时无合法半仓量降级提示。
        const ls = getLotSize(instrumentId, quote)
        const halfRaw = Math.floor(existingPos.quantity / 2)
        const halfQty = ls === 200 ? (halfRaw >= ls ? halfRaw : 0) : Math.floor(halfRaw / ls) * ls
        // XFU-132 (2026-08-19, M-6): 原「同仓」按钮与「平仓量」行为完全相同
        // (都 setQty 满仓量) —— 删除重复项, 保留「半仓 / 平仓量」两个语义明确的按钮
        return (
          <div className="grid grid-cols-2 gap-1">
            <Button
              variant="outline"
              size="sm"
              className="h-6 px-0 text-[9px]"
              onClick={() => {
                if (halfQty > 0) {
                  setQty(halfQty)
                } else {
                  // BUG-O1 修复：持仓 < 2 手无法减半，提示用户而非回填满仓（原 || ls 在 1 手时回填满仓误导）
                  toast.warning(`持仓 ${existingPos.quantity} 不足 ${ls * 2}，无法减半`)
                }
              }}
              title={`半仓 ${halfQty || '（持仓不足 2 手）'}`}
            >
              半仓
            </Button>
            <Button
              variant="outline"
              size="sm"
              className="h-6 px-0 text-[9px] text-destructive hover:text-destructive"
              onClick={() => setQty(existingPos.quantity)}
              title="平仓数量"
            >
              平仓量
            </Button>
          </div>
        )
      })()}

      {quote && (
        <div className="rounded bg-muted/50 px-2 py-1 text-[10px] text-muted-foreground">
          预估金额: {isMarketOrder ? '市价' : (qty && price ? (() => {
            const p = +price
            const est = Number.isFinite(p) && Number.isFinite(qty) ? qty * p : NaN
            return Number.isFinite(est) ? fmt(est) : '—'
          })() : '—')}
          {quote && !isMarketOrder && price && (
            <span className="ml-2">
              {/* F-014 (2026-08-16)：该值实为相对昨收涨跌幅, 原标签"占涨停空间"语义不符 */}
              相对昨收: {(() => { const pc = quote.pre_close; const pp = +price; const pct = Number.isFinite(pp) && pc != null && Number.isFinite(pc) ? pctChange(pp, pc) : null; return pct != null ? pct.toFixed(2) : '—' })()}%
            </span>
          )}
        </div>
      )}

      <div className="flex gap-1">
        <OrderEntryButton
          side={side}
          quickMode={quickMode}
          submitting={submittingState}
          coolingDown={coolingDownState}
          // 算法模式下 price 是 price_limit (可选), 数量必填; 普通模式下 LIMIT 价格必填
          // F12：断连时禁用提交（含算法单路径），悬停给出原因
          disabled={
            !connected
            || !instrumentId
            || qty <= 0
            || (algoPreset === null && orderType !== 'MARKET' && !price)
          }
          disabledTitle={!connected ? '连接断开，无法下单' : undefined}
          algoLabel={algoPreset?.label}
          onClick={() => requestSubmit(side)}
        />
        <Button
          variant={quickMode ? 'default' : 'outline'}
          size="sm"
          disabled={algoPreset !== null}
          className={cn(
            'h-9 w-9 shrink-0 p-0 text-[10px]',
            quickMode && 'bg-yellow-500 text-black hover:bg-yellow-600',
          )}
          title={
            algoPreset !== null
              ? '算法单一律弹确认 (审批一致性)'
              : quickMode
                ? '快速下单已开启：点击关闭'
                : '开启快速下单：跳过确认弹窗'
          }
          onClick={() => {
            const next = !quickMode
            setQuickMode(next)
            saveQuickMode(next)
          }}
        >
          快速
        </Button>
      </div>

      {quickMode && algoPreset === null && (
        <div className="rounded border border-yellow-500/40 bg-yellow-500/10 px-2 py-1 text-[10px] text-yellow-400">
          快速模式：下单无需确认，Enter 键可直接提交
        </div>
      )}

      {/* [AI原生平台 2026-05-16] "加入篮子" 二级入口已隐藏 (BasketView 顶级 UI 同步隐藏);
          走 AI 工具 submit_basket_order 或 RemoteStrategy.execute_basket() 替代. */}

      <OrderConfirmDialog
        open={confirmOpen}
        instrumentId={instrumentId}
        side={pendingSide}
        orderType={orderType}
        price={price}
        qty={qty}
        algoPreset={algoPreset}
        onConfirm={doSubmit}
        onCancel={() => setConfirmOpen(false)}
      />
      <FatFingerConfirmDialog />
    </div>
  )
}
