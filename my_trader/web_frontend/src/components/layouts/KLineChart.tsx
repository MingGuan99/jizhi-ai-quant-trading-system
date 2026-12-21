import { useEffect, useRef, useState, useMemo, useCallback } from 'react'
import {
  init,
  dispose,
  type Chart,
  type KLineData,
  type DataLoaderGetBarsParams,
  type PeriodType,
} from 'klinecharts'
import { DARK_CHART_STYLES, CHART_COLORS } from '@/lib/chart-theme'
import type { QuoteData, PositionData } from '@/types'
import { useAppStore } from '@/stores/app'
import { cn, devNoop } from '@/lib/utils'
import {
  oneMinuteMap,
  cumulVolStateMap,
  aggregate1m,
  aggregateToDay,
  aggregateToPeriod,
  toKLineData,
  _validateServerKlineBar,
  normalizeDayBarTimes,
  mergeLiveTail,
  anySynthetic,
  type ChartBars,
} from './KLineChart.aggregate'
import { cstDayStartMs } from '@/lib/format'
import { useFontZoom } from '@/contexts/font-zoom.hooks'
import { Button } from '@/components/ui/button'
import { DataQualityBanner } from '@/components/backtest/shared/DataQualityBanner'
import {
  DropdownMenu, DropdownMenuTrigger, DropdownMenuContent, DropdownMenuItem, DropdownMenuLabel, DropdownMenuSeparator,
} from '@/components/ui/dropdown-menu'
import { Popover } from '@/components/ui/popover'
import {
  ChevronDown, Settings, Camera, Maximize2, Minimize2,
  Minus, TrendingUp, Square, MoveRight, Slash, GitCompare, Eraser, Crosshair as CrosshairIcon, RotateCcw,
} from 'lucide-react'
import { fetchWithAuth } from '@/lib/auth'
import { toast } from 'sonner'
import { subscribeKlineBar, type KlineBarPayload } from '@/lib/kline-bar-bus'
import { safeGetLs, safeSetLs } from '@/lib/safeLs'

const PERIOD_LS_KEY = 'hx-kline-period-v1'
const MA_VISIBLE_LS_KEY = 'hx-kline-ma-visible-v1'
// store selector 兜底用稳定空数组,避免 `?? []` 每 render 产 fresh ref → 触发 effect deps 抖动.
const EMPTY_ORDERS: never[] = []
const EMPTY_POSITIONS: never[] = []
// 复权类型 LS key — 跨标的 / 跨会话保留用户的复权偏好.
// 默认 'none' (不复权 / 除权显示): 与后端原硬编码行为一致, 不破坏现有看图基线.
// 想看价格连续的用户切到 'front' (前复权, A 股商业看盘软件默认) 即可, LS 记忆.
const FQ_LS_KEY = 'hx-kline-fq-v1'
// K 线 REST 超时：后端有 30s 墙钟超时，前端必须有上界，否则请求悬挂时
// loading 会永久转圈（引擎离线/线程池饱和时实测可无限等待）。
const KLINE_FETCH_TIMEOUT_MS = 30_000

interface KlineBarsResponse {
  bars: { t: number; o: number; h: number; l: number; c: number; v: number; synthetic?: boolean }[]
  error?: string
}

interface Props {
  instrumentId: string
  quote?: QuoteData
  className?: string
  visible?: boolean
  /** 指定入口的首次周期；未指定时恢复用户上次选择。 */
  initialPeriod?: string
}

const PERIODS: { id: string; label: string; type: PeriodType; span: number }[] = [
  { id: '1m', label: '1分', type: 'minute', span: 1 },
  { id: '5m', label: '5分', type: 'minute', span: 5 },
  { id: '15m', label: '15分', type: 'minute', span: 15 },
  { id: '30m', label: '30分', type: 'minute', span: 30 },
  { id: '60m', label: '60分', type: 'minute', span: 60 },
  { id: '1d', label: '日线', type: 'day', span: 1 },
  { id: '1w', label: '周线', type: 'week', span: 1 },
  { id: '1M', label: '月线', type: 'month', span: 1 },
  { id: '1y', label: '年线', type: 'year', span: 1 },
]

// 复权按钮组. label 与 `/api/kline/bars?fq=` 后端枚举对齐:
//   - none : 不复权 / 除权显示 (原始价格, 历史上每次除权日会出现价格跳空)
//   - front: 前复权 (以最新价为基准向历史调整, 价格序列连续 — 看技术形态用)
//   - back : 后复权 (以最早上市价为基准向后累乘, 反映持仓累计收益)
// title 给一行说明, 让不熟悉复权的用户也能 hover 看到含义.
type FqId = 'none' | 'front' | 'back'
const FQ_TYPES: { id: FqId; label: string; title: string }[] = [
  { id: 'front', label: '前复权', title: '前复权：以最新价为基准向历史调整，价格序列连续' },
  { id: 'back', label: '后复权', title: '后复权：以上市初价为基准累乘除权因子' },
  { id: 'none', label: '除权', title: '除权（不复权）：显示原始价格，除权日会出现价格跳空' },
]

// klinecharts v10 内置指标。主图叠加：MA；副图：余下。
// ADX/ENV/ATR 不在 v10 内置集合中，已剔除（DMI 内含 ADX 序列，等价覆盖）。
const SUB_INDICATORS = ['VOL', 'MACD', 'KDJ', 'RSI', 'BOLL'] as const
const EXTRA_INDICATORS = [
  'SAR', 'EMA', 'WR', 'CCI', 'BIAS',
  'OBV', 'PSY', 'ROC', 'TRIX', 'VR',
  'MTM', 'DMI',
] as const

// 绘图工具集合（全部用 klinecharts v10 内置 overlay）。
// groupId='user-draw' 让一键清除按钮可批量删；订单标记用 'order-mark' 区分。
const DRAW_TOOLS: { id: string; label: string; Icon: typeof Minus }[] = [
  { id: 'horizontalStraightLine', label: '水平线', Icon: Minus },
  { id: 'segment', label: '线段', Icon: Slash },
  { id: 'straightLine', label: '直线', Icon: TrendingUp },
  { id: 'rayLine', label: '射线', Icon: MoveRight },
  { id: 'rect', label: '矩形', Icon: Square },
  { id: 'fibonacciLine', label: '斐波那契', Icon: GitCompare },
]
const DRAW_GROUP_ID = 'user-draw'
const ORDER_GROUP_ID = 'order-mark'
const COST_GROUP_ID = 'cost-line'

function fmtVolHuman(v: number | undefined | null): string {
  const n = typeof v === 'number' && Number.isFinite(v) ? v : 0
  if (n >= 1e8) return `${(n / 1e8).toFixed(2)}亿`
  if (n >= 1e4) return `${(n / 1e4).toFixed(2)}万`
  return n.toFixed(0)
}

export function KLineChart({ instrumentId, quote, className, visible = true, initialPeriod }: Props) {
  const hostRef = useRef<HTMLDivElement | null>(null)
  const chartRef = useRef<Chart | null>(null)
  // klinecharts 通过 subscribeBar 把它内部的 callback 注入给我们；我们持有此 cb，
  // 每根新柱子或同根 tick 更新都调一下，由 klinecharts 自己合并到主图。
  const subscribeBarCbRef = useRef<((data: KLineData) => void) | null>(null)
  const orderOverlayIdsRef = useRef<Map<string, string>>(new Map())
  const subIndicatorIdsRef = useRef<Map<string, string>>(new Map())
  const maIndicatorIdRef = useRef<string | null>(null)
  // 历史向左懒加载：getBars(type='forward') 时需要拿到当前最早 timestamp 之前的更多 bars。
  // klinecharts 自己会把 timestamp 传给我们，但同时记录一个上限避免无限请求。
  const oldestLoadedTsRef = useRef<number | null>(null)
  const forwardExhaustedRef = useRef<boolean>(false)
  // K2-002：数据会话令牌（切标的/切周期后丢弃在途旧响应），见 dataLoader effect。
  const dataSessionRef = useRef(0)
  const costLineIdRef = useRef<string | null>(null)
  // klinecharts v10 的 setSymbol/setPeriod 都会触发 resetData + _processDataLoad('init') →
  // 同一帧两次 setX 会发起两个并发 getBars (虽然 dataLoader 闭包都用新 periodDef 数据正确,
  // 但浪费一次后端请求 + 抖动 ~10ms). 用 prev key ref 分离两个调用, 仅在对应字段变化时触发.
  // 首次 mount 时 prev='' 都会判变, 但 store._period 此前未定义会被 _processDataLoad 守卫
  // 跳过, 所以首屏仍只发 1 次请求.
  const prevSymbolKeyRef = useRef<string>('')
  const prevPeriodKeyRef = useRef<string>('')

  const fontZoom = useFontZoom()
  type OrderRow = {
    instrument_id: string
    status: string
    side?: string
    avg_fill_price?: number | null
    filled_quantity?: number
    order_id?: string | null
    timestamp_ns?: number | bigint
  }
  const orders: OrderRow[] = useAppStore((s: { orders?: OrderRow[] }) => s.orders ?? EMPTY_ORDERS) ?? EMPTY_ORDERS
  const positions: PositionData[] = useAppStore((s: { positions?: PositionData[] }) => s.positions ?? EMPTY_POSITIONS) ?? EMPTY_POSITIONS

  // 默认日线: 双击行情列表跳进来 / 首次打开 K 线时, 看日线最符合通用看盘预期.
  // 读 LS 记忆用户上次切换的周期, 跨标的 / 跨会话保留.
  const [periodId, setPeriodId] = useState<string>(() => {
    if (initialPeriod && PERIODS.some((p) => p.id === initialPeriod)) return initialPeriod
    const saved = safeGetLs(PERIOD_LS_KEY)
    if (saved && PERIODS.some((p) => p.id === saved)) return saved
    return '1d'
  })
  useEffect(() => { safeSetLs(PERIOD_LS_KEY, periodId) }, [periodId])

  // 复权类型. 默认 'none' 保持与后端原硬编码一致 (不破坏现有看图基线);
  // 用户首次切到前/后复权后 LS 记住偏好, 跨标的 / 跨会话保留.
  const [fqType, setFqType] = useState<FqId>(() => {
    const saved = safeGetLs(FQ_LS_KEY) as FqId | null
    if (saved && FQ_TYPES.some((f) => f.id === saved)) return saved
    return 'none'
  })
  useEffect(() => { safeSetLs(FQ_LS_KEY, fqType) }, [fqType])
  const [subIndicators, setSubIndicators] = useState<string[]>(['VOL', 'MACD'])
  const [extraIndicators, setExtraIndicators] = useState<string[]>([])
  const [maParams, setMaParams] = useState<number[]>([5, 10, 20])
  // K2-003：MA 参数输入框的本地草稿（null = 跟随 maParams 显示），blur/Enter 时解析提交。
  const [maInputDraft, setMaInputDraft] = useState<string | null>(null)
  const commitMaInput = useCallback(() => {
    setMaInputDraft((draft) => {
      if (draft == null) return null
      const vals = draft.split(/[，,\s]+/).map(Number).filter((n) => n > 0 && Number.isInteger(n))
      if (vals.length > 0) setMaParams(vals.slice(0, 6))
      return null
    })
  }, [])
  // MA 主图叠加开关:默认开启(常用),用户显式隐藏后跨会话保留偏好.LS 仅存 '0' 表示隐藏;缺失 / '1' 均视为显示.
  const [maVisible, setMaVisible] = useState<boolean>(() => safeGetLs(MA_VISIBLE_LS_KEY) !== '0')
  useEffect(() => { safeSetLs(MA_VISIBLE_LS_KEY, maVisible ? '1' : '0') }, [maVisible])
  const [hasData, setHasData] = useState(false)
  // DQ-XTC-053 (2026-08-19): 主图合成行情标识 —— REST 历史柱/WS 实时柱任一
  // 命中 synthetic 即置位, 顶部渲染数据质量横幅（复用回测 DataQualityBanner）。
  const [hasSyntheticBars, setHasSyntheticBars] = useState(false)
  const [loadError, setLoadError] = useState<string>('')
  const [isLoading, setIsLoading] = useState(false)
  const [isFullscreen, setIsFullscreen] = useState(false)
  const [hoverBar, setHoverBar] = useState<KLineData | null>(null)
  const [activeTool, setActiveTool] = useState<string | null>(null)

  const periodDef = useMemo(() => PERIODS.find((p) => p.id === periodId) ?? PERIODS[0], [periodId])

  const buildBars = useCallback(async (
    inst: string, periodType: PeriodType, span: number, beforeMs?: number,
  ): Promise<{ bars: KLineData[]; error: string | null; syntheticHit: boolean }> => {
    if (!inst) return { bars: [], error: null, syntheticHit: false }
    const periodStr = periodType === 'day' ? '1d'
      : periodType === 'week' ? '1w'
      : periodType === 'month' ? '1M'
      : periodType === 'year' ? '1y'
      : `${span}m`
    // 日/周/月/年线一次性拉满 5000 根 (后端硬上限) — A 股大部分标的全部历史 ≤ 5000 根日 K.
    // 分钟线保留 480 (一次性 5000 分钟桶传输代价高且少有人看 ~12 个交易日以前的 1m).
    // 拉不满时 klinecharts 仍可触发 forward 懒加载更老的 bars.
    const limit = periodType === 'day' || periodType === 'week' || periodType === 'month' || periodType === 'year'
      ? 5000 : 480
    let url = `/api/kline/bars?instrument_id=${encodeURIComponent(inst)}&period=${periodStr}&limit=${limit}&fq=${fqType}`
    if (typeof beforeMs === 'number' && beforeMs > 0) {
      url += `&before_ts=${beforeMs}`
    }
    const controller = new AbortController()
    const timer = setTimeout(() => controller.abort(), KLINE_FETCH_TIMEOUT_MS)
    const resp = await fetchWithAuth<KlineBarsResponse>(url, { signal: controller.signal })
      .catch((e: unknown) => {
        const timedOut = controller.signal.aborted
          || (typeof DOMException !== 'undefined'
            && e instanceof DOMException
            && (e.name === 'AbortError' || e.name === 'TimeoutError'))
        if (timedOut) return null
        throw e
      })
      .finally(() => clearTimeout(timer))
    if (resp === null) {
      return { bars: [], error: 'K 线请求超时，请稍后重试', syntheticHit: false }
    }
    const { data, ok, status } = resp
    if (!ok) {
      if (status === 401) return { bars: [], error: '未登录或登录已过期，请重新登录', syntheticHit: false }
      if (status === 403) return { bars: [], error: '当前账号无权访问 K 线数据', syntheticHit: false }
      return { bars: [], error: `K 线接口 HTTP ${status}`, syntheticHit: false }
    }
    if (!data?.bars?.length) {
      // 历史段拉空：返回空数组让 klinecharts 知道无更多；不视为错误。
      if (typeof beforeMs === 'number') return { bars: [], error: null, syntheticHit: false }
      return { bars: [], error: data?.error ? `K 线后端错误：${data.error}` : `暂无 ${inst} 的 ${periodStr} K 线数据`, syntheticHit: false }
    }

    // 后端 t 单位是 ms；内部 ChartBar.time 仍用秒以维持 pure 函数 / 测试语义。
    let bars: ChartBars = data.bars.map((b) => ({
      time: Math.floor(b.t / 1000),
      open: b.o,
      high: b.h,
      low: b.l,
      close: b.c,
      volume: b.v,
      synthetic: b.synthetic ?? false,
    }))

    // K2-001：1d 柱统一归一到 CST 当日 0 点（REST 历史柱 t=UTC 0 点=CST 08:00，
    // 与 WS 1d 柱 / 本地兜底柱口径对齐，避免同交易日重复柱或服务端准确柱被丢弃）。
    if (periodType === 'day') {
      bars = normalizeDayBarTimes(bars)
    }

    // 仅初始加载时 & 周期 ≤ 日线 才合并实时桶 (周/月/年柱由完整历史聚合得来,
    // 把当日累积的 1m 桶简单 append 上去会把"上周/上月"的尾部柱错给本期).
    if (typeof beforeMs !== 'number' && (periodType === 'day' || periodType === 'minute')) {
      const liveArr = oneMinuteMap.get(inst)
      if (liveArr && liveArr.length > 0) {
        const live: ChartBars = periodType === 'day' ? aggregateToDay(liveArr) : aggregateToPeriod(liveArr, span)
        bars = mergeLiveTail(bars, live)
      }
    }
    // DQ-XTC-053R: 每批返回 synthetic 命中, 置位语义由调用方决定 —— REST fallback
    // 链 (本地 Parquet → xtdata → synthetic 兜底) 真实存在「初始段真实柱 + 翻页段
    // 合成柱」的拼接形态, 初始批判定会漏掉 prefill/forward 翻页批。
    return { bars: toKLineData(bars), error: null, syntheticHit: anySynthetic(bars) }
  }, [fqType])

  useEffect(() => {
    const host = hostRef.current
    if (!host) return
    const chart = init(host, {
      styles: DARK_CHART_STYLES,
      timezone: 'Asia/Shanghai',
    })
    if (!chart) return
    chartRef.current = chart

    // 主图 MA 叠加由下方 maVisible useEffect 接管,init 不直接创建,避免与
    // toggle 持久化状态不同步 (用户上次会话隐藏了 MA, 这里仍会创建).

    // 顶部 OHLC legend：klinecharts 通过 subscribeAction 把光标移动事件推给我们。
    // data 为 null 表示鼠标移出图表；否则含 dataIndex/kLineData。
    const crosshairCb = (data: unknown) => {
      const d = data as { kLineData?: KLineData } | null | undefined
      if (!d || !d.kLineData) {
        setHoverBar(null)
        return
      }
      setHoverBar(d.kLineData)
    }
    chart.subscribeAction('onCrosshairChange', crosshairCb)

    // 绘图完成 / 删除 / 选中后自动退出工具激活态，UI 上恢复成普通模式。
    const drawEndCb = () => setActiveTool(null)
    // klinecharts 未提供"绘制完成"全局事件；监听 onScroll 兜底也可，但更可靠是在
    // createOverlay 内传 onDrawEnd 回调。这里保留全局兜底用于鼠标抬起即可。

    const obs = new ResizeObserver(() => {
      chartRef.current?.resize()
    })
    obs.observe(host)

    // 在 setup 阶段快照 ref 对象,cleanup 时直接用快照而非 .current — 避免 react-hooks/exhaustive-deps
    // 抱怨 "ref value may have changed by the time cleanup runs": 这里 ref 容器本身稳定,
    // 我们清理的是当时挂载的那一组 Map/Set,符合 effect 生命周期语义.
    const orderOverlayIds = orderOverlayIdsRef.current
    const subIndicatorIds = subIndicatorIdsRef.current

    return () => {
      obs.disconnect()
      chart.unsubscribeAction('onCrosshairChange', crosshairCb)
      try { dispose(chart) } catch { devNoop('KLineChart:dispose') }
      chartRef.current = null
      subscribeBarCbRef.current = null
      orderOverlayIds.clear()
      subIndicatorIds.clear()
      maIndicatorIdRef.current = null
      costLineIdRef.current = null
      oldestLoadedTsRef.current = null
      forwardExhaustedRef.current = false
      prevSymbolKeyRef.current = ''
      prevPeriodKeyRef.current = ''
      // drawEndCb 引用避免 eslint unused
      void drawEndCb
    }
  }, [])

  useEffect(() => {
    const chart = chartRef.current
    if (!chart) return
    // K2-002：数据会话令牌。切标的/切周期/复权切换都会重跑本 effect（setDataLoader 换新闭包），
    // 但 chartRef.current 仍是同一 chart 实例（setSymbol/setPeriod 复用），chart 守卫拦不住
    // 「同实例、旧标的」的在途响应——旧 forward 完成后会把旧标的 bars prepend 进新标的图表。
    // 每轮 effect 递增令牌，闭包捕获的 sessionId 与当前令牌不符即丢弃响应。
    dataSessionRef.current += 1
    const sessionId = dataSessionRef.current
    // 同步重置历史加载状态，避免 setSymbol/setPeriod 触发新一轮 init 之前，
    // 并发的 'forward' 读到旧 instrument 的 oldestLoadedTsRef / forwardExhaustedRef。
    oldestLoadedTsRef.current = null
    forwardExhaustedRef.current = false
    if (!instrumentId || !visible) {
      // eslint-disable-next-line react-hooks/set-state-in-effect -- instrumentId/visible 切换分支：setHasData(false) 兜底空图，与 chart.setDataLoader 同步
      setHasData(false)
      // DQ-XTC-053R: 标的清空/隐藏时同步复位合成横幅，防旧标的判定残留。
      setHasSyntheticBars(false)
      chart.setDataLoader({ getBars: ({ callback }) => callback([], false) })
      return
    }
    // 与 buildBars 内部 limit 选择保持一致: 日/周/月/年线 5000, 分钟线 480.
    // 用 ">=" 半数阈值判定 "more available": 后端返回接近 limit 时大概率还有更老历史,
    // 显著少于 limit (含 0) 时认为已到底, klinecharts 不再触发 forward.
    const expectedLimit = periodDef.type === 'minute' ? 480 : 5000
    const moreThreshold = expectedLimit
    chart.setDataLoader({
      getBars: async ({ type, timestamp, callback }: DataLoaderGetBarsParams) => {
        // type='init' 初次 / setSymbol / setPeriod；'forward' 向左滚到边界自动拉历史。
        if (type === 'forward') {
          if (forwardExhaustedRef.current) { callback([], false); return }
          const before = typeof timestamp === 'number' && timestamp > 0 ? timestamp : oldestLoadedTsRef.current
          if (!before || before <= 0) { callback([], false); return }
          try {
            const result = await buildBars(instrumentId, periodDef.type, periodDef.span, before)
            // K2-002：会话令牌 + chart 守卫——切标的/切周期/卸载后丢弃迟到的 forward 响应，
            // 不得把旧标的 bars prepend 进新标的图表。
            if (sessionId !== dataSessionRef.current || chartRef.current !== chart) return
            // DQ-XTC-053R: 翻页批拉到 synthetic 兜底柱 → 置位（只置位不复位，
            // 复位由 init 批的 REST 判定负责）。
            if (result.syntheticHit) setHasSyntheticBars(true)
            if (result.bars.length === 0) {
              forwardExhaustedRef.current = true
              callback([], false)
              return
            }
            oldestLoadedTsRef.current = result.bars[0].timestamp
            callback(result.bars, result.bars.length >= moreThreshold /* still more */)
          } catch {
            // K2-047：会话守卫 —— 旧标的迟到的 forward 失败不得污染新会话的
            // forwardExhaustedRef / 不得把错误帧 callback 进新标的图表。
            if (sessionId !== dataSessionRef.current || chartRef.current !== chart) return
            forwardExhaustedRef.current = true
            callback([], false)
          }
          return
        }

        setLoadError('')
        setIsLoading(true)
        forwardExhaustedRef.current = false
        try {
          const first = await buildBars(instrumentId, periodDef.type, periodDef.span)
          // await 后复用 prefill 的守卫（K2-002）：sessionId 捕获的是本 effect 轮次令牌，
          // 切标的/切周期/卸载后令牌已递增，丢弃在途响应，不写 state / 不调 callback。
          if (sessionId !== dataSessionRef.current || chartRef.current !== chart) return
          // DQ-XTC-053R: init 批刷新合成标识（error/拉空 → syntheticHit=false 复位），
          // 防旧标的横幅残留到新标的；随后 prefill/forward 批/WS 实时柱只置位。
          setHasSyntheticBars(first.syntheticHit)
          if (first.error) {
            setLoadError(first.error)
            setHasData(false)
            callback([], false)
            return
          }
          let merged = first.bars
          // 日/周/月/年线: 单批 5000 拉不满全历史 (90 年代上市的老票 >= 6000 根),
          // 在 init 阶段就一直 forward 回溯到上市首日, 让首屏即呈现完整历史.
          // 分钟线不预拉 (一次性 N 万根分钟桶传输/渲染代价太高), 仍走用户左滚 lazy.
          const enablePrefill = periodDef.type !== 'minute'
          if (enablePrefill && merged.length >= moreThreshold) {
            const MAX_PREFILL_BATCHES = 20  // 100k 根日 K 上限, 远超 A 股最老票 (~9000)
            for (let i = 0; i < MAX_PREFILL_BATCHES; i++) {
              // K2-002：会话令牌判断——切标的/切周期重跑 effect 后令牌递增，旧轮次立即停止。
              if (sessionId !== dataSessionRef.current || chartRef.current !== chart) break
              const oldest = merged[0]?.timestamp
              if (!oldest || oldest <= 0) break
              const beforeMs = oldest  // 债-47: toKLineData 已 ×1000, 再乘即错 1000 倍(老标懒加载永久失效)
              const next = await buildBars(instrumentId, periodDef.type, periodDef.span, beforeMs)
              // await 后守卫: 切标的/卸载则停止 prefill, 不写 state / 不调 callback。
              if (sessionId !== dataSessionRef.current || chartRef.current !== chart) break
              // DQ-XTC-053R: prefill 批拉到 synthetic 兜底柱 → 置位（merged 进图即示警）。
              if (next.syntheticHit) setHasSyntheticBars(true)
              if (next.bars.length === 0) {
                forwardExhaustedRef.current = true
                break
              }
              merged = [...next.bars, ...merged]
              if (next.bars.length < moreThreshold) {
                forwardExhaustedRef.current = true
                break
              }
            }
          }
          // 循环结束后再次守卫: prefill 期间可能因 chart 变更 break, 此时不应写 state / callback。
          if (sessionId !== dataSessionRef.current || chartRef.current !== chart) return
          setHasData(merged.length > 0)
          if (merged.length > 0) oldestLoadedTsRef.current = merged[0].timestamp
          // 预拉满则告诉 klinecharts 没有更多 (more=false); 分钟线仍保留 lazy forward.
          const hasMore = periodDef.type === 'minute' && merged.length >= moreThreshold
          callback(merged, hasMore)
        } catch (err) {
          // K2-047：旧标的迟到的 init 失败不得把错误/空数据写进新标的视图。
          if (sessionId !== dataSessionRef.current || chartRef.current !== chart) return
          const msg = err instanceof Error ? err.message : String(err)
          setLoadError(`K 线请求失败：${msg.slice(0, 120)}`)
          setHasData(false)
          callback([], false)
        } finally {
          // K2-047：finally 同样受会话令牌约束 —— 旧会话不得清掉新会话的加载态。
          if (sessionId === dataSessionRef.current && chartRef.current === chart) setIsLoading(false)
        }
      },
      subscribeBar: ({ callback }) => { subscribeBarCbRef.current = callback },
      unsubscribeBar: () => { subscribeBarCbRef.current = null },
    })
    // 仅在对应字段变化时调用, 避免双重 init load (见 prevSymbolKeyRef 注释).
    // periodKey 把 fqType 一并串进比较: 复权切换虽然 type/span 不变, 但价格序列
    // 是另一套, 必须重新触发 chart.setPeriod 让 klinecharts 走 getBars init load
    // 拉新数据, 否则只换 dataLoader 闭包 klinecharts 不会主动重 fetch.
    const symbolKey = instrumentId
    const periodKey = `${periodDef.type}:${periodDef.span}:${fqType}`
    const symbolChanged = prevSymbolKeyRef.current !== symbolKey
    const periodChanged = prevPeriodKeyRef.current !== periodKey
    prevSymbolKeyRef.current = symbolKey
    prevPeriodKeyRef.current = periodKey
    if (symbolChanged) {
      chart.setSymbol({ ticker: instrumentId, pricePrecision: 2, volumePrecision: 0 })
    }
    if (periodChanged) {
      chart.setPeriod({ type: periodDef.type, span: periodDef.span })
    }
  }, [instrumentId, visible, periodDef, fqType, buildBars])

  // 副图 / 扩展指标同步：activeIndicators 改动时增删 pane
  const activeIndicators = useMemo(() => {
    const set = new Set<string>()
    if (subIndicators.includes('VOL')) set.add('VOL')
    for (const s of subIndicators) if (s !== 'VOL') set.add(s)
    for (const e of extraIndicators) set.add(e)
    return Array.from(set)
  }, [subIndicators, extraIndicators])

  useEffect(() => {
    const chart = chartRef.current
    if (!chart) return
    const existing = subIndicatorIdsRef.current
    for (const [name, id] of existing) {
      if (!activeIndicators.includes(name)) {
        chart.removeIndicator({ id })
        existing.delete(name)
      }
    }
    for (const name of activeIndicators) {
      if (existing.has(name)) continue
      const id = chart.createIndicator(name, { isStack: false, pane: { id: `sub_${name.toLowerCase()}`, height: 100 } })
      if (typeof id === 'string') existing.set(name, id)
    }
  }, [activeIndicators])

  // MA 叠加显隐: 用户在指标栏点击 MA toggle 时增删主图 MA 指标. 不依赖 maParams —
  // 参数变化由下面单独的 overrideIndicator useEffect 同步, 避免每改一次 MA 周期都重建实例.
  useEffect(() => {
    const chart = chartRef.current
    if (!chart) return
    if (maVisible) {
      if (!maIndicatorIdRef.current) {
        const maId = chart.createIndicator({ name: 'MA', calcParams: maParams }, { isStack: true })
        if (typeof maId === 'string') maIndicatorIdRef.current = maId
      }
    } else if (maIndicatorIdRef.current) {
      try { chart.removeIndicator({ id: maIndicatorIdRef.current }) } catch { devNoop('KLineChart:removeMa') }
      maIndicatorIdRef.current = null
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [maVisible])

  useEffect(() => {
    const chart = chartRef.current
    const maId = maIndicatorIdRef.current
    if (!chart || !maId) return
    chart.overrideIndicator({ id: maId, name: 'MA', calcParams: maParams })
  }, [maParams])

  useEffect(() => {
    const chart = chartRef.current
    if (!chart) return
    const s = Math.round(10 * fontZoom)
    chart.setStyles({
      xAxis: { tickText: { size: s } },
      yAxis: { tickText: { size: s } },
      candle: { tooltip: { legend: { size: s + 1 }, title: { size: s + 1 } } },
      indicator: { tooltip: { legend: { size: s }, title: { size: s } } },
      crosshair: {
        horizontal: { text: { size: s } },
        vertical: { text: { size: s } },
      },
    })
  }, [fontZoom])

  const prevPxRef = useRef<number | null>(null)
  const prevVolRef = useRef<number>(0)
  const prevInstRef = useRef<string>('')
  // requestAnimationFrame batching: 同一帧内多次 quote tick (10Hz IPC × 多面板
  // 共享 WS) 折叠成一次 klinecharts updateData. 不丢数据 — pendingBarRef 始终
  // 持最新, rafIdRef 防重复 schedule. 帧粒度 (≤60Hz) 对人眼足够, 也防止
  // klinecharts 内部 redraw 阻塞主线程.
  const rafIdRef = useRef<number | null>(null)
  const pendingBarRef = useRef<KLineData | null>(null)

  useEffect(() => {
    const prev = prevInstRef.current
    if (prev && prev !== instrumentId) {
      oneMinuteMap.delete(prev)
      cumulVolStateMap.delete(prev)
    }
    prevInstRef.current = instrumentId
    prevPxRef.current = null
    prevVolRef.current = 0
    // 切标的: 取消未 flush 的 raf, 丢弃旧 instrument 的 pending bar.
    if (rafIdRef.current !== null) {
      cancelAnimationFrame(rafIdRef.current)
      rafIdRef.current = null
    }
    pendingBarRef.current = null
  }, [instrumentId])

  // 组件卸载: 清残留 raf, 避免回调访问已销毁的 chart.
  useEffect(() => {
    return () => {
      if (rafIdRef.current !== null) {
        cancelAnimationFrame(rafIdRef.current)
        rafIdRef.current = null
      }
      pendingBarRef.current = null
    }
  }, [])

  useEffect(() => {
    if (!instrumentId || !quote || !visible) return
    // 周/月/年线由后端整段聚合, 本地 1m 桶只覆盖当日,接到柱尾会错给本期 — 跳过.
    if (periodDef.type !== 'minute' && periodDef.type !== 'day') return
    const px = quote.last_price
    if (px == null || !Number.isFinite(px) || px <= 0) return
    const vol = quote.volume ?? 0
    if (prevPxRef.current === px && prevVolRef.current === vol) return
    prevPxRef.current = px
    prevVolRef.current = vol

    const rawNs = quote.timestamp_ns
    const exTs = rawNs && Number.isSafeInteger(rawNs) && rawNs > 0
      ? Math.round(rawNs / 1_000_000)
      : Date.now()

    const bucket = aggregate1m(instrumentId, px, vol, exTs)
    if (!bucket) return

    const arr = oneMinuteMap.get(instrumentId)
    if (!arr || arr.length === 0) return

    const isDay = periodDef.type === 'day'
    const span = periodDef.span
    const tail = isDay
      ? aggregateToDay(arr).slice(-1)
      : aggregateToPeriod(arr.slice(-Math.max(2, span + 1)), span).slice(-1)
    const last = tail[0]
    if (!last) return

    // 装最新 bar 进 pending, 同一帧多次 quote 只会覆盖, 不会触发多次重绘.
    pendingBarRef.current = {
      timestamp: last.time * 1000,
      open: last.open,
      high: last.high,
      low: last.low,
      close: last.close,
      volume: last.volume ?? 0,
    }
    if (rafIdRef.current === null) {
      rafIdRef.current = requestAnimationFrame(() => {
        rafIdRef.current = null
        const bar = pendingBarRef.current
        pendingBarRef.current = null
        if (bar) {
          subscribeBarCbRef.current?.(bar)
        }
      })
    }
    // eslint-disable-next-line react-hooks/set-state-in-effect -- quote 流式累加：每条 WS 推送后 setHasData(true) 标记图表非空，由后端推流门控，非 cascade
    setHasData(true)
  }, [quote, instrumentId, visible, periodDef])

  // 服务端 WS 'kline' 频道直接喂 klinecharts subscribeBar. 取代本地
  // ``aggregate1m`` + ``aggregateToPeriod``/``aggregateToDay``, 但保留并行运行
  // 作 fallback (后端未推 / WS 中断时, 上面 quote useEffect 仍然累积).
  //
  // 服务端 ``KlineBarAggregator`` 同一 quote 一次推 6 个周期 (1m/5m/15m/30m
  // /60m/1d), 每个周期独立 1Hz 节流. 这里按当前 ``periodDef`` 选出匹配的
  // 那条, 其它周期的 bar 在 bus 上就算被订阅, 也只会更新与之匹配的图.
  useEffect(() => {
    if (!instrumentId || !visible) return
    const targetPeriod = (() => {
      if (periodDef.type === 'day' && periodDef.span === 1) return '1d'
      if (periodDef.type === 'minute') {
        const s = periodDef.span
        if (s === 1 || s === 5 || s === 15 || s === 30 || s === 60) return `${s}m`
      }
      return null
    })()
    if (!targetPeriod) return
    const off = subscribeKlineBar(instrumentId, (bar: KlineBarPayload) => {
      if (bar.period !== targetPeriod) return
      if (!_validateServerKlineBar(bar)) return
      // DQ-XTC-053: WS 实时柱命中合成标识 → 主图横幅（只置位，复位由
      // 初始加载的 REST 判定负责）。
      if (bar.synthetic) setHasSyntheticBars(true)
      pendingBarRef.current = {
        // K2-001：1d 柱归一为 CST 当日 0 点，与 REST/本地兜底口径一致
        // （WS 1d 推送本为 CST 0 点，归一幂等；防御后端口径变化）。
        timestamp: periodDef.type === 'day' ? cstDayStartMs(bar.t) : bar.t,
        open: bar.o,
        high: bar.h,
        low: bar.l,
        close: bar.c,
        volume: bar.v ?? 0,
      }
      if (rafIdRef.current === null) {
        rafIdRef.current = requestAnimationFrame(() => {
          rafIdRef.current = null
          const flush = pendingBarRef.current
          pendingBarRef.current = null
          if (flush) {
            subscribeBarCbRef.current?.(flush)
          }
        })
      }
      setHasData(true)
    })
    return off
  }, [instrumentId, visible, periodDef])

  useEffect(() => {
    const chart = chartRef.current
    if (!chart) return
    const fills = orders.filter(
      (o) =>
        o.instrument_id === instrumentId
        && (o.status === 'FILLED' || o.status === 'PARTIALLY_FILLED')
        && o.avg_fill_price != null && o.avg_fill_price > 0
        && o.order_id != null,
    )
    const newIds = new Set<string>()
    const existing = orderOverlayIdsRef.current

    for (const o of fills) {
      const orderId = o.order_id!
      newIds.add(orderId)
      if (existing.has(orderId)) continue
      const ts = Number(o.timestamp_ns) / 1_000_000
      if (!Number.isFinite(ts) || ts <= 0) continue
      const isBuy = o.side === 'BUY'
      const color = isBuy ? CHART_COLORS.buy : CHART_COLORS.sell
      const created = chart.createOverlay({
        name: 'simpleAnnotation',
        groupId: ORDER_GROUP_ID,
        points: [{ timestamp: ts, value: o.avg_fill_price ?? 0 }],
        extendData: `${isBuy ? 'B' : 'S'} ${o.filled_quantity}`,
        styles: {
          text: { color: '#fff', backgroundColor: color, borderColor: color, size: 10, borderRadius: 2 },
        },
      })
      if (typeof created === 'string') existing.set(orderId, created)
    }

    for (const [id, overlayId] of existing) {
      if (!newIds.has(id)) {
        chart.removeOverlay({ id: overlayId })
        existing.delete(id)
      }
    }
  }, [orders, instrumentId])

  // 持仓成本价：从 store 自动叠加水平 priceLine。切换标的 / 平仓时同步刷新。
  useEffect(() => {
    const chart = chartRef.current
    if (!chart) return
    if (costLineIdRef.current) {
      try { chart.removeOverlay({ id: costLineIdRef.current }) } catch { devNoop('KLineChart:removeCostLine') }
      costLineIdRef.current = null
    }
    if (!instrumentId) return
    const pos = positions.find((p) => p.instrument_id === instrumentId)
    if (!pos || !pos.avg_entry_price || pos.avg_entry_price <= 0 || pos.quantity <= 0) return
    const created = chart.createOverlay({
      name: 'priceLine',
      groupId: COST_GROUP_ID,
      points: [{ value: pos.avg_entry_price }],
      lock: true,
      extendData: `成本 ${pos.avg_entry_price.toFixed(2)}`,
      styles: {
        line: { color: '#3b82f6', style: 'dashed', size: 1, dashedValue: [4, 2] },
      },
    })
    if (typeof created === 'string') costLineIdRef.current = created
  }, [positions, instrumentId])

  useEffect(() => {
    function onFsChange() {
      setIsFullscreen(document.fullscreenElement !== null)
    }
    document.addEventListener('fullscreenchange', onFsChange)
    return () => document.removeEventListener('fullscreenchange', onFsChange)
  }, [])

  function toggleFullscreen() {
    const root = hostRef.current?.parentElement
    if (!root) return
    if (document.fullscreenElement) {
      void document.exitFullscreen()
    } else {
      void root.requestFullscreen?.().catch(() => { /* 静默 */ })
    }
  }

  function handleDrawTool(toolId: string) {
    const chart = chartRef.current
    if (!chart) return
    const created = chart.createOverlay({
      name: toolId,
      groupId: DRAW_GROUP_ID,
      // 绘制结束 / 删除 / 右键移除都视为退出工具激活态，避免按钮长亮。
      onDrawEnd: () => { setActiveTool(null); return false },
      onRemoved: () => { setActiveTool(null); return false },
    })
    setActiveTool(typeof created === 'string' ? toolId : null)
  }

  function handleClearDrawings() {
    const chart = chartRef.current
    if (!chart) return
    try { chart.removeOverlay({ groupId: DRAW_GROUP_ID }) } catch { devNoop('KLineChart:clearDraw') }
    setActiveTool(null)
  }

  function handleResetZoom() {
    const chart = chartRef.current
    if (!chart) return
    try {
      chart.setBarSpace(6)
      chart.scrollToRealTime(200)
    } catch { devNoop('KLineChart:resetZoom') }
  }

  function handleScreenshot() {
    try {
      const chart = chartRef.current
      if (!chart) return
      const dataUrl = chart.getConvertPictureUrl(true, 'png', '#0b0f14')
      const a = document.createElement('a')
      a.href = dataUrl
      const stamp = new Date().toISOString().replace(/[:T]/g, '-').slice(0, 19)
      a.download = `kline-${instrumentId}-${stamp}.png`
      a.click()
    } catch (e) {
      toast.error(`截图失败: ${e instanceof Error ? e.message : String(e)}`)
    }
  }

  return (
    <div className={cn('relative flex h-full w-full flex-col overflow-hidden bg-depth-bg', className)}>
      {/* DQ-XTC-053: 合成行情主图警示（--fake-quotes / demo fallback 柱） */}
      {hasSyntheticBars && (
        <div className="shrink-0 px-2 pt-1">
          <DataQualityBanner
            result={{ data_quality: { origin: 'synthetic' } }}
            syntheticMessage="当前 K 线包含合成（演示）数据，请勿作为交易决策依据"
          />
        </div>
      )}
      <div className="flex flex-wrap items-center justify-between gap-2 border-b border-depth-grid px-2 py-1 text-[10px] shrink-0">
        <div className="flex items-center gap-1.5">
          <div className="inline-flex items-center overflow-hidden rounded-md border border-border/60 bg-muted/40">
            {PERIODS.map((p, i) => (
              <button
                key={p.id}
                type="button"
                className={cn(
                  'px-2 py-0.5 transition-colors',
                  i > 0 && 'border-l border-border/40',
                  periodId === p.id
                    ? 'bg-primary/15 font-semibold text-primary'
                    : 'text-muted-foreground hover:bg-muted hover:text-foreground',
                )}
                onClick={() => setPeriodId(p.id)}
              >
                {p.label}
              </button>
            ))}
          </div>
          {/* 复权按钮组 (前复权 / 后复权 / 除权). 与周期按钮同层并列, 视觉上分组
              通过 gap-1.5 留白. 切换 fqType 触发 periodKey 变更 → chart.setPeriod
              重 init load (见 setDataLoader useEffect 内 periodKey 注释). */}
          <div
            className="inline-flex items-center overflow-hidden rounded-md border border-border/60 bg-muted/40"
            role="radiogroup"
            aria-label="复权类型"
          >
            {FQ_TYPES.map((f, i) => (
              <button
                key={f.id}
                type="button"
                role="radio"
                aria-checked={fqType === f.id}
                title={f.title}
                className={cn(
                  'px-2 py-0.5 transition-colors',
                  i > 0 && 'border-l border-border/40',
                  fqType === f.id
                    ? 'bg-primary/15 font-semibold text-primary'
                    : 'text-muted-foreground hover:bg-muted hover:text-foreground',
                )}
                onClick={() => setFqType(f.id)}
              >
                {f.label}
              </button>
            ))}
          </div>
        </div>

        <div className="flex items-center gap-1">
          <div className="inline-flex items-center overflow-hidden rounded-md border border-border/60 bg-muted/40">
            {SUB_INDICATORS.map((s, i) => (
              <button
                key={s}
                type="button"
                className={cn(
                  'px-1.5 py-0.5 transition-colors',
                  i > 0 && 'border-l border-border/40',
                  subIndicators.includes(s)
                    ? 'bg-primary/15 font-semibold text-primary'
                    : 'text-muted-foreground hover:bg-muted hover:text-foreground',
                )}
                onClick={() => setSubIndicators((arr) => (arr.includes(s) ? arr.filter((x) => x !== s) : [...arr, s]))}
              >
                {s}
              </button>
            ))}
            {/* MA 是主图叠加,与副图指标语义不同,但用户期望与 VOL/.../BOLL 同组并列点选叠加/隐藏. */}
            <button
              type="button"
              className={cn(
                'border-l border-border/40 px-1.5 py-0.5 transition-colors',
                maVisible
                  ? 'bg-primary/15 font-semibold text-primary'
                  : 'text-muted-foreground hover:bg-muted hover:text-foreground',
              )}
              onClick={() => setMaVisible((v) => !v)}
              title={maVisible ? '隐藏 MA 均线叠加' : '在主图叠加 MA 均线'}
            >
              MA
            </button>
          </div>

          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button variant="ghost" size="sm" className="h-5 gap-0.5 px-1.5 text-[9px]">
                更多 <ChevronDown className="h-2.5 w-2.5" />
              </Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="start" className="w-36">
              <DropdownMenuLabel className="text-[10px]">扩展指标</DropdownMenuLabel>
              <DropdownMenuSeparator />
              {EXTRA_INDICATORS.map((name) => (
                <DropdownMenuItem
                  key={name}
                  className={cn('text-[11px]', extraIndicators.includes(name) && 'text-primary')}
                  onSelect={() =>
                    setExtraIndicators((arr) =>
                      arr.includes(name) ? arr.filter((x) => x !== name) : [...arr, name],
                    )
                  }
                >
                  {extraIndicators.includes(name) ? '✓ ' : '  '}{name}
                </DropdownMenuItem>
              ))}
            </DropdownMenuContent>
          </DropdownMenu>

          <Popover
            trigger={
              <Button
                variant="ghost"
                size="sm"
                className="h-5 px-1.5 text-[9px]"
                title="MA 参数设置"
                aria-label="MA 参数设置"
              >
                <Settings className="h-2.5 w-2.5" />
              </Button>
            }
            align="start"
            className="w-52 p-3"
          >
            <div className="space-y-2">
              <span className="text-[10px] text-muted-foreground">MA 参数（逗号分隔）</span>
              <input
                type="text"
                // K2-003：本地 draft + blur/Enter 提交——受控即时回写会吞掉键入中的逗号
                // （"5," 被立即解析回写为 "5"），使「逗号分隔」输入完全不可用。
                value={maInputDraft ?? maParams.join(', ')}
                onChange={(e) => setMaInputDraft(e.target.value)}
                onBlur={commitMaInput}
                onKeyDown={(e) => {
                  if (e.key === 'Enter') {
                    e.preventDefault()
                    commitMaInput()
                  } else if (e.key === 'Escape') {
                    setMaInputDraft(null)
                  }
                }}
                className="w-full rounded border border-border bg-background px-2 py-1 text-xs font-mono outline-none focus:border-primary"
              />
              <div className="flex gap-1.5">
                {[5, 10, 20, 30, 60, 120].map((n) => (
                  <button
                    key={n}
                    type="button"
                    className={cn(
                      'rounded px-1.5 py-0.5 text-[10px]',
                      maParams.includes(n) ? 'bg-primary/15 text-primary' : 'bg-muted text-muted-foreground',
                    )}
                    onClick={() => {
                      setMaInputDraft(null)
                      setMaParams((arr) =>
                        arr.includes(n) ? arr.filter((x) => x !== n) : [...arr, n].sort((a, b) => a - b),
                      )
                    }}
                  >
                    {n}
                  </button>
                ))}
              </div>
            </div>
          </Popover>
        </div>

        <div className="flex items-center gap-1">
          {/* 绘图工具栏：klinecharts 内置 overlay 直接调起绘制模式 */}
          <div className="inline-flex items-center overflow-hidden rounded-md border border-border/60 bg-muted/40">
            {DRAW_TOOLS.map(({ id, label, Icon }, i) => (
              <button
                key={id}
                type="button"
                className={cn(
                  'px-1.5 py-0.5 transition-colors',
                  i > 0 && 'border-l border-border/40',
                  activeTool === id
                    ? 'bg-primary/15 font-semibold text-primary'
                    : 'text-muted-foreground hover:bg-muted hover:text-foreground',
                )}
                title={label}
                aria-label={label}
                onClick={() => handleDrawTool(id)}
              >
                <Icon className="h-2.5 w-2.5" />
              </button>
            ))}
            <button
              type="button"
              className="border-l border-border/40 px-1.5 py-0.5 text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
              title="清除所有绘图"
              aria-label="清除所有绘图"
              onClick={handleClearDrawings}
            >
              <Eraser className="h-2.5 w-2.5" />
            </button>
          </div>
          <Button
            size="sm"
            variant="ghost"
            className="h-5 px-1.5 text-[9px]"
            onClick={handleResetZoom}
            title="重置缩放并回到最新"
          >
            <RotateCcw className="mr-0.5 h-2.5 w-2.5" />
            重置
          </Button>
          <Button
            size="sm"
            variant="ghost"
            className="h-5 px-1.5 text-[9px]"
            onClick={handleScreenshot}
            title="导出 PNG"
          >
            <Camera className="mr-0.5 h-2.5 w-2.5" />
            截图
          </Button>
          <Button
            size="sm"
            variant="ghost"
            className="h-5 px-1.5 text-[9px]"
            onClick={toggleFullscreen}
            title={isFullscreen ? '退出全屏' : '全屏（再次点击或 ESC 退出）'}
          >
            {isFullscreen
              ? <Minimize2 className="mr-0.5 h-2.5 w-2.5" />
              : <Maximize2 className="mr-0.5 h-2.5 w-2.5" />}
            {isFullscreen ? '退出' : '全屏'}
          </Button>
        </div>
      </div>

      {/* OHLC legend：hover 时显示当前柱的 O/H/L/C + 涨跌幅 + 量。无 hover 时显示选中标的提示 */}
      <div className="flex items-center gap-3 border-b border-depth-grid/60 bg-card/40 px-2 py-0.5 text-[10px] font-mono tabular-nums shrink-0">
        <CrosshairIcon className="h-2.5 w-2.5 text-muted-foreground/60" />
        {hoverBar ? (() => {
          // 术语更正（审计 ⑯）：本处基准是**当根 K 线的开盘价**（日内涨跌），
          // 不是「昨收价」。旧变量名 `prevClose` 谎称昨收，已更正为 `dayOpen`。
          // 语义与 `@/lib/quoteMath.pctChange`（昨收口径）**不同**，故此处保留内联算式，
          // 并在 `pctAuthorityConvergence.ratchet.test.ts` 登记白名单。
          const dayOpen = hoverBar.open
          const change = hoverBar.close - dayOpen
          const pct = dayOpen > 0 ? (change / dayOpen) * 100 : 0
          const upDown = change > 0 ? 'text-up' : change < 0 ? 'text-down' : 'text-muted-foreground'
          const dateStr = new Date(hoverBar.timestamp).toLocaleString('zh-CN', {
            timeZone: 'Asia/Shanghai', hour12: false,
            month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit',
          })
          return (
            <>
              <span className="text-muted-foreground/70">{dateStr}</span>
              <span><span className="text-muted-foreground/70">O </span>{hoverBar.open.toFixed(2)}</span>
              <span><span className="text-muted-foreground/70">H </span>{hoverBar.high.toFixed(2)}</span>
              <span><span className="text-muted-foreground/70">L </span>{hoverBar.low.toFixed(2)}</span>
              <span><span className="text-muted-foreground/70">C </span><span className={upDown}>{hoverBar.close.toFixed(2)}</span></span>
              <span className={upDown}>{change >= 0 ? '+' : ''}{change.toFixed(2)} ({pct >= 0 ? '+' : ''}{pct.toFixed(2)}%)</span>
              <span><span className="text-muted-foreground/70">V </span>{fmtVolHuman(hoverBar.volume)}</span>
            </>
          )
        })() : (
          <span className="text-muted-foreground/60">
            {instrumentId ? `${instrumentId} · ${periodDef.label} · 鼠标悬浮显示 K 线明细` : '—'}
          </span>
        )}
      </div>

      <div
        ref={hostRef}
        role="img"
        aria-label={`K 线图: ${instrumentId || '—'} ${periodId} 周期`}
        className="flex-1 min-h-0"
      />

      {!hasData && (
        <div className="pointer-events-none absolute inset-0 flex flex-col items-center justify-center gap-1 px-3 text-center text-xs text-muted-foreground">
          {isLoading ? (
            <>
              <span className="text-sky-400">正在加载 K 线数据…</span>
              <span className="text-[10px] text-muted-foreground/70">从数据源拉取 {instrumentId} 历史柱线</span>
            </>
          ) : loadError ? (
            <>
              <span className="text-amber-400">{loadError}</span>
              <span className="text-[10px] text-muted-foreground/70">检查后端日志或重新登录后将自动重试</span>
            </>
          ) : (
            <>
              <span className="text-muted-foreground">暂无 {instrumentId} 的 K 线数据</span>
              <span className="text-[10px] text-muted-foreground/70">等待行情推送后开始构建柱线</span>
            </>
          )}
        </div>
      )}
    </div>
  )
}

