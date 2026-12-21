import { useEffect, useRef, useState } from 'react'
import { ArrowLeft, ChevronDown, ChevronUp } from 'lucide-react'
import { KLineChart } from '@/components/layouts/KLineChart'
import { IntradayChart } from '@/components/layouts/IntradayChart'
import { useAppStore } from '@/stores/app'
import { decimalsFromTickSize, fmt, fmtDateTimeCST, fmtPct, getInstrumentName, normalizeTimestamp } from '@/lib/format'
import { useQuoteChange } from '@/hooks/useQuoteChange'
import { useF5Shortcut } from '@/hooks/useF5Shortcut'
import { isEditableShortcutTarget } from '@/lib/keyboard'
import { cn } from '@/lib/utils'
import { usePoolQuotes } from './usePoolQuotes'
import type { PoolMember } from './poolTypes'

/** 看盘页图表类型：分时走势图 / K 线图（F5 与页头按钮切换） */
export type PoolChartMode = 'kline' | 'intraday'

const CHART_MODES: Array<{ id: PoolChartMode; label: string; title: string }> = [
  { id: 'intraday', label: '分时', title: '分时走势图（F5 切换）' },
  { id: 'kline', label: 'K线', title: 'K 线图（F5 切换）' },
]

interface ChartState {
  mode: PoolChartMode
  /**
   * K 线一旦露过面就保持挂载：切回分时后仍接收实时行情，再次切回无需重拉全历史。
   * 从池表 F5 首帧就是分时的话不提前挂 K 线 —— 否则每翻一只都要白拉 5000 根日 K。
   */
  klineMounted: boolean
}

function nextChartState(cur: ChartState, mode: PoolChartMode): ChartState {
  return { mode, klineMounted: cur.klineMounted || mode === 'kline' }
}

/**
 * 全屏的是图表容器本身；切到另一张图后容器会被 `invisible` 隐藏，
 * 若继续留在全屏就会停在黑屏 —— 切换前先退出全屏。
 */
function exitChartFullscreen(): void {
  if (document.fullscreenElement) {
    void document.exitFullscreen().catch(() => {})
  }
}

/**
 * 股票池内的只读看盘页；池表保持挂载，返回时保留筛选、选中和滚动位置。
 *
 * 图表：默认日 K 线（与既有行为一致），F5 或页头「分时 / K线」按钮切换 ——
 * 与同花顺、东方财富的 F5 习惯对齐。K 线按需挂载：看过一次后常驻，切到分时后仍
 * 接收行情，切回无需重拉历史；分时只在首次切过去时加载历史，之后保留已累积数据。
 *
 * PageUp / PageDown（或页头按钮）按进入时表格的顺序（用户选的排序 + 筛选）切换上一只 /
 * 下一只；到头即停，不回绕。翻页换股不改变当前图表类型。
 */
export function PoolQuoteView({ member, sourceLabel, onBack, position, onStep, initialMode = 'kline' }: {
  member: PoolMember
  sourceLabel: string
  onBack: () => void
  /** 当前标的在浏览顺序中的位置（从 1 起） */
  position?: { index: number; total: number }
  /** 切换到上一只（-1）/ 下一只（1） */
  onStep?: (delta: -1 | 1) => void
  /** 进入看盘页时的图表类型；池表按 F5 进来时直接是分时 */
  initialMode?: PoolChartMode
}) {
  const instrumentId = member.instrument_id ?? ''
  const quote = useAppStore((s) => s.quotes.get(instrumentId))
  const connected = useAppStore((s) => s.connected)
  const { changePct, changeClass } = useQuoteChange(quote)
  const backRef = useRef<HTMLButtonElement>(null)
  const { failed, retry } = usePoolQuotes([member], { enabled: true })
  const [{ mode: chartMode, klineMounted }, setChart] = useState<ChartState>(() => ({
    mode: initialMode,
    klineMounted: initialMode !== 'intraday',
  }))

  const hasPrev = position != null && position.index > 1
  const hasNext = position != null && position.index < position.total

  // F5：分时 ⇄ K 线（同花顺 / 东方财富习惯）。hook 内已 preventDefault，防 WebView 刷新整页。
  useF5Shortcut(() => {
    exitChartFullscreen()
    setChart((cur) => nextChartState(cur, cur.mode === 'intraday' ? 'kline' : 'intraday'))
  })

  const switchTo = (next: PoolChartMode) => {
    exitChartFullscreen()
    setChart((cur) => nextChartState(cur, next))
  }

  useEffect(() => {
    backRef.current?.focus()
  }, [])

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.defaultPrevented) return
      if (event.key === 'Escape') {
        event.preventDefault()
        onBack()
        return
      }
      if (event.key !== 'PageDown' && event.key !== 'PageUp') return
      if (!onStep || isEditableShortcutTarget(event.target)) return
      // 翻页键在看盘页只用于换股，不让它滚动页面
      event.preventDefault()
      if (event.key === 'PageDown' && hasNext) onStep(1)
      if (event.key === 'PageUp' && hasPrev) onStep(-1)
    }
    window.addEventListener('keydown', onKeyDown)
    return () => window.removeEventListener('keydown', onKeyDown)
  }, [onBack, onStep, hasNext, hasPrev])

  return (
    <section className="flex h-full min-h-0 flex-col overflow-hidden bg-background" aria-label="股票实时行情">
      <header className="flex shrink-0 flex-wrap items-center gap-3 border-b bg-card px-4 py-3">
        <button ref={backRef} type="button" onClick={onBack} className="inline-flex items-center gap-1 rounded-md border px-3 py-1.5 text-xs hover:bg-muted" title="返回股票池（Esc）">
          <ArrowLeft className="h-3.5 w-3.5" /> 返回股票池
        </button>
        <div role="group" aria-label="图表类型" className="inline-flex overflow-hidden rounded-md border text-xs">
          {CHART_MODES.map((mode, index) => (
            <button
              key={mode.id}
              type="button"
              aria-pressed={chartMode === mode.id}
              title={mode.title}
              className={cn(
                'px-2.5 py-1 transition-colors',
                index > 0 && 'border-l',
                chartMode === mode.id
                  ? 'bg-primary/15 font-semibold text-primary'
                  : 'text-muted-foreground hover:bg-muted hover:text-foreground',
              )}
              onClick={() => { switchTo(mode.id) }}
            >
              {mode.label}
            </button>
          ))}
        </div>
        <span className="font-semibold">{member.name || getInstrumentName(instrumentId)}</span>
        <span className="font-mono text-xs text-muted-foreground">{instrumentId}</span>
        <span className={cn('font-mono text-lg tabular-nums', changeClass)}>{fmt(quote?.last_price, decimalsFromTickSize(quote?.tick_size ?? 0.01))}</span>
        <span className={cn('font-mono text-xs tabular-nums', changeClass)}>{fmtPct(changePct)}</span>
        <span className="text-xs text-muted-foreground">{connected ? quote ? '行情已连接' : '等待行情推送' : '行情离线'} · 来自{sourceLabel}</span>
        {quote ? <span className="text-xs text-muted-foreground">行情时间 {fmtDateTimeCST(normalizeTimestamp(quote.timestamp_ns))}</span> : null}
        {failed ? <button type="button" onClick={retry} className="text-xs text-destructive">行情加载失败，点击重试</button> : null}
        {onStep && position ? (
          <span className="ml-auto inline-flex items-center gap-1 text-xs text-muted-foreground">
            <button type="button" disabled={!hasPrev} onClick={() => onStep(-1)} className="inline-flex items-center gap-0.5 rounded-md border px-2 py-1 hover:bg-muted disabled:opacity-40" title="上一只（PageUp）">
              <ChevronUp className="h-3.5 w-3.5" /> 上一只
            </button>
            <span className="font-mono tabular-nums" aria-label="浏览位置">{position.index} / {position.total}</span>
            <button type="button" disabled={!hasNext} onClick={() => onStep(1)} className="inline-flex items-center gap-0.5 rounded-md border px-2 py-1 hover:bg-muted disabled:opacity-40" title="下一只（PageDown）">
              <ChevronDown className="h-3.5 w-3.5" /> 下一只
            </button>
          </span>
        ) : null}
      </header>
      <div className="relative min-h-0 flex-1" data-testid="pool-quote-chart" data-mode={chartMode}>
        {/* K 线按需挂载：从分时进入时不白拉全历史；一旦挂载即常驻，切回不再重拉 */}
        {klineMounted ? (
          <div className={cn('absolute inset-0', chartMode !== 'kline' && 'invisible')} aria-hidden={chartMode !== 'kline'}>
            <KLineChart instrumentId={instrumentId} quote={quote} initialPeriod="1d" />
          </div>
        ) : null}
        {/* 分时：首次切过去才拉当日历史；之后保留已累积的分时点，来回切换不重新取数 */}
        <div className={cn('absolute inset-0', chartMode !== 'intraday' && 'invisible')} aria-hidden={chartMode !== 'intraday'}>
          <IntradayChart
            instrumentId={instrumentId}
            quote={quote}
            preClose={quote?.pre_close ?? 0}
            visible={chartMode === 'intraday'}
          />
        </div>
      </div>
    </section>
  )
}
