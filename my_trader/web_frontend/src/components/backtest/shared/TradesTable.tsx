import { cstDateKey } from '@/lib/format'
import type { BacktestResult } from '@/types/backtest'
import { useMemo, useRef, useState } from 'react'
import { useVirtualizer } from '@tanstack/react-virtual'
import { ArrowDown, ArrowUp, Calendar } from 'lucide-react'
import { normalizeTimestamp, getSideLabel } from '@/lib/format'
import { formatBacktestTimestamp as formatTime } from '@/components/backtest/shared/backtestFormat'
import { cn } from '@/lib/utils'
import { EmptyState } from './EmptyState'

/**
 * 共享成交记录表（C1，2026-07-18）— 虚拟滚动全量渲染，替代旧的
 * slice(0,500) / slice(0,200) 硬截断。BacktestPage 交易 Tab 与
 * TradeAnalysis 共用本组件；契约见 fix_plan §4-C1，不得变更。
 *
 * 2026-07-18 合并 master G-02：在 C1 虚拟滚动架构上并入搜索/筛选工具栏
 * （symbol 模糊搜索 + side 方向筛选）。master 分页方案与虚拟滚动互斥，
 * 分页控件不并入 —— 虚拟滚动本身保证全量记录可达（G-02 核心诉求），
 * 搜索/筛选能力完整保留。方向列沿用 C1 的 getSideLabel 中文标签。
 *
 * P2-10 (2026-07-21): 增加日期范围筛选和盈亏筛选
 */
export interface TradesTableProps {
  trades: BacktestResult['trades']
  maxHeight?: number
}

type SortOrder = 'desc' | 'asc'
type PnlFilter = 'ALL' | 'PROFIT' | 'LOSS'

// F2 修复 (2026-07-18): 数字防护 —— price/quantity 为非有限值（NaN/±Infinity）时
// 渲染占位符 "—"，避免页面直接出现 "NaN"/"Infinity" 文本
function fmtPrice(v: number): string {
  return Number.isFinite(v) ? v.toFixed(2) : '—'
}

function fmtQuantity(v: number): string {
  return Number.isFinite(v) ? String(v) : '—'
}

// 行高估计值（px）：py-0.5 + text-xs 的实际高度约 22-24px，
// useVirtualizer 仅用作初始估计，挂载后由 measureElement 实测修正
const ROW_HEIGHT = 24

const COLS_BASE = 'grid-cols-[minmax(0,1.6fr)_minmax(0,1fr)_3rem_4.5rem_4.5rem]'
const COLS_WITH_FEE = 'grid-cols-[minmax(0,1.6fr)_minmax(0,1fr)_3rem_4.5rem_4.5rem_5.5rem_8rem]'

export function TradesTable({ trades, maxHeight = 480 }: TradesTableProps) {
  // 默认倒序（最新在前），与旧表格展示顺序一致
  const [sortOrder, setSortOrder] = useState<SortOrder>('desc')
  // G-02 并入 (2026-07-18): symbol 模糊搜索 + side 方向筛选
  const [search, setSearch] = useState('')
  const [sideFilter, setSideFilter] = useState<'ALL' | 'BUY' | 'SELL'>('ALL')
  // P2-10: 日期范围筛选和盈亏筛选
  const [startDate, setStartDate] = useState('')
  const [endDate, setEndDate] = useState('')
  const [pnlFilter, setPnlFilter] = useState<PnlFilter>('ALL')
  // L-19: 盈亏金额范围筛选
  const [pnlMin, setPnlMin] = useState('')
  const [pnlMax, setPnlMax] = useState('')
  const parentRef = useRef<HTMLDivElement>(null)

  // fee 列仅当任一行携带 fee 时才显示
  const showFee = useMemo(() => trades.some((t) => t.fee != null), [trades])

  const filteredTrades = useMemo(() => {
    const kw = search.trim().toLowerCase()
    const min = pnlMin ? Number(pnlMin) : -Infinity
    const max = pnlMax ? Number(pnlMax) : Infinity
    return trades.filter((t) => {
      if (sideFilter !== 'ALL' && t.side !== sideFilter) return false
      if (kw && !t.symbol.toLowerCase().includes(kw)) return false

      const tradeDate = cstDateKey(normalizeTimestamp(t.time))
      if (startDate && tradeDate < startDate) return false
      if (endDate && tradeDate > endDate) return false

      if (pnlFilter === 'PROFIT' && (t.pnl == null || t.pnl <= 0)) return false
      if (pnlFilter === 'LOSS' && (t.pnl == null || t.pnl >= 0)) return false

      if (t.pnl != null) {
        if (t.pnl < min) return false
        if (t.pnl > max) return false
      }

      return true
    })
  }, [trades, search, sideFilter, startDate, endDate, pnlFilter, pnlMin, pnlMax])

  const sortedTrades = useMemo(() => {
    const arr = [...filteredTrades]
    arr.sort((a, b) => (sortOrder === 'desc' ? b.time - a.time : a.time - b.time))
    return arr
  }, [filteredTrades, sortOrder])

  // eslint-disable-next-line react-hooks/incompatible-library
  const rowVirtualizer = useVirtualizer({
    count: sortedTrades.length,
    getScrollElement: () => parentRef.current,
    estimateSize: () => ROW_HEIGHT,
    overscan: 10,
  })

  if (trades.length === 0) {
    return <EmptyState title="暂无交易记录" />
  }

  const gridCols = showFee ? COLS_WITH_FEE : COLS_BASE

  return (
    // P1-3 美观性修复：密度变量在 compact/normal 下可能小于 11px，统一用 text-xs；表头加 bg-muted，行加斑马纹与 hover
    <div data-testid="trades-table" className="rounded border text-xs tabular-nums">
      {/* G-02 工具栏：搜索 + 方向筛选 + 日期筛选 + 盈亏筛选 + 计数 */}
      <div className="flex flex-wrap items-center gap-2 border-b px-2 py-1.5">
        <input
          type="text"
          value={search}
          placeholder="搜索标的"
          aria-label="搜索标的"
          onChange={(e) => setSearch(e.target.value)}
          className="h-6 w-36 rounded border border-input bg-background px-2 text-xs placeholder:text-muted-foreground focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring"
        />
        <select
          value={sideFilter}
          aria-label="方向筛选"
          onChange={(e) => setSideFilter(e.target.value as 'ALL' | 'BUY' | 'SELL')}
          className="h-6 rounded border border-input bg-background px-1.5 text-xs focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring"
        >
          <option value="ALL">全部方向</option>
          <option value="BUY">BUY</option>
          <option value="SELL">SELL</option>
        </select>
        <div className="flex items-center gap-1">
          <Calendar className="h-3 w-3 text-muted-foreground" />
          <input
            type="date"
            value={startDate}
            onChange={(e) => setStartDate(e.target.value)}
            className="h-6 w-24 rounded border border-input bg-background px-1 text-xs focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring"
          />
          <span className="text-xs text-muted-foreground">~</span>
          <input
            type="date"
            value={endDate}
            onChange={(e) => setEndDate(e.target.value)}
            className="h-6 w-24 rounded border border-input bg-background px-1 text-xs focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring"
          />
        </div>
        <select
          value={pnlFilter}
          aria-label="盈亏筛选"
          onChange={(e) => setPnlFilter(e.target.value as PnlFilter)}
          className="h-6 rounded border border-input bg-background px-1.5 text-xs focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring"
        >
          <option value="ALL">全部盈亏</option>
          <option value="PROFIT">盈利</option>
          <option value="LOSS">亏损</option>
        </select>
        <div className="flex items-center gap-1">
          <span className="text-xs text-muted-foreground">盈亏金额</span>
          <input
            type="number"
            placeholder="-"
            value={pnlMin}
            onChange={(e) => setPnlMin(e.target.value)}
            className="h-6 w-20 rounded border border-input bg-background px-1 text-xs focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring"
          />
          <span className="text-xs text-muted-foreground">~</span>
          <input
            type="number"
            placeholder="-"
            value={pnlMax}
            onChange={(e) => setPnlMax(e.target.value)}
            className="h-6 w-20 rounded border border-input bg-background px-1 text-xs focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring"
          />
        </div>
        <span className="ml-auto text-xs text-muted-foreground">
          共 {filteredTrades.length} 条
        </span>
      </div>

      {/* 表头在滚动容器外，天然固定；风格对齐旧表（px-2 py-1 / text-muted-foreground），并增加 bg-muted 区分 */}
      <div className={cn('grid items-center border-b bg-muted text-muted-foreground', gridCols)}>
        <button
          type="button"
          className="flex items-center gap-0.5 px-3 py-2 text-left hover:text-foreground"
          onClick={() => setSortOrder((o) => (o === 'desc' ? 'asc' : 'desc'))}
        >
          时间
          {sortOrder === 'desc' ? <ArrowDown className="h-3 w-3" /> : <ArrowUp className="h-3 w-3" />}
        </button>
        <div className="px-3 py-2 text-left">标的</div>
        <div className="px-3 py-2 text-left">方向</div>
        <div className="px-3 py-2 text-right">价格</div>
        <div className="px-3 py-2 text-right">数量</div>
        {showFee && <div className="px-3 py-2 text-right">估算费用</div>}
        {showFee && <div className="px-3 py-2 text-right">成交行NT佣金</div>}
      </div>
      {/* 虚拟滚动容器：内联 maxHeight 限定高度后 overflow-auto 滚动 */}
      <div ref={parentRef} className="overflow-auto" style={{ maxHeight }}>
        {sortedTrades.length === 0 ? (
          <div className="px-2 py-6 text-center text-muted-foreground">无匹配的成交记录</div>
        ) : (
          <div style={{ height: rowVirtualizer.getTotalSize(), position: 'relative' }}>
            {rowVirtualizer.getVirtualItems().map((virtualRow) => {
              const t = sortedTrades[virtualRow.index]
              return (
                <div
                  key={virtualRow.key}
                  data-testid="trade-row"
                  // P1-3 美观性修复：增加斑马纹与 hover 背景，提升可读性
                  className={cn('grid items-center border-b border-border/20 even:bg-muted/30 hover:bg-muted/50', gridCols)}
                  style={{
                    position: 'absolute',
                    top: 0,
                    left: 0,
                    width: '100%',
                    height: virtualRow.size,
                    transform: `translateY(${virtualRow.start}px)`,
                  }}
                >
                  <div className="truncate px-2 py-0.5 font-mono">{formatTime(t.time)}</div>
                  <div className="truncate px-2 py-0.5 font-mono">{t.symbol}</div>
                  <div className={cn('px-2 py-0.5', t.side === 'BUY' ? 'text-up' : 'text-down')}>
                    {getSideLabel(t.side)}
                  </div>
                  <div className="px-2 py-0.5 text-right font-mono">{fmtPrice(t.price)}</div>
                  <div className="px-2 py-0.5 text-right font-mono">{fmtQuantity(t.quantity)}</div>
                  {showFee && (
                    <div className="px-2 py-0.5 text-right font-mono">
                      {/* I1-009: fee 同 price/quantity 走 isFinite 守卫，NaN 不再渲染成文本 */}
                      {t.fee != null && Number.isFinite(t.fee) ? t.fee.toFixed(2) : '—'}
                    </div>
                  )}
                  {showFee && (
                    <div className="px-2 py-0.5 text-right font-mono">
                      {t.nt_commission != null && Number.isFinite(t.nt_commission) && t.nt_commission_currency
                        ? `${t.nt_commission.toLocaleString('zh-CN', { minimumFractionDigits: 2, maximumFractionDigits: 8 })} ${t.nt_commission_currency}` : '未知'}
                    </div>
                  )}
                </div>
              )
            })}
          </div>
        )}
      </div>
    </div>
  )
}
