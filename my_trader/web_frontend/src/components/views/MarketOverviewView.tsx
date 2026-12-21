/**
 * 市场概览独立页（2026-12-09 用户裁决）
 *
 * 背景：市场概览（涨跌家数 + 涨幅 / 跌幅 / 成交额榜）原本挤在首页仪表盘底部，
 * 把仪表盘撑高、并把权益曲线压到首屏之外（现场截图：榜单与曲线坐标轴互相压盖）。
 * 现拆为独立页面，首页只保留账户与权益曲线；本页承担全市场宽度与榜单阅读。
 *
 * 布局契约（`.trae/rules/frontend_layout.md`）：
 *   - 页面根壳 `overflow-hidden` 锁视口；正文恰好一个滚动容器
 *     （`min-h-0 flex-1 overflow-y-auto`），父链无中间块破坏 flex 高度；
 *   - 榜单表格按容器宽度流式排布，不写死像素高度。
 */
import { useMemo, type ReactNode } from 'react'
import { ArrowDownRight, ArrowUpRight, BarChart3, Coins, LayoutGrid, ListOrdered } from 'lucide-react'
import type { AppView } from '@/components/Sidebar.routes'
import { Button } from '@/components/ui/button'
import { useAppStore } from '@/stores/app'
import { buildMarketOverview, type MarketMover } from '@/lib/marketOverview'
import { fmt, fmtAmt, fmtPct } from '@/lib/format'
import { useClock } from '@/hooks/useClock'
import { cn } from '@/lib/utils'

interface Props {
  onNavigate?: (view: AppView) => void
}

type BoardKind = 'gainers' | 'losers' | 'turnover'

function pctTone(changePct: number): string {
  if (changePct > 0) return 'text-up'
  if (changePct < 0) return 'text-down'
  return 'text-muted-foreground'
}

/** 榜单基色：红涨绿跌（A 股配色），成交额用琥珀。 */
function boardTone(kind: BoardKind): string {
  if (kind === 'gainers') return 'text-up'
  if (kind === 'losers') return 'text-down'
  return 'text-amber-500'
}

const BOARD_TITLES: Record<BoardKind, string> = {
  gainers: '涨幅榜',
  losers: '跌幅榜',
  turnover: '成交额榜',
}

function BoardIcon({ kind }: { kind: BoardKind }) {
  if (kind === 'gainers') return <ArrowUpRight className="h-3 w-3 shrink-0 text-up" />
  if (kind === 'losers') return <ArrowDownRight className="h-3 w-3 shrink-0 text-down" />
  return <Coins className="h-3 w-3 shrink-0 text-amber-500" />
}

/**
 * 单个榜单。成交额榜按成交额排序、其余两榜按涨跌幅排序，
 * 故第三列在成交额榜显示成交额、其余显示最新价（列语义随榜单切换）。
 */
function Board({ kind, movers }: { kind: BoardKind; movers: MarketMover[] }) {
  const title = BOARD_TITLES[kind]
  const isTurnover = kind === 'turnover'
  return (
    <section aria-label={title} className="flex min-w-0 flex-col overflow-hidden rounded-md border bg-card">
      <div className="flex items-center gap-1.5 border-b border-border/50 px-2 py-1">
        <BoardIcon kind={kind} />
        <span className={cn('text-[11px] font-semibold', boardTone(kind))}>{title}</span>
        <span className="ml-auto font-mono text-[10px] text-muted-foreground">
          {movers.length > 0 ? `前 ${movers.length}` : '—'}
        </span>
      </div>
      {movers.length === 0 ? (
        <div className="px-2 py-6 text-center text-[10px] text-muted-foreground">暂无上榜标的</div>
      ) : (
        <table className="w-full table-fixed text-[11px]">
          <thead>
            <tr className="text-[10px] text-muted-foreground">
              <th scope="col" className="w-7 px-2 py-1 text-left font-normal">#</th>
              <th scope="col" className="px-1 py-1 text-left font-normal">名称</th>
              <th scope="col" className="w-20 px-1 py-1 text-right font-normal">
                {isTurnover ? '成交额' : '最新价'}
              </th>
              <th scope="col" className="w-24 py-1 pl-1 pr-2 text-right font-normal">涨跌幅</th>
            </tr>
          </thead>
          <tbody>
            {movers.map((mover, idx) => (
              <tr key={mover.id} className="border-t border-border/30" title={`${mover.name} ${mover.id}`}>
                <td className="px-2 py-0.5 font-mono text-[10px] tabular-nums text-muted-foreground">{idx + 1}</td>
                <td className="max-w-0 truncate px-1 py-0.5">{mover.name}</td>
                <td className="px-1 py-0.5 text-right font-mono tabular-nums text-muted-foreground">
                  {isTurnover ? fmtAmt(mover.turnover) : fmt(mover.last, 2)}
                </td>
                <td className={cn('py-0.5 pl-1 pr-2 text-right font-mono tabular-nums', pctTone(mover.changePct))}>
                  {fmtPct(mover.changePct)}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </section>
  )
}

function BreadthBar({ up, flat, down }: { up: number; flat: number; down: number }) {
  const valid = up + flat + down
  const pct = (n: number) => (valid > 0 ? `${(n / valid) * 100}%` : '0%')
  return (
    <div
      role="img"
      aria-label={`涨 ${up} 家，平 ${flat} 家，跌 ${down} 家`}
      className="mt-1.5 flex h-1.5 overflow-hidden rounded-full bg-muted"
    >
      <div className="h-full bg-up/70" style={{ width: pct(up) }} />
      <div className="h-full bg-muted-foreground/40" style={{ width: pct(flat) }} />
      <div className="h-full bg-down/70" style={{ width: pct(down) }} />
    </div>
  )
}

function BreadthCell({ label, value, total, tone, icon }: {
  label: string
  value: number
  total: number
  tone: 'up' | 'down' | 'flat'
  icon: ReactNode
}) {
  const toneClass = tone === 'up' ? 'text-up border-up/30 bg-up/5' : tone === 'down' ? 'text-down border-down/30 bg-down/5' : 'text-foreground/80 border-border bg-muted/20'
  const share = total > 0 ? `${((value / total) * 100).toFixed(1)}%` : '0.0%'
  return (
    <div className={cn('rounded border px-2 py-1', toneClass)}>
      <div className="flex items-center gap-1 text-[10px] text-muted-foreground">
        {icon}
        {label}
      </div>
      <div className={cn('font-mono text-lg font-semibold leading-tight tabular-nums', tone === 'flat' ? '' : tone === 'up' ? 'text-up' : 'text-down')}>
        {value}
      </div>
      <div className="text-[10px] text-muted-foreground">占比 {share}</div>
    </div>
  )
}

export function MarketOverviewView({ onNavigate }: Props) {
  const quotes = useAppStore((s) => s.quotes)
  const { clock, date } = useClock()
  const overview = useMemo(() => buildMarketOverview(quotes.values()), [quotes])
  const hasQuotes = overview.total > 0
  const hasValid = overview.valid > 0

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex shrink-0 items-center gap-2 border-b bg-card px-3 py-1.5">
        <BarChart3 className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">市场概览</span>
        <span className="font-mono text-[10px] text-muted-foreground">{date} {clock}</span>
        <span className="text-[10px] text-muted-foreground">
          {hasQuotes ? `共 ${overview.total} 只标的 · ${overview.valid} 只昨收有效` : '等待行情接入'}
        </span>
        {onNavigate && (
          <Button
            size="sm"
            variant="ghost"
            className="ml-auto h-6 gap-1 px-2 text-[10px]"
            onClick={() => onNavigate('dashboard')}
          >
            <LayoutGrid className="h-3 w-3" />
            返回仪表盘
          </Button>
        )}
      </div>

      <div className="min-h-0 flex-1 overflow-y-auto">
        {!hasQuotes ? (
          <div className="flex h-full items-center justify-center text-sm text-muted-foreground" role="status">
            暂无行情数据（等待行情通道接入）
          </div>
        ) : (
          <div className="flex flex-col gap-2 p-2">
            <section aria-label="涨跌家数" className="rounded-md border bg-card p-2">
              <div className="flex items-center gap-2">
                <ListOrdered className="h-3.5 w-3.5 text-primary" />
                <span className="text-[11px] font-semibold">涨跌家数</span>
                <span className="text-[10px] text-muted-foreground">
                  平盘口径 = 昨收有效标的 − 上涨 − 下跌
                </span>
              </div>
              <div className="mt-1.5 grid grid-cols-3 gap-1.5">
                <BreadthCell
                  label="上涨"
                  value={overview.upCount}
                  total={overview.valid}
                  tone="up"
                  icon={<ArrowUpRight className="h-3 w-3 text-up" />}
                />
                <BreadthCell
                  label="下跌"
                  value={overview.downCount}
                  total={overview.valid}
                  tone="down"
                  icon={<ArrowDownRight className="h-3 w-3 text-down" />}
                />
                <BreadthCell
                  label="平盘"
                  value={overview.flatCount}
                  total={overview.valid}
                  tone="flat"
                  icon={<span className="h-3 w-3 text-[10px] leading-3 text-muted-foreground">—</span>}
                />
              </div>
              <BreadthBar up={overview.upCount} flat={overview.flatCount} down={overview.downCount} />
              {!hasValid && (
                <div className="mt-1.5 text-[10px] text-muted-foreground" role="status">
                  已有行情快照，但昨收无效，暂无法计算涨跌幅与榜单（不按 0% 伪报）。
                </div>
              )}
            </section>

            <div className="grid gap-2 md:grid-cols-2 2xl:grid-cols-3">
              <Board kind="gainers" movers={overview.topGainers} />
              <Board kind="losers" movers={overview.topLosers} />
              <Board kind="turnover" movers={overview.topTurnover} />
            </div>
          </div>
        )}
      </div>
    </div>
  )
}
