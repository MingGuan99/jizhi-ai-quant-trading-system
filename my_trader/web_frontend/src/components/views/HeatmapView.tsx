import { useMemo, useState } from 'react'
import { LayoutDashboard } from 'lucide-react'
import { useAppStore } from '@/stores/app'
import { Select } from '@/components/ui/select'
import { Card, CardHeader } from '@/components/ui/card'
import { fmtAmt, getInstrumentName } from '@/lib/format'
import { cn } from '@/lib/utils'
import { pctChange } from '@/lib/quoteMath'

/**
 * 简版 treemap：等比按平方根缩放，按行平铺。
 * 前端没有 d3-treemap 依赖，写个一次性的稳健布局即可：
 * - 数据按权重降序，左到右、上到下逐个填充
 * - 优先填同一行直到当前行宽度填满，再换行
 */
interface Tile {
  id: string
  name: string
  group: string
  value: number  // 权重（成交额）
  changePct: number
  last: number
}

function inferGroup(id: string): string {
  if (id.endsWith('.SH')) {
    if (id.startsWith('60')) return '上交所主板'
    if (id.startsWith('68')) return '科创板'
  }
  if (id.endsWith('.SZ')) {
    if (id.startsWith('00')) return '深交所主板'
    if (id.startsWith('30')) return '创业板'
  }
  if (id.endsWith('.BJ')) return '北交所'
  return '其他'
}

function colorFor(changePct: number): string {
  // A 股配色约定: 红涨绿跌 (与 index.css --up:#e24c4b / --down:#10b97a 一致)
  const x = Math.max(-10, Math.min(10, changePct))
  if (x > 0) {
    const a = Math.min(0.85, x / 7 + 0.15)
    return `rgba(226, 76, 75, ${a})`
  }
  if (x < 0) {
    const a = Math.min(0.85, -x / 7 + 0.15)
    return `rgba(16, 185, 122, ${a})`
  }
  return 'rgba(120, 120, 120, 0.20)'
}

function treemap(items: Tile[], width: number, height: number) {
  const total = items.reduce((s, x) => s + x.value, 0) || 1
  const sorted = [...items].sort((a, b) => b.value - a.value)
  const out: Array<{ tile: Tile; x: number; y: number; w: number; h: number }> = []
  let cursorY = 0
  let i = 0
  while (i < sorted.length && cursorY < height) {
    const remainingHeight = height - cursorY
    let rowSum = 0
    let rowCount = 0
    while (i + rowCount < sorted.length && rowCount < 8) {
      rowSum += sorted[i + rowCount].value
      rowCount++
      const rowHeight = (rowSum / total) * height
      if (rowHeight >= remainingHeight * 0.18 || rowCount >= 6) break
    }
    const items_in_row = sorted.slice(i, i + rowCount)
    const rowWeight = items_in_row.reduce((s, x) => s + x.value, 0)
    const rowHeight = Math.min(remainingHeight, (rowWeight / total) * height)
    let cursorX = 0
    for (const it of items_in_row) {
      const w = (it.value / rowWeight) * width
      out.push({ tile: it, x: cursorX, y: cursorY, w, h: rowHeight })
      cursorX += w
    }
    cursorY += rowHeight
    i += rowCount
  }
  return out
}

export function HeatmapView() {
  const quotes = useAppStore((s) => s.quotes)
  const setSelected = useAppStore((s) => s.setSelectedInstrument)
  const [groupBy, setGroupBy] = useState<'all' | 'group'>('group')
  const [metric, setMetric] = useState<'turnover' | 'changeAbs'>('turnover')

  const tiles = useMemo<Tile[]>(() => {
    const out: Tile[] = []
    for (const q of quotes.values()) {
      const lp = q.last_price
      const pc = q.pre_close
      if (lp == null || pc == null || !Number.isFinite(lp) || !Number.isFinite(pc) || pc <= 0) continue
      const change = pctChange(lp, pc)
      if (change == null) continue
      const turnover = q.turnover ?? 0
      const vRaw = metric === 'turnover' ? turnover : Math.abs(change) * (turnover || 1)
      const v = vRaw ?? 0
      if (!Number.isFinite(v) || v <= 0) continue
      out.push({
        id: q.instrument_id,
        name: getInstrumentName(q.instrument_id),
        group: inferGroup(q.instrument_id),
        value: v,
        changePct: change,
        last: lp,
      })
    }
    return out
  }, [quotes, metric])

  const groups = useMemo(() => {
    if (groupBy === 'all') return [{ name: '全部', items: tiles }]
    const m = new Map<string, Tile[]>()
    for (const t of tiles) {
      if (!m.has(t.group)) m.set(t.group, [])
      ;(m.get(t.group) as typeof tiles).push(t)
    }
    return [...m.entries()]
      .sort((a, b) => b[1].reduce((s, x) => s + x.value, 0) - a[1].reduce((s, x) => s + x.value, 0))
      .map(([name, items]) => ({ name, items }))
  }, [tiles, groupBy])

  const stats = useMemo(() => {
    const up = tiles.filter((t) => t.changePct > 0).length
    const down = tiles.filter((t) => t.changePct < 0).length
    const flat = tiles.length - up - down
    return { up, down, flat }
  }, [tiles])

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex flex-wrap items-center gap-2 border-b bg-card px-3 py-1.5">
        <LayoutDashboard className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">市场热力图</span>
        <Select
          value={groupBy}
          onChange={(e) => setGroupBy(e.target.value as 'all' | 'group')}
          options={[{ value: 'group', label: '按板块分组' }, { value: 'all', label: '全部' }]}
          className="h-7 w-32 text-[11px]"
        />
        <Select
          value={metric}
          onChange={(e) => setMetric(e.target.value as 'turnover' | 'changeAbs')}
          options={[{ value: 'turnover', label: '权重: 成交额' }, { value: 'changeAbs', label: '权重: 涨跌强度' }]}
          className="h-7 w-36 text-[11px]"
        />
        <span className="ml-auto font-mono text-[10px] text-muted-foreground">
          <span className="mr-2">涨 <b className="text-up">{stats.up}</b></span>
          <span className="mr-2">跌 <b className="text-down">{stats.down}</b></span>
          <span>平 <b>{stats.flat}</b></span>
        </span>
        {/* [Phase 3 PR-G] 嵌入 AskAI — 热力图按 group/metric 聚合后的板块概况推到 Copilot */}
              </div>

      <div className="flex-1 overflow-auto p-3 space-y-3">
        {groups.length === 0 || tiles.length === 0 ? (
          <div className="flex h-full items-center justify-center text-xs text-muted-foreground">暂无行情数据</div>
        ) : groups.map((g) => {
          const w = 900
          const h = Math.max(120, Math.min(320, Math.sqrt(g.items.reduce((s, x) => s + x.value, 0)) / 6))
          const cells = treemap(g.items, w, h)
          return (
            <Card key={g.name}>
              <CardHeader className="space-y-2 p-3">
                <div className="flex items-center justify-between">
                  <span className="text-[11px] font-semibold">{g.name}</span>
                  <span className="font-mono text-[10px] text-muted-foreground">{g.items.length} 只 · 总成交额 {fmtAmt(g.items.reduce((s, x) => s + (x.value || 0), 0))}</span>
                </div>
                <div className="relative w-full overflow-hidden rounded border" style={{ aspectRatio: `${w} / ${h}`, maxHeight: 360 }}>
                  <svg viewBox={`0 0 ${w} ${h}`} preserveAspectRatio="none" className="h-full w-full" role="img" aria-label={`${g.name}板块热力图`}>
                    {cells.map(({ tile, x, y, w: cw, h: ch }) => {
                      const showText = cw > 60 && ch > 28
                      const showSubText = cw > 100 && ch > 50
                      return (
                        <g key={tile.id} className="cursor-pointer" role="button" tabIndex={0} aria-label={`${tile.id} ${tile.name} 涨跌${tile.changePct >= 0 ? '+' : ''}${tile.changePct.toFixed(2)}%`} onClick={() => setSelected(tile.id)} onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); setSelected(tile.id) } }}>
                          <title>{`${tile.id} ${tile.name}\n现价 ${tile.last.toFixed(2)} 涨跌 ${tile.changePct.toFixed(2)}%`}</title>
                          <rect x={x} y={y} width={cw} height={ch} fill={colorFor(tile.changePct)} stroke="hsl(var(--border))" strokeWidth={0.5} />
                          {showText && (
                            <text x={x + 4} y={y + 14} className="fill-current" style={{ fontSize: 10, fontFamily: 'monospace' }}>
                              {tile.name || tile.id}
                            </text>
                          )}
                          {showSubText && (
                            <text x={x + 4} y={y + 28} className="fill-current" style={{ fontSize: 10, fontFamily: 'monospace' }}>
                              {tile.changePct >= 0 ? '+' : ''}{tile.changePct.toFixed(2)}%
                            </text>
                          )}
                        </g>
                      )
                    })}
                  </svg>
                </div>
              </CardHeader>
            </Card>
          )
        })}
        <div className="flex items-center gap-3 text-[10px] text-muted-foreground">
          <span>颜色：</span>
          <span className={cn('px-2 py-0.5 rounded')} style={{ background: colorFor(-5) }}>跌</span>
          <span className={cn('px-2 py-0.5 rounded')} style={{ background: colorFor(-2) }}>小跌</span>
          <span className={cn('px-2 py-0.5 rounded')} style={{ background: colorFor(0) }}>平</span>
          <span className={cn('px-2 py-0.5 rounded')} style={{ background: colorFor(2) }}>小涨</span>
          <span className={cn('px-2 py-0.5 rounded')} style={{ background: colorFor(5) }}>涨</span>
          <span>·</span>
          <span>面积代表 {metric === 'turnover' ? '成交额' : '涨跌强度'} · 点击格子选中标的</span>
        </div>
      </div>
    </div>
  )
}
