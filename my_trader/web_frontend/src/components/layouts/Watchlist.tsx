import { useMemo, useState, useEffect, useCallback, useRef } from 'react'
import { useVirtualizer } from '@tanstack/react-virtual'
import { ArrowDown, ArrowUp, ChevronsUpDown, ExternalLink, Eye, GripVertical, Plus, Trash2 } from 'lucide-react'
import { Input } from '@/components/ui/input'
import { Button } from '@/components/ui/button'
import {
  ContextMenu,
  ContextMenuContent,
  ContextMenuItem,
  ContextMenuSeparator,
  ContextMenuTrigger,
} from '@/components/ui/context-menu'
import { useAppStore } from '@/stores/app'
import { fmt, fmtPct, getInstrumentName } from '@/lib/format'
import { pctChange } from '@/lib/quoteMath'
import { inferExchangeSuffix } from '@/lib/exchangeSuffix'
import { openSymbolWindow } from '@/lib/tauri'
import { cn } from '@/lib/utils'
import { Sparkline } from '@/components/common/Sparkline'
import { safeGetLs, safeSetLs } from '@/lib/safeLs'
import { DEFAULT_WATCHLIST, WATCHLIST_ORDER_LS_KEY as ORDER_LS_KEY } from '@/lib/watchlist'
import { subscribeInstruments, unsubscribeInstruments } from '@/lib/initialData'
import { toast } from 'sonner'

interface Props {
  selected: string
  onSelect: (id: string) => void
}

/**
 * 列表排序（2026-12-09 用户要求）：自选/行情不再按交易所分组（上海/深圳/北京），
 * 全部标的同一张表，才能跨市场按涨跌幅统一排序。排序只在展示层生效，
 * 不改动手动顺序 `order`（拖拽 / Alt+↑↓ 仍写回 localStorage）。
 */
type SortKey = 'code' | 'name' | 'price' | 'pct'
type SortDir = 'asc' | 'desc'

interface SortState {
  key: SortKey
  dir: SortDir
}

interface Row {
  id: string
  last: number | null
  pct: number | null
}

/** 数值列首次点击的方向：看盘场景先看涨得最多的，再看跌得最多的。 */
const PRIMARY_SORT_DIR: Record<SortKey, SortDir> = {
  code: 'asc',
  name: 'asc',
  price: 'desc',
  pct: 'desc',
}

const nextSort = (prev: SortState | null, key: SortKey): SortState | null => {
  // 三态循环：首次 → 主方向；再点 → 反向；第三点 → 回到手动顺序（可拖拽）。
  if (!prev || prev.key !== key) return { key, dir: PRIMARY_SORT_DIR[key] }
  if (prev.dir === PRIMARY_SORT_DIR[key]) {
    return { key, dir: PRIMARY_SORT_DIR[key] === 'asc' ? 'desc' : 'asc' }
  }
  return null
}

/** 缺数据（null）恒排最后，不冒充 0 参与涨跌幅/现价排序。 */
function compareNullable(a: number | null, b: number | null, dir: SortDir): number {
  if (a == null || b == null) {
    if (a == null && b == null) return 0
    return a == null ? 1 : -1
  }
  if (a === b) return 0
  const ascending = a < b ? -1 : 1
  return dir === 'asc' ? ascending : -ascending
}

function compareRows(a: Row, b: Row, sort: SortState): number {
  let result = a.id.localeCompare(b.id)
  switch (sort.key) {
    case 'code':
      result = a.id.localeCompare(b.id)
      break
    case 'name':
      result = getInstrumentName(a.id).localeCompare(getInstrumentName(b.id), 'zh-Hans-CN')
      break
    case 'price':
      result = compareNullable(a.last, b.last, sort.dir)
      break
    case 'pct':
      result = compareNullable(a.pct, b.pct, sort.dir)
      break
  }
  if (result !== 0) return result
  // 并列时以代码升序稳定收口，避免行情刷新导致行序抖动。
  return a.id.localeCompare(b.id)
}

function loadOrder(): string[] {
  try {
    const raw = safeGetLs(ORDER_LS_KEY)
    if (raw === null) return DEFAULT_WATCHLIST.slice()
    if (!raw) return []
    const parsed = JSON.parse(raw)
    return Array.isArray(parsed) ? parsed.filter((x): x is string => typeof x === 'string') : []
  } catch { return [] }
}

function saveOrder(ids: string[]): void {
  safeSetLs(ORDER_LS_KEY, JSON.stringify(ids))
}

const ROW_HEIGHT = 28

/** 表头排序按钮：点击循环「主方向 → 反向 → 手动顺序」。 */
function SortHeader({
  label,
  sortKey,
  sort,
  onSort,
  align = 'left',
}: {
  label: string
  sortKey: SortKey
  sort: SortState | null
  onSort: (key: SortKey) => void
  align?: 'left' | 'right'
}) {
  const activeSort = sort?.key === sortKey ? sort : null
  const Icon = !activeSort ? ChevronsUpDown : activeSort.dir === 'asc' ? ArrowUp : ArrowDown
  const title = !activeSort
    ? `按${label}排序`
    : `当前按${label}${activeSort.dir === 'asc' ? '升序' : '降序'}，再次点击切换`
  return (
    <button
      type="button"
      onClick={() => onSort(sortKey)}
      className={cn(
        'group/sort flex items-center gap-0.5 text-[11px] text-muted-foreground hover:text-foreground',
        align === 'right' ? 'justify-end' : 'justify-start',
        activeSort && 'text-foreground',
      )}
      title={title}
      aria-label={`按${label}排序`}
    >
      <span>{label}</span>
      <Icon
        className={cn(
          'h-2.5 w-2.5 shrink-0',
          !activeSort && 'opacity-30 group-hover/sort:opacity-70',
        )}
        aria-hidden="true"
      />
    </button>
  )
}

export function Watchlist({ selected, onSelect }: Props) {
  const quotes = useAppStore((s) => s.quotes)
  const quoteHistory = useAppStore((s) => s.quoteHistory)
  const [query, setQuery] = useState('')
  const [showAddInput, setShowAddInput] = useState(false)
  const [addCode, setAddCode] = useState('')
  const [order, setOrder] = useState<string[]>(loadOrder)
  const [sort, setSort] = useState<SortState | null>(null)
  const [draggingId, setDraggingId] = useState<string | null>(null)
  const [dropTargetId, setDropTargetId] = useState<string | null>(null)
  const scrollRef = useRef<HTMLDivElement | null>(null)

  useEffect(() => { saveOrder(order) }, [order])

  useEffect(() => {
    const onStorage = (e: StorageEvent) => {
      if (e.key !== ORDER_LS_KEY) return
      try {
        const raw = e.newValue
        if (!raw) return
        const parsed = JSON.parse(raw)
        if (!Array.isArray(parsed)) return
        const ids = parsed.filter((x): x is string => typeof x === 'string')
        if (ids.length > 0) {
          const prevSet = new Set(order)
          const newSet = new Set(ids)
          const added = ids.filter((id) => !prevSet.has(id))
          const removed = order.filter((id) => !newSet.has(id))
          setOrder(ids)
          if (added.length > 0) subscribeInstruments(added).catch(() => { /* silent */ })
          if (removed.length > 0) unsubscribeInstruments(removed).catch(() => { /* silent */ })
        }
      } catch { /* ignore */ }
    }
    window.addEventListener('storage', onStorage)
    return () => window.removeEventListener('storage', onStorage)
  }, [order])

  const list = useMemo(() => {
    const arr: Row[] = []
    const seen = new Set<string>()
    for (const [id, q] of quotes) {
      const lp = q.last_price ?? 0
      // 涨跌幅收敛到唯一权威 `pctChange`（SPEC §10-P1-2）：无法派生返回 null
      // （不伪造 0，也不再把「有 pre_close 但无 last_price」算成畸形的 -100%），
      // 由渲染侧退化为「—」。
      const pct = pctChange(q.last_price, q.pre_close)
      arr.push({ id, last: lp, pct })
      seen.add(id)
    }
    for (const id of order) {
      if (seen.has(id)) continue
      if (!/^[A-Za-z0-9_-]{1,32}\.(SH|SZ|BJ)$/.test(id)) continue
      // K2-068: 无行情的自选标的 last=null → fmt(null) 显示「—」而非误导性的 0.000
      arr.push({ id, last: null, pct: null })
      seen.add(id)
    }
    const orderIdx = new Map(order.map((id, i) => [id, i]))
    arr.sort((a, b) => {
      const ia = orderIdx.has(a.id) ? orderIdx.get(a.id)! : Infinity
      const ib = orderIdx.has(b.id) ? orderIdx.get(b.id)! : Infinity
      if (ia !== ib) return ia - ib
      return a.id.localeCompare(b.id)
    })
    return arr
  }, [quotes, order])

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase()
    if (!q) return list
    return list.filter((x) =>
      x.id.toLowerCase().includes(q) || getInstrumentName(x.id).toLowerCase().includes(q),
    )
  }, [list, query])

  // 排序列覆盖全部标的（不再先按交易所分组），跨市场统一比较涨跌幅。
  const rows = useMemo(() => {
    if (!sort) return filtered
    return [...filtered].sort((a, b) => compareRows(a, b, sort))
  }, [filtered, sort])

  // @tanstack/react-virtual 的 useVirtualizer 返回不可 memoize 的 helper, React Compiler 无法稳定记忆化 — 库限制, 只能跳过
  // eslint-disable-next-line react-hooks/incompatible-library
  const virtualizer = useVirtualizer({
    count: rows.length,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => ROW_HEIGHT,
    overscan: 20,
  })

  const handleSort = useCallback((key: SortKey) => {
    setSort((prev) => nextSort(prev, key))
  }, [])

  const handleDragStart = useCallback((id: string) => (e: React.DragEvent) => {
    setDraggingId(id)
    e.dataTransfer.effectAllowed = 'move'
    e.dataTransfer.setData('text/plain', id)
  }, [])
  const handleDragOver = useCallback((id: string) => (e: React.DragEvent) => {
    if (!draggingId || draggingId === id) return
    e.preventDefault()
    e.dataTransfer.dropEffect = 'move'
    setDropTargetId(id)
  }, [draggingId])
  const handleDrop = useCallback((targetId: string) => (e: React.DragEvent) => {
    e.preventDefault()
    if (!draggingId || draggingId === targetId) {
      setDraggingId(null); setDropTargetId(null); return
    }
    setOrder((prev) => {
      // K2-066: baseline 以 order 自身为准 — 旧实现用 list(quotes 全集+order) 做 baseline,
      // 拖拽会把手动持仓/仍推送的 quotes 标的污染进 order 并写回 LS
      const baseline = [...prev]
      const sourceIdx = baseline.indexOf(draggingId)
      const targetIdx = baseline.indexOf(targetId)
      if (sourceIdx < 0 || targetIdx < 0) return prev
      const next = baseline.slice()
      next.splice(sourceIdx, 1)
      const newTarget = next.indexOf(targetId)
      next.splice(newTarget, 0, draggingId)
      return next
    })
    setDraggingId(null)
    setDropTargetId(null)
  }, [draggingId])
  const handleDragEnd = useCallback(() => {
    setDraggingId(null)
    setDropTargetId(null)
  }, [])

  const normalizeAndAdd = useCallback((raw: string): string | null => {
    const trimmed = raw.trim().toUpperCase()
    if (!trimmed) return null
    let code = trimmed
    // 前端展示链审计 2026-09-16 后续 (O-5)：只接受 **6 位** 裸码 —— A 股三市场
    // （SH/SZ/BJ）码段固定 6 位，4–5 位输入必是漏字，旧实现宽容 4–6 位会把它
    // 变成不存在的标识（'6000' → '6000.SH'），随后 subscribe 失败被 `.catch`
    // 静默吞掉 → 表格出现永久无行情的死行，且与本函数自己的报错文案
    // 「请输入 6 位数字代码」自相矛盾。后端同期已同向收紧（#5592 北交所六位校验）。
    if (!/^\d{6}\.(SH|SZ|BJ)$/.test(code)) {
      const m = code.match(/^(\d{6})$/)
      if (m) {
        const num = m[1]
        // 前端展示链审计 2026-09-16 (POOL-F-01): 后缀判定收敛到唯一权威
        // `@/lib/exchangeSuffix`（镜像后端 code_resolver）—— 旧实现在本文件与
        // poolBacktestPrefill 各留一份前缀表，且都把 9 开头一律判 .SH，把北交所
        // 920 段写成不存在的 920212.SH。无歧义段 fail-close（返回 null → 提示）。
        const suffix = inferExchangeSuffix(num)
        if (suffix) code = `${num}.${suffix}`
        else {
          toast.error('无法识别的标的代码：请输入 6 位数字代码或带 .SH/.SZ/.BJ 后缀的代码')
          return null
        }
      } else {
        toast.error('无法识别的标的代码：请输入 6 位数字代码或带 .SH/.SZ/.BJ 后缀的代码')
        return null
      }
    }
    // 不变式：走到此处 code 必为 6 位裸码 + 三市场后缀（上面两条路径的并集）。
    setOrder((prev) => (prev.includes(code) ? prev : [...prev, code]))
    subscribeInstruments([code]).catch(() => { /* silent */ })
    onSelect(code)
    return code
  }, [onSelect])

  const moveItem = useCallback((id: string, direction: -1 | 1) => {
    setOrder(() => {
      const baseline = list.map((x) => x.id)
      const sourceIdx = baseline.indexOf(id)
      if (sourceIdx < 0) return order
      const targetIdx = sourceIdx + direction
      if (targetIdx < 0 || targetIdx >= baseline.length) return order
      const next = baseline.slice()
      const [moved] = next.splice(sourceIdx, 1)
      next.splice(targetIdx, 0, moved)
      return next
    })
  }, [list, order])

  const removeItem = useCallback((id: string) => {
    setOrder((prev) => prev.filter((x) => x !== id))
    unsubscribeInstruments([id]).catch(() => { /* silent */ })
  }, [])

  return (
    <div className="flex h-full flex-col bg-card">
      <div className="flex items-center gap-1.5 border-b px-2 py-1.5">
        <Input
          value={query}
          onChange={(e) => setQuery(e.target.value)}
          placeholder="搜索代码 / 名称（Enter 添加）"
          className="h-7 text-xs"
          onKeyDown={(e) => {
            if (e.key !== 'Enter') return
            const q = query.trim()
            if (!q) return
            const added = normalizeAndAdd(q)
            if (added) setQuery('')
          }}
        />
        <span className="font-mono text-[10px] text-muted-foreground">
          {filtered.length}/{list.length}
        </span>
        <Button
          variant="ghost"
          size="icon"
          className="h-6 w-6 shrink-0"
          title="手动添加标的"
          onClick={() => setShowAddInput(true)}
          aria-label="手动添加标的"
        >
          <Plus className="h-3 w-3" />
        </Button>
      </div>
      {showAddInput && (
        <div className="flex items-center gap-1 border-b px-2 py-1">
          <Input
            value={addCode}
            onChange={(e) => setAddCode(e.target.value)}
            placeholder="输入标的代码（如 600000.SH）"
            className="h-7 text-xs"
            autoFocus
            onKeyDown={(e) => {
              if (e.key === 'Enter') {
                normalizeAndAdd(addCode)
                setAddCode('')
                setShowAddInput(false)
              }
              if (e.key === 'Escape') {
                setAddCode('')
                setShowAddInput(false)
              }
            }}
          />
          <Button
            variant="ghost"
            size="icon"
            className="h-6 w-6 shrink-0"
            onClick={() => {
              normalizeAndAdd(addCode)
              setAddCode('')
              setShowAddInput(false)
            }}
            aria-label="确认添加"
          >
            <Plus className="h-3 w-3" />
          </Button>
        </div>
      )}
      <div className="grid grid-cols-[14px_70px_minmax(40px,140px)_60px_60px_72px] items-center gap-1 border-b bg-muted px-2 py-1 text-[11px] text-muted-foreground">
        <span aria-hidden />
        <SortHeader label="代码" sortKey="code" sort={sort} onSort={handleSort} />
        <SortHeader label="名称" sortKey="name" sort={sort} onSort={handleSort} />
        <SortHeader label="现价" sortKey="price" sort={sort} onSort={handleSort} align="right" />
        <SortHeader label="涨跌幅" sortKey="pct" sort={sort} onSort={handleSort} align="right" />
        <span className="text-right">当日</span>
      </div>
      <div ref={scrollRef} className="flex-1 overflow-auto">
        {rows.length === 0 ? (
          <div className="px-2 py-3 text-center text-xs text-muted-foreground">
            {query ? '无匹配标的' : '等待行情…'}
          </div>
        ) : (
          <div
            style={{
              height: virtualizer.getTotalSize(),
              width: '100%',
              position: 'relative',
            }}
          >
            {virtualizer.getVirtualItems().map((vItem) => {
              const inst = rows[vItem.index]!
              const cls = inst.pct == null ? 'text-muted-foreground' : inst.pct > 0 ? 'text-up' : inst.pct < 0 ? 'text-down' : 'text-muted-foreground'
              const name = getInstrumentName(inst.id)
              const history = quoteHistory.get(inst.id)
              const isDragging = draggingId === inst.id
              const isDropTarget = dropTargetId === inst.id
              // K2-065: 不在自选 order 但仍在推送 (多为持仓) 的标的加「持仓」标识,
              // 让删除后仍显示的原因可见
              const isInOrder = order.includes(inst.id)
              // 排序生效时行序由 sort 决定, 手动拖拽/Alt+↑↓ 无处落位 → 暂时禁用
              const canReorder = sort == null

              return (
                <div
                  key={inst.id}
                  className="group"
                  style={{
                    position: 'absolute',
                    top: vItem.start,
                    left: 0,
                    width: '100%',
                    height: vItem.size,
                  }}
                >
                  <ContextMenu>
                    <ContextMenuTrigger asChild>
                      <div
                        draggable={canReorder}
                        onDragStart={handleDragStart(inst.id)}
                        onDragOver={handleDragOver(inst.id)}
                        onDrop={handleDrop(inst.id)}
                        onDragEnd={handleDragEnd}
                        className={cn(
                          // K2-067: 撕出按钮移出行外 (div role=button 内不得再嵌套 button),
                          // 行网格改为 6 列
                          'grid w-full cursor-pointer grid-cols-[14px_70px_minmax(40px,140px)_60px_60px_72px] items-center gap-1 border-b border-border/50 px-2 py-1 text-left tabular-nums hover:bg-muted',
                          inst.id === selected && 'bg-primary/15',
                          isDragging && 'opacity-40',
                          isDropTarget && 'border-t-2 border-t-primary',
                        )}
                        role="button"
                        tabIndex={0}
                        aria-label={`${inst.id} ${name} ${fmt(inst.last)}`}
                        aria-keyshortcuts={canReorder ? 'Enter Space Alt+ArrowUp Alt+ArrowDown' : 'Enter Space'}
                        onClick={() => onSelect(inst.id)}
                        onKeyDown={(e) => {
                          if (e.key === 'Enter' || e.key === ' ') {
                            e.preventDefault()
                            onSelect(inst.id)
                          } else if (canReorder && e.altKey && e.key === 'ArrowUp') {
                            e.preventDefault()
                            moveItem(inst.id, -1)
                          } else if (canReorder && e.altKey && e.key === 'ArrowDown') {
                            e.preventDefault()
                            moveItem(inst.id, 1)
                          }
                        }}
                      >
                        <GripVertical
                          className={cn(
                            'h-3 w-3',
                            canReorder
                              ? 'cursor-grab text-muted-foreground/30 group-hover:text-muted-foreground'
                              : 'invisible',
                          )}
                          aria-hidden="true"
                        />
                        <span className="font-mono text-[11px] text-muted-foreground">
                          {inst.id}
                          {!isInOrder && (
                            <span
                              className="ml-1 rounded bg-amber-500/15 px-0.5 text-[8px] font-medium text-amber-600 dark:text-amber-400"
                              title="已从自选删除，因持仓仍推送行情"
                            >
                              持仓
                            </span>
                          )}
                        </span>
                        <span className="truncate text-[11px]">{name}</span>
                        <span className={cn('text-right font-mono text-[11px] transition-colors', cls)}>{fmt(inst.last)}</span>
                        <span className={cn('text-right font-mono text-[11px]', cls)}>
                          {inst.pct == null ? ' ' : inst.pct > 0 ? '▲' : inst.pct < 0 ? '▼' : ' '}
                          {inst.pct == null ? '—' : fmtPct(inst.pct)}
                        </span>
                        <span className="flex items-center justify-end">
                          {history && history.length >= 2 ? (
                            <Sparkline
                              data={history}
                              width={68}
                              height={16}
                              tone="auto"
                              baseline={history[0]}
                              area
                              showLastDot={false}
                            />
                          ) : (
                            <span className="text-[9px] text-muted-foreground/60">—</span>
                          )}
                        </span>
                      </div>
                    </ContextMenuTrigger>
                    <ContextMenuContent className="w-44">
                      <ContextMenuItem onClick={() => onSelect(inst.id)}>
                        <Eye className="h-3.5 w-3.5" />
                        切换到此标的
                      </ContextMenuItem>
                      <ContextMenuSeparator />
                      <ContextMenuItem onClick={() => openSymbolWindow(inst.id, name)}>
                        <ExternalLink className="h-3.5 w-3.5" />
                        撕出新窗口
                      </ContextMenuItem>
                      <ContextMenuSeparator />
                      <ContextMenuItem
                        onClick={() => removeItem(inst.id)}
                        className="text-red-400 focus:text-red-300"
                      >
                        <Trash2 className="h-3.5 w-3.5" />
                        从自选删除
                      </ContextMenuItem>
                    </ContextMenuContent>
                  </ContextMenu>
                  {/* K2-067: 撕出按钮移出行 (role=button 行内禁止嵌套 button), 绝对定位叠在行右侧 */}
                  <button
                    type="button"
                    onClick={(e) => {
                      e.stopPropagation()
                      openSymbolWindow(inst.id, name)
                    }}
                    className="absolute right-1 top-1/2 hidden h-4 w-4 -translate-y-1/2 items-center justify-center rounded-sm text-muted-foreground hover:text-primary group-hover:flex"
                    title={`撕出新窗口看 ${inst.id}`}
                    aria-label="撕出新窗口"
                  >
                    <ExternalLink className="h-3 w-3" />
                  </button>
                </div>
              )
            })}
          </div>
        )}
      </div>
    </div>
  )
}
