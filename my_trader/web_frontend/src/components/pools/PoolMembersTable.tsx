/**
 * PoolMembersTable.tsx —— 池成分表（虚拟滚动 + 可配置列集）
 *
 * SPEC `docs/股票池界面前端优化设计_SPEC_20260918.md` §2.2 / §4 / §5.2 / §10-P2-4 / §10-P2-5。
 *
 * 本次改造要点（S2）：
 *  - 列集由硬编码 6 列改为 `poolColumns.ts` 驱动（6→10 列，O5）
 *  - 行抽为 `memo` 组件只接收本行数据（O4/B6）
 *  - 菜单改为**表级单例**：开闭由 Radix 管理，只渲染一份 `<ContextMenuContent>`（O4/B4）
 *  - 行 key 去 index（O3/B5）
 *  - 价格单元格走 `PoolPriceCell` 窄 selector 精确订阅（O7）
 *  - `estimateSize` 与密度联动，`overscan: 5`（O6/B3）
 *
 * 审查跟进（缺陷 3 / 4）：
 *  - **表级单例 tick（P2-4）**：`nowMs` 上提到本组件，只起**一个** 1s 定时器（仅交易时段），
 *    经 `PoolNowMsContext` 下发给 `PoolPriceCell`；取代旧「每个价格单元格各起一个 timer」。
 *  - **合法 ARIA 结构（P2-5）**：`role="grid"` 挂在**同时包含表头行与数据行**的外层容器上
 *    （旧实现挂在滚动容器上，表头 `role="row"` 落在 grid 之外，违反 `row` 的必需父级约束）；
 *    滚动区标 `role="rowgroup"`，虚拟化的中间布局 div 标 `role="presentation"`（从 a11y 树
 *    移除，使数据行的有效父级归位 grid/rowgroup）；`aria-rowcount` 计入表头行。
 */

import { useVirtualizer } from '@tanstack/react-virtual'
import { memo, useCallback, useEffect, useMemo, useRef, useState } from 'react'
import {
  ContextMenu,
  ContextMenuContent,
  ContextMenuItem,
  ContextMenuSeparator,
  ContextMenuTrigger,
} from '@/components/ui/context-menu'
import { useRowDensity, type RowDensity } from '@/contexts/row-density.hooks'
import { cn } from '@/lib/utils'
import { TradabilityCell } from './TradabilityCell'
import { isVetoed, needsReview } from './poolReview'
import {
  POOL_COLUMNS_FULL,
  POOL_SORTABLE_COLUMNS,
  poolGridTemplate,
  type PoolColumnDef,
  type PoolColumnKey,
} from './poolColumns'
import { PoolNowMsContext } from './poolTick'
import { PoolPriceCell } from './PoolPriceCell'
import { cachedEnteredAt } from './poolRowCache'
import { isNewEntry, newEntrySinceMs } from './poolNewEntry'
import { usePoolTableKeyboard } from './usePoolTableKeyboard'
import type { Lane, PoolMember } from './poolTypes'

/** 行高估算值（px）与密度档位联动（O6/B3）：紧凑 28 / 标准 36 / 宽松 44 */
const ROW_DENSITY_ESTIMATE: Record<RowDensity, number> = {
  compact: 28,
  normal: 36,
  relaxed: 44,
}

export interface PoolTableActions {
  addWatchlist: () => void
  exportCsv: () => void
  openWorkspace: (row: PoolMember) => void
  useBacktest?: () => void
  compareLayer?: () => void
  compareHigh?: () => void
  viewSimAccount?: () => void
  viewEvidence?: () => void
  deploy?: () => void
  revoke?: () => void
}

interface RowProps {
  row: PoolMember
  columns: PoolColumnDef[]
  template: string
  rowPaddingClass: string
  selected: boolean
  /** S4（§4.7）：键盘光标行 —— 与「选中」语义分离，仅表视觉焦点 */
  cursor: boolean
  todayYmd: string
  poolGeneratedAt: string | null
  inSession: boolean
  /** §4.3：新入池标记（`entered_at` 落在近 10 分钟窗口内） */
  isNew: boolean
  /** §3.2：本行入池理由是否已展开（表级单例，只影响被展开的那一行） */
  reasonExpanded: boolean
  onSelect: (code: string, ev: React.MouseEvent) => void
  onOpen: (row: PoolMember) => void
  onContextOpen: (code: string) => void
  onHover: (code: string) => void
  /** §3.2：展开/收起本行入池理由（稳定回调，避免 memo 行重渲） */
  onToggleReason: (code: string) => void
}

/** 单行：memo 化，仅本行数据/稳定回调变化时重渲 */
const PoolMemberRow = memo(function PoolMemberRow({
  row,
  columns,
  template,
  rowPaddingClass,
  selected,
  cursor,
  todayYmd,
  poolGeneratedAt,
  inSession,
  isNew,
  reasonExpanded,
  onSelect,
  onOpen,
  onContextOpen,
  onHover,
  onToggleReason,
}: RowProps) {
  // S3-O8：派生值走有界缓存，行情刷新不重跑解析/时区换算
  const entered = cachedEnteredAt(row.entered_ts || row.entered_at, poolGeneratedAt)
  const cellByKey = (key: PoolColumnKey) => {
    switch (key) {
      case 'code':
        // 新入池徽章与代码同格并列（cell 本身是 flex），用 fragment 省掉一层包装 span
        return (
          <>
            <span className="font-mono">{row.code || '—'}</span>
            {isNew ? (
              <span className="ml-1 rounded bg-up/15 px-1 text-[10px] text-up" title="近 10 分钟内入池">
                新
              </span>
            ) : null}
          </>
        )
      case 'name':
        return <span className="truncate">{row.name || row.instrument_id || ''}</span>
      case 'last':
      case 'pctChg':
      case 'open':
        return (
          <PoolPriceCell
            instrumentId={row.instrument_id}
            unresolved={Boolean(row.unresolved)}
            field={key}
            inSession={inSession}
            todayYmd={todayYmd}
          />
        )
      case 'grade':
        return <span title={row.grade_basis ?? undefined}>{row.grade ?? '—'}</span>
      case 'admitted':
        return (
          <span>
            {row.admitted == null ? '—' : row.admitted ? '是' : '否'}
            {row.research_pending ? (
              <span
                className="ml-1 text-[10px] text-amber-700"
                title={row.research_pending_reason ?? '等待人工第二签'}
              >
                待人工二签
              </span>
            ) : null}
            {needsReview(row) ? <span className="ml-1 text-[10px] text-amber-700">待复核</span> : null}
            {isVetoed(row) ? <span className="ml-1 text-[10px] text-red-700">否决</span> : null}
          </span>
        )
      case 'tradability':
        return <TradabilityCell value={row.tradability} />
      case 'enteredAt':
        return (
          <span className="font-mono" title={entered.title}>
            {entered.approximate ? '≈ ' : ''}
            {entered.text}
          </span>
        )
      case 'reason':
        return (
          <div className="relative flex min-w-0 items-center gap-1">
            <span className="truncate text-muted-foreground" title={row.reason_summary || undefined}>
              {row.reason_summary || '规则筛选，无文本理由'}
            </span>
            <button
              type="button"
              aria-label="展开入池理由"
              aria-expanded={reasonExpanded}
              className="shrink-0 rounded border px-0.5 text-[10px] leading-none text-muted-foreground hover:text-foreground"
              onClick={(ev) => { ev.stopPropagation(); onToggleReason(row.code) }}
            >
              {/* 用纯文本三角而非 lucide 图标：每行省一次 SVG 创建，压首屏挂载成本（§5.3-B1） */}
              <span aria-hidden className={cn('inline-block transition-transform', !reasonExpanded && '-rotate-90')}>▾</span>
            </button>
            {reasonExpanded ? (
              <div
                role="note"
                className="absolute right-0 top-full z-30 mt-1 w-80 max-w-[70vw] whitespace-normal break-words rounded border bg-card p-2 text-[11px] leading-relaxed text-foreground shadow-md"
              >
                {row.reason_summary || '规则筛选，无文本理由'}
              </div>
            ) : null}
          </div>
        )
      case 'holders':
        return (
          <span className="text-[10px] text-muted-foreground">
            {(row.holders_n ?? 0) > 0 ? `${row.holders_n} 户持有` : '—'}
          </span>
        )
    }
  }

  // 单行不再自带 `<ContextMenuTrigger>`：全表只由滚动容器外挂**一个** Trigger
  // （见下方 `PoolMembersTable`）。旧写法「每行一个 Trigger 共用一个 Root」下，
  // Radix 单 Root 只保留**最后挂载**的 Trigger 作 popper anchor ⇒ 右键中间行时菜单
  // 锚到末行（2026-09-18 独立审计 P1）。行自身只需 `onContextMenu` 上报命中 code。
  return (
    <div
      role="row"
      aria-selected={selected}
      data-code={row.code}
      data-cursor={cursor ? 'true' : undefined}
      title={row.instrument_id && !row.unresolved ? '双击查看实时日 K 线 · F5 分时' : '交易所未解析'}
      className={cn(
        'absolute left-0 right-0 grid gap-2 px-3 text-xs',
        rowPaddingClass,
        selected ? 'bg-primary/10' : cursor ? 'bg-muted/60' : 'hover:bg-muted/40',
        cursor && 'ring-1 ring-inset ring-primary/40',
      )}
      style={{ gridTemplateColumns: template }}
      onClick={(ev) => onSelect(row.code, ev)}
      onDoubleClick={() => onOpen(row)}
      onContextMenu={() => onContextOpen(row.code)}
      onMouseEnter={() => onHover(row.code)}
    >
      {isNew ? (
        // §4.3：新入池左缘条 —— 绝对定位（不占 grid 轨道），不改变列轨
        <span aria-hidden className="absolute left-0 top-0 h-full w-0.5 bg-up" />
      ) : null}
      {columns.map((c) => (
        <div
          key={c.key}
          role="cell"
          className={cn(
            'flex min-w-0 items-center',
            c.align === 'right' && 'justify-end',
            c.numeric && 'font-mono tabular-nums',
          )}
        >
          {cellByKey(c.key)}
        </div>
      ))}
    </div>
  )
})

export function PoolMembersTable({
  rows,
  selectedCodes,
  onSelect,
  onToggleSelectRow,
  onOpen,
  lane,
  actions,
  columns = POOL_COLUMNS_FULL,
  todayYmd = '',
  poolGeneratedAt = null,
  inSession = false,
  stale = false,
  sort = null,
  onSortChange,
  focusSearch,
  onVisibleChange,
  reveal,
}: {
  rows: PoolMember[]
  selectedCodes: string[]
  onSelect: (code: string, ev: React.MouseEvent) => void
  /** §4.7：键盘 Space 的真·toggle（未提供时回退借道 onSelect 的旧行为） */
  onToggleSelectRow?: (code: string) => void
  onOpen: (row: PoolMember) => void
  lane: Lane
  actions: PoolTableActions
  columns?: PoolColumnDef[]
  todayYmd?: string
  poolGeneratedAt?: string | null
  inSession?: boolean
  /** S3/O2：换池过渡期标脏（保留旧行 + 半透明过渡） */
  stale?: boolean
  /** S4（§4.1）：排序态 + 显式变更（行情刷数**不**自动重排，防跳行） */
  sort?: { key: string; dir: 'asc' | 'desc' } | null
  onSortChange?: (next: { key: string; dir: 'asc' | 'desc' } | null) => void
  /** S4（§4.7）：`/` 键聚焦搜索框 */
  focusSearch?: () => void
  /**
   * 当前渲染行（视口 + overscan）的标的集合变化时上报，供行情按「浏览到才刷新」取数。
   * 回调须为稳定引用且自身不触发本表重渲（上层用 ref 接收）。
   */
  onVisibleChange?: (instrumentIds: string[]) => void
  /**
   * 把指定行滚入视口并设为光标行（看盘页翻到别的股票后返回时用）。`seq` 每次请求递增，
   * 同一代码也能再次触发。
   */
  reveal?: { code: string; seq: number } | null
}) {
  const { rowPaddingClass, headerPaddingClass, density } = useRowDensity()
  const template = useMemo(() => poolGridTemplate(columns), [columns])
  /** 菜单目标行：只记目标 code，菜单开闭由 Radix 管理，内容全表只渲染一份 */
  const [menuCode, setMenuCode] = useState<string | null>(null)
  /**
   * §3.2：入池理由展开态 —— 同样表级单例（只记目标 code）。切换时仅被展开/收起
   * 的两行 props 变化，其余 `memo` 行不重渲；展开内容走绝对定位浮层，**不改变行高**，
   * 因此不干扰虚拟滚动的 `estimateSize`（这是选浮层而非行内撑高的原因）。
   */
  const [expandedReason, setExpandedReason] = useState<string | null>(null)
  const toggleReason = useCallback((code: string) => {
    setExpandedReason((cur) => (cur === code ? null : code))
  }, [])

  /**
   * §4.1：可排序列 —— 唯一权威 `POOL_SORTABLE_COLUMNS`（与 `PoolsView` 的 `pick()`
   * 同源）。旧实现两处各持一份清单，`pctChg` 可点但排序落到 `default` 按 code 排
   * （2026-09-18 审计抓到的真实 bug），此处收编为单一来源。
   */
  const SORTABLE = useMemo(() => new Set<PoolColumnKey>(POOL_SORTABLE_COLUMNS), [])
  const cycleSort = useCallback((key: PoolColumnKey) => {
    if (!onSortChange || !SORTABLE.has(key)) return
    if (sort?.key !== key) { onSortChange({ key, dir: 'desc' }); return }
    if (sort.dir === 'desc') { onSortChange({ key, dir: 'asc' }); return }
    onSortChange(null)
  }, [onSortChange, sort, SORTABLE])

  const estimate = ROW_DENSITY_ESTIMATE[density]

  // S4（§4.7）：键盘导航 —— 容器 ref 挂在外层 grid 上（可聚焦 + keydown 监听）
  // §4.7 补全（G8 审计 P3）：Space 契约是「切换选中态（多选）」。旧实现伪造无修饰键
  // MouseEvent 借道 onSelect，必然落入「单选替换」分支且顺带打开详情抽屉；
  // 提供了 onToggleSelectRow 就走真 toggle，未提供时保持旧行为（兼容既有调用方）。
  const handleToggleSelect = useCallback(
    (code: string) => {
      if (onToggleSelectRow) { onToggleSelectRow(code); return }
      onSelect(code, { stopPropagation() {} } as unknown as React.MouseEvent)
    },
    [onToggleSelectRow, onSelect],
  )
  const { cursorCode, containerRef, setCursorCode } = usePoolTableKeyboard({
    rows,
    onOpen,
    onToggleSelect: handleToggleSelect,
    focusSearch,
  })

  // 缺陷 4 / P2-5：`role="grid"` 落在最外层（同时包住表头行与数据行），滚动元素单独 ref，
  // 供虚拟化的 `getScrollElement` 使用；键盘容器 ref 与滚动元素因此解耦。
  const scrollRef = useRef<HTMLDivElement>(null)

  // 缺陷 3 / P2-4：表级**单个** 1s tick（仅交易时段），经 `PoolNowMsContext` 下发。
  // 取代旧实现「每个价格单元格各起一个 setInterval」（视口最多 60 个 timer / 约 60 次 setState·秒）。
  const [nowMs, setNowMs] = useState(() => Date.now())
  useEffect(() => {
    if (!inSession) return // 非交易时段不跑秒级 tick，省掉无谓重渲
    const id = setInterval(() => { setNowMs(Date.now()) }, 1000)
    return () => { clearInterval(id) }
  }, [inSession])

  /**
   * §4.3：新入池下界。`newEntrySinceMs` 内部按 30s 桶对齐 —— 虽然 `nowMs` 每秒变，
   * 该值每 30s 才跳一次，故「新」标记不会每秒触发整表重渲（每行 `isNew` 仅在
   * 跨阈值时翻转，`memo` 行只在翻转那一刻重渲）。
   */
  const newSince = useMemo(() => newEntrySinceMs(nowMs), [nowMs])

  // eslint-disable-next-line react-hooks/incompatible-library -- @tanstack/react-virtual 与 React Compiler 不兼容（TradesTable 同款），虚拟滚动不参与编译优化
  const virtualizer = useVirtualizer({
    count: rows.length,
    getScrollElement: () => scrollRef.current,
    estimateSize: () => estimate,
    overscan: 5,
  })

  // 可见行上报：只在渲染窗口的首尾行号或行集变化时触发，滚动中不逐帧上报。
  const virtualItems = virtualizer.getVirtualItems()
  const firstVisible = virtualItems.length > 0 ? virtualItems[0].index : -1
  const lastVisible = virtualItems.length > 0 ? virtualItems[virtualItems.length - 1].index : -1
  useEffect(() => {
    if (!onVisibleChange) return
    const ids: string[] = []
    for (let i = Math.max(firstVisible, 0); i <= lastVisible; i += 1) {
      const row = rows[i]
      if (row?.instrument_id && !row.unresolved) ids.push(row.instrument_id)
    }
    onVisibleChange(ids)
  }, [onVisibleChange, rows, firstVisible, lastVisible])

  useEffect(() => {
    if (!reveal) return
    const index = rows.findIndex((row) => row.code === reveal.code)
    if (index < 0) return
    virtualizer.scrollToIndex(index, { align: 'auto' })
    setCursorCode(reveal.code)
    // 只响应新的 reveal 请求；行集变化（实时重排）不再把视口拉回该行
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [reveal])

  const handleSelect = useCallback(onSelect, [onSelect])
  const handleOpen = useCallback(onOpen, [onOpen])
  const handleContextOpen = useCallback((code: string) => { setMenuCode(code) }, [])
  const handleHover = useCallback((code: string) => { setCursorCode(code) }, [setCursorCode])

  const menuRow = menuCode ? rows.find((r) => r.code === menuCode) ?? null : null

  return (
    <PoolNowMsContext.Provider value={nowMs}>
      <div
        ref={containerRef}
        role="grid"
        aria-rowcount={rows.length + 1}
        tabIndex={0}
        className={cn('flex h-full min-h-0 flex-col outline-none', stale && 'pointer-events-none opacity-60')}
      >
        <div
          className={cn('grid gap-2 border-b px-3 text-[11px] text-muted-foreground', headerPaddingClass)}
          style={{ gridTemplateColumns: template }}
          role="row"
        >
          {columns.map((c) => {
            const sortable = SORTABLE.has(c.key)
            const active = sort?.key === c.key
            const ariaSort: 'ascending' | 'descending' | 'none' = active
              ? sort?.dir === 'asc' ? 'ascending' : 'descending'
              : 'none'
            const label = `${c.label}${active ? (sort?.dir === 'asc' ? ' ↑' : ' ↓') : ''}`
            return sortable ? (
              <button
                key={c.key}
                type="button"
                aria-sort={ariaSort}
                title={c.title}
                className={cn(
                  'truncate text-left hover:text-foreground',
                  c.align === 'right' && 'text-right',
                )}
                onClick={() => { cycleSort(c.key) }}
              >
                {label}
              </button>
            ) : (
              <span key={c.key} title={c.title} className={cn('truncate', c.align === 'right' && 'text-right')}>
                {c.label}
              </span>
            )
          })}
        </div>
        {/* 菜单单例（O4）：一份 Root 承载全表右键，避免视口 20 行 × N MenuItem 常驻 DOM。
            2026-09-18 独立审计 P1：Trigger 由「每行一个」收编为「滚动容器外挂一个」。
            Radix 单 Root 仅保留**最后挂载**的 Trigger 作 popper anchor，逐行 Trigger 会让
            中间行右键锚到末行；单 Trigger 包住滚动容器后，行上的 contextmenu 冒泡到它，
            Radix 记录**该次真实点击坐标** ⇒ 天然锚在光标处（无需坐标补偿状态）。 */}
        <ContextMenu onOpenChange={(o) => { if (!o) setMenuCode(null) }}>
          <ContextMenuTrigger asChild>
            <div ref={scrollRef} role="rowgroup" className="min-h-0 flex-1 overflow-y-auto focus:outline-none">
              <div style={{ height: virtualizer.getTotalSize(), position: 'relative' }} role="presentation">
                {virtualItems.map((vi) => {
                  const row = rows[vi.index]
                  if (!row) return null
                  return (
                    <div
                      key={row.code}
                      role="presentation"
                      className="absolute left-0 right-0"
                      style={{ transform: `translateY(${vi.start}px)` }}
                    >
                      <PoolMemberRow
                        row={row}
                        columns={columns}
                        template={template}
                        rowPaddingClass={rowPaddingClass}
                        selected={selectedCodes.includes(row.code)}
                        cursor={cursorCode === row.code}
                        todayYmd={todayYmd}
                        poolGeneratedAt={poolGeneratedAt}
                        inSession={inSession}
                        isNew={isNewEntry(row.entered_ts || row.entered_at, newSince)}
                        reasonExpanded={expandedReason === row.code}
                        onSelect={handleSelect}
                        onOpen={handleOpen}
                        onContextOpen={handleContextOpen}
                        onHover={handleHover}
                        onToggleReason={toggleReason}
                      />
                    </div>
                  )
                })}
              </div>
            </div>
          </ContextMenuTrigger>
          {menuRow ? (
            <ContextMenuContent>
              <ContextMenuItem onSelect={() => { actions.addWatchlist() }}>加入自选</ContextMenuItem>
              {lane !== 'research' ? (
                <ContextMenuItem onSelect={() => { actions.openWorkspace(menuRow) }}>在工作区打开</ContextMenuItem>
              ) : null}
              <ContextMenuItem onSelect={() => { actions.exportCsv() }}>导出 CSV</ContextMenuItem>
              {actions.useBacktest ? (
                <ContextMenuItem onSelect={() => { actions.useBacktest?.() }}>用作回测标的</ContextMenuItem>
              ) : null}
              {actions.compareLayer ? (
                <ContextMenuItem onSelect={() => { actions.compareLayer?.() }}>对比上一层</ContextMenuItem>
              ) : null}
              {actions.compareHigh ? (
                <ContextMenuItem onSelect={() => { actions.compareHigh?.() }}>对比实盘高级池</ContextMenuItem>
              ) : null}
              {actions.viewSimAccount ? (
                <ContextMenuItem onSelect={() => { actions.viewSimAccount?.() }}>查看仿真账户</ContextMenuItem>
              ) : null}
              {actions.viewEvidence ? (
                <ContextMenuItem onSelect={() => { actions.viewEvidence?.() }}>查看池证据</ContextMenuItem>
              ) : null}
              {actions.deploy || actions.revoke ? <ContextMenuSeparator /> : null}
              {actions.deploy ? (
                <ContextMenuItem onSelect={() => { actions.deploy?.() }}>部署到实盘候选</ContextMenuItem>
              ) : null}
              {actions.revoke ? (
                <ContextMenuItem onSelect={() => { actions.revoke?.() }}>撤销当日部署</ContextMenuItem>
              ) : null}
            </ContextMenuContent>
          ) : null}
        </ContextMenu>
      </div>
    </PoolNowMsContext.Provider>
  )
}
