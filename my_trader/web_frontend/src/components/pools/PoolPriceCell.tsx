/**
 * PoolPriceCell.tsx —— 池表价格/涨跌幅/开盘价单元格（窄 selector 精确订阅）
 *
 * SPEC `docs/股票池界面前端优化设计_SPEC_20260918.md` §5.2-O7 / §3.1 / §3.4 / §4.3 / §10-P2-4。
 *
 * 设计要点：
 *  - **窄 selector**：只订阅 `quotes.get(instrumentId)` 这一个标的，
 *    行情 Map 变化时仅本单元格重渲，不触发整表（O7 / §5.3「单行价格变化触发重渲行数 = 1」）。
 *  - 格式化**复用** `lib/format.ts` 的 `fmt` / `fmtPct` / `decimalsFromTickSize`（§0-R1 红线）。
 *  - 涨跌色**复用** `.text-up` / `.text-down` token（§0.1-E2 红线），不新增色值。
 *  - 未解析（`unresolved`）/ 无行情（offline）→ `--`。
 *  - 停更（>30s 无 tick，交易时段）→ 灰字 + 「停更」小字（§3.4 降级链）。
 *  - **价变闪烁（§4.3）**：复用既有 `lib/use-flash-on-change` 的 `useFlashOnChange`
 *    （CSS `hx-flash-up/-down` 已在 `index.css`）。闪烁状态**只活在本单元格** ——
 *    它本就随行情重渲，故 500 行下**不引起整表重渲**；且用 `setTimeout` 到期清除，
 *    不产生常驻动画。
 *  - **开盘价冻结（§3.4）**：`open` 走 `poolOpenFrozen.frozenOpen`，取当日首值后冻结，
 *    避免盘中回填帧让开盘价抖动（键含当日日期，切历史日不复用）。
 *
 * **停更判定的 `nowMs` 改为表级受控（缺陷 3 / P2-4）**：本组件**不再自带 timer**，
 * 而是消费 `PoolNowMsContext`（唯一 Provider 在 `PoolMembersTable`，单个 1s 定时器，
 * 仅交易时段运行）。这样：
 *   ① timer 数从「每价格单元格一个」（视口最多 60 个）降为**表级 1 个**；
 *   ② 只有消费该上下文的价格子树重渲，`.memo` 的行本体不因 tick 重渲；
 *   ③ 未解析/无行情（显示 `--`）的格子仍会重渲，但因不再各自持 timer，成本可忽略。
 *
 * **React 纯度纪律（v1.3 修正）**：渲染期禁止裸调 `Date.now()`（`react-hooks/purity`）。
 * 表级 `PoolMembersTable` 以 `useState(懒初始化) + setInterval` 注入 `nowMs`
 * （表级 tick 注入的既有约定），单元格只消费不产钟 —— 保证同一 props 在无 tick
 * 时产出同一 UI，不破坏 React Compiler 记忆化。
 */

import { useContext } from 'react'
import { useAppStore } from '@/stores/app'
import { cn } from '@/lib/utils'
import { decimalsFromTickSize, fmt, fmtPct } from '@/lib/format'
import { useFlashOnChange } from '@/lib/use-flash-on-change'
import { PoolNowMsContext } from './poolTick'
import { deriveQuoteCell } from './poolQuote'
import { frozenOpen } from './poolOpenFrozen'

export type PriceField = 'last' | 'pctChg' | 'open'

export function PoolPriceCell({
  instrumentId,
  unresolved,
  field,
  inSession,
  todayYmd = '',
}: {
  instrumentId: string | null
  unresolved: boolean
  field: PriceField
  inSession: boolean
  /** §3.4 开盘价冻结域（YYYYMMDD）；缺省 '' 时仍按会话级冻结（不串历史日需由调用方传日期） */
  todayYmd?: string
}) {
  // 窄 selector：只取本标的行情，避免整表因 quotes Map 替换而重渲
  const q = useAppStore((s) => (instrumentId ? s.quotes.get(instrumentId) : undefined))

  // 纯度/性能：nowMs 由表级单例 tick 经上下文下发（本组件不再自带 setInterval）
  const nowMs = useContext(PoolNowMsContext)

  // 全部 hook 必须在任何 early-return 之前调用（Rules of Hooks）。
  const cell = deriveQuoteCell(q, { inSession, nowMs })
  const selectable = Boolean(instrumentId) && !unresolved
  const openValue = selectable ? frozenOpen(instrumentId as string, todayYmd, cell.open) : null
  // §4.3：价变闪烁 —— **只对「最新价」列**做（价变的语义主体是 last），
  // 把 hook 实例数从「视口 20 行 × 3 价格列 = 60」降到 20，控制首屏挂载成本；
  // 状态只活在本单元格，不触发整表重渲。
  const flashValue = selectable && field === 'last' ? cell.last : null
  const flashCls = useFlashOnChange(flashValue)

  if (!instrumentId || unresolved) {
    return (
      <span className="text-muted-foreground" aria-label="交易所未解析">
        --
      </span>
    )
  }

  if (cell.offline || (field === 'last' && cell.last == null)) {
    if (field === 'open') {
      return <span className="text-muted-foreground">--</span>
    }
    return <span className="text-muted-foreground">--</span>
  }

  const decimals = decimalsFromTickSize(q?.tick_size ?? 0.01)

  if (field === 'last') {
    const cls = cell.pctChg == null
      ? ''
      : cell.pctChg > 0
        ? 'text-up'
        : cell.pctChg < 0
          ? 'text-down'
          : 'text-muted-foreground'
    return (
      <span className={cn('transition-colors', cls, flashCls)}>
        {fmt(cell.last, decimals)}
        {cell.stale ? <span className="ml-1 text-[10px] text-muted-foreground">停更</span> : null}
      </span>
    )
  }

  if (field === 'pctChg') {
    if (cell.pctChg == null) return <span className="text-muted-foreground">--</span>
    const cls = cell.pctChg > 0 ? 'text-up' : cell.pctChg < 0 ? 'text-down' : 'text-muted-foreground'
    return <span className={cn(cls, flashCls)}>{fmtPct(cell.pctChg)}</span>
  }

  return (
    <span className={cn('text-muted-foreground', flashCls)}>
      {fmt(openValue, decimals)}
    </span>
  )
}
