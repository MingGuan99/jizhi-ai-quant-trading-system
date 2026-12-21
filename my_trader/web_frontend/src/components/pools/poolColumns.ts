/**
 * poolColumns.ts —— 池成分表列定义唯一权威（表头 / 行 / 骨架屏共用）
 *
 * SPEC `docs/股票池界面前端优化设计_SPEC_20260918.md` §2.2 / §7.1。
 *
 * 设计原则：
 *  - 单一来源：表头 / 行 / 骨架屏复用同一份列定义，禁止第二份列宽
 *  - 数字列（价格/涨跌幅/开盘价）设 minWidthPx，任何情况不截断
 *  - 文本列（名称/理由）弹性截断
 *  - 紧凑列集（<1440px）用 `compactHidden: true` 标隐藏，不做逐列 CSS 硬挤
 */

export type PoolColumnKey =
  | 'code'
  | 'name'
  | 'last'
  | 'pctChg'
  | 'open'
  | 'grade'
  | 'admitted'
  | 'tradability'
  | 'enteredAt'
  | 'reason'
  | 'holders'

export interface PoolColumnDef {
  key: PoolColumnKey
  label: string
  /** CSS grid 轨道，如 '72px' / '1fr' / '2fr' */
  width: string
  /** 数字列设下限（px），禁截断 */
  minWidthPx?: number
  align?: 'left' | 'right'
  /** 紧凑列集下隐藏 */
  compactHidden?: boolean
  /** tabular-nums */
  numeric?: boolean
  /** 表头 hover 说明（口径/时区等） */
  title?: string
}

/** 全量列集（≥1440px） */
export const POOL_COLUMNS_FULL: PoolColumnDef[] = [
  { key: 'code', label: '代码', width: '72px', minWidthPx: 72 },
  { key: 'name', label: '名称', width: '1fr', minWidthPx: 96 },
  { key: 'last', label: '最新价', width: '72px', minWidthPx: 72, align: 'right', numeric: true },
  { key: 'pctChg', label: '涨跌幅', width: '64px', minWidthPx: 64, align: 'right', numeric: true },
  { key: 'open', label: '开盘价', width: '64px', minWidthPx: 64, align: 'right', numeric: true },
  { key: 'grade', label: '分级', width: '48px', minWidthPx: 48 },
  { key: 'admitted', label: '准入', width: '56px', minWidthPx: 56 },
  { key: 'tradability', label: '可投性', width: '80px', minWidthPx: 80 },
  {
    key: 'enteredAt',
    label: '入池时间',
    width: '168px',
    minWidthPx: 168,
    numeric: true,
    title: '北京时间（Asia/Shanghai），完整显示日期与时间',
  },
  { key: 'reason', label: '入池理由', width: '2fr', minWidthPx: 120 },
  { key: 'holders', label: '跨户', width: '72px', minWidthPx: 72 },
]

/** 紧凑列集（<1440px）：开盘价 / 入池理由 / 跨户 隐藏 */
export const POOL_COLUMNS_COMPACT: PoolColumnDef[] = POOL_COLUMNS_FULL.filter(
  (col) => !['open', 'reason', 'holders'].includes(col.key),
).map((col) => (col.key === 'name' ? { ...col, minWidthPx: 80 } : col))

/** 生成 CSS grid template，供表头/行/骨架共用 */
export function poolGridTemplate(cols: PoolColumnDef[]): string {
  return cols.map((c) => c.width).join(' ')
}

/**
 * 可排序列**唯一权威**（SPEC `…_SPEC_20260918.md` §4.1）。
 *
 * 表头按钮（`PoolMembersTable` 的 `SORTABLE`）与排序取值（`PoolsView` 的 `pick()`）
 * 必须支持**同一组**列 —— 二者各持一份清单正是 2026-09-18 审计抓到的
 * 「`pctChg` 可点但落到 `default` 按 code 排」根因。此数组为单一来源：
 *   - `code` / `grade` / `enteredAt`：来自 `PoolMember` 本体；
 *   - `last` / `pctChg` / `open`：行情派生值（排序时对行情取快照）。
 *
 * ⚠️ `holders`（跨户）**故意不在**可排列表内（见 `PoolsView` 排序分支说明）。
 */
export const POOL_SORTABLE_COLUMNS: readonly PoolColumnKey[] = [
  'code',
  'last',
  'pctChg',
  'open',
  'enteredAt',
  'grade',
] as const
