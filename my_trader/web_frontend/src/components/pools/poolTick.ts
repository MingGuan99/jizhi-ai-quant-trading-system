/**
 * poolTick.ts —— 池表级「当前毫秒时间」tick 上下文（缺陷 3 / SPEC §10-P2-4）
 *
 * 问题背景：改造前每个价格单元格各自 `setInterval(1s)` 注入 `nowMs`
 * （`PoolPriceCell.tsx` 旧实现），视口 20 行 × 3 个价格列（最新价 / 涨跌幅 / 开盘价）
 * = 最多 60 个 timer / 约 60 次 setState/秒；且 hook 在 `if (!instrumentId || unresolved)
 * return` **之前**调用 ⇒ 连显示 `--` 的格子也在跑 timer。
 *
 * 方案：tick **上提到表级**（`PoolMembersTable`）只起**单个** 1s 定时器（仅交易时段），
 * 经本上下文下发。只有承载价格、真正消费 `nowMs` 的 `PoolPriceCell` 子树订阅它，
 * 行本体（`PoolMemberRow`，已 `memo`）与其余单元格**不因 tick 重渲**。
 *
 * 默认值 `0`：无 Provider 时（例如单测直接挂载单元格）`nowMs = 0`，
 * `deriveQuoteCell` 的停更判定 `nowMs - tickMs > 30s` 恒为假 —— 不误报停更。
 */

import { createContext } from 'react'

/** 池表级当前毫秒时间；由 `PoolMembersTable` 以单例 tick 提供 */
export const PoolNowMsContext = createContext<number>(0)
