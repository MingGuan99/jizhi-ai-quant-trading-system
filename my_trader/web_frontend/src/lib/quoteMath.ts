/**
 * quoteMath.ts —— 行情数值派生（纯函数；不格式化、不发请求、不订阅）
 *
 * 权威收敛（SPEC `docs/股票池界面前端优化设计_SPEC_20260918.md` §3.1 / §10-P1-2）：
 * **股票池域内**唯一权威：池表相关的四份同语义副本已全部收编到此函数：
 *   1. `components/pools/poolQuote.ts`（`deriveQuoteCell`）
 *   2. `components/views/PoolsView.tsx`（`exportCsv` 导出）
 *   3. `components/views/PoolsView.tsx`（`filteredMembers` 行情向筛选）
 *   4. `components/layouts/Watchlist.tsx`（自选列表）
 *
 * ✅ **收敛完成（2026-09-18 #5750 批次 1 起）**：池域之外的 5 处历史同语义副本
 * （`views/DashboardView.tsx`、`views/HeatmapView.tsx`、`views/ScannerView.tsx`、
 * `hooks/useQuoteChange.ts`、`layout/OrderEntry.tsx`）已全部改为调用本函数 ——
 * 它们现在是**收敛后的调用点**而非重复实现，由 `lib/pctAuthorityConvergence.ratchet.test.ts`
 * 的 TARGETS（全部 `pctChange` 调用点）机械钉住：任何文件再自写涨跌幅算式即红。
 * （2026-12-09：市场概览从首页拆为独立页后，仪表盘侧调用点随实现下沉到
 * `lib/marketOverview.ts`，TARGETS 同步改名；语义与判据不变。）
 * （原列 7 处中的 `InstrumentSearch` / `TickerTape` / `InstrumentInfoPanel` 三文件
 * 已随冗余专项 RD-1002 死岛退役删除。）
 *
 * 与 `Watchlist.tsx:129` 旧语义的差异（迁移说明）：
 *   - 旧实现 `const pct = pc > 0 ? ((lp - pc) / pc) * 100 : 0`，其中
 *     `lp = q.last_price ?? 0`、`pc = q.pre_close ?? 0`。⇒ 当 `last_price` 缺失但
 *     `pre_close` 有值时，`pct = ((0 - pc) / pc) * 100 = -100`（**畸形的 -100%**）；
 *     当 `pre_close` 缺失或 `<= 0` 时 `pct = 0`（**伪造 0**）。
 *   - 本函数在无法派生时一律返回 `null`（既不伪造 `0`，也不产出 `-100%` 畸形值），
 *     由调用方决定展示口径（如列表退化为 `—`）。
 *   - 故旧表述「与 `Watchlist.tsx:129` 逐字对齐」**失实**，已更正为「收敛到本函数」。
 *
 * 格式化纪律：本模块**只返回 number**，展示一律复用 `@/lib/format` 的 `fmtPct`。
 */

/**
 * 涨跌幅（百分数，`+2.35` 表示 `+2.35%`）。
 *
 * @param last     最新价；`null` / `undefined` / **非有限值** 视为无法派生
 * @param preClose 昨收价；`null` / `undefined` / **非有限值** / `<= 0` 视为无法作分母
 * @returns 派生百分数；无法派生时返回 `null` —— **不伪造 `0`**
 *
 * **契约边界（诚实标注）**：判据只拦**输入**，不拦**结果溢出**。
 * 当 `preClose` 极小且 `last` 极大（如 `preClose=0.001`、`last≈1e308`）时，
 * `(last - preClose) / preClose * 100` 会溢出为 `Infinity` 并原样返回。
 * A 股价格量级下不可达，故**有意不加结果判据**——加了会把 `Infinity` 也兜成 `null`，
 * 从而**掩盖输入判据的必要性、使「注释掉 `Number.isFinite` 必红」的证伪失效**。
 * 若将来出现超大数值场景（指数/杠杆合成价），需连同判据一起重新评估。
 */
export function pctChange(
  last: number | null | undefined,
  preClose: number | null | undefined,
): number | null {
  if (last == null || preClose == null) return null
  // 完备性补丁（2026-09-18）：非有限值（Infinity / NaN）无法派生，一律 null。
  // 补此前该函数不完备 —— `pctChange(Infinity, 10)` 会返回 `Infinity`（畸形百分数）。
  // 补此后调用方不再需要自持有限性检查（否则即同语义双实现）。
  if (!Number.isFinite(last) || !Number.isFinite(preClose)) return null
  if (preClose <= 0) return null
  return ((last - preClose) / preClose) * 100
}
