/**
 * poolRowCache.ts —— 池表行级派生值缓存（S3-O8）
 *
 * SPEC `docs/股票池界面前端优化设计_SPEC_20260918.md` §5.2-O8。
 *
 * 问题：`formatEnteredAt()` 每行每帧都跑一遍解析/时区换算；
 *       虚拟滚动视口 20 行 × 行情 3 Hz 刷新 = 60 次/秒无谓重算。
 *
 * 方案：以 `(entered_at, poolGeneratedAt)` 二元组为键缓存 `EnteredAtView`。
 *       —— 入池时间不再依赖「今日」日期（2026-12-08 起固定显示完整日期），
 *       故 `todayYmd` 不进缓存键；二者任一变化才重算。
 *
 * 纪律：
 *  - **有界**：`MAX_ENTRIES` 上限 + FIFO 淘汰，防止长跑会话键无限增长（内存泄漏）。
 *  - **纯函数**：不依赖时钟、不读 store，可被任意组件安全复用。
 *  - 键用 `\u0001` 分隔（不可能出现在日期字符串里），避免拼接歧义。
 */

import { formatEnteredAt, type EnteredAtView } from './poolTime'

const MAX_ENTRIES = 512
const SEP = '\u0001'

const cache = new Map<string, EnteredAtView>()

/**
 * 带缓存的入池时间格式化。
 *
 * @param enteredAt       本行 entered_at
 * @param poolGeneratedAt 池级 generated_at
 */
export function cachedEnteredAt(
  enteredAt: string | null | undefined,
  poolGeneratedAt: string | null | undefined,
): EnteredAtView {
  const key = `${enteredAt ?? ''}${SEP}${poolGeneratedAt ?? ''}`
  const hit = cache.get(key)
  if (hit) return hit

  const view = formatEnteredAt(enteredAt, poolGeneratedAt)

  // FIFO 淘汰：Map 保持插入序，删最早一个
  if (cache.size >= MAX_ENTRIES) {
    const oldest = cache.keys().next()
    if (!oldest.done) cache.delete(oldest.value)
  }
  cache.set(key, view)
  return view
}

/** 仅供测试：清空缓存并返回当前条目数 */
export function __resetRowCache(): number {
  const n = cache.size
  cache.clear()
  return n
}

/** 仅供测试/诊断：当前缓存条目数 */
export function rowCacheSize(): number {
  return cache.size
}

export { MAX_ENTRIES as ROW_CACHE_MAX_ENTRIES }
