/**
 * poolOpenFrozen.ts —— 开盘价「当日首值冻结」会话级缓存（SPEC §3.4）
 *
 * 问题：行情源的 `open` 字段在开盘后可能被上游反复覆盖（快照/回填/异常帧），
 * 直接按帧展示会让「开盘价」列在盘中抖动（用户看到 10.10 → 10.08 → 10.10）。
 * SPEC §3.4 要求：取**当日第一次**拿到的 `open` 后冻结，后续沿用。
 *
 * 方案：模块级 Map，键 `YYYYMMDD:instrument_id`。第一次见到某标的当日 `open`
 * 即落缓存，其后所有渲染都返回缓存值；页面刷新（会话结束）自然清空。
 *
 * 纪律：
 *  - **键含日期**：切换历史日后同一标的不会复用「今日」的冻结值。
 *  - **有界**：`MAX_ENTRIES` 上限 + FIFO 淘汰，防长跑会话内存膨胀。
 *  - **不伪造、不泄漏坏值**：`raw` 为 `null` / 非有限值（NaN / Infinity）时统一归一为
 *    `null`（既不当 0，也不把 NaN 透传到 UI / CSV —— `fmt` 与 CSV 对 NaN 的处理不一致）。
 *  - **纯读取 + 一次性写入**：无时钟依赖、不读 store，可被任意组件安全复用。
 */

const MAX_ENTRIES = 4096

const cache = new Map<string, number>()

function keyOf(instrumentId: string, ymd: string): string {
  return `${ymd}${'\u0001'}${instrumentId}`
}

/**
 * 返回该标的当日**首个** `open`（首见即冻结）。
 *
 * @param instrumentId 标的 id（如 `600000.SH`）
 * @param ymd          当日 YYYYMMDD（日期切换 = 新冻结域）
 * @param raw          行情源当前 `open`；`null` / 非有限值视为无值
 * @returns 冻结后的 `open`；无法取值时返回 `null`（既不伪造 0，也不透传 NaN/Infinity）
 */
export function frozenOpen(
  instrumentId: string,
  ymd: string,
  raw: number | null | undefined,
): number | null {
  if (raw == null || !Number.isFinite(raw)) return null
  const key = keyOf(instrumentId, ymd)
  const hit = cache.get(key)
  if (hit != null) return hit
  if (cache.size >= MAX_ENTRIES) {
    const oldest = cache.keys().next()
    if (!oldest.done) cache.delete(oldest.value)
  }
  cache.set(key, raw)
  return raw
}

/** 仅供测试：清空冻结缓存并返回清理前条目数 */
export function __resetOpenFrozenCache(): number {
  const n = cache.size
  cache.clear()
  return n
}

/** 仅供测试/诊断：当前冻结条目数 */
export function openFrozenSize(): number {
  return cache.size
}

export { MAX_ENTRIES as OPEN_FROZEN_MAX_ENTRIES }
