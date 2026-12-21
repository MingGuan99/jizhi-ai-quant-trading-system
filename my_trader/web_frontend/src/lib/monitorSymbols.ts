/**
 * 首启向导「监盘标的」输入的**前端预览**解析（P3 可观测性，2026-09-30）。
 *
 * 执行权威是后端 `my_trader_pkg/run_xtquant_launcher.py::_sanitize_symbols`：
 * 官方入口把 `--symbols` 按 `,` 切分后，**剔除一切以 `-` 开头的 token**
 * （合法 A 股/指数代码永不以 `-` 开头，故零误报），防用户输入
 * `600000.SH,--fake-quotes` 让整个终端改跑合成行情。
 *
 * 本模块**只做同一规则的预览**，用途是把「会被剔除的片段」在提交前就回显给用户 ——
 * 修前该 warning 只出现在后端日志面板里（客户不会去看）。两条硬边界：
 *
 * 1. **不改变提交内容**：向导提交给后端的仍是用户原样输入的切分结果，
 *    后端闸照旧执行（双保险，前端只是提前告知）；
 * 2. **不替代后端闸**：两侧口径若漂移，以后端为准（后端剔除时仍写 warning 日志）。
 */

export interface MonitorSymbolPreview {
  /** 未以 `-` 开头、会被真正作为标的启动的片段（保持输入顺序、前后去重） */
  accepted: string[]
  /** 疑似 CLI 开关、会被后端剔除、**不会**成为标的的片段 */
  dropped: string[]
}

/** 与向导既有切分口径一致（逗号 / 分号 / 空白）。 */
const SPLIT_RE = /[,;\s]+/

/**
 * 解析监盘标的输入，返回「会启动的」与「会被后端剔除的」两串。
 *
 * @param raw 输入框原文
 */
export function previewMonitorSymbols(raw: string): MonitorSymbolPreview {
  const accepted: string[] = []
  const dropped: string[] = []
  for (const token of (raw ?? '').split(SPLIT_RE)) {
    const symbol = token.trim()
    if (!symbol) continue
    if (symbol.startsWith('-')) {
      dropped.push(symbol)
      continue
    }
    if (!accepted.includes(symbol)) accepted.push(symbol)
  }
  return { accepted, dropped }
}

/** 向导的兜底默认标的（与 SetupView / `startBackend` 缺省一致）。 */
export const DEFAULT_MONITOR_SYMBOL = '600000.SH'
