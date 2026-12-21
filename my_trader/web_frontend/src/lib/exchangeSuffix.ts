/**
 * 交易所后缀推断 —— 前端唯一权威（2026-09-16 前端展示链审计 POOL-F-01 立）。
 *
 * 镜像后端权威 `my_trader_pkg/adapters/common/code_resolver.py::resolve_xt_code`
 * （2026-09-15 #5587 AC-11 版：北交所改为「``8`` 开头整段 或 430/920」）。
 *
 * 旧实现散在两处且各留一份前缀表（`components/pools/poolBacktestPrefill.ts` 与
 * `components/layouts/Watchlist.tsx`）：两份都把 9 开头一律判 .SH，把真实存在的
 * 北交所票写成不存在的 `920212.SH`（池内可达：pool_entries 5 只 / admission_log 27 只）；
 * 预填那份还把 5xx 沪市基金判成 .SZ。收敛到本模块以消除同语义双实现
 * （`.trae/rules/authority_sources.md`）。
 *
 * **与后端权威的差异穷举表**（独立审计 2026-09-16 要求：声明完整即须穷举）：
 *
 * | 段 | 后端 `resolve_xt_code` | 本模块 | 处理 |
 * | :--- | :--- | :--- | :--- |
 * | 920 段 | BJ（**先于** 9XX→SH） | BJ | 一致（本审计 POOL-F-01 修复点） |
 * | `8` 开头整段（830-839/870-879/880…） | BJ | BJ | 一致（AC-11 后） |
 * | 430 段 | BJ | BJ | 一致 |
 * | 4xx 其余（400/420/450…） | fail-close | fail-close | 一致（AC-11 后并入；旧前端曾泛化判 BJ，已按权威收口） |
 * | 6xx / 5xx / 9xx（非 920） | SH | SH | 一致 |
 * | 0xx / 3xx | SZ | SZ | 一致 |
 * | 200 段（深 B 股） | SZ | **回测面 SZ / 自选面 null** | 差异 O-2：权威把 200 列在 SZ 段内，回测宇宙面据此恢复路由（旧 `toBacktestSymbol` 的 `else→.SZ` 本已正确）；但 `Watchlist` 旧实现对 200 段是**弹错拒绝**，且与本模块 O-1 口径（自选面不接受非 A 股现货品种：11x 债券）必须一致 → 自选面维持 fail-close。由调用点经 `SuffixPolicy.acceptSzBShare` **显式选择**（规则仍只此一份） |
 * | 2xx 其余（201-299，**含 204 沪市国债逆回购**） | SZ | **null** | 差异 O-3：后端 `'2'→.SZ` 对 204 段不精确（204 属沪市），首位不可无歧义判定 → 前端 fail-close（**比权威更严**的显式决策） |
 * | 12x / 15x / 16x | SZ | SZ | 一致 |
 * | 11x 沪可转债 | SH | **null** | 差异 O-1：自选/行情订阅面不接受债券代码（K2-064 钉子锁 fail-close），放开属功能变更 |
 * | 18x 及其余 1xx | fail-close | fail-close | 一致（18x 曾是本审计初版无据放开，独立审计 B-1 已收口） |
 * | 已带 `.SH/.SZ/.BJ` 后缀 | 按代码段**重路由** | **原样透传** | 差异 O-4：与后端 `pools_ui.normalize_code`（同样信任既存后缀）同口径；与 `pool_universe_provider.code_to_instrument`（重路由）不同。前端选择信任侧，钉子固定该行为（见 `poolBacktestPrefill.test.ts`）。非三市场后缀两面策略不同：回测面剥离后重推断（`toBacktestSymbol`）、自选面拒绝（`Watchlist` 的 `\.(SH|SZ|BJ)$` + `^\d{4,6}$` 双重不中） |
 * | 长度 | 无守卫 | 4–6 位纯数字 | 差异 O-5：调用点自管输入形态（toast 政策）。4–5 位容忍度会被放大成不存在的标识（`'6000'`→`6000.SH`），属改造前既有行为，与在飞 #5592（后端给北交所加六位校验）关联，待裁决 |
 *
 * fail-close 会丢码，故调用点必须**显式回报**被跳过者
 * （`poolBacktestPrefill.prefillUniverseSelection` → 各调用点 toast），不得静默丢弃。
 *
 * 本模块只管**后缀推断**；输入形态校验与用户提示（toast）由各调用点保留自己的策略。
 */

/** 调用面策略：**规则只此一份**，各面只声明自己的接受范围（独立审计 2026-09-16 S-1）。 */
export interface SuffixPolicy {
  /**
   * 是否接受深市 B 股（200 段）。
   * - 回测 custom universe 面 `true`：对齐后端 `code_resolver` 的 `200 → .SZ`；
   * - 自选/行情订阅面 `false`（缺省）：非 A 股现货品种手输即拒，与 11x 债券口径一致
   *   （K2-064）。
   */
  acceptSzBShare?: boolean
}

/** 北交所 3 位前缀中的非 `8` 开头段（与后端 `_BJ_PREFIXES_3` 对齐）。 */
const BJ_PREFIXES_3: ReadonlySet<string> = new Set(['430', '920'])

/**
 * 裸数字代码 → 交易所后缀；无法无歧义判定时返回 null（fail-close）。
 *
 * @param numeric 纯数字代码（4–6 位，调用方自行决定是否放宽位数）
 * @param policy  调用面策略（缺省＝自选/订阅面口径：不接受深 B 股）
 */
export function inferExchangeSuffix(
  numeric: string,
  policy?: SuffixPolicy,
): 'SH' | 'SZ' | 'BJ' | null {
  if (!/^\d{4,6}$/.test(numeric)) return null
  // 北交所判定必须先于 9XX→SH：920 与沪市 9XX 前缀重叠
  if (numeric.startsWith('8') || BJ_PREFIXES_3.has(numeric.slice(0, 3))) return 'BJ'

  const p1 = numeric.slice(0, 1)
  if (p1 === '6' || p1 === '5' || p1 === '9') return 'SH' // 9XX 沪 B 股（920 已在上方拦截）
  if (p1 === '0' || p1 === '3') return 'SZ'
  // 深 B 股：仅回测宇宙面接受（见 SuffixPolicy）
  if (policy?.acceptSzBShare && numeric.startsWith('200')) return 'SZ'
  if (p1 === '1') {
    if (/^(12|15|16)/.test(numeric)) return 'SZ' // 深可转债 / 深 ETF·LOF
    return null // 11x 沪可转债（O-1）与其余 1xx 债/回购段 fail-close
  }
  return null // 无歧义段不路由（对齐后端 fail-close）
}
