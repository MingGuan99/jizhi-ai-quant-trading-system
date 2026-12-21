/**
 * PR-4 修复 1 (2026-08-04): tick 策略 data_type 自动联动。
 *
 * 缺陷: localStorage 草稿残留 data_type='bar' 时, 用户选择
 * recommended_data_type='tick' 的策略 (如 tick_momentum), 提交体仍带
 * data_type='bar' —— 后端装 bar 数据但策略只订阅 QuoteTick → 0 成交假成功。
 *
 * 本模块为纯函数: 在策略切换的瞬间按所选策略的 recommended_data_type
 * 一次性联动草稿的 data_type / data_period, 之后用户仍可手动改回。
 */
import type { BacktestDraft, BacktestDataType } from '../shared/types'

export interface StrategyDataTypeHint {
  strategy_id: string
  recommended_data_type?: string
}

/**
 * 按策略切换前后的选中集合, 计算 data_type / data_period 的联动结果。
 *
 * 规则:
 *   1. 切换后所选策略中存在非 bar 推荐 (如 tick) → data_type 联动为该值,
 *      且清空 data_period (tick 数据无周期概念);
 *   2. 切换前曾选有非 bar 推荐策略、切换后不再有, 且当前 data_type 非 bar
 *      (即自动联动产物) → 恢复为 'bar';
 *   3. 其余情况原样返回 draft, 不做任何改动。
 *
 * 只在切换瞬间联动一次: 若 data_type 已等于推荐值则不产生新对象,
 * 用户事后手动改回不会被再次覆盖。
 */
export function applyStrategyDataTypeLinkage(
  prevIds: string[],
  nextIds: string[],
  strategies: StrategyDataTypeHint[],
  draft: BacktestDraft,
): BacktestDraft {
  const recOf = (id: string): string | undefined =>
    strategies.find((s) => s.strategy_id === id)?.recommended_data_type

  const nextNonBar = nextIds
    .map(recOf)
    .find((r) => !!r && r !== 'bar')

  if (nextNonBar) {
    if (draft.data_type === nextNonBar) return draft
    // tick / orderbook_deltas 无周期概念, data_period 一并清除
    return { ...draft, data_type: nextNonBar as BacktestDataType, data_period: undefined }
  }

  const hadNonBar = prevIds.some((id) => {
    const r = recOf(id)
    return !!r && r !== 'bar'
  })
  if (hadNonBar && draft.data_type && draft.data_type !== 'bar') {
    // 从 tick 策略切回纯 bar 策略: 恢复 bar (tick 是自动联动产物时最符合直觉)
    return { ...draft, data_type: 'bar' }
  }

  return draft
}
