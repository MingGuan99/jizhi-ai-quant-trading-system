/**
 * C-P1-3: 寻优表单 / Grid·WF 提交的 strategy/symbol 解析。
 * 优先当前选中任务，回退 wizard draft（无选中或字段空时）。
 */
export function resolveOptIdentity(
  draft: { strategy_id: string; symbol: string },
  currentJob?: { strategy_id: string; symbol: string } | null,
): { strategy_id: string; symbol: string } {
  return {
    strategy_id: currentJob?.strategy_id || draft.strategy_id || '',
    symbol: currentJob?.symbol || draft.symbol || '',
  }
}
