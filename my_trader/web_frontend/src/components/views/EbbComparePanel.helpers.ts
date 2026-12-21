/**
 * EbbComparePanel 的值助手 —— 与组件文件分离以满足 `react-refresh/only-export-components`
 * （组件文件只导出组件；常量与纯函数放这里，测试同源引用）。
 *
 * 2026-09-16 前端 lint 清零（`frontend_eslint_max_warnings` ceiling=0）：
 * 规则建议的修法即「Use a new file to share constants or functions between components」。
 */
const WINNER_LABEL: Record<string, string> = {
  ebb: 'ebb 盘中动量池',
  high_pool: '三级池·高级池',
  tie: '打平',
  insufficient: '样本不足',
}

export function fmtPct(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return '--'
  const sign = v > 0 ? '+' : ''
  return `${sign}${v.toFixed(2)}%`
}

export function winnerLabel(key: string | undefined): string {
  if (!key) return '--'
  return WINNER_LABEL[key] ?? key
}
