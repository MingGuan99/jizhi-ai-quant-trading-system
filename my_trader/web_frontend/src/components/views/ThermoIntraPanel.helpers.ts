/**
 * ThermoIntraPanel 的值助手 —— 与组件文件分离以满足 `react-refresh/only-export-components`
 * （组件文件只导出组件；常量与纯函数放这里，测试同源引用）。
 */
export function fmtScore(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return 'n/a'
  const sign = v > 0 ? '+' : ''
  return `${sign}${v.toFixed(1)}`
}
