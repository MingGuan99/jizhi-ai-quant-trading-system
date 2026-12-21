/**
 * NtSimAccountsPanel 的值助手 —— 与组件文件分离以满足 `react-refresh/only-export-components`
 * （组件文件只导出组件；常量与纯函数放这里，测试同源引用）。
 */
export const SIDE_LABEL: Record<string, string> = { BUY: '买入', SELL: '卖出' }

export function sideLabel(side: string | undefined): string {
  if (!side) return '—'
  return SIDE_LABEL[side.toUpperCase()] ?? side
}

export const STATUS_LABEL: Record<string, string> = {
  running: '运行中',
  stopped: '已停',
  idle: '未拉起',
}

export function statusLabel(status: string | undefined): string {
  if (!status) return '—'
  return STATUS_LABEL[status] ?? status
}

export function pnlClass(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v) || v === 0) return ''
  return v > 0 ? 'text-up' : 'text-down'
}
