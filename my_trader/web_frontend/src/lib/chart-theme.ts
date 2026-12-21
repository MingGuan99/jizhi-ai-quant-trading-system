import type { DeepPartial, Styles } from 'klinecharts'

const UP = '#ef4444'
const DOWN = '#22c55e'
const NO_CHANGE = '#7e8795'
const TEXT = '#e5e7eb'
const BORDER = '#374151'
const GRID = '#2d3748'
const ACCENT = '#fbbf24'

// KLineChart v10 深色主题。setStyles 接受 DeepPartial<Styles> 增量合并。
// 背景色由容器 CSS（bg-depth-bg / #0b0f14）提供——klinecharts 自身画布透明。
export const DARK_CHART_STYLES: DeepPartial<Styles> = {
  grid: {
    show: true,
    horizontal: { show: true, size: 1, color: GRID, style: 'dashed', dashedValue: [2, 2] },
    vertical: { show: true, size: 1, color: GRID, style: 'dashed', dashedValue: [2, 2] },
  },
  candle: {
    bar: {
      upColor: UP,
      downColor: DOWN,
      noChangeColor: NO_CHANGE,
      upBorderColor: UP,
      downBorderColor: DOWN,
      noChangeBorderColor: NO_CHANGE,
      upWickColor: UP,
      downWickColor: DOWN,
      noChangeWickColor: NO_CHANGE,
    },
    tooltip: {
      legend: { color: TEXT, size: 11 },
      title: { color: TEXT, size: 11 },
    },
    priceMark: {
      last: { text: { color: '#fff', size: 10 } },
    },
  },
  indicator: {
    tooltip: {
      legend: { color: TEXT, size: 10 },
      title: { color: TEXT, size: 10, showName: true, showParams: true },
    },
  },
  xAxis: {
    axisLine: { show: true, color: BORDER, size: 1 },
    tickLine: { show: true, color: BORDER, size: 1, length: 3 },
    tickText: { show: true, color: TEXT, size: 10, family: 'inherit', weight: 'normal', marginStart: 4, marginEnd: 4 },
  },
  yAxis: {
    axisLine: { show: true, color: BORDER, size: 1 },
    tickLine: { show: true, color: BORDER, size: 1, length: 3 },
    tickText: { show: true, color: TEXT, size: 10, family: 'inherit', weight: 'normal', marginStart: 4, marginEnd: 4 },
  },
  crosshair: {
    show: true,
    horizontal: {
      show: true,
      line: { show: true, size: 1, color: ACCENT, style: 'dashed', dashedValue: [4, 2] },
      text: { color: '#fff', backgroundColor: ACCENT, size: 10, borderColor: ACCENT, borderRadius: 2 },
    },
    vertical: {
      show: true,
      line: { show: true, size: 1, color: ACCENT, style: 'dashed', dashedValue: [4, 2] },
      text: { color: '#fff', backgroundColor: ACCENT, size: 10, borderColor: ACCENT, borderRadius: 2 },
    },
  },
  separator: {
    size: 1,
    color: BORDER,
    fill: true,
    activeBackgroundColor: 'rgba(245, 166, 35, 0.15)',
  },
}

export const CHART_COLORS = {
  up: UP,
  down: DOWN,
  noChange: NO_CHANGE,
  text: TEXT,
  border: BORDER,
  grid: GRID,
  accent: ACCENT,
  /** 非涨跌语义系列色（直方图 / 滚动指标 / IS 段等） */
  info: '#3b82f6',
  /** Walk-forward OOS 段等次级系列色 */
  oos: '#f59e0b',
  ma: ['#f5a623', '#7b68ee', '#22c55e', '#ef4444', '#06b6d4', '#f97316'] as const,
  /** 多序列对比调色板（权益叠加等） */
  series: ['#10b981', '#ef4444', '#3b82f6', '#f59e0b', '#8b5cf6', '#ec4899'] as const,
  buy: '#10b97a',
  sell: '#e24c4b',
  /** I1-098 (2026-08-17): 相关性矩阵蓝-白-红发散色带 —— ECharts canvas 不解析
   * CSS var()，旧组件直接传 var(--color-*) 字符串导致色带整体失效 */
  corrNeg: '#2563eb',
  corrZero: '#d1d5db',
  corrPos: '#dc2626',
} as const

/**
 * F5 返工 (2026-07-18): hex token → rgba 半透明变体。
 * 面积渐变等需要 alpha 的场景必须经本函数从 CHART_COLORS 派生，
 * 禁止另写硬编码 rgba（旧 EquityDrawdownChart 用 rgba(34,197,94,…) 绿色渐变
 * 配 CHART_COLORS.up 红色线，色相冲突且违反中式红涨绿跌约定）。
 */
export function withAlpha(hex: string, alpha: number): string {
  const r = parseInt(hex.slice(1, 3), 16)
  const g = parseInt(hex.slice(3, 5), 16)
  const b = parseInt(hex.slice(5, 7), 16)
  return `rgba(${r},${g},${b},${alpha})`
}
