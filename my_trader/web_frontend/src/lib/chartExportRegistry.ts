/**
 * P2-1 (2026-07-23): 回测图表导出注册表。
 *
 * EChartsWrapper 在 onChartReady 时登记实例；ExportDialog / useBacktestExport
 * 经本模块取主图 getDataURL，产出真实 PNG/SVG Blob（禁止再落入 XLSX）。
 */
import type { ECharts } from 'echarts'

export type ChartExportFormat = 'png' | 'svg'

export interface ChartExportEntry {
  id: string
  instance: ECharts
  fileName: string
  /** 越大越优先作为「单图表导出」主图；权益曲线默认 100 */
  priority: number
}

const registry = new Map<string, ChartExportEntry>()
type RegistryListener = () => void
const listeners = new Set<RegistryListener>()

function emitRegistryChange(): void {
  listeners.forEach((l) => {
    try {
      l()
    } catch {
      /* listener 异常不阻断导出 */
    }
  })
}

export function registerChart(
  id: string,
  instance: ECharts,
  fileName: string,
  priority = 0,
): void {
  registry.set(id, { id, instance, fileName, priority })
  emitRegistryChange()
}

export function unregisterChart(id: string): void {
  registry.delete(id)
  emitRegistryChange()
}

export function clearChartRegistry(): void {
  registry.clear()
  emitRegistryChange()
}

/** R-P2-6: 是否存在可导出的已挂载图表 */
export function hasRegisteredCharts(): boolean {
  return registry.size > 0
}

/** 订阅注册表变更（ExportDialog 用于禁用/启用 PNG/SVG） */
export function subscribeChartRegistry(listener: RegistryListener): () => void {
  listeners.add(listener)
  return () => {
    listeners.delete(listener)
  }
}

export function listRegisteredCharts(): ChartExportEntry[] {
  return Array.from(registry.values()).sort((a, b) => b.priority - a.priority)
}

/** dataURL → Blob（支持 base64 PNG 与 svg+xml） */
export function dataUrlToBlob(dataUrl: string): Blob {
  const comma = dataUrl.indexOf(',')
  if (comma < 0) {
    return new Blob([dataUrl], { type: 'application/octet-stream' })
  }
  const header = dataUrl.slice(0, comma)
  const data = dataUrl.slice(comma + 1)
  const mimeMatch = /data:([^;]+)/.exec(header)
  const mime = mimeMatch?.[1] ?? 'application/octet-stream'
  if (header.includes(';base64')) {
    const binary = atob(data)
    const arr = new Uint8Array(binary.length)
    for (let i = 0; i < binary.length; i++) arr[i] = binary.charCodeAt(i)
    return new Blob([arr], { type: mime })
  }
  return new Blob([decodeURIComponent(data)], { type: mime })
}

export function chartInstanceToBlob(
  instance: ECharts,
  format: ChartExportFormat,
): Blob {
  // F-P2-1: 当前仅注册 CanvasRenderer，SVG getDataURL 会产出伪矢量/失败；禁止伪造成功
  if (format === 'svg') {
    throw new Error('SVG 导出未启用：图表使用 CanvasRenderer，请使用 PNG')
  }
  const dataUrl = instance.getDataURL({
    type: format,
    pixelRatio: format === 'png' ? 2 : 1,
    backgroundColor: '#fff',
  })
  return dataUrlToBlob(dataUrl)
}

/**
 * 导出注册表中优先级最高的一张图。
 * @returns null 表示当前无可用图表实例（用户未打开结果图）
 */
export function exportPrimaryChart(
  format: ChartExportFormat,
  preferredId?: string,
): { blob: Blob; fileName: string } | null {
  const preferred = preferredId ? registry.get(preferredId) : undefined
  const entry = preferred ?? listRegisteredCharts()[0]
  if (!entry) return null
  try {
    const blob = chartInstanceToBlob(entry.instance, format)
    return { blob, fileName: `${entry.fileName}.${format}` }
  } catch {
    return null
  }
}
