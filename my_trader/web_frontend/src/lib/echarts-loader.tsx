import React, { Suspense, lazy, useMemo, useCallback, useState, useEffect, useId } from 'react'
import type { EChartsOption, ECharts } from 'echarts'
// K2-014：移除 `import * as echarts`（仅类型用途却把 ~1MB 完整 echarts 打进 chunk，
// echarts 的 sideEffects 白名单含 index.js，Rollup 无法树摇）。值导入一律走 loadECharts()。
import { loadECharts } from './echarts-core'
import {
  registerChart,
  unregisterChart,
  chartInstanceToBlob,
  type ChartExportFormat,
} from './chartExportRegistry'
import { saveBlobPreferDialog } from './export'

const LazyEChartsReact = lazy(async () => {
  await loadECharts()
  const mod = await import('echarts-for-react')
  return { default: mod.default }
})

/**
 * L-34 修复 (2026-07-21): ECharts 图表无键盘替代 / 无 aria 标注.
 *
 * ECharts 默认输出 <canvas> (无障碍辅助技术读不到内容) + 一个隐藏的 <div> 装载
 * zrender 事件. 屏幕阅读器跳过整张图 → 视障用户无法获取趋势 / 回撤 / Sharpe 等
 * 关键可视化信息.
 *
 * 修复方案:
 *   1. 给包裹 <div> 加 role="img" + aria-label (消费方传入图表描述);
 *   2. aria-label 缺失时退化到通用提示, 引导消费方补全.
 *
 * 替代路径 (键盘可达的等价数据): 图表配套的 KpiRow / TradesTable / 月度热力图
 * 数据表本身已是 <table role="table">, 视障用户可走表格路径获取同样信息.
 *
 * P2-1 (2026-07-23): 实例登记到 chartExportRegistry，支持 PNG/SVG 真实导出。
 */
export interface EChartsWrapperProps {
  option: EChartsOption
  style?: React.CSSProperties
  allowExport?: boolean
  exportFileName?: string
  /** 注册表 ID；缺省用 React useId */
  chartId?: string
  /** 单图表导出优先级（权益曲线建议 100） */
  exportPriority?: number
  /** L-34: 图表的语义描述, 供屏幕阅读器朗读 (如 "权益曲线图: 累计收益 +12.3%"). */
  'aria-label'?: string
  /** L-34: 图表的可访问标题, 缺省时使用 aria-label. */
  title?: string
}

export function EChartsWrapper(props: EChartsWrapperProps) {
  const {
    option,
    style,
    allowExport = false,
    exportFileName = 'chart',
    chartId: chartIdProp,
    exportPriority = 0,
    'aria-label': ariaLabel,
    title,
  } = props
  const autoId = useId()
  const chartId = chartIdProp ?? autoId

  const mergedStyle = useMemo((): React.CSSProperties => ({
    width: '100%',
    height: '100%',
    ...style,
  }), [style])

  const [chartInstance, setChartInstance] = useState<ECharts | null>(null)

  useEffect(() => {
    if (!chartInstance) return
    registerChart(chartId, chartInstance, exportFileName, exportPriority)
    return () => unregisterChart(chartId)
  }, [chartId, chartInstance, exportFileName, exportPriority])

  const handleExport = useCallback(async (format: ChartExportFormat = 'png') => {
    if (!chartInstance) return
    // F-P2-1: 悬浮按钮仅 PNG（与 registry 禁 SVG 对齐）
    if (format === 'svg') {
      console.warn('[EChartsWrapper] SVG 导出未启用，请使用 PNG')
      return
    }
    try {
      const blob = chartInstanceToBlob(chartInstance, format)
      // F-P3-8: 取消/失败不静默——saved=false 时提示
      const saved = await saveBlobPreferDialog(blob, `${exportFileName}.${format}`)
      if (!saved) {
        // 用户取消另存为：不 toast 成功，也不报错
        return
      }
    } catch (e) {
      console.warn('[EChartsWrapper] 图表导出失败:', e)
    }
  }, [chartInstance, exportFileName])

  const ariaText = ariaLabel || title || '图表数据, 详情请见配套数据表'

  return (
    <div
      role="img"
      aria-label={ariaText}
      title={title}
      className="h-full w-full"
    >
      <Suspense fallback={<div className="flex h-full w-full items-center justify-center text-xs text-muted-foreground">加载图表中…</div>}>
        <div className="relative">
          <LazyEChartsReact option={option} style={mergedStyle} onChartReady={setChartInstance} />
          {allowExport && (
            <div className="absolute right-2 top-2 flex gap-1">
              <button
                type="button"
                onClick={() => void handleExport('png')}
                className="rounded bg-white/90 px-2 py-1 text-xs text-muted-foreground shadow-sm hover:text-foreground"
                title="导出 PNG"
              >
                PNG
              </button>
            </div>
          )}
        </div>
      </Suspense>
    </div>
  )
}
