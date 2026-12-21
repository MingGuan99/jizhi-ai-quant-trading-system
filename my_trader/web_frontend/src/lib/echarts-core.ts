/**
 * ECharts 核心懒加载工具 —— 把按需 ``use()`` 与单例 promise 抽离 .tsx，
 * 让 ``echarts-loader.tsx`` 只导出组件以满足 react-refresh/only-export-components。
 */
import type { EChartsOption } from 'echarts'

let _echartsInstance: typeof import('echarts/core') | null = null
let _echartsPromise: Promise<typeof import('echarts/core')> | null = null

export async function loadECharts(): Promise<typeof import('echarts/core')> {
  if (_echartsInstance) return _echartsInstance
  if (!_echartsPromise) {
    _echartsPromise = (async () => {
      const [core, chartsMod, componentsMod, renderersMod] = await Promise.all([
        import('echarts/core'),
        import('echarts/charts'),
        import('echarts/components'),
        import('echarts/renderers'),
      ])
      core.use([
        chartsMod.LineChart,
        chartsMod.BarChart,
        chartsMod.HeatmapChart,
        chartsMod.ScatterChart,
        componentsMod.GridComponent,
        componentsMod.TooltipComponent,
        componentsMod.LegendComponent,
        componentsMod.TitleComponent,
        componentsMod.VisualMapComponent,
        componentsMod.MarkLineComponent,
        componentsMod.MarkAreaComponent,
        componentsMod.DataZoomComponent,
        renderersMod.CanvasRenderer,
      ])
      _echartsInstance = core
      return core
    })()
  }
  return _echartsPromise
}

export type { EChartsOption }
