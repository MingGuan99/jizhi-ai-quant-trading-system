/**
 * P2-4 (2026-07-23): ECharts 回调参数窄化，避免生产代码 `any`。
 * formatter 入参用 unknown（与 eCharts TopLevelFormatterParams 逆变兼容），
 * 经 asTooltipParams 收窄后再读字段。
 */
import type { SeriesOption } from 'echarts'

/** axis / item tooltip 单点参数（运行时结构子集） */
export interface EChartsTooltipParam {
  seriesName?: string
  name?: string
  marker?: string
  axisValue?: string | number
  dataIndex?: number
  value?: unknown
  data?: unknown
}

export type EChartsSeriesList = SeriesOption[]

/** scatter / custom 回调中的 params */
export interface EChartsCallbackDataParam {
  data?: unknown
  value?: unknown
  dataIndex?: number
}

export function asTooltipParams(params: unknown): EChartsTooltipParam[] {
  if (Array.isArray(params)) return params as EChartsTooltipParam[]
  if (params && typeof params === 'object') return [params as EChartsTooltipParam]
  return []
}

/** 从 series 点 value 取数值（兼容裸 number 与 [x, y]） */
export function seriesNumericValue(value: unknown, yIndex = 1): number | null {
  const raw = Array.isArray(value) ? value[yIndex] : value
  const num = typeof raw === 'number' ? raw : Number(raw)
  return Number.isFinite(num) ? num : null
}
