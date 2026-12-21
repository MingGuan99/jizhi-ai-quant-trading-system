/**
 * 行密度 Context + 自定义 hook + 选项数组。
 *
 * 从 ``row-density.tsx`` 拆出，让 .tsx 只保留 Provider 组件以满足
 * react-refresh/only-export-components。Provider 仍在 .tsx 中渲染 JSX。
 */
import { createContext, useContext } from 'react'
import { devNoop } from '@/lib/utils'

export type RowDensity = 'compact' | 'normal' | 'relaxed'

export const ROW_DENSITY_LS_KEY = 'hx-row-density'

export const ROW_DENSITY_PADDING_CLASS: Record<RowDensity, string> = {
  compact: 'py-0.5',
  normal: 'py-1',
  relaxed: 'py-1.5',
}

export const ROW_DENSITY_LABEL: Record<RowDensity, string> = {
  compact: '紧凑',
  normal: '标准',
  relaxed: '宽松',
}

export const ROW_DENSITY_ALL: readonly RowDensity[] = ['compact', 'normal', 'relaxed']

export function readRowDensityFromLs(): RowDensity {
  try {
    const v = localStorage.getItem(ROW_DENSITY_LS_KEY)
    if (v && (ROW_DENSITY_ALL as readonly string[]).includes(v)) return v as RowDensity
  } catch { devNoop('rowDensity:readLs') }
  return 'normal'
}

export interface RowDensityCtx {
  density: RowDensity
  setDensity: (d: RowDensity) => void
  cycle: () => void
  rowPaddingClass: string
  headerPaddingClass: string
  label: string
}

export const RowDensityContext = createContext<RowDensityCtx | null>(null)

export function useRowDensity(): RowDensityCtx {
  const ctx = useContext(RowDensityContext)
  if (!ctx) {
    // 未挂 Provider 时给一个安全的退化值（让组件能在测试 / 子窗口里独立渲染）
    return {
      density: 'normal',
      setDensity: () => { /* noop */ },
      cycle: () => { /* noop */ },
      rowPaddingClass: ROW_DENSITY_PADDING_CLASS.normal,
      headerPaddingClass: ROW_DENSITY_PADDING_CLASS.normal,
      label: ROW_DENSITY_LABEL.normal,
    }
  }
  return ctx
}

export const ROW_DENSITY_OPTIONS: ReadonlyArray<{ value: RowDensity; label: string }> = ROW_DENSITY_ALL.map((d) => ({
  value: d,
  label: ROW_DENSITY_LABEL[d],
}))
