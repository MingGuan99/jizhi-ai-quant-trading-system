/**
 * 全局行密度上下文 Provider。
 *
 * 专业终端的标志性能力之一：让交易员一键在「紧凑 / 标准 / 宽松」之间切换
 * 数据表行高，用屏幕换信息量。
 *
 *   - compact   行内 padding py-0.5（一屏看 50+ 行）
 *   - normal    py-1（默认，一屏看 ~30 行）
 *   - relaxed   py-1.5（一屏看 ~20 行，老花眼友好）
 *
 * 使用方式：
 *   const { rowPaddingClass } = useRowDensity()
 *   <div className={cn('grid ...', rowPaddingClass)}>
 *
 * 持久化到 LS 'hx-row-density'，App.tsx 顶层挂 RowDensityProvider。
 *
 * Context / hook / 选项数组已迁出至 ``./row-density.hooks``，
 * 让 .tsx 只导出组件以满足 react-refresh/only-export-components。
 */
import {
  useCallback,
  useEffect,
  useMemo,
  useState,
  type ReactNode,
} from 'react'
import { devNoop } from '@/lib/utils'
import {
  RowDensityContext,
  ROW_DENSITY_LS_KEY,
  ROW_DENSITY_PADDING_CLASS,
  ROW_DENSITY_LABEL,
  ROW_DENSITY_ALL,
  readRowDensityFromLs,
  type RowDensity,
  type RowDensityCtx,
} from './row-density.hooks'

// type-only 重新导出，保持既有 `import { type RowDensity } from '@/contexts/row-density'` 兼容。
export type { RowDensity } from './row-density.hooks'

export function RowDensityProvider({ children }: { children: ReactNode }) {
  const [density, setDensityState] = useState<RowDensity>(readRowDensityFromLs)

  useEffect(() => {
    try { localStorage.setItem(ROW_DENSITY_LS_KEY, density) } catch { devNoop('rowDensity:save') }
  }, [density])

  // F-019 (2026-08-16): storage 事件跨窗口同步 —— 与 font-zoom Provider 对齐。
  // 旧实现行密度只在本窗口生效，多窗口间密度设置不对称。
  useEffect(() => {
    function onStorage(e: StorageEvent) {
      if (e.key !== ROW_DENSITY_LS_KEY) return
      const v = e.newValue
      if (v && (ROW_DENSITY_ALL as readonly string[]).includes(v)) {
        setDensityState(v as RowDensity)
      }
    }
    window.addEventListener('storage', onStorage)
    return () => window.removeEventListener('storage', onStorage)
  }, [])

  const setDensity = useCallback((d: RowDensity) => setDensityState(d), [])
  const cycle = useCallback(() => {
    setDensityState((d) => ROW_DENSITY_ALL[(ROW_DENSITY_ALL.indexOf(d) + 1) % ROW_DENSITY_ALL.length])
  }, [])

  const value = useMemo<RowDensityCtx>(
    () => ({
      density,
      setDensity,
      cycle,
      rowPaddingClass: ROW_DENSITY_PADDING_CLASS[density],
      headerPaddingClass: ROW_DENSITY_PADDING_CLASS[density],
      label: ROW_DENSITY_LABEL[density],
    }),
    [density, setDensity, cycle],
  )

  return <RowDensityContext.Provider value={value}>{children}</RowDensityContext.Provider>
}
