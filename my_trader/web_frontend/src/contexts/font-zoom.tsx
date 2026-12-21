/**
 * 字号缩放 Provider。
 *
 * Context / hook / clamp / 边界常量已迁出至 ``./font-zoom.hooks``，
 * 让 .tsx 只导出组件以满足 react-refresh/only-export-components。
 * Provider 仍在 .tsx 中，因为它要渲染 JSX。
 */
import { useState, useEffect, useCallback, useMemo } from 'react'
import { safeSetLs } from '@/lib/safeLs'
import {
  FontZoomContext,
  FONT_ZOOM_KEY,
  clampFontZoom,
} from './font-zoom.hooks'

// type-only 重新导出，保持既有 `import { type FontZoomContextValue } from '@/contexts/font-zoom.hooks'` 兼容。
export type { FontZoomContextValue } from './font-zoom.hooks'

export function FontZoomProvider({ children }: { children: React.ReactNode }) {
  const [fontZoom, setFontZoomState] = useState(() => {
    if (typeof window === 'undefined') return 1
    let saved: string | null = null
    try { saved = localStorage.getItem(FONT_ZOOM_KEY) } catch { /* 隐私模式 */ }
    return saved ? clampFontZoom(parseFloat(saved)) : 1
  })

  useEffect(() => {
    document.documentElement.style.setProperty('--font-zoom', String(fontZoom))
  }, [fontZoom])

  useEffect(() => {
    function onStorage(e: StorageEvent) {
      if (e.key !== FONT_ZOOM_KEY) return
      const raw = e.newValue ? parseFloat(e.newValue) : NaN
      if (!isFinite(raw)) return
      setFontZoomState(clampFontZoom(raw))
    }
    window.addEventListener('storage', onStorage)
    return () => window.removeEventListener('storage', onStorage)
  }, [setFontZoomState])

  const setFontZoom = useCallback((v: number) => {
    const clamped = clampFontZoom(v)
    if (typeof window !== 'undefined') {
      safeSetLs(FONT_ZOOM_KEY, String(clamped))
    }
    setFontZoomState(clamped)
  }, [setFontZoomState])

  const value = useMemo(() => ({ fontZoom, setFontZoom }), [fontZoom, setFontZoom])
  return (
    <FontZoomContext.Provider value={value}>
      {children}
    </FontZoomContext.Provider>
  )
}
