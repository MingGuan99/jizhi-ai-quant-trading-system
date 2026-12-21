/**
 * 字号缩放 Context + 自定义 hook + clamp 函数。
 *
 * 从 ``font-zoom.tsx`` 拆出，让 .tsx 只保留 Provider 组件以满足
 * react-refresh/only-export-components。Provider 仍在 .tsx 中渲染 JSX。
 */
import { createContext, useContext } from 'react'

export const FONT_ZOOM_MIN = 0.5
export const FONT_ZOOM_MAX = 2.0
export const FONT_ZOOM_KEY = 'hx-font-zoom'

export interface FontZoomContextValue {
  fontZoom: number
  setFontZoom: (v: number) => void
}

export const FontZoomContext = createContext<FontZoomContextValue>({
  fontZoom: 1,
  setFontZoom: () => {},
})

export function useFontZoom(): number {
  return useContext(FontZoomContext).fontZoom
}

export function useFontZoomState() {
  const { fontZoom, setFontZoom } = useContext(FontZoomContext)
  return { fontZoom, setFontZoom }
}

export function clampFontZoom(v: number): number {
  if (!Number.isFinite(v)) return 1
  return Math.min(FONT_ZOOM_MAX, Math.max(FONT_ZOOM_MIN, v))
}
