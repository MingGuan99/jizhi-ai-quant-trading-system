import { Toaster as SonnerToaster } from 'sonner'
import { useTheme } from '@/hooks/useTheme'
import { useFontZoom } from '@/contexts/font-zoom.hooks'

export function Toaster() {
  const { theme } = useTheme()
  const fontZoom = useFontZoom()
  return (
    <SonnerToaster
      theme={theme === 'light' ? 'light' : 'dark'}
      position="top-right"
      richColors
      closeButton
      toastOptions={{
        className: 'border-border bg-popover text-popover-foreground',
        style: fontZoom !== 1 ? { zoom: fontZoom } : undefined,
      }}
    />
  )
}
