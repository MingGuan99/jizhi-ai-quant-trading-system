import { useEffect, useState } from 'react'
import { getIsTauri, minimizeWindow, toggleMaximizeWindow, closeMainWindow, isWindowMaximized } from '@/lib/tauri'
import { cn } from '@/lib/utils'

/** 桌面标题栏控制按钮，登录页与主菜单共用同一状态和事件处理。 */
export function WindowControls({ className }: { className?: string }) {
  const [maximized, setMaximized] = useState(false)

  useEffect(() => {
    if (!getIsTauri()) return
    isWindowMaximized().then(setMaximized)
  }, [])

  if (!getIsTauri()) return null

  async function handleMinimize(e: React.MouseEvent) {
    e.stopPropagation()
    await minimizeWindow()
  }

  async function handleMaximize(e: React.MouseEvent) {
    e.stopPropagation()
    await toggleMaximizeWindow()
    setMaximized(await isWindowMaximized())
  }

  async function handleClose(e: React.MouseEvent) {
    e.stopPropagation()
    await closeMainWindow()
  }

  return (
    <div className={cn('flex shrink-0 items-stretch', className)} data-tauri-drag-region={false}>
      <button
        type="button"
        onClick={handleMinimize}
        title="最小化"
        aria-label="最小化窗口"
        className="flex h-full w-[46px] shrink-0 items-center justify-center transition-colors duration-75 cursor-pointer hover:bg-white/10 active:bg-white/20"
      >
        <svg width="10" height="1" viewBox="0 0 10 1" fill="none" aria-hidden="true"><rect width="10" height="1" fill="currentColor" /></svg>
      </button>
      <button
        type="button"
        onClick={handleMaximize}
        title={maximized ? '向下还原' : '最大化'}
        aria-label={maximized ? '向下还原窗口' : '最大化窗口'}
        className="flex h-full w-[46px] shrink-0 items-center justify-center transition-colors duration-75 cursor-pointer hover:bg-white/10 active:bg-white/20"
      >
        {maximized ? (
          <svg width="10" height="10" viewBox="0 0 10 10" fill="none" stroke="currentColor" strokeWidth="0.8" aria-hidden="true">
            <rect x="1.5" y="3.5" width="6" height="6" rx="0.5" />
            <path d="M4 3V2a.5.5 0 01.5-.5H8A.5.5 0 018.5 2v3.5a.5.5 0 01-.5.5h-1" />
          </svg>
        ) : (
          <svg width="10" height="10" viewBox="0 0 10 10" fill="none" stroke="currentColor" strokeWidth="0.8" aria-hidden="true">
            <rect x="0.5" y="0.5" width="9" height="9" rx="0.5" />
          </svg>
        )}
      </button>
      <button
        type="button"
        onClick={handleClose}
        title="关闭"
        aria-label="关闭窗口"
        className="flex h-full w-[46px] shrink-0 items-center justify-center transition-colors duration-75 cursor-pointer hover:bg-red-500/80 hover:text-white active:bg-red-600"
      >
        <svg width="10" height="10" viewBox="0 0 10 10" fill="none" stroke="currentColor" strokeWidth="1.2" aria-hidden="true">
          <path d="M1 1l8 8M9 1l-8 8" />
        </svg>
      </button>
    </div>
  )
}
