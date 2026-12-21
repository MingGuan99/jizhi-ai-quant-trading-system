import { getIsTauri } from '@/lib/tauri'
import { WindowControls } from './WindowControls'
import { cn } from '@/lib/utils'

interface Props {
  /** 顶部条左侧文字（可选）。不给就只显示拖动区 + 三按钮 */
  title?: string
  /** 额外 className（叠加到外层 nav） */
  className?: string
}

/**
 * 自绘窗口控制条：仅在 Tauri 桌面壳里渲染（decorations: false 之后必备）。
 * 浏览器模式渲染为 null，避免占行。
 *
 * TopTabBar 内嵌了菜单 + 同一组 WindowControls，不要再叠这个；
 * 给登录页 / 全屏视图等"没 TopTabBar 的窗口"用。
 */
export function WindowChrome({ title, className }: Props) {
  if (!getIsTauri()) return null

  return (
    <nav
      className={cn(
        'flex h-[30px] shrink-0 select-none items-stretch border-b border-border/60 bg-card/95 backdrop-blur-md',
        className,
      )}
      data-tauri-drag-region
      aria-label="窗口标题栏"
    >
      {title && (
        <div className="flex items-center px-4" data-tauri-drag-region>
          <span className="text-[11px] font-bold tracking-wide text-primary whitespace-nowrap">{title}</span>
        </div>
      )}
      <div className="flex-1" data-tauri-drag-region />
      <WindowControls />
    </nav>
  )
}
