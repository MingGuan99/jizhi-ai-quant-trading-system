// L-35 (2026-07-21): 仪表盘折叠面板.
//
// DashboardView 含 12+ 面板, 横向平铺后用户在单个面板上滚动定位困难.
// 提供原生 <details>/<summary> 折叠容器: 无外部依赖 (Radix collapsible 未引入),
// 自带键盘可达性 (Enter/Space 展开), 默认记忆展开状态到 localStorage.
//
// 设计取舍: 用 <details> 而非受控 useState + Radix, 因 native 元素:
//   1. 默认无障碍 (role/aria-expanded 由浏览器托管)
//   2. SSR 友好 (服务端即可看到展开状态)
//   3. 切换不触发 React rerender, 性能更佳
//
// @see https://developer.mozilla.org/en-US/docs/Web/HTML/Element/details
import { useEffect, useRef } from 'react'
import { ChevronDown } from 'lucide-react'
import { cn } from '@/lib/utils'

interface CollapsibleSectionProps {
  title: string
  /** localStorage 持久化键; 缺省则不持久化 (仅在内存中记忆展开状态) */
  storageKey?: string
  /** 初始展开状态; 当 storageKey 命中时以 storage 为准 */
  defaultOpen?: boolean
  children: React.ReactNode
  /** 右上角附加内容 (如指标摘要 / 操作按钮) */
  aside?: React.ReactNode
  className?: string
  /** data-testid 透传 */
  testId?: string
  /** bare 模式: 不渲染外层 border / 内层 padding, 仅作为折叠容器.
   *  用于包裹已自带 Card 边框的子组件, 避免双重边框嵌套. */
  bare?: boolean
}

export function CollapsibleSection({
  title,
  storageKey,
  defaultOpen = true,
  children,
  aside,
  className,
  testId,
  bare = false,
}: CollapsibleSectionProps) {
  const ref = useRef<HTMLDetailsElement>(null)

  // 初始化: 若 storageKey 提供且 localStorage 命中, 覆盖 defaultOpen
  useEffect(() => {
    if (!storageKey || !ref.current) return
    try {
      const stored = localStorage.getItem(storageKey)
      if (stored !== null) {
        ref.current.open = stored === '1'
      } else {
        ref.current.open = defaultOpen
      }
    } catch {
      // localStorage 不可用 (隐私模式 / SSR) 时退回 defaultOpen
      ref.current.open = defaultOpen
    }
  }, [storageKey, defaultOpen])

  const handleToggle = () => {
    if (!storageKey) return
    try {
      localStorage.setItem(storageKey, ref.current?.open ? '1' : '0')
    } catch {
      // 容量超限 / 隐身模式: 静默失败
    }
  }

  return (
    <details
      ref={ref}
      open={defaultOpen}
      onToggle={handleToggle}
      data-testid={testId}
      className={cn(
        'group',
        !bare && 'rounded-lg border bg-card',
        className,
      )}
    >
      <summary
        className={cn(
          'flex cursor-pointer list-none items-center justify-between gap-2 text-xs font-semibold select-none hover:bg-accent/50',
          !bare && 'border-b px-3 py-2',
          bare && 'px-1 py-1',
        )}
      >
        <span className="flex items-center gap-1.5">
          <ChevronDown
            className="h-3 w-3 shrink-0 text-muted-foreground transition-transform group-open:rotate-180"
            aria-hidden="true"
          />
          {title}
        </span>
        {aside && <span className="flex items-center gap-2" onClick={(e) => e.stopPropagation()}>{aside}</span>}
      </summary>
      <div className={bare ? '' : 'p-3'}>{children}</div>
    </details>
  )
}
