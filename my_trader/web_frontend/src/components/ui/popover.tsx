import { useCallback, useEffect, useId, useRef, useState, isValidElement, cloneElement } from 'react'
import { createPortal } from 'react-dom'
import { cn } from '@/lib/utils'
import { useFontZoom } from '@/contexts/font-zoom.hooks'

interface PopoverProps {
  trigger: React.ReactNode
  children: React.ReactNode
  align?: 'start' | 'center' | 'end'
  className?: string
  /** Controlled open state. 不传则内部 state. */
  open?: boolean
  /** Controlled open state setter. open 传入时必须配套提供. */
  onOpenChange?: (open: boolean) => void
}

export function Popover({ trigger, children, align = 'center', className, open: openProp, onOpenChange }: PopoverProps) {
  const [openInternal, setOpenInternal] = useState(false)
  const isControlled = openProp !== undefined
  const open = isControlled ? openProp : openInternal
  // 用 ref 持有最新 open,使 setOpen 引用稳定(不随 open 翻转而重建),
  // 下方 useEffect 把 setOpen 进 deps 才不会每 render 重订阅 document 事件.
  // ref 在 effect 中同步(render 中写 ref.current 会触发 react-hooks/refs 警告)
  const openRef = useRef(open)
  useEffect(() => {
    openRef.current = open
  }, [open])
  const setOpen = useCallback((next: boolean | ((v: boolean) => boolean)) => {
    const resolved = typeof next === 'function' ? next(openRef.current) : next
    if (!isControlled) setOpenInternal(resolved)
    onOpenChange?.(resolved)
  }, [isControlled, onOpenChange])
  const triggerRef = useRef<HTMLDivElement>(null)
  const portalRef = useRef<HTMLDivElement>(null)
  const [pos, setPos] = useState<{ top: number; left: number; width: number } | null>(null)
  const fontZoom = useFontZoom()
  const zoomStyle = fontZoom !== 1 ? { zoom: fontZoom } : undefined
  // R30-01：用 useId 生成稳定 + 全局唯一 id，避免多个 Popover 同时打开时 hx-popover-portal id 冲突
  const portalId = useId()
  const domId = `hx-popover-${portalId.replace(/:/g, '')}`

  useEffect(() => {
    if (!open) return
    const measure = () => {
      if (!triggerRef.current) return
      const rect = triggerRef.current.getBoundingClientRect()
      setPos((prev) => {
        if (prev && prev.top === rect.bottom && prev.left === rect.left && prev.width === rect.width) {
          return prev
        }
        return { top: rect.bottom, left: rect.left, width: rect.width }
      })
    }
    measure()
    // open 期间监听 scroll(capture 捕获所有滚动容器,scroll 不冒泡)与 resize,重算浮层位置
    window.addEventListener('scroll', measure, true)
    window.addEventListener('resize', measure)
    return () => {
      window.removeEventListener('scroll', measure, true)
      window.removeEventListener('resize', measure)
    }
  }, [open])

  useEffect(() => {
    if (!open) return
    function onClick(e: MouseEvent) {
      if (triggerRef.current && !triggerRef.current.contains(e.target as Node)) {
        // R30-01：用 ref 而非 getElementById，避免多个 Popover 共享同一 id 时 click-away 误判
        const popover = portalRef.current
        if (popover && !popover.contains(e.target as Node)) {
          setOpen(false)
        }
      }
    }
    function onKey(e: KeyboardEvent) {
      if (e.key === 'Escape') setOpen(false)
    }
    document.addEventListener('mousedown', onClick)
    document.addEventListener('keydown', onKey)
    return () => {
      document.removeEventListener('mousedown', onClick)
      document.removeEventListener('keydown', onKey)
    }
  }, [open, setOpen])

  // B4-001修复：当 trigger 是原生 button/a/input 时，clone 其行为避免嵌套交互元素；
  // 否则用 div[role=button] 包裹（兼容图标/纯文本 trigger）
  const nativeButtonTags = new Set(['button', 'a', 'input', 'select', 'textarea'])
  const triggerTag =
    isValidElement(trigger) && typeof trigger.type === 'string'
      ? (trigger.type as string).toLowerCase()
      : ''
  const isNativeInteractive = nativeButtonTags.has(triggerTag)

  const triggerProps = {
    ref: triggerRef,
    'aria-haspopup': 'dialog' as const,
    'aria-expanded': open,
    'aria-controls': open ? domId : undefined,
    onClick: () => setOpen((v: boolean) => !v),
    onKeyDown: (e: React.KeyboardEvent) => {
      if (e.key === 'Enter' || e.key === ' ') {
        e.preventDefault()
        setOpen((v: boolean) => !v)
      }
    },
  }

  return (
    <>
      {isNativeInteractive && isValidElement(trigger) ? (
        // triggerProps.ref 合并到原生 trigger：属 cloneElement 惯用写法，非 render 期读 ref.current
        // eslint-disable-next-line react-hooks/refs -- cloneElement 传入 ref callback/object
        cloneElement(trigger as React.ReactElement<Record<string, unknown>>, triggerProps)
      ) : (
        <div role="button" tabIndex={0} {...triggerProps}>
          {trigger}
        </div>
      )}
      {open && pos && createPortal(
        <div
          ref={portalRef}
          id={domId}
          className="z-[60]"
          style={{
            position: 'fixed',
            top: pos.top + 4,
            left: align === 'end' ? pos.left + pos.width : align === 'center' ? pos.left + pos.width / 2 : pos.left,
            ...zoomStyle,
          }}
        >
          <div
            className={cn(
              'min-w-[8rem] overflow-hidden rounded-md border bg-card p-2 text-foreground shadow-md',
              align === 'end' ? '-translate-x-full' : align === 'center' ? '-translate-x-1/2' : '',
              className,
            )}
          >
            {children}
          </div>
        </div>,
        document.body,
      )}
    </>
  )
}
