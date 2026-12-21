import { useRowFlash } from './use-row-flash'

/**
 * Render-prop 包装 —— 给 ``.map()`` 里 inline 渲染的行用，避免把整个 row
 * 抽成独立组件就能拿到 ``useRowFlash`` 的 className（hook 必须在组件函数
 * 顶层调用）。
 */
export function RowFlash({
  changeKey,
  side,
  children,
}: {
  changeKey: number | string | null | undefined
  side: 'up' | 'down'
  children: (flashClass: string) => React.ReactNode
}) {
  const flash = useRowFlash(changeKey, side)
  // 用 fragment 让 children 直接接管 DOM 结构
  return <>{children(flash)}</>
}
