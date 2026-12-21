/** 弹窗 Tab 循环共用选择器；保持各入口既有的可聚焦元素口径。 */
export const FOCUSABLE_SELECTOR =
  'button, [href], input, select, textarea, [tabindex]:not([tabindex="-1"])'

/** 仅处理首尾焦点循环；开关、Escape、监听阶段与焦点恢复由调用方持有。 */
export function trapTabFocus(container: HTMLElement | null, event: KeyboardEvent): void {
  if (!container) return
  const focusable = container.querySelectorAll<HTMLElement>(FOCUSABLE_SELECTOR)
  if (focusable.length === 0) return
  const first = focusable[0]
  const last = focusable[focusable.length - 1]
  if (event.shiftKey && document.activeElement === first) {
    event.preventDefault()
    last.focus()
  } else if (!event.shiftKey && document.activeElement === last) {
    event.preventDefault()
    first.focus()
  }
}
