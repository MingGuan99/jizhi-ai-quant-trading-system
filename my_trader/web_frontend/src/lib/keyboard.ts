/**
 * 键盘快捷键的焦点守卫。
 *
 * 池表 ↑↓/Enter、看盘页 PageUp/PageDown、F5 分时切换都必须在用户打字时让路：
 * 焦点在 input / textarea / select / contenteditable 内时不拦截按键，
 * 否则搜索框与表单会被快捷键吃掉输入。
 *
 * 此前 `usePoolTableKeyboard`、`PoolQuoteView` 各写一份同样的判定，新增 F5 前
 * 统一收编到本文件，避免第三份副本继续漂移。
 */
export function isEditableShortcutTarget(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false
  const tag = target.tagName
  if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return true
  return target.isContentEditable
}
