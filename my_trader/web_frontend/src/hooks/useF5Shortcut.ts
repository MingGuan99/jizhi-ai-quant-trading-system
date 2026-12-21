import { useEffect, useRef } from 'react'
import { isEditableShortcutTarget } from '@/lib/keyboard'

/**
 * 注册 F5 快捷键（股票池看盘：K 线 ↔ 分时走势图，对齐同花顺 / 东方财富习惯）。
 *
 * F5 在浏览器与 Tauri WebView2 里默认是「刷新页面」。**必须显式 preventDefault**，
 * 否则一次按下去整页重载，池表筛选、看盘页、翻页顺序全部丢失 —— 这正是本 hook
 * 存在的原因，不要把它简化成裸 `addEventListener('F5')`。
 *
 * 触发条件：仅 F5、无 Ctrl/Alt/Shift/Meta、非长按重复、焦点不在输入框内、
 * 且事件尚未被其他处理器消费。组件卸载或 `enabled=false` 时自动解绑，
 * 因此表格与看盘页可以各挂一份而不会叠加触发。
 */
export function useF5Shortcut(handler: () => void, enabled = true): void {
  // 用 ref 转发最新回调：调用方不必为每次 render 新建的闭包付出重绑监听的代价，
  // 也不会拿到旧 state（handler 在 commit 后同步，按键必发生在渲染之后）。
  const handlerRef = useRef(handler)
  useEffect(() => {
    handlerRef.current = handler
  }, [handler])

  useEffect(() => {
    if (!enabled) return
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key !== 'F5' || event.repeat) return
      if (event.ctrlKey || event.altKey || event.metaKey || event.shiftKey) return
      if (event.defaultPrevented) return
      if (isEditableShortcutTarget(event.target)) return
      event.preventDefault()
      handlerRef.current()
    }
    window.addEventListener('keydown', onKeyDown)
    return () => { window.removeEventListener('keydown', onKeyDown) }
  }, [enabled])
}
