/**
 * ShortcutsOverlay 的非组件控制器 —— 把跨组件触发用的 ``let`` 单例与
 * ``toggle`` 工具从 .tsx 拆出，让组件文件只导出组件以满足
 * react-refresh/only-export-components。
 *
 * K2-096 (2026-08-16): 旧实现以模块级 setOverlayOpenFn 单例传递开关,
 * 多实例并存时后挂载覆盖先挂载、先卸载又清空后挂载的绑定 → toggle 失灵。
 * 改走 window CustomEvent 总线 ('hx:shortcuts-toggle'): 组件挂载时订阅、
 * 卸载时退订, 实例间互不覆盖; toggleShortcutsOverlay 导出签名不变 (App.tsx 引用)。
 *
 * bindOverlayOpenFn/setOverlayOpenFn 保留为兼容导出 (历史测试桩), 不再参与 toggle 链路。
 */

export const SHORTCUTS_TOGGLE_EVENT = 'hx:shortcuts-toggle'

export let setOverlayOpenFn: ((v: boolean | ((prev: boolean) => boolean)) => void) | null = null

export function bindOverlayOpenFn(
  fn: ((v: boolean | ((prev: boolean) => boolean)) => void) | null,
): void {
  setOverlayOpenFn = fn
}

export function toggleShortcutsOverlay() {
  window.dispatchEvent(new CustomEvent(SHORTCUTS_TOGGLE_EVENT))
}
