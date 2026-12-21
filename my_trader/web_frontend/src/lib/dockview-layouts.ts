/**
 * Dockview 布局持久化 key + 重置工具
 *
 * 集中所有 dockview 相关的 localStorage key，避免散落在多个文件里。
 * SettingsPanel 通过 resetAllDockviewLayouts 一键还原所有 dockview 布局。
 */

import { safeRemoveLs } from './safeLs'

export const TRADER_LAYOUT_KEY = 'hx-dockview-trader-v1'
export const WORKSPACE_LAYOUT_KEY = 'hx-workspace-layout-v2'
export const WORKSPACE_PRESET_KEY = 'hx-workspace-preset'

export function resetTraderLayout(): void {
  safeRemoveLs(TRADER_LAYOUT_KEY)
}

export function resetWorkspaceLayout(): void {
  safeRemoveLs(WORKSPACE_LAYOUT_KEY)
  safeRemoveLs(WORKSPACE_PRESET_KEY)
}

/** 一键清除所有 dockview 布局（交易终端 + 工作区）。调用方负责重载。 */
export function resetAllDockviewLayouts(): void {
  resetTraderLayout()
  resetWorkspaceLayout()
}
