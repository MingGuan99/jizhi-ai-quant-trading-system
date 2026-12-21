/**
 * ISS-003 修复 (2026-07-23): 键盘快捷键速查表 — 单一事实源。
 *
 * 修复前速查面板 (BacktestPage) 与实现 (useBacktestKeyboard) 各自维护条目,
 * 迭代中漂移: 面板虚标 5 项未实现快捷键 (Ctrl+C/Delete/Ctrl+Z/Ctrl+Y/Alt+D),
 * Ctrl+N 已实现却未列出。
 *
 * 本常量收敛双方口径: 面板仅渲染本表。
 * - 全局项 → useBacktestKeyboard 真实 keydown 分支
 * - 列表导航项 → ExperimentTree role=tree 的 onKeyDown（P2-2）
 * 由对应 vitest 锁定, 防再次漂移。
 *
 * P2-6: Ctrl+Z/Y 草稿撤销/重做已接入 useBacktestDrafts + useBacktestKeyboard
 * （编辑区 INPUT/TEXTAREA 让位原生撤销）。
 */

export interface ShortcutDef {
  /** 语义 ID（测试对照用） */
  id:
    | 'submit'
    | 'new-backtest'
    | 'escape'
    | 'focus-search'
    | 'refresh'
    | 'copy-job-id'
    | 'delete-selected'
    | 'cycle-density'
    | 'undo-draft'
    | 'redo-draft'
    | 'list-nav-up-down'
    | 'list-nav-space'
  /** 展示键位（面板 kbd 文本） */
  keys: string
  /** 功能描述（面板文本） */
  desc: string
  /** 实现位置：global=useBacktestKeyboard；tree=ExperimentTree */
  scope?: 'global' | 'tree'
}

/** 速查面板条目：每项均有真实实现（见 scope） */
export const SHORTCUTS: readonly ShortcutDef[] = [
  { id: 'submit', keys: 'Ctrl+Enter', desc: '提交回测 (向导打开时)', scope: 'global' },
  { id: 'new-backtest', keys: 'Ctrl+N', desc: '新建回测', scope: 'global' },
  { id: 'escape', keys: 'Esc', desc: '关闭弹窗 / 退出对比 / 退出批量', scope: 'global' },
  { id: 'focus-search', keys: 'Ctrl+F', desc: '聚焦实验搜索', scope: 'global' },
  { id: 'refresh', keys: 'Ctrl+R', desc: '刷新页面', scope: 'global' },
  { id: 'copy-job-id', keys: 'Ctrl+C', desc: '复制任务 ID (无文本选中时)', scope: 'global' },
  { id: 'delete-selected', keys: 'Delete', desc: '取消运行中 / 删除已完成任务 (需确认)', scope: 'global' },
  { id: 'cycle-density', keys: 'Alt+D', desc: '切换密度模式', scope: 'global' },
  { id: 'undo-draft', keys: 'Ctrl+Z', desc: '撤销草稿变更 (非编辑区)', scope: 'global' },
  { id: 'redo-draft', keys: 'Ctrl+Y', desc: '重做草稿变更 (非编辑区; 亦支持 Ctrl+Shift+Z)', scope: 'global' },
  // P2-2 (2026-07-23): 列表键盘导航 — ExperimentTree 实现，禁止虚标
  { id: 'list-nav-up-down', keys: '↑ / ↓', desc: '任务列表上下移动焦点 (实验树内)', scope: 'tree' },
  { id: 'list-nav-space', keys: 'Space', desc: '选中任务；对比模式切换勾选 (实验树内)', scope: 'tree' },
]
