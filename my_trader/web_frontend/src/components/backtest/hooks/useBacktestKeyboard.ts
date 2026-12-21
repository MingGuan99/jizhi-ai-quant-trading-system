/**
 * Stage 3 (2026-07-21): 提取自 BacktestPage.tsx 的键盘快捷键 hook.
 *
 * 职责:
 *  - Ctrl+Enter / Cmd+Enter: 触发回测提交 (wizard 打开时点 [data-testid="config-wizard-submit"])
 *  - Escape: 优先级 1) 关闭 wizard  2) 退出对比模式  3) 退出批量模式
 *  - Ctrl+F / Cmd+F: 聚焦实验树搜索框 (非编辑区拦截)
 *  - Ctrl+R / Cmd+R: 刷新 (非编辑区拦截)
 *  - Ctrl+N / Cmd+N: 新建回测 (非编辑区拦截)
 *
 * ISS-003 修复 (2026-07-23): 速查面板与实现漂移 (虚标 5 项) — 补齐低成本项:
 *  - Ctrl+C: 复制当前任务 ID (有文本选中时让位原生复制; 回调返回 true 才 preventDefault)
 *  - Delete: 删除选中任务 (回调负责弹确认框, 可取消)
 *  - Alt+D: 循环切换密度模式
 * P2-6: Ctrl+Z / Ctrl+Y (及 Ctrl+Shift+Z) 草稿撤销重做 — 编辑区让位原生
 * 宣传键位表见 shared/shortcuts.ts (单一事实源), 每个宣传键位在本文件均有分支。
 *
 * 用 ref 持有 wizardOpen/compareMode/batchMode 最新值, 避免闭包陈旧;
 * refresh 引用变化时 effect 重绑 keydown listener.
 */
import { useEffect, useRef } from 'react'
import type { SelectionMode } from '@/stores/backtestUiStore'

export interface UseBacktestKeyboardOptions {
  wizardOpen: boolean
  setWizardOpen: React.Dispatch<React.SetStateAction<boolean>>
  compareMode: boolean
  setCompareMode: React.Dispatch<React.SetStateAction<boolean>>
  setCompareJobIds: React.Dispatch<React.SetStateAction<string[]>>
  /** E-P1-1: 实验树多选模式；Esc 退出 compare 视图或 selection 多选 */
  selectionMode: SelectionMode
  setSelectionMode: React.Dispatch<React.SetStateAction<SelectionMode>>
  setBatchSelected: React.Dispatch<React.SetStateAction<Set<string>>>
  refresh: () => void
  onNewBacktest?: () => void
  /** ISS-003: 复制当前任务 ID；返回 true 表示已复制（hook 据此 preventDefault），false/undefined 表示无任务可复制 */
  onCopyJobId?: () => boolean
  /** ISS-003: 删除选中任务（回调负责弹确认框，可取消） */
  onDeleteSelected?: () => void
  /** ISS-003: 循环切换密度模式 */
  onCycleDensity?: () => void
  /** P2-6: 撤销草稿；返回 true 表示已处理 */
  onUndoDraft?: () => boolean
  /** P2-6: 重做草稿；返回 true 表示已处理 */
  onRedoDraft?: () => boolean
  /** N-P3-6: 窄屏时 Ctrl+F 先打开侧栏 Sheet，再聚焦搜索框 */
  onOpenSidebar?: () => void
}

/**
 * 绑定全局 keydown 监听器, 实现 Ctrl+Enter / Esc / Ctrl+F / Ctrl+R 快捷键.
 *
 * 内部用 ref 持有 wizardOpen/compareMode/batchMode 最新值, keydown 回调内读 ref
 * 而非闭包变量, 避免每次状态变化都重绑 listener (仅 refresh 引用变化时重绑).
 */
export function useBacktestKeyboard({
  wizardOpen,
  setWizardOpen,
  compareMode,
  setCompareMode,
  setCompareJobIds,
  selectionMode,
  setSelectionMode,
  setBatchSelected,
  refresh,
  onNewBacktest,
  onCopyJobId,
  onDeleteSelected,
  onCycleDensity,
  onUndoDraft,
  onRedoDraft,
  onOpenSidebar,
}: UseBacktestKeyboardOptions): void {
  const wizardOpenRef = useRef(wizardOpen)
  const compareModeRef = useRef(compareMode)
  const selectionModeRef = useRef(selectionMode)
  useEffect(() => { wizardOpenRef.current = wizardOpen }, [wizardOpen])
  useEffect(() => { compareModeRef.current = compareMode }, [compareMode])
  useEffect(() => { selectionModeRef.current = selectionMode }, [selectionMode])

  useEffect(() => {
    function onKey(e: KeyboardEvent) {
      const target = e.target as HTMLElement
      const isEditable =
        target.tagName === 'INPUT' ||
        target.tagName === 'TEXTAREA' ||
        target.tagName === 'SELECT' ||
        target.isContentEditable

      const isCtrlOrCmd = e.ctrlKey || e.metaKey

      // P2-6: 草稿撤销/重做 — 编辑区让位原生 Ctrl+Z/Y
      if (isCtrlOrCmd && !isEditable) {
        const k = e.key.toLowerCase()
        if (k === 'z' && !e.shiftKey && onUndoDraft) {
          if (onUndoDraft()) {
            e.preventDefault()
          }
          return
        }
        if ((k === 'y' || (k === 'z' && e.shiftKey)) && onRedoDraft) {
          if (onRedoDraft()) {
            e.preventDefault()
          }
          return
        }
      }

      if (isCtrlOrCmd && e.key === 'Enter') {
        if (wizardOpenRef.current) {
          e.preventDefault()
          const submitBtn = document.querySelector<HTMLButtonElement>('[data-testid="config-wizard-submit"]')
          if (submitBtn) submitBtn.click()
        }
        return
      }

      if (e.key === 'Escape' && !isEditable) {
        if (wizardOpenRef.current) {
          e.preventDefault()
          setWizardOpen(false)
          return
        }
        if (compareModeRef.current) {
          e.preventDefault()
          // S-P2-7: 清 ids 即可派生清空对比结果
          setCompareMode(false)
          setCompareJobIds([])
          return
        }
        if (selectionModeRef.current !== 'none') {
          e.preventDefault()
          setSelectionMode('none')
          setBatchSelected(new Set())
          return
        }
        return
      }

      if (isCtrlOrCmd && e.key === 'f' && !isEditable) {
        const focusSearch = () => {
          const searchInput = document.querySelector<HTMLInputElement>('[data-testid="experiment-tree-search"]')
          searchInput?.focus()
          return !!searchInput
        }
        if (focusSearch()) {
          e.preventDefault()
          return
        }
        if (onOpenSidebar) {
          // N-P3-6: 窄屏 Sheet 未挂载时先打开侧栏，再聚焦
          e.preventDefault()
          onOpenSidebar()
          window.setTimeout(() => { focusSearch() }, 50)
          return
        }
        // I1-031: 搜索框不存在且无侧栏回调 —— 不 preventDefault，保留浏览器原生查找
        return
      }

      if (isCtrlOrCmd && e.key === 'r' && !isEditable) {
        e.preventDefault()
        refresh()
        return
      }

      if (isCtrlOrCmd && e.key === 'n' && !isEditable) {
        e.preventDefault()
        onNewBacktest?.()
        return
      }

      // ISS-003: Ctrl+C 复制任务 ID — 有文本选中时让位原生复制；
      // 仅当回调确认已复制（有当前任务）才 preventDefault。
      if (isCtrlOrCmd && e.key.toLowerCase() === 'c' && !isEditable && onCopyJobId) {
        const hasSelection = !!window.getSelection()?.toString()
        if (!hasSelection && onCopyJobId()) {
          e.preventDefault()
        }
        return
      }

      // ISS-003: Delete 删除选中任务（回调弹确认框，可取消）
      if (e.key === 'Delete' && !isEditable && onDeleteSelected) {
        e.preventDefault()
        onDeleteSelected()
        return
      }

      // ISS-003: Alt+D 循环切换密度（不与 Ctrl/Cmd 组合冲突）
      if (e.altKey && !isCtrlOrCmd && e.key.toLowerCase() === 'd' && !isEditable && onCycleDensity) {
        e.preventDefault()
        onCycleDensity()
        return
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [refresh, setWizardOpen, setCompareMode, setCompareJobIds, setSelectionMode, setBatchSelected, onNewBacktest, onCopyJobId, onDeleteSelected, onCycleDensity, onUndoDraft, onRedoDraft, onOpenSidebar])
}
