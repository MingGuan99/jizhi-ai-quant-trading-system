/**
 * 回测 UI 会话态（P1-1 / R-P2-1 / R-P2-2, 2026-07-23）
 *
 * 与 useBacktestDataStore 分工：
 *  - DataStore：jobs / results / WF / Grid / 日志（服务端事实）
 *  - UiStore：Tab / 密度 / 向导 / 侧栏 / 确认框 / 当前选中 jobId /
 *            compare·batch 会话态（纯 UI）
 *
 * currentJob 不在此存整对象，只存 currentJobId；由 Page 从 jobs Map 派生，
 * 避免 WS updateJobFromWs 后 Header 状态陈旧。
 *
 * batchSelected 存 string[]（便于 reset/序列化）；hook 层适配为 Set API。
 */
import { create, type StoreApi, type UseBoundStore } from 'zustand'

/** 与 `shared/storageKeys.LS_DENSITY_MODE` / 历史 useDensity 同值；store 内联避免反向依赖 UI 包 */
const LS_DENSITY_MODE = 'bt_density'

/** C-P2-1: Tab 类型下沉到 store，避免 store → UI 模块反向依赖
 *  DSH 迁移 (2026-08-17): 'ai' tab 已随 AIInsightPanel 删除, 移出联合类型 */
export type BTTab =
  | 'overview'
  | 'trades'
  | 'risk'
  | 'events'
  | 'opt'
  | 'correlation'
  | 'scheduled'
  | 'logs'

export type DensityMode = 'compact' | 'normal' | 'comfortable'
export type OptSubTab = 'grid' | 'walkforward'
/** P0-04 (2026-11-03): 'qlib' 过滤随 research_worker 泳道退役移除
 * （存量 engine='qlib' 历史行在 'all' 下仍可见，只读兼容） */
export type WfEngineFilter = 'all' | 'nt' | 'unknown'
/** E-P1-1: 实验树多选模式 — none 无多选；compare 对比选任务；batch 批量操作 */
export type SelectionMode = 'none' | 'compare' | 'batch'

export interface JobErrorState {
  jobId: string
  error: string
  /** B1：结构化错误码（可选） */
  errorCode?: string
  expanded: boolean
}

export interface BacktestUiState {
  activeTab: BTTab
  optSubTab: OptSubTab
  wfEngineFilter: WfEngineFilter
  wizardOpen: boolean
  sidebarOpen: boolean
  batchSummaryMode: boolean
  batchSubmittedJobIds: string[]
  cancelConfirmOpen: boolean
  pendingCancelJobId: string | null
  batchDeleteConfirmOpen: boolean
  pendingBatchDeleteJobIds: string[]
  /** R-P2-2: 批量取消确认框（与单任务取消/批量删除同层） */
  batchCancelConfirmOpen: boolean
  /** F-P1-1: 待批量取消的子集（禁止用全量 batchSelected，避免混合选择误伤已完成任务） */
  pendingBatchCancelJobIds: string[]
  densityMode: DensityMode
  currentJobId: string | null
  wfActive: string | null
  gridActive: string | null
  jobError: JobErrorState | null
  /** R-P2-1: 页内对比模式（Tauri 子窗路径会关闭） */
  compareMode: boolean
  compareJobIds: string[]
  /** E-P1-1: 实验树多选模式（compare/batch 互斥） */
  selectionMode: SelectionMode
  /** 派生镜像：selectionMode !== 'none'，兼容旧 batchMode 读取 */
  batchMode: boolean
  batchSelectedIds: string[]

  setActiveTab: (tab: BTTab) => void
  setOptSubTab: (tab: OptSubTab) => void
  setWfEngineFilter: (filter: WfEngineFilter) => void
  setWizardOpen: (open: boolean | ((prev: boolean) => boolean)) => void
  setSidebarOpen: (open: boolean) => void
  setBatchSummaryMode: (open: boolean) => void
  setBatchSubmittedJobIds: (ids: string[]) => void
  setCancelConfirmOpen: (open: boolean) => void
  setPendingCancelJobId: (id: string | null) => void
  setBatchDeleteConfirmOpen: (open: boolean) => void
  setPendingBatchDeleteJobIds: (ids: string[]) => void
  setBatchCancelConfirmOpen: (open: boolean) => void
  setPendingBatchCancelJobIds: (ids: string[]) => void
  setDensityMode: (mode: DensityMode | ((prev: DensityMode) => DensityMode)) => void
  cycleDensityMode: () => void
  setCurrentJobId: (id: string | null) => void
  setWfActive: (id: string | null) => void
  setGridActive: (id: string | null) => void
  setJobError: (
    err: JobErrorState | null | ((prev: JobErrorState | null) => JobErrorState | null),
  ) => void
  setCompareMode: (open: boolean | ((prev: boolean) => boolean)) => void
  setCompareJobIds: (ids: string[] | ((prev: string[]) => string[])) => void
  setSelectionMode: (m: SelectionMode | ((p: SelectionMode) => SelectionMode)) => void
  setBatchMode: (open: boolean | ((prev: boolean) => boolean)) => void
  setBatchSelectedIds: (ids: string[] | ((prev: string[]) => string[])) => void
  openOptSubTab: (sub: OptSubTab) => void
  reset: () => void
}

const INITIAL: Omit<
  BacktestUiState,
  | 'setActiveTab'
  | 'setOptSubTab'
  | 'setWfEngineFilter'
  | 'setWizardOpen'
  | 'setSidebarOpen'
  | 'setBatchSummaryMode'
  | 'setBatchSubmittedJobIds'
  | 'setCancelConfirmOpen'
  | 'setPendingCancelJobId'
  | 'setBatchDeleteConfirmOpen'
  | 'setPendingBatchDeleteJobIds'
  | 'setBatchCancelConfirmOpen'
  | 'setPendingBatchCancelJobIds'
  | 'setDensityMode'
  | 'cycleDensityMode'
  | 'setCurrentJobId'
  | 'setWfActive'
  | 'setGridActive'
  | 'setJobError'
  | 'setCompareMode'
  | 'setCompareJobIds'
  | 'setSelectionMode'
  | 'setBatchMode'
  | 'setBatchSelectedIds'
  | 'openOptSubTab'
  | 'reset'
> = {
  activeTab: 'overview',
  optSubTab: 'grid',
  wfEngineFilter: 'all',
  wizardOpen: false,
  sidebarOpen: false,
  batchSummaryMode: false,
  batchSubmittedJobIds: [],
  cancelConfirmOpen: false,
  pendingCancelJobId: null,
  batchDeleteConfirmOpen: false,
  pendingBatchDeleteJobIds: [],
  batchCancelConfirmOpen: false,
  pendingBatchCancelJobIds: [],
  densityMode: 'normal',
  currentJobId: null,
  wfActive: null,
  gridActive: null,
  jobError: null,
  compareMode: false,
  compareJobIds: [],
  selectionMode: 'none',
  batchMode: false,
  batchSelectedIds: [],
}

function applyUpdater<T>(prev: T, next: T | ((p: T) => T)): T {
  return typeof next === 'function' ? (next as (p: T) => T)(prev) : next
}

/** E-P1-8: 密度从 localStorage 水合（与历史 useDensity 的 bt_density 同 key） */
function readDensityMode(): DensityMode {
  try {
    if (typeof localStorage === 'undefined') return 'normal'
    const stored = localStorage.getItem(LS_DENSITY_MODE)
    if (stored === 'compact' || stored === 'normal' || stored === 'comfortable') return stored
  } catch { /* privacy mode */ }
  return 'normal'
}

function persistDensityMode(mode: DensityMode): void {
  try {
    if (typeof localStorage === 'undefined') return
    localStorage.setItem(LS_DENSITY_MODE, mode)
  } catch { /* privacy mode */ }
}

export const useBacktestUiStore: UseBoundStore<StoreApi<BacktestUiState>> =
  create<BacktestUiState>()((set, get) => ({
    ...INITIAL,
    densityMode: readDensityMode(),

    setActiveTab: (tab) => set({ activeTab: tab }),
    setOptSubTab: (tab) => set({ optSubTab: tab }),
    setWfEngineFilter: (filter) => set({ wfEngineFilter: filter }),
    setWizardOpen: (open) => set({ wizardOpen: applyUpdater(get().wizardOpen, open) }),
    setSidebarOpen: (open) => set({ sidebarOpen: open }),
    setBatchSummaryMode: (open) => set({ batchSummaryMode: open }),
    setBatchSubmittedJobIds: (ids) => set({ batchSubmittedJobIds: ids }),
    setCancelConfirmOpen: (open) => set({ cancelConfirmOpen: open }),
    setPendingCancelJobId: (id) => set({ pendingCancelJobId: id }),
    setBatchDeleteConfirmOpen: (open) => set({ batchDeleteConfirmOpen: open }),
    setPendingBatchDeleteJobIds: (ids) => set({ pendingBatchDeleteJobIds: ids }),
    setBatchCancelConfirmOpen: (open) => set({ batchCancelConfirmOpen: open }),
    setPendingBatchCancelJobIds: (ids) => set({ pendingBatchCancelJobIds: ids }),
    setDensityMode: (mode) => {
      const next = applyUpdater(get().densityMode, mode)
      persistDensityMode(next)
      set({ densityMode: next })
    },
    cycleDensityMode: () =>
      set((s) => {
        const next: DensityMode =
          s.densityMode === 'compact'
            ? 'normal'
            : s.densityMode === 'normal'
              ? 'comfortable'
              : 'compact'
        persistDensityMode(next)
        return { densityMode: next }
      }),
    setCurrentJobId: (id) => set({ currentJobId: id }),
    setWfActive: (id) => set({ wfActive: id }),
    setGridActive: (id) => set({ gridActive: id }),
    setJobError: (err) => set({ jobError: applyUpdater(get().jobError, err) }),
    setCompareMode: (open) => set({ compareMode: applyUpdater(get().compareMode, open) }),
    setCompareJobIds: (ids) => set({ compareJobIds: applyUpdater(get().compareJobIds, ids) }),
    setSelectionMode: (mode) => {
      const next = applyUpdater(get().selectionMode, mode)
      set({
        selectionMode: next,
        batchMode: next !== 'none',
        ...(next === 'none' ? { batchSelectedIds: [] } : {}),
      })
    },
    // E-P1-1: 兼容旧 API — true→batch，false→none 并清空选中
    setBatchMode: (open) => {
      const want = applyUpdater(get().batchMode, open)
      if (want) {
        set({ selectionMode: 'batch', batchMode: true })
      } else {
        set({ selectionMode: 'none', batchMode: false, batchSelectedIds: [] })
      }
    },
    setBatchSelectedIds: (ids) =>
      set({ batchSelectedIds: applyUpdater(get().batchSelectedIds, ids) }),
    openOptSubTab: (sub) => set({ activeTab: 'opt', optSubTab: sub }),
    // reset 保留密度（用户偏好）；会话态归零
    reset: () => set({ ...INITIAL, densityMode: get().densityMode }),
  }))
