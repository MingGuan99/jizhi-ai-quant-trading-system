// N-P2-1: BacktestPage 装配逻辑下沉至此 hook，Page 仅保留 JSX 壳。
import { useEffect, useCallback, useRef, useMemo, useState, type CSSProperties } from 'react'
import { toast } from 'sonner'
import { writeClipboardText } from '@/lib/clipboard'
import { useBacktestDataStore } from '@/stores/backtestDataStore'
import { useBacktestUiStore } from '@/stores/backtestUiStore'
import { useAppStore } from '@/stores/app'
import type { BacktestSidebarProps } from '../BacktestSidebar'
import type { BacktestToolbarProps } from '../BacktestToolbar'
import type { BacktestTabBarProps } from '../BacktestTabBar'
import type { BacktestTabContentProps } from '../BacktestTabContent'
import { WIZARD_CONFIRM_STEP, type ConfigWizardProps } from '../config-wizard/ConfigWizard'
import type { ComparisonViewProps } from '../comparison/ComparisonView'
import type { BatchSummaryViewProps } from '../batch/BatchSummaryView'
import type { ExportDialogProps } from '../report/ExportDialog'
import { buildDraftFromJob } from '../shared/cloneJobToDraft'
import { resolveOptIdentity } from '../shared/resolveOptIdentity'
import { useBacktestDrafts } from './useBacktestDrafts'
import { useBacktestResult } from './useBacktestResult'
import { useBacktestSubmissions } from './useBacktestSubmissions'
import { useBacktestExport } from './useBacktestExport'
import { useBacktestCompare } from './useBacktestCompare'
import { useBacktestKeyboard } from './useBacktestKeyboard'
import { useBacktestJobLists } from './useBacktestJobLists'
import { useBacktestAdminActions } from './useBacktestAdminActions'
import { useBacktestBatchOps } from './useBacktestBatchOps'
import type { BacktestJob, WfJob, GridJob } from '../shared/types'
import {
  applyPrefillToDraft,
  consumePoolBacktestPrefill,
  prefillUniverseSelection,
} from '@/components/pools/poolBacktestPrefill'

// 20260722 专项 P2-1：批量暂停/恢复/取消/删除 + 双段确认状态机已抽出
// ./useBacktestBatchOps；本 controller 仅做装配，不再持有批量域逻辑。

export function useBacktestPageController() {
  // ── 1. Drafts (Stage 3 hook: 草稿/策略/模板) ────────────────────────────────
  // T-P3-2: wfDraft/gridDraft 已由寻优垂直 hook（optimization/useOptimizationController）单一持有
  const {
    draft,
    setDraft,
    undoDraft,
    redoDraft,
    canUndoDraft,
    canRedoDraft,
    strategies,
    strategiesLoading,
    loadStrategies,
    templates,
    loadTemplates,
    applyTemplateById,
  } = useBacktestDrafts()

  // ── 2. Jobs / Experiments (data store) + UI 会话态 (ui store) ─────────────────
  const jobsMap = useBacktestDataStore((s) => s.jobs)
  const experimentsMap = useBacktestDataStore((s) => s.experiments)
  const jobs = useMemo(() => Array.from(jobsMap.values()), [jobsMap])
  const experiments = useMemo(() => Array.from(experimentsMap.values()), [experimentsMap])

  const jobError = useBacktestUiStore((s) => s.jobError)
  const setJobError = useBacktestUiStore((s) => s.setJobError)
  const wfActive = useBacktestUiStore((s) => s.wfActive)
  const gridActive = useBacktestUiStore((s) => s.gridActive)
  const wfEngineFilter = useBacktestUiStore((s) => s.wfEngineFilter)
  const setWfEngineFilter = useBacktestUiStore((s) => s.setWfEngineFilter)
  const activeTab = useBacktestUiStore((s) => s.activeTab)
  const setActiveTab = useBacktestUiStore((s) => s.setActiveTab)
  const optSubTab = useBacktestUiStore((s) => s.optSubTab)
  const openOptSubTab = useBacktestUiStore((s) => s.openOptSubTab)
  const wizardOpen = useBacktestUiStore((s) => s.wizardOpen)
  const setWizardOpen = useBacktestUiStore((s) => s.setWizardOpen)
  const sidebarOpen = useBacktestUiStore((s) => s.sidebarOpen)
  const setSidebarOpen = useBacktestUiStore((s) => s.setSidebarOpen)
  const batchSummaryMode = useBacktestUiStore((s) => s.batchSummaryMode)
  const setBatchSummaryMode = useBacktestUiStore((s) => s.setBatchSummaryMode)
  const batchSubmittedJobIds = useBacktestUiStore((s) => s.batchSubmittedJobIds)
  const setBatchSubmittedJobIds = useBacktestUiStore((s) => s.setBatchSubmittedJobIds)
  const cancelConfirmOpen = useBacktestUiStore((s) => s.cancelConfirmOpen)
  const setCancelConfirmOpen = useBacktestUiStore((s) => s.setCancelConfirmOpen)
  const pendingCancelJobId = useBacktestUiStore((s) => s.pendingCancelJobId)
  const batchDeleteConfirmOpen = useBacktestUiStore((s) => s.batchDeleteConfirmOpen)
  const setBatchDeleteConfirmOpen = useBacktestUiStore((s) => s.setBatchDeleteConfirmOpen)
  const pendingBatchDeleteJobIds = useBacktestUiStore((s) => s.pendingBatchDeleteJobIds)
  // R-P2-2 / F-P1-1: 批量取消确认 + 待取消子集（与批删 pending 对称）
  const batchCancelConfirmOpen = useBacktestUiStore((s) => s.batchCancelConfirmOpen)
  const setBatchCancelConfirmOpen = useBacktestUiStore((s) => s.setBatchCancelConfirmOpen)
  const pendingBatchCancelJobIds = useBacktestUiStore((s) => s.pendingBatchCancelJobIds)
  const setPendingBatchCancelJobIds = useBacktestUiStore((s) => s.setPendingBatchCancelJobIds)
  const densityMode = useBacktestUiStore((s) => s.densityMode)
  const setDensityMode = useBacktestUiStore((s) => s.setDensityMode)
  const cycleDensityMode = useBacktestUiStore((s) => s.cycleDensityMode)
  const currentJobId = useBacktestUiStore((s) => s.currentJobId)
  const setCurrentJobId = useBacktestUiStore((s) => s.setCurrentJobId)
  const currentJob = useMemo(
    () => (currentJobId ? jobsMap.get(currentJobId) ?? null : null),
    [currentJobId, jobsMap],
  )

  // ── 3. Store: WF / Grid jobs + singleJob 进度 ─────────────────────────────────
  const wfJobsMap = useBacktestDataStore((s) => s.wfJobs)
  const wfJobs = useMemo(() => Array.from(wfJobsMap.values()) as WfJob[], [wfJobsMap])
  const gridJobsMap = useBacktestDataStore((s) => s.gridJobs)
  const gridJobs = useMemo(() => Array.from(gridJobsMap.values()) as GridJob[], [gridJobsMap])
  const singleJob = useBacktestDataStore((s) => currentJobId ? s.singleJobs[currentJobId] : undefined)

  const hasActiveWfOrGrid = wfJobs.some((j) => j.status === 'RUNNING' || j.status === 'PENDING')
    || gridJobs.some((j) => j.status === 'RUNNING' || j.status === 'PENDING')

  // ── 4. 列表 / 轮询 / 实验 API（统一 useBacktestApi）──────────────────────────
  const {
    loadJobs,
    loadWfJobs,
    loadGridJobs,
    loadExperiments,
    refresh,
    confirmCancelBacktest,
    handleCancelGrid,
    handleCancelWf,
    handleWfActiveChange,
    handleGridActiveChange,
    createExperiment,
    deleteExperiment,
    addJobToExperiment,
    batchDelete,
  } = useBacktestJobLists({ wfEngineFilter, hasActiveWfOrGrid })

  const isAdmin = useAppStore((s) => s.userRole === 'admin')
  const { adminBusy, handleWarmupUniverses, handleSeedBenchmark } = useBacktestAdminActions()
  // F-04: 向导入口步（0=新建从头；WIZARD_CONFIRM_STEP=克隆直达确认页）
  const [wizardInitialStep, setWizardInitialStep] = useState(0)

  const handleCloneJob = useCallback((job: BacktestJob) => {
    setDraft(buildDraftFromJob(job, draft))
    // F-04: 克隆草稿全预填 → 直达确认页（此前需连点 4 次「下一步」）
    setWizardInitialStep(WIZARD_CONFIRM_STEP)
    setWizardOpen(true)
  }, [draft, setDraft, setWizardOpen])

  const handleCreateExperiment = useCallback(async (name?: string) => {
    const expName = name ?? `实验 ${Date.now()}`
    try {
      const ok = await createExperiment(expName)
      if (ok) {
        toast.success('实验已创建')
        void loadExperiments()
      } else {
        toast.error('创建实验失败')
      }
    } catch (e: unknown) {
      toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    }
  }, [createExperiment, loadExperiments])

  const handleDeleteExperiment = useCallback(async (id: string) => {
    try {
      const ok = await deleteExperiment(id)
      if (ok) {
        toast.success('实验已删除')
        void loadExperiments()
      } else {
        toast.error('删除实验失败')
      }
    } catch (e: unknown) {
      toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    }
  }, [deleteExperiment, loadExperiments])

  const handleAddJobToExperiment = useCallback(async (jobId: string, experimentId: string) => {
    try {
      const res = await addJobToExperiment(jobId, experimentId)
      if (res.ok) {
        toast.success('任务已加入实验')
        void loadExperiments()
      } else {
        toast.error(`加入实验失败${res.status ? ` (${res.status})` : ''}`)
      }
    } catch (e: unknown) {
      toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    }
  }, [addJobToExperiment, loadExperiments])

  // ── 5. 结果 / 提交 / 导出 / 对比 ─────────────────────────────────────────────
  const { result, loading, loadResult } = useBacktestResult()

  const {
    submitBacktest,
    submitBacktestWith,
    rerunBacktest,
    setBaseline,
    submitting,
  } = useBacktestSubmissions({
    draft,
    loadJobs,
  })

  // T-P3-2: 寻优页面级基础设施打包（加载/取消/激活切换），
  // 寻优草稿与提交已下沉 optimization/useOptimizationController。
  const optInfra = useMemo(
    () => ({
      loadWfJobs,
      loadGridJobs,
      handleCancelWf,
      handleCancelGrid,
      handleWfActiveChange,
      handleGridActiveChange,
    }),
    [
      loadWfJobs,
      loadGridJobs,
      handleCancelWf,
      handleCancelGrid,
      handleWfActiveChange,
      handleGridActiveChange,
    ],
  )

  const { exportOpen, setExportOpen, handleExport, doExport } = useBacktestExport({
    result: result ?? null,
    currentJob: currentJob ?? undefined,
  })

  const {
    compareMode,
    setCompareMode,
    compareJobIds,
    setCompareJobIds,
    compareResults,
    selectionMode,
    setSelectionMode,
    batchSelected,
    setBatchSelected,
    handleCompareJobs,
    handleBatchSubmit,
    handleBatchExport,
    handleSelectJob: handleSelectJobById,
  } = useBacktestCompare({ jobs, loadJobs, loadResult, onCompareStart: () => setCurrentJobId(null) })

  // 20260722 专项 P2-1：批量操作域（含 F-P1-1 双段确认状态机）
  // P0-04 (2026-11-03): handleBatchJobAction 的 UI 消费方随 pause/resume 退役删除,
  // hook 内部仍由 confirmBatchCancel 使用, 此处不再解构。
  const {
    cancelBacktest,
    handleBatchDelete,
    handleJobTreeAction,
    confirmBatchDelete,
    confirmBatchCancel,
    openBatchCancelConfirm,
    handleDeleteSelected,
  } = useBacktestBatchOps({ batchSelected, currentJob, batchDelete, loadJobs })

  const handleSelectJobFromTree = useCallback((jobId: string) => {
    setCurrentJobId(jobId)
    handleSelectJobById(jobId)
  }, [handleSelectJobById, setCurrentJobId])

  const handleBatchSubmitClick = useCallback(async () => {
    const ids = await handleBatchSubmit()
    if (ids && ids.length > 0) {
      setBatchSubmittedJobIds(ids)
      setBatchSummaryMode(true)
    }
  }, [handleBatchSubmit, setBatchSubmittedJobIds, setBatchSummaryMode])

  const onCompareJobsClick = useCallback(() => {
    void handleCompareJobs(Array.from(batchSelected))
  }, [handleCompareJobs, batchSelected])

  const compareJobsBootstrapped = useRef(false)
  useEffect(() => {
    if (compareJobsBootstrapped.current) return
    const raw = new URLSearchParams(window.location.search).get('compareJobs')
    if (!raw) return
    const ids = raw.split(',').map((s) => decodeURIComponent(s.trim())).filter(Boolean)
    if (ids.length < 2) return
    compareJobsBootstrapped.current = true
    void handleCompareJobs(ids)
  }, [handleCompareJobs])

  const onBatchDeleteClick = useCallback(() => {
    handleBatchDelete(Array.from(batchSelected))
  }, [handleBatchDelete, batchSelected])

  const compareJobParameters = useMemo(() => {
    const map: Record<string, Record<string, unknown>> = {}
    for (const jid of compareJobIds) {
      const job = jobs.find((j) => j.job_id === jid)
      if (job) map[jid] = job.parameters ?? {}
    }
    return map
  }, [compareJobIds, jobs])

  // N-P2-4: 密度 → 字体 + 图表高度 token
  const densityVars = useMemo((): CSSProperties => {
    const sizes = densityMode === 'compact'
      ? { xs: '10px', sm: '11px', lg: '13px', chartH: '240px', chartHSm: '100px' }
      : densityMode === 'comfortable'
        ? { xs: '13px', sm: '14px', lg: '16px', chartH: '360px', chartHSm: '160px' }
        : { xs: '11px', sm: '12px', lg: '14px', chartH: '300px', chartHSm: '120px' }
    return {
      '--bt-font-xs': sizes.xs,
      '--bt-font-sm': sizes.sm,
      '--bt-font-lg': sizes.lg,
      '--bt-chart-h': sizes.chartH,
      // 运行中缩略图等紧凑图
      '--bt-chart-h-sm': sizes.chartHSm,
    } as CSSProperties
  }, [densityMode])

  const hasOpt = wfJobs.length > 0 || gridJobs.length > 0

  const handleCopyJobId = useCallback((): boolean => {
    const jobId = currentJob?.job_id
    if (!jobId) return false
    void writeClipboardText(jobId).then((ok) => {
      if (ok) toast.success(`已复制任务 ID: ${jobId}`)
    })
    return true
  }, [currentJob])

  const handleUndoDraft = useCallback((): boolean => {
    if (!canUndoDraft) return false
    undoDraft()
    return true
  }, [canUndoDraft, undoDraft])

  const handleRedoDraft = useCallback((): boolean => {
    if (!canRedoDraft) return false
    redoDraft()
    return true
  }, [canRedoDraft, redoDraft])

  useBacktestKeyboard({
    wizardOpen,
    setWizardOpen,
    compareMode,
    setCompareMode,
    setCompareJobIds,
    selectionMode,
    setSelectionMode,
    setBatchSelected,
    refresh,
    onNewBacktest: () => { setWizardInitialStep(0); setWizardOpen(true) },
    onCopyJobId: handleCopyJobId,
    onDeleteSelected: handleDeleteSelected,
    onCycleDensity: cycleDensityMode,
    onUndoDraft: handleUndoDraft,
    onRedoDraft: handleRedoDraft,
    onOpenSidebar: () => setSidebarOpen(true),
  })

  useEffect(() => {
    void loadStrategies()
    void loadTemplates()
    void loadJobs()
    void loadExperiments()
    void loadWfJobs()
    void loadGridJobs()
  }, [loadStrategies, loadTemplates, loadJobs, loadExperiments, loadWfJobs, loadGridJobs])

  useEffect(() => {
    const prefill = consumePoolBacktestPrefill()
    if (!prefill) return
    const { symbols, dropped } = prefillUniverseSelection(prefill)
    // 展示链审计 2026-09-16 (独立审计 B-2): 全部代码都无法判定交易所时，旧实现
    // 直接 return —— 向导不打开、无任何提示，用户动作被静默吞掉。
    if (!symbols.length) {
      toast.error(`股票池预填标的均无法判定交易所（${dropped.length} 只），未载入`)
      return
    }
    setDraft((current) => applyPrefillToDraft(current, prefill))
    setWizardInitialStep(1)
    setWizardOpen(true)
    if (dropped.length) {
      toast.warning(`已载入股票池预填标的 ${symbols.length} 只，${dropped.length} 只已跳过`)
    } else {
      toast.success(`已载入股票池预填标的 ${symbols.length} 只`)
    }
  }, [setDraft, setWizardOpen])

  const sidebarProps: BacktestSidebarProps = {
    jobs,
    selectionMode,
    batchSelectedCount: batchSelected.size,
    isAdmin,
    onEnterBatchMode: () => {
      setSelectionMode('batch')
      setBatchSelected(new Set())
    },
    onEnterCompareMode: () => {
      setSelectionMode('compare')
      setBatchSelected(new Set())
    },
    onExitSelectionMode: () => {
      setSelectionMode('none')
      setBatchSelected(new Set())
    },
    onBatchSubmit: handleBatchSubmitClick,
    onBatchExport: (format) => { void handleBatchExport(format) },
    onBatchCancel: () => { openBatchCancelConfirm() },
    onCompareJobs: onCompareJobsClick,
    onBatchDelete: onBatchDeleteClick,
    onOpenWizard: () => { setWizardInitialStep(0); setWizardOpen(true) },
  }

  // C-P0-3 / E-P1-5: 寻优 / 定时 Tab 不依赖已加载 result
  const showMainWorkbench = Boolean(
    result || wfActive || gridActive || activeTab === 'opt' || activeTab === 'scheduled' || hasOpt,
  )

  // C-P1-3: 寻优表单优先取当前任务，回退 wizard draft（与 submit Grid/WF 同源）
  const optDraft = resolveOptIdentity(draft, currentJob)

  // R-P3-1: controller 只返回树 props；JSX 由 Page/Sheet 渲染，避免 hook 返回 JSX
  const experimentTreeProps = useMemo(
    () => ({
      jobs,
      activeJob: currentJob?.job_id ?? null,
      onCompareJobs: (ids: string[]) => { void handleCompareJobs(ids) },
      onBatchDeleteJobs: handleBatchDelete,
      onCancelJob: handleJobTreeAction,
      onDeleteJob: handleJobTreeAction,
      experiments,
      onCreateExperiment: (name: string) => { void handleCreateExperiment(name) },
      onDeleteExperiment: (id: string) => { void handleDeleteExperiment(id) },
      onCloneJob: handleCloneJob,
      onAssignToExperiment: handleAddJobToExperiment,
    }),
    [
      jobs,
      currentJob?.job_id,
      handleCompareJobs,
      handleBatchDelete,
      handleJobTreeAction,
      experiments,
      handleCreateExperiment,
      handleDeleteExperiment,
      handleCloneJob,
      handleAddJobToExperiment,
    ],
  )

  // ── T-P3-1 (2026-07-24): 返回面按域分组 ─────────────────────────────────────
  // 旧实现平铺 ~78 个字段（God hook 接口面, 评估点名）; 现按 Page 消费区域装配
  // 命名 props 对象 (sidebarProps / experimentTreeProps 既有先例的扩面),
  // Page 各分区仅需一个 spread, 不再逐字段耦合 controller 内部命名.
  // 对象字面量不包 useMemo: Page 今日本就每次 render 行内重建这些 props
  // (含箭头回调), 语义不变; 跨层 identity 敏感的 optInfra/experimentTreeProps
  // 仍保持 useMemo.

  const toolbarProps: BacktestToolbarProps = {
    currentJob,
    result: result ?? null,
    singleJob,
    densityMode,
    optSubTab,
    activeTabIsOpt: activeTab === 'opt',
    wfEngineFilter,
    isAdmin,
    adminBusy,
    onOpenSidebar: () => setSidebarOpen(true),
    onOpenWizard: () => { setWizardInitialStep(0); setWizardOpen(true) },
    onCancel: cancelBacktest,
    onSetBaseline: setBaseline, onRerun: rerunBacktest, onExport: handleExport,
    onOpenGrid: () => openOptSubTab('grid'),
    onOpenWalkforward: () => openOptSubTab('walkforward'),
    onWfEngineFilterChange: setWfEngineFilter,
    onWarmupUniverses: handleWarmupUniverses, onSeedBenchmark: handleSeedBenchmark,
    onDensityChange: setDensityMode, onRefresh: refresh,
  }

  const tabBarProps: BacktestTabBarProps = { active: activeTab, onChange: setActiveTab, hasOpt, isAdmin }

  const tabContentProps: BacktestTabContentProps = {
    result, currentJob, jobs, draft, optDraft, optInfra,
    singleJobStatus: singleJob?.status,
    onCompareBaseline: setBaseline,
  }

  const wizardProps: ConfigWizardProps = {
    draft, onDraftChange: setDraft, strategies, strategiesLoading, submitting, templates,
    onSubmit: submitBacktest,
    open: wizardOpen,
    onClose: () => setWizardOpen(false),
    onApplyTemplate: applyTemplateById,
    onRerunTemplate: submitBacktestWith,
    densityVars,
    // F-P2-2: 按当前策略接线 schema；F-P2-3: 非 admin 预禁用提交
    strategySchema: strategies.find((s) => s.strategy_id === draft.strategy_id)?.schema,
    canSubmit: isAdmin,
    submitBlockedReason: isAdmin ? undefined : '需要管理员权限才能提交回测',
    // F-04: 克隆入口直达确认页；新建入口从策略页开始
    initialStep: wizardInitialStep,
    snapshotFingerprints: {
      query_snapshot_hash: result?.query_snapshot_hash ?? currentJob?.query_snapshot_hash,
      content_snapshot_hash: result?.content_snapshot_hash ?? currentJob?.content_snapshot_hash,
      manifest_hash: result?.manifest_hash ?? currentJob?.manifest_hash,
    },
  }

  const compareViewProps: ComparisonViewProps = {
    jobIds: compareJobIds,
    results: compareResults,
    onClose: () => {
      setCompareMode(false)
      setCompareJobIds([])
    },
    jobParameters: compareJobParameters,
    jobs,
    strategyId: currentJob?.strategy_id,
    onSelectJobs: (ids) => {
      setCompareJobIds(ids)
      void Promise.all(ids.map((id) => loadResult(id)))
    },
  }

  const batchSummaryProps: BatchSummaryViewProps = {
    jobIds: batchSubmittedJobIds,
    jobs,
    onClose: () => setBatchSummaryMode(false),
    onRefresh: () => {
      batchSubmittedJobIds.forEach((id) => {
        void loadResult(id)
      })
    },
  }

  const exportDialogProps: ExportDialogProps = {
    open: exportOpen, onClose: () => setExportOpen(false), onExport: doExport, result: result ?? null,
  }

  // 移动端 Sheet 抽屉：开闭 + 树选中后自动关抽屉
  const sheet = {
    open: sidebarOpen,
    onClose: () => setSidebarOpen(false),
    onSelectJob: (jobId: string) => {
      handleSelectJobFromTree(jobId)
      setSidebarOpen(false)
    },
  }

  // 三个确认对话框的会话态与确认回调（文案仍由 Page JSX 持有）
  const dialogs = {
    cancelConfirmOpen, setCancelConfirmOpen, confirmCancelBacktest, pendingCancelJobId,
    batchDeleteConfirmOpen, setBatchDeleteConfirmOpen, confirmBatchDelete, pendingBatchDeleteJobIds,
    batchCancelConfirmOpen, setBatchCancelConfirmOpen, confirmBatchCancel,
    pendingBatchCancelJobIds, setPendingBatchCancelJobIds,
  }

  return {
    // 根布局与分支条件
    densityVars,
    loading,
    compareMode,
    batchSummaryMode,
    showMainWorkbench,
    jobError,
    setJobError,
    // 侧栏 / 实验树（桌面 + Sheet 复用）
    sidebarProps,
    experimentTreeProps,
    handleSelectJobFromTree,
    // 各分区装配 props
    toolbarProps,
    tabBarProps,
    tabContentProps,
    wizardProps,
    compareViewProps,
    batchSummaryProps,
    exportDialogProps,
    sheet,
    dialogs,
  }
}
