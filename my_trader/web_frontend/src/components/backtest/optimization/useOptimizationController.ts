/**
 * T-P3-2 (2026-07-24): 寻优（Grid / Walk-forward）垂直控制器。
 *
 * 修复前：寻优草稿 / 提交 / 提交中标志散落在 useBacktestDrafts 与
 * useBacktestSubmissions，经 controller → BacktestPage → BacktestTabContent
 * 三层钻取 19 个 props 才到 OptimizationView。
 *
 * 本 hook 让寻优域自拥有行为面：
 *  - wfDraft / gridDraft 草稿状态 + localStorage / Tauri store 持久化
 *    （实现逐字迁自 useBacktestDrafts，单一 owner，禁止第二实例）
 *  - submitWalkforward / submitGrid + 提交中标志
 *    （实现逐字迁自 useBacktestSubmissions；venue_config 打包口径不变）
 *  - 任务列表 / 激活项 / 子 Tab 直订 DataStore / UiStore（全局 store 无需钻取）
 *
 * 页面级轮询基础设施（loadWfJobs / loadGridJobs / 取消 / 激活切换）仍由
 * useBacktestJobLists 单一持有，经 optInfra 包注入，避免双份加载逻辑。
 */
import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { toast } from 'sonner'
import { useBacktestDataStore } from '@/stores/backtestDataStore'
import { useBacktestUiStore } from '@/stores/backtestUiStore'
import type { BacktestDraft, GridDraft, GridJob, WfDraft, WfJob } from '../shared/types'
import { safeParse, safeWrite, hydrateFromTauriStore } from '../shared/storage'
import { LS_WF_DRAFT, LS_GRID_DRAFT } from '../shared/storageKeys'
import { useMounted } from '../hooks/useMounted'
import { useBacktestApi } from '../hooks/useBacktestApi'
import {
  buildAdvancedBacktestFields,
  buildVenueConfig,
  parseModelJson,
  extractFastApiDetail,
} from '../hooks/useBacktestSubmissions'

const DEFAULT_WF_DRAFT: WfDraft = {
  total_days: 365,
  n_segments: 6,
  is_oos_ratio: 0.7,
  n_trials_per_segment: 30,
  objective: 'sharpe_ratio',
  sampler: '',
}

const DEFAULT_GRID_DRAFT: GridDraft = {
  param_grid: { window: [10, 20, 30] },
  objective: 'sharpe_ratio',
  sampler: '',
  data_type: 'bar',
}

/** 页面级寻优基础设施（useBacktestJobLists 持有），打包注入避免逐条钻取 */
export interface OptimizationInfra {
  loadWfJobs: () => void | Promise<void>
  loadGridJobs: () => void | Promise<void>
  handleCancelWf: (jobId: string) => Promise<void>
  handleCancelGrid: (jobId: string) => Promise<void>
  handleWfActiveChange: (id: string | null) => void
  handleGridActiveChange: (id: string | null) => void
}

export interface UseOptimizationControllerOptions {
  /** 主回测草稿（venue 配置 / 日期 / 资金 / 策略参数来源） */
  draft: BacktestDraft
  /** C-P1-3: 寻优 strategy/symbol 身份（controller 经 resolveOptIdentity 装配，优先当前任务） */
  optDraft: { strategy_id: string; symbol: string }
  infra: OptimizationInfra
}

export interface UseOptimizationControllerReturn {
  gridJobs: GridJob[]
  wfJobs: WfJob[]
  gridActive: string | null
  wfActive: string | null
  gridDraft: GridDraft
  setGridDraft: React.Dispatch<React.SetStateAction<GridDraft>>
  wfDraft: WfDraft
  setWfDraft: React.Dispatch<React.SetStateAction<WfDraft>>
  gridSubmitting: boolean
  wfSubmitting: boolean
  submitGrid: () => Promise<void>
  submitWalkforward: () => Promise<void>
  tab: 'grid' | 'walkforward'
  setTab: (tab: 'grid' | 'walkforward') => void
  /** 表单禁用口径：缺策略或标的时禁用（与历史 OptimizationView 行为一致） */
  formDisabled: boolean
  cancelWf: (jobId: string) => Promise<void>
  cancelGrid: (jobId: string) => Promise<void>
  onWfActiveChange: (id: string | null) => void
  onGridActiveChange: (id: string | null) => void
}

export function useOptimizationController({
  draft,
  optDraft,
  infra,
}: UseOptimizationControllerOptions): UseOptimizationControllerReturn {
  // ── 1. 草稿（迁自 useBacktestDrafts，寻优域单一 owner）─────────────────────
  const [wfDraft, setWfDraft] = useState<WfDraft>(() => safeParse(LS_WF_DRAFT, DEFAULT_WF_DRAFT))
  const [gridDraft, setGridDraft] = useState<GridDraft>(() => safeParse(LS_GRID_DRAFT, DEFAULT_GRID_DRAFT))

  const isMounted = useMounted()

  // P3-1 (2026-07-23): Tauri 启动时从 plugin-store 水合草稿（浏览器 no-op）
  useEffect(() => {
    let cancelled = false
    void (async () => {
      const [w, g] = await Promise.all([
        hydrateFromTauriStore(LS_WF_DRAFT, DEFAULT_WF_DRAFT),
        hydrateFromTauriStore(LS_GRID_DRAFT, DEFAULT_GRID_DRAFT),
      ])
      if (cancelled || !isMounted()) return
      setWfDraft(w)
      setGridDraft(g)
    })()
    return () => { cancelled = true }
  }, [isMounted])

  useEffect(() => { safeWrite(LS_WF_DRAFT, wfDraft) }, [wfDraft])
  useEffect(() => { safeWrite(LS_GRID_DRAFT, gridDraft) }, [gridDraft])

  // ── 2. 列表 / 激活项 / 子 Tab（全局 store 直订，无需钻取）─────────────────
  const wfJobsMap = useBacktestDataStore((s) => s.wfJobs)
  const wfJobs = useMemo(() => Array.from(wfJobsMap.values()) as WfJob[], [wfJobsMap])
  const gridJobsMap = useBacktestDataStore((s) => s.gridJobs)
  const gridJobs = useMemo(() => Array.from(gridJobsMap.values()) as GridJob[], [gridJobsMap])

  const wfActive = useBacktestUiStore((s) => s.wfActive)
  const gridActive = useBacktestUiStore((s) => s.gridActive)
  const tab = useBacktestUiStore((s) => s.optSubTab)
  const setTab = useBacktestUiStore((s) => s.setOptSubTab)

  // ── 3. 提交（迁自 useBacktestSubmissions，校验顺序/文案逐字保留）─────────────
  const [wfSubmitting, setWfSubmitting] = useState(false)
  const [gridSubmitting, setGridSubmitting] = useState(false)
  const { submitWalkforward: apiSubmitWalkforward, submitGrid: apiSubmitGrid } = useBacktestApi()
  // I1-325 (2026-08-17 盲核): ref 锁替代依赖 wfSubmitting 的闭包守卫 ——
  // deps 缺 wfSubmitting 时 useCallback 记忆化的闭包恒读首次渲染快照 false
  // （setState 只触发重渲染、不重建函数），键盘/程序化二次触发可并发双提交，
  // WF 端点无 409 去重（仅 grid 有），双提交真实燃烧两倍 n_segments×n_trials 试验。
  const wfBusyRef = useRef(false)

  const submitWalkforward = useCallback(async () => {
    // I1-089: in-flight 守卫 —— 按钮 disabled 之外函数体自防（键盘/程序化触发）
    if (wfBusyRef.current) return
    wfBusyRef.current = true
    // C-P1-3: 身份经 optDraft（controller resolveOptIdentity 装配，优先当前任务）
    const { strategy_id, symbol } = optDraft
    if (!strategy_id || !symbol) {
      wfBusyRef.current = false
      toast.error('请选择策略和标的')
      return
    }
    // I1-084: 对齐后端 [30, 3650]（旧校验 ≥60 把 30-59 的合法值拦下）
    if (!Number.isInteger(wfDraft.total_days) || wfDraft.total_days < 30 || wfDraft.total_days > 3650) {
      wfBusyRef.current = false
      toast.error('总天数需为 [30, 3650] 的整数')
      return
    }
    if (!Number.isInteger(wfDraft.n_segments) || wfDraft.n_segments < 2 || wfDraft.n_segments > 24) {
      wfBusyRef.current = false
      toast.error('段数需为 [2, 24] 的整数')
      return
    }
    // BUG-BT-F701 (R8 2026-08-19): 对齐最内层权威 hyperopt.walk_forward_optimize 的
    // 硬校验 [0.3, 0.9]（is_oos_ratio 越界即 raise → job 必 FAILED）。旧口径 [0.1, 0.95]
    // 与路由层一致但与 hyperopt 漂移，UI 允许输入 0.1-0.29 / 0.91-0.95 的必失败值。
    if (!Number.isFinite(wfDraft.is_oos_ratio) || wfDraft.is_oos_ratio < 0.3 || wfDraft.is_oos_ratio > 0.9) {
      wfBusyRef.current = false
      toast.error('IS/OOS 比例需在 [0.3, 0.9] 区间')
      return
    }
    if (!Number.isInteger(wfDraft.n_trials_per_segment) || wfDraft.n_trials_per_segment < 5 || wfDraft.n_trials_per_segment > 200) {
      wfBusyRef.current = false
      toast.error('每段试验次数需为 [5, 200] 的整数')
      return
    }
    setWfSubmitting(true)
    try {
      const venue_config = buildVenueConfig(draft)
      const wfBody: Record<string, unknown> = {
        strategy_id,
        symbol,
        total_days: wfDraft.total_days,
        n_segments: wfDraft.n_segments,
        is_oos_ratio: wfDraft.is_oos_ratio,
        n_trials_per_segment: wfDraft.n_trials_per_segment,
        objective: wfDraft.objective,
        initial_capital: draft.initial_capital,
        venue_config,
      }
      // GAP-08：优化 trial 与单次回测必须消费同一组 NT 高级字段；这些字段
      // 会由后端复制到每个 IS/OOS trial，而不是只留在 UI 草稿中。
      Object.assign(wfBody, buildAdvancedBacktestFields(draft))
      if (wfDraft.sampler) wfBody.sampler = wfDraft.sampler
      if (wfDraft.timeout_sec != null) wfBody.timeout_sec = wfDraft.timeout_sec
      // BUG-BT-F702 (R8 2026-08-19): 旧实现发 data_type —— 后端 WF 端点
      // (/api/backtest/walkforward) 只读 data_source、不消费 data_type（接收即弃）；
      // 且前端无 data_source 入口 → data_source=None → load_data(allow_synthetic=True)
      // → UI 发起的 walk-forward 寻优恒走合成数据。改为提交 data_source（留空不传，
      // 与后端「空则合成」契约一致），由 WalkForwardConfig 提供输入并明示该语义。
      if (wfDraft.data_source) wfBody.data_source = wfDraft.data_source
      // 2.5: 寻优提交体携带主 draft 的 data_period, 与单回测口径对齐
      if (draft.data_period) wfBody.data_period = draft.data_period
      const wfFillModel = parseModelJson(wfDraft.fill_model)
      if (wfFillModel) wfBody.fill_model = wfFillModel
      const wfLatencyModel = parseModelJson(wfDraft.latency_model)
      if (wfLatencyModel) wfBody.latency_model = wfLatencyModel
      const wfRes = await apiSubmitWalkforward(wfBody)
      if (!wfRes.ok) {
        // I1-076/I1-088: 失败 toast 带状态码 + 后端 detail（旧实现笼统「提交失败」,
        // 400 sampler/字段原因与 409 重复均不可见）
        if (isMounted()) {
          const detail = extractFastApiDetail(wfRes.data)
          toast.error(
            detail
              ? `Walk-forward 提交失败 (HTTP ${wfRes.status}): ${detail}`
              : `Walk-forward 提交失败 (HTTP ${wfRes.status})`,
          )
        }
        return
      }
      if (isMounted() && wfRes.data) {
        toast.success(`Walk-forward 任务已启动: ${wfRes.data.job_id}`)
        void infra.loadWfJobs()
      }
    } catch (e) {
      if (isMounted()) toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      if (isMounted()) setWfSubmitting(false)
      wfBusyRef.current = false
    }
    // I1-325 (2026-08-17 盲核): 守卫用 ref 锁（wfBusyRef）—— 与 deps 无关，
    // 不依赖「wfSubmitting 入 deps 重建闭包」（#3517 的 state 守卫方案）也能
    // 防陈旧闭包并发提交
  }, [draft, optDraft, wfDraft, infra, apiSubmitWalkforward, isMounted])

  const submitGrid = useCallback(async () => {
    // I1-089: in-flight 守卫 —— 按钮 disabled 之外函数体自防
    if (gridSubmitting) return
    // C-P1-3: 身份经 optDraft（controller resolveOptIdentity 装配，优先当前任务）
    const { strategy_id, symbol } = optDraft
    if (!strategy_id || !symbol) {
      toast.error('请选择策略和标的')
      return
    }
    const grid = gridDraft.param_grid
    if (!Object.keys(grid).length) {
      toast.error('参数网格至少需要 1 个维度')
      return
    }
    let combos = 1
    for (const [, vs] of Object.entries(grid)) {
      if (!Array.isArray(vs) || vs.length === 0) {
        toast.error('每个维度的值必须为非空数组')
        return
      }
      combos *= vs.length
    }
    // I1-094: 维度 ≤5 与后端 _expand_grid 同步校验（旧实现 6 维 64 组合放行，
    // 后端才 400「dimensions must be ≤ 5」）；单组合网格提示等同单回测
    if (Object.keys(grid).length > 5) {
      toast.error('参数网格维度超过上限 5，请减少维度')
      return
    }
    if (combos > 200) {
      toast.error(`组合数 ${combos} 超过上限 200, 请缩小搜索空间`)
      return
    }
    if (combos === 1) {
      toast.warning('当前网格总组合数为 1，等同单次回测（无搜索空间）')
    }
    setGridSubmitting(true)
    try {
      const venue_config = buildVenueConfig(draft)
      let base_parameters: Record<string, unknown> = {}
      try {
        base_parameters = JSON.parse(draft.parameters || '{}')
      } catch {
        // draft.parameters 非法 JSON → 空 base, 不阻塞 grid 提交
      }
      const gridBody: Record<string, unknown> = {
        strategy_id,
        symbol,
        start_date: draft.start_date,
        end_date: draft.end_date,
        initial_capital: draft.initial_capital,
        param_grid: grid,
        objective: gridDraft.objective,
        venue_config,
        base_parameters,
      }
      // GAP-08：每个 grid 组合都必须保留高级参数，禁止优化入口静默丢弃。
      Object.assign(gridBody, buildAdvancedBacktestFields(draft))
      if (gridDraft.data_type) gridBody.data_type = gridDraft.data_type
      if (gridDraft.timeout_sec != null) gridBody.timeout_sec = gridDraft.timeout_sec
      if (gridDraft.concurrency != null) gridBody.concurrency = gridDraft.concurrency
      // 2.5: 网格提交体携带主 draft 的 data_period, 与单回测口径对齐
      if (draft.data_period) gridBody.data_period = draft.data_period
      const gridFillModel = parseModelJson(gridDraft.fill_model)
      if (gridFillModel) gridBody.fill_model = gridFillModel
      const gridLatencyModel = parseModelJson(gridDraft.latency_model)
      if (gridLatencyModel) gridBody.latency_model = gridLatencyModel
      const gridRes = await apiSubmitGrid(gridBody)
      if (!gridRes.ok) {
        // I1-088: 展示状态码 + 后端 detail
        if (isMounted()) {
          const detail = extractFastApiDetail(gridRes.data)
          toast.error(detail ? `网格搜索提交失败 (HTTP ${gridRes.status}): ${detail}` : `网格搜索提交失败 (HTTP ${gridRes.status})`)
        }
        return
      }
      if (isMounted() && gridRes.data) {
        toast.success(`网格搜索已启动: ${gridRes.data.job_id} (${gridRes.data.total_combos} 组)`)
        void infra.loadGridJobs()
      }
    } catch (e) {
      if (isMounted()) toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      if (isMounted()) setGridSubmitting(false)
    }
  }, [gridSubmitting, draft, optDraft, gridDraft, infra, apiSubmitGrid, isMounted])

  return {
    gridJobs,
    wfJobs,
    gridActive,
    wfActive,
    gridDraft,
    setGridDraft,
    wfDraft,
    setWfDraft,
    gridSubmitting,
    wfSubmitting,
    submitGrid,
    submitWalkforward,
    tab,
    setTab,
    formDisabled: !optDraft.strategy_id || !optDraft.symbol,
    cancelWf: infra.handleCancelWf,
    cancelGrid: infra.handleCancelGrid,
    onWfActiveChange: infra.handleWfActiveChange,
    onGridActiveChange: infra.handleGridActiveChange,
  }
}
