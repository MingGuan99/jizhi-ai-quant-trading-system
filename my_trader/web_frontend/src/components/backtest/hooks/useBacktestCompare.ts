import { useCallback, useMemo, useRef, type SetStateAction } from 'react'
import JSZip from 'jszip'
import { toast } from 'sonner'
import { saveBlobPreferDialog, toCSVString } from '@/lib/export'
import { cstDateKey, fmtDateTimeCST, fmtTimeCST, normalizeTimestamp } from '@/lib/format'
import { getIsTauri } from '@/lib/tauri'
import { openChildWindow } from '@/hooks/useMultiWindow'
import { buildConfigSnapshot } from '../shared/exportSnapshot'
import { exportExecutionEvidence } from '../shared/backtestManifest'
import { useBacktestDataStore } from '@/stores/backtestDataStore'
import { useBacktestUiStore, type SelectionMode } from '@/stores/backtestUiStore'
import { useMounted } from './useMounted'
import { useBacktestApi } from './useBacktestApi'
import type { BacktestJob, BacktestResult } from '../shared/types'
import type { BatchSubmitConfig } from '../shared/backtestDataService'

/**
 * I1-203 (2026-08-17 二轮盲核): 批量重提交单任务配置组装。
 * 后端 /api/backtest/batch 与 /run 同口径消费 venue_config/fill_model/
 * latency_model/data_type/data_period（backtest_schedule.py）—— 旧组装只带
 * 6 基础字段，tick 数据/复权/成交模型等任务批量重跑静默回落默认配置
 * （I1-021 修复战役覆盖 rerun/clone 两路径，本路径遗留）。抽纯函数供测试。
 */
export function buildBatchConfigFromJob(job: BacktestJob): BatchSubmitConfig {
  const config: BatchSubmitConfig = {
    strategy_id: job.strategy_id,
    symbol: job.symbol,
    start_date: job.start_date,
    end_date: job.end_date,
    initial_capital: job.initial_capital,
    parameters: job.parameters ?? {},
  }
  if (job.venue_config) config.venue_config = job.venue_config
  if (job.fill_model) config.fill_model = job.fill_model
  if (job.latency_model) config.latency_model = job.latency_model
  if (job.data_type) config.data_type = job.data_type
  if (job.data_period) config.data_period = job.data_period
  return config
}

export interface UseBacktestCompareOptions {
  jobs: BacktestJob[]
  loadJobs: () => void | Promise<void>
  loadResult: (jobId: string) => Promise<void>
  onCompareStart: () => void
}

export interface UseBacktestCompareReturn {
  compareMode: boolean
  setCompareMode: React.Dispatch<React.SetStateAction<boolean>>
  compareJobIds: string[]
  setCompareJobIds: React.Dispatch<React.SetStateAction<string[]>>
  compareResults: BacktestResult[]
  batchMode: boolean
  setBatchMode: React.Dispatch<React.SetStateAction<boolean>>
  selectionMode: SelectionMode
  setSelectionMode: React.Dispatch<React.SetStateAction<SelectionMode>>
  batchSelected: Set<string>
  setBatchSelected: React.Dispatch<React.SetStateAction<Set<string>>>
  handleCompareJobs: (jobIds: string[]) => Promise<void>
  handleBatchSubmit: () => Promise<string[] | undefined>
  handleBatchExport: (format?: 'json' | 'csv') => Promise<void>
  handleSelectJob: (jobId: string) => void
}

/**
 * R-P2-1: compare/batch 会话态迁入 backtestUiStore；本 hook 保留 Set 适配与业务动作。
 */
export function useBacktestCompare({
  jobs,
  loadJobs,
  loadResult,
  onCompareStart,
}: UseBacktestCompareOptions): UseBacktestCompareReturn {
  const compareMode = useBacktestUiStore((s) => s.compareMode)
  const setCompareModeStore = useBacktestUiStore((s) => s.setCompareMode)
  const compareJobIds = useBacktestUiStore((s) => s.compareJobIds)
  const setCompareJobIdsStore = useBacktestUiStore((s) => s.setCompareJobIds)
  const batchMode = useBacktestUiStore((s) => s.batchMode)
  const setBatchModeStore = useBacktestUiStore((s) => s.setBatchMode)
  const selectionMode = useBacktestUiStore((s) => s.selectionMode)
  const setSelectionModeStore = useBacktestUiStore((s) => s.setSelectionMode)
  const batchSelectedIds = useBacktestUiStore((s) => s.batchSelectedIds)
  const setBatchSelectedIds = useBacktestUiStore((s) => s.setBatchSelectedIds)

  const setCompareMode = useCallback<React.Dispatch<SetStateAction<boolean>>>(
    (next) => setCompareModeStore(next),
    [setCompareModeStore],
  )
  const setCompareJobIds = useCallback<React.Dispatch<SetStateAction<string[]>>>(
    (next) => setCompareJobIdsStore(next),
    [setCompareJobIdsStore],
  )
  const setBatchMode = useCallback<React.Dispatch<SetStateAction<boolean>>>(
    (next) => setBatchModeStore(next),
    [setBatchModeStore],
  )
  const setSelectionMode = useCallback<React.Dispatch<SetStateAction<SelectionMode>>>(
    (next) => setSelectionModeStore(next),
    [setSelectionModeStore],
  )

  const batchSelected = useMemo(() => new Set(batchSelectedIds), [batchSelectedIds])
  const setBatchSelected = useCallback<React.Dispatch<SetStateAction<Set<string>>>>(
    (updater) => {
      const prev = new Set(useBacktestUiStore.getState().batchSelectedIds)
      const next = typeof updater === 'function' ? updater(prev) : updater
      setBatchSelectedIds(Array.from(next))
    },
    [setBatchSelectedIds],
  )

  const resultsMap = useBacktestDataStore((s) => s.results)
  const isMounted = useMounted()
  const { batchGetResults, batchSubmit, getResult } = useBacktestApi()

  // S-P2-7: compareResults 由 compareJobIds + results Map 派生；不再暴露假 setter
  const compareResults = useMemo(() => {
    return compareJobIds.map((jobId) => resultsMap.get(jobId)).filter(Boolean) as BacktestResult[]
  }, [compareJobIds, resultsMap])

  // I1-208 (2026-08-17 盲核): in-flight 守卫 —— Tauri 下快速双击会两次开子窗、
  // 页内路径两次 batchGetResults（每结果可达 10MB），与全仓「提交/触发类入口
  // 必有守卫」口径对齐
  const compareBusyRef = useRef(false)

  const handleCompareJobs = useCallback(async (jobIds: string[]) => {
    if (compareBusyRef.current) return
    if (jobIds.length < 2) {
      toast.error('请至少选择 2 个任务进行对比')
      return
    }
    compareBusyRef.current = true
    try {
      onCompareStart()
      // P2-3 (2026-07-23 r4): Tauri 桌面优先子窗，关闭页内对比态，避免双开认知负担。
      // 子窗自身已带 compareJobs 查询参数时走页内（bootstrap），不再递归开窗。
      const alreadyInCompareWindow =
        typeof window !== 'undefined' &&
        new URLSearchParams(window.location.search).has('compareJobs')
      // R-P1-1: 先 await 开窗；成功后再清页内态。失败 toast + 回退页内对比（禁止静默）。
      if (getIsTauri() && !alreadyInCompareWindow) {
        const qs = jobIds.map((id) => encodeURIComponent(id)).join(',')
        const opened = await openChildWindow(
          'compare-window',
          `/?view=backtest&compareJobs=${qs}`,
          '回测对比',
          1400,
          900,
        )
        if (opened) {
          setCompareMode(false)
          setCompareJobIds([])
          return
        }
        if (isMounted()) {
          toast.error('对比子窗打开失败，已回退到页内对比')
        }
      }
      setCompareMode(true)
      setCompareJobIds(jobIds)
      try {
        const results = await batchGetResults(jobIds)
        const failed = results.filter((r) => r === null).length
        if (failed > 0) {
          toast.error(`${failed} 个对比任务加载失败（结果缺失或执行证据无效）`)
        }
        const store = useBacktestDataStore.getState()
        results.forEach((data, i) => {
          if (data) {
            store.setResult(jobIds[i], data)
          }
        })
      } catch (e) {
        console.error('[useBacktestCompare] handleCompareJobs 失败:', e)
        if (isMounted()) toast.error(`对比加载失败: ${e instanceof Error ? e.message : String(e)}`)
      }
    } finally {
      compareBusyRef.current = false
    }
  }, [onCompareStart, batchGetResults, isMounted, setCompareMode, setCompareJobIds])

  const handleBatchSubmit = useCallback(async (): Promise<string[] | undefined> => {
    if (batchSelected.size === 0) {
      toast.error('请选择至少一个任务')
      return
    }
    const configs = jobs
      .filter((j) => batchSelected.has(j.job_id))
      .map(buildBatchConfigFromJob)
    try {
      // E-P0-2: 使用后端返回的新建 job_ids，禁止回传旧选中 ID
      const newIds = await batchSubmit(configs)
      if (newIds) {
        toast.success(`批量提交 ${configs.length} 个任务`)
        setSelectionMode('none')
        setBatchSelected(new Set())
        void loadJobs()
        return newIds
      } else {
        toast.error('批量提交失败')
      }
    } catch (e) {
      toast.error(`网络错误: ${e}`)
    }
  }, [batchSelected, jobs, loadJobs, batchSubmit, setSelectionMode, setBatchSelected])

  const handleBatchExport = useCallback(async (format: 'json' | 'csv' = 'json') => {
    if (batchSelected.size === 0) {
      toast.error('请选择至少一个任务')
      return
    }
    const ids = Array.from(batchSelected)
    const jobsById = new Map(jobs.map((j) => [j.job_id, j]))
    const store = useBacktestDataStore.getState()
    toast.info(`正在批量导出 ${ids.length} 个任务…`)
    try {
      const settled = await Promise.allSettled(
        ids.map((jid) => {
          const cached = store.results.get(jid)
          if (cached) return Promise.resolve(cached)
          return getResult(jid)
        }),
      )
      // I1-024: fulfilled-null 同样计入失败 —— getResult 内部 catch 返回 null
      // 不 reject，旧实现 failed 恒 0（导出产物悄悄缺任务）
      const failed = settled.filter((r) => r.status === 'rejected' || (r.status === 'fulfilled' && r.value == null)).length
      const failedIds = settled
        .map((r, i) => (r.status === 'rejected' || (r.status === 'fulfilled' && r.value == null) ? ids[i] : null))
        .filter((x): x is string => x !== null)
      const results: { job: BacktestJob | undefined; result: BacktestResult }[] = []
      settled.forEach((r, i) => {
        if (r.status === 'fulfilled' && r.value) {
          results.push({ job: jobsById.get(ids[i]), result: r.value })
        }
      })
      if (results.length === 0) {
        toast.error('所有任务结果加载失败')
        return
      }
      const now = Date.now()
      const stamp = `${cstDateKey(now)}T${fmtTimeCST(now).replace(/:/g, '-')}`
      if (format === 'json') {
        const payload = results.map(({ job, result }) => {
          const snapshot = buildConfigSnapshot(job, result)
          const equityRows = result.equity_curve.map((p) => ({
            time: new Date(normalizeTimestamp(p.time)).toISOString(),
            equity: p.value,
            pnl: p.pnl,
          }))
          const tradeRows = result.trades.map((t) => ({
            time: new Date(normalizeTimestamp(t.time)).toISOString(),
            symbol: t.symbol,
            side: t.side,
            price: t.price,
            quantity: t.quantity,
          }))
          return {
            ...exportExecutionEvidence(result),
            result_original: result,
            job_id: result.job_id,
            strategy_id: job?.strategy_id,
            symbol: job?.symbol,
            config_snapshot: snapshot,
            equity: equityRows,
            trades: tradeRows,
          }
        })
        // P1-2: 与单文件导出一致，走另存为 / 浏览器降级
        const jsonBlob = new Blob([JSON.stringify(payload, null, 2)], {
          type: 'application/json;charset=utf-8',
        })
        const saved = await saveBlobPreferDialog(jsonBlob, `backtest-batch-${stamp}.json`)
        if (saved) {
          // I1-024: 失败任务 id 列出（旧实现只报数量，用户不知缺了谁）
          const failedSuffix = failed > 0
            ? `，${failed} 个失败${failedIds.length > 0 ? `（${failedIds.slice(0, 3).map((x) => x.slice(0, 10)).join(', ')}${failedIds.length > 3 ? '…' : ''}）` : ''}`
            : ''
          toast.success(`已批量导出 ${results.length} 个任务 (JSON)${failedSuffix}`)
        }
      } else {
        const zip = new JSZip()
        const fileList: string[] = []
        for (const { job, result } of results) {
          const baseName = `backtest-${result.job_id}`
          const snapshot = buildConfigSnapshot(job, result)
          zip.file(`${baseName}-result-original.json`, JSON.stringify(result, null, 2))
          fileList.push(`${baseName}-result-original.json`)
          zip.file(`${baseName}-config_snapshot.json`, JSON.stringify(snapshot, null, 2))
          fileList.push(`${baseName}-config_snapshot.json`)
          const equityRows = result.equity_curve.map((p) => ({
            time: new Date(normalizeTimestamp(p.time)).toISOString(),
            equity: p.value,
            pnl: p.pnl,
          }))
          const tradeRows = result.trades.map((t) => ({
            time: new Date(normalizeTimestamp(t.time)).toISOString(),
            symbol: t.symbol,
            side: t.side,
            price: t.price,
            quantity: t.quantity,
          }))
          const equityCsv = toCSVString(equityRows)
          zip.file(`${baseName}-equity.csv`, equityCsv)
          fileList.push(`${baseName}-equity.csv`)
          if (tradeRows.length > 0) {
            const tradesCsv = toCSVString(tradeRows)
            zip.file(`${baseName}-trades.csv`, tradesCsv)
            fileList.push(`${baseName}-trades.csv`)
          }
        }
        const readmeContent = [
          '# Backtest 批量导出 (CSV)',
          `# 生成时间（北京时间）: ${fmtDateTimeCST(now)}`,
          `# 任务数: ${results.length}`,
          `# 文件数: ${fileList.length}`,
          '',
          '## 文件清单',
          ...fileList.map((f) => `- ${f}`),
          '',
          '## 字段说明',
          '- equity.csv: time(ISO8601), equity(净值), pnl(期间盈亏)',
          '- trades.csv: time(ISO8601), symbol, side(BUY/SELL), price, quantity',
          '- config_snapshot.json: 回测配置快照（策略/标的/参数等）',
        ].join('\n')
        zip.file('README.txt', readmeContent)

        // P1-2 / N3: 批量 ZIP 统一走 saveBlobPreferDialog；取消不 toast 成功
        const blob = await zip.generateAsync({ type: 'blob', compression: 'DEFLATE' })
        const saved = await saveBlobPreferDialog(blob, `backtest-batch-${stamp}.zip`)
        if (saved) {
          toast.success(`已批量导出 ${results.length} 个任务 → ${fileList.length} 个 CSV 打包为 ZIP${failed > 0 ? `, ${failed} 个失败` : ''}`)
        }
      }
    } catch (e) {
      console.error('[useBacktestCompare] handleBatchExport 失败:', e)
      toast.error(`批量导出失败: ${e instanceof Error ? e.message : String(e)}`)
    }
  }, [batchSelected, jobs, getResult])

  const handleSelectJob = useCallback((jobId: string) => {
    setCompareMode(false)
    setCompareJobIds([])
    void loadResult(jobId)
  }, [loadResult, setCompareMode, setCompareJobIds])

  return {
    compareMode,
    setCompareMode,
    compareJobIds,
    setCompareJobIds,
    compareResults,
    batchMode,
    setBatchMode,
    selectionMode,
    setSelectionMode,
    batchSelected,
    setBatchSelected,
    handleCompareJobs,
    handleBatchSubmit,
    handleBatchExport,
    handleSelectJob,
  }
}
