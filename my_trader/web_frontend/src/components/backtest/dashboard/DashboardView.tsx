import { useState, useCallback, useEffect, useMemo } from 'react'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Button } from '@/components/ui/button'
import { BarChart3 } from 'lucide-react'
import { getResultNotes, saveResultNotes } from '../shared/backtestApi'
import type { BacktestResult } from '../shared/types'
import { KpiRow } from './KpiRow'
import { EquityDrawdownChart } from './EquityDrawdownChart'
import { RollingMetricsChart } from './RollingMetricsChart'
import { MonthlyHeatmap } from './MonthlyHeatmap'
import { TradeAnalysis } from './TradeAnalysis'
import { BenchmarkComparison } from './BenchmarkComparison'
import { BaselineTrendPanel } from './BaselineTrendPanel'
import { BaselineComparePanel } from './BaselineComparePanel'
import { BacktestProgressPanel } from './BacktestProgressPanel'
import { PortfolioBreakdown } from './PortfolioBreakdown'
import { CollapsibleSection } from './CollapsibleSection'
import { useHistory } from '@/hooks/useHistory'
import { toast } from 'sonner'
import { DeployToLivePanel } from './DeployToLivePanel'
import { PositionChart } from './PositionChart'
import { AuditLogPanel } from '../report/AuditLogPanel'
import { SensitivityAnalysisPanel } from '../analysis/SensitivityAnalysisPanel'
import { OverfittingPanel } from '../analysis/OverfittingPanel'
import { StatisticalTestsPanel } from '../analysis/StatisticalTestsPanel'
import { SurvivorshipPanel } from '../analysis/SurvivorshipPanel'
import { computeStats } from '../shared/computeStats'
import { ShortcutBadge } from '../shared/ShortcutBadge'
import { manifestLabel } from '../shared/backtestManifest'
import { DataQualityBanner } from '../shared/DataQualityBanner'
import {
  LS_NOTES_PREFIX,
  LS_DASH_SECTION_CORE_CHARTS,
  LS_DASH_SECTION_TRADE_ANALYSIS,
  LS_DASH_SECTION_ANALYSIS,
  LS_DASH_SECTION_BASELINE_DEPLOY,
  LS_DASH_SECTION_NOTES,
} from '../shared/storageKeys'

// G-03 修复 (2026-07-21): notes 持久化双层 fallback.
// 旧实现仅 localStorage, 换设备/浏览器即丢且不可分享. 现在主存后端
// BacktestJobRepo result payload (GET/PUT /api/backtest/result/{job_id}/notes),
// localStorage 作离线/网络失败 fallback, 保证编辑流畅不丢字.
function loadNotesLocal(jobId: string): string {
  try {
    return localStorage.getItem(`${LS_NOTES_PREFIX}${jobId}`) ?? ''
  } catch {
    return ''
  }
}

function saveNotesLocal(jobId: string, notes: string) {
  try {
    localStorage.setItem(`${LS_NOTES_PREFIX}${jobId}`, notes)
  } catch {
    // 容量超限 / 隐身模式: 静默失败
  }
}

async function fetchNotesFromServer(jobId: string): Promise<string | null> {
  try {
    const { data, ok } = await getResultNotes(jobId)
    if (!ok || !data) return null
    return typeof data.notes === 'string' ? data.notes : null
  } catch {
    return null
  }
}

async function saveNotesToServer(jobId: string, notes: string): Promise<boolean> {
  try {
    const { ok } = await saveResultNotes(jobId, notes)
    return ok
  } catch {
    return false
  }
}

// G-08 (2026-07-17): metrics 中 rolling_*_60d 值为 (number|null)[] 序列
// (后端 _backtest_helpers.compute_metrics_manual 写入), 静态类型
// Record<string, number> 未覆盖该形态, 此处运行时守卫提取.
function asRollingSeries(v: unknown): Array<number | null> | undefined {
  return Array.isArray(v) ? (v as Array<number | null>) : undefined
}

interface DashboardViewProps {
  result: BacktestResult
  strategyId?: string
  job?: import('../shared/types').BacktestJob
  onCompareBaseline?: (jobId: string, strategyId: string) => void
}

export function DashboardView({ result, strategyId, job, onCompareBaseline }: DashboardViewProps) {
  const querySnapshotHash = result.query_snapshot_hash ?? job?.query_snapshot_hash
  const contentSnapshotHash = result.content_snapshot_hash ?? job?.content_snapshot_hash
  const manifestHash = result.manifest_hash ?? job?.manifest_hash
  // I1-063: computeStats 未 memoize —— 备注/编辑等任何 state 变化都会对
  // 5 万点曲线 + 万级成交全量重算（O(n log n) 排序 + FIFO 配对）
  const stats = useMemo(() => computeStats(result), [result])
  // DONE 空结果守卫（P0）：任务完成但 equity_curve/trades 为空或 metrics 缺失时，
  // 必须显示显式告警/降级文案，禁止静默显示全零指标误导用户。
  const emptyResultGaps = useMemo(() => {
    const gaps: string[] = []
    if (!result.equity_curve || result.equity_curve.length === 0) gaps.push('权益曲线为空')
    if (!result.trades || result.trades.length === 0) gaps.push('成交记录为空')
    if (!result.metrics) gaps.push('指标缺失')
    return gaps
  }, [result.equity_curve, result.trades, result.metrics])
  return (
    <ScrollArea className="h-full">
      <div className="space-y-4 p-4" data-testid="dashboard-view">
        {/* PR-4 修复 3: 合成数据/告警警示条 (字段缺失时不渲染) */}
        <p role="status" className="text-xs text-muted-foreground">{manifestLabel(result)}</p>
        <DataQualityBanner result={result} />
        {/* F7 (2026-08-05): 终态结果过大被精简下发时的截断提示 */}
        {result.result_truncated === true && (
          <div
            role="status"
            data-testid="result-truncated-banner"
            className="rounded-lg border border-sky-400 bg-sky-50 px-4 py-2.5 text-xs text-sky-700 dark:bg-sky-950/30 dark:text-sky-300"
          >
            ⚠ 结果数据过大已精简展示，完整数据见结果文件/导出
          </div>
        )}
        {/* E-P1-4: 扫读优先 KPI/权益；备注与版本后置 */}
        {job && <BacktestProgressPanel job={job} />}

        {/* DONE 空结果守卫：显式告警，禁止静默全零指标 */}
        {emptyResultGaps.length > 0 && (
          <div
            data-testid="dashboard-empty-result-warning"
            role="alert"
            className="rounded-lg border border-destructive/40 bg-destructive/10 px-3 py-2 text-[var(--bt-font-sm)] text-destructive"
          >
            任务已完成但未产出有效结果（{emptyResultGaps.join('、')}），下方指标可能缺失或不可靠，请检查任务日志或重新运行。
          </div>
        )}

        <div className="flex items-center justify-between">
          {stats && <KpiRow stats={stats} />}
          {onCompareBaseline && strategyId && (
            <Button
              variant="outline"
              size="sm"
              className="h-7 px-2 text-[var(--bt-font-sm)] shrink-0 ml-2"
              onClick={() => onCompareBaseline(result.job_id, strategyId)}
            >
              <BarChart3 className="mr-1 h-3 w-3" />
              与基线对比
            </Button>
          )}
        </div>

        <CollapsibleSection
          title="核心图表"
          storageKey={LS_DASH_SECTION_CORE_CHARTS}
          bare
        >
          <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
            <EquityDrawdownChart equityCurve={result.equity_curve} trades={result.trades} />
            <MonthlyHeatmap equityCurve={result.equity_curve} />
          </div>
          <RollingMetricsChart
            rollingSharpe={asRollingSeries(result.metrics?.rolling_sharpe_60d)}
            rollingReturn={asRollingSeries(result.metrics?.rolling_return_60d)}
            times={result.equity_curve?.map((p) => p.time)}
          />
        </CollapsibleSection>

        <CollapsibleSection
          title="备注"
          storageKey={LS_DASH_SECTION_NOTES}
          bare
          defaultOpen={false}
        >
          <NotesEditor key={result.job_id} jobId={result.job_id} />
        </CollapsibleSection>

        {(job || result) && (job?.strategy_commit_sha || querySnapshotHash || contentSnapshotHash || manifestHash) && (
          <div className="rounded-lg border bg-card">
            <div className="border-b px-3 py-1.5 text-[var(--bt-font-sm)] font-semibold text-muted-foreground">版本信息</div>
            <div className="flex flex-wrap items-center gap-3 p-3">
              {job?.strategy_commit_sha && (
                <div className="flex items-center gap-1.5">
                  <span className="text-xs text-muted-foreground">策略版本:</span>
                  <code className="rounded bg-muted px-1.5 py-0.5 text-xs font-mono">
                    {job.strategy_commit_sha.slice(0, 7)}
                  </code>
                  {job.strategy_commit_sha !== 'unknown' && (
                    <span className="text-[var(--bt-font-xs)] text-muted-foreground">
                      ({job.strategy_commit_sha})
                    </span>
                  )}
                </div>
              )}
              {querySnapshotHash && (
                <div className="flex items-center gap-1.5">
                  <span className="text-xs text-muted-foreground">查询快照:</span>
                  <code className="rounded bg-muted px-1.5 py-0.5 text-xs font-mono">
                    {querySnapshotHash.slice(0, 7)}
                  </code>
                  <span className="text-[var(--bt-font-xs)] text-muted-foreground">
                    ({querySnapshotHash.slice(7, 16)})
                  </span>
                </div>
              )}
              {contentSnapshotHash && (
                <div className="flex items-center gap-1.5">
                  <span className="text-xs text-muted-foreground">内容快照:</span>
                  <code className="rounded bg-muted px-1.5 py-0.5 text-xs font-mono">
                    {contentSnapshotHash.slice(0, 7)}
                  </code>
                  <span className="text-[var(--bt-font-xs)] text-muted-foreground">
                    ({contentSnapshotHash.slice(7, 16)})
                  </span>
                </div>
              )}
              {manifestHash && (
                <div className="flex items-center gap-1.5">
                  <span className="text-xs text-muted-foreground">清单哈希:</span>
                  <code className="rounded bg-muted px-1.5 py-0.5 text-xs font-mono">
                    {manifestHash.slice(0, 7)}
                  </code>
                  <span className="text-[var(--bt-font-xs)] text-muted-foreground">
                    ({manifestHash.slice(7, 16)})
                  </span>
                </div>
              )}
            </div>
          </div>
        )}

        <CollapsibleSection
          title="交易分析"
          storageKey={LS_DASH_SECTION_TRADE_ANALYSIS}
          bare
          defaultOpen={false}
        >
          <TradeAnalysis trades={result.trades ?? []} />
          <PositionChart trades={result.trades ?? []} />
          {result.by_instrument && Object.keys(result.by_instrument).length > 1 && (
            <PortfolioBreakdown byInstrument={result.by_instrument} />
          )}
          <BenchmarkComparison result={result} />
        </CollapsibleSection>

        <CollapsibleSection
          title="高级分析"
          storageKey={LS_DASH_SECTION_ANALYSIS}
          bare
          defaultOpen={false}
        >
          <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
            <SensitivityAnalysisPanel jobId={result.job_id} />
            <OverfittingPanel jobId={result.job_id} />
          </div>
          <StatisticalTestsPanel jobId={result.job_id} />
          <SurvivorshipPanel jobId={result.job_id} />
        </CollapsibleSection>

        <CollapsibleSection
          title="基线与部署"
          storageKey={LS_DASH_SECTION_BASELINE_DEPLOY}
          bare
          defaultOpen={false}
        >
          <BaselineComparePanel jobId={result.job_id} />
          {strategyId && (
            <BaselineTrendPanel
              strategyId={strategyId}
              symbol={result.symbol || result.trades?.[0]?.symbol || '600519.SH'}
            />
          )}
          <DeployToLivePanel
            result={result}
            strategyId={strategyId}
            symbol={result.symbol}
            // I1-058: 回测→实盘必须携带 job.parameters —— 唯一生产调用点此前漏传，
            // 实盘静默以默认参数运行，回测结论对实盘失效（真实资金路径配置漂移）
            parameters={job?.parameters}
          />
        </CollapsibleSection>

        {/* A1-2（2026-07-24）：审计日志从 BacktestTabContent 并入本滚动区 ——
            消除「外层 overflow-auto + 内层 ScrollArea」双滚动嵌套（单滚动容器契约） */}
        <AuditLogPanel jobId={job?.job_id} />
      </div>
    </ScrollArea>
  )
}

/**
 * I1-071 (2026-08-17): 备注编辑器独立组件。
 * 旧实现 useHistory 惰性初始化 + effect 后置 reset —— 切换 job 首帧渲染
 * 上一 job 的备注内容（闪烁/残留）。以 key={job_id} 重挂载，state 与 job
 * 一一对应，首帧即正确。I1-072: 服务端保存失败给出 toast 反馈。
 */
function NotesEditor({ jobId }: { jobId: string }) {
  const [editing, setEditing] = useState(false)
  // G-03: 初始值用 localStorage 立即可用, useEffect 异步从后端拉取覆盖.
  // L-36: useHistory 支持备注编辑 Ctrl+Z / Ctrl+Y 撤销重做.
  const {
    state: notes,
    set: setNotes,
    undo: undoNotes,
    redo: redoNotes,
    canUndo: canUndoNotes,
    canRedo: canRedoNotes,
    reset: resetNotes,
  } = useHistory(() => loadNotesLocal(jobId))

  useEffect(() => {
    let cancelled = false
    resetNotes(loadNotesLocal(jobId))
    setEditing(false)
    fetchNotesFromServer(jobId).then((serverNotes) => {
      if (cancelled || serverNotes === null) return
      resetNotes(serverNotes)
      saveNotesLocal(jobId, serverNotes)
    })
    return () => { cancelled = true }
  }, [jobId, resetNotes])

  const handleSave = useCallback(() => {
    // G-03: 双写 — localStorage 立即落盘, 服务端异步同步.
    saveNotesLocal(jobId, notes)
    // I1-072: 服务端保存失败必须反馈（旧实现静默 false，用户以为已持久化）
    void saveNotesToServer(jobId, notes).then((ok) => {
      if (!ok) {
        console.warn(`[DashboardView] 备注服务端保存失败: ${jobId}`)
        toast.error('备注仅保存在本地，服务端同步失败（换设备将丢失）')
      }
    })
    setEditing(false)
  }, [jobId, notes])

  const handleKeyDown = useCallback(
    (e: React.KeyboardEvent) => {
      if (e.ctrlKey && e.key === 'Enter') {
        e.preventDefault()
        handleSave()
        return
      }
      if (e.ctrlKey && !e.shiftKey && (e.key === 'z' || e.key === 'Z')) {
        e.preventDefault()
        undoNotes()
        return
      }
      if (e.ctrlKey && (e.key === 'y' || e.key === 'Y' || ((e.key === 'z' || e.key === 'Z') && e.shiftKey))) {
        e.preventDefault()
        redoNotes()
      }
    },
    [handleSave, undoNotes, redoNotes],
  )

  return (
    <div className="rounded-lg border bg-card p-3" data-testid={`notes-editor-${jobId}`}>
      {editing ? (
        <div className="space-y-1.5">
          <textarea
            autoFocus
            value={notes}
            onChange={(e) => setNotes(e.target.value)}
            onBlur={handleSave}
            onKeyDown={handleKeyDown}
            rows={3}
            className="w-full resize-none rounded border bg-background px-2 py-1 text-xs focus:outline-none focus:ring-1 focus:ring-primary"
            placeholder="输入备注… (Ctrl+Z 撤销, Ctrl+Y 重做, Ctrl+Enter 保存)"
            aria-label={`编辑回测备注（任务 ${jobId}）`}
          />
          <div className="flex items-center gap-1 text-[var(--bt-font-sm)]">
            <Button
              type="button"
              variant="ghost"
              size="sm"
              className="h-6 px-2"
              disabled={!canUndoNotes}
              onMouseDown={(e) => e.preventDefault()}
              onClick={(e) => { e.preventDefault(); undoNotes() }}
            >
              撤销
              <ShortcutBadge keys={['Ctrl', 'Z']} />
            </Button>
            <Button
              type="button"
              variant="ghost"
              size="sm"
              className="h-6 px-2"
              disabled={!canRedoNotes}
              onMouseDown={(e) => e.preventDefault()}
              onClick={(e) => { e.preventDefault(); redoNotes() }}
            >
              重做
              <ShortcutBadge keys={['Ctrl', 'Y']} />
            </Button>
            <span className="ml-auto text-muted-foreground">Ctrl+Enter 保存</span>
          </div>
        </div>
      ) : (
        <div
          className="min-h-[1.5rem] cursor-text text-xs"
          role="button"
          tabIndex={0}
          aria-label="编辑备注"
          onClick={() => setEditing(true)}
          onKeyDown={(e) => {
            if (e.key === 'Enter' || e.key === ' ') {
              e.preventDefault()
              setEditing(true)
            }
          }}
        >
          {notes || <span className="text-muted-foreground">点击添加备注...</span>}
        </div>
      )}
    </div>
  )
}
