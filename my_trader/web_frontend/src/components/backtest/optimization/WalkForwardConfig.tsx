import { useState, useEffect, useRef } from 'react'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Select } from '@/components/ui/select'
import type { WfDraft } from '../shared/types'
import { validateJsonDict } from '../shared/safeJsonParse'

interface WalkForwardConfigProps {
  draft: WfDraft
  onDraftChange: (d: WfDraft) => void
  disabled: boolean
  submitting: boolean
  onSubmit: () => void
}

/**
 * I1-076 (2026-08-17): 目标指标对齐后端白名单
 * backtest_optimization.py WF 端点仅接受 {sharpe_ratio, total_return_pct,
 * profit_factor, calmar_ratio}，旧选项 total_return/sortino_ratio/
 * max_drawdown/win_rate 提交必 400（4/6 选项死路）。
 */
const OBJECTIVE_OPTIONS = [
  { value: 'sharpe_ratio', label: 'Sharpe' },
  { value: 'total_return_pct', label: '累计收益' },
  { value: 'profit_factor', label: '盈利因子' },
  { value: 'calmar_ratio', label: 'Calmar' },
]

/**
 * I1-078 (2026-08-17): 移除 grid 采样器 —— 后端 _VALID_OPTUNA_SAMPLERS =
 * {TPE, RANDOM, CMAES, CMA_ES}，选「全网格」提交必 400。
 */
const SAMPLER_OPTIONS = [
  { value: '', label: '默认 (TPE)' },
  { value: 'random', label: '随机采样' },
  { value: 'tpe', label: 'TPE (Optuna)' },
  { value: 'cmaes', label: 'CMA-ES' },
]

// data_type 合法值选项已随 BUG-BT-F702 (R8 2026-08-19) 移除 —— 后端 WF 端点
// (/api/backtest/walkforward) 不消费 data_type（试验数据类型由策略注册表
// entry.data_type 决定），仅消费 data_source（留空 = load_data allow_synthetic=True
// 合成数据）。高级面板改为 data_source 文本输入。

/** I1-093: WF 总试验耗时粗估（单次回测按 15-30 秒中值 22s 计） */
function estimateWfMinutes(nSegments: number, nTrials: number): string {
  const total = Math.max(0, nSegments) * Math.max(0, nTrials)
  const low = Math.round((total * 15) / 60)
  const high = Math.round((total * 30) / 60)
  if (total <= 0) return '—'
  if (high < 60) return `${low}-${high} 分钟`
  if (high < 1440) return `${(low / 60).toFixed(1)}-${(high / 60).toFixed(1)} 小时`
  return `${(low / 1440).toFixed(1)}-${(high / 1440).toFixed(1)} 天`
}

/**
 * 数字输入受控字符串封装。
 *
 * 旧实现 `Number(e.target.value) || 0` 会把 "0." / "" 这类合法中间态吞成 0，
 * 用户输入 "0.5" 时按 "." 一瞬间 draft 就被改写成 0，导致输入体验断裂。
 *
 * 改造后：本地维护原始字符串，仅在 Number(val) 非 NaN 时同步到 draft；
 * "0." / "" / "-" 等中间态保留在输入框中，draft 暂不更新，等用户输完整再同步。
 *
 * ISS-004 修复 (2026-07-23): 受控同步 — initial 外部变更（克隆任务 / 重置表单）
 * 时重置本地文本；本地中间态视为未提交一律被外部值覆盖；已解析值与 initial
 * 一致时保留用户原文（如 "0.50" 不被改写为 "0.5"）。
 */
function useNumberInput(initial: number) {
  const [text, setText] = useState(String(initial))
  // ref 持有最新 text，使同步 effect 仅依赖 [initial] 且无需在 deps 中列 text；
  // 仅在值真正变化时才 setText，避免挂载期 no-op setState 触发 act 警告/多余调度。
  const textRef = useRef(text)
  useEffect(() => {
    textRef.current = text
  }, [text])
  useEffect(() => {
    const prev = textRef.current
    const isIntermediate = prev === '' || prev === '-' || prev === '.' || prev === '-.'
    const n = Number(prev)
    const next = isIntermediate || Number.isNaN(n) || n !== initial ? String(initial) : prev
    if (next !== prev) setText(next)
  }, [initial])
  return {
    text,
    /** 当字符串可解析为合法 number 时调用 onChange 同步到 draft，否则仅保留本地字符串 */
    sync: (val: string, onChange: (n: number) => void) => {
      setText(val)
      if (val === '' || val === '-' || val === '.' || val === '-.') return
      const n = Number(val)
      if (!Number.isNaN(n)) onChange(n)
    },
  }
}

export function WalkForwardConfig({
  draft, onDraftChange, disabled, submitting, onSubmit,
}: WalkForwardConfigProps) {
  // 4 个数字字段分别维护本地字符串态，允许 "0." / "" 等中间态不被吞成 0
  const totalDays = useNumberInput(draft.total_days)
  const nSegments = useNumberInput(draft.n_segments)
  const isOosRatio = useNumberInput(draft.is_oos_ratio)
  const nTrialsPerSegment = useNumberInput(draft.n_trials_per_segment)

  // ── 高级（可选）：fill_model / latency_model JSON 文本域 ──
  // 本地 text state 保留非法中间态，仅校验通过时同步 draft；
  // 非法 JSON 行内报错并禁用提交按钮。
  const [fillModelText, setFillModelText] = useState(draft.fill_model ?? '')
  const [fillModelError, setFillModelError] = useState<string | null>(null)
  const [latencyModelText, setLatencyModelText] = useState(draft.latency_model ?? '')
  const [latencyModelError, setLatencyModelError] = useState<string | null>(null)

  // GAP-2 (2026-07-23): 执行超时上限 timeout_sec (可选, [300, 86400])
  const [timeoutText, setTimeoutText] = useState(draft.timeout_sec != null ? String(draft.timeout_sec) : '')
  const [timeoutError, setTimeoutError] = useState<string | null>(null)
  const [prevTimeout, setPrevTimeout] = useState(draft.timeout_sec)
  if (prevTimeout !== draft.timeout_sec) {
    setPrevTimeout(draft.timeout_sec)
    setTimeoutText(draft.timeout_sec != null ? String(draft.timeout_sec) : '')
  }
  const onTimeoutChange = (v: string) => {
    setTimeoutText(v)
    const trimmed = v.trim()
    if (!trimmed) {
      setTimeoutError(null)
      onDraftChange({ ...draft, timeout_sec: undefined })
      return
    }
    const n = Number(trimmed)
    if (!Number.isInteger(n) || n < 300 || n > 86400) {
      setTimeoutError('超时上限需为 [300, 86400] 的整数秒')
      return
    }
    setTimeoutError(null)
    onDraftChange({ ...draft, timeout_sec: n })
  }
  // draft 外部变更 (克隆任务 / 重置表单) 时同步本地文本 — render 期间条件调整
  // (react.dev: adjusting state when a prop changes), 替代 effect 内同步 setState
  // (react-hooks/set-state-in-effect 门禁).
  const [prevFillModel, setPrevFillModel] = useState(draft.fill_model)
  if (prevFillModel !== draft.fill_model) {
    setPrevFillModel(draft.fill_model)
    setFillModelText(draft.fill_model ?? '')
  }
  const [prevLatencyModel, setPrevLatencyModel] = useState(draft.latency_model)
  if (prevLatencyModel !== draft.latency_model) {
    setPrevLatencyModel(draft.latency_model)
    setLatencyModelText(draft.latency_model ?? '')
  }

  const onFillModelChange = (v: string) => {
    setFillModelText(v)
    const err = validateJsonDict(v, 'fill_model')
    setFillModelError(err)
    if (err) return // 保留用户输入可见，不更新 draft
    const trimmed = v.trim()
    onDraftChange({ ...draft, fill_model: trimmed || undefined })
  }
  const onLatencyModelChange = (v: string) => {
    setLatencyModelText(v)
    const err = validateJsonDict(v, 'latency_model')
    setLatencyModelError(err)
    if (err) return
    const trimmed = v.trim()
    onDraftChange({ ...draft, latency_model: trimmed || undefined })
  }

  return (
    <div className="rounded-md border p-3 space-y-3">
      <h4 className="text-xs font-semibold">Walk-forward 配置</h4>

      <div className="grid grid-cols-2 gap-2">
        <div className="space-y-1.5">
          <label htmlFor="wf-total-days" className="text-[var(--bt-font-sm)] text-muted-foreground">总天数</label>
          {/* LOW-28 修复 (2026-07-16): 加 max 上限, 对齐后端 total_days ∈ [30, 3650]. */}
          {/* I1-084: UI/提交校验/后端三处口径收敛 —— 后端 total_days ∈ [30, 3650] */}
          <Input
            id="wf-total-days"
            type="number"
            min={30}
            max={3650}
            value={totalDays.text}
            // I1-324 (2026-08-17 盲核): 不在击键级 clamp —— 输入 "365" 时首键 "3"
            // 被 min 夹成 30、后续数字追加成 3065/3000，合法值被篡改。原值直写
            // draft，提交校验（useOptimizationController [30,3650]）兜底拦截。
            onChange={(e) => totalDays.sync(e.target.value, (n) => onDraftChange({ ...draft, total_days: n }))}
            disabled={disabled}
            className="h-7 text-xs"
          />
        </div>
        <div className="space-y-1.5">
          <label htmlFor="wf-n-segments" className="text-[var(--bt-font-sm)] text-muted-foreground">分段数</label>
          {/* I1-084: 对齐后端 n_segments ∈ [2, 24]（旧 UI 放宽至 50，25-50 点提交才报错） */}
          <Input
            id="wf-n-segments"
            type="number"
            min={2}
            max={24}
            value={nSegments.text}
            onChange={(e) => nSegments.sync(e.target.value, (n) => onDraftChange({ ...draft, n_segments: n }))}
            disabled={disabled}
            className="h-7 text-xs"
          />
        </div>
      </div>

      <div className="grid grid-cols-2 gap-2">
        <div className="space-y-1.5">
          <label htmlFor="wf-oos-ratio" className="text-[var(--bt-font-sm)] text-muted-foreground">OOS 比例</label>
          {/* LOW-11 修复 (2026-07-16): 提交校验要求 (0,1) 开区间, 原 min=0/max=1 允许输入 0/1 导致提交报错. */}
          {/* BUG-BT-F701 (R8 2026-08-19): min/max 对齐 hyperopt.walk_forward_optimize 硬校验
              [0.3, 0.9] —— 旧 [0.1, 0.95] 允许输入必失败值（提交后 job 必 FAILED）。 */}
          <Input
            id="wf-oos-ratio"
            type="number"
            min={0.3}
            max={0.9}
            step={0.05}
            value={isOosRatio.text}
            onChange={(e) => isOosRatio.sync(e.target.value, (n) => onDraftChange({ ...draft, is_oos_ratio: n }))}
            disabled={disabled}
            className="h-7 text-xs"
          />
        </div>
        <div className="space-y-1.5">
          <label htmlFor="wf-trials-per-segment" className="text-[var(--bt-font-sm)] text-muted-foreground">每段试验次数</label>
          {/* I1-084: 对齐后端 n_trials_per_segment ∈ [5, 200]（旧 UI 收紧至 100，101-200 合法值被拦） */}
          <Input
            id="wf-trials-per-segment"
            type="number"
            min={5}
            max={200}
            value={nTrialsPerSegment.text}
            onChange={(e) => nTrialsPerSegment.sync(e.target.value, (n) => onDraftChange({ ...draft, n_trials_per_segment: n }))}
            disabled={disabled}
            className="h-7 text-xs"
          />
        </div>
      </div>

      <div className="grid grid-cols-2 gap-2">
        <div className="space-y-1.5">
          <label htmlFor="wf-objective" className="text-[var(--bt-font-sm)] text-muted-foreground">目标指标</label>
          <Select
            id="wf-objective"
            options={OBJECTIVE_OPTIONS}
            value={draft.objective}
            onChange={(e) => onDraftChange({ ...draft, objective: e.target.value })}
            disabled={disabled}
          />
        </div>
        <div className="space-y-1.5">
          <label htmlFor="wf-sampler" className="text-[var(--bt-font-sm)] text-muted-foreground">采样器</label>
          <Select
            id="wf-sampler"
            options={SAMPLER_OPTIONS}
            value={draft.sampler}
            onChange={(e) => onDraftChange({ ...draft, sampler: e.target.value })}
            disabled={disabled}
          />
        </div>
      </div>

      {/* I1-093: 总试验数预估 —— n_segments × n_trials_per_segment 最高 24×200=4800 次试验，
          旧界面无任何量级提示（Grid 侧有 ETA 而 WF 缺失） */}
      <p data-testid="wf-trials-estimate" className="text-[var(--bt-font-xs)] text-muted-foreground">
        总试验数预估：{Math.max(0, draft.n_segments) * Math.max(0, draft.n_trials_per_segment)} 次
        （{draft.n_segments} 段 × 每段 {draft.n_trials_per_segment} 次；单次回测约 15-30 秒，
        预计 {estimateWfMinutes(draft.n_segments, draft.n_trials_per_segment)}）
      </p>

      {/* 高级（可选）：data_type / fill_model / latency_model，默认收起；
          留空 = 不传（后端默认 bar / 无成交模型 / 无延迟模型） */}
      <details className="rounded-md border border-border/60 p-2" data-testid="wf-advanced-panel">
        <summary className="cursor-pointer select-none text-[var(--bt-font-base)] text-muted-foreground">
          高级（可选）
        </summary>
        <div className="space-y-3 pt-2">
          <div className="space-y-1.5">
            <label htmlFor="wf-data-source" className="text-[var(--bt-font-sm)] text-muted-foreground">数据源 (CSV/Parquet 路径)</label>
            {/* BUG-BT-F702: 后端 WF 端点唯一消费的数据源键；留空 = 合成数据（明示语义） */}
            <Input
              id="wf-data-source"
              value={draft.data_source ?? ''}
              onChange={(e) => onDraftChange({ ...draft, data_source: e.target.value.trim() || undefined })}
              disabled={disabled}
              className="h-7 text-xs font-mono"
              placeholder="data/600000.parquet"
            />
            <p className="text-[var(--bt-font-xs)] text-muted-foreground">
              留空 = 合成数据（寻优结果仅用于算法验证，不可作生产评估）
            </p>
          </div>
          {/* GAP-2 (2026-07-23): 执行超时上限 */}
          <div className="space-y-1.5">
            <label htmlFor="wf-timeout" className="text-[var(--bt-font-sm)] text-muted-foreground">执行超时上限 (秒)</label>
            <Input
              id="wf-timeout"
              type="number"
              min={300}
              max={86400}
              value={timeoutText}
              onChange={(e) => onTimeoutChange(e.target.value)}
              disabled={disabled}
              className="h-7 text-xs"
              placeholder="留空=默认 1800"
            />
            {timeoutError ? (
              <p className="text-[var(--bt-font-sm)] text-destructive">{timeoutError}</p>
            ) : (
              <p className="text-[var(--bt-font-xs)] text-muted-foreground">范围 [300, 86400]，留空 = 默认 1800</p>
            )}
          </div>
          <div className="space-y-1.5">
            <label htmlFor="wf-fill-model" className="text-[var(--bt-font-sm)] text-muted-foreground">fill_model (JSON)</label>
            <textarea
              id="wf-fill-model"
              className="flex h-16 w-full rounded-md border border-input bg-background px-2.5 py-1.5 text-xs shadow-sm transition-colors placeholder:text-muted-foreground focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring disabled:cursor-not-allowed disabled:opacity-50 font-mono"
              value={fillModelText}
              onChange={(e) => onFillModelChange(e.target.value)}
              disabled={disabled}
              placeholder='{"prob_fill_on_limit":0.5}'
            />
            {fillModelError && (
              <p className="text-[var(--bt-font-sm)] text-destructive">{fillModelError}</p>
            )}
          </div>
          <div className="space-y-1.5">
            <label htmlFor="wf-latency-model" className="text-[var(--bt-font-sm)] text-muted-foreground">latency_model (JSON)</label>
            <textarea
              id="wf-latency-model"
              className="flex h-16 w-full rounded-md border border-input bg-background px-2.5 py-1.5 text-xs shadow-sm transition-colors placeholder:text-muted-foreground focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring disabled:cursor-not-allowed disabled:opacity-50 font-mono"
              value={latencyModelText}
              onChange={(e) => onLatencyModelChange(e.target.value)}
              disabled={disabled}
              placeholder='{"base_latency_ms":10}'
            />
            {latencyModelError && (
              <p className="text-[var(--bt-font-sm)] text-destructive">{latencyModelError}</p>
            )}
          </div>
        </div>
      </details>

      <Button
        size="sm"
        className="w-full"
        disabled={disabled || submitting || fillModelError !== null || latencyModelError !== null || timeoutError !== null}
        onClick={onSubmit}
      >
        {submitting ? '提交中...' : '启动 Walk-forward'}
      </Button>
    </div>
  )
}
