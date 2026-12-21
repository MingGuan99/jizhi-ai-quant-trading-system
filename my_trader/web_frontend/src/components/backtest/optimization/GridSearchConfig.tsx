import { useState, useEffect } from 'react'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Select } from '@/components/ui/select'
import type { GridDraft } from '../shared/types'
import { validateJsonDict } from '../shared/safeJsonParse'

interface GridSearchConfigProps {
  draft: GridDraft
  onDraftChange: (d: GridDraft) => void
  disabled: boolean
  submitting: boolean
  onSubmit: () => void
}

/**
 * I1-077 (2026-08-17): 目标指标键名对齐 metrics 规范键。
 * Grid 端点按 metrics.get(objective, 0.0) 取值，规范键为 total_return_pct /
 * max_drawdown_pct / win_rate_pct —— 旧键 total_return/max_drawdown/win_rate
 * 查不到恒得 0.0（热力图全平、best 任意、重要性「数据不足」的静默数据错误）。
 * 注意 max_drawdown_pct 为「越小越好」指标（前端展示侧已按方向排序/配色）。
 * I1-401 (2026-08-17 盲核): 移除 Sortino —— sortino_ratio 仅 NT analyzer 路径
 * 条件性产出、grid 打分无派生可算，保留会静默全零（后端白名单已同步移出）。
 */
const OBJECTIVE_OPTIONS = [
  { value: 'sharpe_ratio', label: 'Sharpe' },
  { value: 'total_return_pct', label: '累计收益' },
  { value: 'calmar_ratio', label: 'Calmar' },
  { value: 'max_drawdown_pct', label: '最大回撤' },
  { value: 'win_rate_pct', label: '胜率' },
  { value: 'profit_factor', label: '盈利因子' },
]

// data_type 合法值与后端 extras.py _VALID_DATA_TYPE 对齐 (实测 {"bar","tick","orderbook_deltas"})；
// 空值 = 不传，后端默认 bar
const DATA_TYPE_OPTIONS = [
  { value: '', label: '默认 (bar)' },
  { value: 'bar', label: 'bar' },
  { value: 'tick', label: 'tick' },
  { value: 'orderbook_deltas', label: 'orderbook_deltas' },
]

/** I1-079: 键序无关的稳定序列化（深等价判定用） */
function stableStringify(v: unknown): string {
  if (Array.isArray(v)) return `[${v.map(stableStringify).join(',')}]`
  if (v && typeof v === 'object') {
    const keys = Object.keys(v as Record<string, unknown>).sort()
    return `{${keys.map((k) => `${JSON.stringify(k)}:${stableStringify((v as Record<string, unknown>)[k])}`).join(',')}}`
  }
  return JSON.stringify(v) ?? 'null'
}

export function GridSearchConfig({
  draft, onDraftChange, disabled, submitting, onSubmit,
}: GridSearchConfigProps) {
  // 解析错误状态：JSON 解析失败时显示提示，不再静默吞掉
  const [parseError, setParseError] = useState<string | null>(null)
  // MED-11 修复 (2026-07-16): 此前 textarea value 直接绑定 JSON.stringify(draft.param_grid),
  // 解析失败时不更新 draft, value 立即回滚, 用户无法连续输入非法 JSON 中间态.
  // 改用本地 text state 维护原始字符串, 仅解析成功时同步到 draft.
  const [text, setText] = useState(() => JSON.stringify(draft.param_grid, null, 2))
  // 同步外部 draft 变化到 text (如 reset / 父组件重置 draft)
  // I1-079 (2026-08-17): ISS-004 式「等价保留」—— 本地 text 解析结果与外部
  // draft 深等价（键序无关）时不重写；旧实现每次合法输入都被 JSON.stringify
  // 美化重写，光标跳尾、缩进被改。
  useEffect(() => {
    try {
      if (stableStringify(JSON.parse(text)) === stableStringify(draft.param_grid)) return
    } catch {
      // 本地非法中间态：外部 draft 变化时仍以外部为准（重置场景）
    }
    setText(JSON.stringify(draft.param_grid, null, 2))
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [draft.param_grid])

  // ── 高级（可选）：fill_model / latency_model JSON 文本域 ──
  // 与 param_grid 同样的 MED-11 模式：本地 text state 保留非法中间态，
  // 仅校验通过时同步 draft；非法 JSON 行内报错并禁用提交按钮。
  const [fillModelText, setFillModelText] = useState(draft.fill_model ?? '')
  const [fillModelError, setFillModelError] = useState<string | null>(null)
  const [latencyModelText, setLatencyModelText] = useState(draft.latency_model ?? '')
  const [latencyModelError, setLatencyModelError] = useState<string | null>(null)

  // GAP-2 (2026-07-23): 执行超时 timeout_sec + 并发数 concurrency
  const [timeoutText, setTimeoutText] = useState(draft.timeout_sec != null ? String(draft.timeout_sec) : '')
  const [timeoutError, setTimeoutError] = useState<string | null>(null)
  const [concurrencyText, setConcurrencyText] = useState(draft.concurrency != null ? String(draft.concurrency) : '')
  const [concurrencyError, setConcurrencyError] = useState<string | null>(null)
  useEffect(() => { setTimeoutText(draft.timeout_sec != null ? String(draft.timeout_sec) : '') }, [draft.timeout_sec])
  useEffect(() => { setConcurrencyText(draft.concurrency != null ? String(draft.concurrency) : '') }, [draft.concurrency])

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
  const onConcurrencyChange = (v: string) => {
    setConcurrencyText(v)
    const trimmed = v.trim()
    if (!trimmed) {
      setConcurrencyError(null)
      onDraftChange({ ...draft, concurrency: undefined })
      return
    }
    const n = Number(trimmed)
    if (!Number.isInteger(n) || n < 1 || n > 16) {
      setConcurrencyError('并发数需为 [1, 16] 的整数')
      return
    }
    setConcurrencyError(null)
    onDraftChange({ ...draft, concurrency: n })
  }

  useEffect(() => {
    setFillModelText(draft.fill_model ?? '')
  }, [draft.fill_model])
  useEffect(() => {
    setLatencyModelText(draft.latency_model ?? '')
  }, [draft.latency_model])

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
      <h4 className="text-xs font-semibold">网格搜索配置</h4>

      <div className="space-y-1.5">
        <label htmlFor="grid-param-grid" className="text-[var(--bt-font-sm)] text-muted-foreground">参数网格 (JSON)</label>
        <textarea
          id="grid-param-grid"
          className="flex h-20 w-full rounded-md border border-input bg-background px-2.5 py-1.5 text-xs shadow-sm transition-colors placeholder:text-muted-foreground focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring disabled:cursor-not-allowed disabled:opacity-50 font-mono"
          value={text}
          onChange={(e) => {
            const v = e.target.value
            setText(v)
            // I1-333 (2026-08-17 盲核): 合法 JSON 但非对象（数组/字符串/数字）此前
            // 静默写入 draft，提交时才报「每个维度必须为非空数组」—— 与 fill/latency
            // 同口径行内校验，非法输入保留可见但不更新 draft
            const err = validateJsonDict(v, '参数网格')
            setParseError(err)
            if (err) return
            onDraftChange({ ...draft, param_grid: JSON.parse(v) as GridDraft['param_grid'] })
          }}
          disabled={disabled}
          placeholder='{"ma_short": [5, 10, 20], "ma_long": [30, 60, 120]}'
        />
        {parseError && (
          <p className="text-[var(--bt-font-sm)] text-destructive">{parseError}</p>
        )}
      </div>

      <div className="space-y-1.5">
        <label htmlFor="grid-objective" className="text-[var(--bt-font-sm)] text-muted-foreground">目标指标</label>
        <Select
          id="grid-objective"
          options={OBJECTIVE_OPTIONS}
          value={draft.objective}
          onChange={(e) => onDraftChange({ ...draft, objective: e.target.value })}
          disabled={disabled}
        />
        {/* I1-078: 采样器控件已移除 —— 后端 grid 端点不读 sampler（选 TPE/随机
            仍跑全网格，属误导性配置；WF 侧 sampler 白名单见 WalkForwardConfig） */}
      </div>

      {/* G-15 修复 (2026-07-17): data_type 选择器, 与 StepAdvanced 保持一致.
          此前 submitGrid 显式发 data_type: null, 用户无法对网格搜索指定 tick.
          2026-07-18 合并: 选项扩展至 orderbook_deltas, 空值=后端默认 bar (B3 口径). */}
      <div className="space-y-1.5">
        <label htmlFor="grid-data-type" className="text-xs text-muted-foreground">数据类型</label>
        <Select
          id="grid-data-type"
          options={DATA_TYPE_OPTIONS}
          value={draft.data_type ?? ''}
          onChange={(e) => onDraftChange({ ...draft, data_type: e.target.value || undefined })}
          disabled={disabled}
        />
        {draft.data_type === 'tick' && (
          <div className="space-y-0.5 rounded-md border border-amber-500/50 bg-amber-500/10 p-1.5 text-xs text-amber-600 dark:text-amber-400">
            <p>Tick 数据回测耗时较长，请确保数据已准备好</p>
            <p>Tick 级别回测对内存和计算资源要求较高</p>
          </div>
        )}
      </div>

      {/* I1-078 (2026-08-17): n_trials 输入移除 —— grid 端点跑全网格，试验数
          由 param_grid 组合数决定（旧控件与 ETA 提示基于无效 n_trials 误导）。
          ETA 改按实际组合数分档（单次回测 ≈ 15-30 秒）。 */}
      <p
        data-testid="grid-eta-hint"
        className="text-[var(--bt-font-xs)] text-muted-foreground"
      >
        {(() => {
          let combos = 1
          for (const vs of Object.values(draft.param_grid)) {
            combos *= Array.isArray(vs) ? vs.length : 0
          }
          if (combos <= 0) return '参数网格为空或含空维度'
          if (combos === 1) return '总组合数 1（等同单次回测，无需网格搜索）'
          if (combos <= 20) return `总组合数 ${combos}，预估耗时 < 10 分钟`
          if (combos <= 50) return `总组合数 ${combos}，预估耗时 10-30 分钟`
          if (combos <= 100) return `总组合数 ${combos}，预估耗时 30 分钟-1 小时`
          return `总组合数 ${combos}，预估耗时 1-2 小时 — 接近上限 200，建议拆分多次提交`
        })()}
      </p>

      {/* 高级（可选）：fill_model / latency_model，默认收起；
          留空 = 不传（后端默认无成交模型 / 无延迟模型）。
          data_type 已提升至上方常驻选择器 (G-15), 此处不再重复. */}
      <details className="rounded-md border border-border/60 p-2" data-testid="grid-advanced-panel">
        <summary className="cursor-pointer select-none text-[var(--bt-font-base)] text-muted-foreground">
          高级（可选）
        </summary>
        <div className="space-y-3 pt-2">
          {/* GAP-2 (2026-07-23): 执行超时 + 并发数 */}
          <div className="grid grid-cols-2 gap-2">
            <div className="space-y-1.5">
              <label htmlFor="grid-timeout" className="text-[var(--bt-font-sm)] text-muted-foreground">执行超时 (秒)</label>
              <Input
                id="grid-timeout"
                type="number"
                min={300}
                max={86400}
                value={timeoutText}
                onChange={(e) => onTimeoutChange(e.target.value)}
                disabled={disabled}
                className="h-7 text-xs"
                placeholder="留空=默认"
              />
              {timeoutError ? (
                <p className="text-[var(--bt-font-sm)] text-destructive">{timeoutError}</p>
              ) : (
                <p className="text-[var(--bt-font-xs)] text-muted-foreground">范围 [300, 86400]</p>
              )}
            </div>
            <div className="space-y-1.5">
              <label htmlFor="grid-concurrency" className="text-[var(--bt-font-sm)] text-muted-foreground">并发数</label>
              <Input
                id="grid-concurrency"
                type="number"
                min={1}
                max={16}
                value={concurrencyText}
                onChange={(e) => onConcurrencyChange(e.target.value)}
                disabled={disabled}
                className="h-7 text-xs"
                placeholder="留空=默认 4"
              />
              {concurrencyError ? (
                <p className="text-[var(--bt-font-sm)] text-destructive">{concurrencyError}</p>
              ) : (
                <p className="text-[var(--bt-font-xs)] text-muted-foreground">范围 [1, 16]，全局限流仍生效</p>
              )}
            </div>
          </div>
          <div className="space-y-1.5">
            <label htmlFor="grid-fill-model" className="text-[var(--bt-font-sm)] text-muted-foreground">fill_model (JSON)</label>
            <textarea
              id="grid-fill-model"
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
            <label htmlFor="grid-latency-model" className="text-[var(--bt-font-sm)] text-muted-foreground">latency_model (JSON)</label>
            <textarea
              id="grid-latency-model"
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
        disabled={disabled || submitting || parseError !== null || fillModelError !== null || latencyModelError !== null || timeoutError !== null || concurrencyError !== null}
        onClick={onSubmit}
      >
        {submitting ? '提交中...' : '提交网格搜索'}
      </Button>
    </div>
  )
}
