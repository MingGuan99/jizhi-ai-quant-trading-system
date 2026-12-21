/**
 * 20260725 收敛跟进：创建表单子组件 —— 自 ScheduledBacktestPanel 抽出。
 *
 * 职责（自面板原样搬迁，行为逐字保留）：
 *  - 表单状态（名称/cron/策略/标的/区间/资金/参数/seed 高级配置透传）
 *  - 挂载时按 seedJob 预填；无 seed 用 shared/defaultDateRange 动态近一年
 *  - 前端轻量校验（必填 + cron 5 段结构 + parameters JSON 合法性）
 *  - 提交 createSchedule 并诚实处理 403/非 200（E-P0-3 不假成功）
 *
 * 与面板的边界：面板持有列表/轮询/启停/删除/触发与 showForm；
 * 表单挂载即初始化（关闭即卸载，无需 resetForm），成功后经 onCreated 回调。
 */
import { useState, useCallback } from 'react'
import { Loader2 } from 'lucide-react'
import { toast } from 'sonner'
import { Button } from '@/components/ui/button'
import { cn } from '@/lib/utils'
import { createSchedule } from '../shared/backtestApi'
import type { BacktestJob } from '../shared/types'
import { extractScheduleConfigExtras } from '../shared/scheduleConfigExtras'
import { defaultDateRange, DEFAULT_SYMBOL } from '../shared/defaultDateRange'

// ─── Cron 预设 ─────────────────────────────────────────────────────────────────

const CRON_PRESETS: Array<{ label: string; value: string }> = [
  { label: '每天 08:00', value: '0 8 * * *' },
  { label: '每天 09:15', value: '15 9 * * *' },
  { label: '每天 18:00 (收盘后)', value: '0 18 * * *' },
  { label: '工作日 08:00 (周一至周五)', value: '0 8 * * 1-5' },
  { label: '每周一 08:00', value: '0 8 * * 1' },
  { label: '每月 1 日 08:00', value: '0 8 1 * *' },
  { label: '每 15 分钟', value: '*/15 * * * *' },
  { label: '每小时整点', value: '0 * * * *' },
]

// FE-04 修复 (2026-07-21): 旧正则用 [01]?\d|2[0-3] 统一所有 5 段, 日域只覆盖
// 0-19 (20-31 不被接受, "0 8 31 * *" 每月 31 号任务会被前端拒), 列表 \d+,\d+
// 只支持 2 元素 ("0 8 1,15,28 * *" 每月 1/15/28 日任务会被前端拒). 改为通用字段:
// 单值 / * / */N / a-b / a,b,c,...(N 元素). 范围校验交给后端 parse_cron
// (CronParseError), 前端只做 5 段结构 + 字元格式的轻量预检.
// BUG-BT-F703 (R8 2026-08-19): 再对齐后端 _parse_field 接受集 —— 旧正则漏三类
// 合法 Vixie 语法（后端均接受, 前端却报「格式不正确」拦死创建）:
//   1) 范围+步长 a-b/N（如 "1-30/5 * * * *"）
//   2) 单值+步长 N/S（如 "10/5 * * * *"）
//   3) 段内混合列表（如 "1-5,10"，后端 split(",") 后各 part 独立解析）
// 段模式改为 `\*|\d+(?:-\d+)?(?:/\d+)?`（* / N / a / a-b / * /N / a-b/N / N/S）
// 并允许逗号拼接任意上述元素。范围/步长数值合法性仍交后端兜底。
// 段模式：* / * /N / N / N-S / N/S / N-N/S（每个元素拼接时须用 (?: ) 包裹，
// 否则顶层 alternation 会把 \s+/, 前缀的作用域打散）
const CRON_FIELD = String.raw`\*(?:/\d+)?|\d+(?:-\d+)?(?:/\d+)?`
const CRON_RE = new RegExp(
  String.raw`^(?:${CRON_FIELD})(?:,(?:${CRON_FIELD}))*` +
  String.raw`(?:\s+(?:${CRON_FIELD})(?:,(?:${CRON_FIELD})*)*){4}$`,
)

export function isCronValid(expr: string): boolean {
  if (!expr || !expr.trim()) return false
  return CRON_RE.test(expr.trim())
}

// ─── 组件 ─────────────────────────────────────────────────────────────────────

export interface ScheduleCreateFormProps {
  /** C-P3-3: 从当前回测任务预填（无 seed 用动态默认值） */
  seedJob: BacktestJob | null
  isAdmin: boolean
  /** 创建成功：面板负责关表单 + 重新加载列表 */
  onCreated: () => void | Promise<void>
  /** 取消：面板负责关表单 */
  onCancel: () => void
}

export function ScheduleCreateForm({ seedJob, isAdmin, onCreated, onCancel }: ScheduleCreateFormProps) {
  // 表单状态（挂载即初始化；20260722 专项 P3-1：无 seed 默认区间用动态近一年）
  const [name, setName] = useState(() =>
    seedJob ? `${seedJob.strategy_id}-${seedJob.symbol}-定时` : '')
  const [cronExpression, setCronExpression] = useState('0 8 * * *')
  const [strategyId, setStrategyId] = useState(() => seedJob?.strategy_id ?? '')
  const [symbol, setSymbol] = useState(() => seedJob?.symbol ?? DEFAULT_SYMBOL)
  const [startDate, setStartDate] = useState(() =>
    seedJob?.start_date ?? defaultDateRange().start_date)
  const [endDate, setEndDate] = useState(() =>
    seedJob?.end_date ?? defaultDateRange().end_date)
  const [initialCapital, setInitialCapital] = useState(() =>
    String(seedJob?.initial_capital ?? 1_000_000))
  const [parameters, setParameters] = useState(() =>
    JSON.stringify(seedJob?.parameters ?? {}, null, 0))
  /** Q-P2-1: seed 任务高级配置（venue/fill/latency/data_*），创建时透传 */
  const [configExtras] = useState<Record<string, unknown>>(() =>
    seedJob ? extractScheduleConfigExtras(seedJob) : {})
  const [submitting, setSubmitting] = useState(false)

  const handleCreate = useCallback(async () => {
    if (!isAdmin) {
      toast.error('需要管理员权限')
      return
    }
    if (!name.trim()) {
      toast.error('请填写任务名称')
      return
    }
    if (!cronExpression.trim()) {
      toast.error('请填写 cron 表达式')
      return
    }
    if (!isCronValid(cronExpression)) {
      toast.error('cron 表达式格式不正确（需 5 段：分 时 日 月 周）')
      return
    }
    if (!strategyId.trim()) {
      toast.error('请填写 strategy_id')
      return
    }
    let params: Record<string, unknown>
    try {
      params = parameters.trim() ? JSON.parse(parameters) : {}
    } catch {
      toast.error('parameters 不是合法 JSON')
      return
    }
    // I1-368 (2026-08-17 盲核): I1-104 的「显式校验」仍是静默替换 —— 空输入
    // Number('')===0 通过后端 min_val=0 校验、静默创建 0 资金任务；负数/非数字
    // 静默变 100 万。改为显式报错阻断（默认值仅对「提交时未填写」场景提示确认）
    const initialCapitalRaw = initialCapital.trim()
    if (initialCapitalRaw === '') {
      toast.error('请填写初始资金')
      return
    }
    const initialCapitalNum = Number(initialCapitalRaw)
    if (!Number.isFinite(initialCapitalNum) || initialCapitalNum < 0) {
      toast.error('初始资金必须为非负数')
      return
    }
    setSubmitting(true)
    try {
      const body = {
        name: name.trim(),
        cron_expression: cronExpression.trim(),
        backtest_config: {
          strategy_id: strategyId.trim(),
          symbol: symbol.trim(),
          start_date: startDate,
          end_date: endDate,
          initial_capital: initialCapitalNum,
          parameters: params,
          // Q-P2-1: 透传 seed 高级字段，避免定时跑与 seed 任务配置漂移
          ...configExtras,
        },
      }
      // E-P0-3: fetchWithAuth 对 403 不抛错，必须检查 ApiResult.ok
      const res = await createSchedule(body)
      if (!res.ok) {
        toast.error(
          res.status === 403
            ? '创建失败：需要管理员权限'
            : `创建失败 (${res.status || '网络错误'})`,
        )
        return
      }
      toast.success('定时任务已创建')
      await onCreated()
    } catch (e) {
      toast.error('创建失败: ' + (e as Error).message)
    } finally {
      setSubmitting(false)
    }
  }, [
    isAdmin, name, cronExpression, strategyId, parameters, symbol,
    startDate, endDate, initialCapital, configExtras, onCreated,
  ])

  return (
    <div className="border-b bg-muted/30 p-3">
      <div className="grid grid-cols-2 gap-2 text-[var(--bt-font-sm)] md:grid-cols-3">
        <div className="flex flex-col gap-1">
          <label htmlFor="sched-name" className="text-muted-foreground">任务名称 *</label>
          <input
            id="sched-name"
            className="h-7 rounded border border-input bg-background px-2 text-[var(--bt-font-sm)]"
            value={name}
            onChange={(e) => setName(e.target.value)}
            placeholder="如: 每日均线策略回归"
          />
        </div>
        <div className="flex flex-col gap-1 md:col-span-2">
          <label htmlFor="sched-cron" className="text-muted-foreground">Cron 表达式 * (分 时 日 月 周)</label>
          <div className="flex items-center gap-1.5">
            <input
              id="sched-cron"
              className={cn(
                'h-7 flex-1 rounded border bg-background px-2 font-mono text-[var(--bt-font-sm)]',
                isCronValid(cronExpression) ? 'border-input' : 'border-destructive'
              )}
              value={cronExpression}
              onChange={(e) => setCronExpression(e.target.value)}
              placeholder="0 8 * * *"
            />
            <select
              className="h-7 rounded border border-input bg-background px-1 text-xs"
              value={cronExpression}
              onChange={(e) => setCronExpression(e.target.value)}
              aria-label="Cron 预设"
            >
              {CRON_PRESETS.map((p) => (
                <option key={p.value} value={p.value}>{p.label}</option>
              ))}
            </select>
          </div>
        </div>
        <div className="flex flex-col gap-1">
          <label htmlFor="sched-strategy-id" className="text-muted-foreground">strategy_id *</label>
          <input
            id="sched-strategy-id"
            className="h-7 rounded border border-input bg-background px-2 font-mono text-[var(--bt-font-sm)]"
            value={strategyId}
            onChange={(e) => setStrategyId(e.target.value)}
            placeholder="如: my_ema_cross"
          />
        </div>
        <div className="flex flex-col gap-1">
          <label htmlFor="sched-symbol" className="text-muted-foreground">symbol</label>
          <input
            id="sched-symbol"
            className="h-7 rounded border border-input bg-background px-2 font-mono text-[var(--bt-font-sm)]"
            value={symbol}
            onChange={(e) => setSymbol(e.target.value)}
          />
        </div>
        <div className="flex flex-col gap-1">
          <label htmlFor="sched-initial-capital" className="text-muted-foreground">initial_capital</label>
          <input
            id="sched-initial-capital"
            className="h-7 rounded border border-input bg-background px-2 text-[var(--bt-font-sm)]"
            value={initialCapital}
            onChange={(e) => setInitialCapital(e.target.value)}
          />
        </div>
        <div className="flex flex-col gap-1">
          <label htmlFor="sched-start-date" className="text-muted-foreground">start_date</label>
          <input
            id="sched-start-date"
            className="h-7 rounded border border-input bg-background px-2 text-[var(--bt-font-sm)]"
            value={startDate}
            onChange={(e) => setStartDate(e.target.value)}
          />
        </div>
        <div className="flex flex-col gap-1">
          <label htmlFor="sched-end-date" className="text-muted-foreground">end_date</label>
          <input
            id="sched-end-date"
            className="h-7 rounded border border-input bg-background px-2 text-[var(--bt-font-sm)]"
            value={endDate}
            onChange={(e) => setEndDate(e.target.value)}
          />
        </div>
        <div className="flex flex-col gap-1 md:col-span-3">
          <label htmlFor="sched-parameters" className="text-muted-foreground">parameters (JSON)</label>
          <textarea
            id="sched-parameters"
            className="h-12 rounded border border-input bg-background px-2 py-1 font-mono text-[var(--bt-font-sm)]"
            value={parameters}
            onChange={(e) => setParameters(e.target.value)}
          />
        </div>
      </div>
      <div className="mt-2 flex items-center gap-1.5">
        <Button size="sm" className="h-7 px-3 text-[var(--bt-font-sm)]" onClick={() => { void handleCreate() }} disabled={submitting || !isAdmin}>
          {submitting ? <Loader2 className="mr-1 h-3 w-3 animate-spin" /> : null}
          创建
        </Button>
        <Button variant="ghost" size="sm" className="h-7 px-3 text-[var(--bt-font-sm)]" onClick={onCancel}>
          取消
        </Button>
        <span className="ml-auto text-xs text-muted-foreground">
          预设: {CRON_PRESETS.find((p) => p.value === cronExpression)?.label || '自定义'}
        </span>
      </div>
    </div>
  )
}
