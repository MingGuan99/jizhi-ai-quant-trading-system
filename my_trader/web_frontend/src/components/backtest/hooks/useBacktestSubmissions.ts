import type { LocalBacktestTemplate } from './useBacktestDrafts'
/**
 * Stage 3 (2026-07-21): 提取自 BacktestPage.tsx 的提交链路 hook.
 *
 * 职责:
 *  - submitBacktest: 单次回测提交 (含 catalog 预检 + /api/backtest/run + 状态码分流)
 *  - submitBacktestWith / rerunBacktest: 模板一键重跑 / 任务重跑
 *  - setBaseline: 设置基线
 *  - submitting 状态
 *  - (T-P3-2: submitWalkforward / submitGrid 已迁入 optimization/useOptimizationController)
 *
 * 提取自 BacktestPage.tsx L580-L900 (2026-07-21 快照), 行为逐字保留:
 *  - 校验顺序与提示文案不变
 *  - venue_config 7 字段打包口径 (oms_type/account_type/book_type/base_currency/
 *    commission_rate/slippage/stamp_tax) 与后端 _validate_venue_config 对齐
 *  - 401/403/502 状态码友好提示
 *  - mountedRef 守卫卸载后状态更新
 */
import { useState, useCallback } from 'react'
import { toast } from 'sonner'
import type { BacktestJob } from '../shared/types'
import { buildUniverseWireValue } from '../shared/universeApi'
import type { BacktestDraft } from '../shared/types'
import { LS_TEMPLATES } from '../shared/storageKeys'
import { validateWizardDates } from '../config-wizard/wizardDateValidation'
import { useMounted } from './useMounted'
import { useBacktestApi } from './useBacktestApi'

/** B3 修复 (2026-07-18): 解析 Grid/WF draft 的可选 JSON 配置 (fill_model / latency_model). */
export function parseModelJson(text: string | undefined): Record<string, unknown> | undefined {
  if (!text) return undefined
  try {
    const v: unknown = JSON.parse(text)
    if (v && typeof v === 'object' && !Array.isArray(v)) return v as Record<string, unknown>
  } catch {
    // 兜底省略该键
  }
  return undefined
}

/**
 * S-01 修复 (2026-07-22): 提取公共 venue_config 构建函数，消除 submitWalkforward 和 submitGrid 中的重复代码.
 * T-P3-2 (2026-07-24): export 供寻优垂直 hook（useOptimizationController）复用同一打包口径。
 */
export function buildVenueConfig(draft: BacktestDraft): Record<string, unknown> {
  // C-02 收敛 (2026-08-08): 缺省费率对齐权威源 python/configs/commission.py
  // DEFAULT_COMMISSION_RATE=0.00025 / DEFAULT_STAMP_TAX_RATE=0.0005
  // (后端对缺省键传 None → 零费率, 故前端必须显式对齐数值, 不能省键)。
  // slippage 缺省 0.001 无 CommissionManager 权威源, 维持原值。
  return {
    oms_type: draft.oms_type,
    account_type: draft.account_type,
    book_type: draft.book_type,
    base_currency: draft.currency,
    commission_rate: draft.commission_rate ?? 0.00025,
    slippage: draft.slippage ?? 0.001,
    stamp_tax: draft.stamp_tax ?? 0.0005,
  }
}

/**
 * GAP-08：所有回测编排入口共用的 NT 高级字段映射。
 *
 * 单次回测、Grid 和 Walk-forward 必须使用同一份映射；否则向导里已配置的
 * 条件单/仓位/额外 venue 只会在单次回测生效，优化入口会静默丢字段。
 */
export function buildAdvancedBacktestFields(
  draft: BacktestDraft,
): Record<string, unknown> {
  const fields: Record<string, unknown> = {}
  if (draft.sizing_method) fields.sizing_method = draft.sizing_method
  if (draft.sizing_params && Object.keys(draft.sizing_params).length > 0) {
    fields.sizing_params = draft.sizing_params
  }
  if (draft.extra_venues && draft.extra_venues.length > 0) {
    fields.extra_venues = draft.extra_venues.map((venue) => ({
      ...venue,
      base_currency: venue.currency,
    }))
  }
  const conditionalOrders = (draft.conditional_orders ?? [])
    .map((o) => {
      const wire: Record<string, unknown> = { id: o.id, type: o.type }
      if (o.side !== undefined) wire.side = o.side
      if (o.quantity !== undefined) wire.quantity = o.quantity
      if (o.quantity_percentage !== undefined) wire.quantity_percentage = o.quantity_percentage
      if (o.trigger_price !== undefined) wire.trigger_price = o.trigger_price
      if (o.trigger_percentage !== undefined) wire.trigger_percentage = o.trigger_percentage
      if (o.order_price !== undefined) wire.order_price = o.order_price
      if (o.order_percentage !== undefined) wire.order_percentage = o.order_percentage
      if (o.active_on_open !== undefined) wire.active_on_open = o.active_on_open
      return wire
    })
    .filter((wire) => Object.keys(wire).length > 2)
  if (conditionalOrders.length > 0) fields.conditional_orders = conditionalOrders
  return fields
}

/**
 * D2 防御 (2026-08-06): 剔除提交参数中的空值键 (空串/纯空白串/null/undefined).
 *
 * 向导动态表单默认会把全部 schema 字段以空串提交 (含 strategy_id=""/
 * order_id_tag=""), 空值进入后端 config 构造会触发 NT StrategyId Rust panic
 * 打崩回测子进程。这里在提交载荷构造处一律剔除。
 *
 * 语义纪律: 0 / false / 非空字符串 / 数组 / 对象等合法值必须原样保留。
 */
export function stripEmptyParamValues(
  params: Record<string, unknown> | null | undefined,
): Record<string, unknown> {
  if (!params || typeof params !== 'object') return {}
  const out: Record<string, unknown> = {}
  for (const [k, v] of Object.entries(params)) {
    if (v === null || v === undefined) continue
    if (typeof v === 'string' && v.trim() === '') continue
    out[k] = v
  }
  return out
}

/**
 * S-01 修复 (2026-07-22): 提取公共请求体构建函数，消除 submitBacktest 与 submitBacktestWith 的重复代码.
 * D2 防御 (2026-08-06): parameters 与 strategies[].parameters 统一过 stripEmptyParamValues,
 * 空串键不进提交载荷。
 */
export function buildBacktestRequestBody(draft: BacktestDraft, params: Record<string, unknown>): Record<string, unknown> {
  const venue_config = buildVenueConfig(draft)
  const body: Record<string, unknown> = {
    strategy_id: draft.strategy_id,
    symbol: draft.symbol,
    start_date: draft.start_date,
    end_date: draft.end_date,
    initial_capital: draft.initial_capital,
    parameters: stripEmptyParamValues(params),
    venue_config,
  }
  const isMultiStrategy = draft.strategies && draft.strategies.length > 1
  if (isMultiStrategy) {
    body.strategies = draft.strategies!.map((s) => ({
      strategy_id: s.strategy_id,
      // I1-036: 后端 _validate_strategies 要求每项带 instrument_id/symbol（二选一）。
      // I1-241 (2026-08-17 盲核): entries 的 symbol 是 step0 多选时的快照，step1 改
      // 标的后不会同步 —— 向导为单一标的模型，以 draft.symbol 为权威，条目值仅兜底。
      symbol: draft.symbol?.trim() || s.symbol?.trim() || '',
      parameters: (() => { try { return stripEmptyParamValues(JSON.parse(s.parameters || '{}')) } catch { return {} } })(),
    }))
  }
  if (draft.instrument_mode === 'universe' && draft.universe) {
    body.universe = {
      type: draft.universe.type,
      value: buildUniverseWireValue(draft.universe),
      ...(draft.universe.max_size != null ? { max_size: draft.universe.max_size } : {}),
    }
  }
  if (draft.data_type) body.data_type = draft.data_type
  const dataSource = draft.data_source?.trim()
  if (dataSource) body.data_source = dataSource
  // GAP-08：高级参数由 API 校验后透传到 NT BacktestEngine。
  // 空值不发送，避免旧草稿把未配置能力误判为显式请求。
  Object.assign(body, buildAdvancedBacktestFields(draft))
  body.fill_price_mode = draft.fill_price_mode || 'close'
  body.adjust_mode = draft.adjust_mode || 'none'
  // 2026-08-04 datadir 改造: data_period 透传（仅选中周期时发送; 默认不传,
  // 后端维持 legacy 行为）
  if (draft.data_period) body.data_period = draft.data_period
  if (draft.exec_algorithms && draft.exec_algorithms.length > 0) {
    body.exec_algorithms = draft.exec_algorithms
  }
  return body
}

/**
 * PR-4 修复 2 (2026-08-04): 提取 FastAPI 风格错误体中的 detail 供 toast 展示.
 *
 * FastAPI HTTPException → {detail: string}; RequestValidationError →
 * {detail: [{loc, msg, type}, ...]}。数组时拼接 loc 路径与 msg;
 * 超长截断到 200 字符 (toast 可读性)。解析失败返回空串 (调用方回退通用文案).
 */
export function extractFastApiDetail(data: unknown): string {
  if (!data || typeof data !== 'object') return ''
  const detail = (data as { detail?: unknown }).detail
  let text = ''
  if (typeof detail === 'string') {
    text = detail
  } else if (Array.isArray(detail)) {
    text = detail
      .map((item) => {
        if (typeof item === 'string') return item
        if (item && typeof item === 'object') {
          const it = item as { loc?: unknown; msg?: unknown }
          const loc = Array.isArray(it.loc)
            ? it.loc.map((x) => String(x)).filter((s) => s && s !== 'body').join('.')
            : ''
          const msg = typeof it.msg === 'string' ? it.msg : ''
          if (loc && msg) return `${loc}: ${msg}`
          return msg || loc
        }
        return String(item)
      })
      .filter(Boolean)
      .join('; ')
  }
  if (text.length > 200) text = `${text.slice(0, 200)}…`
  return text
}

/**
 * I1-028 (2026-08-17): 提交类入口共用的失败提示 —— 状态码分流 + FastAPI detail
 * 展示（与 submitBacktest 主入口口径一致；submitBacktestWith/rerunBacktest
 * 旧实现一律笼统「重新运行失败」，400 校验原因不可见）。
 */
function toastApiSubmitFailure(
  actionLabel: string,
  res: { ok: boolean; status: number; data: unknown },
): void {
  if (res.status === 403) {
    toast.error(`${actionLabel}失败: 需要管理员权限 (回测提交仅限 admin 角色)`)
  } else if (res.status === 502) {
    toast.error(`${actionLabel}失败: Engine 离线或 IPC 转发失败 (502)`)
  } else {
    const detail = extractFastApiDetail(res.data)
    toast.error(detail ? `${actionLabel}失败: ${detail}` : `${actionLabel}失败`)
  }
}

function saveDraftAsTemplate(name: string, draft: BacktestDraft): void {
  try {
    const raw = localStorage.getItem(LS_TEMPLATES)
    const templates: Array<LocalBacktestTemplate> = raw ? JSON.parse(raw) : []
    const newTemplate = {
      id: crypto.randomUUID?.() ?? `${Date.now()}-${Math.random().toString(36).slice(2, 9)}`,
      name,
      draft: { ...draft },
      created_at: Date.now(),
    }
    templates.unshift(newTemplate)
    localStorage.setItem(LS_TEMPLATES, JSON.stringify(templates))
    window.dispatchEvent(new CustomEvent('bt-templates-changed'))
  } catch {
    // 静默失败
  }
}

export interface UseBacktestSubmissionsOptions {
  draft: BacktestDraft
  loadJobs: () => void | Promise<void>
}

export interface UseBacktestSubmissionsReturn {
  /** C-P1-1: true=成功（向导可关），false=校验/HTTP 失败 */
  submitBacktest: () => Promise<boolean>
  /**
   * L-4 R8 修复 (2026-07-21): 使用指定 draft 提交回测 (用于 "一键重新运行" 模板).
   * 不修改当前 draft state, 直接用 override 构造请求体.
   */
  submitBacktestWith: (override: BacktestDraft) => Promise<void>
  rerunBacktest: (job: BacktestJob) => Promise<void>
  setBaseline: (jobId: string, strategyId: string) => Promise<void>
  submitting: boolean
}

/**
 * 提取自 BacktestPage.tsx 的回测提交链路.
 *
 * 校验顺序、提示文案、venue_config 打包口径与原 BacktestPage 内联实现逐字一致,
 * 行为零漂移. 见 BacktestPage.tsx L580-L900 (2026-07-21 快照).
 * T-P3-2 (2026-07-24): submitWalkforward / submitGrid 迁入寻优垂直 hook
 * （optimization/useOptimizationController），本 hook 只保留主回测提交链路。
 */
export function useBacktestSubmissions({
  draft,
  loadJobs,
}: UseBacktestSubmissionsOptions): UseBacktestSubmissionsReturn {
  const [submitting, setSubmitting] = useState(false)

  const isMounted = useMounted()
  const {
    browseCatalog,
    submitBacktest: apiSubmitBacktest,
    setBaseline: apiSetBaseline,
  } = useBacktestApi()

  // ── Submit backtest ─────────────────────────────────────────────────────────
  /** C-P1-1: 返回 true 仅表示提交成功（供 ConfigWizard 决定是否关闭） */
  const submitBacktest = useCallback(async (): Promise<boolean> => {
    // I1-026: 主入口补 in-flight 守卫 —— 与 submitBacktestWith/rerunBacktest 的
    // F2 防重复口径对齐；此前快速双击（re-render 前）或确认页 Enter 可并发两次 POST
    if (submitting) return false
    if (!draft.start_date || !draft.end_date) {
      toast.error('请填写开始日期和结束日期')
      return false
    }
    if (draft.end_date < draft.start_date) {
      toast.error('结束日期不能早于开始日期')
      return false
    }
    // I1-249 (2026-08-17 盲核): 克隆重跑等 initialStep=4 路径直达确认页、绕过
    // canProceed case2 的日期闸口 —— 提交层复用权威校验补「格式/≤10000 天」
    // （顺序已在上方检查，过滤其重复消息；后端仅查格式与顺序；同日 T0 已随
    // BUG-BT-F401 放行，对齐后端只拦 start > end 的口径）
    const domainError = validateWizardDates(draft.start_date, draft.end_date)
      .find((m) => m !== '开始日期不能晚于结束日期')
    if (domainError) {
      toast.error(domainError)
      return false
    }
    if (!Number.isFinite(draft.initial_capital) || draft.initial_capital <= 0) {
      toast.error('初始资金必须为正数')
      return false
    }
    const isMultiStrategy = draft.strategies && draft.strategies.length > 1
    // I1-245 (2026-08-17 盲核): strategies 残留 1 条（多选 toggle 减到只剩 1 后
    // 跳确认页提交）会静默回退单策略路径跑 draft.strategy_id —— 不一致状态显式拦截
    if (draft.strategies && draft.strategies.length === 1) {
      toast.error('多策略并发至少需要 2 个策略（草稿残留 1 条多选记录，请回到策略步重选或退出多选）')
      return false
    }
    // D2 防御 (2026-08-06): strategy_id 必须非空 (trim 后) 才可提交 ——
    // 空 strategy_id 会在 Engine 侧触发 NT StrategyId Rust panic。
    if (!isMultiStrategy && !draft.strategy_id.trim()) {
      toast.error('请选择策略')
      return false
    }
    let params: Record<string, unknown>
    try {
      params = JSON.parse(draft.parameters || '{}')
    } catch {
      toast.error('参数 JSON 格式错误')
      return false
    }

    setSubmitting(true)
    try {
      try {
        // F-P3-9: universe 模式预检代表标的（custom 取首个 symbol），单票仍用 draft.symbol
        let catalogSymbol = draft.symbol
        if (draft.instrument_mode === 'universe' && draft.universe) {
          if (draft.universe.type === 'custom') {
            const first = draft.universe.value.split(/[,，\s]+/).map((s) => s.trim()).find(Boolean)
            if (first) catalogSymbol = first
          }
        }
        const cat = await browseCatalog(catalogSymbol)
        if (cat) {
          // I1-025: 后端 catalog_browse 返回 {symbol,date,files}，无 symbols 字段 ——
          // 旧条件 cat.symbols !== undefined 恒 false，告警永不触发。改按 files 判空。
          const fileCount = Array.isArray(cat.files) ? cat.files.length : 0
          if (fileCount === 0) {
            toast.warning(`未找到 ${catalogSymbol} 的历史数据，回测可能失败或使用合成数据`)
          }
        }
      } catch {
        // catalog 接口不可用时不阻塞提交（非关键路径）
      }

      const body = buildBacktestRequestBody(draft, params)
      // S-P2-1 / S-02: 经 useBacktestApi.submitBacktest（内部 submitBacktestRaw），
      // 不吞网络错误；!ok 时按 status 分流.
      const res = await apiSubmitBacktest(body)
      if (!res.ok) {
        if (isMounted()) {
          if (res.status === 403) {
            toast.error('提交失败: 需要管理员权限 (回测提交仅限 admin 角色)')
          } else if (res.status === 502) {
            toast.error('提交失败: Engine 离线或 IPC 转发失败 (502)')
          } else {
            // PR-4 修复 2: 展示后端 detail (400 校验错误等), 帮用户自助纠错
            const detail = extractFastApiDetail(res.data)
            toast.error(detail ? `提交失败: ${detail}` : '提交失败')
          }
        }
        return false
      }
      const submitRes = res.data
      if (!submitRes) {
        if (isMounted()) toast.error('提交失败')
        return false
      }
      if (isMounted()) {
        toast.success(`回测任务已提交: ${submitRes.job_id}`, {
          action: {
            label: '保存为模板',
            onClick: () => {
              const name = `${draft.strategy_id}-${draft.symbol}-${draft.start_date}`
              saveDraftAsTemplate(name, draft)
              toast.success(`模板「${name}」已保存`)
            },
          },
        })
        void loadJobs()
      }
      return true
    } catch (e) {
      if (isMounted()) toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
      return false
    } finally {
      if (isMounted()) setSubmitting(false)
    }
  }, [submitting, draft, loadJobs, browseCatalog, apiSubmitBacktest, isMounted])

  /**
   * L-4 R8 修复 (2026-07-21): 使用指定 draft 直接提交回测.
   *
   * 用于 ConfigTemplateManager 的 "一键重新运行" 按钮:
   *   - 不修改当前 draft state (避免污染正在编辑的草稿)
   *   - 直接基于模板的 draft 构造请求体并提交
   *   - 与 submitBacktest 共享相同的请求体构造逻辑
   */
  const submitBacktestWith = useCallback(async (override: BacktestDraft) => {
    // F2 (2026-08-05): 防重复提交 — 与 submitBacktest 的 submitting 防抖口径一致,
    // 提交进行中时直接早退, 避免模板一键重跑入口重复触发 /api/backtest/run.
    if (submitting) return
    if (!override.start_date || !override.end_date) {
      toast.error('模板缺少开始/结束日期，无法重新运行')
      return
    }
    // I1-034: 补日期顺序校验 —— 与主入口 submitBacktest 同款（旧实现后端 400 兜底
    // 但前端只显示笼统「重新运行失败」）
    if (override.end_date < override.start_date) {
      toast.error('模板结束日期早于开始日期，无法重新运行')
      return
    }
    if (!override.strategy_id) {
      toast.error('模板缺少策略 ID，无法重新运行')
      return
    }
    if (!Number.isFinite(override.initial_capital) || override.initial_capital <= 0) {
      toast.error('模板初始资金无效')
      return
    }
    let params: Record<string, unknown>
    try {
      params = JSON.parse(override.parameters || '{}')
    } catch {
      toast.error('模板参数 JSON 格式错误')
      return
    }
    setSubmitting(true)
    try {
      const body = buildBacktestRequestBody(override, params)
      const submitRes = await apiSubmitBacktest(body)
      if (!submitRes.ok) {
        if (isMounted()) {
          // I1-028: 复用主入口的 detail 提取 + 状态码分流（旧实现一律「重新运行失败」）
          toastApiSubmitFailure('重新运行', submitRes)
        }
        return
      }
      if (isMounted() && submitRes.data) {
        toast.success(`模板已重新运行: ${submitRes.data.job_id}`)
        void loadJobs()
      }
    } catch (e) {
      if (isMounted()) toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      if (isMounted()) setSubmitting(false)
    }
  }, [submitting, loadJobs, apiSubmitBacktest, isMounted])

  // ── Rerun backtest (P2-9: 配置复现) ─────────────────────────────────────────
  const rerunBacktest = useCallback(async (job: BacktestJob) => {
    // F2 (2026-08-05): 防重复提交 — 与 submitBacktest 的 submitting 防抖口径一致,
    // 提交进行中时直接早退, 避免任务重跑入口重复触发 /api/backtest/run.
    if (submitting) return
    setSubmitting(true)
    try {
      const body: Record<string, unknown> = {
        strategy_id: job.strategy_id,
        symbol: job.symbol,
        start_date: job.start_date,
        end_date: job.end_date,
        initial_capital: job.initial_capital,
        // D2 防御 (2026-08-06): 历史 job 可能携带空串参数 (旧版前端提交),
        // 重跑时同样剔除空值键。
        parameters: stripEmptyParamValues(job.parameters || {}),
      }
      if (job.venue_config) body.venue_config = job.venue_config
      if (job.data_type) body.data_type = job.data_type
      if (job.data_source) body.data_source = job.data_source
      if (job.universe) body.universe = job.universe
      if (job.strategies) body.strategies = job.strategies
      // I1-021 (2026-08-17): 「配置复现」回传后端持久化的全部高级字段 ——
      // 旧实现丢失 fill_price_mode/adjust_mode/data_period/exec_algorithms/
      // per_venue_configs，next_open/复权/非默认周期的 job 重跑后静默回落默认，
      // 结果不同且无提示，误导「复现」。
      if (job.fill_price_mode) body.fill_price_mode = job.fill_price_mode
      if (job.adjust_mode) body.adjust_mode = job.adjust_mode
      if (job.data_period) body.data_period = job.data_period
      if (job.exec_algorithms) body.exec_algorithms = job.exec_algorithms
      if (job.per_venue_configs) body.per_venue_configs = job.per_venue_configs

      const submitRes = await apiSubmitBacktest(body)
      if (!submitRes.ok) {
        if (isMounted()) {
          // I1-028: detail 提取 + 状态码分流（同主入口口径）
          toastApiSubmitFailure('重新运行', submitRes)
        }
        return
      }
      if (isMounted() && submitRes.data) {
        toast.success(`回测任务已重新提交: ${submitRes.data.job_id}`)
        void loadJobs()
      }
    } catch (e) {
      if (isMounted()) toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      if (isMounted()) setSubmitting(false)
    }
  }, [submitting, loadJobs, apiSubmitBacktest, isMounted])

  const setBaseline = useCallback(async (jobId: string, strategyId: string) => {
    try {
      const ok = await apiSetBaseline(jobId, strategyId)
      if (ok) toast.success('已设为基线')
      else toast.error('设置基线失败')
    } catch (e) {
      toast.error(`设置基线失败: ${e instanceof Error ? e.message : String(e)}`)
    }
  }, [apiSetBaseline])

  return {
    submitBacktest,
    submitBacktestWith,
    rerunBacktest,
    setBaseline,
    submitting,
  }
}
