export type LocalBacktestTemplate = { id: string; name: string; draft: BacktestDraft; created_at: number }
/**
 * Stage 3 (2026-07-21): 提取自 BacktestPage.tsx 的草稿/策略/模板管理 hook.
 *
 * 职责:
 *  - draft 主回测草稿状态 + localStorage 持久化 (schema_version 校验)
 *  - strategies 策略列表加载 (mount 时拉一次, strategy_id ref 防重拉)
 *  - templates 策略模板列表加载
 *  - applyTemplateById 应用本地模板回填 draft
 *  - P2-6: draft 接入 useHistory，支持 Ctrl+Z/Y 撤销重做
 *
 * 提取自 BacktestPage.tsx L226-L350 + L447-L466 (2026-07-21 快照), 行为逐字保留.
 * T-P3-2 (2026-07-24): wfDraft / gridDraft 迁入寻优垂直 hook
 * （optimization/useOptimizationController）单一持有，本 hook 不再维护寻优草稿。
 */
import { useState, useEffect, useCallback, useRef } from 'react'
import { toast } from 'sonner'
import { useHistory } from '@/hooks/useHistory'
import type { BacktestDraft } from '../shared/types'
import { safeParse, safeWrite, hydrateFromTauriStore } from '../shared/storage'
import { LS_BACKTEST_DRAFT, LS_TEMPLATES } from '../shared/storageKeys'
import { getMarketplaceTemplates, fetchMarketplaceTemplate } from '../shared/backtestApi'
import { useMounted } from './useMounted'
import { useBacktestApi } from './useBacktestApi'
import type { MarketplaceTemplate } from '../shared/backtestMarketplaceApi'
import type { BacktestStrategyInfo } from '../shared/backtestDataService'

import { defaultDateRange, DEFAULT_SYMBOL } from '../shared/defaultDateRange'

const _defaultDates = defaultDateRange()

const DEFAULT_DRAFT: BacktestDraft = {
  strategy_id: '',
  symbol: DEFAULT_SYMBOL,
  start_date: _defaultDates.start_date,
  end_date: _defaultDates.end_date,
  initial_capital: 1_000_000,
  parameters: '{}',
  oms_type: 'NETTING',
  account_type: 'CASH',
  book_type: 'L1_MBP',
  currency: 'CNY',
}

export type BacktestTemplate = MarketplaceTemplate

export interface UseBacktestDraftsReturn {
  draft: BacktestDraft
  setDraft: React.Dispatch<React.SetStateAction<BacktestDraft>>
  /** P2-6: 撤销/重做草稿 */
  undoDraft: () => void
  redoDraft: () => void
  canUndoDraft: boolean
  canRedoDraft: boolean
  strategies: BacktestStrategyInfo[]
  strategiesLoading: boolean
  loadStrategies: () => Promise<void>
  templates: BacktestTemplate[]
  loadTemplates: () => Promise<void>
  applyTemplateById: (templateId: string) => void
}

export function useBacktestDrafts(): UseBacktestDraftsReturn {
  const {
    state: draft,
    set: setDraft,
    undo: undoDraft,
    redo: redoDraft,
    canUndo: canUndoDraft,
    canRedo: canRedoDraft,
    reset: resetDraft,
  } = useHistory<BacktestDraft>(() => safeParse(LS_BACKTEST_DRAFT, DEFAULT_DRAFT))
  const [strategies, setStrategies] = useState<BacktestStrategyInfo[]>([])
  const [strategiesLoading, setStrategiesLoading] = useState(false)
  const [templates, setTemplates] = useState<BacktestTemplate[]>([])

  const isMounted = useMounted()
  const { getStrategies } = useBacktestApi()

  // P3-1 (2026-07-23): Tauri 启动时从 plugin-store 水合草稿（浏览器 no-op）
  // 水合用 reset，避免污染撤销栈
  useEffect(() => {
    let cancelled = false
    void (async () => {
      const d = await hydrateFromTauriStore(LS_BACKTEST_DRAFT, DEFAULT_DRAFT)
      if (cancelled || !isMounted()) return
      // I1-032: 水合完成前用户已开始编辑（慢盘毫秒级窗口）时跳过 reset，
      // 避免覆盖用户早期输入（且不进撤销栈不可恢复）
      if (userEditedRef.current) return
      resetDraft(d)
    })()
    return () => { cancelled = true }
  }, [isMounted, resetDraft])

  useEffect(() => { safeWrite(LS_BACKTEST_DRAFT, draft) }, [draft])

  const strategyIdRef = useRef(draft.strategy_id)
  useEffect(() => { strategyIdRef.current = draft.strategy_id }, [draft.strategy_id])
  // I1-032: 用户编辑标记 —— 水合完成前用户已编辑时跳过覆盖。
  // 所有 UI 修改经 setDraft 路径（水合自身经 resetDraft 不置脏）；回调中写 ref
  // 合法，规避 render/effect 期写 ref 的 react-hooks 禁令。
  const userEditedRef = useRef(false)

  const loadStrategies = useCallback(async () => {
    setStrategiesLoading(true)
    try {
      const data = await getStrategies()
      if (!isMounted()) return
      if (data) {
        setStrategies(data)
        if (!strategyIdRef.current && data.length > 0) {
          setDraft((d) => ({ ...d, strategy_id: data[0].strategy_id }))
        }
      }
    } catch (e) {
      console.error('[useBacktestDrafts] loadStrategies 失败:', e)
      if (isMounted()) toast.error(`策略列表加载失败: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      if (isMounted()) setStrategiesLoading(false)
    }
  }, [isMounted, getStrategies, setDraft])

  const loadTemplates = useCallback(async () => {
    try {
      const data = await getMarketplaceTemplates()
      if (isMounted() && data) setTemplates(data)
    } catch (e) {
      // 后台加载类口径: console.warn 留痕, 不 toast 防刷屏 (模板列表非关键路径)
      console.warn('[useBacktestDrafts] loadTemplates 失败:', e)
    }
  }, [isMounted])

  const applyTemplateById = useCallback(async (templateId: string) => {
    try {
      const raw = localStorage.getItem(LS_TEMPLATES)
      if (raw) {
        const localTemplates: Array<LocalBacktestTemplate> = JSON.parse(raw)
        const found = localTemplates.find((t) => t.id === templateId) ?? localTemplates.find((t) => t.name === templateId)
        if (found?.draft) {
          setDraft({ ...DEFAULT_DRAFT, ...found.draft })
          toast.success(`已应用模板「${found.name}」`)
          return
        }
      }
      // I1-022R (2026-08-17 二轮盲核): 市场模板详情无 draft（to_dict 返回
      // params 参数 schema + 默认值）—— 旧实现按 draft 取键恒落「未找到该模板
      // 的完整配置」。按 IPC 附带的反向映射 strategy_id + params 默认值构造草稿：
      // 策略有 schema 时只保留 schema 内字段（防未知键被后端拒绝），
      // 无 schema（JSON 模式）时透传全部默认值。
      const { ok, data } = await fetchMarketplaceTemplate(templateId)
      if (ok && data?.strategy_id) {
        const strategyInfo = strategies.find((s) => s.strategy_id === data.strategy_id)
        const schemaFields = strategyInfo?.schema?.fields
          ? new Set(strategyInfo.schema.fields.map((f) => f.name))
          : null
        const defaults: Record<string, unknown> = {}
        for (const p of data.params ?? []) {
          if (!p || typeof p.name !== 'string') continue
          if (schemaFields && !schemaFields.has(p.name)) continue
          defaults[p.name] = p.default
        }
        setDraft({
          ...DEFAULT_DRAFT,
          strategy_id: data.strategy_id,
          parameters: JSON.stringify(defaults, null, 2),
        })
        toast.success(`已应用市场模板「${data.name ?? templateId}」默认参数（请确认标的/区间/资金）`)
      } else if (!ok) {
        // I1-207 (2026-08-17 盲核): 网络/5xx/403 故障被统一误报成「模板不完整」，
        // 用户无法区分服务故障与配置问题 —— 非 2xx 走服务错误文案
        toast.error('加载市场模板失败，请稍后重试')
      } else if (ok) {
        // 用户注册模板无注册策略映射 —— 不可一键应用，如实说明
        toast.info('该市场模板没有对应的可回测策略，无法一键应用（请手动配置或联系管理员登记映射）')
      } else {
        // I1-207 (2026-08-17 盲核): 网络/5xx/403 故障被统一误报成「模板不完整」，
        // 用户无法区分服务故障与配置问题 —— 非 2xx 走服务错误文案
        toast.error('加载市场模板失败，请稍后重试')
      }
    } catch {
      toast.error('读取模板失败')
    }
  }, [setDraft, strategies])

  // I1-032: 包装 setDraft 打用户编辑标记
  const setDraftMarkingEdit = useCallback<React.Dispatch<React.SetStateAction<BacktestDraft>>>(
    (next) => {
      // 事件驱动写 ref 是 React 官方允许的 ref 写入场景（非 render/effect 期）；
      // 本仓库 immutability 规则对「在 effect 中被读取的 ref」从严，此处定向豁免
      // eslint-disable-next-line react-hooks/immutability
      userEditedRef.current = true
      setDraft(next)
    },
    [setDraft],
  )

  return {
    draft,
    setDraft: setDraftMarkingEdit,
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
  }
}
