import { useState, useEffect, useCallback, useMemo } from 'react'
import { Loader2, RefreshCw, AlertTriangle } from 'lucide-react'
import { cn } from '@/lib/utils'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Select } from '@/components/ui/select'
import {
  previewUniverse as previewUniverseApi,
  listPredefinedUniverses,
  listIndustries,
  listConcepts,
} from '../shared/universeApi'
import type { BacktestUniverse } from '../shared/types'

export type UniverseOption = { value: string; label: string }

export interface UniverseSelectorProps {
  value: BacktestUniverse | null
  onChange: (u: BacktestUniverse | null) => void
  disabled?: boolean
}

type UniverseCategory = BacktestUniverse['type']

interface UniverseListState {
  loading: boolean
  error: string | null
  items: UniverseOption[]
}

interface PreviewState {
  loading: boolean
  error: string | null
  symbols: string[]
  total: number
  isMock?: boolean
  source?: string
  note?: string
}

const CATEGORY_LABELS: Record<UniverseCategory, string> = {
  predefined: '预定义',
  industry: '行业',
  concept: '概念',
  custom: '自定义',
}

const MAX_SIZE_OPTIONS = [50, 100, 200, 300, 500]

export function UniverseSelector({ value, onChange, disabled }: UniverseSelectorProps) {
  const [category, setCategory] = useState<UniverseCategory>(value?.type ?? 'predefined')
  // I1-054 (2026-08-17 盲核): 内部 category 与受控 value 同步 —— 同挂载期内外部
  // value.type 变化（模板应用/父级重置）时旧实现继续用初始化时的 category，回写
  // 会把旧 type + 新 value 组合写回草稿
  const [prevType, setPrevType] = useState<UniverseCategory | undefined>(value?.type)
  if (value?.type !== prevType) {
    setPrevType(value?.type)
    if (value?.type) setCategory(value.type)
  }
  const [lists, setLists] = useState<Record<UniverseCategory, UniverseListState>>({
    predefined: { loading: false, error: null, items: [] },
    industry: { loading: false, error: null, items: [] },
    concept: { loading: false, error: null, items: [] },
    custom: { loading: false, error: null, items: [] },
  })
  const [preview, setPreview] = useState<PreviewState>({
    loading: false,
    error: null,
    symbols: [],
    total: 0,
  })

  const selectedValue = value?.value ?? ''
  // PR B-1 (2026-07-21): 统一 max_size 默认值 100, 对齐 StepInstrument 的
  // DEFAULT_UNIVERSE_MAX_SIZE (旧值 200 会与 ConfigWizard 校验/提交链路不一致).
  const maxSize = value?.max_size ?? 100

  const updateValue = useCallback((patch: Partial<BacktestUniverse>) => {
    onChange({
      type: category,
      value: selectedValue,
      max_size: maxSize,
      ...patch,
    } as BacktestUniverse)
  }, [category, maxSize, onChange, selectedValue])

  const setList = useCallback((type: UniverseCategory, patch: Partial<UniverseListState>) => {
    setLists((prev) => ({
      ...prev,
      [type]: { ...prev[type], ...patch },
    }))
  }, [])

  const loadList = useCallback(async (type: UniverseCategory) => {
    if (type === 'custom') return
    setList(type, { loading: true, error: null })
    try {
      let items: UniverseOption[] = []
      if (type === 'predefined') {
        const universes = await listPredefinedUniverses()
        items = universes.map((u) => ({
          value: u.id ?? '',
          label: u.name ?? u.id ?? '',
        }))
      } else if (type === 'industry') {
        const industries = await listIndustries()
        // API 可能返回字符串列表或 { name } 对象 (与 concept/sector 同源), 统一归一化.
        items = industries.map((u) => {
          const name = typeof u === 'string' ? u : (u.name ?? '')
          return { value: name, label: name }
        })
      } else if (type === 'concept') {
        const concepts = await listConcepts()
        items = concepts.map((u) => {
          const name = typeof u === 'string' ? u : (u.name ?? '')
          return { value: name, label: name }
        })
      }
      items = items.filter((i) => i.value)
      setList(type, { items, loading: false })
    } catch (e) {
      setList(type, {
        loading: false,
        error: e instanceof Error ? e.message : '加载失败',
      })
    }
  }, [setList])

  useEffect(() => {
    void (async () => {
      await loadList(category)
      const others: UniverseCategory[] = ['predefined', 'industry', 'concept'].filter(
        (t) => t !== category,
      ) as UniverseCategory[]
      for (const t of others) {
        await loadList(t)
      }
    })()
  }, [category, loadList])

  const currentList = lists[category]
  const currentOptions = useMemo(() => currentList.items, [currentList.items])

  // PR B-1 (2026-07-21): 改用 shared/universeApi 的 previewUniverse, 统一 n=10 +
  // custom wire 转换 (buildUniverseWireValue), 消除与 StepInstrument 的同语义双实现.
  const previewUniverse = useCallback(async () => {
    if (!selectedValue) return
    setPreview({ loading: true, error: null, symbols: [], total: 0 })
    try {
      const result = await previewUniverseApi({
        type: category,
        value: selectedValue,
        max_size: maxSize,
      })
      setPreview({
        loading: false,
        error: null,
        symbols: result.symbols,
        total: result.total,
        isMock: result.is_mock,
        source: result.source,
        note: result.note,
      })
    } catch (e) {
      setPreview({
        loading: false,
        error: e instanceof Error ? e.message : '预览失败',
        symbols: [],
        total: 0,
      })
    }
  }, [category, maxSize, selectedValue])

  // 当选择值或 max_size 变化时，若已有选中值则自动刷新预览（防抖 400ms）
  useEffect(() => {
    if (!selectedValue) return
    const t = setTimeout(() => void previewUniverse(), 400)
    return () => clearTimeout(t)
  }, [selectedValue, maxSize, previewUniverse])

  const handleCategoryChange = (next: UniverseCategory) => {
    setCategory(next)
    onChange({ type: next, value: '', max_size: maxSize })
    // I1-046: 切分类后旧预览残留（selectedValue 清空时防抖刷新早退，
    // 旧 tab 的 symbols/total 继续显示）—— 同步清空 preview
    setPreview({ loading: false, error: null, symbols: [], total: 0 })
  }

  // PR B-1 (2026-07-21): 补 custom tab, 让 UniverseSelector 支持自定义标的清单
  // (之前只有 predefined/industry/concept/sector, custom 缺失导致与 StepInstrument
  // 功能集不对称, 无法替换内联实现).
  // I1-004: 移除 sector 标签页 —— 后端 run 端点 universe.type 白名单
  // {predefined,industry,concept,custom} 无 sector，配置后提交必 400（死路功能）；
  // 解析器（loadList/preview 的 sector 分支）保留以兼容历史草稿展示。
  const tabs: UniverseCategory[] = ['predefined', 'industry', 'concept', 'custom']

  return (
    <div className="space-y-3" data-testid="universe-selector">
      <div className="flex flex-wrap gap-2">
        {tabs.map((t) => (
          <button
            key={t}
            type="button"
            onClick={() => handleCategoryChange(t)}
            disabled={disabled}
            className={cn(
              'rounded-md px-3 py-1 text-xs font-medium transition-colors',
              category === t
                ? 'bg-primary text-primary-foreground'
                : 'bg-muted text-muted-foreground hover:bg-muted/80',
            )}
            data-testid={`universe-tab-${t}`}
          >
            {CATEGORY_LABELS[t]}
          </button>
        ))}
      </div>

      <div className="grid gap-3 sm:grid-cols-[1fr_auto]">
        <div className="space-y-1">
          <label htmlFor="universe-value" className="text-xs text-muted-foreground">
            {category === 'custom' ? '标的清单（逗号分隔）' : `选择${CATEGORY_LABELS[category]}`}
          </label>
          {category === 'custom' ? (
            <textarea
              id="universe-value"
              value={selectedValue}
              onChange={(e) => updateValue({ value: e.target.value })}
              disabled={disabled}
              placeholder="如 600519.SH, 000858.SZ, 002714.SZ"
              rows={3}
              className="w-full rounded border border-input bg-background px-2 py-1 text-xs font-mono"
              data-testid="universe-custom-input"
            />
          ) : (
            <div className="flex items-center gap-2">
              <Select
                id="universe-value"
                value={selectedValue}
                onChange={(e) => updateValue({ value: e.target.value })}
                disabled={disabled || currentList.loading}
                placeholder="请选择..."
                options={currentOptions}
                className="w-full"
                data-testid="universe-select"
              />
              {currentList.loading && <Loader2 className="h-4 w-4 animate-spin text-muted-foreground" />}
            </div>
          )}
          {currentList.error && (
            <div className="flex items-center gap-1 text-xs text-destructive">
              <AlertTriangle className="h-3 w-3" />
              {currentList.error}
            </div>
          )}
        </div>

        <div className="space-y-1">
          <label htmlFor="universe-max-size" className="text-xs text-muted-foreground">最大成分数</label>
          <div className="flex items-center gap-2">
            <Input
              id="universe-max-size"
              type="number"
              min={1}
              max={500}
              value={maxSize}
              onChange={(e) => {
                const v = parseInt(e.target.value, 10)
                // I1-047: 夹逼 [1,500]（后端 run 端点硬校验，超界 400）
                updateValue({ max_size: Number.isFinite(v) && v > 0 ? Math.min(500, Math.max(1, Math.round(v))) : undefined })
              }}
              onClick={(e) => e.currentTarget.select()}
              disabled={disabled}
              className="h-7 w-24 text-xs"
              data-testid="universe-max-size"
            />
            <div className="flex gap-1">
              {MAX_SIZE_OPTIONS.map((n) => (
                <button
                  key={n}
                  type="button"
                  onClick={() => updateValue({ max_size: n })}
                  disabled={disabled}
                  className={cn(
                    'h-7 rounded border px-2 text-xs transition-colors',
                    maxSize === n
                      ? 'border-primary bg-primary/10 text-primary'
                      : 'border-input bg-background hover:bg-muted',
                  )}
                  data-testid={`universe-size-preset-${n}`}
                >
                  {n}
                </button>
              ))}
            </div>
          </div>
        </div>
      </div>

      <div className="flex items-center gap-2">
        <Button
          type="button"
          variant="outline"
          size="sm"
          className="h-7 text-xs"
          disabled={disabled || !selectedValue || preview.loading}
          onClick={previewUniverse}
          data-testid="universe-preview-btn"
        >
          {preview.loading ? (
            <Loader2 className="mr-1 h-3 w-3 animate-spin" />
          ) : (
            <RefreshCw className="mr-1 h-3 w-3" />
          )}
          预览成分
        </Button>
        {preview.total > 0 && (
          <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground" data-testid="universe-preview-count">
            <span>共 {preview.total} 只，预览前 {preview.symbols.length} 只</span>
            {preview.source && (
              <span>数据源: {preview.source}</span>
            )}
            {preview.isMock !== undefined && (
              <span className={cn(preview.isMock ? 'text-amber-500' : 'text-green-500')}>
                {preview.isMock ? '模拟数据' : '真实数据'}
              </span>
            )}
          </div>
        )}
      </div>

      {preview.error && (
        <div className="flex items-center gap-1 rounded border border-destructive/30 bg-destructive/10 px-3 py-2 text-xs text-destructive">
          <AlertTriangle className="h-3 w-3" />
          {preview.error}
        </div>
      )}

      {preview.symbols.length > 0 && (
        <div
          className="max-h-32 overflow-auto rounded border bg-muted/30 px-3 py-2 text-xs font-mono text-muted-foreground"
          data-testid="universe-preview-symbols"
        >
          {preview.symbols.join(', ')}
        </div>
      )}

      {preview.note && (
        <div className="text-[var(--bt-font-sm)] text-muted-foreground" data-testid="universe-preview-note">
          {preview.note}
        </div>
      )}
    </div>
  )
}
