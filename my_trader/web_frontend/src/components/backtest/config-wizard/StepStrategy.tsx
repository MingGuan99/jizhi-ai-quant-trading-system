import { useState, useMemo } from 'react'
import { TrendingUp, Loader2, Package, CheckSquare, Square, Search } from 'lucide-react'
import { cn } from '@/lib/utils'
import { Input } from '@/components/ui/input'
import { MAX_MULTI_STRATEGIES } from './StepParameters'
import type { BacktestStrategyInfo } from '../shared/backtestDataService'

/**
 * Stage 4 修复 (2026-07-21): 导出 StrategyTemplate 类型, 供 ConfigWizard 与测试引用.
 */
export interface StrategyTemplate {
  template_id: string
  name: string
  description?: string
}

interface StepStrategyProps {
  strategies: BacktestStrategyInfo[]
  selected: string
  onChange: (id: string) => void
  loading: boolean
  templates?: StrategyTemplate[]
  onApplyTemplate?: (templateId: string) => void
  /** G9 (2026-07-21): 多策略并发模式 */
  multiMode?: boolean
  multiSelected?: string[]
  onMultiSelectChange?: (ids: string[]) => void
  /** I1-035: 进入多选模式（旧实现入口按钮经 onMultiSelectChange([]) 触发退出语义，永远进不去） */
  onEnterMultiMode?: () => void
  /** I1-035: 退出多选模式（旧实现「退出多选」经 onChange('') 被 multiMode 分支吞掉） */
  onExitMultiMode?: () => void
}

/**
 * Stage 4 修复 (2026-07-21):
 * - loading spinner 加 `role="status"` 供屏幕阅读器/测试识别.
 * - I1-037 (2026-08-17): 模板卡片不再把 template_id 写入 strategy_id —— 模板 id
 *   （如 'tpl-1'）不是合法 strategy_id，写入即污染草稿且提交必被后端
 *   _STRATEGY_ID_RE 拒绝；卡片只读展示，应用动作走独立「应用」按钮。
 * - 独立 apply 按钮 (`data-testid="apply-template-{id}"`) → onApplyTemplate(template_id).
 * G9 (2026-07-21): 多策略并发模式 — 支持多选策略，每个策略独立参数.
 * I1-040 (2026-08-17): 搜索命中模板时渲染 filteredTemplates（旧实现头部判断
 * 用 filteredTemplates、列表却渲染全量 templates，过滤失效）。
 */
export function StepStrategy({ strategies, selected, onChange, loading, templates, onApplyTemplate, multiMode, multiSelected, onMultiSelectChange, onEnterMultiMode, onExitMultiMode }: StepStrategyProps) {
  const [searchTerm, setSearchTerm] = useState('')

  const filteredStrategies = useMemo(() => {
    if (!searchTerm) return strategies
    const term = searchTerm.toLowerCase().trim()
    return strategies.filter(
      (s) =>
        s.strategy_id.toLowerCase().includes(term) ||
        s.strategy_name.toLowerCase().includes(term) ||
        (s.category && s.category.toLowerCase().includes(term)) ||
        (s.description && s.description.toLowerCase().includes(term)),
    )
  }, [strategies, searchTerm])

  /** B3：按 category 分组（无分类时归「自定义」） */
  const groupedStrategies = useMemo(() => {
    const groups = new Map<string, BacktestStrategyInfo[]>()
    for (const s of filteredStrategies) {
      const cat = (s.category || '自定义').trim() || '自定义'
      const list = groups.get(cat) ?? []
      list.push(s)
      groups.set(cat, list)
    }
    return Array.from(groups.entries())
  }, [filteredStrategies])

  const filteredTemplates = useMemo(() => {
    if (!templates || !searchTerm) return templates
    const term = searchTerm.toLowerCase().trim()
    return templates.filter(
      (t) =>
        t.template_id.toLowerCase().includes(term) ||
        t.name.toLowerCase().includes(term) ||
        (t.description && t.description.toLowerCase().includes(term)),
    )
  }, [templates, searchTerm])

  if (loading) {
    return (
      <div role="status" className="flex items-center justify-center py-12">
        <Loader2 className="h-6 w-6 animate-spin text-muted-foreground" />
        <span className="sr-only">加载中</span>
      </div>
    )
  }

  const hasContent = filteredStrategies.length > 0 || (filteredTemplates && filteredTemplates.length > 0)

  if (!hasContent) {
    return (
      <div className="flex flex-col items-center justify-center py-12 text-muted-foreground">
        <Search className="h-8 w-8 mb-2 text-muted-foreground/50" />
        <span>没有匹配的策略</span>
        {searchTerm && (
          <span className="text-sm mt-1">尝试调整搜索关键词</span>
        )}
      </div>
    )
  }

  const isMultiSelected = (id: string) => multiSelected?.includes(id) ?? false

  const toggleMulti = (id: string) => {
    if (!onMultiSelectChange) return
    if (isMultiSelected(id)) {
      onMultiSelectChange(multiSelected!.filter((x) => x !== id))
    } else {
      onMultiSelectChange([...(multiSelected ?? []), id])
    }
  }

  return (
    <div className="grid gap-3">
      <div className="relative">
        <Search className="absolute left-2 top-1/2 -translate-y-1/2 h-4 w-4 text-muted-foreground" />
        <Input
          type="text"
          placeholder="搜索策略或模板..."
          value={searchTerm}
          onChange={(e) => setSearchTerm(e.target.value)}
          className="pl-8 text-sm"
          data-testid="strategy-search"
        />
      </div>
      {filteredTemplates && filteredTemplates.length > 0 && (
        <>
          <div className="text-[var(--bt-font-sm)] font-semibold text-muted-foreground uppercase tracking-wider">
            策略模板
          </div>
          {/* I1-040: 渲染过滤结果（旧实现此处用 templates 全量渲染，搜索失效） */}
          {filteredTemplates.map((t) => (
            <div
              key={t.template_id}
              className="flex items-center gap-3 rounded-lg border border-input p-2.5"
            >
              <div className="flex flex-1 items-center gap-3 text-left">
                <Package className="h-4 w-4 flex-shrink-0 text-muted-foreground" />
                <div className="flex-1 min-w-0">
                  <span className="text-sm font-medium">{t.name}</span>
                  {t.description && (
                    <span className="block text-[var(--bt-font-sm)] text-muted-foreground truncate">{t.description}</span>
                  )}
                </div>
              </div>
              {onApplyTemplate && (
                <button
                  type="button"
                  data-testid={`apply-template-${t.template_id}`}
                  onClick={(e) => {
                    e.stopPropagation()
                    onApplyTemplate(t.template_id)
                  }}
                  className="shrink-0 rounded-md border border-input px-3 py-1 text-xs transition-colors hover:bg-accent"
                >
                  应用
                </button>
              )}
            </div>
          ))}
        </>
      )}
      {filteredStrategies.length > 0 && (
        <>
          <div className="flex items-center justify-between">
            <div className="text-[var(--bt-font-sm)] font-semibold text-muted-foreground uppercase tracking-wider">
              已安装策略
            </div>
            <div className="flex items-center gap-2">
              {multiMode && onMultiSelectChange && (
                <>
                  <span className="text-xs text-muted-foreground">
                    已选 {multiSelected?.length ?? 0} / {strategies.length}
                  </span>
                  <button
                    type="button"
                    onClick={() => {
                      if ((multiSelected?.length ?? 0) === strategies.length) {
                        onMultiSelectChange([])
                      } else {
                        // I1-057 (2026-08-17 盲核): 后端 _VALID_STRATEGIES_MAX=16
                        // 硬闸 —— 全选封顶 16 个（旧实现全量选中, 17+ 走到提交才 400）
                        onMultiSelectChange(strategies.slice(0, MAX_MULTI_STRATEGIES).map((s) => s.strategy_id))
                      }
                    }}
                    className="rounded-md border border-input px-2 py-0.5 text-xs text-muted-foreground hover:bg-accent"
                  >
                    {(multiSelected?.length ?? 0) === strategies.length ? '取消全选' : '全选'}
                  </button>
                </>
              )}
              {onEnterMultiMode && !multiMode && (
                <button
                  type="button"
                  data-testid="enter-multi-mode"
                  onClick={() => onEnterMultiMode()}
                  className="rounded-md border border-input px-2 py-0.5 text-xs text-muted-foreground hover:bg-accent"
                >
                  多策略并发
                </button>
              )}
              {onExitMultiMode && multiMode && (
                <button
                  type="button"
                  data-testid="exit-multi-mode"
                  onClick={() => onExitMultiMode()}
                  className="rounded-md bg-primary px-2 py-0.5 text-xs text-primary-foreground"
                >
                  退出多选
                </button>
              )}
            </div>
          </div>
          {groupedStrategies.map(([category, items]) => (
            <div key={category} className="space-y-2">
              {groupedStrategies.length > 1 && (
                <div className="text-[var(--bt-font-sm)] font-medium text-muted-foreground">{category}</div>
              )}
              {items.map((s) => {
                if (multiMode && onMultiSelectChange) {
                  const checked = isMultiSelected(s.strategy_id)
                  return (
                    <button
                      key={s.strategy_id}
                      type="button"
                      onClick={() => toggleMulti(s.strategy_id)}
                      className={cn(
                        'flex w-full items-start gap-3 rounded-lg border p-2.5 text-left transition-colors hover:bg-accent',
                        checked
                          ? 'border-primary ring-1 ring-primary'
                          : 'border-input',
                      )}
                    >
                      {checked ? (
                        <CheckSquare className="mt-0.5 h-4 w-4 flex-shrink-0 text-primary" />
                      ) : (
                        <Square className="mt-0.5 h-4 w-4 flex-shrink-0 text-muted-foreground" />
                      )}
                      <TrendingUp
                        className={cn(
                          'mt-0.5 h-4 w-4 flex-shrink-0',
                          checked ? 'text-primary' : 'text-muted-foreground',
                        )}
                      />
                      <span className="min-w-0 flex-1">
                        <span className="block text-sm font-medium">{s.strategy_name}</span>
                        {s.description && s.description !== s.strategy_name && (
                          <span className="mt-0.5 block text-[var(--bt-font-sm)] text-muted-foreground line-clamp-2">
                            {s.description}
                          </span>
                        )}
                        {s.recommended_data_type && s.recommended_data_type !== 'bar' && (
                          <span className="mt-0.5 inline-block text-[var(--bt-font-xs)] text-muted-foreground">
                            推荐 {s.recommended_data_type}
                          </span>
                        )}
                      </span>
                    </button>
                  )
                }
                return (
                  <button
                    key={s.strategy_id}
                    type="button"
                    onClick={() => onChange(s.strategy_id)}
                    className={cn(
                      'flex w-full items-start gap-3 rounded-lg border p-2.5 text-left transition-colors hover:bg-accent',
                      selected === s.strategy_id
                        ? 'border-primary ring-1 ring-primary'
                        : 'border-input',
                    )}
                  >
                    <TrendingUp
                      className={cn(
                        'mt-0.5 h-4 w-4 flex-shrink-0',
                        selected === s.strategy_id ? 'text-primary' : 'text-muted-foreground',
                      )}
                    />
                    <span className="min-w-0 flex-1">
                      <span className="block text-sm font-medium">{s.strategy_name}</span>
                      {s.description && s.description !== s.strategy_name && (
                        <span className="mt-0.5 block text-[var(--bt-font-sm)] text-muted-foreground line-clamp-2">
                          {s.description}
                        </span>
                      )}
                      {s.recommended_data_type && s.recommended_data_type !== 'bar' && (
                        <span className="mt-0.5 inline-block text-[var(--bt-font-xs)] text-muted-foreground">
                          推荐 {s.recommended_data_type}
                        </span>
                      )}
                    </span>
                  </button>
                )
              })}
            </div>
          ))}
        </>
      )}
    </div>
  )
}
