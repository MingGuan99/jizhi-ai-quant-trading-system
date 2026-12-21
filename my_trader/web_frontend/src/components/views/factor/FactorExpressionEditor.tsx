import type { ApiResponse, ParseResult } from './types'
import { useState, useEffect, useCallback, useRef } from 'react'
import {
  Code2,
  Sparkles,
  Play,
  Loader2,
  CheckCircle2,
  XCircle,
  Copy,
  Wand2,
  Layers,
  FileText,
  Settings,
  ListChecks,
} from 'lucide-react'
import { Card, CardHeader, CardTitle, CardDescription, CardContent } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { Select } from '@/components/ui/select'
import { Textarea } from '@/components/ui/textarea'
import { Separator } from '@/components/ui/separator'
import { fetchWithAuth, apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { cn } from '@/lib/utils'
import { toast } from 'sonner'

interface AlphaFactor {
  id: string
  name: string
  formula: string
  description: string
  category: string
}

interface TemplatePreset {
  label: string
  expression: string
  category: string
  description: string
}

interface AlphaConfig {
  factor_set: 'alpha158' | 'alpha360'
  selected_factors: string[]
  include_market: boolean
  decay_half_life: number
}

interface ComputeResult {
  n_factors: number
  n_instruments: number
  date_range: { start: string; end: string }
  factor_ids: string[]
}


const DEFAULT_TEMPLATES: TemplatePreset[] = [
  {
    label: '动量',
    expression: 'ts_mean(close,5) / ts_mean(close,20) - 1',
    category: 'Momentum',
    description: '短期均线与中期均线之比减一，衡量价格动量',
  },
  {
    label: '均值回归',
    expression: '(close - ts_mean(close,20)) / ts_std(close,20)',
    category: 'Mean Reversion',
    description: '价格偏离标准差倍数，衡量超买超卖',
  },
  {
    label: '成交量加权',
    expression: 'ts_mean(close*volume,10) / ts_mean(volume,10)',
    category: 'Volume',
    description: '按成交量加权的平均价格',
  },
  {
    label: 'RSI -like',
    expression: 'rank(close) - rank(volume)',
    category: 'Technical',
    description: '价格排名与成交量排名之差',
  },
  {
    label: '多周期动量',
    expression: 'ts_mean(close,5) / ts_mean(close,60) - 1',
    category: 'Momentum',
    description: '短期与长期均线之比，捕捉多周期趋势',
  },
  {
    label: '波动率调整',
    expression: 'ts_mean(close,5) / ts_std(close,20)',
    category: 'Volatility',
    description: '短期收益与波动率之比，风险调整收益',
  },
  {
    label: '截面动量',
    expression: 'rank(ts_mean(close,5))',
    category: 'Cross-sectional',
    description: '对短期均值做截面排序',
  },
  {
    label: '趋势跟随',
    expression: 'ts_mean(close,10) / ts_mean(close,30)',
    category: 'Momentum',
    description: '中期与长期均线之比，捕捉趋势强度',
  },
]

const CATEGORY_COLORS: Record<string, string> = {
  Technical: 'bg-blue-500/15 text-blue-400',
  Momentum: 'bg-amber-500/15 text-amber-400',
  'Mean Reversion': 'bg-purple-500/15 text-purple-400',
  Volume: 'bg-emerald-500/15 text-emerald-400',
  Volatility: 'bg-red-500/15 text-red-400',
  'Cross-sectional': 'bg-cyan-500/15 text-cyan-400',
}


export function FactorExpressionEditor() {
  const [config, setConfig] = useState<AlphaConfig>({
    factor_set: 'alpha158',
    selected_factors: [],
    include_market: true,
    decay_half_life: 5,
  })

  const [factors, setFactors] = useState<AlphaFactor[]>([])
  const [templates, setTemplates] = useState<TemplatePreset[]>(DEFAULT_TEMPLATES)
  const [expression, setExpression] = useState('')
  const [parseResult, setParseResult] = useState<ParseResult | null>(null)
  const [parseError, setParseError] = useState<string | null>(null)
  const [parseLoading, setParseLoading] = useState(false)
  const [computeLoading, setComputeLoading] = useState(false)
  const [computeResult, setComputeResult] = useState<ComputeResult | null>(null)
  const [computeError, setComputeError] = useState<string | null>(null)
  const [saveConfigLoading, setSaveConfigLoading] = useState(false)
  const [activeTemplateCategory, setActiveTemplateCategory] = useState<string>('all')
  const [copied, setCopied] = useState(false)
  const [activeLeftTab, setActiveLeftTab] = useState<string>('config')

  const textareaRef = useRef<HTMLTextAreaElement>(null)
  const mountedRef = useRef(true)
  // J-017a: loadFactors 请求序号 (丢弃过期响应)
  const loadFactorsSeqRef = useRef(0)
  const debounceRef = useRef<ReturnType<typeof setTimeout> | null>(null)

  useEffect(() => {
    mountedRef.current = true
    return () => {
      mountedRef.current = false
      if (debounceRef.current) clearTimeout(debounceRef.current)
    }
  }, [])

  const loadConfig = useCallback(async () => {
    try {
      const r = await fetchWithAuth<ApiResponse<AlphaConfig>>(apiUrl('/api/factors/alpha-config'))
      if (mountedRef.current && r.ok && r.data?.success) {
        setConfig(r.data.data)
      }
    } catch { /* silent */ }
  }, [])

  const saveConfig = useCallback(async () => {
    setSaveConfigLoading(true)
    try {
      const res = await fetch(apiUrl('/api/factors/alpha-config'), {
        method: 'PUT',
        credentials: 'include',
        headers: { ...await authHeaders(), 'Content-Type': 'application/json' },
        body: JSON.stringify(config),
      })
      if (await handleAuthError(res)) return
      const j = await res.json().catch(() => ({ success: false, error: '响应解析失败' }))
      if (j.success) {
        toast.success('配置已保存')
      } else {
        toast.error(j.error || '保存失败')
      }
    } catch (e) {
      toast.error(`保存失败: ${String(e)}`)
    } finally {
      if (mountedRef.current) setSaveConfigLoading(false)
    }
  }, [config])

  const loadFactors = useCallback(async (set: 'alpha158' | 'alpha360') => {
    // J-017a: alpha158/alpha360 快速切换时旧响应可覆盖新因子集, 序号守卫丢弃过期响应
    const seq = ++loadFactorsSeqRef.current
    try {
      const r = await fetchWithAuth<ApiResponse<{ set: string; factors: AlphaFactor[]; total: number }>>(
        apiUrl(`/api/factors/alpha-factors?set=${set}`),
      )
      if (mountedRef.current && seq === loadFactorsSeqRef.current && r.ok && r.data?.success) {
        setFactors(r.data.data.factors)
      }
    } catch { /* silent */ }
  }, [])

  const loadTemplates = useCallback(async () => {
    try {
      const r = await fetchWithAuth<ApiResponse<TemplatePreset[]>>(apiUrl('/api/factors/templates'))
      if (mountedRef.current && r.ok && r.data?.success && r.data.data.length > 0) {
        setTemplates(r.data.data)
      }
    } catch { /* silent */ }
  }, [])

  const doParse = useCallback(async (expr: string) => {
    if (!expr.trim()) {
      setParseResult(null)
      setParseError(null)
      return
    }
    setParseLoading(true)
    try {
      const r = await fetchWithAuth<ApiResponse<ParseResult>>(
        apiUrl(`/api/factors/parse?expr=${encodeURIComponent(expr)}`),
      )
      if (!mountedRef.current) return
      const j = r.data
      if (j?.success) {
        setParseResult(j.data)
        setParseError(null)
      } else {
        setParseResult(null)
        setParseError(j?.error || '解析失败')
      }
    } catch {
      if (!mountedRef.current) return
      setParseError('网络错误')
      setParseResult(null)
    } finally {
      if (mountedRef.current) setParseLoading(false)
    }
  }, [])

  const debouncedParse = useCallback((expr: string) => {
    if (debounceRef.current) clearTimeout(debounceRef.current)
    debounceRef.current = setTimeout(() => {
      doParse(expr)
    }, 500)
  }, [doParse])

  const handleExpressionChange = useCallback(
    (value: string) => {
      setExpression(value)
      debouncedParse(value)
    },
    [debouncedParse],
  )

  const insertTemplate = useCallback((tpl: TemplatePreset) => {
    const textarea = textareaRef.current
    const insertAtCursor = () => {
      const start = textarea?.selectionStart ?? expression.length
      const end = textarea?.selectionEnd ?? expression.length
      const before = expression.slice(0, start)
      const after = expression.slice(end)
      const needsSeparator = before.length > 0 && !before.endsWith('(') && !before.endsWith(' ') && !before.endsWith('\n')
      const sep = needsSeparator ? ' ' : ''
      const newExpr = `${before}${sep}${tpl.expression}${after}`
      setExpression(newExpr)
      debouncedParse(newExpr)
      requestAnimationFrame(() => {
        if (textarea) {
          const pos = start + sep.length + tpl.expression.length
          textarea.focus()
          textarea.setSelectionRange(pos, pos)
        }
      })
    }
    insertAtCursor()
  }, [expression, debouncedParse])

  const copyExpression = useCallback(async () => {
    if (!expression.trim()) return
    try {
      await navigator.clipboard.writeText(expression)
      setCopied(true)
      toast.success('表达式已复制到剪贴板')
      setTimeout(() => setCopied(false), 2000)
    } catch {
      toast.error('复制失败')
    }
  }, [expression])

  const doCompute = useCallback(async () => {
    if (!expression.trim()) {
      toast.error('请输入因子表达式')
      return
    }
    setComputeLoading(true)
    setComputeResult(null)
    setComputeError(null)
    try {
      const res = await fetch(apiUrl('/api/factors/compute'), {
        method: 'POST',
        credentials: 'include',
        headers: { ...await authHeaders(), 'Content-Type': 'application/json' },
        body: JSON.stringify({ expression, config }),
      })
      if (await handleAuthError(res)) return
      const j = await res.json().catch(() => ({ success: false, error: '响应解析失败' }))
      if (j.success) {
        if (mountedRef.current) setComputeResult(j.data)
        toast.success(`因子计算完成: ${j.data.n_factors} 个因子`)
      } else {
        if (mountedRef.current) setComputeError(j.error || '计算失败')
        toast.error(j.error || '计算失败')
      }
    } catch (e) {
      if (mountedRef.current) {
        setComputeError(String(e))
        toast.error(`计算失败: ${String(e)}`)
      }
    } finally {
      if (mountedRef.current) setComputeLoading(false)
    }
  }, [expression, config])

  const toggleFactorSelection = useCallback((factorId: string) => {
    setConfig((prev) => {
      const isSelected = prev.selected_factors.includes(factorId)
      return {
        ...prev,
        selected_factors: isSelected
          ? prev.selected_factors.filter((f) => f !== factorId)
          : [...prev.selected_factors, factorId],
      }
    })
  }, [])

  const selectAllFactors = useCallback(() => {
    setConfig((prev) => ({
      ...prev,
      selected_factors: factors.map((f) => f.id),
    }))
  }, [factors])

  const clearFactorSelection = useCallback(() => {
    setConfig((prev) => ({ ...prev, selected_factors: [] }))
  }, [])

  const handleFactorSetChange = useCallback((set: 'alpha158' | 'alpha360') => {
    setConfig((prev) => ({ ...prev, factor_set: set, selected_factors: [] }))
    loadFactors(set)
  }, [loadFactors])

  useEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect -- 初次加载触发 fetch+setState，与 ABLiveView/AlertsView 等现有 view 同 pattern
    loadConfig()
    loadFactors(config.factor_set)
    loadTemplates()
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  const categories = Array.from(new Set(templates.map((t) => t.category)))
  const filteredTemplates =
    activeTemplateCategory === 'all'
      ? templates
      : templates.filter((t) => t.category === activeTemplateCategory)

  const factorsByCategory = factors.reduce<Record<string, AlphaFactor[]>>((acc, f) => {
    const cat = f.category || 'Other'
    if (!acc[cat]) acc[cat] = []
    acc[cat].push(f)
    return acc
  }, {})

  const totalNodeCount = parseResult?.node_count ?? 0
  const complexityLevel =
    totalNodeCount === 0
      ? '—'
      : totalNodeCount <= 5
        ? '低'
        : totalNodeCount <= 15
          ? '中'
          : '高'
  const complexityColor =
    totalNodeCount === 0
      ? 'text-muted-foreground'
      : totalNodeCount <= 5
        ? 'text-emerald-400'
        : totalNodeCount <= 15
          ? 'text-amber-400'
          : 'text-red-400'

  return (
    <div className="flex flex-col h-full p-4 gap-4">
      <div className="flex items-center justify-between">
        <div className="flex items-center gap-3">
          <Code2 className="h-6 w-6 text-amber-400" />
          <div>
            <h2 className="text-lg font-semibold">因子表达式编辑器</h2>
            <p className="text-xs text-muted-foreground">
              Alpha158/360 因子配置 · 表达式模板 · 实时解析 · 因子计算
            </p>
          </div>
        </div>
        <div className="flex gap-2">
          <Button
            variant="outline"
            size="sm"
            onClick={saveConfig}
            disabled={saveConfigLoading}
            title="保存因子配置"
          >
            {saveConfigLoading ? (
              <Loader2 className="h-4 w-4 animate-spin" />
            ) : (
              <FileText className="h-4 w-4" />
            )}
            保存配置
          </Button>
        </div>
      </div>

      <div className="flex-1 grid grid-cols-[380px_1fr] gap-4 min-h-0">
        {/* Left panel: Factor Set Config with Tabs */}
        <Card className="flex flex-col min-h-0">
          <CardHeader className="pb-2">
            <CardTitle className="text-sm flex items-center gap-2">
              <Layers className="h-4 w-4 text-amber-400" />
              因子集配置
            </CardTitle>
            <CardDescription>选择因子集并配置计算参数</CardDescription>
          </CardHeader>
          <CardContent className="flex-1 flex flex-col min-h-0 overflow-hidden">
            <Tabs
              value={activeLeftTab}
              onValueChange={setActiveLeftTab}
              className="flex-1 flex flex-col min-h-0"
            >
              <TabsList className="w-full">
                <TabsTrigger value="config" className="flex-1">
                  <Settings className="h-3.5 w-3.5 mr-1" />
                  配置
                </TabsTrigger>
                <TabsTrigger value="factors" className="flex-1">
                  <ListChecks className="h-3.5 w-3.5 mr-1" />
                  因子
                  {config.selected_factors.length > 0 && (
                    <Badge variant="secondary" className="ml-1 text-[9px] h-4 px-1">
                      {config.selected_factors.length}
                    </Badge>
                  )}
                </TabsTrigger>
              </TabsList>

              <TabsContent value="config" className="flex-1 min-h-0 mt-3">
                <div className="space-y-4">
                  <div>
                    <div className="text-xs text-muted-foreground mb-1.5">因子集</div>
                    <div className="flex gap-2">
                      <Button
                        variant={config.factor_set === 'alpha158' ? 'default' : 'outline'}
                        size="sm"
                        onClick={() => handleFactorSetChange('alpha158')}
                        className="flex-1"
                      >
                        Alpha158
                      </Button>
                      <Button
                        variant={config.factor_set === 'alpha360' ? 'default' : 'outline'}
                        size="sm"
                        onClick={() => handleFactorSetChange('alpha360')}
                        className="flex-1"
                      >
                        Alpha360
                      </Button>
                    </div>
                  </div>

                  <div className="grid grid-cols-2 gap-2">
                    <div>
                      <div className="text-xs text-muted-foreground mb-1.5">包含市场</div>
                      <Button
                        variant={config.include_market ? 'default' : 'outline'}
                        size="sm"
                        onClick={() => setConfig((p) => ({ ...p, include_market: !p.include_market }))}
                        className="w-full"
                      >
                        {config.include_market ? '是' : '否'}
                      </Button>
                    </div>
                    <div>
                      <div className="text-xs text-muted-foreground mb-1.5">衰减半衰期</div>
                      <Input
                        type="number"
                        min={1}
                        max={252}
                        value={config.decay_half_life}
                        onChange={(e) =>
                          setConfig((p) => ({
                            ...p,
                            decay_half_life: Math.max(1, Math.min(252, Number(e.target.value) || 5)),
                          }))
                        }
                        className="h-8 text-xs"
                      />
                    </div>
                  </div>

                  <Separator />

                  <div className="space-y-2">
                    <div className="text-xs text-muted-foreground">因子集说明</div>
                    {config.factor_set === 'alpha158' ? (
                      <div className="text-xs space-y-1 text-muted-foreground">
                        <div>Alpha158 包含 158 个因子，涵盖以下类别：</div>
                        <div className="flex flex-wrap gap-1">
                          <Badge variant="outline" className="text-[10px] bg-blue-500/15 text-blue-400">Technical</Badge>
                          <Badge variant="outline" className="text-[10px] bg-amber-500/15 text-amber-400">Momentum</Badge>
                          <Badge variant="outline" className="text-[10px] bg-purple-500/15 text-purple-400">Mean Reversion</Badge>
                          <Badge variant="outline" className="text-[10px] bg-emerald-500/15 text-emerald-400">Volume</Badge>
                          <Badge variant="outline" className="text-[10px] bg-red-500/15 text-red-400">Volatility</Badge>
                        </div>
                      </div>
                    ) : (
                      <div className="text-xs space-y-1 text-muted-foreground">
                        <div>Alpha360 包含 360 个因子，涵盖以下类别：</div>
                        <div className="flex flex-wrap gap-1">
                          <Badge variant="outline" className="text-[10px] bg-cyan-500/15 text-cyan-400">Cross-sectional</Badge>
                          <Badge variant="outline" className="text-[10px] bg-blue-500/15 text-blue-400">Price/Volume</Badge>
                          <Badge variant="outline" className="text-[10px] bg-amber-500/15 text-amber-400">Momentum</Badge>
                          <Badge variant="outline" className="text-[10px] bg-red-500/15 text-red-400">Volatility</Badge>
                        </div>
                      </div>
                    )}
                  </div>
                </div>
              </TabsContent>

              <TabsContent value="factors" className="flex-1 min-h-0 mt-3">
                <div className="flex flex-col gap-2 h-full">
                  <div className="flex items-center justify-between">
                    <div className="text-xs text-muted-foreground">
                      因子列表 ({factors.length})
                    </div>
                    <div className="flex gap-1">
                      <Button
                        variant="ghost"
                        size="sm"
                        className="h-5 text-[10px] px-1.5"
                        onClick={selectAllFactors}
                        disabled={factors.length === 0}
                      >
                        全选
                      </Button>
                      <Button
                        variant="ghost"
                        size="sm"
                        className="h-5 text-[10px] px-1.5"
                        onClick={clearFactorSelection}
                        disabled={config.selected_factors.length === 0}
                      >
                        清空
                      </Button>
                    </div>
                  </div>

                  <div className="flex flex-wrap gap-1">
                    <Badge variant="secondary" className="text-[10px]">
                      已选 {config.selected_factors.length}
                    </Badge>
                    {Object.entries(factorsByCategory).map(([cat, list]) => (
                      <Badge
                        key={cat}
                        variant="outline"
                        className={cn('text-[10px]', CATEGORY_COLORS[cat] || '')}
                      >
                        {cat} ({list.length})
                      </Badge>
                    ))}
                  </div>

                  <div className="flex-1 min-h-0 overflow-hidden">
                    <ScrollArea className="h-full">
                      {factors.length === 0 ? (
                        <div className="text-xs text-muted-foreground text-center py-8">
                          加载因子列表中...
                        </div>
                      ) : (
                        <div className="space-y-3 pb-2">
                          {Object.entries(factorsByCategory).map(([cat, list]) => (
                            <div key={cat}>
                              <div className="text-[10px] text-muted-foreground mb-1 flex items-center gap-1">
                                <span className={cn('w-1.5 h-1.5 rounded-full', CATEGORY_COLORS[cat]?.includes('bg-') ? CATEGORY_COLORS[cat].split(' ')[0] : 'bg-slate-400')} />
                                {cat}
                              </div>
                              <div className="space-y-0.5">
                                {list.map((f) => {
                                  const selected = config.selected_factors.includes(f.id)
                                  return (
                                    <label
                                      key={f.id}
                                      className={cn(
                                        'flex items-start gap-2 p-2 rounded border cursor-pointer transition-colors text-xs',
                                        selected
                                          ? 'border-amber-600/50 bg-amber-950/30'
                                          : 'border-border/30 hover:bg-accent/30',
                                      )}
                                    >
                                      <input
                                        type="checkbox"
                                        checked={selected}
                                        onChange={() => toggleFactorSelection(f.id)}
                                        className="mt-0.5 accent-amber-500"
                                      />
                                      <div className="flex-1 min-w-0">
                                        <div className="font-medium truncate">{f.name}</div>
                                        <div className="font-mono text-[10px] text-muted-foreground truncate">
                                          {f.formula}
                                        </div>
                                      </div>
                                    </label>
                                  )
                                })}
                              </div>
                            </div>
                          ))}
                        </div>
                      )}
                    </ScrollArea>
                  </div>
                </div>
              </TabsContent>
            </Tabs>
          </CardContent>
        </Card>

        {/* Right panel: Expression Editor */}
        <div className="flex flex-col gap-4 min-h-0">
          {/* Expression Editor Card */}
          <Card className="flex flex-col">
            <CardHeader className="pb-2">
              <div className="flex items-center justify-between">
                <div>
                  <CardTitle className="text-sm flex items-center gap-2">
                    <Sparkles className="h-4 w-4 text-amber-400" />
                    表达式编辑器
                  </CardTitle>
                  <CardDescription>输入因子表达式，或从下方模板快速插入</CardDescription>
                </div>
                <div className="flex items-center gap-2">
                  <Button
                    variant="ghost"
                    size="sm"
                    className="h-7"
                    onClick={copyExpression}
                    disabled={!expression.trim()}
                    title="复制表达式"
                  >
                    {copied ? (
                      <CheckCircle2 className="h-3.5 w-3.5 text-emerald-400" />
                    ) : (
                      <Copy className="h-3.5 w-3.5" />
                    )}
                    {copied ? '已复制' : '复制'}
                  </Button>
                </div>
              </div>
            </CardHeader>
            <CardContent className="space-y-3">
              <Textarea
                ref={textareaRef}
                placeholder="输入因子表达式，例如 ts_mean(close,5) / ts_mean(close,20) - 1"
                value={expression}
                onChange={(e) => handleExpressionChange(e.target.value)}
                className="font-mono text-xs min-h-[120px] resize-y"
                spellCheck={false}
              />

              <div className="flex items-center gap-2 text-xs">
                <span className="text-muted-foreground">字符数:</span>
                <span className="font-mono tabular-nums">{expression.length}</span>
                <Separator orientation="vertical" className="h-4" />
                {parseError ? (
                  <span className="flex items-center gap-1 text-red-400">
                    <XCircle className="h-3 w-3" />
                    解析错误
                  </span>
                ) : parseResult ? (
                  <span className="flex items-center gap-1 text-emerald-400">
                    <CheckCircle2 className="h-3 w-3" />
                    解析成功
                  </span>
                ) : parseLoading ? (
                  <span className="flex items-center gap-1 text-muted-foreground">
                    <Loader2 className="h-3 w-3 animate-spin" />
                    解析中...
                  </span>
                ) : (
                  <span className="text-muted-foreground">等待输入...</span>
                )}
              </div>
            </CardContent>
          </Card>

          {/* Templates Section */}
          <Card className="flex flex-col">
            <CardHeader className="pb-2">
              <div className="flex items-center justify-between">
                <div>
                  <CardTitle className="text-sm flex items-center gap-2">
                    <Wand2 className="h-4 w-4 text-purple-400" />
                    表达式模板
                  </CardTitle>
                  <CardDescription>点击模板按钮快速插入到编辑器</CardDescription>
                </div>
                {categories.length > 0 && (
                  <Select
                    value={activeTemplateCategory}
                    onChange={(e) => setActiveTemplateCategory(e.target.value)}
                    options={[
                      { value: 'all', label: '全部' },
                      ...categories.map((c) => ({ value: c, label: c })),
                    ]}
                    className="h-7 w-36"
                  />
                )}
              </div>
            </CardHeader>
            <CardContent>
              <div className="grid grid-cols-2 gap-2">
                {filteredTemplates.map((tpl) => (
                  <Button
                    key={tpl.label}
                    variant="outline"
                    size="sm"
                    className="h-auto p-3 flex flex-col items-start text-left gap-1 hover:bg-accent/50 border-border/50"
                    onClick={() => insertTemplate(tpl)}
                    title={tpl.description}
                  >
                    <div className="flex items-center gap-2 w-full">
                      <span className="text-xs font-medium">{tpl.label}</span>
                      <Badge
                        variant="outline"
                        className={cn('text-[9px] ml-auto', CATEGORY_COLORS[tpl.category] || '')}
                      >
                        {tpl.category}
                      </Badge>
                    </div>
                    <code className="font-mono text-[10px] text-muted-foreground break-all">
                      {tpl.expression}
                    </code>
                  </Button>
                ))}
              </div>
            </CardContent>
          </Card>

          {/* Bottom Section: Parse Result + Compute */}
          <div className="grid grid-cols-[1fr_320px] gap-4">
            {/* Parse Result */}
            <Card className="flex flex-col">
              <CardHeader className="pb-2">
                <CardTitle className="text-sm">解析结果</CardTitle>
              </CardHeader>
              <CardContent className="space-y-3">
                {parseError ? (
                  <div className="text-xs text-red-400 bg-red-950/30 rounded p-3">
                    <div className="font-medium mb-1 flex items-center gap-1">
                      <XCircle className="h-3.5 w-3.5" /> 解析失败
                    </div>
                    <div>{parseError}</div>
                  </div>
                ) : parseResult ? (
                  <>
                    <div className="bg-accent/30 rounded p-3 space-y-2 text-xs">
                      <div className="font-mono text-amber-400 break-all">
                        {parseResult.expression}
                      </div>
                      {parseResult.simplified && (
                        <div>
                          <span className="text-muted-foreground text-[10px]">简化: </span>
                          <span className="font-mono text-emerald-400">
                            {parseResult.simplified}
                          </span>
                        </div>
                      )}
                      <div className="flex gap-4 text-muted-foreground">
                        <span>
                          节点: <b className="text-foreground">{parseResult.node_count}</b>
                        </span>
                        <span>
                          深度: <b className="text-foreground">{parseResult.depth}</b>
                        </span>
                        <span>
                          复杂度: <b className={complexityColor}>{complexityLevel}</b>
                        </span>
                      </div>
                    </div>

                    <div>
                      <div className="text-[10px] text-muted-foreground mb-1">变量</div>
                      <div className="flex gap-1.5 flex-wrap">
                        {parseResult.variables.length > 0 ? (
                          parseResult.variables.map((v) => (
                            <Badge key={v} variant="outline" className="text-[10px]">
                              {v}
                            </Badge>
                          ))
                        ) : (
                          <span className="text-[10px] text-muted-foreground">无</span>
                        )}
                      </div>
                    </div>

                    <div>
                      <div className="text-[10px] text-muted-foreground mb-1">函数</div>
                      <div className="flex gap-1.5 flex-wrap">
                        {parseResult.functions.length > 0 ? (
                          parseResult.functions.map((fn) => (
                            <Badge
                              key={fn}
                              variant="secondary"
                              className="text-[10px] bg-blue-600/20 text-blue-300"
                            >
                              {fn}
                            </Badge>
                          ))
                        ) : (
                          <span className="text-[10px] text-muted-foreground">无</span>
                        )}
                      </div>
                    </div>
                  </>
                ) : (
                  <div className="text-xs text-muted-foreground text-center py-6">
                    {expression.trim()
                      ? '正在解析表达式...'
                      : '在编辑器中输入表达式以查看解析结果'}
                  </div>
                )}
              </CardContent>
            </Card>

            {/* Compute Panel */}
            <Card className="flex flex-col">
              <CardHeader className="pb-2">
                <CardTitle className="text-sm flex items-center gap-2">
                  <Play className="h-4 w-4 text-emerald-400" />
                  因子计算
                </CardTitle>
                <CardDescription>触发因子计算并获取结果</CardDescription>
              </CardHeader>
              <CardContent className="space-y-3">
                <div className="space-y-2">
                  <div className="grid grid-cols-2 gap-2 text-xs">
                    <div className="bg-accent/20 rounded p-2">
                      <div className="text-[10px] text-muted-foreground">因子集</div>
                      <div className="font-medium">
                        {config.factor_set === 'alpha158' ? 'Alpha158' : 'Alpha360'}
                      </div>
                    </div>
                    <div className="bg-accent/20 rounded p-2">
                      <div className="text-[10px] text-muted-foreground">已选因子</div>
                      <div className="font-medium">{config.selected_factors.length}</div>
                    </div>
                  </div>
                </div>

                <Button
                  variant="default"
                  className="w-full bg-emerald-600 hover:bg-emerald-700"
                  size="default"
                  onClick={doCompute}
                  disabled={computeLoading || !expression.trim()}
                >
                  {computeLoading ? (
                    <>
                      <Loader2 className="h-4 w-4 animate-spin" />
                      计算中...
                    </>
                  ) : (
                    <>
                      <Play className="h-4 w-4" />
                      计算因子
                    </>
                  )}
                </Button>

                {computeResult && (
                  <div className="bg-emerald-950/30 border border-emerald-800/40 rounded p-3 space-y-2 text-xs">
                    <div className="flex items-center gap-1.5 text-emerald-400 font-medium">
                      <CheckCircle2 className="h-3.5 w-3.5" />
                      计算成功
                    </div>
                    <div className="grid grid-cols-2 gap-2">
                      <div>
                        <div className="text-[10px] text-muted-foreground">因子数</div>
                        <div className="font-bold tabular-nums">{computeResult.n_factors}</div>
                      </div>
                      <div>
                        <div className="text-[10px] text-muted-foreground">品种数</div>
                        <div className="font-bold tabular-nums">{computeResult.n_instruments}</div>
                      </div>
                    </div>
                    <div className="text-[10px] text-muted-foreground">
                      日期范围: {computeResult.date_range.start} ~ {computeResult.date_range.end}
                    </div>
                    {computeResult.factor_ids.length > 0 && (
                      <div>
                        <div className="text-[10px] text-muted-foreground mb-1">因子 ID</div>
                        <ScrollArea className="h-16">
                          <div className="space-y-0.5">
                            {computeResult.factor_ids.map((id) => (
                              <code key={id} className="font-mono text-[10px] text-emerald-300">
                                {id}
                              </code>
                            ))}
                          </div>
                        </ScrollArea>
                      </div>
                    )}
                  </div>
                )}

                {computeError && (
                  <div className="text-xs text-red-400 bg-red-950/30 rounded p-2">
                    {computeError}
                  </div>
                )}
              </CardContent>
            </Card>
          </div>
        </div>
      </div>
    </div>
  )
}