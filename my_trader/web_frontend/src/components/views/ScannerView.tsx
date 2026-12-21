import { useMemo, useState, useCallback, useRef, useEffect } from 'react'
import { Telescope, RefreshCw, Save, Trash2, Database } from 'lucide-react'
import { useVirtualizer } from '@tanstack/react-virtual'
import { Card, CardHeader } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { Button } from '@/components/ui/button'
import { Select } from '@/components/ui/select'
import { ScrollArea } from '@/components/ui/scroll-area'
import { useAppStore } from '@/stores/app'
import { fmt, fmtAmt, fmtPct, getInstrumentName, parseNumberInput } from '@/lib/format'
import { cn, devNoop } from '@/lib/utils'
import { toast } from 'sonner'
import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { pctChange } from '@/lib/quoteMath'

interface FilterRule {
  field: 'changePct' | 'last' | 'vol' | 'turnover' | 'amplitude' | 'spread' | 'turnoverRatio'
  op: '>' | '>=' | '<' | '<=' | '='
  // V7 (2026-08-07): value 允许 string —— 仅用于输入框编辑中间态('' / '-' 等),
  // 避免清空即被强写 0 导致无法重新输入; 消费处一律先做有限数收敛
  value: number | string
}

// 编辑中间态规则值收敛: 非有限数返回 NaN, 由调用方决定跳过或忽略
function ruleValueOf(v: number | string): number {
  return typeof v === 'number' ? v : parseNumberInput(v)
}

const FIELD_LABELS: Record<FilterRule['field'], string> = {
  changePct: '涨跌幅 %',
  last: '现价',
  vol: '成交量',
  turnover: '成交额',
  amplitude: '振幅 %',
  spread: '买卖价差 %',
  turnoverRatio: '价差比 ‰',
}

const OPS: FilterRule['op'][] = ['>', '>=', '<', '<=', '=']

const LS_PRESETS = 'hx-scanner-presets'

interface Preset { name: string; rules: FilterRule[] }

function loadPresets(): Preset[] {
  try {
    const raw = localStorage.getItem(LS_PRESETS)
    if (raw) {
      // J-019: 合法 JSON 但形状不对 (非数组 / 元素缺 name/rules) 时 presets.map 崩溃白屏, 校验后回退内置预设
      const parsed = JSON.parse(raw) as unknown
      if (
        Array.isArray(parsed)
        && parsed.every((p) => typeof p === 'object' && p !== null
          && typeof (p as Preset).name === 'string' && Array.isArray((p as Preset).rules))
      ) {
        return parsed as Preset[]
      }
      devNoop('ScannerView:loadPresets:bad-shape')
    }
  } catch (e) { devNoop('ScannerView:loadPresets', e) }
  return [
    { name: '强势股（涨>3%）', rules: [{ field: 'changePct', op: '>', value: 3 }] },
    { name: '高换手', rules: [{ field: 'turnover', op: '>', value: 1e8 }] },
    { name: '弱势股（跌>3%）', rules: [{ field: 'changePct', op: '<', value: -3 }] },
  ]
}

function savePresets(p: Preset[]) {
  try { localStorage.setItem(LS_PRESETS, JSON.stringify(p)) } catch (e) { devNoop('ScannerView:savePresets', e) }
}

interface BackendRow {
  instrument_id: string
  last_price: number
  pre_close: number
  bid_price: number
  ask_price: number
  high: number
  low: number
  volume: number
  turnover: number
  trade_date?: string
}

interface ScannerRow {
  id: string; name: string; last: number; pre: number; changePct: number;
  vol: number; turnover: number; amplitude: number; spread: number;
  turnoverRatio: number; bid: number; ask: number; high: number; low: number;
}

const SCANNER_ROW_HEIGHT = 24

function ScannerVirtualList({ items, onSelect }: { items: ScannerRow[]; onSelect: (id: string) => void }) {
  const parentRef = useRef<HTMLDivElement>(null)
  // @tanstack/react-virtual 的 useVirtualizer 返回不可 memoize 的 helper, React Compiler 无法稳定记忆化 — 库限制, 只能跳过
  // eslint-disable-next-line react-hooks/incompatible-library
  const rowVirtualizer = useVirtualizer({
    count: items.length,
    getScrollElement: () => parentRef.current,
    estimateSize: () => SCANNER_ROW_HEIGHT,
    overscan: 5,
  })

  return (
    <div
      ref={parentRef}
      className="overflow-auto"
      style={{ height: Math.min(items.length * SCANNER_ROW_HEIGHT, 400) }}
    >
      <div
        style={{ height: rowVirtualizer.getTotalSize(), position: 'relative' }}
      >
        {rowVirtualizer.getVirtualItems().map((virtualRow) => {
          const r = items[virtualRow.index]
          const cls = r.changePct > 0 ? 'text-up' : r.changePct < 0 ? 'text-down' : ''
          return (
            <div
              key={virtualRow.key}
              style={{
                position: 'absolute',
                top: 0,
                left: 0,
                width: '100%',
                height: virtualRow.size,
                transform: `translateY(${virtualRow.start}px)`,
              }}
              role="button"
              tabIndex={0}
              className="flex items-center cursor-pointer px-2 hover:bg-muted/40 border-b border-border/20 text-[10px] tabular-nums"
              onClick={() => onSelect(r.id)}
              onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); onSelect(r.id) } }}
              aria-label={`${r.id} ${r.name} 现价${fmt(r.last)} 涨跌${fmtPct(r.changePct)}`}
            >
              <div className="flex-1 text-left">
                <span className="font-mono">{r.id}</span>
                <span className="ml-1 text-muted-foreground">{r.name}</span>
              </div>
              <div className="flex-1 text-right font-mono">{fmt(r.last)}</div>
              <div className={cn('flex-1 text-right font-mono', cls)}>{fmtPct(r.changePct)}</div>
              <div className="flex-1 text-right font-mono">{fmtAmt(r.vol)}</div>
              <div className="flex-1 text-right font-mono">{fmtAmt(r.turnover)}</div>
              <div className="flex-1 text-right font-mono">{fmtPct(r.amplitude)}</div>
              <div className="flex-1 text-right font-mono">{r.spread.toFixed(3)}%</div>
            </div>
          )
        })}
      </div>
    </div>
  )
}

export function ScannerView() {
  const quotes = useAppStore((s) => s.quotes)
  const setSelected = useAppStore((s) => s.setSelectedInstrument)
  const [rules, setRules] = useState<FilterRule[]>([{ field: 'changePct', op: '>', value: 0 }])
  const [sortKey] = useState<FilterRule['field'] | 'id'>('changePct')
  const [sortDir] = useState<'asc' | 'desc'>('desc')
  const [search, setSearch] = useState('')
  const [presets, setPresets] = useState<Preset[]>(loadPresets)
  const [presetName, setPresetName] = useState('')
  const [mode, setMode] = useState<'live' | 'backend'>('live')
  const [historicalDate, setHistoricalDate] = useState('')
  const [exchange, setExchange] = useState<'' | 'SH' | 'SZ' | 'BJ'>('')
  const [backendRows, setBackendRows] = useState<BackendRow[]>([])
  const [backendLoading, setBackendLoading] = useState(false)
  const [backendError, setBackendError] = useState<string | null>(null)

  /* ─── 筛选 debounce：300ms 后再触发过滤，避免快速输入时频繁重算 ─── */
  const [debouncedSearch, setDebouncedSearch] = useState(search)
  const [debouncedRules, setDebouncedRules] = useState(rules)
  const debounceTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null)
  // R40-02：mount/unmount 守卫 — runBackendScan in-flight 在卸载后 resolve 不再调 setState
  const mountedRef = useRef(true)
  useEffect(() => {
    mountedRef.current = true
    return () => { mountedRef.current = false }
  }, [])

  const scheduleDebounce = useCallback(<T,>(value: T, setter: (v: T) => void, delay = 300) => {
    if (debounceTimerRef.current) clearTimeout(debounceTimerRef.current)
    debounceTimerRef.current = setTimeout(() => {
      setter(value)
      debounceTimerRef.current = null
    }, delay)
  }, [])

  useEffect(() => {
    return () => {
      if (debounceTimerRef.current) {
        clearTimeout(debounceTimerRef.current)
        debounceTimerRef.current = null
      }
    }
  }, [])

  function handleSearchChange(value: string) {
    setSearch(value)
    scheduleDebounce(value, setDebouncedSearch)
  }

  function handleRulesChange(newRules: FilterRule[]) {
    setRules(newRules)
    scheduleDebounce(newRules, setDebouncedRules)
  }

  async function runBackendScan() {
    if (!mountedRef.current) return
    setBackendLoading(true)
    setBackendError(null)
    try {
      const apiRules = rules
        .filter((r) => r.field !== 'turnoverRatio') // turnoverRatio 仅前端
        .map((r) => ({ field: r.field, op: r.op, value: ruleValueOf(r.value) }))
        // V7: 编辑中间态的规则不下发后端
        .filter((r) => Number.isFinite(r.value))
      const sortKeyApi = sortKey === 'turnoverRatio' ? 'spread' : sortKey
      const res = await fetch(apiUrl('/api/scanner/run'), {
        credentials: 'include',
        method: 'POST',
        headers: await authHeaders(true),
        body: JSON.stringify({
          rules: apiRules,
          trade_date: historicalDate || null,
          exchange: exchange || null,
          sort_key: sortKeyApi,
          sort_dir: sortDir,
          limit: 500,
        }),
      })
      // R40-02：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      if (!res.ok) {
        const j = await res.json().catch(() => ({}))
        throw new Error(j.detail || `HTTP ${res.status}`)
      }
      const j = await res.json()
      if (!mountedRef.current) return
      if (j.error) {
        // J-033: 后端 docstring 宣称的降级路径 —— DuckDB 不可用/无录制数据时回退 in-memory 实时过滤
        setBackendError(j.error)
        setBackendRows([])
        setMode('live')
        toast.info('DuckDB 不可用，已回退实时扫描')
        return
      }
      setBackendRows(Array.isArray(j.results) ? j.results : [])
      toast.success(`扫描完成：${j.count ?? 0} 条结果`)
    } catch (e) {
      if (mountedRef.current) {
        const msg = e instanceof Error ? e.message : String(e)
        setBackendError(msg)
        setBackendRows([])
        toast.error(`扫描失败：${msg}`)
      }
    } finally {
      if (mountedRef.current) setBackendLoading(false)
    }
  }

  const enriched = useMemo(() => {
    const out: Array<ScannerRow> = []
    if (mode === 'backend') {
      for (const r of backendRows) {
        if (!Number.isFinite(r.last_price) || !Number.isFinite(r.pre_close) || r.pre_close <= 0) continue
        const changePct = pctChange(r.last_price, r.pre_close)
        if (changePct == null) continue
        const high = r.high ?? 0
        const low = r.low ?? 0
        const amp = high > 0 && low > 0 ? (high - low) / r.pre_close : 0
        const ap = r.ask_price ?? 0
        const bp = r.bid_price ?? 0
        const spread = ap > 0 && bp > 0 ? (ap - bp) / ((ap + bp) / 2) : 0
        out.push({
          id: r.instrument_id,
          name: getInstrumentName(r.instrument_id),
          last: r.last_price,
          pre: r.pre_close,
          changePct,
          vol: r.volume ?? 0,
          turnover: r.turnover ?? 0,
          amplitude: amp * 100,
          spread: spread * 100,
          turnoverRatio: spread * 1000,
          bid: bp,
          ask: ap,
          high,
          low,
        })
      }
      return out
    }
    for (const q of quotes.values()) {
      if (q.last_price == null || !Number.isFinite(q.last_price)) continue
      if (q.pre_close == null || !Number.isFinite(q.pre_close) || q.pre_close <= 0) continue
      const changePct = pctChange(q.last_price, q.pre_close)
      if (changePct == null) continue
      const high = q.high ?? 0
      const low = q.low ?? 0
      const amp = high > 0 && low > 0 ? (high - low) / q.pre_close : 0
      const askPrice = q.ask_price ?? 0
      const bidPrice = q.bid_price ?? 0
      const spread = askPrice > 0 && bidPrice > 0
        ? (askPrice - bidPrice) / ((askPrice + bidPrice) / 2)
        : 0
      out.push({
        id: q.instrument_id,
        name: getInstrumentName(q.instrument_id),
        last: q.last_price,
        pre: q.pre_close,
        changePct,
        vol: q.volume ?? 0,
        turnover: q.turnover ?? 0,
        amplitude: amp * 100,
        spread: spread * 100,
        turnoverRatio: spread * 1000,
        bid: bidPrice,
        ask: askPrice,
        high,
        low,
      })
    }
    return out
  }, [quotes, mode, backendRows])

  const filtered = useMemo(() => {
    let res = enriched
    if (debouncedSearch.trim()) {
      const q = debouncedSearch.trim().toLowerCase()
      res = res.filter((r) => r.id.toLowerCase().includes(q) || r.name.toLowerCase().includes(q))
    }
    for (const rule of debouncedRules) {
      const v = ruleValueOf(rule.value)
      // V7: 编辑中间态(空/'-')的规则值非有限数, 暂不参与过滤而非按 0 过滤
      if (!Number.isFinite(v)) continue
      res = res.filter((r) => {
        const x = r[rule.field]
        if (!Number.isFinite(x)) return false
        switch (rule.op) {
          case '>': return x > v
          case '>=': return x >= v
          case '<': return x < v
          case '<=': return x <= v
          case '=': return Math.abs(x - v) < 1e-9
        }
      })
    }
    res = [...res].sort((a, b) => {
      const ax = sortKey === 'id' ? 0 : a[sortKey]
      const bx = sortKey === 'id' ? 0 : b[sortKey]
      const aa = sortKey === 'id' ? a.id : ax
      const bb = sortKey === 'id' ? b.id : bx
      if (typeof aa === 'string' && typeof bb === 'string') {
        return sortDir === 'asc' ? aa.localeCompare(bb) : bb.localeCompare(aa)
      }
      const an = aa as number
      const bn = bb as number
      return sortDir === 'asc' ? an - bn : bn - an
    })
    return res
  }, [enriched, debouncedRules, sortKey, sortDir, debouncedSearch])

  function applyPreset(p: Preset) {
    handleRulesChange(p.rules)
    toast.success(`已加载预设：${p.name}`)
  }

  function saveCurrentAsPreset() {
    const n = presetName.trim()
    if (!n) { toast.error('请输入预设名'); return }
    // V7: 预设落盘前把编辑中间态规则值收敛为 number (非有限数归 0), 保持持久化契约稳定
    const cleanRules = rules.map((r) => {
      const v = ruleValueOf(r.value)
      return { ...r, value: Number.isFinite(v) ? v : 0 }
    })
    const next = [...presets.filter((p) => p.name !== n), { name: n, rules: cleanRules }]
    setPresets(next)
    savePresets(next)
    setPresetName('')
    setDebouncedRules(rules)
    toast.success(`已保存：${n}`)
  }

  function deletePreset(name: string) {
    const next = presets.filter((p) => p.name !== name)
    setPresets(next)
    savePresets(next)
  }

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex flex-wrap items-center gap-2 border-b bg-card px-3 py-1.5">
        <Telescope className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">市场扫描器</span>
        <span className="ml-1 font-mono text-[10px] text-muted-foreground">{filtered.length} / {enriched.length}</span>
        <Select
          value={mode}
          onChange={(e) => setMode(e.target.value as 'live' | 'backend')}
          options={[
            { value: 'live', label: '实时（前端）' },
            { value: 'backend', label: '历史（DuckDB）' },
          ]}
          className="h-7 w-32 text-[10px]"
        />
        {mode === 'backend' && (
          <>
            <Input
              type="date"
              value={historicalDate}
              onChange={(e) => setHistoricalDate(e.target.value)}
              className="h-7 w-32 text-[10px]"
              placeholder="交易日"
            />
            <Select
              value={exchange}
              onChange={(e) => setExchange(e.target.value as '' | 'SH' | 'SZ' | 'BJ')}
              options={[
                { value: '', label: '全部交易所' },
                { value: 'SH', label: '上交所' },
                { value: 'SZ', label: '深交所' },
                { value: 'BJ', label: '北交所' },
              ]}
              className="h-7 w-24 text-[10px]"
            />
            <Button
              size="sm" variant="default" className="h-7 px-2 text-[10px]"
              onClick={runBackendScan}
              disabled={backendLoading}
            >
              <Database className="mr-1 h-3 w-3" />
              {backendLoading ? '扫描中…' : '运行'}
            </Button>
            {backendError && (
              <span className="text-[10px] text-destructive">{backendError}</span>
            )}
          </>
        )}
        <Input
          value={search}
          onChange={(e) => handleSearchChange(e.target.value)}
          placeholder="代码 / 名称"
          className="h-7 w-40 text-xs"
        />
        <div className="ml-auto flex items-center gap-1">
          <Input
            value={presetName}
            onChange={(e) => setPresetName(e.target.value)}
            placeholder="预设名"
            className="h-7 w-28 text-xs"
          />
          <Button size="sm" variant="outline" className="h-7 px-2 text-[10px]" onClick={saveCurrentAsPreset}>
            <Save className="mr-1 h-3 w-3" />保存
          </Button>
          {/* [Phase 3 PR-G] 嵌入 AskAI — 用自然语言描述选股需求, 给出更优筛选规则建议 */}
                  </div>
      </div>

      <div className="flex-1 overflow-hidden">
        <div className="flex h-full">
          <Card className="m-2 w-72 shrink-0">
            <CardHeader className="space-y-2 p-3">
              <div className="flex items-center justify-between">
                <span className="text-[11px] font-semibold">筛选规则</span>
                <Button
                  size="sm" variant="ghost" className="h-6 px-2 text-[10px]"
                  onClick={() => handleRulesChange([...rules, { field: 'changePct', op: '>', value: 0 }])}
                >
                  + 添加
                </Button>
              </div>
              {rules.map((r, i) => (
                <div key={`${r.field}-${r.op}-${i}`} className="grid grid-cols-[1fr_minmax(50px,60px)_minmax(60px,70px)_22px] items-center gap-1">
                  <Select
                    value={r.field}
                    onChange={(e) => handleRulesChange(rules.map((x, j) => j === i ? { ...x, field: e.target.value as FilterRule['field'] } : x))}
                    options={(Object.keys(FIELD_LABELS) as FilterRule['field'][]).map((f) => ({ value: f, label: FIELD_LABELS[f] }))}
                    className="h-7 text-[10px]"
                  />
                  <Select
                    value={r.op}
                    onChange={(e) => handleRulesChange(rules.map((x, j) => j === i ? { ...x, op: e.target.value as FilterRule['op'] } : x))}
                    options={OPS.map((o) => ({ value: o, label: o }))}
                    className="h-7 text-[10px]"
                  />
                  <Input
                    type="number"
                    value={r.value}
                    onChange={(e) => {
                      const raw = e.target.value
                      // V7 (2026-08-07): 清空/中间态('-' 等)保留原始字符串, 不再强写 0;
                      // 只有解析出有限数才落 number, 过滤/后端消费处经 ruleValueOf 收敛
                      const v = parseNumberInput(raw)
                      handleRulesChange(rules.map((x, j) => j === i ? { ...x, value: Number.isFinite(v) ? v : raw } : x))
                    }}
                    className="h-7 text-[10px] font-mono"
                  />
                  <Button
                    size="sm" variant="ghost" className="h-7 w-6 p-0"
                    onClick={() => handleRulesChange(rules.filter((_, j) => j !== i))}
                    aria-label="删除筛选条件"
                  >
                    <Trash2 className="h-3 w-3 text-destructive" />
                  </Button>
                </div>
              ))}

              <div className="border-t pt-2">
                <div className="mb-1 text-[10px] font-semibold text-muted-foreground">预设</div>
                <div className="space-y-1">
                  {presets.map((p) => (
                    <div key={p.name} className="flex items-center gap-1">
                      <Button
                        size="sm" variant="outline"
                        className="h-6 flex-1 justify-start px-2 text-[10px]"
                        onClick={() => applyPreset(p)}
                      >
                        {p.name}
                      </Button>
                      <Button size="sm" variant="ghost" className="h-6 w-6 p-0" onClick={() => deletePreset(p.name)} aria-label={`删除预设 ${p.name}`}>
                        <Trash2 className="h-3 w-3 text-destructive" />
                      </Button>
                    </div>
                  ))}
                </div>
              </div>
            </CardHeader>
          </Card>

          <div className="flex-1 overflow-hidden p-2">
            <ScrollArea className="h-full">
              {filtered.length === 0 ? (
                <div className="flex h-48 flex-col items-center justify-center gap-2 text-muted-foreground">
                  <RefreshCw className="h-4 w-4" />
                  <span className="text-[10px]">无匹配结果</span>
                </div>
              ) : (
                <div className="flex flex-col">
                  <div className="flex border-b bg-card px-2 py-1 text-[10px] text-muted-foreground">
                    {(['代码', '现价', '涨跌幅', '成交量', '成交额', '振幅', '价差%'] as const).map((label, i) => (
                      <div key={label} className={cn('flex-1 text-right', i === 0 && 'text-left')}>{label}</div>
                    ))}
                  </div>
                  <ScannerVirtualList
                    items={filtered.slice(0, 500)}
                    onSelect={setSelected}
                  />
                  {filtered.length > 500 && (
                    <div className="py-2 text-center text-[10px] text-muted-foreground">
                      仅显示前 500 条（共 {filtered.length} 条匹配）
                    </div>
                  )}
                </div>
              )}
            </ScrollArea>
          </div>
        </div>
      </div>
    </div>
  )
}
