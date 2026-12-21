/**
 * LakehouseView — Phase 2 S2.1-S2.3 L1 集成 (2026-05-24).
 *
 * 后端: python/lakehouse/ (Iceberg catalog + DuckDB reader + in-house FeatureStore)
 *
 * 集成审计 F5 修复 — lakehouse 模块已落地但"无 REST 路由 / 看不见", 本视图填这个缺。
 *
 * 三个 Tab:
 * - Catalog: 5 张 Iceberg 表 + 健康 + 选中表 stats + preview
 * - Feature Views: 4 个标准 FeatureView 元数据 (含 ADR 说明: 自研非 Feast)
 * - SQL: ad-hoc DuckDB 查询 (read-only, 前端 + 后端双重 SELECT-only 校验)
 *
 * 端点:
 *   GET  /api/lakehouse/health
 *   GET  /api/lakehouse/catalog
 *   GET  /api/lakehouse/tables/{table}/stats
 *   GET  /api/lakehouse/tables/{table}/preview?limit=N (hive 需 ds/de)
 *   GET  /api/lakehouse/feature_views
 *   POST /api/lakehouse/query  (admin only)
 */
import { useCallback, useEffect, useRef, useState } from 'react'
import { Database, RefreshCw, Play, Table as TableIcon } from 'lucide-react'
import { Card, CardHeader, CardTitle, CardContent, CardDescription } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { Input } from '@/components/ui/input'
import { ScrollArea } from '@/components/ui/scroll-area'
import { EmptyState } from '@/components/ui/empty-state'
import { Tabs, TabsList, TabsTrigger, TabsContent } from '@/components/ui/tabs'
import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { lakehouseGet, lakehousePost } from '@/lib/lakehouseApi'
import { devNoop } from '@/lib/utils'
import { frontValidateSql } from '@/lib/lakehouseSql'
import { toast } from 'sonner'

// A2（湖仓重设计）: catalog 的 tables 元素从「Iceberg 表」扩为挂载源清单
// （hive / iceberg / sqlite 三类, SPEC §2.3 命名口径）。
interface LakehouseTable {
  name: string
  kind: string
  id_column: string | null
  id_format: string
  note: string
}

interface HiveDateRange {
  start: string
  end: string
}

interface CatalogResponse {
  success: boolean
  namespace: string
  catalog_ok: boolean
  tables: LakehouseTable[]
  sources_unavailable?: Record<string, string>
  error?: string
}

interface HealthResponse {
  success: boolean
  catalog_ok: boolean
  namespace: string
  sources: Record<string, string>
  table_count: number
  error: string | null
}

interface TableField {
  field_id: number | null
  name: string
  type: string
  required: boolean
  doc: string
}

interface TableStats {
  success: boolean
  table: string
  namespace: string
  kind?: string
  exists: boolean
  row_count: number | null
  latest_ts: string | null
  field_count: number
  fields: TableField[]
  note?: string
}

interface PreviewResponse {
  success: boolean
  table: string
  exists: boolean
  limit: number
  columns: string[]
  rows: Record<string, unknown>[]
}

interface FeatureViewEntity {
  name: string
  join_key: string
  description: string
}
interface FeatureViewField {
  name: string
  dtype: string
  description: string
}
interface FeatureViewItem {
  name: string
  entities: FeatureViewEntity[]
  schema: FeatureViewField[]
  source_table: string
  timestamp_column: string
  ttl_seconds: number
  online: boolean
  description: string
}
interface FeatureViewsResponse {
  success: boolean
  implementation: string
  implementation_note: string
  total: number
  views: FeatureViewItem[]
}

interface QueryResponse {
  success: boolean
  columns: string[]
  rows: Record<string, unknown>[]
  row_count: number
  truncated: boolean
  max_rows: number
}

// FORBIDDEN_SQL / frontValidateSql 已抽到 @/lib/lakehouseSql (组件文件只导出组件)。

function fmtTTL(seconds: number): string {
  if (seconds >= 86400 * 365) return `${Math.round(seconds / 86400 / 365)}y`
  if (seconds >= 86400) return `${Math.round(seconds / 86400)}d`
  if (seconds >= 3600) return `${Math.round(seconds / 3600)}h`
  return `${seconds}s`
}

export function LakehouseView() {
  const [catalog, setCatalog] = useState<CatalogResponse | null>(null)
  const [health, setHealth] = useState<HealthResponse | null>(null)
  const [fviews, setFviews] = useState<FeatureViewsResponse | null>(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const [selectedTable, setSelectedTable] = useState<string | null>(null)
  // J-016: loadTableDetail 请求序号 (丢弃过期响应)
  const loadTableDetailSeqRef = useRef(0)
  const [tableStats, setTableStats] = useState<TableStats | null>(null)
  const [tablePreview, setTablePreview] = useState<PreviewResponse | null>(null)
  const [hiveDateRange, setHiveDateRange] = useState<HiveDateRange>({ start: '', end: '' })

  const [sqlInput, setSqlInput] = useState('SELECT 1 AS one')
  const [sqlResult, setSqlResult] = useState<QueryResponse | null>(null)
  const [sqlError, setSqlError] = useState<string | null>(null)
  const [sqlRunning, setSqlRunning] = useState(false)

  const [activeTab, setActiveTab] = useState<'catalog' | 'features' | 'sql'>('catalog')
  const [kernelAvailable, setKernelAvailable] = useState<boolean | null>(null)
  const [kernelCacheInstruments, setKernelCacheInstruments] = useState<number | null>(null)

  const loadOverview = useCallback(async () => {
    setLoading(true)
    setError(null)
    try {
      // 2026-08 复验修复: lakehouse 模块缺失属已知预期降级 (503
      // lakehouse_module_unavailable). 旧实现并行发 health/catalog/feature_views
      // 3 条请求, 模块缺失时每次打开刷 3+ 条 console 503 资源错误.
      // 现改为先探测 /health: 503 → 静默降级 (不再发后续请求,
      // 仅保留 1 条探测级 503), 正常时才拉 catalog/feature_views.
      const rH = await lakehouseGet<HealthResponse>('/api/lakehouse/health')
      if (rH.status === 503) {
        setError('分析面暂不可用 (LK503)，请联系支持并提供该代码')
        return
      }
      const [rC, rF] = await Promise.all([
        lakehouseGet<CatalogResponse>('/api/lakehouse/catalog'),
        lakehouseGet<FeatureViewsResponse>('/api/lakehouse/feature_views'),
      ])
      if (rC.status === 503) {
        setError('分析面暂不可用 (LK503)，请联系支持并提供该代码')
        return
      }
      if (rH.ok && rH.data) setHealth(rH.data)
      if (rC.ok && rC.data) setCatalog(rC.data)
      if (rF.ok && rF.data) setFviews(rF.data)
    } catch (e) {
      const msg = e instanceof Error ? e.message : '网络异常'
      setError(msg)
      toast.error(`Lakehouse 数据加载失败: ${msg}`)
      devNoop('LakehouseView:overview')
    } finally {
      setLoading(false)
    }
  }, [])

  // eslint-disable-next-line react-hooks/set-state-in-effect -- 与 KGView/ABLiveView 同 pattern
  useEffect(() => { void loadOverview() }, [loadOverview])

  // 对照卡复用诊断聚合 REST（内部仍是 cmd_kernel_snapshot），不另开 IPC。
  useEffect(() => {
    if (activeTab !== 'catalog') return
    let active = true
    async function pullKernel() {
      try {
        const r = await fetch(apiUrl('/api/diagnostics/summary'), {
          credentials: 'include',
          headers: await authHeaders(),
        })
        if (!active) return
        if (await handleAuthError(r)) return
        if (!r.ok) {
          setKernelAvailable(false)
          setKernelCacheInstruments(null)
          return
        }
        const data = await r.json() as { kernel?: { available?: boolean; snapshot?: { cache?: { instruments?: number } } } }
        const instruments = data.kernel?.snapshot?.cache?.instruments
        if (data.kernel?.available && typeof instruments === 'number') {
          setKernelAvailable(true)
          setKernelCacheInstruments(instruments)
        } else {
          setKernelAvailable(false)
          setKernelCacheInstruments(null)
        }
      } catch {
        if (active) {
          setKernelAvailable(false)
          setKernelCacheInstruments(null)
        }
      }
    }
    void pullKernel()
    const id = window.setInterval(pullKernel, 10000)
    return () => { active = false; window.clearInterval(id) }
  }, [activeTab])

  const loadTableDetail = useCallback(async (name: string, dateRange?: HiveDateRange) => {
    // J-016: 快速切换两张表时旧响应可把 stats/preview 错配到新选中表名下, 序号守卫丢弃过期响应
    const seq = ++loadTableDetailSeqRef.current
    setSelectedTable(name)
    setTableStats(null)
    setTablePreview(null)
    try {
      const tableKind = catalog?.tables.find((table) => table.name === name)?.kind
      const isHive = tableKind === 'hive'
      const hasDateRange = Boolean(dateRange?.start && dateRange?.end)
      const dateQuery = hasDateRange
        ? `?ds=${encodeURIComponent(dateRange?.start ?? '')}&de=${encodeURIComponent(dateRange?.end ?? '')}`
        : ''
      const previewUrl = isHive && !hasDateRange
        ? null
        : apiUrl(`/api/lakehouse/tables/${encodeURIComponent(name)}/preview?limit=20${isHive ? `&ds=${encodeURIComponent(dateRange?.start ?? '')}&de=${encodeURIComponent(dateRange?.end ?? '')}` : ''}`)
      const [rs, rp] = await Promise.all([
        fetch(apiUrl(`/api/lakehouse/tables/${encodeURIComponent(name)}/stats${isHive ? dateQuery : ''}`), {
          credentials: 'include',
          headers: await authHeaders(),
        }),
        previewUrl
          ? fetch(previewUrl, {
              credentials: 'include',
              headers: await authHeaders(),
            })
          : Promise.resolve(null),
      ])
      if (seq !== loadTableDetailSeqRef.current) return
      if (await handleAuthError(rs)) return
      if (rp && await handleAuthError(rp)) return
      for (const response of [rs, rp]) {
        if (response && !response.ok) {
          const error = await response.json().catch(() => null) as { detail?: unknown } | null
          const detail = typeof error?.detail === 'string' ? error.detail : `HTTP ${response.status}`
          throw new Error(detail === 'source_unavailable' ? '数据源不可用' : detail)
        }
      }
      const stats = await rs.json()
      const preview = rp ? await rp.json() : null
      if (seq !== loadTableDetailSeqRef.current) return
      setTableStats(stats)
      if (preview) setTablePreview(preview)
    } catch (e) {
      if (seq !== loadTableDetailSeqRef.current) return
      toast.error(`表详情加载失败: ${e instanceof Error ? e.message : '网络异常'}`)
    }
  }, [catalog])

  const runQuery = useCallback(async () => {
    const valError = frontValidateSql(sqlInput)
    if (valError) {
      setSqlError(valError)
      return
    }
    setSqlError(null)
    setSqlResult(null)
    setSqlRunning(true)
    try {
      const res = await lakehousePost<QueryResponse, { sql: string; max_rows: number }>(
        '/api/lakehouse/query',
        { sql: sqlInput, max_rows: 200 },
      )
      if (res.status === 403) {
        setSqlError('SQL 控制台需要 admin 角色')
        return
      }
      if (!res.ok) {
        const detail = res.data && typeof res.data === 'object'
          ? (res.data as { detail?: unknown }).detail
          : undefined
        setSqlError(typeof detail === 'string' ? detail : `HTTP ${res.status}`)
        return
      }
      setSqlResult(res.data)
    } catch (e) {
      setSqlError(e instanceof Error ? e.message : '网络异常')
    } finally {
      setSqlRunning(false)
    }
  }, [sqlInput])

  return (
    <ScrollArea className="h-full">
      <div className="space-y-4 p-4">
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-2">
            <Database className="h-4 w-4 text-primary" />
            <h2 className="text-sm font-semibold">Lakehouse — Phase 2 S2.1-S2.3</h2>
            <Badge variant="outline" className="text-[10px]">
              Iceberg + DuckDB + in-house FeatureStore
            </Badge>
          </div>
          <div className="flex gap-2">
                        <Button size="sm" variant="outline" onClick={() => void loadOverview()} disabled={loading}>
              <RefreshCw className={loading ? 'mr-1 h-3.5 w-3.5 animate-spin' : 'mr-1 h-3.5 w-3.5'} />
              刷新
            </Button>
          </div>
        </div>

        {error && (
          <Card className="border-destructive/40 bg-destructive/5">
            <CardContent className="p-3 text-xs text-destructive" data-testid="lakehouse-error">
              {error}
            </CardContent>
          </Card>
        )}

        {health && (
          <Card data-testid="lakehouse-health">
            <CardHeader className="pb-2">
              <CardTitle className="text-xs">健康状态</CardTitle>
              <CardDescription className="text-[10px]">
                namespace=<span className="font-mono">{health.namespace}</span> ·
                挂载源 {health.table_count} 张 ·
                Iceberg catalog={String(health.catalog_ok)}
              </CardDescription>
            </CardHeader>
            <CardContent>
              <div className="flex flex-wrap gap-2">
                {Object.entries(health.sources ?? {}).map(([kind, status]) => (
                  <Badge
                    key={kind}
                    variant={status === 'ok' ? 'secondary' : 'outline'}
                    className={`text-[10px] ${status === 'ok' ? '' : 'text-muted-foreground'}`}
                  >
                    {status === 'ok' ? `✓ ${kind}` : `· ${kind}: ${status}`}
                  </Badge>
                ))}
              </div>
              <p className="mt-2 text-[10px] text-muted-foreground">
                hive / iceberg / sqlite 逐源可达性；单源降级不影响其余源的分析查询。
              </p>
            </CardContent>
          </Card>
        )}

        <Tabs
          value={activeTab}
          onValueChange={(v) => setActiveTab(v as 'catalog' | 'features' | 'sql')}
        >
          <TabsList className="text-[11px]">
            <TabsTrigger value="catalog" data-testid="lakehouse-tab-catalog">Catalog</TabsTrigger>
            <TabsTrigger value="features" data-testid="lakehouse-tab-features">Feature Views</TabsTrigger>
            <TabsTrigger value="sql" data-testid="lakehouse-tab-sql">SQL 控制台</TabsTrigger>
          </TabsList>

          {/* ── Catalog tab ─────────────────────────────────────── */}
          <TabsContent value="catalog" className="space-y-3 pt-2">
            <Card data-testid="lakehouse-tables">
              <CardHeader className="pb-2">
                <CardTitle className="text-xs">挂载源清单（hive / iceberg / sqlite）</CardTitle>
              </CardHeader>
              <CardContent className="p-0">
                {!catalog || catalog.tables.length === 0 ? (
                  <EmptyState
                    icon={TableIcon}
                    title="无挂载源"
                    description={loading ? '加载中...' : '未发现任何数据源（目录/库不存在属正常形态）'}
                  />
                ) : (
                  <div>
                    {catalog.tables.map((t) => (
                      <button
                        key={t.name}
                        onClick={() => {
                          if (t.kind === 'hive') setHiveDateRange({ start: '', end: '' })
                          void loadTableDetail(t.name)
                        }}
                        className={`flex w-full items-center justify-between border-b border-border/30 px-3 py-2 text-left text-[11px] hover:bg-muted ${
                          selectedTable === t.name ? 'bg-muted' : ''
                        }`}
                        data-testid={`lakehouse-table-row-${t.name}`}
                      >
                        <div className="flex items-center gap-2">
                          <span className="font-mono">{t.name}</span>
                          <Badge variant="secondary" className="text-[9px]">{t.kind}</Badge>
                        </div>
                        <div className="flex items-center gap-2 text-[10px] text-muted-foreground">
                          <span title={t.note}>{t.id_column ? `id: ${t.id_column}` : '无标的维'}</span>
                        </div>
                      </button>
                    ))}
                  </div>
                )}
              </CardContent>
            </Card>

            {selectedTable && catalog?.tables.find((table) => table.name === selectedTable)?.kind === 'hive' && (
              <Card data-testid="lakehouse-hive-window">
                <CardHeader className="pb-2">
                  <CardTitle className="text-xs">Hive 日期窗口</CardTitle>
                  <CardDescription className="text-[10px]">
                    Hive 行数和预览必须指定分区日期范围。
                  </CardDescription>
                </CardHeader>
                <CardContent className="flex flex-wrap items-end gap-2">
                  <label className="text-[10px] text-muted-foreground">
                    开始日期
                    <Input
                      aria-label="开始日期"
                      type="date"
                      value={hiveDateRange.start}
                      onChange={(event) => setHiveDateRange((current) => ({ ...current, start: event.target.value }))}
                      className="mt-1 h-8 text-xs"
                    />
                  </label>
                  <label className="text-[10px] text-muted-foreground">
                    结束日期
                    <Input
                      aria-label="结束日期"
                      type="date"
                      value={hiveDateRange.end}
                      onChange={(event) => setHiveDateRange((current) => ({ ...current, end: event.target.value }))}
                      className="mt-1 h-8 text-xs"
                    />
                  </label>
                  <Button
                    size="sm"
                    disabled={!hiveDateRange.start || !hiveDateRange.end || hiveDateRange.start > hiveDateRange.end}
                    onClick={() => void loadTableDetail(selectedTable, hiveDateRange)}
                  >
                    加载窗口
                  </Button>
                </CardContent>
              </Card>
            )}

            {selectedTable && tableStats && (
              <Card data-testid="lakehouse-table-detail">
                <CardHeader className="pb-2">
                  <CardTitle className="text-xs">
                    {selectedTable} — 字段定义
                    {tableStats.row_count !== null && (
                      <span className="ml-2 font-mono text-muted-foreground">
                        {tableStats.row_count} rows
                      </span>
                    )}
                    {tableStats.latest_ts && (
                      <span className="ml-2 font-mono text-[10px] text-muted-foreground">
                        latest_ts={tableStats.latest_ts}
                      </span>
                    )}
                  </CardTitle>
                </CardHeader>
                <CardContent className="p-0">
                  <div className="max-h-72 overflow-y-auto">
                    <table className="w-full text-[10px]">
                      <thead className="sticky top-0 border-b bg-card">
                        <tr>
                          <th className="px-2 py-1 text-left font-mono">id</th>
                          <th className="px-2 py-1 text-left">name</th>
                          <th className="px-2 py-1 text-left">type</th>
                          <th className="px-2 py-1 text-left">req</th>
                          <th className="px-2 py-1 text-left">doc</th>
                        </tr>
                      </thead>
                      <tbody>
                        {tableStats.fields.map((f) => (
                          <tr key={f.field_id} className="border-b border-border/30">
                            <td className="px-2 py-1 font-mono tabular-nums">{f.field_id}</td>
                            <td className="px-2 py-1 font-mono">{f.name}</td>
                            <td className="px-2 py-1 text-muted-foreground">{f.type}</td>
                            <td className="px-2 py-1">{f.required ? '✓' : ''}</td>
                            <td className="px-2 py-1 text-muted-foreground">{f.doc}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </CardContent>
              </Card>
            )}

            {selectedTable && tablePreview && (
              <Card data-testid="lakehouse-table-preview">
                <CardHeader className="pb-2">
                  <CardTitle className="text-xs">
                    {selectedTable} — 预览 (最多 20 行, 按 frame_ts 倒序)
                  </CardTitle>
                </CardHeader>
                <CardContent className="p-0">
                  {tablePreview.rows.length === 0 ? (
                    <EmptyState
                      icon={TableIcon}
                      title="无数据"
                      description={
                        tablePreview.exists
                          ? '表已创建但还没数据 — 运行一次批量写入任务后刷新'
                          : '表尚未 bootstrap'
                      }
                    />
                  ) : (
                    <div className="max-h-72 overflow-auto">
                      <table className="w-full text-[10px]">
                        <thead className="sticky top-0 border-b bg-card">
                          <tr>
                            {tablePreview.columns.map((c) => (
                              <th key={c} className="px-2 py-1 text-left font-mono whitespace-nowrap">
                                {c}
                              </th>
                            ))}
                          </tr>
                        </thead>
                        <tbody>
                          {tablePreview.rows.map((row, i) => (
                            <tr key={i} className="border-b border-border/30">
                              {tablePreview.columns.map((c) => (
                                <td key={c} className="px-2 py-1 font-mono whitespace-nowrap">
                                  {row[c] === null || row[c] === undefined ? '·' : String(row[c])}
                                </td>
                              ))}
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  )}
                </CardContent>
              </Card>
            )}

            <Card data-testid="lakehouse-kernel-compare">
              <CardHeader className="pb-2">
                <CardTitle className="text-xs">运行时 Cache vs Catalog</CardTitle>
                <CardDescription className="text-[10px]">
                  Cache = 本进程内存；Catalog = 落盘。对不上不表示故障。
                </CardDescription>
              </CardHeader>
              <CardContent className="space-y-1.5 text-[11px]">
                {kernelAvailable === true ? (
                  <div className="flex items-baseline justify-between">
                    <span className="text-muted-foreground">运行时 Cache 合约数</span>
                    <span className="font-mono tabular-nums">{kernelCacheInstruments}</span>
                  </div>
                ) : (
                  <p className="text-muted-foreground">主引擎未提供内核快照</p>
                )}
                <div className="flex items-baseline justify-between">
                  <span className="text-muted-foreground">hive quotes 源</span>
                  <span className="font-mono tabular-nums">
                    {catalog?.tables.some((t) => t.name === 'quotes')
                      ? '已挂载（SQL 须带 tables+date_range）'
                      : '—'}
                  </span>
                </div>
              </CardContent>
            </Card>
          </TabsContent>

          {/* ── Feature Views tab ───────────────────────────────── */}
          <TabsContent value="features" className="space-y-3 pt-2">
            {fviews && (
              <Card data-testid="lakehouse-feature-adr" className="border-amber-500/30 bg-amber-500/5">
                <CardContent className="p-3 text-[11px]">
                  <div className="flex items-center gap-2">
                    <Badge variant="secondary" className="text-[10px]">
                      实现: {fviews.implementation}
                    </Badge>
                    <span className="text-muted-foreground">{fviews.implementation_note}</span>
                  </div>
                </CardContent>
              </Card>
            )}
            {!fviews ? (
              <EmptyState
                icon={Database}
                title="加载中..."
                description="正在拉取 STANDARD_FEATURE_VIEWS"
              />
            ) : (
              fviews.views.map((v) => (
                <Card key={v.name} data-testid={`lakehouse-feature-${v.name}`}>
                  <CardHeader className="pb-2">
                    <CardTitle className="text-xs">{v.name}</CardTitle>
                    <CardDescription className="text-[10px]">
                      source=<span className="font-mono">{v.source_table}</span> ·
                      ts_col=<span className="font-mono">{v.timestamp_column}</span> ·
                      ttl={fmtTTL(v.ttl_seconds)} ·
                      online={String(v.online)}
                    </CardDescription>
                  </CardHeader>
                  <CardContent className="space-y-2 p-3 pt-0">
                    <div className="text-[10px] text-muted-foreground">{v.description}</div>
                    <div className="space-y-1">
                      <div className="text-[10px] font-semibold">Entities</div>
                      <div className="flex flex-wrap gap-1">
                        {v.entities.map((e) => (
                          <Badge key={e.name} variant="outline" className="text-[9px]">
                            {e.name} (join={e.join_key})
                          </Badge>
                        ))}
                      </div>
                    </div>
                    <div className="space-y-1">
                      <div className="text-[10px] font-semibold">Schema</div>
                      <div className="flex flex-wrap gap-1">
                        {v.schema.map((f) => (
                          <Badge key={f.name} variant="secondary" className="text-[9px]">
                            {f.name}: {f.dtype}
                          </Badge>
                        ))}
                      </div>
                    </div>
                  </CardContent>
                </Card>
              ))
            )}
          </TabsContent>

          {/* ── SQL 控制台 tab ───────────────────────────────────── */}
          <TabsContent value="sql" className="space-y-3 pt-2">
            <Card>
              <CardHeader className="pb-2">
                <CardTitle className="text-xs">DuckDB SQL (read-only)</CardTitle>
                <CardDescription className="text-[10px]">
                  仅允许 SELECT / WITH / DESCRIBE / SHOW / EXPLAIN · 多语句和注释禁用 ·
                  最多返回 200 行 · 需要 admin 角色
                </CardDescription>
              </CardHeader>
              <CardContent className="space-y-2">
                <textarea
                  value={sqlInput}
                  onChange={(e) => setSqlInput(e.target.value)}
                  className="h-24 w-full rounded border border-border bg-background p-2 font-mono text-[11px] focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                  placeholder='SELECT * FROM "quotes" ORDER BY frame_ts DESC LIMIT 10'
                  spellCheck={false}
                  data-testid="lakehouse-sql-input"
                />
                <div className="flex items-center gap-2">
                  <Button size="sm" onClick={() => void runQuery()} disabled={sqlRunning}>
                    <Play className={sqlRunning ? 'mr-1 h-3.5 w-3.5 animate-pulse' : 'mr-1 h-3.5 w-3.5'} />
                    {sqlRunning ? '执行中...' : '运行'}
                  </Button>
                  <Input
                    readOnly
                    value={`字符数: ${sqlInput.length} / 4096`}
                    className="h-7 text-[10px]"
                  />
                </div>
                {sqlError && (
                  <div
                    className="rounded border border-destructive/40 bg-destructive/10 p-2 text-[11px] text-destructive"
                    data-testid="lakehouse-sql-error"
                  >
                    {sqlError}
                  </div>
                )}
              </CardContent>
            </Card>

            {sqlResult && (
              <Card data-testid="lakehouse-sql-result">
                <CardHeader className="pb-2">
                  <CardTitle className="text-xs">
                    结果 — {sqlResult.row_count} 行
                    {sqlResult.truncated && (
                      <Badge variant="outline" className="ml-2 text-[9px]">
                        truncated @ {sqlResult.max_rows}
                      </Badge>
                    )}
                  </CardTitle>
                </CardHeader>
                <CardContent className="p-0">
                  {sqlResult.rows.length === 0 ? (
                    <EmptyState icon={TableIcon} title="无结果" description="0 行返回" />
                  ) : (
                    <div className="max-h-96 overflow-auto">
                      <table className="w-full text-[10px]">
                        <thead className="sticky top-0 border-b bg-card">
                          <tr>
                            {sqlResult.columns.map((c) => (
                              <th key={c} className="px-2 py-1 text-left font-mono whitespace-nowrap">
                                {c}
                              </th>
                            ))}
                          </tr>
                        </thead>
                        <tbody>
                          {sqlResult.rows.map((row, i) => (
                            <tr key={i} className="border-b border-border/30">
                              {sqlResult.columns.map((c) => (
                                <td key={c} className="px-2 py-1 font-mono whitespace-nowrap">
                                  {row[c] === null || row[c] === undefined ? '·' : String(row[c])}
                                </td>
                              ))}
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                  )}
                </CardContent>
              </Card>
            )}
          </TabsContent>
        </Tabs>
      </div>
    </ScrollArea>
  )
}
