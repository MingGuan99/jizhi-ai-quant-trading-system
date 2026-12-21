import { useState, useCallback, useEffect } from 'react'
import { FileSpreadsheet, FileJson, FileText, FileTextIcon, Share2, Copy, Loader2, Check, FileArchive, LayoutTemplate, Palette, Database, Trash2, ScrollText } from 'lucide-react'
import { Dialog } from '@/components/ui/dialog'
import {
  getReport,
  shareResult,
  listShares,
  revokeShare,
  getShareAccessLog,
  type ShareListItem,
  type ShareAccessLogEntry,
} from '../shared/backtestApi'
import { toast } from 'sonner'
import type { BacktestResult } from '../shared/types'
import { useConfirm } from '@/hooks/useConfirm'
import { hasRegisteredCharts, subscribeChartRegistry } from '@/lib/chartExportRegistry'
import { saveBlobPreferDialog } from '@/lib/export'
import { writeClipboardText } from '@/lib/clipboard'
import { getIsTauri } from '@/lib/tauri'
import { resolvePublicShareHref } from '../shared/publicShareUrl'

export interface ExportDialogProps {
  open: boolean
  onClose: () => void
  result: BacktestResult | null
  onExport?: (fmt: string) => void
}

const FORMATS = [
  {
    key: 'pdf',
    label: 'PDF 报告',
    description: '导出为 .pdf 格式的正式回测报告',
    icon: FileTextIcon,
  },
  {
    key: 'xlsx',
    label: 'Excel 工作簿',
    description: '导出为 .xlsx 格式，包含多个工作表',
    icon: FileSpreadsheet,
  },
  {
    key: 'csv',
    label: 'CSV',
    description: '导出为 .csv 逗号分隔值文件',
    icon: FileText,
  },
  {
    key: 'json',
    label: 'JSON',
    description: '导出为 .json 原始数据文件',
    icon: FileJson,
  },
  {
    key: 'zip',
    label: 'ZIP 压缩包',
    description: '导出为 .zip 压缩包，包含 trades/equity/metrics/params',
    icon: FileArchive,
  },
  {
    key: 'parquet',
    label: 'Parquet',
    description: '导出为 .parquet 列式存储格式',
    icon: Database,
  },
  {
    key: 'html',
    label: 'HTML 报告',
    description: '导出为可独立打开的 HTML 报告',
    icon: LayoutTemplate,
  },
]

// F-P2-1 / F-P3-3: 仅 PNG；图表为 CanvasRenderer，禁用伪 SVG；标明主图（权益曲线）
const CHART_FORMATS = [
  {
    key: 'png',
    label: 'PNG 图片（主图）',
    description: '导出权益回撤主图为高分辨率 PNG（各副图可在图表右上角单独导出）',
  },
]

// 2026-07-22: 分享有效期选项 — POST /api/backtest/share/{job_id} 可选 body
// { expires_in_hours: 1..720 (缺省 24), password: 4..64 (可选) }.
const SHARE_EXPIRY_OPTIONS = [
  { hours: 24, label: '24 小时' },
  { hours: 168, label: '7 天' },
  { hours: 720, label: '30 天' },
] as const

/** Q-P1-2: 可外发分享链接；桌面未配置公网 origin 时返回 null */
function publicShareUrl(token: string): { href: string | null; warning?: string } {
  const env = (import.meta.env as Record<string, string | undefined>).VITE_PUBLIC_SHARE_ORIGIN
  return resolvePublicShareHref({
    token,
    locationOrigin: window.location.origin,
    locationPathname: window.location.pathname,
    envOrigin: env,
    isTauri: getIsTauri(),
  })
}

export function ExportDialog({ open, onClose, onExport, result }: ExportDialogProps) {
  const [shareLoading, setShareLoading] = useState(false)
  const [shareUrl, setShareUrl] = useState<string | null>(null)
  /** Q-P1-2: 分享已创建但无可外发 URL 时的诚实提示 */
  const [shareUnavailableReason, setShareUnavailableReason] = useState<string | null>(null)
  const [copied, setCopied] = useState(false)
  const [reportLoading, setReportLoading] = useState(false)
  const [shareExpiryHours, setShareExpiryHours] = useState<number>(24)
  const [sharePassword, setSharePassword] = useState('')
  // 生成成功后按响应字段展示实际生效信息 (有效期 X 小时 · 有/无密码保护)
  const [shareMeta, setShareMeta] = useState<{ expires_in_hours: number; password_protected: boolean } | null>(null)
  // P2-5: 已分享列表 / 访问日志 / 撤销
  const [shares, setShares] = useState<ShareListItem[]>([])
  const [sharesLoading, setSharesLoading] = useState(false)
  const [accessLogToken, setAccessLogToken] = useState<string | null>(null)
  const [accessLog, setAccessLog] = useState<ShareAccessLogEntry[]>([])
  const [accessLogLoading, setAccessLogLoading] = useState(false)
  const [revokingToken, setRevokingToken] = useState<string | null>(null)
  // R-P2-6: 无已挂载主图时禁用 PNG/SVG
  const [chartsReady, setChartsReady] = useState(() => hasRegisteredCharts())
  // R-P2-7: 撤销分享改用项目标准 useConfirm
  const { confirm, ConfirmDialog: RevokeConfirmDialog } = useConfirm()

  const jobId = result?.job_id

  useEffect(() => {
    if (!open) return
    setChartsReady(hasRegisteredCharts())
    return subscribeChartRegistry(() => setChartsReady(hasRegisteredCharts()))
  }, [open])

  const reloadShares = useCallback(async () => {
    if (!jobId) return
    setSharesLoading(true)
    try {
      const { ok, data } = await listShares(jobId)
      if (ok && data) setShares(data.shares ?? [])
    } catch {
      // 列表失败不阻断导出主流程
    } finally {
      setSharesLoading(false)
    }
  }, [jobId])

  useEffect(() => {
    if (!open || !jobId) return
    void reloadShares()
  }, [open, jobId, reloadShares])

  function handleExport(fmt: string) {
    onExport?.(fmt)
  }

  const handleDownloadReport = useCallback(async () => {
    if (!jobId) return
    setReportLoading(true)
    try {
      const { ok, data, status } = await getReport(jobId)
      if (!ok || data == null) {
        const hint =
          status === 404
            ? '报告不存在或尚未落库'
            : status === 403
              ? '无权访问该报告'
              : `服务端返回 ${status || '错误'}`
        toast.error(`下载报告失败: ${hint}`)
        return
      }
      // S-P1-1 / N3: Tauri 另存为；取消返回 false，不 toast 成功
      const blob = new Blob([JSON.stringify(data, null, 2)], { type: 'application/json' })
      const saved = await saveBlobPreferDialog(blob, `backtest_report_${jobId}.json`)
      if (saved) toast.success('报告下载成功')
    } catch (e) {
      toast.error(`下载报告失败: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      setReportLoading(false)
    }
  }, [jobId])

  const handleShare = useCallback(async () => {
    if (!jobId) return
    const password = sharePassword.trim()
    if (password && (password.length < 4 || password.length > 64)) {
      toast.error('分享密码长度须为 4-64 位')
      return
    }
    setShareLoading(true)
    setShareUrl(null)
    setShareUnavailableReason(null)
    setShareMeta(null)
    setCopied(false)
    try {
      const { ok, status, data } = await shareResult(jobId, {
        expires_in_hours: shareExpiryHours,
        ...(password ? { password } : {}),
      })
      if (ok && data) {
        const resolved = publicShareUrl(data.token)
        if (resolved.href) {
          setShareUrl(resolved.href)
          setShareUnavailableReason(null)
        } else {
          setShareUrl(null)
          setShareUnavailableReason(
            resolved.warning ?? '无法生成可外发分享链接',
          )
          toast.error(resolved.warning ?? '无法生成可外发分享链接')
        }
        setShareMeta({
          expires_in_hours: data.expires_in_hours,
          password_protected: data.password_protected,
        })
        void reloadShares()
      } else {
        // I1-106: 透出后端 detail（如「仅完成的回测可分享」），旧实现一律笼统失败
        // I1-371 (2026-08-17 盲核): 403 时 fetchWithAuth 不解析错误体（data:null），
        // detail 分支拿不到任何信息 —— 按状态码给「需要管理员权限」专用文案
        if (status === 403) {
          toast.error('生成分享链接失败：需要管理员权限')
          return
        }
        const detail = typeof data === 'object' && data !== null && 'detail' in data
          ? String((data as { detail: unknown }).detail)
          : ''
        toast.error(detail ? `生成分享链接失败: ${detail}` : '生成分享链接失败')
      }
    } catch (e) {
      toast.error(e instanceof Error && e.message ? `生成分享链接失败: ${e.message}` : '生成分享链接失败')
    }
    finally { setShareLoading(false) }
  }, [jobId, shareExpiryHours, sharePassword, reloadShares])

  const handleCopy = useCallback(async () => {
    if (!shareUrl) return
    const ok = await writeClipboardText(shareUrl)
    if (ok) {
      setCopied(true)
      // D-013: 分享链接含访问令牌，提示剪贴板残留风险（Win+V 历史/云剪贴板）
      toast.info('已复制分享链接：剪贴板中保留访问令牌，请勿在不信任设备粘贴')
      setTimeout(() => setCopied(false), 2000)
    }
  }, [shareUrl])

  const handleRevoke = useCallback(async (token: string) => {
    setRevokingToken(token)
    try {
      const { ok } = await revokeShare(token)
      if (ok) {
        toast.success('已撤销分享')
        if (shareUrl?.includes(encodeURIComponent(token)) || shareUrl?.includes(token)) {
          setShareUrl(null)
          setShareMeta(null)
        }
        if (accessLogToken === token) {
          setAccessLogToken(null)
          setAccessLog([])
        }
        void reloadShares()
      } else {
        toast.error('撤销失败')
      }
    } catch {
      toast.error('撤销失败')
    } finally {
      setRevokingToken(null)
    }
  }, [shareUrl, accessLogToken, reloadShares])

  const handleViewAccessLog = useCallback(async (token: string) => {
    setAccessLogToken(token)
    setAccessLogLoading(true)
    try {
      const { ok, data } = await getShareAccessLog(token)
      if (ok && data) {
        setAccessLog(data.access_log ?? [])
      } else {
        toast.error('加载访问记录失败')
        setAccessLog([])
      }
    } catch {
      toast.error('加载访问记录失败')
      setAccessLog([])
    } finally {
      setAccessLogLoading(false)
    }
  }, [])

  return (
    <>
    <Dialog open={open} onClose={onClose} title="导出回测报告">
      <div className="space-y-4">
        <p className="text-xs text-muted-foreground">选择导出格式：</p>
        {FORMATS.map((fmt) => (
          <button
            key={fmt.key}
            onClick={() => handleExport(fmt.key)}
            className="flex w-full items-center gap-3 rounded-md border p-3 text-left transition-colors hover:bg-accent"
          >
            <fmt.icon className="h-5 w-5 shrink-0 text-muted-foreground" />
            <div className="flex-1">
              <p className="text-sm font-medium">{fmt.label}</p>
              <p className="text-[var(--bt-font-sm)] text-muted-foreground">{fmt.description}</p>
            </div>
          </button>
        ))}

        <button
          onClick={handleDownloadReport}
          disabled={reportLoading}
          className="flex w-full items-center gap-3 rounded-md border p-3 text-left transition-colors hover:bg-accent disabled:opacity-50"
        >
          {reportLoading ? (
            <Loader2 className="h-5 w-5 shrink-0 animate-spin text-muted-foreground" />
          ) : (
            <FileArchive className="h-5 w-5 shrink-0 text-muted-foreground" />
          )}
          <div className="flex-1">
            <p className="text-sm font-medium">下载完整报告</p>
            <p className="text-[var(--bt-font-sm)] text-muted-foreground">包含 equity_curve、trades、metrics 等完整数据</p>
          </div>
        </button>

        {/* P2-1 (2026-07-23): 图表 PNG/SVG 真实导出 — 经 chartExportRegistry 主图 */}
        <div className="space-y-2">
          <div className="flex items-center gap-2 text-xs font-semibold text-muted-foreground">
            <Palette className="h-3 w-3" />
            单图表导出
          </div>
          <div className="grid grid-cols-2 gap-2">
            {CHART_FORMATS.map((fmt) => (
              <button
                key={fmt.key}
                type="button"
                disabled={!chartsReady}
                onClick={() => handleExport(fmt.key)}
                title={chartsReady ? `导出为 ${fmt.label}` : '当前无可导出图表（请先打开结果概览）'}
                data-testid={`chart-export-${fmt.key}`}
                className="flex items-center gap-2 rounded-md border p-2 text-left transition-colors hover:bg-accent disabled:cursor-not-allowed disabled:opacity-50"
              >
                <LayoutTemplate className="h-4 w-4 shrink-0 text-muted-foreground" />
                <div className="flex-1">
                  <p className="text-sm font-medium">{fmt.label}</p>
                  <p className="text-[var(--bt-font-xs)] text-muted-foreground">{fmt.description}</p>
                </div>
              </button>
            ))}
          </div>
        </div>

        <hr className="border-border" />

        {/* 分享功能 */}
        <div className="space-y-4">
          {!shareUrl && !shareUnavailableReason ? (
            <>
              <p className="text-[var(--bt-font-sm)] text-muted-foreground">
                {`分享链接有效期 ${SHARE_EXPIRY_OPTIONS.find((o) => o.hours === shareExpiryHours)?.label ?? `${shareExpiryHours} 小时`}，任何持有链接的人可查看${sharePassword.trim() ? '，访问需输入密码' : ''}`}
              </p>

              <div className="flex items-center gap-2">
                <label
                  htmlFor="share-expiry"
                  className="shrink-0 text-[var(--bt-font-sm)] text-muted-foreground"
                >
                  有效期
                </label>
                <select
                  id="share-expiry"
                  value={shareExpiryHours}
                  onChange={(e) => setShareExpiryHours(Number(e.target.value))}
                  className="h-7 flex-1 rounded border border-input bg-background px-2 text-[var(--bt-font-sm)]"
                >
                  {SHARE_EXPIRY_OPTIONS.map((o) => (
                    <option key={o.hours} value={o.hours}>
                      {o.label}
                    </option>
                  ))}
                </select>
              </div>

              <div className="flex items-center gap-2">
                <label
                  htmlFor="share-password"
                  className="shrink-0 text-[var(--bt-font-sm)] text-muted-foreground"
                >
                  密码保护
                </label>
                <input
                  id="share-password"
                  type="password"
                  value={sharePassword}
                  onChange={(e) => setSharePassword(e.target.value)}
                  placeholder="留空则不设密码 (4-64 位)"
                  minLength={4}
                  maxLength={64}
                  className="h-7 flex-1 rounded border border-input bg-background px-2 text-[var(--bt-font-sm)] focus:outline-none"
                />
              </div>

              <button
                onClick={handleShare}
                disabled={shareLoading}
                className="flex w-full items-center gap-3 rounded-md border p-3 text-left transition-colors hover:bg-accent disabled:opacity-50"
              >
                {shareLoading ? (
                  <Loader2 className="h-5 w-5 shrink-0 animate-spin text-muted-foreground" />
                ) : (
                  <Share2 className="h-5 w-5 shrink-0 text-muted-foreground" />
                )}
                <div className="flex-1">
                  <p className="text-sm font-medium">生成分享链接</p>
                  <p className="text-[var(--bt-font-sm)] text-muted-foreground">生成一个公开只读的分享链接</p>
                </div>
              </button>
            </>
          ) : shareUnavailableReason ? (
            <div
              className="space-y-2 rounded-md border border-destructive/40 bg-destructive/5 p-3"
              data-testid="share-unavailable"
            >
              <p className="text-[var(--bt-font-sm)] font-medium text-destructive">无法生成可外发链接</p>
              <p className="text-[var(--bt-font-sm)] text-muted-foreground">{shareUnavailableReason}</p>
              <p className="text-[var(--bt-font-xs)] text-muted-foreground">
                请在环境变量中配置 VITE_PUBLIC_SHARE_ORIGIN（Monitor 公网/内网可访问根地址）后重试。
              </p>
              <button
                type="button"
                className="text-[var(--bt-font-sm)] text-primary underline"
                onClick={() => {
                  setShareUnavailableReason(null)
                  setShareMeta(null)
                }}
              >
                返回
              </button>
            </div>
          ) : (
            <div className="space-y-3 rounded-md border bg-muted/20 p-3">
              <p className="text-[var(--bt-font-sm)] font-medium text-muted-foreground">分享链接</p>
              <div className="flex items-center gap-2">
                <input
                  readOnly
                  value={shareUrl ?? ''}
                  className="flex-1 rounded border bg-background px-2 py-1 text-[var(--bt-font-sm)] font-mono focus:outline-none"
                />
                <button
                  onClick={handleCopy}
                  className="inline-flex h-7 items-center gap-1 rounded-md border px-2 text-[var(--bt-font-sm)] transition-colors hover:bg-accent"
                >
                  {copied ? (
                    <>
                      <Check className="h-3 w-3 text-green-500" />
                      已复制
                    </>
                  ) : (
                    <>
                      <Copy className="h-3 w-3" />
                      复制
                    </>
                  )}
                </button>
              </div>

              {shareMeta && (
                <p className="text-[var(--bt-font-sm)] text-muted-foreground">
                  有效期 {shareMeta.expires_in_hours} 小时 · {shareMeta.password_protected ? '有密码保护' : '无密码保护'}
                </p>
              )}
            </div>
          )}

          {/* P2-5: 已分享列表 — 撤销 / 访问记录 (后端真实端点) */}
          <div className="space-y-2" data-testid="share-manage-panel">
            <div className="flex items-center justify-between">
              <p className="text-xs font-semibold text-muted-foreground">已分享链接</p>
              {sharesLoading && <Loader2 className="h-3 w-3 animate-spin text-muted-foreground" />}
            </div>
            {shares.length === 0 && !sharesLoading && (
              <p className="text-[var(--bt-font-sm)] text-muted-foreground">暂无有效分享</p>
            )}
            {shares.map((s) => (
              <div
                key={s.token}
                className="flex flex-wrap items-center gap-2 rounded-md border px-2 py-1.5"
                data-testid={`share-row-${s.token}`}
              >
                <code className="max-w-[8rem] truncate text-[var(--bt-font-xs)] font-mono" title={s.token}>
                  {s.token.slice(0, 10)}…
                </code>
                <span className="text-[var(--bt-font-xs)] text-muted-foreground">
                  访问 {s.access_count} 次
                  {s.password_protected ? ' · 有密码' : ''}
                </span>
                <button
                  type="button"
                  title="查看访问记录"
                  data-testid={`share-access-log-${s.token}`}
                  onClick={() => { void handleViewAccessLog(s.token) }}
                  className="inline-flex h-6 items-center gap-1 rounded border px-1.5 text-[var(--bt-font-xs)] hover:bg-accent"
                >
                  <ScrollText className="h-3 w-3" />
                  访问记录
                </button>
                <button
                  type="button"
                  title="撤销分享"
                  data-testid={`share-revoke-${s.token}`}
                  disabled={revokingToken === s.token}
                  onClick={() => {
                    void (async () => {
                      const ok = await confirm({
                        title: '撤销分享',
                        message: '确定撤销该分享链接？撤销后访问立即失效。',
                        confirmLabel: '撤销',
                        variant: 'destructive',
                      })
                      if (!ok) return
                      void handleRevoke(s.token)
                    })()
                  }}
                  className="inline-flex h-6 items-center gap-1 rounded border border-destructive/40 px-1.5 text-[var(--bt-font-xs)] text-destructive hover:bg-destructive/10 disabled:opacity-50"
                >
                  {revokingToken === s.token ? (
                    <Loader2 className="h-3 w-3 animate-spin" />
                  ) : (
                    <Trash2 className="h-3 w-3" />
                  )}
                  撤销
                </button>
              </div>
            ))}

            {accessLogToken && (
              <div className="rounded-md border bg-muted/10 p-2" data-testid="share-access-log-panel">
                <p className="mb-1 text-[var(--bt-font-xs)] font-medium text-muted-foreground">
                  访问记录 · {accessLogToken.slice(0, 10)}…
                </p>
                {accessLogLoading ? (
                  <Loader2 className="h-4 w-4 animate-spin text-muted-foreground" />
                ) : accessLog.length === 0 ? (
                  <p className="text-[var(--bt-font-xs)] text-muted-foreground">尚无访问</p>
                ) : (
                  <ul className="max-h-32 space-y-1 overflow-y-auto text-[var(--bt-font-xs)]">
                    {accessLog.map((e, i) => (
                      <li key={`${e.ts}-${i}`}>
                        {new Date(e.ts * 1000).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })} · {e.ok ? '成功' : '失败'} · {e.detail}
                        {e.ip ? ` · ${e.ip}` : ''}
                      </li>
                    ))}
                  </ul>
                )}
              </div>
            )}
          </div>
        </div>
      </div>
    </Dialog>
    <RevokeConfirmDialog />
    </>
  )
}
