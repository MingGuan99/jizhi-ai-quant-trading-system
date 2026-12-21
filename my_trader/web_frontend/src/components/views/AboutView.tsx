/**
 * 关于面板（R10-D-7 + R10-B-2 + R10-B-5，第十轮复核批次 4）
 *
 * 三类此前完全缺失的客户能力集中在这里：
 * 1. **报障三件套**：产品名 / 版本 / 构建提交 / 支持联系方式 —— 客户报障时能直接报出版本
 *    （后端 `/api/about` 的版本来自 pyproject 单一权威，与五副本相等钉同源）。
 * 2. **数据盘水位**：state_db / 日志 / EOD 产物 / **QMT 行情缓存盘** 的剩余空间，
 *    低于阈值标黄（与后端 `resource_guard_loop` 同一套阈值与判定）。
 * 3. **换机迁移导出**：一键下载 `/api/data/export` 数据包（state_db 快照 + manifest，
 *    凭证明文不入包）。
 */
import { useCallback, useEffect, useState } from 'react'
import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { cstDateKey, fmtTimeCST } from '@/lib/format'

interface DataDirUsage {
  label: string
  path: string
  free_gb: number | null
  pct_free: number | null
  low: boolean
}

interface LicenseStatus {
  licensed: boolean
  file_present: boolean
  edition: string | null
  customer_id: string | null
  expires_at: string | null
  expired: boolean | null
  /**
   * 距到期剩余自然日（R11-C-2）。签名不可信（未配置校验密钥 / 签名失败）时为
   * null —— 那时给天数只是假精度，前端据此不出到期提醒条。
   */
  days_left: number | null
  reason: string
  path: string
}

interface AboutInfo {
  license?: LicenseStatus
  product_name: string
  version: string
  version_source: string
  build_commit: string
  build_time: string
  python: string
  platform: string
  support_contact: string
  state_root: string
  log_dir: string
  data_dirs: DataDirUsage[]
}

function fmtGb(v: number | null): string {
  return v === null ? '未知' : `${v.toFixed(2)} GB`
}

function fmtPct(v: number | null): string {
  return v === null ? '未知' : `${v.toFixed(1)}%`
}

export default function AboutView() {
  const [info, setInfo] = useState<AboutInfo | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [exporting, setExporting] = useState(false)
  const [exportMsg, setExportMsg] = useState<string | null>(null)
  const [licenseInput, setLicenseInput] = useState('')
  const [licenseMsg, setLicenseMsg] = useState<string | null>(null)
  const [licenseBusy, setLicenseBusy] = useState(false)

  const load = useCallback(async () => {
    try {
      const res = await fetch(apiUrl('/api/about'), { headers: await authHeaders() })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        setError(`加载失败（HTTP ${res.status}）`)
        return
      }
      setInfo((await res.json()) as AboutInfo)
      setError(null)
    } catch (e) {
      setError(e instanceof Error ? e.message : '加载失败')
    }
  }, [])

  useEffect(() => {
    // 页面进入时主动拉取一次服务端信息；请求完成后再更新状态。
    // eslint-disable-next-line react-hooks/set-state-in-effect
    void load()
  }, [load])

  const onExport = useCallback(async () => {
    setExporting(true)
    setExportMsg(null)
    try {
      const res = await fetch(apiUrl('/api/data/export'), { headers: await authHeaders() })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        setExportMsg(`导出失败（HTTP ${res.status}）`)
        return
      }
      const blob = await res.blob()
      const now = Date.now()
      const stamp = `${cstDateKey(now).replace(/-/g, '')}${fmtTimeCST(now).replace(/:/g, '')}`
      const url = URL.createObjectURL(blob)
      const a = document.createElement('a')
      a.href = url
      a.download = `hx-terminal-export-${stamp}.zip`
      document.body.appendChild(a)
      a.click()
      a.remove()
      URL.revokeObjectURL(url)
      setExportMsg('导出完成：数据包已下载（换机时用其中的 hx_state.db 覆盖目标机）')
    } catch (e) {
      setExportMsg(e instanceof Error ? `导出失败：${e.message}` : '导出失败')
    } finally {
      setExporting(false)
    }
  }, [])

  const onActivateLicense = useCallback(async () => {
    const token = licenseInput.trim()
    if (!token) {
      setLicenseMsg('请粘贴授权码')
      return
    }
    setLicenseBusy(true)
    setLicenseMsg(null)
    try {
      const res = await fetch(apiUrl('/api/license'), {
        method: 'POST',
        headers: await authHeaders(true),
        body: JSON.stringify({ license: token }),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        const detail = res.status === 503 ? '本机未配置校验密钥，请联系支持' : '授权码无效或已过期'
        setLicenseMsg(`录入失败：${detail}（HTTP ${res.status}）`)
        return
      }
      setLicenseInput('')
      setLicenseMsg('授权码已录入；引擎下次启动即按授权约束运行')
      await load()
    } catch (e) {
      setLicenseMsg(e instanceof Error ? `录入失败：${e.message}` : '录入失败')
    } finally {
      setLicenseBusy(false)
    }
  }, [licenseInput, load])

  const licenseText = (() => {
    const lic = info?.license
    if (!lic) return '未知'
    if (lic.licensed) {
      const left =
        typeof lic.days_left === 'number' ? `（剩余 ${lic.days_left} 天）` : ''
      return `已授权 · ${lic.edition || '未知版本'} · 客户 ${lic.customer_id || '—'} · 到期 ${lic.expires_at || '—'}${left}`
    }
    if (lic.reason === 'verify_key_missing') return '无法校验（本机未配置校验密钥）'
    if (lic.reason === 'expired') return '授权已过期'
    if (lic.reason === 'invalid_signature') return '授权文件校验失败'
    return '未授权（当前为未授权运行，功能不受授权约束）'
  })()

  // R11-C-2：到期前提醒（≤30 天黄条 / ≤7 天红条）。
  // 只认「签名可信且未过期」的 days_left（后端在签名不可信时回 null）——
  // 天数不可信的提醒会把客户往错方向指。已过期（负数）也不在此处重复报：
  // 那时 fail-closed 已经拦住引擎，页面上的「授权已过期」才是主告警。
  const expiryWarn = (() => {
    const days = info?.license?.days_left
    if (typeof days !== 'number' || days < 0 || days > 30) return null
    return { days, critical: days <= 7 }
  })()

  const rows: Array<[string, string]> = info
    ? [
        ['产品', info.product_name],
        ['版本', `${info.version}（来源 ${info.version_source}）`],
        ['构建提交', info.build_commit],
        ['构建时间', info.build_time],
        ['运行环境', `Python ${info.python} · ${info.platform}`],
        ['支持联系方式', info.support_contact],
        ['状态目录', info.state_root],
        ['日志目录', info.log_dir],
      ]
    : []

  return (
    <div className="h-full overflow-auto p-4 space-y-4" data-testid="about-view">
      <div className="flex items-center justify-between">
        <h2 className="text-lg font-semibold">关于 / 数据管理</h2>
        <button
          type="button"
          className="rounded border px-3 py-1 text-sm hover:bg-neutral-100 dark:hover:bg-neutral-800"
          onClick={() => void load()}
        >
          刷新
        </button>
      </div>

      {error && (
        <div className="rounded border border-red-400 bg-red-50 p-2 text-sm text-red-700 dark:bg-red-950 dark:text-red-200">
          {error}
        </div>
      )}

      {expiryWarn && (
        <div
          data-testid="license-expiry-banner"
          className={
            expiryWarn.critical
              ? 'rounded border border-red-500 bg-red-50 p-2 text-sm text-red-700 dark:bg-red-950 dark:text-red-200'
              : 'rounded border border-amber-400 bg-amber-50 p-2 text-sm text-amber-800 dark:bg-amber-950 dark:text-amber-200'
          }
        >
          授权即将到期：剩余 {expiryWarn.days} 天（{info?.license?.expires_at || '到期时间未知'}）。
          到期后引擎将拒绝启动、终端无法交易，请尽快在下方录入续期后的授权码或联系支持续费。
        </div>
      )}

      <section className="rounded border p-3">
        <h3 className="mb-2 text-sm font-semibold">产品与支持信息</h3>
        <table className="w-full text-sm">
          <tbody>
            {rows.map(([k, v]) => (
              <tr key={k} className="border-b last:border-0">
                <td className="w-32 py-1 text-neutral-500">{k}</td>
                <td className="py-1 font-mono break-all">{v || '未配置'}</td>
              </tr>
            ))}
            {!info && !error && (
              <tr>
                <td className="py-1 text-neutral-500" colSpan={2}>
                  加载中…
                </td>
              </tr>
            )}
          </tbody>
        </table>
        <p className="mt-2 text-xs text-neutral-500">
          报障时请提供「版本 + 构建提交」，可显著缩短定位时间。
        </p>
      </section>

      <section className="rounded border p-3" data-testid="license-section">
        <h3 className="mb-2 text-sm font-semibold">授权</h3>
        <p className="text-sm" data-testid="license-status">
          {licenseText}
        </p>
        <div className="mt-2 flex gap-2">
          <input
            className="h-8 flex-1 rounded border px-2 text-xs font-mono"
            placeholder="粘贴授权码"
            value={licenseInput}
            onChange={(e) => setLicenseInput(e.target.value)}
            data-testid="license-input"
          />
          <button
            type="button"
            className="rounded bg-blue-600 px-3 py-1 text-sm text-white disabled:opacity-50"
            onClick={() => void onActivateLicense()}
            disabled={licenseBusy}
            data-testid="license-submit"
          >
            {licenseBusy ? '校验中…' : '录入授权码'}
          </button>
        </div>
        {licenseMsg && <p className="mt-2 text-xs text-neutral-600 dark:text-neutral-300">{licenseMsg}</p>}
        <p className="mt-2 text-xs text-neutral-500">
          授权码由厂商签发；录入后引擎按授权的版本/账户数/通道约束运行（dry-run 不受影响）。
        </p>
      </section>

      <section className="rounded border p-3">
        <h3 className="mb-2 text-sm font-semibold">数据目录与磁盘水位</h3>
        <table className="w-full text-sm">
          <thead>
            <tr className="text-left text-neutral-500">
              <th className="py-1">用途</th>
              <th className="py-1">路径</th>
              <th className="py-1">剩余</th>
              <th className="py-1">可用比例</th>
            </tr>
          </thead>
          <tbody>
            {(info?.data_dirs ?? []).map((d) => (
              <tr key={d.label} className="border-b last:border-0">
                <td className="py-1">
                  {d.label}
                  {d.low && (
                    <span
                      className="ml-2 rounded bg-amber-100 px-1 text-xs text-amber-800 dark:bg-amber-900 dark:text-amber-100"
                      data-testid="low-badge"
                    >
                      偏低
                    </span>
                  )}
                </td>
                <td className="py-1 font-mono break-all">{d.path}</td>
                <td className="py-1">{fmtGb(d.free_gb)}</td>
                <td className="py-1">{fmtPct(d.pct_free)}</td>
              </tr>
            ))}
            {info && info.data_dirs.length === 0 && (
              <tr>
                <td className="py-1 text-neutral-500" colSpan={4}>
                  未采集到数据盘信息
                </td>
              </tr>
            )}
          </tbody>
        </table>
        <p className="mt-2 text-xs text-neutral-500">
          磁盘写满会影响落库与下单（可能被误判为本地抖动并触发柜台熔断），请及时清理。
        </p>
      </section>

      <section className="rounded border p-3">
        <h3 className="mb-2 text-sm font-semibold">数据导出（换机迁移）</h3>
        <button
          type="button"
          className="rounded bg-blue-600 px-3 py-1 text-sm text-white disabled:opacity-50"
          onClick={() => void onExport()}
          disabled={exporting}
          data-testid="export-button"
        >
          {exporting ? '导出中…' : '导出数据包'}
        </button>
        {exportMsg && <p className="mt-2 text-xs text-neutral-600 dark:text-neutral-300">{exportMsg}</p>}
        <p className="mt-2 text-xs text-neutral-500">
          数据包含业务数据快照与清单（逐文件校验和）；**凭证明文不入包**，换机后由新机器重新生成。
        </p>
      </section>
    </div>
  )
}
