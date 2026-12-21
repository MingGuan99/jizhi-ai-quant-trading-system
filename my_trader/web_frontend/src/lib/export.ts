/**
 * Excel 导出 (exceljs) — CSV 已废弃，统一走 .xlsx。
 *
 * 公式注入防护：以 = + - @ \t \r 开头（含前导空白绕过形态）的字符串前缀加 ' 让 Excel 当文本。
 * 接口语义：exportToXLSX 返回 Promise（调用方应 catch 处理写文件失败）；
 * exportToCSV / exportToJSON 为触发下载（内部可走 Tauri 另存为）。
 */
import { getIsTauri } from './tauri'

function _injectionSafe(v: unknown): string | number | boolean | null {
  if (v == null) return null
  if (typeof v === 'number' || typeof v === 'boolean') return v
  if (v instanceof Date) return v.toISOString()
  let s = typeof v === 'string' ? v : (typeof v === 'object' ? JSON.stringify(v) : String(v))
  // 安全审计 (2026-07-18): 前导空白可绕过首字符检测 (Excel 会忽略前导空格解析公式),
  // 检测放宽为"任意前导空白后出现危险首字符"即加前缀.
  if (/^\s*[=+\-@\t\r]/.test(s)) s = "'" + s
  return s
}

interface SheetSpec {
  name: string
  rows: Record<string, unknown>[]
}

/** 浏览器下载（及 Tauri 异常降级）。导出供单测断言。 */
export function triggerDownload(blob: Blob, filename: string): void {
  const url = URL.createObjectURL(blob)
  const a = document.createElement('a')
  a.href = url
  a.download = filename
  document.body.appendChild(a)
  a.click()
  document.body.removeChild(a)
  setTimeout(() => URL.revokeObjectURL(url), 5000)
}

/** 服务端给出的文件名必须是**纯文件名**；带路径分隔符 / `..` 一律拒收。 */
function _safeFileName(name: string): string | null {
  const n = name.trim()
  if (!n) return null
  if (/[\\/]/.test(n) || n.includes('..')) return null
  return n
}

/**
 * R11-B-3 (2026-09-23): 从 `Content-Disposition` 解析服务端文件名。
 *
 * `FileResponse(..., filename=...)` 产出的形态有两种：ASCII 走
 * `attachment; filename="x.csv"`；非 ASCII（如「对账单」）由 Starlette 走 RFC 5987
 * `filename*=utf-8''%E5%AF%B9...`。两者都要认，否则中文名会退化成默认名。
 *
 * 返回值**只是文件名** —— 解析结果含路径分隔符或 `..` 时返回 `null`，由调用方
 * 回退到本地默认名：该串会直接进 `a.download`，带 `../` 即逃逸用户保存目录。
 */
export function filenameFromContentDisposition(
  header: string | null | undefined,
): string | null {
  if (!header) return null
  // RFC 5987 优先（`filename*=utf-8''...`）—— Starlette 在含非 ASCII 时同时给出两者，
  // 此时 `filename*` 是权威形态。
  const star = /filename\*\s*=\s*([^;]+)/i.exec(header)
  if (star) {
    const raw = star[1].trim().replace(/^["']|["']$/g, '')
    const m = /^[\w-]+''(.*)$/s.exec(raw)
    const encoded = m ? m[1] : raw
    try {
      return _safeFileName(decodeURIComponent(encoded))
    } catch {
      // 非法百分号编码：落回 filename= 形态
    }
  }
  const plain = /filename\s*=\s*("([^"]*)"|([^;]+))/i.exec(header)
  if (plain) return _safeFileName(plain[2] ?? plain[3] ?? '')
  return null
}

function extFilter(filename: string): { name: string; extensions: string[] }[] | undefined {
  const m = /\.([a-z0-9]+)$/i.exec(filename)
  if (!m) return undefined
  const ext = m[1].toLowerCase()
  return [{ name: ext.toUpperCase(), extensions: [ext] }]
}

/**
 * R10 (2026-07-25 实测): 非交互 IPC 的超时护栏。
 *
 * 排查结论：桌面另存为链路在正常 IPC 下总能快速 settle（save 返回路径或 null、
 * writeFile 成功或失败），不存在"静默挂起"；但 writeFile 这类非交互 IPC 在
 * webview 繁忙 / IPC 通道异常时可能永不 settle —— 旧实现会让导出动作无限期
 * 无反馈。给非交互调用加 10s 护栏：超时视同失败，走 toast + 浏览器下载降级。
 * 交互式的 save() 对话框不设护栏（用户选路径耗时不可预估）。
 */
const NON_INTERACTIVE_IPC_TIMEOUT_MS = 10_000

function withTimeout<T>(p: Promise<T>, ms: number, label: string): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(new Error(`${label} 超时（>${ms / 1000}s 无响应）`))
    }, ms)
    p.then(
      (v) => {
        clearTimeout(timer)
        resolve(v)
      },
      (e) => {
        clearTimeout(timer)
        reject(e)
      },
    )
  })
}

/**
 * P1-2 / N3 (2026-07-23): Blob 落盘统一入口。
 *
 * - Tauri：dialog.save 选路径 → plugin-fs writeFile；用户取消则 toast.info 提示并返回 false（不下载、不伪造成功）
 * - dialog/fs 异常或 IPC 超时：toast.error + 降级 triggerDownload，返回 false（不伪造成功）
 * - 浏览器：triggerDownload，返回 true
 *
 * @returns 是否已落盘/触发下载（取消为 false）
 */
export async function saveBlobPreferDialog(blob: Blob, filename: string): Promise<boolean> {
  if (getIsTauri()) {
    try {
      const { save } = await withTimeout(
        import('@tauri-apps/plugin-dialog'),
        NON_INTERACTIVE_IPC_TIMEOUT_MS,
        '加载保存对话框插件',
      )
      const { writeFile } = await withTimeout(
        import('@tauri-apps/plugin-fs'),
        NON_INTERACTIVE_IPC_TIMEOUT_MS,
        '加载文件写入插件',
      )
      // N-P2-4: 默认落在下载目录（capabilities 允许的三目录之一），减少 scope 外另存失败
      let defaultPath = filename
      try {
        const { downloadDir, join } = await import('@tauri-apps/api/path')
        defaultPath = await withTimeout(
          (async () => join(await downloadDir(), filename))(),
          NON_INTERACTIVE_IPC_TIMEOUT_MS,
          '解析下载目录',
        )
      } catch {
        // path API 不可用时退回纯文件名
      }
      const path = await save({
        defaultPath,
        title: '保存文件（请选择下载 / 文档 / 桌面 / 应用导出目录）',
        filters: extFilter(filename),
      })
      // 用户取消：不降级浏览器下载，避免违背「另存为」语义；给一条诚实的取消反馈
      // （旧行为完全静默 —— e2e 实测中无法区分「用户取消」与「通道故障」）
      if (path == null || path === '') {
        const { toast } = await import('sonner')
        toast.info('已取消保存')
        return false
      }
      const bytes = new Uint8Array(await blob.arrayBuffer())
      try {
        await withTimeout(writeFile(path, bytes), NON_INTERACTIVE_IPC_TIMEOUT_MS, '写入文件')
        return true
      } catch (writeErr) {
        // N-P2-4: scope 外路径失败时回落下载目录再写一次（仍在 capability 内）
        try {
          const { downloadDir, join } = await import('@tauri-apps/api/path')
          const fallback = await join(await downloadDir(), filename)
          await withTimeout(writeFile(fallback, bytes), NON_INTERACTIVE_IPC_TIMEOUT_MS, '写入文件')
          const { toast } = await import('sonner')
          toast.warning(`所选目录无写权限，已改存到下载目录：${fallback}`)
          return true
        } catch {
          throw writeErr
        }
      }
    } catch (err) {
      const { toast } = await import('sonner')
      // N-P2-4: 明确 scope 约束，避免「成功 toast / 无文件」误解
      toast.error('文件保存失败：请保存到「下载 / 文档 / 桌面」目录（已尝试浏览器下载）')
      if (import.meta.env.DEV) {
        console.warn('[export] Tauri 另存为失败，降级浏览器下载', err)
      }
      triggerDownload(blob, filename)
      return false
    }
  }
  triggerDownload(blob, filename)
  return true
}

async function buildAndDownload(list: SheetSpec[], filename: string): Promise<boolean> {
  // 动态审计 P2-① (2026-07-25): exceljs 改为首次导出时才加载的异步 chunk,
  // 避免导出栈被 Rollup 提升进主入口 chunk（产物指纹实证修复前 index 包含 exceljs+jszip）.
  const { default: ExcelJS } = await import('exceljs')
  const wb = new ExcelJS.Workbook()
  for (const sheet of list) {
    const ws = wb.addWorksheet(sheet.name)
    if (sheet.rows.length === 0) {
      ws.addRow(['(空)'])
      continue
    }
    const keys = Object.keys(sheet.rows[0])
    ws.addRow(keys)
    for (const r of sheet.rows) {
      ws.addRow(keys.map((k) => _injectionSafe(r[k])))
    }
    const headerRow = ws.getRow(1)
    headerRow.eachCell((cell) => {
      cell.font = { bold: true, color: { argb: 'FFFFFFFF' } }
      cell.fill = {
        type: 'pattern',
        pattern: 'solid',
        fgColor: { argb: 'FF2563EB' },
      }
      cell.alignment = { horizontal: 'center' }
    })
    keys.forEach((k, i) => {
      ws.getColumn(i + 1).width = Math.max(8, Math.min(30, k.length * 2 + 4))
    })
  }
  const buf = await wb.xlsx.writeBuffer()
  const blob = new Blob([buf], {
    type: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
  })
  return saveBlobPreferDialog(blob, filename)
}

export function exportToXLSX(
  sheets: SheetSpec[] | Record<string, unknown>[],
  filename: string,
): Promise<boolean> {
  const list: SheetSpec[] = Array.isArray(sheets) && sheets.length > 0
    && 'name' in (sheets[0] as object) && 'rows' in (sheets[0] as object)
      ? (sheets as SheetSpec[])
      : [{ name: 'Sheet1', rows: sheets as Record<string, unknown>[] }]
  const fname = filename.endsWith('.xlsx') ? filename : `${filename}.xlsx`
  // 审计修复 (2026-07-18): 返回 Promise 让调用方可 catch (旧 fire-and-forget 下
  // writeBuffer 失败 → unhandled rejection, 用户看到成功 toast 却拿不到文件).
  // N3: 返回是否落盘，取消另存为为 false。
  return buildAndDownload(list, fname)
}

/**
 * L-25-b R8 followup 修复 (2026-07-21): 把行数组转为 CSV 字符串 (不触发下载).
 *
 * 供 ZIP 打包路径使用 (jszip 需要字符串内容写入虚拟文件, 不能触发 a.click()).
 * 与 exportToCSV 共用转义逻辑, 行为一致 (含 BOM + 公式注入防护).
 */
export function toCSVString(data: Record<string, unknown>[]): string {
  if (data.length === 0) return ''
  const headers = Object.keys(data[0])
  const escapeCell = (v: unknown): string => {
    let s = v == null ? '' : (v instanceof Date ? v.toISOString() : (typeof v === 'object' ? JSON.stringify(v) : String(v)))
    if (/^\s*[=+\-@\t\r]/.test(s)) s = "'" + s
    return /[",\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s
  }
  const rows = [
    headers.join(','),
    ...data.map((row) => headers.map((h) => escapeCell(row[h])).join(',')),
  ]
  // BOM 让 Excel 正确识别 UTF-8
  return '\ufeff' + rows.join('\n')
}

/** 兼容旧调用名；内部走 saveBlobPreferDialog（Tauri 另存为 / 浏览器下载） */
export function exportToCSV(data: Record<string, unknown>[], filename: string): Promise<boolean> {
  // MED-12 修复 (2026-07-16): 此前内部调 exportToXLSX 实际产出 .xlsx 文件,
  // 与函数名/调用方期望的 CSV 不符. 改为真正生成逗号分隔 CSV 文本.
  const cleanName = filename.replace(/\.csv$/i, '')
  const fname = `${cleanName}.csv`
  if (data.length === 0) {
    return saveBlobPreferDialog(new Blob([''], { type: 'text/csv;charset=utf-8;' }), fname)
  }
  const csv = toCSVString(data)
  return saveBlobPreferDialog(new Blob([csv], { type: 'text/csv;charset=utf-8;' }), fname)
}

export function exportToJSON(data: unknown[], filename: string): Promise<boolean> {
  const json = JSON.stringify(data, null, 2)
  const blob = new Blob([json], { type: 'application/json;charset=utf-8' })
  return saveBlobPreferDialog(blob, filename)
}
