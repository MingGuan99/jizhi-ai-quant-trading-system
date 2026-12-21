/**
 * Stage 3 (2026-07-21): 提取自 BacktestPage.tsx 的导出逻辑 hook.
 *
 * 职责:
 *  - exportOpen 状态
 *  - handleExport: 打开导出对话框 (仅当 result 存在)
 *  - doExport(fmt): 按格式分发导出 (含配置快照 / 服务端二进制 / 图表 PNG·SVG)
 *
 * 提取自 BacktestPage.tsx L1004-L1066 (2026-07-21 快照), 行为逐字保留.
 * P2-1 (2026-07-23): 图表 PNG/SVG 经 chartExportRegistry 真实导出.
 * P2-5 (2026-07-23): 服务端导出改走 backtestApi.downloadExportBlob.
 * N-P3-2 / R-P3-3 (2026-07-23): 主名 doExport；已删除 doExportXLSX 别名.
 */
import { useState, useCallback } from 'react'
import { toast } from 'sonner'
import { normalizeTimestamp } from '@/lib/format'
import { exportToXLSX, exportToCSV, exportToJSON, saveBlobPreferDialog } from '@/lib/export'
import { exportPrimaryChart } from '@/lib/chartExportRegistry'
import { downloadExportBlob } from '../shared/backtestApi'
import { buildConfigSnapshot } from '../shared/exportSnapshot'
import { exportExecutionEvidence } from '../shared/backtestManifest'
import type { BacktestJob, BacktestResult } from '../shared/types'

export interface UseBacktestExportOptions {
  result: BacktestResult | null
  currentJob: BacktestJob | undefined
}

export interface UseBacktestExportReturn {
  exportOpen: boolean
  setExportOpen: React.Dispatch<React.SetStateAction<boolean>>
  handleExport: () => void
  /** 多格式导出分发（xlsx/csv/json/pdf/zip/parquet/png/svg） */
  doExport: (fmt?: string) => void
}

/**
 * 导出对话框状态 + 多格式分发.
 *
 * xlsx 多 sheet (配置/权益/成交), csv 仅成交, json 合并对象数组.
 * 配置快照由 buildConfigSnapshot(currentJob, result) 生成, 实现导出即可复现.
 */
export function useBacktestExport({ result, currentJob }: UseBacktestExportOptions): UseBacktestExportReturn {
  const [exportOpen, setExportOpen] = useState(false)

  const handleExport = useCallback(() => {
    if (!result) return
    setExportOpen(true)
  }, [result])

  const doExport = useCallback(async (fmt?: string) => {
    if (!result) return
    const format = fmt ?? 'xlsx'
    const baseName = `backtest-${result.job_id}`
    const snapshot = buildConfigSnapshot(currentJob, result)
    const evidenceColumns = { execution_evidence: JSON.stringify(exportExecutionEvidence(result)) }
    const equityRows = result.equity_curve.map((p) => ({
      ...evidenceColumns,
      time: new Date(normalizeTimestamp(p.time)).toISOString(),
      equity: p.value,
      pnl: p.pnl,
    }))
    const tradeRows = result.trades.map((t) => ({
      ...evidenceColumns,
      time: new Date(normalizeTimestamp(t.time)).toISOString(),
      symbol: t.symbol,
      side: t.side,
      price: t.price,
      quantity: t.quantity,
      // BUG-BT-F601: 补 pnl 列 —— 后端 /export/{job_id}/csv 为六列（含 pnl，
      // backtest_analysis._result_trades_csv_text），旧前端本地导出五列缺 pnl，
      // 用户拿导出文件无法做逐笔盈亏分析。开仓腿无 pnl 时导出空串占位（不丢列）
      pnl: t.pnl ?? '',
    }))

    // P2-1 / F-P2-1: 主图仅 PNG（CanvasRenderer）；SVG 诚实拒绝
    if (format === 'chart-svg' || format === 'svg') {
      toast.error('SVG 导出未启用：当前图表为 Canvas 渲染，请使用 PNG')
      return
    }
    const chartFormat = format === 'chart-png' || format === 'png' ? 'png' : null
    if (chartFormat) {
      const exported = exportPrimaryChart(chartFormat, 'equity-drawdown')
      if (!exported) {
        toast.error('当前无可用图表，请先打开结果页中的权益曲线等图表后再导出')
        return
      }
      try {
        const saved = await saveBlobPreferDialog(exported.blob, exported.fileName)
        if (saved) {
          setExportOpen(false)
          toast.success(`已导出 ${chartFormat.toUpperCase()}`)
        }
      } catch (e) {
        console.error('[useBacktestExport] 图表导出失败:', e)
        toast.error(`图表导出失败: ${e instanceof Error ? e.message : String(e)}`)
      }
      return
    }

    if (format === 'json') {
      const saved = await exportToJSON(
        [{ ...exportExecutionEvidence(result), result_original: result, job_id: result.job_id, config_snapshot: snapshot, equity: equityRows, trades: tradeRows }],
        `${baseName}.json`,
      )
      if (saved) {
        setExportOpen(false)
        toast.success('已导出 JSON')
      }
    } else if (format === 'csv') {
      // G-08 修复 (2026-07-21): CSV 单表格式无法多 sheet, 旧实现只导出成交会丢权益数据.
      // 改为同时产出权益 CSV 和成交 CSV 两个文件 (与 xlsx 多 sheet 数据对齐).
      const savedEquity = await exportToCSV(equityRows, `${baseName}-equity.csv`)
      if (!savedEquity) return
      const savedTrades = await exportToCSV(tradeRows, `${baseName}-trades.csv`)
      if (savedTrades) {
        setExportOpen(false)
        toast.success('已导出 CSV (权益 + 成交)')
      }
    } else if (format === 'pdf' || format === 'zip' || format === 'parquet' || format === 'html') {
      // 2026-07-22: 服务端导出口子白名单扩展为
      // {pdf, html, xlsx, csv, json, zip, parquet}; zip=多文件打包
      // (trades.csv/equity.csv/metrics.json/params.json), parquet=单表
      // (X-Parquet-Table: trades|equity, pandas/pyarrow 缺失时 503).
      // S-P3-3: 前端暴露 html，与后端白名单对齐。
      try {
        // P2-5: 端点下沉 backtestApi.downloadExportBlob
        const outcome = await downloadExportBlob(result.job_id, format)
        if ('error' in outcome) {
          throw new Error(outcome.error)
        }
        const saved = await saveBlobPreferDialog(outcome.blob, `${baseName}.${format}`)
        if (saved) {
          setExportOpen(false)
          toast.success(`已导出 ${format.toUpperCase()}`)
        }
      } catch (e) {
        console.error(`[useBacktestExport] ${format.toUpperCase()} 导出失败:`, e)
        toast.error(`${format.toUpperCase()} 导出失败: ${e instanceof Error ? e.message : String(e)}`)
      }
    } else if (format === 'xlsx') {
      // E-P1-11: 优先服务端 xlsx，失败再客户端 exceljs（含 metrics 行）
      try {
        const outcome = await downloadExportBlob(result.job_id, 'xlsx')
        if (!('error' in outcome)) {
          const saved = await saveBlobPreferDialog(outcome.blob, `${baseName}.xlsx`)
          if (saved) {
            setExportOpen(false)
            toast.success('已导出 XLSX')
          }
          return
        }
      } catch (e) {
        console.warn('[useBacktestExport] 服务端 XLSX 失败，降级客户端', e)
      }
      const configRows = Object.entries(snapshot).map(([k, v]) => ({
        key: k,
        value: v == null ? '' : (typeof v === 'object' ? JSON.stringify(v) : String(v)),
      }))
      const metricsSource = { ...(result.stats ?? {}), ...(result.metrics ?? {}) }
      const metricsRows = Object.entries(metricsSource).map(([k, v]) => ({
        key: k,
        value: v == null ? '' : (typeof v === 'object' ? JSON.stringify(v) : String(v)),
      }))
      void exportToXLSX(
        [
          { name: '配置', rows: configRows },
          { name: '指标', rows: metricsRows.length > 0 ? metricsRows : [{ key: '(空)', value: '' }] },
          { name: '权益', rows: equityRows },
          { name: '成交', rows: tradeRows },
        ],
        baseName,
      )
        .then((saved) => {
          if (saved) toast.success('已导出 XLSX')
        })
        .catch((e) => {
          console.error('[useBacktestExport] XLSX 导出失败:', e)
          toast.error(`XLSX 导出失败: ${e instanceof Error ? e.message : String(e)}`)
        })
        .finally(() => {
          // I1-033: 保存成功/失败提示到达后再关对话框（与其它格式「保存成功才关」口径一致）
          setExportOpen(false)
        })
    }
  }, [result, currentJob])

  return {
    exportOpen,
    setExportOpen,
    handleExport,
    doExport,
  }
}
