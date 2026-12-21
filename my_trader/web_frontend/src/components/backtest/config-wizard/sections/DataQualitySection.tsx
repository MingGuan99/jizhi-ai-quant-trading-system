import { useEffect, useState } from 'react'
import { AlertTriangle, Loader2 } from 'lucide-react'
import { toast } from 'sonner'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { getCatalogStats } from '../../shared/backtestApi'

type QualityStatus = 'healthy' | 'warning' | 'error'

interface QualityResult {
  n_instruments: number
  n_files: number
  total_bytes: number
  by_data_type: Record<string, number>
  status: QualityStatus
  messages: string[]
}

/** 数据质量检查（catalog/stats） */
export function DataQualitySection() {
  const [qualityChecking, setQualityChecking] = useState(false)
  const [qualityResult, setQualityResult] = useState<QualityResult | null>(null)
  const [qualityError, setQualityError] = useState<string | null>(null)

  useEffect(() => {
    if (!qualityChecking) return
    let cancelled = false
    async function checkQuality() {
      try {
        const { data, ok } = await getCatalogStats()
        if (cancelled) return
        if (ok && data && !data.error) {
          const nTypes = Object.keys(data.by_data_type ?? {}).length
          const nInstr = data.n_instruments ?? 0
          const status: QualityStatus =
            nInstr === 0 ? 'error' : nInstr < 10 ? 'warning' : 'healthy'
          setQualityResult({
            n_instruments: nInstr,
            n_files: data.n_files ?? 0,
            total_bytes: data.total_bytes ?? 0,
            by_data_type: data.by_data_type ?? {},
            status,
            messages: [`覆盖 ${nTypes} 种数据类型, ${nInstr} 个标的`],
          })
          setQualityError(null)
        } else {
          setQualityError(data?.error || 'catalog 统计查询失败')
          toast.error(`数据质量检查失败: ${data?.error || '请稍后重试'}`)
        }
      } catch (e) {
        if (!cancelled) {
          const msg = e instanceof Error ? e.message : String(e)
          setQualityError(msg || 'catalog 统计请求异常')
          toast.error(`数据质量检查失败: ${msg || '请稍后重试'}`)
        }
      } finally {
        setQualityChecking(false)
      }
    }
    void checkQuality()
    return () => {
      cancelled = true
    }
  }, [qualityChecking])

  // A2-1（2026-07-24）：标题改由 StepAdvanced 的 CollapsibleSection 折叠头承担
  return (
    <div>
      <div className="flex items-center justify-end">
        <Button
          variant="outline"
          size="sm"
          className="h-6 text-xs px-2"
          onClick={() => {
            setQualityResult(null)
            setQualityError(null)
            setQualityChecking(true)
          }}
          disabled={qualityChecking}
        >
          {qualityChecking ? '检查中...' : '执行检查'}
        </Button>
      </div>
      {qualityChecking && (
        <div className="mt-2 flex items-center gap-2">
          <Loader2 className="h-3 w-3 animate-spin text-muted-foreground" />
          <span className="text-xs text-muted-foreground">正在检查数据源质量...</span>
        </div>
      )}
      {qualityError && !qualityChecking && (
        <div
          className="mt-2 flex items-center justify-between rounded-md border border-destructive/40 bg-destructive/10 p-2"
          role="alert"
        >
          <div className="flex items-center gap-2">
            <AlertTriangle className="h-3 w-3 text-destructive" />
            <span className="text-xs text-destructive">检查失败: {qualityError}</span>
          </div>
          <Button
            variant="outline"
            size="sm"
            className="h-6 text-xs px-2"
            onClick={() => {
              setQualityError(null)
              setQualityChecking(true)
            }}
          >
            重试
          </Button>
        </div>
      )}
      {qualityResult && (
        <div className="mt-2 space-y-2">
          <div className="flex items-center justify-between rounded-md border p-2">
            <span className="text-xs">标的数量</span>
            <span className="text-xs font-medium">{qualityResult.n_instruments}</span>
          </div>
          <div className="flex items-center justify-between rounded-md border p-2">
            <span className="text-xs">数据文件数</span>
            <span className="text-xs font-medium">{qualityResult.n_files}</span>
          </div>
          <div className="flex items-center justify-between rounded-md border p-2">
            <span className="text-xs">总大小</span>
            <span className="text-xs text-muted-foreground">
              {qualityResult.total_bytes >= 1e9
                ? `${(qualityResult.total_bytes / 1e9).toFixed(1)} GB`
                : qualityResult.total_bytes >= 1e6
                  ? `${(qualityResult.total_bytes / 1e6).toFixed(1)} MB`
                  : `${(qualityResult.total_bytes / 1e3).toFixed(0)} KB`}
            </span>
          </div>
          <div className="flex items-center justify-between rounded-md border p-2">
            <span className="text-xs">数据类型</span>
            <span className="text-xs text-muted-foreground">
              {Object.keys(qualityResult.by_data_type).join(', ') || '无'}
            </span>
          </div>
          <div className="flex items-center justify-between rounded-md border p-2">
            <span className="text-xs">数据状态</span>
            <Badge
              variant={
                qualityResult.status === 'healthy'
                  ? 'success'
                  : qualityResult.status === 'warning'
                    ? 'warning'
                    : 'destructive'
              }
              className="text-xs"
            >
              {qualityResult.status === 'healthy'
                ? '健康'
                : qualityResult.status === 'warning'
                  ? '警告'
                  : '异常'}
            </Badge>
          </div>
          {qualityResult.messages.length > 0 && (
            <div className="space-y-1">
              {qualityResult.messages.map((msg, i) => (
                <div key={i} className="text-xs text-muted-foreground">
                  {msg}
                </div>
              ))}
            </div>
          )}
        </div>
      )}
    </div>
  )
}
