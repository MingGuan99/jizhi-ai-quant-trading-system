import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { fmtPct } from '@/lib/format'
import {
  returnsFromEquity,
  historicalVaR,
  historicalCVaR,
  maxDrawdown,
} from '@/lib/analytics'
import type { BacktestResult } from '../shared/types'

interface RiskPanelProps {
  result: BacktestResult
}

interface DrawdownEvent {
  startIdx: number
  endIdx: number
  depth: number
  duration: number
}

/**
 * 从权益曲线中找出所有回撤事件（峰到谷再回到原峰）。
 * 返回回撤事件列表，包含起止索引、深度和持续时间（点数）。
 */
function findDrawdownEvents(
  curve: Array<{ time: number; value: number }>,
): DrawdownEvent[] {
  if (curve.length < 2) return []
  const events: DrawdownEvent[] = []
  let peak = curve[0].value
  let peakIdx = 0
  let inDrawdown = false
  let troughIdx = 0
  let troughVal = peak

  for (let i = 1; i < curve.length; i++) {
    const v = curve[i].value
    if (!Number.isFinite(v)) continue

    if (v > peak) {
      if (inDrawdown && troughIdx > peakIdx) {
        const depth = peak > 0 ? (troughVal - peak) / peak : 0
        events.push({
          startIdx: peakIdx,
          endIdx: i,
          depth,
          duration: i - peakIdx,
        })
      }
      peak = v
      peakIdx = i
      inDrawdown = false
    } else if (v < peak) {
      if (!inDrawdown) {
        inDrawdown = true
        troughVal = v
        troughIdx = i
      } else if (v < troughVal) {
        troughVal = v
        troughIdx = i
      }
    }
  }

  // 最后一个回撤事件（如果尚未恢复）
  if (inDrawdown && troughIdx > peakIdx) {
    const depth = peak > 0 ? (troughVal - peak) / peak : 0
    events.push({
      startIdx: peakIdx,
      endIdx: curve.length - 1,
      depth,
      duration: curve.length - 1 - peakIdx,
    })
  }

  return events
}

export function RiskPanel({ result }: RiskPanelProps) {
  const curve = result.equity_curve ?? []
  const rets = returnsFromEquity(curve)
  const { dd, peakIdx: _peakIdx, troughIdx: _troughIdx } = maxDrawdown(curve)

  // G-06: 优先使用后端 metrics 中的 VaR/CVaR（百分比形式），
  // 后端缺失时 fallback 到客户端历史模拟法计算
  const backendVar95 = typeof result.metrics?.var_95 === 'number' ? result.metrics.var_95 : null
  const backendCvar95 = typeof result.metrics?.cvar_95 === 'number' ? result.metrics.cvar_95 : null
  const hasBackendRisk = backendVar95 != null && backendCvar95 != null
  const riskSource: 'backend' | 'frontend' = hasBackendRisk ? 'backend' : 'frontend'
  // I1-067: 数据不足时显示 null（渲染层为 —），不再伪装成 0.00%「零风险」
  const var95 = hasBackendRisk
    ? backendVar95 / 100
    : rets.length > 0
      ? historicalVaR(rets, 0.95)
      : null
  const cvar95 = hasBackendRisk
    ? backendCvar95 / 100
    : rets.length > 0
      ? historicalCVaR(rets, 0.95)
      : null

  const ddEvents = findDrawdownEvents(curve)

  // 最长回撤持续时间（点数）
  const maxDuration = ddEvents.length > 0
    ? Math.max(...ddEvents.map((e) => e.duration))
    : 0

  return (
    <Card>
      <CardHeader className="pb-2">
        <CardTitle className="text-xs">
          风险指标
          <span className="ml-1 font-normal text-[var(--bt-font-xs)] text-muted-foreground">
            {riskSource === 'backend' ? '（后端计算）' : '（前端计算）'}
          </span>
        </CardTitle>
      </CardHeader>
      <CardContent>
        <div className="grid grid-cols-2 gap-2 text-[var(--bt-font-sm)] tabular-nums sm:grid-cols-3">
          <div className="rounded bg-muted/20 px-2 py-1.5">
            <span className="text-muted-foreground">VaR (95%)</span>
            <div className="font-mono font-semibold text-down">
              {var95 != null ? fmtPct(var95 * 100) : '—'}
            </div>
          </div>

          <div className="rounded bg-muted/20 px-2 py-1.5">
            <span className="text-muted-foreground">CVaR (95%)</span>
            <div className="font-mono font-semibold text-down">
              {cvar95 != null ? fmtPct(cvar95 * 100) : '—'}
            </div>
          </div>

          <div className="rounded bg-muted/20 px-2 py-1.5">
            <span className="text-muted-foreground">最大回撤</span>
            <div className="font-mono font-semibold text-down">
              {fmtPct(dd * 100)}
            </div>
          </div>

          <div className="rounded bg-muted/20 px-2 py-1.5">
            <span className="text-muted-foreground">最长回撤持续</span>
            <div className="font-mono font-semibold">
              {/* I1-067: duration 为曲线点数非自然日 —— 标注点数口径防分钟频误读 */}
              {maxDuration > 0 ? `${maxDuration} 个数据点` : '—'}
            </div>
          </div>

          <div className="rounded bg-muted/20 px-2 py-1.5">
            <span className="text-muted-foreground">回撤事件数</span>
            <div className="font-mono font-semibold">{ddEvents.length}</div>
          </div>
        </div>
      </CardContent>
    </Card>
  )
}