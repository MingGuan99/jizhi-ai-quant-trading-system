import { useState, useEffect } from 'react'
import { Landmark, RefreshCw, Play } from 'lucide-react'
import { Card, CardHeader, CardTitle, CardDescription, CardContent } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Badge } from '@/components/ui/badge'
import { fetchWithAuth, apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { fmtAmt, fmtPct, fmtCny, parseNumberInput } from '@/lib/format'
import { toast } from 'sonner'
import { useConfirm } from '@/hooks/useConfirm'

interface RepoRate {
  instrument_id: string
  rate: number
  term_days: number
  market: string
}

interface AutoResult {
  success: boolean
  instrument_id?: string
  rate?: number
  amount?: number
  term_days?: number
  expected_yield?: number
  order_result?: { success: boolean; order_id?: string }
  error?: string
}

const TERM_OPTIONS = [
  { value: '1', label: '1天期' },
  { value: '2', label: '2天期' },
  { value: '3', label: '3天期' },
  { value: '4', label: '4天期' },
  { value: '7', label: '7天期' },
  { value: '14', label: '14天期' },
  { value: '28', label: '28天期' },
  { value: '91', label: '91天期' },
  { value: '182', label: '182天期' },
]

export function ReverseRepoView() {
  const [bestRate, setBestRate] = useState<RepoRate | null>(null)
  const [loading, setLoading] = useState(false)
  const [autoLoading, setAutoLoading] = useState(false)
  const [reserveAmount, setReserveAmount] = useState('10000')
  const [selectedTerm, setSelectedTerm] = useState('1')
  const [lastResult, setLastResult] = useState<AutoResult | null>(null)
  // R58:统一用项目标准 useConfirm 替代 window.confirm
  const { confirm: confirmDialog, ConfirmDialog: ReverseRepoConfirmDialog } = useConfirm()

  async function fetchBestRate() {
    setLoading(true)
    try {
      const { data, ok } = await fetchWithAuth<{ success: boolean; instrument_id?: string; rate?: number; term_days?: number; market?: string }>(
        `/api/reverse-repo/best-rate?term=${selectedTerm}`
      )
      // P3 修复：success=false / 非 ok 的错误体不当作数据
      if (ok && data?.success && data.instrument_id) {
        setBestRate({
          instrument_id: data.instrument_id,
          rate: data.rate ?? 0,
          term_days: data.term_days ?? 1,
          market: data.market ?? '',
        })
      } else {
        setBestRate(null)
      }
    } catch {
      toast.error('查询最优利率失败')
    } finally {
      setLoading(false)
    }
  }

  async function handleAutoInvest() {
    // P1 修复:一键自动逆回购是批量资金操作,必须二次确认
    // 文案一致性修复: /api/reverse-repo/auto 请求体只传 reserve_amount, 不传 term;
    //   后端 auto_invest 扫描全期限品种选最优年化收益率 (reverse_repo.py get_best_rate(term=None))。
    //   故 confirm 不得声称做 selectedTerm 天期 —— selectedTerm 仅用于左侧"最优利率查询"卡片,
    //   与 auto 下单实际选中的期限无关。下方 rateInfo 标注为"所选期限参考"避免误以为是必下单品种。
    // F-051（P2）：保留金额改严格解析 —— 修复前一元 + 宽松解析接受 "1e3"、
    //   "100,50"→NaN→0（保留 0 = 全部闲置资金投入，用户以为保留了 100.50）；
    //   非法输入直接拒绝，不再静默按 0 处理。
    const reserveNum = parseNumberInput(reserveAmount)
    if (!Number.isFinite(reserveNum) || reserveNum < 0 || !/^\d+(\.\d{1,2})?$/.test(reserveAmount.trim())) {
      toast.error('保留金额无效：仅支持数字，最多两位小数（分），不支持科学计数法')
      return
    }
    const rateInfo = bestRate ? ` (所选 ${selectedTerm}天期参考: ${bestRate.instrument_id} 年化 ${fmtPct(bestRate.rate)}, 实际下单品种由系统扫描全期限选最优)` : ' (系统将扫描全期限品种选最优年化收益率)'
    // R58:P0 资金路径(自动逆回购扫描全期限下单)统一走 useConfirm destructive
    // F-051：确认框金额改 fmtCny 分毫不差（修复前 fmtAmt 丢分位，9999.99 显示 10000）
    const ok = await confirmDialog({
      title: '确认自动逆回购',
      message: `确认将账户可用资金做自动逆回购?系统将扫描全期限选最优品种下单,保留金额 ${fmtCny(reserveNum)},其余资金将下单${rateInfo}。此操作会立即下单,不可撤销。`,
      confirmLabel: '确认下单',
      variant: 'destructive',
    })
    if (!ok) return
    setAutoLoading(true)
    try {
      const res = await fetch(apiUrl('/api/reverse-repo/auto'), {
        method: 'POST',
        headers: await authHeaders(true),
        credentials: 'include',
        body: JSON.stringify({ reserve_amount: reserveNum }),
      })
      // R40-02：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      const result = await res.json()
      if (!res.ok) {
        toast.error(`自动逆回购失败: ${result?.detail || '未知错误'}`)
        return
      }
      setLastResult(result)
      if (result.success) {
        toast.success(`逆回购下单成功: ${result.instrument_id} ${fmtAmt(result.amount)} @ ${fmtPct(result.rate)}`)
      } else {
        toast.error(`逆回购失败: ${result.error || '未知错误'}`)
      }
    } catch {
      toast.error('网络错误，无法执行逆回购')
    } finally {
      setAutoLoading(false)
    }
  }

  useEffect(() => {
    // term 切换时初始拉取 + 10s 轮询 — fetchBestRate 内 setState 在 await 之后, 不构成 cascading render
    // eslint-disable-next-line react-hooks/set-state-in-effect
    void fetchBestRate()
    const t = setInterval(() => void fetchBestRate(), 10000)
    return () => clearInterval(t)
    // fetchBestRate 是组件内 function 声明,每 render 新引用; 加 deps 会触发轮询重启循环.
    // 实际触发条件就是 term 切换,行为正确.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [selectedTerm])

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <Landmark className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">国债逆回购</span>
        <Button
          variant="ghost"
          size="sm"
          onClick={fetchBestRate}
          disabled={loading}
          aria-label="刷新国债逆回购最优利率"
          title="刷新"
        >
          <RefreshCw className={`h-3 w-3 ${loading ? 'animate-spin' : ''}`} aria-hidden="true" />
        </Button>
      </div>

      <div className="flex-1 overflow-auto p-3 space-y-3">
        <div className="grid grid-cols-2 gap-3">
          <Card>
            <CardHeader className="pb-1">
              <CardTitle className="text-[11px]">最优利率查询</CardTitle>
              <CardDescription className="text-[10px]">实时扫描全品种最优年化收益率</CardDescription>
            </CardHeader>
            <CardContent className="space-y-2">
              <div className="flex items-center gap-2">
                <span className="text-[10px] text-muted-foreground w-12">期限</span>
                <select
                  className="h-6 rounded border bg-background px-1 text-[10px]"
                  value={selectedTerm}
                  onChange={(e) => setSelectedTerm(e.target.value)}
                >
                  {TERM_OPTIONS.map((o) => (
                    <option key={o.value} value={o.value}>{o.label}</option>
                  ))}
                </select>
              </div>
              {bestRate && (
                <div className="space-y-1">
                  <div className="flex items-center justify-between">
                    <span className="text-[10px] text-muted-foreground">品种</span>
                    <span className="text-[11px] font-mono">{bestRate.instrument_id}</span>
                  </div>
                  <div className="flex items-center justify-between">
                    <span className="text-[10px] text-muted-foreground">年化利率</span>
                    <span className="text-[11px] font-mono text-up">{fmtPct(bestRate.rate)}</span>
                  </div>
                  <div className="flex items-center justify-between">
                    <span className="text-[10px] text-muted-foreground">期限</span>
                    <span className="text-[11px] font-mono">{bestRate.term_days}天</span>
                  </div>
                </div>
              )}
              {!bestRate && !loading && (
                <p className="text-[10px] text-muted-foreground">暂无数据</p>
              )}
            </CardContent>
          </Card>

          <Card>
            <CardHeader className="pb-1">
              <CardTitle className="text-[11px]">一键自动逆回购</CardTitle>
              <CardDescription className="text-[10px]">自动扫描最优品种并下单</CardDescription>
            </CardHeader>
            <CardContent className="space-y-2">
              <div className="flex items-center gap-2">
                <span className="text-[10px] text-muted-foreground w-16">保留金额</span>
                <Input
                  type="number"
                  value={reserveAmount}
                  onChange={(e) => setReserveAmount(e.target.value)}
                  className="h-6 text-[10px]"
                  placeholder="保留金额"
                />
              </div>
              <Button
                size="sm"
                className="w-full h-6 text-[10px]"
                onClick={handleAutoInvest}
                disabled={autoLoading}
              >
                <Play className="h-3 w-3 mr-1" />
                {autoLoading ? '执行中...' : '自动逆回购'}
              </Button>
              {lastResult && (
                <div className="space-y-1 border rounded p-1.5">
                  <div className="flex items-center gap-1">
                    <Badge variant={lastResult.success ? 'default' : 'destructive'} className="text-[8px] h-3">
                      {lastResult.success ? '成功' : '失败'}
                    </Badge>
                  </div>
                  {lastResult.success && (
                    <>
                      <div className="flex items-center justify-between">
                        <span className="text-[10px] text-muted-foreground">品种</span>
                        <span className="text-[10px] font-mono">{lastResult.instrument_id}</span>
                      </div>
                      <div className="flex items-center justify-between">
                        <span className="text-[10px] text-muted-foreground">金额</span>
                        <span className="text-[10px] font-mono">{fmtAmt(lastResult.amount)}</span>
                      </div>
                      <div className="flex items-center justify-between">
                        <span className="text-[10px] text-muted-foreground">利率</span>
                        <span className="text-[10px] font-mono text-up">{fmtPct(lastResult.rate)}</span>
                      </div>
                      <div className="flex items-center justify-between">
                        <span className="text-[10px] text-muted-foreground">预期收益</span>
                        <span className="text-[10px] font-mono text-up">{fmtAmt(lastResult.expected_yield)}</span>
                      </div>
                    </>
                  )}
                  {lastResult.error && (
                    <p className="text-[10px] text-destructive">{lastResult.error}</p>
                  )}
                </div>
              )}
            </CardContent>
          </Card>
        </div>

        <Card>
          <CardHeader className="pb-1">
            <CardTitle className="text-[11px]">品种参考</CardTitle>
          </CardHeader>
          <CardContent>
            <table className="w-full text-[10px]">
              <thead>
                <tr className="border-b text-muted-foreground">
                  <th className="text-left py-1 font-normal">期限</th>
                  <th className="text-left py-1 font-normal">沪市代码</th>
                  <th className="text-left py-1 font-normal">深市代码</th>
                  <th className="text-right py-1 font-normal">最小单位(手)</th>
                </tr>
              </thead>
              <tbody className="font-mono">
                <tr className="border-b"><td className="py-0.5">1天</td><td>204001</td><td>131810</td><td className="text-right">1000</td></tr>
                <tr className="border-b"><td className="py-0.5">2天</td><td>204002</td><td>131811</td><td className="text-right">1000</td></tr>
                <tr className="border-b"><td className="py-0.5">3天</td><td>204003</td><td>131800</td><td className="text-right">1000</td></tr>
                <tr className="border-b"><td className="py-0.5">4天</td><td>204004</td><td>131809</td><td className="text-right">1000</td></tr>
                <tr className="border-b"><td className="py-0.5">7天</td><td>204007</td><td>131801</td><td className="text-right">1000</td></tr>
                <tr className="border-b"><td className="py-0.5">14天</td><td>204014</td><td>131802</td><td className="text-right">1000</td></tr>
                <tr className="border-b"><td className="py-0.5">28天</td><td>204028</td><td>131803</td><td className="text-right">1000</td></tr>
                <tr className="border-b"><td className="py-0.5">91天</td><td>204091</td><td>131805</td><td className="text-right">1000</td></tr>
                <tr><td className="py-0.5">182天</td><td>204182</td><td>131806</td><td className="text-right">1000</td></tr>
              </tbody>
            </table>
          </CardContent>
        </Card>

        <div className="text-[10px] text-muted-foreground space-y-0.5">
          <p>交易时间：09:30 - 11:30 / 13:00 - 14:50（沪市 09:30 起）</p>
          <p>沪市最小委托单位：1000手（10万元），深市：100手（1千元）</p>
          <p>逆回购 = 融出资金 = 卖出回购品种，到期自动回款</p>
        </div>
      </div>
      <ReverseRepoConfirmDialog />
    </div>
  )
}
