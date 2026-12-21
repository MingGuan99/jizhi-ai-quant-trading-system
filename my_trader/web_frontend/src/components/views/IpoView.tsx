import { useState, useEffect, useRef } from 'react'
import { Ticket, RefreshCw, ShoppingCart } from 'lucide-react'
import { Card, CardHeader, CardTitle, CardContent } from '@/components/ui/card'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { fetchWithAuth, apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { fmt } from '@/lib/format'
import { toast } from 'sonner'
import { useConfirm } from '@/hooks/useConfirm'

interface IPOInfo {
  instrument_id: string
  name: string
  issue_price: number | null
  market: string
  is_kcb: boolean
  max_subscribe_qty: number | null
  subscribe_date: string | null
}

export function IpoView() {
  const [ipos, setIpos] = useState<IPOInfo[]>([])
  const [loading, setLoading] = useState(false)
  const [subscribing, setSubscribing] = useState<string | null>(null)
  // R58:统一用项目标准 useConfirm 替代 window.confirm
  const { confirm: confirmDialog, ConfirmDialog: IpoConfirmDialog } = useConfirm()
  // R40-02：mount/unmount 守卫 — 30s 轮询 in-flight 在卸载后 resolve 不再调 setState
  const mountedRef = useRef(true)
  useEffect(() => {
    mountedRef.current = true
    return () => { mountedRef.current = false }
  }, [])

  async function refresh() {
    if (!mountedRef.current) return
    setLoading(true)
    try {
      const { data, ok } = await fetchWithAuth<{ success: boolean; ipos: IPOInfo[] }>('/api/ipo/available')
      // P3 修复：success=false 的错误体不写入列表
      if (mountedRef.current && ok && data?.ipos && data.success !== false) {
        setIpos(data.ipos)
      }
    } catch {
      if (mountedRef.current) toast.error('查询可申购新股失败')
    } finally {
      if (mountedRef.current) setLoading(false)
    }
  }

  async function handleSubscribe(instrumentId: string, quantity?: number) {
    if (!mountedRef.current) return
    // R58:统一用项目标准 useConfirm 替代 window.confirm
    const ok = await confirmDialog({
      title: '确认申购新股',
      message: `确认申购 ${instrumentId}${quantity ? ` ${quantity} 股` : ' (顶格数量)'}?新股中签后才扣款,未中签资金自动返回。`,
      confirmLabel: '确认申购',
      variant: 'destructive',
    })
    if (!ok) return
    setSubscribing(instrumentId)
    try {
      const body: Record<string, unknown> = { instrument_id: instrumentId }
      if (quantity) body.quantity = quantity
      const res = await fetch(apiUrl('/api/ipo/subscribe'), {
        method: 'POST',
        headers: await authHeaders(true),
        credentials: 'include',
        body: JSON.stringify(body),
      })
      // R40-01：session 过期需立刻踢登
      if (await handleAuthError(res)) return
      const result = await res.json().catch(() => ({ success: false, detail: '响应解析失败' }))
      if (!mountedRef.current) return
      if (!res.ok) {
        toast.error(`申购失败: ${result?.detail || '未知错误'}`)
        return
      }
      if (result.success) {
        toast.success(`申购成功: ${instrumentId} ${result.quantity ? `${result.quantity}股` : '顶格申购'}`)
      } else {
        toast.error(`申购失败: ${result.error || '未知错误'}`)
      }
    } catch {
      if (mountedRef.current) toast.error('网络错误，无法申购')
    } finally {
      if (mountedRef.current) setSubscribing(null)
    }
  }

  // F-049（2026-08-16 C 组预审）：一键顶格申购（subscribe_all）已移除 ——
  // 后端 /api/ipo/subscribe 不支持 subscribe_all（必 400「instrument_id required」，
  // 功能死路），且引擎侧 on_ipo_subscribe_all 顶层 success 硬编码 True，
  // 若接线即「全部失败也报成功」。存活路径为 AI 工具 ipo_subscribe_all
  // （python/ai_tools/tools/cash_management.py → special.on_ipo_subscribe_all）。

  useEffect(() => {
    // 初始拉取 + 30s 轮询 — refresh 内 setState 在 await 之后, 不构成 cascading render
    // eslint-disable-next-line react-hooks/set-state-in-effect
    void refresh()
    const t = setInterval(() => void refresh(), 30000)
    return () => clearInterval(t)
  }, [])

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <Ticket className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">新股申购</span>
        <div className="flex-1" />
        <Button
          variant="ghost"
          size="sm"
          onClick={refresh}
          disabled={loading}
          aria-label="刷新可申购新股列表"
          title="刷新"
        >
          <RefreshCw className={`h-3 w-3 ${loading ? 'animate-spin' : ''}`} aria-hidden="true" />
        </Button>
      </div>

      <div className="flex-1 overflow-auto p-3 space-y-3">
        {ipos.length === 0 && !loading && (
          <div className="flex flex-col items-center justify-center py-12 text-muted-foreground">
            <Ticket className="h-8 w-8 mb-2 opacity-50" />
            <p className="text-[11px]">当前无可申购新股</p>
            <p className="text-[10px]">新股信息通常在申购日当天更新</p>
          </div>
        )}

        {ipos.map((ipo) => (
          <Card key={ipo.instrument_id}>
            <CardContent className="py-2 px-3">
              <div className="flex items-center justify-between mb-1.5">
                <div className="flex items-center gap-2">
                  <span className="text-[11px] font-semibold">{ipo.name || ipo.instrument_id}</span>
                  <Badge variant="outline" className="text-[8px] h-3">
                    {ipo.market}
                  </Badge>
                  {ipo.is_kcb && (
                    <Badge className="text-[8px] h-3 bg-purple-600">科创板</Badge>
                  )}
                </div>
                <Button
                  size="sm"
                  className="h-5 text-[10px]"
                  onClick={() => handleSubscribe(ipo.instrument_id)}
                  disabled={subscribing === ipo.instrument_id}
                >
                  <ShoppingCart className="h-3 w-3 mr-1" />
                  {subscribing === ipo.instrument_id ? '申购中...' : '顶格申购'}
                </Button>
              </div>
              <div className="grid grid-cols-3 gap-2 text-[10px]">
                <div>
                  <span className="text-muted-foreground">代码</span>
                  <p className="font-mono">{ipo.instrument_id}</p>
                </div>
                <div>
                  <span className="text-muted-foreground">发行价</span>
                  <p className="font-mono">{ipo.issue_price != null ? fmt(ipo.issue_price, 2) : '--'}</p>
                </div>
                <div>
                  <span className="text-muted-foreground">申购上限</span>
                  <p className="font-mono">{ipo.max_subscribe_qty != null ? `${ipo.max_subscribe_qty}股` : '--'}</p>
                </div>
              </div>
              {ipo.subscribe_date && (
                <p className="text-[10px] text-muted-foreground mt-1">申购日期: {ipo.subscribe_date}</p>
              )}
            </CardContent>
          </Card>
        ))}

        <Card>
          <CardHeader className="pb-1">
            <CardTitle className="text-[11px]">申购额度参考</CardTitle>
          </CardHeader>
          <CardContent>
            <table className="w-full text-[10px]">
              <thead>
                <tr className="border-b text-muted-foreground">
                  <th className="text-left py-1 font-normal">市场</th>
                  <th className="text-left py-1 font-normal">额度单位</th>
                  <th className="text-right py-1 font-normal">每单位市值</th>
                </tr>
              </thead>
              <tbody className="font-mono">
                <tr className="border-b"><td className="py-0.5">沪市主板</td><td>1000股</td><td className="text-right">1万元</td></tr>
                <tr className="border-b"><td className="py-0.5">深市主板</td><td>500股</td><td className="text-right">5000元</td></tr>
                <tr><td className="py-0.5">科创板</td><td>500股</td><td className="text-right">5000元</td></tr>
              </tbody>
            </table>
          </CardContent>
        </Card>
      </div>
      <IpoConfirmDialog />
    </div>
  )
}
