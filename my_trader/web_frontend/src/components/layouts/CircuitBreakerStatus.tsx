import { useEffect, useRef, useState } from 'react'
import { ShieldAlert } from 'lucide-react'
import { cn } from '@/lib/utils'
import { useApiWithRetry } from '@/hooks/useApiWithRetry'
import { toast } from 'sonner'
interface BreakerState {
  name: string
  state: 'CLOSED' | 'HALF_OPEN' | 'OPEN'
  failure_count: number
  last_failure: string | null
}

export function CircuitBreakerStatus() {
  const [breakers, setBreakers] = useState<BreakerState[]>([])
  // B2-CAND-02修复：失败 toast 退避 —— 首次失败提示，后续静默直到恢复
  const lastToastRef = useRef(false)
  // useApiWithRetry 接线 (非重复建设): 下方 5s setInterval 是"周期重拉" (保持数据新鲜),
  // 但单次请求 5xx 时无瞬时重试 — useApiWithRetry 在 5s 周期之上叠加 1 次瞬时重试,
  // 行为不等价。showErrorToast:false 保留本组件 toast 文案, 避免与 useApiWithRetry 内部 toast 双弹。
  const { call } = useApiWithRetry()

  useEffect(() => {
    let active = true
    async function fetchBreakers() {
      const { data, ok, status } = await call<{ breakers?: BreakerState[] }>(
        '/api/monitor/circuit_breakers',
        undefined,
        { maxRetries: 1, retryDelayMs: 1000, showErrorToast: false },
      )
      if (!active) return
      if (!ok) {
        if (status !== 401 && status !== 403) {
          if (!lastToastRef.current) {
            toast.error('熔断器状态获取失败')
            lastToastRef.current = true
          }
        }
        return
      }
      // 成功后重置静默标志
      lastToastRef.current = false
      if (active && data) setBreakers(data.breakers || [])
    }
    fetchBreakers()
    const id = setInterval(fetchBreakers, 5000)
    return () => { active = false; clearInterval(id) }
  }, [call])

  if (breakers.length === 0) return null

  return (
    <div className="rounded border bg-card p-2" role="alert" aria-live="polite">
      <div className="mb-1 flex items-center gap-1.5 text-[10px] font-semibold">
        <ShieldAlert className="h-3.5 w-3.5 text-primary" />
        熔断器状态
      </div>
      <div className="space-y-1">
        {breakers.map((b) => (
          <div key={b.name} className="flex items-center gap-2 text-[10px]">
            <span
              aria-hidden="true"
              className={cn(
                'inline-block h-2 w-2 rounded-full',
                b.state === 'CLOSED' ? 'bg-down' : b.state === 'HALF_OPEN' ? 'bg-amber-500' : 'bg-destructive',
              )}
            />
            <span className="text-muted-foreground">{b.name}</span>
            <span className={cn(
              'ml-auto font-semibold',
              b.state === 'CLOSED' ? 'text-down' : b.state === 'HALF_OPEN' ? 'text-amber-500' : 'text-destructive',
            )}>
              {b.state === 'CLOSED' ? '正常' : b.state === 'HALF_OPEN' ? '半开' : '熔断'}
            </span>
            {b.failure_count > 0 && (
              <span className="text-muted-foreground">({b.failure_count}次失败)</span>
            )}
          </div>
        ))}
      </div>
    </div>
  )
}
