/**
 * 设置页「可选能力」区块（R11-A-3）：Strategy Worker / AI Service 两个开关。
 *
 * 后端权威 = ``my_trader_pkg.common.optional_services``（偏好落 ``hot_config_dir()``
 * 派生子目录），本组件只经 ``GET/PUT /api/settings/optional-services`` 读写，
 * **不自造第二套配置**。
 *
 * **生效时机**：Worker / AI 是启动期进程（launcher 才决定拉不拉），开关
 * **下次启动生效** —— 文案如实写，不做假的即时生效。
 *
 * 失败不静默：PUT 非 2xx / 网络异常都 toast 出后端 detail，且**不**改本地开关
 * 状态（开关保持原值，避免「显示已开、其实没落盘」）。
 */

import { useCallback, useEffect, useState } from 'react'
import { Cpu, Sparkles } from 'lucide-react'
import { toast } from 'sonner'
import { apiUrl, authHeaders, detailText, handleAuthError } from '@/lib/auth'
import { Switch } from '@/components/ui/switch'

interface ServiceInfo {
  enabled: boolean
  source: string
  env_var: string
  takes_effect: string
}

interface OptionalServicesSnapshot {
  services: Record<string, ServiceInfo>
  state_path?: string
  takes_effect?: string
}

interface RowSpec {
  key: string
  title: string
  icon: typeof Cpu
  effect: string
  cost: string
}

const SERVICE_ROWS: readonly RowSpec[] = [
  {
    key: 'worker',
    title: 'Strategy Worker（中低频策略 Worker）',
    icon: Cpu,
    effect: '承载中低频 RemoteStrategy：经 IPC 连接引擎、订阅行情/持仓并发起委托意图。',
    cost: '额外 1 个常驻进程（常驻内存数百 MB 量级）；关闭则完全不起。',
  },
  {
    key: 'ai',
    title: 'AI Service（AI 推理服务）',
    icon: Sparkles,
    effect: '本地 ML 推理服务（冠军模型推理 + 影子对照 + 反事实预测）。',
    cost: '额外 1 个常驻进程（按需推理）；关闭则完全不起。',
  },
]

export default function OptionalServicesSettings() {
  const [snapshot, setSnapshot] = useState<OptionalServicesSnapshot | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [busy, setBusy] = useState<string | null>(null)

  const load = useCallback(async () => {
    try {
      const res = await fetch(apiUrl('/api/settings/optional-services'), {
        headers: await authHeaders(),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        setError(`读取开关状态失败（HTTP ${res.status}）`)
        return
      }
      setSnapshot((await res.json()) as OptionalServicesSnapshot)
      setError(null)
    } catch (e) {
      setError(e instanceof Error ? e.message : '读取开关状态失败')
    }
  }, [])

  useEffect(() => {
    // 首屏拉一次开关状态。这里刻意经微任务调用 `load`（而非在 effect 体内直接调用）：
    // 后者会被 react-hooks/set-state-in-effect 判为「同步 setState」告警，而 CI 硬闸是
    // `lint:ci --max-warnings=0`（存量 AboutView 有同类告警，本组件不新增）。
    void Promise.resolve().then(load)
  }, [load])

  const setService = useCallback(async (key: string, enabled: boolean) => {
    setBusy(key)
    try {
      const res = await fetch(apiUrl('/api/settings/optional-services'), {
        method: 'PUT',
        headers: await authHeaders(true),
        body: JSON.stringify({ [key]: enabled }),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) {
        const body = (await res.json().catch(() => null)) as { detail?: unknown } | null
        // 不更新本地状态：开关视觉上回弹到原值，失败**可见**（不静默、不假装成功）
        toast.error(`保存失败：${detailText(body?.detail, `HTTP ${res.status}`)}`)
        return
      }
      setSnapshot((await res.json()) as OptionalServicesSnapshot)
      toast.success('已保存；该开关下次启动生效')
    } catch (e) {
      toast.error(e instanceof Error ? `保存失败：${e.message}` : '保存失败')
    } finally {
      setBusy(null)
    }
  }, [])

  return (
    <div data-testid="optional-services-section">
      <div className="mb-2 flex items-center gap-2 text-xs font-semibold">
        <Cpu className="h-3.5 w-3.5" />
        可选能力（Worker / AI Service）
      </div>
      <div className="space-y-3 rounded border border-border/60 p-2">
        {SERVICE_ROWS.map((row) => {
          const info = snapshot?.services?.[row.key]
          const byEnv = info?.source === 'env'
          const enabled = info?.enabled ?? false
          const Icon = row.icon
          return (
            <div key={row.key} className="space-y-1" data-testid={`optional-service-${row.key}`}>
              <div className="flex items-start justify-between gap-2">
                <span className="flex items-center gap-1.5 text-[11px] font-medium">
                  <Icon className="h-3 w-3 shrink-0" />
                  {row.title}
                </span>
                <Switch
                  id={`optional-service-${row.key}-switch`}
                  label={`${row.title} 开关`}
                  checked={enabled}
                  disabled={busy === row.key || byEnv}
                  onCheckedChange={(v) => void setService(row.key, v)}
                />
              </div>
              <p className="text-[10px] text-muted-foreground">作用：{row.effect}</p>
              <p className="text-[10px] text-muted-foreground">资源：{row.cost}</p>
              <p className="text-[10px] text-muted-foreground">
                生效时机：<span className="font-medium">下次启动生效</span>
                （{enabled ? '当前已启用' : '当前未启用'}）
              </p>
              {byEnv && (
                <p className="text-[10px] text-amber-600">
                  当前由环境变量 {info?.env_var} 指定，设置页开关不生效。
                </p>
              )}
            </div>
          )
        })}
        {error && (
          <p className="text-[10px] text-amber-600" data-testid="optional-services-error">
            {error}
          </p>
        )}
      </div>
    </div>
  )
}
