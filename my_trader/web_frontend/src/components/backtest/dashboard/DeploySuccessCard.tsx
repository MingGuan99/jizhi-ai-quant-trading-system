import { AlertTriangle, CheckCircle } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Badge } from '@/components/ui/badge'
import type { DeployToLiveResponse } from '../shared/backtestApi'

/**
 * I1-062 (2026-08-17) 拆分自 DeployToLivePanel（god-component 行数棘轮 540 上限）：
 * 部署结果卡片。热加载未确认（notified=false）时标题降级为
 * 「配置已写入，Engine 未确认加载」并透出 IPC 失败原因 —— 旧实现恒显示
 * 「部署成功」，配置落盘但引擎未加载策略时误导用户以为策略已上线。
 */
export function DeploySuccessCard({ result }: { result: DeployToLiveResponse }) {
  const notified = result.hot_reload?.notified === true
  return (
    <Card className={notified ? 'border-emerald-500/30' : 'border-amber-500/40'}>
      <CardHeader className="pb-2">
        <CardTitle
          className={notified ? 'text-xs flex items-center gap-1.5 text-emerald-600' : 'text-xs flex items-center gap-1.5 text-amber-600'}
          data-testid={notified ? 'deploy-success-title' : 'deploy-partial-title'}
        >
          {notified ? <CheckCircle className="h-3 w-3" /> : <AlertTriangle className="h-3 w-3" />}
          {notified ? '部署成功' : '配置已写入，Engine 未确认加载'}
        </CardTitle>
      </CardHeader>
      <CardContent>
        <div className="space-y-1.5 text-xs">
          <div className="flex items-center gap-2">
            <span className="text-muted-foreground">部署 ID:</span>
            {/* I1-288 (2026-08-17 盲核): 契约漂移/代理改写响应时裸 slice 抛 TypeError
                白屏 —— 非字符串字段回退「—」 */}
            <span className="font-mono">{typeof result.deployment_id === 'string' ? `${result.deployment_id.slice(0, 12)}…` : '—'}</span>
          </div>
          <div className="flex items-center gap-2">
            <span className="text-muted-foreground">配置路径:</span>
            <span className="font-mono text-xs">{typeof result.config_path === 'string' ? result.config_path : '—'}</span>
          </div>
          <div className="flex items-center gap-2">
            <span className="text-muted-foreground">热加载:</span>
            <Badge
              variant={result.hot_reload?.notified ? 'default' : 'secondary'}
              className="text-xs h-4"
            >
              {result.hot_reload?.notified ? '已通知 Engine' : '未通知'}
            </Badge>
          </div>
          {result.hot_reload?.error && (
            <div
              data-testid="hot-reload-error"
              className="rounded border border-amber-300 bg-amber-50 p-2 text-xs text-amber-700 dark:bg-amber-950/20"
            >
              热加载通知失败：{result.hot_reload.error}
              <span className="block mt-0.5 text-muted-foreground">
                配置文件已写入，但引擎尚未加载该策略 —— 请检查 Engine/IPC 状态后重新部署或重启引擎。
              </span>
            </div>
          )}
          {result.safety_checks?.warnings?.length > 0 && (
            <div className="mt-1 rounded border border-amber-300 bg-amber-50 p-2 dark:bg-amber-950/20">
              <div className="flex items-center gap-1 text-xs font-semibold text-amber-700">
                <AlertTriangle className="h-3 w-3" />
                安全警告（部署已通过，但请注意以下风险）：
              </div>
              <ul className="mt-1 list-inside list-disc text-xs text-amber-600">
                {result.safety_checks.warnings.map((w, i) => (
                  <li key={i}>{w}</li>
                ))}
              </ul>
            </div>
          )}
        </div>
      </CardContent>
    </Card>
  )
}
