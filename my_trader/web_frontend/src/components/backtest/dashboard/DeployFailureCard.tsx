import { ShieldAlert, XCircle } from 'lucide-react'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Button } from '@/components/ui/button'

/**
 * I1-285 (2026-08-17 盲核) 拆分自 DeployToLivePanel（god-component 行数棘轮 540 上限）：
 * 部署失败卡片。后端安全阈值 400 时提供携带 confirm_override 的恢复出口 ——
 * 旧实现唯一按钮「重试」只是回主视图，前端仍判「通过」，用户永远无法从 UI
 * 完成带二次确认的部署（死循环）。
 */
export function DeployFailureCard({
  statusCode,
  error,
  safetyWarnings,
  onRetryOverride,
  onReset,
}: {
  statusCode: number | null
  error: string
  safetyWarnings: string[]
  onRetryOverride: () => void
  onReset: () => void
}) {
  if (statusCode === 403) {
    return (
      <Card className="border-amber-500/30">
        <CardHeader className="pb-2">
          <CardTitle className="text-xs flex items-center gap-1.5 text-amber-600">
            <ShieldAlert className="h-3 w-3" />
            部署被拒绝
          </CardTitle>
        </CardHeader>
        <CardContent>
          <p className="text-xs text-amber-700">{error}</p>
          <div className="mt-2 space-y-1 text-xs text-muted-foreground">
            <p>常见原因及解决办法：</p>
            <ul className="list-inside list-disc">
              <li>MT_LIVE_TRADING_ALLOW 门控关闭，当前仅支持 dry-run 模式</li>
              <li>当前用户未被授权进行实盘交易</li>
            </ul>
            <p className="mt-1">请联系管理员开启实盘交易权限或调整系统配置。</p>
          </div>
          <Button variant="outline" size="sm" className="mt-3 h-6 text-xs" onClick={onReset}>
            返回
          </Button>
        </CardContent>
      </Card>
    )
  }

  return (
    <Card className="border-destructive/30">
      <CardHeader className="pb-2">
        <CardTitle className="text-xs flex items-center gap-1.5 text-destructive">
          <XCircle className="h-3 w-3" />
          部署失败
        </CardTitle>
      </CardHeader>
      <CardContent>
        <p className="text-xs text-destructive/80">{error}</p>
        {statusCode === 400 && safetyWarnings.length > 0 && (
          <Button
            variant="outline"
            size="sm"
            className="mt-2 h-6 text-xs text-amber-700 border-amber-500/50"
            onClick={onRetryOverride}
          >
            我了解风险，携带确认继续部署
          </Button>
        )}
        <Button variant="outline" size="sm" className="mt-2 h-6 text-xs ml-2" onClick={onReset}>
          返回
        </Button>
      </CardContent>
    </Card>
  )
}
