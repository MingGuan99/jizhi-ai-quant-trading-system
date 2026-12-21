import { AlertTriangle, CircleAlert, Info } from 'lucide-react'
import { Button } from '@/components/ui/button'
import type { Banner } from '@/lib/scheduledTasksApi'
import { cn } from '@/lib/utils'
import { CommandBlock } from './StatusBadges'

const SEVERITY_CLASS: Record<Banner['severity'], string> = {
  error: 'border-destructive/50 bg-destructive/10 text-foreground',
  warning: 'border-amber-500/50 bg-amber-500/10 text-foreground',
  info: 'border-border bg-muted/50 text-foreground',
}
const SEVERITY_ICON = { error: CircleAlert, warning: AlertTriangle, info: Info } as const
const SEVERITY_LABEL = { error: '错误', warning: '警告', info: '提示' } as const

/** 这些全局问题下，漂移明细能回答「到底哪些任务变了」。 */
const DRIFT_CODES = new Set(['registration_mismatch', 'registration_preparing'])

/** 全局横幅区：有事才出现，可多条叠放。首版没有人工停用登记，故只呈现后端给出的横幅。 */
export function HoldBanner({ banners, onOpenDrift }: { banners: Banner[]; onOpenDrift: () => void }) {
  if (banners.length === 0) return null
  return (
    <div className="space-y-2" data-testid="st-banners">
      {banners.map((banner) => {
        const Icon = SEVERITY_ICON[banner.severity] ?? Info
        return (
          <div
            key={banner.code}
            role={banner.severity === 'error' ? 'alert' : 'status'}
            data-banner={banner.code}
            data-severity={banner.severity}
            className={cn('rounded-md border px-3 py-2 text-xs', SEVERITY_CLASS[banner.severity] ?? SEVERITY_CLASS.info)}
          >
            <div className="flex flex-wrap items-center gap-2">
              <Icon className="size-4 shrink-0" aria-hidden />
              <span className="sr-only">{SEVERITY_LABEL[banner.severity] ?? ''}：</span>
              <span className="min-w-0 flex-1">{banner.message}</span>
              {DRIFT_CODES.has(banner.code) ? (
                <Button size="sm" variant="outline" onClick={onOpenDrift}>
                  查看漂移明细
                </Button>
              ) : null}
            </div>
            {banner.command ? (
              <div className="mt-2">
                <CommandBlock command={banner.command} />
              </div>
            ) : null}
          </div>
        )
      })}
    </div>
  )
}
