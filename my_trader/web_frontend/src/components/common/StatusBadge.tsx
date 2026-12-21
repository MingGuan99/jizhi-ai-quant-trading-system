import { Badge } from '@/components/ui/badge'
import { cn } from '@/lib/utils'
import { getStatusVariant, getStatusLabel } from './StatusBadge.helpers'

/**
 * 全局状态徽章 —— 把全仓重复的 status → Badge variant 映射收敛成一张表。
 *
 * 涵盖
 *   - 订单状态：NEW / SUBMITTED / ACCEPTED / REJECTED / CANCELED / CANCELLED /
 *               PARTIALLY_FILLED / FILLED / EXPIRED
 *   - 策略状态：RUNNING / PAUSED / STOPPED / ERROR
 *   - 任务/回测状态：DONE / FAILED / PENDING
 *
 * 未知 status 回落到 ``secondary`` variant，原文展示。调用方有专属中文 label
 * 时通过 ``label`` prop 覆盖（如 ``OrdersView`` 用 ``statusLabel(o.status)``）。
 *
 * variant/label 映射表见 ``StatusBadge.helpers.ts``。
 */

export interface StatusBadgeProps {
  status: string
  /** 覆盖默认中文 label（例如调用方已有专属映射） */
  label?: string
  className?: string
}

export function StatusBadge({ status, label, className }: StatusBadgeProps) {
  return (
    <Badge variant={getStatusVariant(status)} className={cn(className)}>
      {label ?? getStatusLabel(status)}
    </Badge>
  )
}
