/**
 * PoolTableSkeleton.tsx —— 池成分表加载骨架屏
 *
 * SPEC `docs/股票池界面前端优化设计_SPEC_20260918.md` §4.4。
 *
 * 红线：
 *  - 复用 `poolColumns.ts` 的同一份列定义与 `poolGridTemplate()`，**禁止第二份列宽**。
 *  - 只替换表格体；表头与工具栏由调用方真实渲染。
 */

import { useRowDensity } from '@/contexts/row-density.hooks'
import { cn } from '@/lib/utils'
import { poolGridTemplate, POOL_COLUMNS_FULL, type PoolColumnDef } from './poolColumns'

export function PoolTableSkeleton({
  rows = 20,
  columns = POOL_COLUMNS_FULL,
}: {
  rows?: number
  columns?: PoolColumnDef[]
}) {
  const { rowPaddingClass, headerPaddingClass } = useRowDensity()
  const template = poolGridTemplate(columns)
  return (
    <div
      className="flex h-full min-h-0 flex-col"
      data-testid="pool-table-skeleton"
      data-columns={columns.length}
      aria-busy="true"
      aria-label="成分表加载中"
    >
      <div
        className={cn('grid gap-2 border-b px-3 text-[11px] text-muted-foreground', headerPaddingClass)}
        style={{ gridTemplateColumns: template }}
      >
        {columns.map((c) => (
          <span key={c.key}>{c.label}</span>
        ))}
      </div>
      <div className="min-h-0 flex-1 overflow-hidden">
        {Array.from({ length: rows }, (_, i) => (
          <div
            key={i}
            data-testid="pool-skeleton-row"
            className={cn('grid gap-2 px-3', rowPaddingClass)}
            style={{ gridTemplateColumns: template }}
          >
            {columns.map((c) => (
              <span
                key={c.key}
                className="block h-3 animate-pulse rounded bg-muted/60"
                style={{ width: c.key === 'name' || c.key === 'reason' ? '70%' : '80%' }}
              />
            ))}
          </div>
        ))}
      </div>
    </div>
  )
}
