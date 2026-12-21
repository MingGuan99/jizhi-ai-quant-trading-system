import { useState } from 'react'
import { RefreshCw } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { DecisionDailyCard } from './DecisionDailyCard'
import { SLevelCard } from './SLevelCard'

/** 独立阅读页：工具栏固定，正文独占可用空间与滚动区域。 */
export function IntelReadingView({ kind = 'daily' }: { kind?: 'daily' | 'policy' }) {
  const [revision, setRevision] = useState(0)
  return (
    <section className="flex h-full min-h-0 w-full flex-col overflow-hidden" aria-label={kind === 'daily' ? '决策日报阅读页' : '政策快讯阅读页'}>
      <header className="flex shrink-0 items-center justify-between border-b bg-card px-6 py-3">
        <span className="text-sm text-muted-foreground">{kind === 'daily' ? '完整报告 · 每分钟自动更新' : '最新政策事件 · 每分钟自动更新'}</span>
        <Button variant="outline" onClick={() => setRevision(v => v + 1)}><RefreshCw className="mr-2 h-4 w-4" />刷新</Button>
      </header>
      <div className="min-h-0 flex-1 overflow-y-auto p-6" key={`${kind}-${revision}`}>
        {kind === 'daily' ? <DecisionDailyCard fullPage /> : <SLevelCard fullPage />}
      </div>
    </section>
  )
}
