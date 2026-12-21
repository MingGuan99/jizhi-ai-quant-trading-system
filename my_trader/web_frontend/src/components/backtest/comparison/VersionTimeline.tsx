import { useState, useMemo } from 'react'
import { GitBranch, Check, ChevronRight, Clock, Hash, AlertCircle } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { cn } from '@/lib/utils'
import type { BacktestJob } from '../shared/types'

interface VersionTimelineProps {
  jobs: BacktestJob[]
  strategyId: string
  onSelectJobs: (jobIds: string[]) => void
}

function formatTimestamp(ts: number) {
  // I1-097: 后端 created_at 已是毫秒（int(time.time()*1000)），旧 *1000 放大
  // 到约公元 5.5 万年；排序用原始值仍正确，仅展示错乱
  return new Date(ts).toLocaleString('zh-CN', { timeZone: 'Asia/Shanghai',
    month: 'short',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
  })
}

export function VersionTimeline({ jobs, strategyId, onSelectJobs }: VersionTimelineProps) {
  const [selectedIds, setSelectedIds] = useState<string[]>([])
  const [showAll, setShowAll] = useState(false)

  const strategyJobs = useMemo(() => {
    return jobs
      .filter(j => j.strategy_id === strategyId)
      .sort((a, b) => (b.created_at ?? 0) - (a.created_at ?? 0))
  }, [jobs, strategyId])

  const groupedByCommit = useMemo(() => {
    const groups: Record<string, BacktestJob[]> = {}
    strategyJobs.forEach(job => {
      const key = job.strategy_commit_sha ?? 'unknown'
      if (!groups[key]) groups[key] = []
      groups[key].push(job)
    })
    return Object.entries(groups).map(([sha, js]) => ({
      sha,
      jobs: js.sort((a, b) => (b.created_at ?? 0) - (a.created_at ?? 0)),
    }))
  }, [strategyJobs])

  const displayGroups = showAll ? groupedByCommit : groupedByCommit.slice(0, 5)

  const handleSelect = (jobId: string) => {
    const newIds = selectedIds.includes(jobId)
      ? selectedIds.filter(id => id !== jobId)
      : [...selectedIds, jobId]
    setSelectedIds(newIds)
    onSelectJobs(newIds)
  }

  const handleSelectAll = () => {
    const allIds = strategyJobs.map(j => j.job_id)
    setSelectedIds(allIds)
    onSelectJobs(allIds)
  }

  const handleClear = () => {
    setSelectedIds([])
    onSelectJobs([])
  }

  if (strategyJobs.length === 0) {
    return null
  }

  return (
    <Card>
      <CardHeader className="flex items-center justify-between pb-2">
        <CardTitle className="text-sm font-semibold flex items-center gap-2">
          <GitBranch className="h-4 w-4" />
          策略版本时间线
        </CardTitle>
        <div className="flex items-center gap-2">
          {selectedIds.length > 0 && (
            <>
              <Badge variant="outline">{selectedIds.length} 已选</Badge>
              <Button variant="ghost" size="sm" onClick={handleClear} className="h-7 text-xs">
                清空
              </Button>
            </>
          )}
          <Button variant="ghost" size="sm" onClick={handleSelectAll} className="h-7 text-xs">
            全选
          </Button>
        </div>
      </CardHeader>
      <CardContent>
        <div className="space-y-3">
          {displayGroups.map(({ sha, jobs: commitJobs }) => (
            <div key={sha} className="relative pl-4 border-l-2 border-muted">
              <div className="absolute left-[-6px] top-0 w-3 h-3 rounded-full bg-primary" />
              
              <div className="flex items-center gap-2 mb-2">
                <Hash className="h-3 w-3 text-muted-foreground" />
                <code className="text-xs font-mono text-primary">{sha === 'unknown' ? '未追踪' : sha.slice(0, 7)}</code>
                {sha !== 'unknown' && (
                  <span className="text-[var(--bt-font-xs)] text-muted-foreground">
                    ({sha.slice(7, 16)})
                  </span>
                )}
              </div>

              <div className="space-y-1">
                {commitJobs.map((job) => (
                  <div
                    key={job.job_id}
                    className={cn(
                      'flex items-center gap-3 p-2 rounded-md cursor-pointer transition-colors',
                      selectedIds.includes(job.job_id)
                        ? 'bg-primary/10 ring-1 ring-primary'
                        : 'hover:bg-muted/50'
                    )}
                    role="button"
                    tabIndex={0}
                    aria-pressed={selectedIds.includes(job.job_id)}
                    onClick={() => handleSelect(job.job_id)}
                    onKeyDown={(e) => {
                      if (e.key === 'Enter' || e.key === ' ') {
                        e.preventDefault()
                        handleSelect(job.job_id)
                      }
                    }}
                  >
                    <div className={cn(
                      'w-5 h-5 rounded-full flex items-center justify-center border-2',
                      selectedIds.includes(job.job_id)
                        ? 'bg-primary border-primary'
                        : 'border-muted-foreground/30'
                    )}>
                      {selectedIds.includes(job.job_id) && (
                        <Check className="h-3 w-3 text-white" />
                      )}
                    </div>
                    
                    <div className="flex-1 min-w-0">
                      <div className="flex items-center gap-2">
                        <span className="text-sm font-medium truncate">
                          {job.symbol || '未知标的'}
                        </span>
                        <Badge variant="outline" className="text-[var(--bt-font-xs)]">
                          {job.status}
                        </Badge>
                      </div>
                      <div className="flex items-center gap-3 text-xs text-muted-foreground">
                        <span className="flex items-center gap-1">
                          <Clock className="h-3 w-3" />
                          {formatTimestamp(job.created_at ?? 0)}
                        </span>
                        {job.query_snapshot_hash && (
                          <span className="flex items-center gap-1">
                            <Hash className="h-3 w-3" />
                            查询:{job.query_snapshot_hash.slice(0, 7)}
                          </span>
                        )}
                        {job.content_snapshot_hash && (
                          <span className="flex items-center gap-1">
                            <Hash className="h-3 w-3" />
                            内容:{job.content_snapshot_hash.slice(0, 7)}
                          </span>
                        )}
                        {job.manifest_hash && (
                          <span className="flex items-center gap-1">
                            <Hash className="h-3 w-3" />
                            清单:{job.manifest_hash.slice(0, 7)}
                          </span>
                        )}
                        {job.status === 'FAILED' && (
                          <span className="flex items-center gap-1 text-destructive">
                            <AlertCircle className="h-3 w-3" />
                            失败
                          </span>
                        )}
                      </div>
                    </div>

                    <ChevronRight className="h-4 w-4 text-muted-foreground" />
                  </div>
                ))}
              </div>
            </div>
          ))}
        </div>

        {groupedByCommit.length > 5 && !showAll && (
          <div className="mt-3 text-center">
            <Button variant="ghost" size="sm" onClick={() => setShowAll(true)} className="text-xs">
              显示全部 {groupedByCommit.length} 个版本
            </Button>
          </div>
        )}
      </CardContent>
    </Card>
  )
}
