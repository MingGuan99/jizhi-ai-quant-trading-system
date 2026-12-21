import { useState, useEffect, useCallback } from 'react'
import { RefreshCw, Plus, Trash2, Play, Clock, Loader2, CalendarClock, Power } from 'lucide-react'
import { toast } from 'sonner'
import { Button } from '@/components/ui/button'
import { Badge } from '@/components/ui/badge'
import { cn } from '@/lib/utils'
import { useConfirm } from '@/hooks/useConfirm'
import { useAppStore } from '@/stores/app'
import {
  getSchedules,
  setScheduleEnabled,
  deleteSchedule,
  triggerSchedule,
} from '../shared/backtestApi'
import type { ScheduledBacktest } from '../shared/backtestApi'
import type { BacktestJob } from '../shared/types'
import { ScheduleCreateForm } from './ScheduleCreateForm'

// 类型上移至 shared/backtestApi.ts（F2 收敛）；此处 re-export 保持既有导入兼容
export type { ScheduledBacktest }
// 20260725 收敛跟进：表单/Cron 校验抽出 ScheduleCreateForm；isCronValid re-export 兼容既有测试
export { isCronValid } from './ScheduleCreateForm'

export interface ScheduledBacktestPanelProps {
  /** C-P3-3: 打开新建表单时从当前回测任务预填 */
  seedJob?: BacktestJob | null
}

// ─── 组件 ─────────────────────────────────────────────────────────────────────

export function ScheduledBacktestPanel({ seedJob = null }: ScheduledBacktestPanelProps) {
  const isAdmin = useAppStore((s) => s.userRole === 'admin')
  const [schedules, setSchedules] = useState<ScheduledBacktest[]>([])
  const [loading, setLoading] = useState(false)
  const [loadError, setLoadError] = useState<string | null>(null)
  const [showForm, setShowForm] = useState(false)
  // I1-109: 触发 in-flight 锁（按 schedule_id）
  const [triggering, setTriggering] = useState<Set<string>>(new Set())
  // R-P2-7 漏网收口：删除确认改用 useConfirm，替代原生 window.confirm
  const { confirm, ConfirmDialog: DeleteConfirmDialog } = useConfirm()

  const load = useCallback(async () => {
    setLoading(true)
    setLoadError(null)
    try {
      const list = await getSchedules()
      setSchedules(list)
    } catch (e) {
      const msg = (e as Error).message
      setLoadError(msg)
      toast.error('加载定时任务失败: ' + msg)
    } finally {
      setLoading(false)
    }
  }, [])

  useEffect(() => {
    load()
    // F-P3-4: 后台标签页暂停轮询，对齐 useBacktestJobLists 的 visibility 门控
    const tick = () => {
      if (typeof document !== 'undefined' && document.visibilityState === 'hidden') return
      void load()
    }
    const t = setInterval(tick, 30000)
    const onVis = () => {
      if (document.visibilityState === 'visible') void load()
    }
    document.addEventListener('visibilitychange', onVis)
    return () => {
      clearInterval(t)
      document.removeEventListener('visibilitychange', onVis)
    }
  }, [load])

  /** 创建成功：关表单 + 重新加载（表单态随卸载自动清空，无需 resetForm） */
  const handleCreated = useCallback(async () => {
    setShowForm(false)
    await load()
  }, [load])

  const handleToggleEnabled = async (schedule: ScheduledBacktest) => {
    if (!isAdmin) {
      toast.error('需要管理员权限')
      return
    }
    const next = !schedule.enabled
    try {
      // 后端仅注册 PUT /api/backtest/schedule/{id} (无 PATCH); 路由把 body 整体
      // **body 传给 scheduler.update(), 该方法仅接受 enabled 字段, 其余字段抛
      // ValueError → 500, 故 body 必须且只能含 enabled.
      const res = await setScheduleEnabled(schedule.schedule_id, next)
      if (!res.ok) {
        toast.error(
          res.status === 403
            ? '状态更新失败：需要管理员权限'
            : `状态更新失败 (${res.status || '网络错误'})`,
        )
        return
      }
      toast.success(next ? '任务已启用' : '任务已禁用')
      await load()
    } catch (e) {
      toast.error('状态更新失败: ' + (e as Error).message)
    }
  }

  const handleDelete = async (scheduleId: string) => {
    if (!isAdmin) {
      toast.error('需要管理员权限')
      return
    }
    const confirmed = await confirm({
      title: '删除定时任务',
      message: '确认删除此定时任务？删除后不再触发。',
      confirmLabel: '删除',
      variant: 'destructive',
    })
    if (!confirmed) return
    try {
      const res = await deleteSchedule(scheduleId)
      if (!res.ok) {
        toast.error(
          res.status === 403
            ? '删除失败：需要管理员权限'
            : `删除失败 (${res.status || '网络错误'})`,
        )
        return
      }
      toast.success('已删除')
      await load()
    } catch (e) {
      toast.error('删除失败: ' + (e as Error).message)
    }
  }

  const handleTrigger = async (scheduleId: string) => {
    if (!isAdmin) {
      toast.error('需要管理员权限')
      return
    }
    // I1-109: in-flight 锁 —— 旧实现仅靠上次加载的 last_run_status 禁用按钮，
    // load 返回前连点可发出多次 triggerSchedule 产生重复运行任务
    if (triggering.has(scheduleId)) return
    setTriggering((prev) => new Set(prev).add(scheduleId))
    try {
      const res = await triggerSchedule(scheduleId)
      if (!res.ok) {
        toast.error(
          res.status === 403
            ? '触发失败：需要管理员权限'
            : `触发失败 (${res.status || '网络错误'})`,
        )
        return
      }
      toast.success('已触发，正在后台运行')
      await load()
      setTimeout(load, 1500)
    } catch (e) {
      toast.error('触发失败: ' + (e as Error).message)
    } finally {
      setTriggering((prev) => {
        const next = new Set(prev)
        next.delete(scheduleId)
        return next
      })
    }
  }

  return (
    <div className="flex h-full flex-col overflow-hidden">
      {/* Header */}
      <div className="flex items-center gap-2 border-b bg-card px-3 py-2">
        <CalendarClock className="h-4 w-4 text-primary" />
        <span className="text-xs font-semibold">定时回测任务</span>
        <Badge variant="secondary" className="text-xs">{schedules.length}</Badge>
        <span className="text-[var(--bt-font-xs)] text-muted-foreground" data-testid="scheduled-research-hint">
          研究任务见研究工作区
        </span>
        {!isAdmin && (
          <span className="text-xs text-muted-foreground" data-testid="scheduled-admin-hint">
            需要管理员权限
          </span>
        )}
        <div className="ml-auto flex items-center gap-1.5">
          <Button variant="outline" size="sm" className="h-7 px-2 text-xs" onClick={load} disabled={loading}>
            {loading ? <Loader2 className="mr-1 h-3 w-3 animate-spin" /> : <RefreshCw className="mr-1 h-3 w-3" />}
            刷新
          </Button>
          <Button
            size="sm"
            className="h-7 px-2 text-xs"
            disabled={!isAdmin}
            title={isAdmin ? undefined : '需要管理员权限'}
            data-testid="scheduled-create-btn"
            onClick={() => {
              if (!isAdmin) return
              // 表单挂载即按 seedJob/动态默认初始化（ScheduleCreateForm 内部完成）
              setShowForm((v) => !v)
            }}
          >
            <Plus className="mr-1 h-3 w-3" />
            新建定时任务
          </Button>
        </div>
      </div>

      {loadError && (
        <div className="border-b bg-destructive/5 px-3 py-2 text-xs text-destructive" data-testid="scheduled-load-error">
          加载失败: {loadError}
        </div>
      )}

      {/* 表单（20260725 收敛跟进：抽出 ScheduleCreateForm；挂载即初始化，卸载即清空） */}
      {showForm && (
        <ScheduleCreateForm
          seedJob={seedJob}
          isAdmin={isAdmin}
          onCreated={handleCreated}
          onCancel={() => setShowForm(false)}
        />
      )}

      {/* 任务列表 */}
      <div className="flex-1 min-h-0 overflow-auto">
        {schedules.length === 0 ? (
          <div className="flex h-full items-center justify-center text-xs text-muted-foreground">
            {loading ? <><Loader2 className="mr-2 h-4 w-4 animate-spin" />加载中…</> : '暂无定时回测任务，点击「新建定时任务」创建'}
          </div>
        ) : (
          <div className="divide-y">
            {schedules.map((s) => (
              <ScheduleRow
                key={s.schedule_id}
                triggering={triggering.has(s.schedule_id)}
                schedule={s}
                isAdmin={isAdmin}
                onToggleEnabled={() => handleToggleEnabled(s)}
                onDelete={() => handleDelete(s.schedule_id)}
                onTrigger={() => handleTrigger(s.schedule_id)}
              />
            ))}
          </div>
        )}
      </div>
      <DeleteConfirmDialog />
    </div>
  )
}

// ─── 单行 ─────────────────────────────────────────────────────────────────────

function ScheduleRow({
  schedule,
  isAdmin,
  onToggleEnabled,
  onDelete,
  onTrigger,
  triggering,
}: {
  schedule: ScheduledBacktest
  isAdmin: boolean
  onToggleEnabled: () => void
  onDelete: () => void
  onTrigger: () => void
  /** I1-109: 本次请求 in-flight 锁（与 last_run_status 分离） */
  triggering?: boolean
}) {
  const status = schedule.last_run_status
  const statusVariant =
    status === 'SUCCESS' ? 'default' :
    status === 'FAILED' ? 'destructive' :
    status === 'RUNNING' ? 'secondary' :
    'outline'
  const statusLabel =
    status === 'SUCCESS' ? '成功' :
    status === 'FAILED' ? '失败' :
    status === 'RUNNING' ? '运行中' :
    '未运行'

  const fmt = (iso: string | null) => {
    if (!iso) return '—'
    try {
      const d = new Date(iso)
      return d.toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
    } catch {
      return iso
    }
  }

  return (
    <div className="px-3 py-2.5 hover:bg-muted/30">
      <div className="flex items-center gap-2">
        <Clock className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
        <span className="text-xs font-semibold">{schedule.name}</span>
        <code className="rounded bg-muted px-1.5 py-0.5 font-mono text-xs">{schedule.cron_expression}</code>
        <Badge variant={statusVariant} className="text-xs">{statusLabel}</Badge>
        <Badge variant={schedule.enabled ? 'success' : 'outline'} className="text-xs">
          {schedule.enabled ? '已启用' : '已禁用'}
        </Badge>
        <span className="text-xs text-muted-foreground">已跑 {schedule.run_count} 次</span>
        <div className="ml-auto flex items-center gap-1">
          <Button
            variant="ghost"
            size="sm"
            className="h-7 px-2 text-xs"
            onClick={onToggleEnabled}
            disabled={!isAdmin}
            title={isAdmin ? (schedule.enabled ? '禁用任务' : '启用任务') : '需要管理员权限'}
          >
            <Power className={cn('h-3 w-3', schedule.enabled ? 'text-success' : 'text-muted-foreground')} />
            {schedule.enabled ? '禁用' : '启用'}
          </Button>
          <Button
            variant="ghost"
            size="sm"
            className="h-7 px-2 text-xs"
            onClick={onTrigger}
            disabled={!isAdmin || status === 'RUNNING' || triggering === true}
            title={isAdmin ? '立即触发一次' : '需要管理员权限'}
          >
            {status === 'RUNNING' ? <Loader2 className="h-3 w-3 animate-spin" /> : <Play className="h-3 w-3" />}
            触发
          </Button>
          <Button
            variant="ghost"
            size="sm"
            className="h-7 px-2 text-xs text-destructive"
            onClick={onDelete}
            disabled={!isAdmin}
            title={isAdmin ? '删除' : '需要管理员权限'}
          >
            <Trash2 className="h-3 w-3" />
          </Button>
        </div>
      </div>
      <div className="mt-1.5 grid grid-cols-2 gap-x-3 gap-y-0.5 text-xs text-muted-foreground md:grid-cols-4">
        <div>策略: <code className="font-mono">{String(schedule.backtest_config?.strategy_id ?? '—')}</code></div>
        <div>标的: <code className="font-mono">{String(schedule.backtest_config?.symbol ?? '—')}</code></div>
        <div>下次触发: <span className="font-mono">{fmt(schedule.next_run_at)}</span></div>
        <div>上次运行: <span className="font-mono">{fmt(schedule.last_run_at)}</span></div>
      </div>
      {schedule.last_error && (
        <div className={cn('mt-1.5 rounded bg-destructive/5 px-2 py-1 text-xs text-destructive')}>
          错误: {schedule.last_error}
        </div>
      )}
      {schedule.last_run_job_id && (
        <div className="mt-1 text-xs text-muted-foreground">
          上次 job_id: <code className="font-mono">{schedule.last_run_job_id}</code>
        </div>
      )}
    </div>
  )
}
