import {
  CheckSquare,
  ChevronDown,
  ChevronRight,
  Copy,
  Copy as Clone,
  FileText,
  Folder,
  FolderMinus,
  Plus,
  Tags,
  Trash2,
  X,
  Check,
} from 'lucide-react'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { writeClipboardText } from '@/lib/clipboard'
import { Input } from '@/components/ui/input'
import {
  ContextMenu,
  ContextMenuContent,
  ContextMenuItem,
  ContextMenuSeparator,
  ContextMenuSub,
  ContextMenuSubContent,
  ContextMenuSubTrigger,
  ContextMenuTrigger,
} from '@/components/ui/context-menu'
import { manifestLabel } from '../shared/backtestManifest'
import { cn } from '@/lib/utils'
import { ProgressBar } from '../shared/ProgressBar'
import { LS_JOB_TAGS } from '../shared/storageKeys'
import { safeParseRecord } from '../shared/safeJsonParse'
import type { BacktestExperiment, BacktestJob } from '../shared/types'
import { resolveStatus, type VirtualItem } from './experimentTreeTypes'

/** I1-206 (2026-08-17 二轮盲核): 树级一次读取本机已存标签 —— 旧实现每行渲染
 * 各自 localStorage.getItem + JSON.parse（大树×高频重渲染 = 重复同步磁盘 I/O）。
 * 由 ExperimentTree 在 handlers 工厂内调用一次，经 localJobTags 传入行渲染。 */
export function readLocalJobTagsMap(): Map<string, string[]> {
  const { value } = safeParseRecord(localStorage.getItem(LS_JOB_TAGS), {})
  const map = new Map<string, string[]>()
  for (const [k, v] of Object.entries(value)) {
    if (Array.isArray(v) && v.every((t) => typeof t === 'string')) map.set(k, v as string[])
  }
  return map
}

export interface JobTreeItemHandlers {
  expandedFolders: Set<string>
  compareMode: boolean
  selected: Set<string>
  activeJob: string | null
  focusedJobId: string | null
  experiments: BacktestExperiment[]
  editingTagsJobId: string | null
  editingTags: string[]
  newTag: string
  onToggleFolder: (key: string) => void
  onShowNewExpInput: () => void
  onDeleteExperiment: (id: string) => void
  onSelectJob: (jobId: string) => void
  onSetFocusedJobId: (id: string) => void
  onToggleSelect: (jobId: string) => void
  onSetCompareMode: (v: boolean) => void
  onAddToCompare: (jobId: string) => void
  onCloneJob: (job: BacktestJob) => void
  onCancelJob?: (jobId: string) => void
  /** @deprecated 请用 onCancelJob */
  onDeleteJob?: (jobId: string) => void
  onAssignToExperiment?: (jobId: string, experimentId: string) => void
  /** 任务 9: 移出实验组 — 点击后由 ExperimentTree 弹 ConfirmDialog 确认, 确认后才调 DELETE 端点 */
  onRequestRemoveFromExperiment?: (jobId: string, experimentId: string) => void
  /** 任务 9: 当前用户是否有移出权限（admin）；viewer 时子菜单项禁用并提示需管理员权限 */
  canRemoveFromExperiment?: boolean
  onStartEditTags: (jobId: string) => void
  onSetNewTag: (v: string) => void
  onAddEditingTag: (tag: string) => void
  onRemoveEditingTag: (tag: string) => void
  onSaveTags: (jobId: string) => void
  /** I1-206: 树级一次读取的本地标签表（每行渲染不再各自读 localStorage） */
  localJobTags?: ReadonlyMap<string, string[]>
}

/** 渲染虚拟列表单项（header / empty / job） */
export function renderVirtualItem(item: VirtualItem, h: JobTreeItemHandlers) {
  if (item.type === 'header') {
    if (item.folderKey === 'unassigned') {
      return (
        <div
          className="flex items-center gap-1 rounded-sm px-2 py-1 text-xs font-medium cursor-pointer hover:bg-accent"
          onClick={() => h.onToggleFolder(item.folderKey)}
          role="treeitem"
          aria-expanded={h.expandedFolders.has(item.folderKey)}
          aria-level={1}
        >
          {h.expandedFolders.has(item.folderKey) ? (
            <ChevronDown className="h-3 w-3 shrink-0" />
          ) : (
            <ChevronRight className="h-3 w-3 shrink-0" />
          )}
          <Folder className="h-3 w-3 shrink-0 text-muted-foreground" />
          <span>{item.label}</span>
          <span className="text-[var(--bt-font-sm)] text-muted-foreground ml-auto">{item.count}</span>
        </div>
      )
    }
    if (item.folderKey === '__experiments__') {
      return (
        <div className="flex items-center justify-between px-2 py-1">
          <span className="text-xs font-medium">{item.label}</span>
          <Button
            variant="ghost"
            size="sm"
            className="h-5 w-5 p-0"
            onClick={h.onShowNewExpInput}
            aria-label="新建实验"
          >
            <Plus className="h-3 w-3" />
          </Button>
        </div>
      )
    }
    return (
      <div
        className="flex items-center gap-1 rounded-sm px-2 py-1 text-xs cursor-pointer hover:bg-accent"
        onClick={() => h.onToggleFolder(item.folderKey)}
        role="treeitem"
        aria-expanded={h.expandedFolders.has(item.folderKey)}
        aria-level={2}
      >
        {h.expandedFolders.has(item.folderKey) ? (
          <ChevronDown className="h-3 w-3 shrink-0" />
        ) : (
          <ChevronRight className="h-3 w-3 shrink-0" />
        )}
        <Folder className="h-3 w-3 shrink-0 text-muted-foreground" />
        <span className="truncate flex-1">{item.label}</span>
        <span className="text-[var(--bt-font-sm)] text-muted-foreground shrink-0">{item.count}</span>
        <button
          className="text-muted-foreground hover:text-destructive shrink-0"
          onClick={(e) => {
            e.stopPropagation()
            h.onDeleteExperiment(item.folderKey)
          }}
          aria-label={`删除实验 ${item.label}`}
        >
          <X className="h-3 w-3" />
        </button>
      </div>
    )
  }

  if (item.type === 'empty') {
    return <p className="px-2 py-1 text-[var(--bt-font-sm)] text-muted-foreground">{item.text}</p>
  }

  const job = item.job
  const st = resolveStatus(job.status)
  const shortId = job.job_id.length > 12 ? `${job.job_id.slice(0, 12)}...` : job.job_id
  const isCancellable = job.status === 'RUNNING' || job.status === 'PENDING' || job.status === 'PAUSED' || job.status === 'RESUMED'
  const onJobRemove = h.onCancelJob ?? h.onDeleteJob
  // 任务 9: 属于实验组的任务才出现「移出实验组」入口（一个任务可同时属于多个实验组）
  const containingExperiments = h.experiments.filter((exp) => exp.job_ids.includes(job.job_id))

  return (
    <div>
      <ContextMenu>
        <ContextMenuTrigger asChild>
          <div
            className={cn(
              'flex items-center gap-1 rounded-sm px-2 py-1 text-[var(--bt-font-base)] cursor-pointer transition-colors',
              h.activeJob === job.job_id ? 'bg-primary/10 text-primary' : 'hover:bg-accent',
              h.focusedJobId === job.job_id && 'ring-1 ring-primary/60',
            )}
            data-job-id={job.job_id}
            onClick={() => {
              h.onSetFocusedJobId(job.job_id)
              h.onSelectJob(job.job_id)
            }}
            role="treeitem"
            aria-level={3}
            aria-selected={h.compareMode ? h.selected.has(job.job_id) : h.activeJob === job.job_id}
            aria-label={`${job.strategy_id} ${job.symbol} ${st.label}`}
          >
            {h.compareMode && (
              <CheckSquare
                className={cn(
                  'h-3 w-3 shrink-0 cursor-pointer',
                  h.selected.has(job.job_id) ? 'text-primary' : 'text-muted-foreground',
                )}
                onClick={(e) => {
                  e.stopPropagation()
                  h.onToggleSelect(job.job_id)
                }}
              />
            )}
            <FileText className="h-3 w-3 shrink-0 text-muted-foreground" />
            <span className="truncate flex-1" title={`${job.strategy_id} · ${manifestLabel(job)}`}>
              {job.strategy_id}
            </span>
            {/* I1-080: 合并 localStorage 已存标签（saveTags 只写本机存储，
                旧实现显示侧永读不到，标签「保存后消失」）。I1-206: 标签表由
                树级一次读取后经 handlers 传入，每行渲染不再读 localStorage。 */}
            {(() => {
              const localTags = h.localJobTags?.get(job.job_id) ?? []
              const all = [...(job.tags ?? []), ...localTags.filter((t) => !(job.tags ?? []).includes(t))]
              if (all.length === 0) return null
              return (
                <div className="flex items-center gap-0.5 shrink-0">
                  {all.slice(0, 3).map((tag) => (
                    <Badge key={tag} variant="secondary" className="h-4 px-1 text-[var(--bt-font-xs)]">
                      {tag}
                    </Badge>
                  ))}
                  {all.length > 3 && (
                    <span className="text-[var(--bt-font-xs)] text-muted-foreground">
                      +{all.length - 3}
                    </span>
                  )}
                </div>
              )
            })()}
            <Badge variant={st.variant} className="shrink-0">
              {st.label}
            </Badge>
            <span className="text-[var(--bt-font-sm)] text-muted-foreground shrink-0">{job.symbol}</span>
            <span
              className="text-[var(--bt-font-sm)] text-muted-foreground font-mono shrink-0"
              title={job.job_id}
            >
              {shortId}
            </span>
            <button
              type="button"
              className="h-5 w-5 flex items-center justify-center text-muted-foreground hover:text-primary shrink-0"
              onClick={(e) => {
                e.stopPropagation()
                h.onCloneJob(job)
              }}
              title="复制回测"
              aria-label="复制回测"
            >
              <Clone className="h-3 w-3" />
            </button>
          </div>
        </ContextMenuTrigger>
        <ContextMenuContent>
          <ContextMenuItem onSelect={() => h.onSelectJob(job.job_id)}>
            <FileText className="mr-2 h-3 w-3" />
            选中查看
          </ContextMenuItem>
          <ContextMenuItem onSelect={() => h.onAddToCompare(job.job_id)}>
            <CheckSquare className="mr-2 h-3 w-3" />
            加入对比
          </ContextMenuItem>
          <ContextMenuItem
            onSelect={() => {
              void writeClipboardText(job.job_id)
            }}
          >
            <Copy className="mr-2 h-3 w-3" />
            复制任务 ID
          </ContextMenuItem>
          <ContextMenuItem onSelect={() => h.onCloneJob(job)}>
            <Clone className="mr-2 h-3 w-3" />
            克隆回测
          </ContextMenuItem>
          <ContextMenuItem onSelect={() => h.onStartEditTags(job.job_id)}>
            <Tags className="mr-2 h-3 w-3" />
            管理标签
          </ContextMenuItem>
          {h.onAssignToExperiment && (
            <ContextMenuSub>
              <ContextMenuSubTrigger>
                <Folder className="mr-2 h-3 w-3" />
                加入实验
              </ContextMenuSubTrigger>
              <ContextMenuSubContent>
                {h.experiments.length === 0 ? (
                  <ContextMenuItem disabled>暂无实验</ContextMenuItem>
                ) : (
                  h.experiments.map((exp) => (
                    <ContextMenuItem
                      key={exp.id}
                      onSelect={() => h.onAssignToExperiment?.(job.job_id, exp.id)}
                    >
                      {exp.name}
                    </ContextMenuItem>
                  ))
                )}
              </ContextMenuSubContent>
            </ContextMenuSub>
          )}
          {/* 任务 9: 移出实验组 — 与「加入实验」同一子菜单风格；仅当任务已属于至少一个实验组时出现 */}
          {h.onRequestRemoveFromExperiment && containingExperiments.length > 0 && (
            <ContextMenuSub>
              <ContextMenuSubTrigger>
                <FolderMinus className="mr-2 h-3 w-3" />
                移出实验组
              </ContextMenuSubTrigger>
              <ContextMenuSubContent>
                {containingExperiments.map((exp) => (
                  <ContextMenuItem
                    key={exp.id}
                    disabled={!h.canRemoveFromExperiment}
                    title={h.canRemoveFromExperiment ? undefined : '需要管理员权限'}
                    onSelect={() => {
                      if (h.canRemoveFromExperiment) {
                        h.onRequestRemoveFromExperiment?.(job.job_id, exp.id)
                      }
                    }}
                  >
                    {exp.name}
                  </ContextMenuItem>
                ))}
              </ContextMenuSubContent>
            </ContextMenuSub>
          )}
          {onJobRemove && (
            <>
              <ContextMenuSeparator />
              <ContextMenuItem
                className="text-destructive focus:text-destructive"
                onSelect={() => onJobRemove(job.job_id)}
              >
                <Trash2 className="mr-2 h-3 w-3" />
                {isCancellable ? '取消任务' : '删除任务'}
              </ContextMenuItem>
            </>
          )}
        </ContextMenuContent>
      </ContextMenu>
      <p title={manifestLabel(job)} className="truncate px-2 text-xs text-muted-foreground">{manifestLabel(job)}</p>
      {job.status === 'RUNNING' && (
        <div className="ml-4 mr-2">
          <ProgressBar progress={job.progress} />
        </div>
      )}
      {h.editingTagsJobId === job.job_id && (
        <div className="ml-4 mr-2 mb-1">
          <div className="rounded border border-input bg-background p-2">
            {/* C-P3-2: 标签仅 localStorage，明示「仅本机」 */}
            <div className="mb-1.5 flex items-center justify-between text-[var(--bt-font-xs)] text-muted-foreground">
              <span>标签</span>
              <span title="仅保存在本机浏览器 / 桌面本地存储">仅本机</span>
            </div>
            <div className="flex items-center gap-1 mb-2">
              <Input
                className="h-6 text-xs flex-1"
                placeholder="输入标签..."
                value={h.newTag}
                onChange={(e) => h.onSetNewTag(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === 'Enter' && h.newTag.trim()) {
                    const tag = h.newTag.trim()
                    h.onAddEditingTag(tag)
                    h.onSetNewTag('')
                  }
                }}
                autoFocus
              />
              <Button
                variant="ghost"
                size="icon"
                className="h-6 w-6"
                aria-label="保存标签"
                title="保存标签"
                onClick={() => h.onSaveTags(job.job_id)}
              >
                {/* I1-092: 保存动作用 ✓ 而非 X（旧 X 图标语义误导且无标注） */}
                <Check className="h-3 w-3" />
              </Button>
            </div>
            <div className="flex flex-wrap gap-1">
              {h.editingTags.map((tag) => (
                <Badge key={tag} variant="secondary" className="h-5 px-2 text-xs">
                  {tag}
                  <button
                    className="ml-1 hover:text-destructive"
                    onClick={() => h.onRemoveEditingTag(tag)}
                  >
                    <X className="h-2 w-2" />
                  </button>
                </Badge>
              ))}
            </div>
          </div>
        </div>
      )}
    </div>
  )
}
