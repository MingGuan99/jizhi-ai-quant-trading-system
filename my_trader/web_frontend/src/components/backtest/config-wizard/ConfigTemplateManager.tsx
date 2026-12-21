import { useState, useCallback, useMemo, useEffect, useRef } from 'react'
import { Trash2, Save, Bookmark, RotateCcw, GitCompare, Upload, Download, Play, FileDiff, Search, Tag, Share2 } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Select } from '@/components/ui/select'

import { toast } from 'sonner'
import { writeClipboardText } from '@/lib/clipboard'
import { saveBlobPreferDialog } from '@/lib/export'
import type { BacktestDraft, BacktestSnapshotFingerprints } from '../shared/types'
import { LS_TEMPLATES } from '../shared/storageKeys'
const DEFAULT_CATEGORIES = ['常用', '策略研究', '参数优化', '回测对比', '其他'] as const

interface ConfigTemplate {
  id: string
  name: string
  draft: BacktestDraft
  created_at: number
  version?: number
  strategy_commit_sha?: string
  query_snapshot_hash?: string
  content_snapshot_hash?: string
  manifest_hash?: string
  category?: typeof DEFAULT_CATEGORIES[number]
}

function loadTemplates(): ConfigTemplate[] {
  try {
    const raw = localStorage.getItem(LS_TEMPLATES)
    if (!raw) return []
    const parsed: unknown = JSON.parse(raw)
    if (!Array.isArray(parsed)) return []
    // I1-042: 过滤畸形条目（旧版本/手工改 LS 产生的缺 draft 条目会在搜索
    // t.draft.strategy_id.toLowerCase() 时 TypeError 崩掉整个模板管理器）。
    // I1-247 (2026-08-17 盲核): 形状校验补非字符串字段 —— strategy_id/symbol
    // 被手工改成数字时 `?.` 守卫拦不住 toLowerCase TypeError
    return parsed.filter(
      (t): t is ConfigTemplate =>
        !!t && typeof t === 'object'
        && typeof (t as ConfigTemplate).name === 'string'
        && !!(t as ConfigTemplate).draft
        && typeof (t as ConfigTemplate).draft === 'object'
        && typeof (t as ConfigTemplate).draft.strategy_id === 'string'
        && typeof (t as ConfigTemplate).draft.symbol === 'string',
    )
  } catch {
    return []
  }
}

function saveTemplates(templates: ConfigTemplate[]): boolean {
  // I1-051: 返回持久化结果 —— 隐身模式/配额满时保存失败但用户收到成功提示
  try {
    localStorage.setItem(LS_TEMPLATES, JSON.stringify(templates))
    return true
  } catch {
    return false
  }
}

interface ConfigTemplateManagerProps {
  draft?: BacktestDraft
  onApply?: (draft: BacktestDraft) => void
  onSave?: (name: string, draft: BacktestDraft, version?: number) => void
  strategyCommitSha?: string
  snapshotFingerprints?: BacktestSnapshotFingerprints
  querySnapshotHash?: string
  contentSnapshotHash?: string
  manifestHash?: string
  onRerun?: (draft: BacktestDraft) => Promise<void> | void
  onDiff?: (templateDraft: BacktestDraft) => void
}

export function ConfigTemplateManager({ draft, onApply, onSave, strategyCommitSha, snapshotFingerprints, querySnapshotHash, contentSnapshotHash, manifestHash, onRerun, onDiff }: ConfigTemplateManagerProps) {
  const [templates, setTemplates] = useState<ConfigTemplate[]>(loadTemplates)
  const [saveName, setSaveName] = useState('')
  const [saveCategory, setSaveCategory] = useState<typeof DEFAULT_CATEGORIES[number]>('常用')
  const [saving, setSaving] = useState(false)
  const [searchTerm, setSearchTerm] = useState('')
  const [selectedCategory, setSelectedCategory] = useState('all')
  const fileInputRef = useRef<HTMLInputElement>(null)

  useEffect(() => {
    const handler = () => setTemplates(loadTemplates())
    window.addEventListener('bt-templates-changed', handler)
    return () => window.removeEventListener('bt-templates-changed', handler)
  }, [])

  const handleApply = useCallback(
    (t: ConfigTemplate) => {
      if (onApply) onApply(t.draft)
    },
    [onApply],
  )

  const handleImportFile = useCallback(() => {
    fileInputRef.current?.click()
  }, [])

  const handleFileChange = useCallback(
    (e: React.ChangeEvent<HTMLInputElement>) => {
      const file = e.target.files?.[0]
      if (!file) return
      const reader = new FileReader()
      reader.onload = (ev) => {
        try {
          const json = JSON.parse(ev.target?.result as string)
          const draft = json.draft ?? json
          if (draft && typeof draft.symbol === 'string' && typeof draft.strategy_id === 'string') {
            if (onApply) onApply(draft as BacktestDraft)
            toast.success('已导入配置')
          } else {
            toast.error('文件格式不正确：缺少 symbol 或 strategy_id')
          }
        } catch {
          toast.error('文件解析失败：不是有效的 JSON')
        }
      }
      reader.readAsText(file)
      e.target.value = ''
    },
    [onApply],
  )

  // I1-051: 删除需二次确认（旧实现一次点击即删，无撤销）
  const [pendingDeleteId, setPendingDeleteId] = useState<string | null>(null)
  const [confirmDeleteTimer, setConfirmDeleteTimer] = useState<number | null>(null)

  const handleDelete = useCallback((id: string) => {
    if (pendingDeleteId !== id) {
      setPendingDeleteId(id)
      // 3 秒内再次点击同一删除按钮才真正执行（轻量双段确认）
      const timer = window.setTimeout(() => setPendingDeleteId(null), 3000)
      setConfirmDeleteTimer((prev) => { if (prev) window.clearTimeout(prev); return timer })
      return
    }
    if (confirmDeleteTimer) window.clearTimeout(confirmDeleteTimer)
    setPendingDeleteId(null)
    setConfirmDeleteTimer(null)
    setTemplates((prev) => {
      const next = prev.filter((t) => t.id !== id)
      saveTemplates(next)
      return next
    })
  }, [pendingDeleteId, confirmDeleteTimer])

  const handleSave = useCallback(() => {
    const name = saveName.trim()
    if (!name || !draft) return
    setSaving(true)
    try {
      const existing = templates.find((t) => t.name === name)
      const version = existing ? (existing.version ?? 0) + 1 : 1
      const newTemplate: ConfigTemplate = {
        id: crypto.randomUUID?.() ?? `${Date.now()}-${Math.random().toString(36).slice(2, 9)}`,
        name,
        draft: { ...draft },
        created_at: Date.now(),
        version,
        strategy_commit_sha: strategyCommitSha,
        query_snapshot_hash: querySnapshotHash ?? snapshotFingerprints?.query_snapshot_hash,
        content_snapshot_hash: contentSnapshotHash ?? snapshotFingerprints?.content_snapshot_hash,
        manifest_hash: manifestHash ?? snapshotFingerprints?.manifest_hash,
        category: saveCategory,
      }
      const saved = saveTemplates([newTemplate, ...templates.filter((t) => t.name !== name)])
      setTemplates((prev) => [newTemplate, ...prev.filter((t) => t.name !== name)])
      setSaveName('')
      // I1-051: 持久化失败据实提示（旧实现隐身模式/配额满仍报「已保存」）
      if (saved) {
        onSave?.(name, draft, version)
      } else {
        toast.error('模板保存失败：本地存储不可用（隐身模式或存储配额已满）')
      }
    } finally {
      setSaving(false)
    }
  }, [saveName, draft, onSave, templates, strategyCommitSha, snapshotFingerprints, querySnapshotHash, contentSnapshotHash, manifestHash, saveCategory])

  const handleKeyDown = useCallback(
    (e: React.KeyboardEvent<HTMLInputElement>) => {
      if (e.key === 'Enter') {
        e.preventDefault()
        handleSave()
      }
    },
    [handleSave],
  )

  const handleShare = useCallback((t: ConfigTemplate) => {
    const payload = JSON.stringify(t, null, 2)
    const copyFallback = () => {
      void writeClipboardText(payload).then((ok) => {
        if (ok) toast.success('模板配置已复制到剪贴板')
      })
    }
    try {
      const shareData = {
        name: t.name,
        text: `回测配置模板: ${t.name}\n策略: ${t.draft.strategy_id}\n标的: ${t.draft.symbol}`,
      }
      if (navigator.share) {
        // I1-051: 用户取消分享（AbortError）不应触发剪贴板兜底 —— 仅真实失败才兜底
        navigator.share(shareData).catch((err: unknown) => {
          if (err instanceof DOMException && err.name === 'AbortError') return
          copyFallback()
        })
      } else {
        copyFallback()
      }
    } catch {
      toast.error('分享失败')
    }
  }, [])

  const filteredTemplates = useMemo(() => {
    let result = templates
    if (searchTerm) {
      const term = searchTerm.toLowerCase()
      result = result.filter(
        (t) =>
          t.name.toLowerCase().includes(term) ||
          t.draft?.strategy_id?.toLowerCase().includes(term) ||
          t.draft?.symbol?.toLowerCase().includes(term),
      )
    }
    if (selectedCategory !== 'all') {
      result = result.filter((t) => t.category === selectedCategory)
    }
    return result.sort((a, b) => b.created_at - a.created_at)
  }, [templates, searchTerm, selectedCategory])

  const groupedTemplates = useMemo(() => {
    const groups: Record<string, ConfigTemplate[]> = {}
    DEFAULT_CATEGORIES.forEach((cat) => {
      groups[cat] = filteredTemplates.filter((t) => t.category === cat)
    })
    groups['未分类'] = filteredTemplates.filter((t) => !t.category || !DEFAULT_CATEGORIES.includes(t.category))
    return groups
  }, [filteredTemplates])

  return (
    <div className="space-y-2">
      {/* FE-04: 搜索和分类筛选 */}
      <div className="flex items-center gap-2">
        <div className="relative flex-1">
          <Search className="absolute left-2 top-1/2 -translate-y-1/2 h-3 w-3 text-muted-foreground" />
          <Input
            className="h-7 text-xs pl-7"
            placeholder="搜索模板名称、策略或标的…"
            value={searchTerm}
            onChange={(e) => setSearchTerm(e.target.value)}
          />
        </div>
        <Select
          className="h-7 w-24 text-xs"
          value={selectedCategory}
          onChange={(e) => setSelectedCategory(e.target.value)}
          options={[
            { value: 'all', label: '全部' },
            ...DEFAULT_CATEGORIES.map(cat => ({ value: cat, label: cat }))
          ]}
        />
      </div>

      {/* 模板列表（按分类分组） */}
      {filteredTemplates.length > 0 ? (
        <ScrollArea className="max-h-[200px] rounded-md border">
          <div className="p-1 space-y-2">
            {Object.entries(groupedTemplates)
              .filter(([, items]) => items.length > 0)
              .map(([category, items]) => (
                <div key={category}>
                  <div className="flex items-center gap-1 px-2 py-1 text-[var(--bt-font-xs)] font-semibold text-muted-foreground">
                    <Tag className="h-2.5 w-2.5" />
                    {category}
                  </div>
                  <div className="space-y-0.5">
                    {items.map((t) => (
                      <div
                        key={t.id}
                        className="flex items-center gap-2 px-2 py-1.5 rounded hover:bg-muted/50 transition-colors"
                      >
                        <Bookmark className="h-3 w-3 flex-shrink-0 text-muted-foreground" />
                        <div className="flex-1 min-w-0">
                          <div className="flex items-center gap-1.5">
                            <span className="truncate text-xs">{t.name}</span>
                            {t.version != null && (
                              <span className="flex-shrink-0 rounded-full bg-muted px-1.5 py-0.5 text-xs text-muted-foreground">
                                v{t.version}
                              </span>
                            )}
                          </div>
                          <div className="flex items-center gap-2 mt-0.5">
                            {t.strategy_commit_sha && (
                              <span className="flex items-center gap-0.5 text-xs text-muted-foreground">
                                <GitCompare className="h-2 w-2" />
                                {t.strategy_commit_sha.slice(0, 7)}
                              </span>
                            )}
                            {t.query_snapshot_hash && (
                              <span className="text-xs text-muted-foreground">
                                查询:{t.query_snapshot_hash.slice(0, 7)}
                              </span>
                            )}
                            {t.content_snapshot_hash && (
                              <span className="text-xs text-muted-foreground">
                                内容:{t.content_snapshot_hash.slice(0, 7)}
                              </span>
                            )}
                            {t.manifest_hash && (
                              <span className="text-xs text-muted-foreground">
                                清单:{t.manifest_hash.slice(0, 7)}
                              </span>
                            )}
                          </div>
                        </div>
                        <div className="flex items-center gap-1">
                          <Button
                            variant="ghost"
                            size="sm"
                            className="h-6 px-2 text-[var(--bt-font-sm)]"
                            onClick={() => handleApply(t)}
                            title="应用模板配置到当前草稿"
                          >
                            <RotateCcw className="mr-1 h-3 w-3" />
                            应用
                          </Button>
                          {onRerun && (
                            <Button
                              variant="ghost"
                              size="sm"
                              className="h-6 w-6 p-0 text-muted-foreground hover:text-primary"
                              onClick={() => {
                                if (onRerun) {
                                  toast.info(`正在重新运行模板「${t.name}」…`)
                                  void onRerun(t.draft)
                                }
                              }}
                              title="一键重新运行"
                            >
                              <Play className="h-3 w-3" />
                            </Button>
                          )}
                          {onDiff && (
                            <Button
                              variant="ghost"
                              size="sm"
                              className="h-6 w-6 p-0 text-muted-foreground hover:text-primary"
                              onClick={() => onDiff(t.draft)}
                              title="对比配置差异"
                            >
                              <FileDiff className="h-3 w-3" />
                            </Button>
                          )}
                          <Button
                            variant="ghost"
                            size="sm"
                            className="h-6 w-6 p-0 text-muted-foreground hover:text-primary"
                            onClick={() => handleShare(t)}
                            title="分享模板"
                          >
                            <Share2 className="h-3 w-3" />
                          </Button>
                          <Button
                            variant="ghost"
                            size="sm"
                            className="h-6 w-6 p-0 text-muted-foreground hover:text-primary"
                            onClick={() => {
                              // N2: 与回测导出一致，走 saveBlobPreferDialog（取消不伪造成功）
                              const blob = new Blob([JSON.stringify(t, null, 2)], { type: 'application/json' })
                              void saveBlobPreferDialog(blob, `backtest_template_${t.name}.json`).then((saved) => {
                                if (saved) toast.success(`已导出模板 "${t.name}"`)
                              })
                            }}
                            title="导出模板"
                          >
                            <Download className="h-3 w-3" />
                          </Button>
                          <Button
                            variant="ghost"
                            size="sm"
                            className={`h-6 w-6 p-0 text-muted-foreground hover:text-destructive${pendingDeleteId === t.id ? ' text-destructive' : ''}`}
                            onClick={() => handleDelete(t.id)}
                            title={pendingDeleteId === t.id ? '再次点击确认删除' : '删除模板'}
                          >
                            <Trash2 className="h-3 w-3" />
                          </Button>
                        </div>
                      </div>
                    ))}
                  </div>
                </div>
              ))}
          </div>
        </ScrollArea>
      ) : (
        <div className="rounded-md border border-dashed py-4 text-center text-[var(--bt-font-sm)] text-muted-foreground">
          暂无配置模板，提交回测后可保存当前配置
        </div>
      )}

      {/* 保存表单 */}
      <div className="flex items-center gap-1.5">
        <Input
          className="h-7 text-xs"
          placeholder="输入模板名称后按回车保存"
          value={saveName}
          onChange={(e) => setSaveName(e.target.value)}
          onKeyDown={handleKeyDown}
        />
        <Select
          className="h-7 w-20 text-xs"
          value={saveCategory}
          onChange={(e) => setSaveCategory(e.target.value as typeof DEFAULT_CATEGORIES[number])}
          options={DEFAULT_CATEGORIES.map(cat => ({ value: cat, label: cat }))}
        />
        <Button
          variant="outline"
          size="sm"
          className="h-7 flex-shrink-0 px-2 text-[var(--bt-font-sm)]"
          disabled={!saveName.trim() || !draft || saving}
          onClick={handleSave}
        >
          <Save className="mr-1 h-3 w-3" />
          {saving ? '保存中…' : '保存'}
        </Button>
        <Button
          variant="outline"
          size="sm"
          className="h-7 flex-shrink-0 px-2 text-[var(--bt-font-sm)]"
          onClick={handleImportFile}
        >
          <Upload className="mr-1 h-3 w-3" />
          导入
        </Button>
        <input
          ref={fileInputRef}
          type="file"
          accept=".json"
          className="hidden"
          onChange={handleFileChange}
        />
      </div>
    </div>
  )
}
