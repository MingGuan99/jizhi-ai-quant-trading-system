import { useCallback, useEffect, useState } from 'react'
import { ClipboardList, RefreshCw } from 'lucide-react'
import { toast } from 'sonner'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Dialog } from '@/components/ui/dialog'
import { Select } from '@/components/ui/select'
import { Textarea } from '@/components/ui/textarea'
import { EmptyState } from '@/components/ui/empty-state'
import { useAppStore } from '@/stores/app'
import {
  HYPOTHESIS_STATUSES,
  HYPOTHESIS_STATUS_LABELS,
  fetchHypotheses,
  fetchStatusLog,
  postStatusTransition,
  type HypothesisRow,
  type HypothesisStatus,
  type StatusLogRow,
} from '@/components/stHypotheses/stHypothesesApi'

/**
 * R12-e O-1 裁决 B（2026-09-24 执行单元 E8）：st 逻辑假设工作台。
 *
 * 读面（登录态）：列表 + 四态筛选 + 台账时间线展开。
 * 写面（admin）：判定对话框 —— **首个带 admin 写表单的 intel 面**，故按裁决约束做
 * **防误触三闸**：
 *   ① 表单内二次确认文案「此判定将写入审计台账（不可撤销）」；
 *   ② 提交按钮 disabled 条件：`reason` 空白 / 目标状态与当前相同；
 *   ③ 成功后 toast 显示 `changed` 结果（幂等时明说「状态未变」，不灌水）。
 *
 * `realized` 选项标注「（暂无机械通道，仅人工判定）」—— 后端无机械兑现通道，
 * 前端不得把它伪装成自动流转。
 */

type State =
  | { kind: 'loading' }
  | { kind: 'ready'; rows: HypothesisRow[] }
  | { kind: 'error' }

const STATUS_OPTIONS = [
  { value: '', label: '全部状态' },
  ...HYPOTHESIS_STATUSES.map((s) => ({ value: s, label: HYPOTHESIS_STATUS_LABELS[s] })),
]

const STATUS_BADGE_CLASS: Record<HypothesisStatus, string> = {
  active: 'border-primary/40 text-primary',
  falsified: 'border-muted-foreground/40 text-muted-foreground',
  realized: 'border-emerald-500/50 text-emerald-600',
  expired: 'border-amber-500/50 text-amber-600',
}

export function StHypothesesView() {
  const isAdmin = useAppStore((s) => s.userRole === 'admin')
  const [state, setState] = useState<State>({ kind: 'loading' })
  const [status, setStatus] = useState('')
  const [openId, setOpenId] = useState<string | null>(null)
  const [judgeTarget, setJudgeTarget] = useState<HypothesisRow | null>(null)

  const reload = useCallback(async () => {
    setState({ kind: 'loading' })
    try {
      const rows = await fetchHypotheses(
        status ? (status as HypothesisStatus) : undefined,
      )
      setState({ kind: 'ready', rows })
    } catch {
      setState({ kind: 'error' })
    }
  }, [status])

  useEffect(() => {
    let cancelled = false
    void (async () => {
      try {
        const rows = await fetchHypotheses(
          status ? (status as HypothesisStatus) : undefined,
        )
        if (!cancelled) setState({ kind: 'ready', rows })
      } catch {
        if (!cancelled) setState({ kind: 'error' })
      }
    })()
    return () => {
      cancelled = true
    }
  }, [status])

  return (
    <div className="flex h-full flex-col gap-3 p-4" data-testid="st-hypotheses-view">
      <div className="flex items-center gap-2">
        <ClipboardList className="h-4 w-4 text-primary" aria-hidden="true" />
        <h1 className="text-sm font-semibold">st 假设台账</h1>
        <span className="font-mono text-[10px] text-muted-foreground">
          {state.kind === 'ready' ? `共 ${state.rows.length} 条` : '—'}
        </span>
        <div className="ml-auto flex items-center gap-2">
          <Select
            value={status}
            onChange={(e) => setStatus(e.target.value)}
            options={STATUS_OPTIONS}
            className="w-28"
            aria-label="状态筛选"
          />
          <Button
            size="sm"
            variant="outline"
            className="h-6 px-2 text-[10px]"
            onClick={() => void reload()}
          >
            <RefreshCw className="mr-1 h-3 w-3" />
            刷新
          </Button>
        </div>
      </div>

      <Card className="flex-1 overflow-hidden">
        <CardHeader className="space-y-1 p-3">
          <CardTitle className="text-[11px]">假设清单</CardTitle>
        </CardHeader>
        <CardContent className="overflow-auto p-3 pt-0">
          {state.kind === 'loading' && (
            <div className="py-2 text-[11px] text-muted-foreground">加载中…</div>
          )}
          {state.kind === 'error' && (
            <div className="py-2 text-[11px] text-muted-foreground">
              假设台账不可用：无法从后端读取（不展示历史或占位内容）。
            </div>
          )}
          {state.kind === 'ready' && state.rows.length === 0 && <HypothesesEmptyState />}
          {state.kind === 'ready' && state.rows.length > 0 && (
            <ul className="divide-y">
              {state.rows.map((h) => (
                <li key={h.hypothesis_id}>
                  <div className="flex items-start gap-2 py-2">
                    <span className="mt-0.5 shrink-0 font-mono text-[11px]">{h.code}</span>
                    <button
                      type="button"
                      className="min-w-0 flex-1 text-left"
                      onClick={() => setOpenId(openId === h.hypothesis_id ? null : h.hypothesis_id)}
                      data-testid={`hypo-row-${h.hypothesis_id}`}
                    >
                      <span className="block truncate text-[12px]">{h.thesis}</span>
                      <span className="mt-0.5 flex items-center gap-2 text-[10px] text-muted-foreground">
                        <span>{h.play_type}</span>
                        <span className="font-mono">{h.created_at}</span>
                      </span>
                    </button>
                    <Badge
                      variant="outline"
                      className={`shrink-0 text-[9px] ${STATUS_BADGE_CLASS[h.status] ?? ''}`}
                    >
                      {HYPOTHESIS_STATUS_LABELS[h.status] ?? h.status}
                    </Badge>
                    {isAdmin && (
                      <Button
                        size="sm"
                        variant="outline"
                        className="h-6 shrink-0 px-2 text-[10px]"
                        onClick={() => setJudgeTarget(h)}
                      >
                        判定
                      </Button>
                    )}
                  </div>
                  {openId === h.hypothesis_id && <StatusLogTimeline hypothesisId={h.hypothesis_id} />}
                </li>
              ))}
            </ul>
          )}
        </CardContent>
      </Card>

      {judgeTarget && (
        <JudgeDialog
          hypothesis={judgeTarget}
          onClose={() => setJudgeTarget(null)}
          onDone={() => {
            setJudgeTarget(null)
            void reload()
          }}
        />
      )}
    </div>
  )
}

/** 空态耦合叙事：说清数据来源与出现时机。 */
function HypothesesEmptyState() {
  return (
    <EmptyState
      icon={ClipboardList}
      title="假设台账为空"
      description="st_review 批（每交易日 19:36）快审建档后自动出现。若持续为空，请检查计划任务注册（见使用指南 §5.2）。"
      className="py-8"
    />
  )
}

function StatusLogTimeline({ hypothesisId }: { hypothesisId: string }) {
  const [state, setState] = useState<
    { kind: 'loading' } | { kind: 'ready'; rows: StatusLogRow[] } | { kind: 'error' }
  >({ kind: 'loading' })

  useEffect(() => {
    let cancelled = false
    void (async () => {
      try {
        const rows = await fetchStatusLog(hypothesisId)
        if (!cancelled) setState({ kind: 'ready', rows })
      } catch {
        if (!cancelled) setState({ kind: 'error' })
      }
    })()
    return () => {
      cancelled = true
    }
  }, [hypothesisId])

  return (
    <div className="mb-2 ml-1 border-l pl-3" data-testid={`status-log-${hypothesisId}`}>
      {state.kind === 'loading' && (
        <div className="py-1 text-[10px] text-muted-foreground">台账加载中…</div>
      )}
      {state.kind === 'error' && (
        <div className="py-1 text-[10px] text-muted-foreground">台账不可用。</div>
      )}
      {state.kind === 'ready' && state.rows.length === 0 && (
        <div className="py-1 text-[10px] text-muted-foreground">尚无判定记录。</div>
      )}
      {state.kind === 'ready' &&
        state.rows.map((r) => (
          <div key={r.id} className="py-1 text-[10px]">
            <span className="font-mono text-muted-foreground">{r.decided_at}</span>
            {' · '}
            <span>
              {r.from_status} → {r.to_status}
            </span>
            {' · '}
            <span className="text-muted-foreground">operator={r.operator}</span>
            {r.reason && <div className="text-muted-foreground">理由：{r.reason}</div>}
          </div>
        ))}
    </div>
  )
}

function JudgeDialog({
  hypothesis,
  onClose,
  onDone,
}: {
  hypothesis: HypothesisRow
  onClose: () => void
  onDone: () => void
}) {
  const [status, setStatus] = useState<HypothesisStatus>(hypothesis.status)
  const [reason, setReason] = useState('')
  const [submitting, setSubmitting] = useState(false)

  // 防误触闸②：reason 空白 / 目标状态与当前相同 ⇒ 提交禁用
  const reasonBlank = reason.trim().length === 0
  const sameAsCurrent = status === hypothesis.status
  const disabled = submitting || reasonBlank || sameAsCurrent

  async function submit() {
    if (disabled) return
    setSubmitting(true)
    try {
      const result = await postStatusTransition(hypothesis.hypothesis_id, status, reason.trim())
      if (result.changed) {
        toast.success(
          `判定已记录：${result.from_status} → ${result.status}（台账已留痕）`,
        )
      } else {
        toast.info('状态未变：与当前状态相同，未写入重复台账。')
      }
      onDone()
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err)
      // 403 = 权限不够（auth 层不踢下线，此处 toast）。判定优先用 api 层附带的结构化
      // status：真实 403 体是 {"detail":"Admin role required"}，旧正则三选一全不命中
      // （G8 审计 P3，死路径）；正则仅作旧形态错误的兜底。
      const errStatus = (err as { status?: number }).status
      if (errStatus === 403 || /403|权限|forbidden/i.test(msg)) {
        toast.error('权限不够：判定需 admin 角色。')
      } else {
        toast.error(`判定失败：${msg}`)
      }
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <Dialog
      open
      onClose={onClose}
      title={`判定假设 ${hypothesis.code}`}
      description="人工判定状态流转（D-2 人工判定权）"
      className="w-[28rem]"
    >
      <div className="space-y-3 p-1 text-[12px]">
        <div className="text-muted-foreground">
          <div className="line-clamp-2">{hypothesis.thesis}</div>
          <div className="mt-1 font-mono text-[10px]">
            当前状态：{HYPOTHESIS_STATUS_LABELS[hypothesis.status] ?? hypothesis.status}
          </div>
        </div>

        <label className="block">
          <span className="mb-1 block text-[11px] text-muted-foreground">目标状态</span>
          <Select
            value={status}
            onChange={(e) => setStatus(e.target.value as HypothesisStatus)}
            options={HYPOTHESIS_STATUSES.map((s) => ({
              value: s,
              label:
                s === 'realized'
                  ? `${HYPOTHESIS_STATUS_LABELS[s]}（暂无机械通道，仅人工判定）`
                  : HYPOTHESIS_STATUS_LABELS[s],
            }))}
            className="w-full"
            aria-label="目标状态"
          />
        </label>

        <label className="block">
          <span className="mb-1 block text-[11px] text-muted-foreground">
            判定理由（必填，将写入审计台账）
          </span>
          <Textarea
            value={reason}
            onChange={(e) => setReason(e.target.value)}
            rows={3}
            placeholder="请写明判定依据"
            aria-label="判定理由"
          />
        </label>

        {/* 防误触闸①：二次确认文案 */}
        <div className="rounded border border-amber-500/40 bg-amber-500/5 px-2 py-1.5 text-[10px] text-amber-700">
          此判定将写入审计台账（operator=当前用户，不可撤销）。
        </div>

        <div className="flex justify-end gap-2 pt-1">
          <Button size="sm" variant="outline" className="h-7 text-[11px]" onClick={onClose}>
            取消
          </Button>
          <Button
            size="sm"
            className="h-7 text-[11px]"
            disabled={disabled}
            onClick={() => void submit()}
          >
            {submitting ? '提交中…' : '提交判定'}
          </Button>
        </div>
      </div>
    </Dialog>
  )
}
