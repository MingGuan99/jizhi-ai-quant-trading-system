/**
 * AI 工具审批视图 (Phase 1 S1.6, 2026-05-15).
 *
 * 列出由 AI 调用产生的 `require_confirmation=True` 工具调用请求, 让管理员
 * 一键批准 / 拒绝. 批准后立即走真实 ToolRegistry.invoke 执行.
 *
 * 后端: GET/POST /api/ai/approvals/*
 * 预授权: GET/POST/DELETE /api/ai/approvals/pre-auth/rules (admin)
 * 设计语言遵循 AI_NATIVE_PLATFORM_ARCHITECTURE.md §5.8.7:
 *   - AI 生成内容: 蓝色左边框 + AI 角标
 *   - 状态色: 黄=待审 / 橙=待重试(execution_pending) / 绿=已批准/已执行 / 红=已拒绝/失败 / 灰=已过期
 */
import { useEffect, useMemo, useRef, useState } from 'react'
import { Bot, Check, X, AlertTriangle, RefreshCw, Clock, RotateCcw, Shield } from 'lucide-react'
import { ScrollArea } from '@/components/ui/scroll-area'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { cn, devNoop } from '@/lib/utils'
import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { toast } from 'sonner'
import { ApprovalRatingSlider } from '@/components/approvals/ApprovalRatingSlider'
import { useConfirm } from '@/hooks/useConfirm'

type ApprovalStatus =
  | 'pending'
  | 'approved'
  | 'execution_pending'
  | 'executing'
  | 'rejected'
  | 'executed'
  | 'failed'
  | 'expired'

// ── [P0-1' 审计修复 2026-08-05] AI 工具市场 ──────────────────────────
// 9 个写工具卡片 (compliance 3 + ops 6). DSH 迁移 (2026-08-17): /api/agent/chat
// 端点已随自研 AI 层删除, 本面板降级为只读工具清单展示, 不再有发起调用入口.
interface ToolMarketEntry {
  /** 卡片展示 id (kebab-case) */
  id: string
  label: string
  desc: string
  /** 后端真实工具名 (ToolRegistry) */
  backend: string
  /** 写工具 = 需人审; 读工具直接返回结果 */
  write: boolean
}

const TOOL_MARKET_GROUPS: { group: string; label: string; tools: ToolMarketEntry[] }[] = [
  {
    group: 'compliance',
    label: '合规工具',
    tools: [
      { id: 'set-limit', label: '设置合规限额', desc: '为目标标的设置交易限额 (需人审后生效)', backend: 'add_compliance_limit', write: true },
      { id: 'query-limit', label: '查询合规限额', desc: '列出当前全部合规限额规则', backend: 'list_compliance_limits', write: false },
      { id: 'compliance-report', label: '合规报告', desc: '生成近期交易行为合规检查报告', backend: 'compliance_report', write: true },
    ],
  },
  {
    group: 'ops',
    label: '运维工具',
    tools: [
      { id: 'restart-worker', label: '重启 Worker', desc: '重启指定策略 worker (需人审)', backend: 'restart_worker', write: true },
      { id: 'switch-channel', label: '切换通道', desc: '交易通道故障切换 (需人审)', backend: 'failover_channel', write: true },
      { id: 'get-channel-status', label: '通道状态', desc: '查询各交易通道健康状态', backend: 'check_channel_health', write: false },
      { id: 'shutdown-graceful', label: '优雅停机', desc: '停单后安全停止服务 (需人审)', backend: 'shutdown_graceful', write: true },
      { id: 'health-check', label: '健康检查', desc: '查询系统各组件健康状态', backend: 'query_system_health', write: false },
      { id: 'reload-config', label: '重载配置', desc: '热重载运行时配置 (需人审)', backend: 'reload_config', write: true },
    ],
  },
]

function ToolMarketPanel() {
  return (
    <div className="flex h-full flex-col" data-testid="tool-market-panel">
      <div className="border-b bg-card px-3 py-2 text-[11px] text-muted-foreground">
        AI 工具市场：仅展示 ToolRegistry 内置工具清单（DSH 迁移 2026-08-17 起
        /api/agent/chat 调用通路已删除，发起调用入口随之下线）。
      </div>
      <ScrollArea className="flex-1">
        <div className="flex flex-col gap-4 p-3">
          {TOOL_MARKET_GROUPS.map((g) => (
            <div key={g.group}>
              <div className="mb-2 flex items-center gap-2 text-xs">
                <Shield className="h-3.5 w-3.5 text-emerald-500" />
                <span className="font-semibold">{g.label}</span>
                <span className="font-mono text-[10px] text-muted-foreground">{g.group}</span>
              </div>
              <div className="grid grid-cols-1 gap-2 md:grid-cols-2 lg:grid-cols-3">
                {g.tools.map((tool) => (
                  <div
                    key={tool.id}
                    role="listitem"
                    className={cn(
                      'flex flex-col gap-1.5 rounded-md border border-l-4 bg-card p-2.5',
                      tool.write ? 'border-l-amber-500' : 'border-l-emerald-500',
                    )}
                  >
                    <div className="flex items-center gap-2 text-xs">
                      <span className="font-semibold">{tool.label}</span>
                      <span className="font-mono text-[10px] text-muted-foreground">{tool.id}</span>
                      {tool.write && (
                        <span className="ml-auto rounded bg-amber-500/15 px-1.5 py-0.5 text-[9px] text-amber-600 dark:text-amber-400">
                          需人审
                        </span>
                      )}
                    </div>
                    <p className="text-[11px] text-muted-foreground">{tool.desc}</p>
                    <div className="mt-auto flex items-center gap-2 pt-1">
                      <span className="font-mono text-[10px] text-muted-foreground">{tool.backend}</span>
                    </div>
                  </div>
                ))}
              </div>
            </div>
          ))}
        </div>
      </ScrollArea>
    </div>
  )
}

interface ApprovalRecord {
  id: string
  tool_name: string
  args: Record<string, unknown>
  requester: string
  source: string
  reason: string | null
  created_at_ns: number
  expires_at_ns: number | null
  status: ApprovalStatus
  decided_by: string | null
  decided_at_ns: number | null
  decision_note: string | null
  result: Record<string, unknown> | null
}

const STATUS_META: Record<ApprovalStatus, { label: string; bar: string; bg: string; text: string }> = {
  pending: {
    label: '待审批',
    bar: 'border-l-amber-500',
    bg: 'bg-amber-500/5',
    text: 'text-amber-600 dark:text-amber-400',
  },
  approved: {
    label: '已批准',
    bar: 'border-l-emerald-500',
    bg: 'bg-emerald-500/5',
    text: 'text-emerald-600 dark:text-emerald-400',
  },
  execution_pending: {
    label: '待重试执行',
    bar: 'border-l-orange-500',
    bg: 'bg-orange-500/5',
    text: 'text-orange-600 dark:text-orange-400',
  },
  executing: {
    label: '执行中',
    bar: 'border-l-sky-500',
    bg: 'bg-sky-500/5',
    text: 'text-sky-600 dark:text-sky-400',
  },
  executed: {
    label: '已执行',
    bar: 'border-l-blue-500',
    bg: 'bg-blue-500/5',
    text: 'text-blue-600 dark:text-blue-400',
  },
  rejected: {
    label: '已拒绝',
    bar: 'border-l-destructive',
    bg: 'bg-destructive/5',
    text: 'text-destructive',
  },
  failed: {
    label: '执行失败',
    bar: 'border-l-destructive',
    bg: 'bg-destructive/5',
    text: 'text-destructive',
  },
  expired: {
    label: '已过期',
    bar: 'border-l-muted-foreground',
    bg: 'bg-muted/30',
    text: 'text-muted-foreground',
  },
}

const FILTERS: { id: ApprovalStatus | 'all'; label: string }[] = [
  { id: 'pending', label: '待审批' },
  { id: 'execution_pending', label: '待重试' },
  { id: 'all', label: '全部' },
  { id: 'executed', label: '已执行' },
  { id: 'rejected', label: '已拒绝' },
  { id: 'failed', label: '失败' },
  { id: 'expired', label: '过期' },
]

function statusMeta(status: string) {
  return STATUS_META[status as ApprovalStatus] ?? {
    label: status || '未知',
    bar: 'border-l-muted-foreground',
    bg: 'bg-muted/20',
    text: 'text-muted-foreground',
  }
}

function formatTs(ns: number | null): string {
  if (!ns) return '-'
  try {
    const d = new Date(Math.floor(ns / 1_000_000))
    return d.toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
  } catch {
    return '-'
  }
}

/**
 * 审批二次确认弹窗的参数摘要 (R-010) — P0 资金路径确认信息量补充.
 * J7-AUTH-A05 (2026-09-28): 原实现只展示前 3 项, 其余折叠成「… 共 N 项」——
 * 超出部分的关键字段 (如 account_id) 在批准时刻不可见, 人审可能误批
 * (SPEC §4.1 展示完整性)。现全量展示每个键; 仅对超长单值截断 (键名永远
 * 完整可见 —— 批准语义覆盖的「哪些参数参与动作」不允许有盲区)。
 */
function summarizeArgs(args: Record<string, unknown>): string {
  const entries = Object.entries(args || {})
  if (entries.length === 0) return '（无参数）'
  const clip = (v: string) => (v.length > 120 ? `${v.slice(0, 120)}…(${v.length}字)` : v)
  return entries
    .map(([k, v]) => `${k}=${clip(typeof v === 'object' ? JSON.stringify(v) : String(v))}`)
    .join('，')
}

function ArgsPreview({ args }: { args: Record<string, unknown> }) {
  const entries = Object.entries(args || {}).slice(0, 6)
  return (
    <div className="grid grid-cols-2 gap-x-3 gap-y-0.5 text-[11px] font-mono">
      {entries.map(([k, v]) => (
        <div key={k} className="truncate">
          <span className="text-muted-foreground">{k}:</span>{' '}
          <span>{typeof v === 'object' ? JSON.stringify(v) : String(v)}</span>
        </div>
      ))}
      {Object.keys(args || {}).length > entries.length && (
        <div className="col-span-2 text-[10px] text-muted-foreground">
          …还有 {Object.keys(args).length - entries.length} 个字段
        </div>
      )}
    </div>
  )
}

function ApprovalCard({
  rec,
  onApprove,
  onReject,
  onRetryExecute,
  selected,
  onToggleSelect,
  disabledByBatch,
}: {
  rec: ApprovalRecord
  // PR-2 D (2026-08): note 透传后端 approvals.py queue.approve/reject(note=...)
  onApprove: (id: string, rating: number | null, note?: string) => Promise<void>
  onReject: (id: string, rating: number | null, note?: string) => Promise<void>
  onRetryExecute: (id: string) => Promise<void>
  /** [P1-3 审计修复] 批量审批选中态 (仅 pending 项展示 checkbox) */
  selected?: boolean
  onToggleSelect?: (id: string) => void
  /** XFU-122 (S-cand-7): 批量执行期间禁用单卡操作 —— 防同一条被批量与单卡并发决策
   *  (后端 approve_cas 幂等兜底, 此处消除 UX 双开窗口) */
  disabledByBatch?: boolean
}) {
  const actionDisabled = Boolean(disabledByBatch)
  const meta = statusMeta(rec.status)
  const [busy, setBusy] = useState<'approve' | 'reject' | 'retry' | null>(null)
  const [rating, setRating] = useState<number | null>(null)
  const [note, setNote] = useState('')
  const isPending = rec.status === 'pending'
  const canRetry =
    rec.status === 'execution_pending' ||
    rec.status === 'approved' ||
    Boolean(rec.result && (rec.result as { needs_retry?: boolean }).needs_retry)

  const handle = async (action: 'approve' | 'reject' | 'retry') => {
    if (actionDisabled) return
    setBusy(action)
    try {
      const trimmedNote = note.trim() || undefined
      if (action === 'approve') await onApprove(rec.id, rating, trimmedNote)
      else if (action === 'reject') await onReject(rec.id, rating, trimmedNote)
      else await onRetryExecute(rec.id)
    } finally {
      setBusy(null)
    }
  }

  const channelErr =
    rec.status === 'execution_pending' && rec.result && typeof rec.result === 'object'
      ? String((rec.result as { error?: string }).error || '')
      : ''

  return (
    <div
      role="listitem"
      className={cn(
        'flex flex-col gap-1.5 border-b border-l-4 px-3 py-2',
        meta.bar,
        meta.bg,
      )}
    >
      <div className="flex items-center gap-2 text-xs">
        {/* [P1-3 审计修复] 批量审批选择框: 仅 pending 项可勾选, 配合顶部全选 / 批量批准 / 批量拒绝 */}
        {isPending && onToggleSelect && (
          <input
            type="checkbox"
            className="h-3.5 w-3.5 shrink-0 cursor-pointer accent-primary"
            checked={selected ?? false}
            onChange={() => onToggleSelect(rec.id)}
            aria-label={`选择审批项 ${rec.tool_name}`}
          />
        )}
        <Bot className="h-3.5 w-3.5 text-blue-500" />
        <span className="font-mono text-[11px] font-semibold">{rec.tool_name}</span>
        <span className={cn('rounded px-1.5 py-0.5 text-[10px] font-medium', meta.text)}>
          {meta.label}
        </span>
        <span className="text-[10px] text-muted-foreground">
          requester={rec.requester || 'ai'} · source={rec.source}
        </span>
        <span className="ml-auto text-[10px] text-muted-foreground">{formatTs(rec.created_at_ns)}</span>
      </div>

      {rec.reason && (
        <div className="text-[11px] text-muted-foreground">理由: {rec.reason}</div>
      )}

      <ArgsPreview args={rec.args} />

      {rec.decided_by && (
        <div className="text-[10px] text-muted-foreground">
          {rec.status === 'rejected' ? '拒绝' : '决策'} by {rec.decided_by}
          {rec.decision_note ? ` — ${rec.decision_note}` : ''} @ {formatTs(rec.decided_at_ns)}
        </div>
      )}

      {channelErr && (
        <div className="flex items-start gap-1 text-[11px] text-orange-600 dark:text-orange-400">
          <AlertTriangle className="mt-0.5 h-3 w-3 shrink-0" />
          <span>执行通道失败（人审已过）: {channelErr}</span>
        </div>
      )}

      {rec.result && (
        <details className="text-[10px]">
          <summary className="cursor-pointer text-muted-foreground">执行结果</summary>
          <pre className="mt-1 max-h-32 overflow-auto rounded bg-muted/30 p-1 font-mono text-[10px]">
            {JSON.stringify(rec.result, null, 2)}
          </pre>
        </details>
      )}

      {isPending && (
        <div className="flex flex-wrap items-center gap-1 pt-1">
          <Button
            size="sm"
            variant="default"
            className="h-6 gap-1 px-2 text-[10px]"
            disabled={busy !== null || actionDisabled}
            onClick={() => handle('approve')}
          >
            <Check className="h-3 w-3" />
            批准并执行
          </Button>
          <Button
            size="sm"
            variant="outline"
            className="h-6 gap-1 px-2 text-[10px]"
            disabled={busy !== null || actionDisabled}
            onClick={() => handle('reject')}
          >
            <X className="h-3 w-3" />
            拒绝
          </Button>
          <ApprovalRatingSlider value={rating} onChange={setRating} disabled={busy !== null || actionDisabled} />
          {rec.expires_at_ns && (
            <span className="ml-auto flex items-center gap-1 text-[10px] text-muted-foreground">
              <Clock className="h-3 w-3" />
              失效 {formatTs(rec.expires_at_ns)}
            </span>
          )}
        </div>
      )}

      {isPending && (
        <Input
          value={note}
          onChange={(e) => setNote(e.target.value)}
          placeholder="审批备注（可选，写入审计与 RLHF 反馈）"
          className="h-6 text-[11px]"
          aria-label="审批备注"
          disabled={busy !== null || actionDisabled}
        />
      )}

      {!isPending && canRetry && (
        <div className="flex flex-wrap items-center gap-1 pt-1">
          <Button
            size="sm"
            variant="default"
            className="h-6 gap-1 px-2 text-[10px]"
            disabled={busy !== null || actionDisabled}
            onClick={() => handle('retry')}
          >
            <RotateCcw className="h-3 w-3" />
            {busy === 'retry' ? '重试中…' : '重试执行'}
          </Button>
          <span className="text-[10px] text-muted-foreground">
            人审已过，经 HFT IPC 再次 execute_approved
          </span>
        </div>
      )}
    </div>
  )
}

type PreAuthRule = {
  id: string
  tool_name: string
  instrument_id: string
  side: string
  max_notional: number
  ttl_until_ns: number
  created_by: string
  created_at_ns: number
  note: string
  enabled: boolean
}

function PreAuthRulesPanel() {
  const [rules, setRules] = useState<PreAuthRule[]>([])
  const [loading, setLoading] = useState(true)
  const [toolName, setToolName] = useState('submit_order')
  const [instrumentId, setInstrumentId] = useState('')
  // RULING-3 (2026-09-28): 可选账户维度 —— 空 = 全部账户 (单账户行为不变)
  const [accountId, setAccountId] = useState('')
  const [side, setSide] = useState('*')
  const [maxNotional, setMaxNotional] = useState('1000000')
  const [ttlMinutes, setTtlMinutes] = useState('30')
  const [note, setNote] = useState('')
  const [busy, setBusy] = useState(false)
  // react-hooks/purity：Date.now 是 impure 函数，不能在 render 体直接调；
  // 用 useState 惰性初始化锁定挂载时刻的 nowNs，并在 load() 刷新规则时同步更新，
  // 否则会话期内过期的规则永远不显示"已过期"（BUG-A1 修复）
  const [nowNs, setNowNs] = useState(() => Date.now() * 1_000_000)
  // R58:统一用项目标准 useConfirm 替代 window.confirm
  const { confirm: confirmDialog, ConfirmDialog: PreAuthConfirmDialog } = useConfirm()

  const load = async (silent = false) => {
    if (!silent) setLoading(true)
    try {
      const res = await fetch(apiUrl('/api/ai/approvals/pre-auth/rules'), {
        credentials: 'include',
        headers: await authHeaders(false),
      })
      if (await handleAuthError(res)) return
      if (res.status === 403) {
        toast.error('预授权规则需要管理员权限')
        setRules([])
        return
      }
      if (!res.ok) {
        toast.error('加载预授权规则失败')
        return
      }
      const j = await res.json()
      if (j?.success) setRules(Array.isArray(j.rules) ? j.rules : [])
      // BUG-A1 修复：刷新规则时同步 nowNs，使会话期内过期的规则正确显示"已过期"
      setNowNs(Date.now() * 1_000_000)
    } catch {
      if (!silent) toast.error('网络错误，无法加载预授权规则')
    } finally {
      setLoading(false)
    }
  }

  useEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect
    void load()
  }, [])

  const onCreate = async () => {
    const inst = instrumentId.trim()
    const notional = Number(maxNotional)
    if (!Number.isFinite(notional) || notional <= 0) {
      toast.error('max_notional 必须为正数（禁止无限额）')
      return
    }
    // R-007: ttl_minutes 空值回退 30; 后端 `ttl_minutes or 30` 使 0 也回退默认, 但
    // 负数会创建「立即过期」的死规则 —— 前端统一拦 <1/非数值, 口径更严。
    const ttl = ttlMinutes.trim() === '' ? 30 : Number(ttlMinutes)
    if (!Number.isFinite(ttl) || ttl < 1) {
      toast.error('ttl_minutes 必须为 ≥1 的正数（分钟）')
      return
    }
    if (!inst || inst === '*') {
      const ok = await confirmDialog({
        title: '确认通配预授权',
        message: '未指定具体标的（空或 *）将匹配全部标的。确认创建此通配预授权规则？',
        confirmLabel: '确认创建',
        variant: 'destructive',
      })
      if (!ok) return
    }
    setBusy(true)
    try {
      const res = await fetch(apiUrl('/api/ai/approvals/pre-auth/rules'), {
        credentials: 'include',
        method: 'POST',
        headers: { 'Content-Type': 'application/json', ...(await authHeaders(true)) },
        body: JSON.stringify({
          tool_name: toolName.trim() || 'submit_order',
          instrument_id: inst,
          account_id: accountId.trim(),
          side: side.trim() || '*',
          max_notional: notional,
          ttl_minutes: ttl,
          note: note.trim(),
        }),
      })
      if (await handleAuthError(res)) return
      const j = await res.json().catch(() => ({}))
      if (!res.ok || !j?.success) {
        toast.error(j?.detail || j?.error || '创建预授权规则失败')
        return
      }
      toast.success(`已创建预授权规则: ${j?.rule?.id ?? ''}`)
      setNote('')
      await load(true)
    } catch {
      toast.error('网络错误，无法创建预授权规则')
    } finally {
      setBusy(false)
    }
  }

  const onDelete = async (ruleId: string, summary?: string) => {
    const ok = await confirmDialog({
      title: '确认删除预授权规则',
      message: `确认删除预授权规则「${ruleId}」？\n${summary || ''}\n删除后命中规则将立即失效；已在执行中的调用不受影响（撤销生效点 = 规则匹配时刻，RULING-1）。`,
      confirmLabel: '确认删除',
      variant: 'destructive',
    })
    if (!ok) return
    setBusy(true)
    try {
      const res = await fetch(apiUrl(`/api/ai/approvals/pre-auth/rules/${encodeURIComponent(ruleId)}`), {
        credentials: 'include',
        method: 'DELETE',
        headers: await authHeaders(true),
      })
      if (await handleAuthError(res)) return
      const j = await res.json().catch(() => ({}))
      if (!res.ok || !j?.success) {
        toast.error(j?.error || '删除预授权规则失败')
        return
      }
      toast.success(`已删除预授权规则: ${ruleId}`)
      await load(true)
    } catch {
      toast.error('网络错误，无法删除预授权规则')
    } finally {
      setBusy(false)
    }
  }

  return (
    <div className="flex h-full flex-col">
      <div className="border-b bg-card px-3 py-2">
        <div className="mb-2 flex items-center gap-2 text-[11px] text-muted-foreground">
          <Shield className="h-3.5 w-3.5 text-amber-500" />
          批量预授权命中后可跳过人工审批，仍走 PreTradeRiskPipeline / MT_LIVE_TRADING_ALLOW；
          需 MT_BATCH_PRE_AUTH=1 且管理员权限。
        </div>
        <div className="grid grid-cols-2 gap-2 md:grid-cols-3 lg:grid-cols-6">
          <label className="flex flex-col gap-0.5 text-[10px]">
            <span className="text-muted-foreground">tool_name</span>
            <input
              className="rounded border bg-background px-1.5 py-1 font-mono text-[11px]"
              value={toolName}
              onChange={(e) => setToolName(e.target.value)}
              aria-label="预授权 tool_name"
            />
          </label>
          <label className="flex flex-col gap-0.5 text-[10px]">
            <span className="text-muted-foreground">instrument_id</span>
            <input
              className="rounded border bg-background px-1.5 py-1 font-mono text-[11px]"
              value={instrumentId}
              onChange={(e) => setInstrumentId(e.target.value)}
              placeholder="600519.SH 或空=* "
              aria-label="预授权 instrument_id"
            />
          </label>
          <label className="flex flex-col gap-0.5 text-[10px]">
            <span className="text-muted-foreground">account_id</span>
            <input
              className="rounded border bg-background px-1.5 py-1 font-mono text-[11px]"
              value={accountId}
              onChange={(e) => setAccountId(e.target.value)}
              placeholder="资金账号 或空=全部账户"
              aria-label="预授权 account_id"
            />
          </label>
          <label className="flex flex-col gap-0.5 text-[10px]">
            <span className="text-muted-foreground">side</span>
            <select
              className="rounded border bg-background px-1.5 py-1 font-mono text-[11px]"
              value={side}
              onChange={(e) => setSide(e.target.value)}
              aria-label="预授权 side"
            >
              <option value="*">*</option>
              <option value="BUY">BUY</option>
              <option value="SELL">SELL</option>
            </select>
          </label>
          <label className="flex flex-col gap-0.5 text-[10px]">
            <span className="text-muted-foreground">max_notional</span>
            <input
              className="rounded border bg-background px-1.5 py-1 font-mono text-[11px]"
              value={maxNotional}
              onChange={(e) => setMaxNotional(e.target.value)}
              aria-label="预授权 max_notional"
            />
          </label>
          <label className="flex flex-col gap-0.5 text-[10px]">
            <span className="text-muted-foreground">ttl_minutes</span>
            <input
              className="rounded border bg-background px-1.5 py-1 font-mono text-[11px]"
              value={ttlMinutes}
              onChange={(e) => setTtlMinutes(e.target.value)}
              aria-label="预授权 ttl_minutes"
            />
          </label>
          <label className="flex flex-col gap-0.5 text-[10px]">
            <span className="text-muted-foreground">note</span>
            <input
              className="rounded border bg-background px-1.5 py-1 text-[11px]"
              value={note}
              onChange={(e) => setNote(e.target.value)}
              aria-label="预授权 note"
            />
          </label>
        </div>
        <div className="mt-2 flex gap-2">
          <Button
            size="sm"
            className="h-6 gap-1 px-2 text-[10px]"
            disabled={busy}
            onClick={() => void onCreate()}
            aria-label="创建预授权规则"
          >
            创建规则
          </Button>
          <Button
            size="sm"
            variant="outline"
            className="h-6 gap-1 px-2 text-[10px]"
            disabled={busy}
            onClick={() => void load()}
            aria-label="刷新预授权规则"
          >
            <RefreshCw className="h-3 w-3" />
            刷新规则
          </Button>
        </div>
      </div>
      <ScrollArea className="flex-1">
        {loading ? (
          <div className="flex h-32 items-center justify-center text-xs text-muted-foreground" role="status">
            加载预授权规则…
          </div>
        ) : rules.length === 0 ? (
          <div className="flex h-32 flex-col items-center justify-center gap-1 text-xs text-muted-foreground">
            <Shield className="h-5 w-5 opacity-40" />
            <div>暂无预授权规则</div>
          </div>
        ) : (
          <div role="list" className="flex flex-col" aria-label="预授权规则列表">
            {rules.map((r) => {
              const expired = Number(r.ttl_until_ns) > 0 && Number(r.ttl_until_ns) < nowNs
              return (
                <div
                  key={r.id}
                  role="listitem"
                  className={cn(
                    'flex flex-col gap-1 border-b border-l-4 px-3 py-2',
                    expired ? 'border-l-muted-foreground bg-muted/20' : 'border-l-amber-500 bg-amber-500/5',
                  )}
                >
                  <div className="flex items-center gap-2 text-xs">
                    <span className="font-mono text-[11px] font-semibold">{r.tool_name}</span>
                    <span className="text-[10px] text-muted-foreground">
                      {r.instrument_id || '*'} · {r.side || '*'} · max={r.max_notional}
                    </span>
                    {expired && (
                      <span className="rounded px-1.5 py-0.5 text-[10px] text-muted-foreground">已过期</span>
                    )}
                    {!r.enabled && (
                      <span className="rounded px-1.5 py-0.5 text-[10px] text-muted-foreground">已禁用</span>
                    )}
                    <span className="ml-auto text-[10px] text-muted-foreground">
                      by {r.created_by || '-'} · 失效 {formatTs(r.ttl_until_ns)}
                    </span>
                  </div>
                  {r.note && <div className="text-[11px] text-muted-foreground">{r.note}</div>}
                  <div className="flex items-center gap-2">
                    <span className="font-mono text-[10px] text-muted-foreground">{r.id}</span>
                    <Button
                      size="sm"
                      variant="outline"
                      className="ml-auto h-6 gap-1 px-2 text-[10px] text-destructive"
                      disabled={busy}
                      onClick={() =>
                        void onDelete(
                          r.id,
                          `${r.tool_name} · ${r.instrument_id || '*'} · ${r.side || '*'} · max=${r.max_notional}`,
                        )
                      }
                      aria-label={`删除预授权规则 ${r.id}`}
                    >
                      <X className="h-3 w-3" />
                      删除
                    </Button>
                  </div>
                </div>
              )
            })}
          </div>
        )}
      </ScrollArea>
      <PreAuthConfirmDialog />
    </div>
  )
}

export function ApprovalsView() {
  const [panel, setPanel] = useState<'queue' | 'preauth' | 'toolMarket'>('queue')
  const [items, setItems] = useState<ApprovalRecord[]>([])
  const [loading, setLoading] = useState(true)
  const [filter, setFilter] = useState<ApprovalStatus | 'all'>('pending')
  const [stats, setStats] = useState<Record<string, number>>({})
  // [P1-3 审计修复 2026-08-05] 批量审批: 选中 id 集合 + 批量执行中标志.
  // 不新增后端端点 — 批量批准/拒绝逐条调用现有单条 approve/reject API;
  // 失败项提示并保留未决状态 (后端侧 pending 不变).
  const [selectedIds, setSelectedIds] = useState<Set<string>>(new Set())
  const [batchBusy, setBatchBusy] = useState(false)
  // XFU-122 (2026-08-19, S-cand-6): fetchList 请求序号 —— 快速切换 filter A→B 时
  // A 的在途响应晚于 B 返回会回写 A 的列表（与高亮 filter 不符）；5s 轮询同理
  const fetchSeqRef = useRef(0)

  // R58:统一用项目标准 useConfirm 替代 window.confirm(对 P0 AI 工具审批尤其重要)
  const { confirm: confirmDialog, ConfirmDialog: ApprovalsConfirmDialog } = useConfirm()

  const fetchList = async (silent = false) => {
    const mySeq = ++fetchSeqRef.current
    if (!silent) setLoading(true)
    try {
      // R-011: 显式取后端上限 500 (默认 100), 减少积压时 UI 不可见的窗口
      const qs = filter === 'all' ? '?limit=500' : `?status=${filter}&limit=500`
      const res = await fetch(apiUrl(`/api/ai/approvals${qs}`), {
        credentials: 'include',
        headers: await authHeaders(false),
      })
      if (await handleAuthError(res)) return
      if (mySeq !== fetchSeqRef.current) return // 已被更新的请求顶替 → 丢弃旧响应
      if (!res.ok) {
        toast.error('加载审批列表失败')
        return
      }
      const j = await res.json()
      if (j?.success) setItems(j.approvals || [])
    } catch {
      if (mySeq !== fetchSeqRef.current) return
      if (!silent) toast.error('网络错误，无法加载审批列表')
    } finally {
      if (mySeq === fetchSeqRef.current) setLoading(false)
    }
  }

  const fetchStats = async () => {
    try {
      const res = await fetch(apiUrl('/api/ai/approvals/stats'), {
        credentials: 'include',
        headers: await authHeaders(false),
      })
      if (await handleAuthError(res)) return
      if (!res.ok) return
      const j = await res.json()
      if (j?.success) setStats(j)
    } catch {
      devNoop('ApprovalsView:fetchStats')
    }
  }

  useEffect(() => {
    // filter 变化时拉取 + 5s 轮询 — fetchList/fetchStats 内 setState 在 await 之后, 不构成 cascading render
    // eslint-disable-next-line react-hooks/set-state-in-effect
    fetchList()
    fetchStats()
    const id = setInterval(() => {
      fetchList(true)
      fetchStats()
    }, 5000)
    return () => clearInterval(id)
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [filter])

  const onApprove = async (id: string, rating: number | null = null, note?: string) => {
    // R58 收尾补漏:PR #2138 描述"统一 useConfirm 接入 20 个 view 的破坏性操作"
    // 宣称覆盖 ApprovalsView 的"批准/拒绝/重试",但实际 diff 只在 onRetryExecute
    // 加了 useConfirm,onApprove/onReject 漏了。批准 AI 工具是 P0 资金路径
    // (执行后可能产生订单/资金影响),必须二次确认。
    const target = items.find((it) => it.id === id)
    const ok = await confirmDialog({
      title: '确认批准并执行',
      // R-010: 弹窗内嵌参数摘要 (标的/价格/数量/金额等关键字段)
      message: `确认批准 AI 工具「${target?.tool_name ?? id}」并立即执行?参数: ${summarizeArgs(target?.args ?? {})}。这将触发工具调用,可能产生资金/订单影响,不可撤销。`,
      confirmLabel: '批准并执行',
      variant: 'destructive',
    })
    if (!ok) return
    try {
      const res = await fetch(apiUrl(`/api/ai/approvals/${id}/approve`), {
        credentials: 'include',
        method: 'POST',
        headers: { 'Content-Type': 'application/json', ...(await authHeaders(true)) },
        body: JSON.stringify({ rating, ...(note ? { note } : {}) }),
      })
      if (await handleAuthError(res)) return
      const j = await res.json().catch(() => ({}))
      // 人审已过但 IPC 执行失败: HTTP 可能仍 200 且 success=false + needs_retry
      if (j?.needs_retry || j?.approval?.status === 'execution_pending') {
        toast.error(
          j?.error || '人审已通过，但执行通道失败，请在「待重试」中补偿执行',
        )
        fetchList(true)
        fetchStats()
        return
      }
      // PR#3455 复审跟进: R-001 后端幂等重入收敛后, 双击/并发重入返回 success=false +
      // unexpected_status, 批准实际已生效 —— 不透出内部错误码, 改提示 + 刷新收敛.
      if (
        typeof j?.error === 'string' &&
        j.error.startsWith('unexpected_status') &&
        ['approved', 'executing', 'executed'].includes(String(j?.approval?.status ?? ''))
      ) {
        toast.info('该审批已批准（可能正在执行），无需重复操作')
        fetchList(true)
        fetchStats()
        return
      }
      if (!res.ok || !j?.success) {
        toast.error(j?.error || '批准失败')
        return
      }
      toast.success(`已批准并执行: ${j?.approval?.tool_name ?? id}`)
      fetchList(true)
      fetchStats()
    } catch {
      toast.error('网络错误，无法批准')
    }
  }

  const onReject = async (id: string, rating: number | null = null, note?: string) => {
    // R58 收尾补漏:同 onApprove,PR #2138 漏接 useConfirm。拒绝会丢弃 AI 工具
    // 调用请求 + 记录 RLHF 训练样本,误拒影响后续训练,需二次确认。
    const target = items.find((it) => it.id === id)
    const ok = await confirmDialog({
      title: '确认拒绝',
      // R-010: 拒绝弹窗同样展示参数摘要, 避免误拒不可撤销请求
      message: `确认拒绝 AI 工具「${target?.tool_name ?? id}」?参数: ${summarizeArgs(target?.args ?? {})}。拒绝后该请求将永久丢弃,并记入 RLHF 训练样本。`,
      confirmLabel: '确认拒绝',
      variant: 'destructive',
    })
    if (!ok) return
    try {
      const res = await fetch(apiUrl(`/api/ai/approvals/${id}/reject`), {
        credentials: 'include',
        method: 'POST',
        headers: { 'Content-Type': 'application/json', ...(await authHeaders(true)) },
        body: JSON.stringify({ rating, ...(note ? { note } : {}) }),
      })
      if (await handleAuthError(res)) return
      const j = await res.json().catch(() => ({}))
      if (!res.ok || !j?.success) {
        toast.error(j?.error || '拒绝失败')
        return
      }
      toast.success('已拒绝')
      fetchList(true)
      fetchStats()
    } catch {
      toast.error('网络错误，无法拒绝')
    }
  }

  const onRetryExecute = async (id: string) => {
    // R58:补偿执行是 P0 资金路径(可能重新执行已失败的 AI 工具调用),走 useConfirm destructive
    const target = items.find((it) => it.id === id)
    const ok = await confirmDialog({
      title: '确认补偿执行',
      message: `确认补偿执行 AI 工具「${target?.tool_name ?? id}」?这将重新发起一次工具调用,可能产生资金/订单影响,不可撤销。`,
      confirmLabel: '确认补偿执行',
      variant: 'destructive',
    })
    if (!ok) return
    try {
      const res = await fetch(apiUrl(`/api/ai/approvals/${id}/execute`), {
        credentials: 'include',
        method: 'POST',
        headers: { 'Content-Type': 'application/json', ...(await authHeaders(true)) },
        body: JSON.stringify({}),
      })
      if (await handleAuthError(res)) return
      const j = await res.json().catch(() => ({}))
      if (!res.ok || !j?.success) {
        toast.error(j?.error || '补偿执行失败，可稍后再试')
        fetchList(true)
        fetchStats()
        return
      }
      toast.success(`补偿执行成功: ${j?.approval?.tool_name ?? id}`)
      fetchList(true)
      fetchStats()
    } catch {
      toast.error('网络错误，无法补偿执行')
    }
  }

  const pendingCount = stats.pending ?? 0

  const filteredCount = useMemo(() => items.length, [items])
  // PR#3455 复审跟进: 列表被后端 le=500 截断而 stats 为全量计数, 命中时显式提示
  const listTruncated =
    items.length >= 500 &&
    (filter === 'all'
      ? (stats.total ?? 0) > items.length
      : filter === 'pending'
        ? (stats.pending ?? 0) > items.length
        : true)

  // ── [P1-3 审计修复] 批量审批 ──────────────────────────────────────────
  const pendingItems = useMemo(() => items.filter((it) => it.status === 'pending'), [items])
  const selectedPendingCount = useMemo(
    () => pendingItems.filter((it) => selectedIds.has(it.id)).length,
    [pendingItems, selectedIds],
  )
  const allSelected = pendingItems.length > 0 && selectedPendingCount === pendingItems.length

  const toggleSelect = (id: string) => {
    setSelectedIds((prev) => {
      const next = new Set(prev)
      if (next.has(id)) next.delete(id)
      else next.add(id)
      return next
    })
  }

  const toggleSelectAll = () => {
    setSelectedIds((prev) => {
      const next = new Set(prev)
      if (allSelected) {
        pendingItems.forEach((it) => next.delete(it.id))
      } else {
        pendingItems.forEach((it) => next.add(it.id))
      }
      return next
    })
  }

  /** 批量批准 / 批量拒绝: 二次确认后逐条调用现有单条 API; 失败项提示并保留未决状态 */
  const batchDecide = async (action: 'approve' | 'reject') => {
    const targets = items.filter((it) => it.status === 'pending' && selectedIds.has(it.id))
    if (targets.length === 0 || batchBusy) return
    const actionLabel = action === 'approve' ? '批量批准' : '批量拒绝'
    // R-010: 批量确认弹窗列出工具名 (截断展示), 不再只报数量
    const names = targets.slice(0, 5).map((t) => t.tool_name).join('、')
    const namesSuffix = targets.length > 5 ? ` 等` : ''
    const ok = await confirmDialog({
      title: `确认${actionLabel}`,
      message:
        action === 'approve'
          ? `确认${actionLabel} ${targets.length} 个 AI 工具调用（${names}${namesSuffix}）并立即执行？将逐条触发工具调用，可能产生资金/订单影响，不可撤销。`
          : `确认${actionLabel} ${targets.length} 个 AI 工具调用（${names}${namesSuffix}）？拒绝后请求将永久丢弃，并记入 RLHF 训练样本。`,
      confirmLabel: actionLabel,
      variant: 'destructive',
    })
    if (!ok) return
    setBatchBusy(true)
    const failed: string[] = []
    for (const rec of targets) {
      try {
        const res = await fetch(apiUrl(`/api/ai/approvals/${rec.id}/${action}`), {
          credentials: 'include',
          method: 'POST',
          headers: { 'Content-Type': 'application/json', ...(await authHeaders(true)) },
          body: JSON.stringify({ rating: null }),
        })
        if (await handleAuthError(res)) {
          // T3 审计 (2026-09-15): 会话过期即中止批量 —— 旧实现 continue 会把剩余
          // N-1 条继续打 401 并逐条重复触发 unauthorized 登出事件 (单条路径均 return)
          failed.push(rec.tool_name)
          toast.error(`${actionLabel}中止：会话已过期（前 ${targets.length - failed.length} 条已提交，其余未发送）`)
          break
        }
        const j = await res.json().catch(() => ({}))
        // 与单条 onApprove 同口径: needs_retry / execution_pending = 人审已过但执行通道失败, 计入失败项
        if (
          !res.ok ||
          !j?.success ||
          (action === 'approve' && (j?.needs_retry || j?.approval?.status === 'execution_pending'))
        ) {
          failed.push(rec.tool_name)
        }
      } catch {
        failed.push(rec.tool_name)
      }
    }
    setBatchBusy(false)
    setSelectedIds(new Set())
    if (failed.length === 0) {
      toast.success(`${actionLabel}完成：${targets.length} 条全部成功`)
    } else {
      toast.error(
        `${actionLabel}：${failed.length} 条失败（${failed.join('、')}），已保留未决状态，可稍后重试`,
      )
    }
    fetchList(true)
    fetchStats()
  }

  return (
    <div className="flex h-full flex-col bg-background">
      <div className="flex items-center gap-3 border-b bg-card px-3 py-1.5">
        <Bot className="h-4 w-4 text-blue-500" />
        <span className="text-xs font-semibold">
          AI 工具审批 {panel === 'queue' ? `(${filteredCount})` : ''}
        </span>
        <div className="flex gap-1 text-[11px]" role="tablist" aria-label="审批面板切换">
          <button
            type="button"
            role="tab"
            aria-selected={panel === 'queue'}
            aria-label="审批队列"
            onClick={() => setPanel('queue')}
            className={cn(
              'rounded px-2 py-0.5 transition-colors',
              panel === 'queue' ? 'bg-primary/15 text-primary' : 'text-muted-foreground hover:bg-muted',
            )}
          >
            审批队列
          </button>
          <button
            type="button"
            role="tab"
            aria-selected={panel === 'preauth'}
            aria-label="预授权规则"
            onClick={() => setPanel('preauth')}
            className={cn(
              'rounded px-2 py-0.5 transition-colors',
              panel === 'preauth' ? 'bg-amber-500/15 text-amber-700 dark:text-amber-300' : 'text-muted-foreground hover:bg-muted',
            )}
          >
            预授权规则
          </button>
          {/* [P0-1' 审计修复] AI 工具市场 tab */}
          <button
            type="button"
            role="tab"
            aria-selected={panel === 'toolMarket'}
            aria-label="AI 工具市场"
            onClick={() => setPanel('toolMarket')}
            className={cn(
              'rounded px-2 py-0.5 transition-colors',
              panel === 'toolMarket' ? 'bg-emerald-500/15 text-emerald-700 dark:text-emerald-300' : 'text-muted-foreground hover:bg-muted',
            )}
          >
            AI 工具市场
          </button>
          {/* DSH 迁移 (2026-08-17): AI 工具只读清单 tab 随 /api/ai/tools 端点删除 */}
        </div>
        {panel === 'queue' && (
          <>
            {(pendingCount > 0 || (stats.execution_pending ?? 0) > 0) &&
              filter !== 'pending' &&
              filter !== 'execution_pending' && (
              <span className="flex items-center gap-1 rounded bg-amber-500/15 px-1.5 py-0.5 text-[10px] text-amber-600 dark:text-amber-400">
                <AlertTriangle className="h-3 w-3" />
                {pendingCount > 0 ? `${pendingCount} 待审` : ''}
                {pendingCount > 0 && (stats.execution_pending ?? 0) > 0 ? ' · ' : ''}
                {(stats.execution_pending ?? 0) > 0
                  ? `${stats.execution_pending} 待重试`
                  : ''}
              </span>
            )}
            <div className="flex gap-1 text-[11px]">
              {FILTERS.map((f) => {
                const count =
                  f.id === 'all'
                    ? (stats.total ?? 0)
                    : (stats[f.id] ?? 0)
                const active = filter === f.id
                return (
                  <button
                    key={f.id}
                    type="button"
                    onClick={() => setFilter(f.id)}
                    aria-pressed={active}
                    className={cn(
                      'flex items-center gap-1 rounded px-2 py-0.5 transition-colors',
                      active ? 'bg-primary/15 text-primary' : 'text-muted-foreground hover:bg-muted',
                    )}
                  >
                    {f.label}
                    {count > 0 && (
                      <span className="rounded-full bg-muted px-1.5 text-[9px] font-mono tabular-nums">
                        {count}
                      </span>
                    )}
                  </button>
                )
              })}
            </div>
          </>
        )}
        <div className="ml-auto flex items-center gap-1">
          {panel === 'queue' && (
            <Button
              size="sm"
              variant="outline"
              className="h-6 gap-1 px-2 text-[10px]"
              onClick={() => {
                fetchList()
                fetchStats()
              }}
            >
              <RefreshCw className="h-3 w-3" />
              刷新
            </Button>
          )}
        </div>
      </div>
      {panel === 'toolMarket' ? (
        <ToolMarketPanel />
      ) : panel === 'preauth' ? (
        <PreAuthRulesPanel />
      ) : (
        <>
          {/* [P1-3 审计修复] 批量审批工具条: 全选 + 计数 + 批量批准 / 批量拒绝 (二次确认) */}
          {pendingItems.length > 0 && (
            <div className="flex items-center gap-2 border-b bg-card px-3 py-1 text-[11px]">
              <input
                type="checkbox"
                className="h-3.5 w-3.5 cursor-pointer accent-primary"
                checked={allSelected}
                onChange={toggleSelectAll}
                aria-label="全选待审批项"
              />
              <span className="text-muted-foreground">
                已选 {selectedPendingCount}/{pendingItems.length} 待审
              </span>
              <div className="ml-auto flex gap-1">
                <Button
                  size="sm"
                  variant="default"
                  className="h-6 gap-1 px-2 text-[10px]"
                  disabled={selectedPendingCount === 0 || batchBusy}
                  onClick={() => void batchDecide('approve')}
                  aria-label="批量批准选中审批项"
                >
                  <Check className="h-3 w-3" />
                  {batchBusy ? '处理中…' : '批量批准'}
                </Button>
                <Button
                  size="sm"
                  variant="outline"
                  className="h-6 gap-1 px-2 text-[10px] text-destructive"
                  disabled={selectedPendingCount === 0 || batchBusy}
                  onClick={() => void batchDecide('reject')}
                  aria-label="批量拒绝选中审批项"
                >
                  <X className="h-3 w-3" />
                  {batchBusy ? '处理中…' : '批量拒绝'}
                </Button>
              </div>
            </div>
          )}
          <ScrollArea className="flex-1">
          {loading ? (
            <div
              className="flex h-32 items-center justify-center text-xs text-muted-foreground"
              role="status"
              aria-live="polite"
            >
              加载审批…
            </div>
          ) : items.length === 0 ? (
            <div className="flex h-32 flex-col items-center justify-center gap-1 text-xs text-muted-foreground">
              <Bot className="h-5 w-5 opacity-40" />
              <div>暂无 {filter === 'all' ? '' : STATUS_META[filter as ApprovalStatus]?.label ?? ''}审批</div>
            </div>
          ) : (
            <>
              <div role="list" className="flex flex-col">
                {items.map((rec) => (
                  <ApprovalCard
                    key={rec.id}
                    rec={rec}
                    onApprove={onApprove}
                    onReject={onReject}
                    onRetryExecute={onRetryExecute}
                    selected={selectedIds.has(rec.id)}
                    onToggleSelect={toggleSelect}
                    disabledByBatch={batchBusy}
                  />
                ))}
              </div>
              {listTruncated && (
                <div
                  className="px-3 py-1.5 text-center text-[10px] text-muted-foreground"
                  data-testid="approvals-list-truncated"
                >
                  列表已达 500 条上限，仅显示部分记录；顶部统计角标为全量计数
                </div>
              )}
            </>
          )}
          </ScrollArea>
        </>
      )}
      <ApprovalsConfirmDialog />
    </div>
  )
}
