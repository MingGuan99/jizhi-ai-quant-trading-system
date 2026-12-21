/**
 * 交易通道切换按钮（顶部 TopTabBar 用）.
 *
 * - 默认 ``xtquant_miniqmt``：交易走大QMT（bigqmt_rpc），行情走 MiniQMT
 *   （miniquote_xtdata，level1 全推）；
 * - 可切到 ``paper``（纸交易）；华鑫柜台已冻结，不出现在列表；
 * - 切换通过 POST /api/trade-channel 通知后端，状态写 localStorage 持久化；
 * - 后端 WS ``trade_channel_changed`` 事件可让多窗口同步.
 *
 * 状态来源：``stores/app.ts`` 的 ``tradeChannel`` / ``tradeChannelOptions`` /
 * ``level1WholeSubscribed``. 挂载时会向后端拉一次初始快照.
 */

import { useCallback, useEffect, useRef, useState } from 'react'
import { ChevronDown, Radio } from 'lucide-react'
import { toast } from 'sonner'
import { useAppStore } from '@/stores/app'
import type { TradeChannelSnapshot as Snapshot } from '@/types/tradeChannel'
import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { cn } from '@/lib/utils'
import { useConfirm } from '@/hooks/useConfirm'
import {
  channelRestartHint,
  formatTradeChannelSwitchError,
  isChannelSwitchBlocked,
  isChannelUnavailable,
  tradeChannelErrorDetail,
  withoutFrozenTradeChannels,
} from '@/lib/tradeChannel'


export function TradeChannelSwitcher() {
  const tradeChannel = useAppStore((s) => s.tradeChannel)
  const options = withoutFrozenTradeChannels(useAppStore((s) => s.tradeChannelOptions))
  const level1WholeSubscribed = useAppStore((s) => s.level1WholeSubscribed)
  const channelAvailable = useAppStore((s) => s.tradeChannelAvailable)
  const channelUnavailableReason = useAppStore((s) => s.tradeChannelUnavailableReason)
  const setTradeChannel = useAppStore((s) => s.setTradeChannel)
  const setTradeChannelOptions = useAppStore((s) => s.setTradeChannelOptions)
  const setLevel1WholeSubscribed = useAppStore((s) => s.setLevel1WholeSubscribed)
  const setTradeChannelAvailability = useAppStore((s) => s.setTradeChannelAvailability)

  const [open, setOpen] = useState(false)
  const [pending, setPending] = useState(false)
  const containerRef = useRef<HTMLDivElement>(null)
  // B4-002修复：listbox 键盘导航（ArrowUp/ArrowDown/Enter）
  const [focusIdx, setFocusIdx] = useState(-1)
  // F-009 (2026-08-16)：切实盘类通道前必须显式确认（真实资金风险 + 下单参数残留提醒）
  const { confirm: confirmDialog, ConfirmDialog: ChannelConfirmDialog } = useConfirm()
  // XTFE-002 (2026-08-17): 消费 GET /api/trade-channel 的 channel_diverged 对账字段 —
  // 引擎重启 fallback 后 Web 持久化通道与引擎实际路由不一致, 下单路由以引擎为准, 用户必须可见
  const [engineDiverged, setEngineDiverged] = useState<string | null>(null)
  const [restartOnlyReason, setRestartOnlyReason] = useState<string | null>(null)

  useEffect(() => {
    let cancelled = false
    async function syncFromBackend() {
      try {
        const res = await fetch(apiUrl('/api/trade-channel'), {
          headers: await authHeaders(),
          credentials: 'include',
        })
        if (await handleAuthError(res)) return
        if (!res.ok) return
        const snap = (await res.json()) as Snapshot
        if (cancelled) return
        if (Array.isArray(snap.available_channels) && snap.available_channels.length > 0) {
          setTradeChannelOptions(withoutFrozenTradeChannels(snap.available_channels))
        }
        if (snap.active_channel && snap.active_channel !== tradeChannel) {
          setTradeChannel(snap.active_channel)
        }
        setLevel1WholeSubscribed(!!snap.level1_whole_subscribed)
        // restart-only 只说明"不能运行时切通道"，不代表激活通道不可用；
        // 可用性一律按后端如实回答（旧的 false 覆盖会把在跑的通道标红）。
        setTradeChannelAvailability(
          snap.active_is_available !== false,
          snap.active_unavailable_reason || '',
        )
        if (snap.restart_only || snap.venue_routing_capability?.restart_only) {
          setRestartOnlyReason(
            snap.restart_reason
              || snap.venue_routing_capability?.reason
              || '公开动态 venue routing backend 不可用；运行时切换需重启引擎',
          )
        } else {
          setRestartOnlyReason(null)
        }
        if (snap.channel_diverged && typeof snap.engine_active_channel === 'string') {
          setEngineDiverged(snap.engine_active_channel)
          toast.warning(
            `引擎实际路由通道为「${snap.engine_active_channel}」，与 Web 配置不一致——下单可能未走所选通道`,
          )
        } else {
          setEngineDiverged(null)
        }
      } catch {
        // 后端未就绪：保留 localStorage 默认值，不弹错提示（首屏体验优先）
      }
    }
    void syncFromBackend()
    return () => { cancelled = true }
    // 仅挂载时同步一次；后续以 WS trade_channel_changed 推送为准
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [])

  useEffect(() => {
    if (!open) return
    function onClick(e: MouseEvent) {
      if (containerRef.current && !containerRef.current.contains(e.target as Node)) {
        setOpen(false)
      }
    }
    document.addEventListener('mousedown', onClick)
    return () => document.removeEventListener('mousedown', onClick)
  }, [open])

  const handleSelect = useCallback(
    async (id: string) => {
      if (id === tradeChannel || pending) {
        setOpen(false)
        return
      }
      // F-009 (2026-08-16)：切到实盘类通道（非 paper）前显式确认 —— 真实资金风险提示 +
      // 下单参数残留提醒（OrderEntry 的 price/qty/方向不会随通道切换自动清空）
      const target = options.find((o) => o.id === id)
      // XTFE-018 (2026-08-17): 确认弹窗前先置 pending —— 旧实现 confirm 期间可重复点击
      // 产生并发切换 POST (真实资金通道切换的防重缺口)
      setPending(true)
      setOpen(false)
      if (target && target.id !== 'paper') {
        const ok = await confirmDialog({
          title: '切换交易通道',
          message: `即将切换到「${target.label}」真实交易通道。下单参数不会自动清空，请切换后核对。确认切换？`,
          confirmLabel: '确认切换',
          variant: 'destructive',
        })
        if (!ok) {
          setPending(false)
          return
        }
      }
      toast.info(`正在切换到${target?.label || id}，请稍候…`)
      try {
        const res = await fetch(apiUrl('/api/trade-channel'), {
          method: 'POST',
          headers: await authHeaders(true),
          credentials: 'include',
          body: JSON.stringify({ channel: id }),
        })
        if (await handleAuthError(res)) {
          toast.error('通道切换失败：登录已失效，请重新登录')
          return
        }
        if (!res.ok) {
          let detail = `${res.status}`
          // F4: 409 detail 是 {message,...} dict, 须解包(直接 String 会得到 [object Object])
          try {
            const j = await res.json()
            detail = tradeChannelErrorDetail(j?.detail) || detail
          } catch { /* noop */ }
          toast.error(`通道切换失败：${formatTradeChannelSwitchError(res.status, String(detail), id)}`)
          return
        }
        const snap = (await res.json()) as Snapshot
        if (snap.active_channel) setTradeChannel(snap.active_channel)
        else setTradeChannel(id)
        setLevel1WholeSubscribed(!!snap.level1_whole_subscribed)
        setTradeChannelAvailability(
          snap.active_is_available !== false,
          snap.active_unavailable_reason || '',
        )
        if (snap.restart_only || snap.venue_routing_capability?.restart_only) {
          setRestartOnlyReason(
            snap.restart_reason
              || snap.venue_routing_capability?.reason
              || '公开动态 venue routing backend 不可用；运行时切换需重启引擎',
          )
        }
        if (snap.channel_diverged && typeof snap.engine_active_channel === 'string') {
          setEngineDiverged(snap.engine_active_channel)
        } else {
          setEngineDiverged(null)
        }
        // XTFE-003 (2026-08-17): 引擎部分告警 (部分标的重订阅失败等, P1-4 顶层 warnings
        // 字段) 必须透出 —— 与底栏 P1-6 对齐, 顶栏主入口此前静默丢弃
        if (snap.warnings && snap.warnings.length > 0) {
          toast.warning(`通道已切换 (带告警): ${snap.warnings.join('; ')}`)
        } else {
          toast.success(`已切换到 ${target?.label || id}`)
        }
      } catch {
        toast.error('通道切换失败：网络错误')
      } finally {
        setPending(false)
      }
    },
    [tradeChannel, pending, options, setTradeChannel, setLevel1WholeSubscribed, setTradeChannelAvailability, confirmDialog],
  )

  const handleListboxKeyDown = useCallback(
    (e: React.KeyboardEvent) => {
      const len = options.length
      if (len === 0) return
      if (e.key === 'ArrowDown') {
        e.preventDefault()
        setFocusIdx((prev) => (prev + 1) % len)
      } else if (e.key === 'ArrowUp') {
        e.preventDefault()
        setFocusIdx((prev) => (prev <= 0 ? len - 1 : prev - 1))
      } else if (e.key === 'Enter') {
        e.preventDefault()
        const idx = focusIdx >= 0 && focusIdx < len ? focusIdx : 0
        const opt = options[idx]
        if (!opt) return
        if (isChannelUnavailable(opt)) {
          toast.error(`无法切换到「${opt.label}」：${opt.unavailable_reason || '通道当前不可用'}`)
          return
        }
        // 与鼠标路径同一判据；``isChannelSwitchBlocked`` 已覆盖 restart-only /
        // switch_available / is_available 三种来源（2026-11-15 审计 P3）。
        if (isChannelSwitchBlocked(opt, !!restartOnlyReason) && opt.id !== tradeChannel) {
          toast.error(`无法运行时切换到「${opt.label}」：${channelRestartHint(opt)}`)
          return
        }
        void handleSelect(opt.id)
      } else if (e.key === 'Escape') {
        e.preventDefault()
        setOpen(false)
      }
    },
    [options, focusIdx, handleSelect, restartOnlyReason, tradeChannel],
  )

  const active = options.find((o) => o.id === tradeChannel)
  const activeLabel = active?.label || tradeChannel || '未配置'
  const isMiniqmt = tradeChannel === 'xtquant_miniqmt'
  const restartOnly = !!restartOnlyReason

  const tooltip = engineDiverged
    ? `⚠ 引擎实际路由通道「${engineDiverged}」与 Web 配置不一致，下单路由以引擎为准`
    : !channelAvailable
      ? `通道 ${activeLabel} 不可用：${channelUnavailableReason || '未知原因'}`
      : restartOnly
        ? `当前通道：${activeLabel}（运行时不支持切换通道，需重启引擎换模式）`
        : isMiniqmt
          ? `当前通道：${activeLabel}${level1WholeSubscribed ? '（level1 全推已订阅）' : '（level1 全推未就绪，等待 connect 完成）'}`
          : `当前通道：${activeLabel}`

  return (
    <div ref={containerRef} className="relative flex items-stretch border-l border-border/40">
      <button
        type="button"
        onClick={() => {
          setFocusIdx(-1)
          setOpen((v) => !v)
        }}
        title={tooltip}
        aria-label="切换交易通道"
        aria-haspopup="listbox"
        aria-expanded={open}
        disabled={pending}
        aria-busy={pending}
        className={cn(
          'flex shrink-0 items-center gap-1 px-2.5 text-[10px] font-medium transition-colors duration-75 cursor-pointer',
          'text-muted-foreground/80 hover:text-foreground hover:bg-white/[0.04]',
          channelAvailable && isMiniqmt && level1WholeSubscribed && 'text-emerald-500',
          channelAvailable && isMiniqmt && !level1WholeSubscribed && 'text-amber-500',
          channelAvailable && restartOnly && 'text-amber-500',
          engineDiverged && 'text-destructive hover:text-destructive/80',
          !channelAvailable && 'text-destructive hover:text-destructive/80',
          pending && 'opacity-50 cursor-wait',
        )}
        data-tauri-drag-region={false}
      >
        <Radio className="h-2.5 w-2.5 shrink-0" aria-hidden="true" />
        <span className="whitespace-nowrap">{pending ? '切换中…' : activeLabel}</span>
        <ChevronDown className={cn('h-2 w-2 shrink-0 transition-transform', open && 'rotate-180')} aria-hidden="true" />
      </button>

      {open && (
        <div
          role="listbox"
          aria-label="交易通道列表"
          tabIndex={0}
          onKeyDown={handleListboxKeyDown}
          className="absolute right-0 top-full z-50 mt-0 min-w-[240px] rounded-md border border-border bg-popover text-popover-foreground shadow-xl shadow-black/40 focus:outline-none"
        >
          <div className="py-1">
            {restartOnlyReason && (
              <div
                role="status"
                data-testid="trade-channel-restart-only"
                className="mx-2 mb-1 rounded border border-amber-500/30 bg-amber-500/10 px-2 py-1.5 text-[10px] leading-snug text-amber-500"
              >
                <div className="font-medium">不能运行时切换通道</div>
                {/* 长原因只在这里出现一次；每行只给该通道的重启方式 */}
                <div className="mt-0.5">{restartOnlyReason}</div>
              </div>
            )}
            {options.map((opt, idx) => {
              const isActive = opt.id === tradeChannel
              // 「不可用」与「需重启才能切」是两件事：前者说明通道本身跑不了，
              // 后者只是 rc8 没有运行时重路由能力。旧实现把两者混成一句长文案，
              // 连正在跑的激活通道也被贴「不可用」。
              const optUnavailable = isChannelUnavailable(opt)
              const optBlocked = isChannelSwitchBlocked(opt, restartOnly)
              // 激活通道就是当前在跑的那条：即便运行时切不了，也不该被禁用/标灰，
              // 点它只是关闭下拉（handleSelect 对同通道早退）。
              const restartBlocked = optBlocked && !isActive && !optUnavailable
              const optDisabled = optUnavailable || restartBlocked
              const optionDetail = optUnavailable
                ? opt.unavailable_reason || '通道当前不可用'
                : restartBlocked
                  ? channelRestartHint(opt)
                  : opt.description
              return (
                <button
                  key={opt.id}
                  type="button"
                  role="option"
                  aria-selected={isActive}
                  aria-disabled={optDisabled}
                  onClick={() => {
                    // 不可切换的目标禁止 POST（与键盘路径对齐），但必须弹出原因——
                    // 旧实现静默忽略，用户只看到「纸交易无法切换」。
                    if (optUnavailable) {
                      toast.error(`无法切换到「${opt.label}」：${optionDetail}`)
                      return
                    }
                    if (restartBlocked) {
                      toast.error(`无法运行时切换到「${opt.label}」：${optionDetail}`)
                      return
                    }
                    void handleSelect(opt.id)
                  }}
                  className={cn(
                    'flex w-full items-start gap-2 px-3 py-2 text-left transition-colors',
                    isActive ? 'bg-primary/15 text-primary' : 'hover:bg-accent',
                    focusIdx === idx && 'ring-2 ring-primary ring-inset bg-accent',
                    optDisabled ? 'cursor-not-allowed opacity-60' : 'cursor-pointer',
                  )}
                  title={optDisabled ? optionDetail : opt.description}
                >
                  <Radio
                    className={cn(
                      'h-3 w-3 mt-0.5 shrink-0',
                      isActive ? 'text-primary' : 'text-muted-foreground/60',
                      optUnavailable && 'text-destructive',
                      restartBlocked && 'text-amber-500',
                    )}
                    aria-hidden="true"
                  />
                  <div className="flex-1 min-w-0">
                    <div className="flex items-center gap-1.5">
                      <span className="text-[12px] font-medium">{opt.label}</span>
                      {isActive && (
                        <span className="text-[9px] px-1 rounded bg-primary/20 text-primary">当前</span>
                      )}
                      {opt.is_default && (
                        <span className="text-[9px] px-1 rounded bg-primary/20 text-primary">默认</span>
                      )}
                      {opt.requires_windows && (
                        <span className="text-[9px] px-1 rounded bg-amber-500/20 text-amber-500">Windows</span>
                      )}
                      {optUnavailable && (
                        <span className="text-[9px] px-1 rounded bg-destructive/20 text-destructive">不可用</span>
                      )}
                      {restartBlocked && (
                        <span className="text-[9px] px-1 rounded bg-amber-500/20 text-amber-500">需重启切换</span>
                      )}
                    </div>
                    <div className="text-[10px] text-muted-foreground mt-0.5 leading-snug">
                      {optionDetail}
                    </div>
                  </div>
                </button>
              )
            })}
          </div>
        </div>
      )}
      <ChannelConfirmDialog />
    </div>
  )
}
