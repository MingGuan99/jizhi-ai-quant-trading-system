/**
 * 重大政策转折点 —— 最高级别全屏警报（2026-12-05 用户裁决）。
 *
 * red：全屏红色闪烁覆盖层 + 循环警笛 + 系统通知，直到操作人员点「已知晓」。
 * orange：常驻 toast（不响警笛），点「知道了」确认。
 * 判定口径见 data/wechat_archive/爱在冰川_重大转折点警报规则.md；后端识别在
 * my_trader_pkg/intel/policy_turn.py。这里只负责把人叫醒，不做任何交易动作。
 */
import { useEffect, useRef } from 'react'
import { createPortal } from 'react-dom'
import { AlertTriangle, ExternalLink } from 'lucide-react'
import { toast } from 'sonner'
import { notify } from '@/lib/notify'
import { startSiren, type SirenHandle } from '@/lib/siren'
import { safeHref } from '@/lib/utils'
import { usePolicyTurnAlarm, type PolicyTurnEvent } from '@/hooks/usePolicyTurnAlarm'

const SIX_QUESTIONS = [
  '谁发的：国常会 / 政治局 / 一行一局一会，还是单个部委？',
  '有没有“首次”出现的新提法？',
  '是组合拳、连续出台，还是单一政策？',
  '有没有真金白银（资金规模、国家队直接买入）？',
  '力度比市场预期大还是小？',
  '市场跌够了没有（极端下跌家数、千股跌停、国家队已在托底）？',
]

function fmtTime(iso: string): string {
  const m = /T(\d{2}:\d{2}:\d{2})/.exec(iso)
  const d = /^(\d{4}-\d{2}-\d{2})/.exec(iso)
  return m && d ? `${d[1]} ${m[1]}` : iso || '未知'
}

function RedAlarm({ event, onAck }: { event: PolicyTurnEvent; onAck: () => void }) {
  const href = safeHref(event.url)
  return createPortal(
    <div
      role="alertdialog"
      aria-modal="true"
      aria-labelledby="policy-turn-title"
      data-testid="policy-turn-alarm"
      className="fixed inset-0 z-[10000] flex items-center justify-center p-4"
    >
      <div className="absolute inset-0 bg-red-700/80 animate-pulse motion-reduce:animate-none" />
      <div className="absolute inset-0 border-[12px] border-red-500 animate-pulse motion-reduce:animate-none" />
      <div className="relative flex max-h-[90vh] w-full max-w-3xl flex-col overflow-y-auto rounded-xl border-4 border-yellow-300 bg-zinc-950 p-6 text-white shadow-2xl">
        <div className="flex items-center gap-3 text-yellow-300">
          <span className="relative flex h-10 w-10 items-center justify-center">
            <span className="absolute inline-flex h-full w-full rounded-full bg-yellow-400 opacity-75 animate-ping motion-reduce:animate-none" />
            <AlertTriangle className="relative h-8 w-8" aria-hidden />
          </span>
          <span className="text-2xl font-black tracking-widest">最高级别警报 · 重大政策转折点</span>
        </div>
        <h2 id="policy-turn-title" className="mt-4 text-2xl font-bold leading-snug">
          {event.title}
        </h2>
        <dl className="mt-3 grid grid-cols-[auto_1fr] gap-x-3 gap-y-1 text-sm text-zinc-300">
          <dt>发声主体</dt>
          <dd className="font-semibold text-white">{event.body}</dd>
          <dt>命中信号</dt>
          <dd className="font-semibold text-white">{event.signals}</dd>
          <dt>发布时间</dt>
          <dd>{fmtTime(event.published_at || event.ts)}</dd>
          <dt>来源</dt>
          <dd className="flex items-center gap-1">
            {event.source_id || '未知'}
            {href && (
              <a href={href} target="_blank" rel="noreferrer" className="inline-flex items-center gap-0.5 text-sky-300 underline">
                原文 <ExternalLink className="h-3 w-3" aria-hidden />
              </a>
            )}
          </dd>
        </dl>
        <div className="mt-4 rounded-md bg-zinc-900 p-3 text-sm">
          <div className="mb-1 font-semibold text-yellow-300">先过六问，再抢下一个可交易时点</div>
          <ol className="list-decimal space-y-0.5 pl-5 text-zinc-200">
            {SIX_QUESTIONS.map((q) => (
              <li key={q}>{q}</li>
            ))}
          </ol>
        </div>
        <button
          type="button"
          autoFocus
          onClick={onAck}
          className="mt-5 rounded-lg bg-yellow-400 px-6 py-3 text-lg font-black text-black hover:bg-yellow-300 focus:outline-none focus:ring-4 focus:ring-yellow-200"
        >
          已知晓（停止警报）
        </button>
      </div>
    </div>,
    document.body,
  )
}

export function PolicyTurnAlarm() {
  const { pending, channelError, ack } = usePolicyTurnAlarm()
  const red = pending.find((e) => e.level === 'red') ?? null
  const redKey = red?.event_key ?? null
  const siren = useRef<SirenHandle | null>(null)
  const notified = useRef<Set<string>>(new Set())
  const toasted = useRef<Set<string>>(new Set())

  // 红色：警笛循环到确认；换成下一条未确认红色时不断响
  useEffect(() => {
    if (!redKey) return
    siren.current = startSiren()
    return () => {
      siren.current?.stop()
      siren.current = null
    }
  }, [redKey])

  // 红色：系统通知（窗口最小化时也能看到），每个事件一次
  useEffect(() => {
    if (!red || notified.current.has(red.event_key)) return
    notified.current.add(red.event_key)
    void notify({ title: '最高级别警报：重大政策转折点', body: red.title, level: 'error' })
  }, [red])

  // 橙色：常驻 toast，每个事件一次
  useEffect(() => {
    for (const e of pending) {
      if (e.level !== 'orange' || toasted.current.has(e.event_key)) continue
      toasted.current.add(e.event_key)
      toast.warning(`重要政策信号：${e.body}`, {
        id: `policy-turn-${e.event_key}`,
        description: e.title,
        duration: Infinity,
        action: { label: '知道了', onClick: () => ack(e.event_key) },
      })
    }
  }, [pending, ack])

  return (
    <>
      {red && <RedAlarm event={red} onAck={() => ack(red.event_key)} />}
      {channelError && (
        <div
          role="status"
          data-testid="policy-turn-channel-error"
          className="fixed bottom-2 left-2 z-[9999] rounded bg-amber-600 px-2 py-1 text-xs text-white shadow"
        >
          转折点警报通道异常：暂时取不到政策警报
        </div>
      )}
    </>
  )
}
