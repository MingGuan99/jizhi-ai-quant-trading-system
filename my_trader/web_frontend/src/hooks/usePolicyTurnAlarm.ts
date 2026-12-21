/**
 * 重大政策转折点警报的数据钩子（2026-12-05 用户裁决）。
 *
 * - 每 10 秒轮询 ``GET /api/intel/policy_turn?hours=24``（后端由盘中实时扫描写入）；
 *   页签隐藏时照常轮询——警报的意义就是在人没盯着屏幕时把人叫回来。
 * - 「已知晓」只记在本机 localStorage（按 event_key），后端无写入口。
 * - 读库失败（ok=false）或网络失败连续 3 次 → channelError，界面据此提示
 *   「警报通道异常」，不把取不到当成平安无事；未登录（401/403）不算通道异常。
 */
import { useCallback, useEffect, useRef, useState } from 'react'
import { fetchWithAuth } from '@/lib/auth'

export const POLICY_TURN_POLL_MS = 10_000
export const POLICY_TURN_ACK_KEY = 'mt-policy-turn-acked'
const ACK_CAP = 200
const ERROR_STREAK = 3

export interface PolicyTurnEvent {
  id: number
  event_key: string
  ts: string
  level: 'red' | 'orange'
  body: string
  signals: string
  title: string
  url: string
  source_id: string
  published_at: string
}

interface PolicyTurnPayload {
  ok?: unknown
  events?: unknown
}

function isEvent(x: unknown): x is PolicyTurnEvent {
  if (!x || typeof x !== 'object') return false
  const e = x as Record<string, unknown>
  return (
    typeof e.event_key === 'string' &&
    typeof e.title === 'string' &&
    (e.level === 'red' || e.level === 'orange')
  )
}

export function readAcked(): string[] {
  try {
    const raw = localStorage.getItem(POLICY_TURN_ACK_KEY)
    const v = raw ? (JSON.parse(raw) as unknown) : []
    return Array.isArray(v) ? v.filter((k): k is string => typeof k === 'string') : []
  } catch {
    return []
  }
}

function writeAcked(keys: string[]): void {
  try {
    localStorage.setItem(POLICY_TURN_ACK_KEY, JSON.stringify(keys.slice(-ACK_CAP)))
  } catch {
    /* 隐私模式等写失败：本次会话内仍按内存状态确认 */
  }
}

export interface PolicyTurnAlarmState {
  /** 未确认的事件（新→旧） */
  pending: PolicyTurnEvent[]
  channelError: boolean
  ack: (eventKey: string) => void
}

export function usePolicyTurnAlarm(): PolicyTurnAlarmState {
  const [events, setEvents] = useState<PolicyTurnEvent[]>([])
  const [acked, setAcked] = useState<string[]>(() => readAcked())
  const [channelError, setChannelError] = useState(false)
  const failStreak = useRef(0)

  useEffect(() => {
    let cancelled = false
    const fail = (): void => {
      failStreak.current += 1
      if (failStreak.current >= ERROR_STREAK) setChannelError(true)
    }
    const load = async (): Promise<void> => {
      try {
        const { data, ok, status } = await fetchWithAuth<PolicyTurnPayload>(
          '/api/intel/policy_turn?hours=24&limit=20',
        )
        if (cancelled) return
        if (status === 401 || status === 403) return
        if (!ok || !data || data.ok !== true || !Array.isArray(data.events)) {
          fail()
          return
        }
        failStreak.current = 0
        setChannelError(false)
        setEvents(data.events.filter(isEvent))
      } catch {
        if (!cancelled) fail()
      }
    }
    void load()
    const timer = window.setInterval(() => {
      void load()
    }, POLICY_TURN_POLL_MS)
    return () => {
      cancelled = true
      window.clearInterval(timer)
    }
  }, [])

  const ack = useCallback((eventKey: string) => {
    setAcked((prev) => {
      if (prev.includes(eventKey)) return prev
      const next = [...prev, eventKey]
      writeAcked(next)
      return next
    })
  }, [])

  const pending = events.filter((e) => !acked.includes(e.event_key))
  return { pending, channelError, ack }
}
