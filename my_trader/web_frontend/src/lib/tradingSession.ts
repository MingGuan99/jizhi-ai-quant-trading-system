/**
 * A 股交易时段判断 (北京时间, 与运行环境时区隔离).
 *
 * - 交易日：周一 - 周五
 * - 上午盘：09:30 - 11:30
 * - 下午盘：13:00 - 15:00
 *
 * `isAShareTradingNow` 是纯函数, 仅看周一-周五 + 时段, **不处理法定假日**, 适合作为
 * 后端日历不可用时的兜底. 真正含假日的判断走 `useTradingSession()` hook (调
 * /api/calendar/is_trading_now, sessionStorage 当日缓存 isTradingDay).
 */

import { useEffect, useState } from 'react'
import { apiUrl, authHeaders } from '@/lib/auth'
import { cstDateKey } from '@/lib/format'

export function isAShareTradingNow(now: Date = new Date()): boolean {
  const day = new Date(now.getTime() + 8 * 3600_000).getUTCDay()
  if (day === 0 || day === 6) return false
  const minutes = new Date(now.getTime() + 8 * 3600_000).getUTCHours() * 60 + now.getUTCMinutes()
  const morningStart = 9 * 60 + 30
  const morningEnd = 11 * 60 + 30
  const afternoonStart = 13 * 60
  const afternoonEnd = 15 * 60
  return (
    (minutes >= morningStart && minutes <= morningEnd) ||
    (minutes >= afternoonStart && minutes <= afternoonEnd)
  )
}

/** session 标签 — 与后端 /api/calendar/is_trading_now 输出对齐 */
export type TradingSessionLabel =
  | 'closed'
  | 'pre_open'
  | 'morning'
  | 'lunch'
  | 'afternoon'
  | 'after_close'

export interface TradingSessionState {
  /** 现在是否在交易时段 (集合 isTradingDay && 时间在 9:30-11:30 或 13:00-15:00) */
  isTradingNow: boolean
  /** 今天是否交易日 (含法定假日识别); null 表示尚未确定 (启动短瞬态) */
  isTradingDay: boolean | null
  session: TradingSessionLabel
  date: string
  /** 'api' 表示后端日历给的; 'fallback' 表示后端 fetch 失败走的纯函数 */
  source: 'api' | 'fallback' | 'pending'
}

const _SS_KEY = 'hx_trading_session_v1'

interface CachedTradingDay {
  date: string
  isTradingDay: boolean
}

function _todayStr(now: Date = new Date()): string {
  return cstDateKey(now.getTime())
}

export function _readCachedTradingDay(now: Date = new Date()): CachedTradingDay | null {
  try {
    const raw = sessionStorage.getItem(_SS_KEY)
    if (!raw) return null
    const parsed = JSON.parse(raw) as CachedTradingDay
    if (parsed.date !== _todayStr(now)) return null  // 跨日失效
    return parsed
  } catch {
    return null
  }
}

export function _writeCachedTradingDay(data: CachedTradingDay): void {
  try {
    sessionStorage.setItem(_SS_KEY, JSON.stringify(data))
  } catch { /* sessionStorage 不可用 */ }
}

export function _computeSession(
  now: Date,
  isTradingDay: boolean,
): { session: TradingSessionLabel; isTradingNow: boolean } {
  if (!isTradingDay) return { session: 'closed', isTradingNow: false }
  const minutes = new Date(now.getTime() + 8 * 3600_000).getUTCHours() * 60 + now.getUTCMinutes()
  if (minutes < 9 * 60 + 30) return { session: 'pre_open', isTradingNow: false }
  if (minutes <= 11 * 60 + 30) return { session: 'morning', isTradingNow: true }
  if (minutes < 13 * 60) return { session: 'lunch', isTradingNow: false }
  if (minutes <= 15 * 60) return { session: 'afternoon', isTradingNow: true }
  return { session: 'after_close', isTradingNow: false }
}

interface CalendarApiResponse {
  date: string
  is_trading_day: boolean
  is_trading_now: boolean
  session: TradingSessionLabel
}

async function _fetchCalendar(signal?: AbortSignal): Promise<CalendarApiResponse> {
  const res = await fetch(apiUrl('/api/calendar/is_trading_now'), {
    headers: await authHeaders(false),
    credentials: 'include',
    signal,
  })
  if (!res.ok) throw new Error(`/api/calendar/is_trading_now ${res.status}`)
  return res.json() as Promise<CalendarApiResponse>
}

/**
 * 返回当前交易时段状态.
 *
 * 启动时:
 *  1. sessionStorage 命中今日缓存 isTradingDay → 立即用缓存值算 session, source='api'
 *  2. 否则用 isAShareTradingNow() 纯函数兜底 (周末判断), source='pending'
 *  3. 异步 fetch /api/calendar/is_trading_now, 拿到权威值后:
 *     - 写入 sessionStorage (跨日自动失效)
 *     - 更新 state, source='api'
 *  4. fetch 失败 → source='fallback' (维持纯函数判断)
 *
 * 每 60s 重算 session 让时间窗口流转 (morning → lunch → afternoon → after_close).
 * 跨日时清缓存重新 fetch.
 */
export function useTradingSession(): TradingSessionState {
  const [state, setState] = useState<TradingSessionState>(() => {
    const now = new Date()
    const cached = _readCachedTradingDay(now)
    if (cached !== null) {
      const { session, isTradingNow } = _computeSession(now, cached.isTradingDay)
      return {
        isTradingNow,
        isTradingDay: cached.isTradingDay,
        session,
        date: cached.date,
        source: 'api',
      }
    }
    // 兜底 (尚未拿到后端结果): 周末判断
    const day = new Date(now.getTime() + 8 * 3600_000).getUTCDay()
    const fallbackTradingDay = day >= 1 && day <= 5
    const { session, isTradingNow } = _computeSession(now, fallbackTradingDay)
    return {
      isTradingNow,
      isTradingDay: null,
      session,
      date: _todayStr(now),
      source: 'pending',
    }
  })

  // 拉权威日历 (启动 + 跨日时)
  useEffect(() => {
    let cancelled = false
    const ctrl = new AbortController()

    const load = async () => {
      const now = new Date()
      const cached = _readCachedTradingDay(now)
      if (cached !== null) {
        // 缓存命中, 不重复拉
        const { session, isTradingNow } = _computeSession(now, cached.isTradingDay)
        if (!cancelled) {
          setState({
            isTradingNow,
            isTradingDay: cached.isTradingDay,
            session,
            date: cached.date,
            source: 'api',
          })
        }
        return
      }
      try {
        const data = await _fetchCalendar(ctrl.signal)
        if (cancelled) return
        _writeCachedTradingDay({ date: data.date, isTradingDay: data.is_trading_day })
        // 用后端 session/is_trading_now 直接覆盖 (后端时钟权威)
        setState({
          isTradingNow: data.is_trading_now,
          isTradingDay: data.is_trading_day,
          session: data.session,
          date: data.date,
          source: 'api',
        })
      } catch {
        if (cancelled) return
        const day = new Date(now.getTime() + 8 * 3600_000).getUTCDay()
        const fallbackTradingDay = day >= 1 && day <= 5
        const { session, isTradingNow } = _computeSession(now, fallbackTradingDay)
        setState({
          isTradingNow,
          isTradingDay: fallbackTradingDay,
          session,
          date: _todayStr(now),
          source: 'fallback',
        })
      }
    }

    load()
    return () => {
      cancelled = true
      ctrl.abort()
    }
  }, [state.date])

  // 60s tick — 重算 session/isTradingNow 让时段流转 (isTradingDay 不变, 取自 state)
  useEffect(() => {
    const tick = () => {
      setState((prev) => {
        const now = new Date()
        const today = _todayStr(now)
        if (today !== prev.date) {
          _writeCachedTradingDay({ date: '', isTradingDay: false })
          // 日期变化触发上面的日历 effect；昨日交易日结论不沿用到今天。
          return { isTradingNow: false, isTradingDay: null, session: 'closed', date: today, source: 'pending' }
        }
        if (prev.isTradingDay === null) return prev  // 等首次 fetch
        const { session, isTradingNow } = _computeSession(now, prev.isTradingDay)
        if (session === prev.session && isTradingNow === prev.isTradingNow && today === prev.date) {
          return prev
        }
        return { ...prev, session, isTradingNow, date: today }
      })
    }
    const id = setInterval(tick, 60_000)
    return () => clearInterval(id)
  }, [])

  return state
}
