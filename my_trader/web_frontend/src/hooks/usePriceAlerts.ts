import { useEffect, useState, useRef } from 'react'
import { toast } from 'sonner'
import { useAppStore } from '@/stores/app'
import { notify } from '@/lib/notify'
import { safeGetLs, safeSetLs } from '@/lib/safeLs'

export interface PriceAlert {
  id: string
  instrumentId: string
  condition: 'above' | 'below'
  price: number
  note: string
  createdAt: number
  triggered: boolean
}

export interface VolumeAlert {
  id: string
  instrumentId: string
  condition: 'above' | 'below'
  volume: number
  note: string
  createdAt: number
  triggered: boolean
}

const STORAGE_KEY = 'hx-price-alerts'
const VOLUME_STORAGE_KEY = 'hx-volume-alerts'
const SHOWN_THROTTLE_MS = 10000
const SHOWN_MAX_AGE_MS = 60_000
const shownAlerts = new Map<string, number>()

/** 触发入口公共清扫：价格/成交量两条触发路径都要调，避免纯量预警场景只增不扫 */
function pruneShownAlerts(now: number) {
  if (shownAlerts.size > 200) {
    for (const [k, t] of shownAlerts) { if (now - t > SHOWN_MAX_AGE_MS) shownAlerts.delete(k) }
  }
}

/** CST 日历日键（跨日判定用；quote.timestamp_ns 为纳秒） */
function dayKeyOf(timestampNs: number): string {
  return new Date(timestampNs / 1e6).toLocaleDateString('en-CA', { timeZone: 'Asia/Shanghai' })
}

function loadAlerts(): PriceAlert[] {
  try {
    const raw = safeGetLs(STORAGE_KEY)
    return raw ? JSON.parse(raw) : []
  } catch { return [] }
}

function saveAlerts(alerts: PriceAlert[]) {
  safeSetLs(STORAGE_KEY, JSON.stringify(alerts.filter((a) => !a.triggered)))
}

let globalAlerts: PriceAlert[] = loadAlerts()
const listeners = new Set<() => void>()

function emitChange() {
  listeners.forEach((l) => l())
}

function subscribeAlerts(listener: () => void): () => void {
  listeners.add(listener)
  return () => { listeners.delete(listener) }
}

function getAlertsSnapshot(): PriceAlert[] {
  return globalAlerts
}

function addAlertGlobal(alert: Omit<PriceAlert, 'id' | 'createdAt' | 'triggered'>): PriceAlert {
  const newAlert: PriceAlert = {
    ...alert,
    id: `${alert.instrumentId}-${alert.condition}-${alert.price}-${Date.now()}`,
    createdAt: Date.now(),
    triggered: false,
  }
  globalAlerts = [...globalAlerts, newAlert]
  saveAlerts(globalAlerts)
  emitChange()
  return newAlert
}

function removeAlertGlobal(id: string) {
  globalAlerts = globalAlerts.filter((a) => a.id !== id)
  saveAlerts(globalAlerts)
  emitChange()
}

function clearTriggeredGlobal() {
  globalAlerts = globalAlerts.filter((a) => !a.triggered)
  saveAlerts(globalAlerts)
  emitChange()
}

function markTriggeredGlobal(ids: string[]) {
  const idSet = new Set(ids)
  globalAlerts = globalAlerts.map((a) => idSet.has(a.id) ? { ...a, triggered: true } : a)
  saveAlerts(globalAlerts)
  emitChange()
}

function reloadGlobal() {
  globalAlerts = loadAlerts()
  emitChange()
}

if (import.meta.hot) {
  import.meta.hot.dispose(() => {
    listeners.clear()
  })
}

export function usePriceAlerts() {
  const quotes = useAppStore((s) => s.quotes)
  const [alerts, setAlerts] = useState<PriceAlert[]>(getAlertsSnapshot)
  const prevQuotesRef = useRef(quotes)

  useEffect(() => {
    return subscribeAlerts(() => {
      setAlerts(getAlertsSnapshot())
    })
  }, [])

  useEffect(() => {
    const prev = prevQuotesRef.current
    prevQuotesRef.current = quotes
    const activeAlerts = globalAlerts.filter((a) => !a.triggered)
    const triggeredIds: string[] = []
    for (const alert of activeAlerts) {
      const prevQ = prev.get(alert.instrumentId)
      const q = quotes.get(alert.instrumentId)
      if (!q) continue
      const prevPrice = prevQ?.last_price
      const lp = q.last_price ?? null
      const triggered =
        lp != null && alert.condition === 'above'
          ? prevPrice != null && prevPrice < alert.price && lp >= alert.price
          : lp != null && alert.condition === 'below'
            ? prevPrice != null && prevPrice > alert.price && lp <= alert.price
            : false
      if (triggered) {
        triggeredIds.push(alert.id)
        const key = alert.id
        const now = Date.now()
        pruneShownAlerts(now)
        const last = shownAlerts.get(key) || 0
        if (now - last >= SHOWN_THROTTLE_MS) {
          shownAlerts.set(key, now)
          const direction = alert.condition === 'above' ? '突破' : '跌破'
          const msg = `价格预警: ${alert.instrumentId} ${direction} ${alert.price}`
          const detail = `当前价 ${(q.last_price ?? 0).toFixed(2)}${alert.note ? ` · ${alert.note}` : ''}`
          toast.warning(msg, { description: detail, duration: 8000 })
          notify({
            title: msg,
            body: detail,
            silent: false,
          }).catch(() => { /* notification unavailable */ })
        }
      }
    }
    if (triggeredIds.length > 0) {
      markTriggeredGlobal(triggeredIds)
    }
  }, [quotes])

  return {
    alerts,
    addAlert: addAlertGlobal,
    removeAlert: removeAlertGlobal,
    clearTriggered: clearTriggeredGlobal,
    reload: reloadGlobal,
  }
}

// ── 成交量预警 ────────────────────────────────────────────────────────────────

function loadVolumeAlerts(): VolumeAlert[] {
  try {
    const raw = safeGetLs(VOLUME_STORAGE_KEY)
    return raw ? JSON.parse(raw) : []
  } catch { return [] }
}

function saveVolumeAlerts(alerts: VolumeAlert[]) {
  safeSetLs(VOLUME_STORAGE_KEY, JSON.stringify(alerts.filter((a) => !a.triggered)))
}

let globalVolumeAlerts: VolumeAlert[] = loadVolumeAlerts()
const volumeListeners = new Set<() => void>()

function emitVolumeChange() {
  volumeListeners.forEach((l) => l())
}

// 模块级稳定引用：与价格预警的 addAlertGlobal/removeAlertGlobal 对齐，
// 消费方可安全放入 effect deps，不会每次渲染换引用。
function addVolumeAlertGlobal(alert: Omit<VolumeAlert, 'id' | 'createdAt' | 'triggered'>) {
  const newAlert: VolumeAlert = {
    ...alert,
    id: `vol-${alert.instrumentId}-${alert.condition}-${alert.volume}-${Date.now()}`,
    createdAt: Date.now(),
    triggered: false,
  }
  globalVolumeAlerts = [...globalVolumeAlerts, newAlert]
  saveVolumeAlerts(globalVolumeAlerts)
  emitVolumeChange()
}

function removeVolumeAlertGlobal(id: string) {
  globalVolumeAlerts = globalVolumeAlerts.filter((a) => a.id !== id)
  saveVolumeAlerts(globalVolumeAlerts)
  emitVolumeChange()
}

export function useVolumeAlerts() {
  const quotes = useAppStore((s) => s.quotes)
  const [alerts, setAlerts] = useState<VolumeAlert[]>(globalVolumeAlerts)
  const prevQuotesRef = useRef(quotes)

  useEffect(() => {
    const listener = () => setAlerts([...globalVolumeAlerts])
    volumeListeners.add(listener)
    return () => { volumeListeners.delete(listener) }
  }, [])

  useEffect(() => {
    const prev = prevQuotesRef.current
    prevQuotesRef.current = quotes
    const activeAlerts = globalVolumeAlerts.filter((a) => !a.triggered)
    const triggeredIds: string[] = []
    for (const alert of activeAlerts) {
      const q = quotes.get(alert.instrumentId)
      if (!q) continue
      const vol = q.volume ?? 0
      // P3 修复：成交量按日累计，跨日归零时昨日的巨量与今日开盘小量会形成
      // 「prevVol > 阈值 && vol <= 阈值」假穿越误报「缩量」——跨日时视 prev 为无数据
      const prevQ = prev.get(alert.instrumentId)
      const sameDay = prevQ?.timestamp_ns != null && q.timestamp_ns != null
        ? dayKeyOf(prevQ.timestamp_ns) === dayKeyOf(q.timestamp_ns)
        : true
      const prevVol = sameDay ? prevQ?.volume ?? 0 : 0
      if (vol <= 0) continue
      const triggered =
        alert.condition === 'above'
          ? prevVol < alert.volume && vol >= alert.volume
          : prevVol > alert.volume && vol <= alert.volume
      if (triggered) {
        triggeredIds.push(alert.id)
        const key = alert.id
        const now = Date.now()
        pruneShownAlerts(now)
        const last = shownAlerts.get(key) || 0
        if (now - last >= SHOWN_THROTTLE_MS) {
          shownAlerts.set(key, now)
          const direction = alert.condition === 'above' ? '放量' : '缩量'
          const msg = `成交量预警: ${alert.instrumentId} ${direction} ${alert.volume}`
          const detail = `当前量 ${vol}${alert.note ? ` · ${alert.note}` : ''}`
          toast.warning(msg, { description: detail, duration: 8000 })
          notify({ title: msg, body: detail, silent: false }).catch(() => { /* notification unavailable */ })
        }
      }
    }
    if (triggeredIds.length > 0) {
      const idSet = new Set(triggeredIds)
      globalVolumeAlerts = globalVolumeAlerts.map((a) => idSet.has(a.id) ? { ...a, triggered: true } : a)
      saveVolumeAlerts(globalVolumeAlerts)
      emitVolumeChange()
    }
  }, [quotes])

  const addAlert = addVolumeAlertGlobal
  const removeAlert = removeVolumeAlertGlobal

  return { alerts, addAlert, removeAlert }
}
