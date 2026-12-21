import { useEffect, useRef, useCallback, useState } from 'react'
import { useAppStore } from '@/stores/app'
import { devNoop } from '@/lib/utils'
import { isSoundEnabled } from '@/lib/sound'

// ── 类型 & 默认配置 ──────────────────────────────────────────────────────────

export type SoundType = 'orderFilled' | 'orderCancelled' | 'orderRejected' | 'orderAccepted' | 'priceAlert' | 'emergencyStop'

export interface SoundAlertConfig {
  orderFilled: boolean
  orderCancelled: boolean
  orderRejected: boolean
  orderAccepted: boolean
  priceAlert: boolean
  emergencyStop: boolean
  volume: number
}

const DEFAULT_CONFIG: SoundAlertConfig = {
  orderFilled: true,
  orderCancelled: true,
  orderRejected: true,
  orderAccepted: true,
  priceAlert: true,
  emergencyStop: true,
  volume: 0.3,
}

const STORAGE_KEY = 'hx_sound_alert_config'

// ── 频率 & 时长映射 ──────────────────────────────────────────────────────────

const FREQ_MAP: Record<SoundType, number> = {
  orderFilled: 880,
  orderCancelled: 440,
  orderRejected: 220,
  orderAccepted: 550,
  priceAlert: 660,
  emergencyStop: 1000,
}

const DURATION_MAP: Record<SoundType, number> = {
  orderFilled: 150,
  orderCancelled: 150,
  orderRejected: 150,
  orderAccepted: 80,
  priceAlert: 150,
  emergencyStop: 300, // 紧急停止用更长时长的双响
}

// ── 配置持久化 ───────────────────────────────────────────────────────────────

function loadConfig(): SoundAlertConfig {
  try {
    const raw = localStorage.getItem(STORAGE_KEY)
    if (!raw) return { ...DEFAULT_CONFIG }
    const parsed = JSON.parse(raw) as Partial<SoundAlertConfig>
    return { ...DEFAULT_CONFIG, ...parsed }
  } catch {
    return { ...DEFAULT_CONFIG }
  }
}

function saveConfig(cfg: SoundAlertConfig): void {
  try {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(cfg))
  } catch { devNoop('sound:saveConfig') }
}

// ── Web Audio API 播放 ───────────────────────────────────────────────────────

let audioCtx: AudioContext | null = null

function getAudioContext(): AudioContext {
  if (!audioCtx) {
    audioCtx = new AudioContext()
  }
  // 如果上下文被浏览器暂停（自动播放策略），尝试恢复
  if (audioCtx.state === 'suspended') {
    audioCtx.resume().catch(() => { /* noop */ })
  }
  return audioCtx
}

/**
 * 播放指定类型的提示音。
 *
 * - emergencyStop 使用双响（两声短促蜂鸣）
 * - 其余类型为单响
 */
export function playSound(type: SoundType): void {
  // B5-002修复：尊重全局声音开关（isSoundEnabled），与 useNotifications 对齐
  if (!isSoundEnabled()) return
  const cfg = loadConfig()
  // 检查该类型是否启用
  if (!cfg[type]) return
  if (cfg.volume <= 0) return

  try {
    const ctx = getAudioContext()
    const freq = FREQ_MAP[type]
    const duration = DURATION_MAP[type]

    if (type === 'emergencyStop') {
      // 双响：两声间隔 100ms
      playBeep(ctx, freq, 120, cfg.volume, 0)
      playBeep(ctx, freq, 120, cfg.volume, 220)
    } else {
      playBeep(ctx, freq, duration, cfg.volume, 0)
    }
  } catch { devNoop('sound:playBeep') }
}

function playBeep(
  ctx: AudioContext,
  freq: number,
  durationMs: number,
  volume: number,
  delayMs: number,
): void {
  const osc = ctx.createOscillator()
  const gain = ctx.createGain()
  osc.connect(gain)
  gain.connect(ctx.destination)
  osc.frequency.value = freq
  osc.type = 'sine'

  const startTime = ctx.currentTime + delayMs / 1000
  const endTime = startTime + durationMs / 1000

  // 淡入淡出避免爆音
  gain.gain.setValueAtTime(0, startTime)
  gain.gain.linearRampToValueAtTime(volume, startTime + 0.005)
  gain.gain.setValueAtTime(volume, endTime - 0.005)
  gain.gain.linearRampToValueAtTime(0, endTime)

  osc.start(startTime)
  osc.stop(endTime)
  osc.onended = () => {
    osc.disconnect()
    gain.disconnect()
  }
}

// ── React Hook ───────────────────────────────────────────────────────────────

/**
 * useSoundAlerts
 *
 * 订阅 Zustand store 的订单流，当出现新的成交/撤单/废单事件时自动播放提示音。
 * 同时暴露 playSound() 供外部（如价格告警、紧急停止）手动触发。
 */
export function useSoundAlerts(): {
  config: SoundAlertConfig
  updateConfig: (patch: Partial<SoundAlertConfig>) => void
  playSound: (type: SoundType) => void
} {
  const orders = useAppStore((s) => s.orders)
  const seenRef = useRef(new Set<string>())
  const isFirstMountRef = useRef(true)
  const [config, setConfig] = useState<SoundAlertConfig>(loadConfig)

  // 订阅订单流，自动播放
  useEffect(() => {
    if (orders.length === 0) {
      seenRef.current.clear()
      return
    }

    const seen = seenRef.current
    const keyOf = (orderId: string, status: string) => `${orderId}::${status}`

    if (isFirstMountRef.current) {
      for (const o of orders) {
        seen.add(keyOf(o.order_id, o.status))
      }
      isFirstMountRef.current = false
      return
    }

    for (const o of orders) {
      const key = keyOf(o.order_id, o.status)
      if (seen.has(key)) continue
      seen.add(key)

      switch (o.status) {
        case 'FILLED':
          playSound('orderFilled')
          break
        case 'CANCELED':
          playSound('orderCancelled')
          break
        case 'REJECTED':
          playSound('orderRejected')
          break
      }
    }

    // 防止 seen 集合无限增长
    if (seen.size > 3000) {
      const currentKeys = new Set(orders.map((o) => keyOf(o.order_id, o.status)))
      for (const k of seen) {
        if (!currentKeys.has(k)) seen.delete(k)
      }
    }
  }, [orders])

  const updateConfig = useCallback((patch: Partial<SoundAlertConfig>) => {
    setConfig((prev) => {
      const next = { ...prev, ...patch }
      saveConfig(next)
      return next
    })
  }, [])

  return { config, updateConfig, playSound }
}
