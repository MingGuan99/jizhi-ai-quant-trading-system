/**
 * 最高级别警报音：双音交替的循环警笛，直到调用方 stop()。
 *
 * 只服务「重大政策转折点」全屏警报（2026-12-05 用户裁决：循环响到人工确认）。
 * 与 useSoundAlerts 的单次短响不同；不受全局声音开关约束——那是普通提示音的偏好，
 * 最高级别警报必须能惊醒人。浏览器 / WebView 在无用户交互时可能拒绝出声，
 * 这里 resume() 兜底，失败也不抛（全屏动画仍在）。
 */

const HIGH_HZ = 960
const LOW_HZ = 640
const HALF_PERIOD_MS = 450
const GAIN = 0.35

export interface SirenHandle {
  stop: () => void
}

type AudioCtor = typeof AudioContext

function audioCtor(): AudioCtor | null {
  const w = window as unknown as { AudioContext?: AudioCtor; webkitAudioContext?: AudioCtor }
  return w.AudioContext ?? w.webkitAudioContext ?? null
}

export function startSiren(): SirenHandle {
  const Ctor = audioCtor()
  if (!Ctor) return { stop: () => undefined }
  let ctx: AudioContext
  try {
    ctx = new Ctor()
  } catch {
    return { stop: () => undefined }
  }
  const osc = ctx.createOscillator()
  const gain = ctx.createGain()
  osc.type = 'square'
  osc.frequency.value = HIGH_HZ
  gain.gain.value = GAIN
  osc.connect(gain)
  gain.connect(ctx.destination)
  void ctx.resume?.().catch(() => undefined)
  osc.start()
  let high = true
  const timer = window.setInterval(() => {
    high = !high
    osc.frequency.value = high ? HIGH_HZ : LOW_HZ
  }, HALF_PERIOD_MS)
  let stopped = false
  return {
    stop: () => {
      if (stopped) return
      stopped = true
      window.clearInterval(timer)
      try {
        osc.stop()
      } catch {
        /* 已停 */
      }
      void ctx.close?.().catch(() => undefined)
    },
  }
}
