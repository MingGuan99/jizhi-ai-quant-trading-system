import { devNoop } from '@/lib/utils'

const SOUND_ENABLED_KEY = 'hx-sound-enabled'
const SOUND_VOLUME_KEY = 'hx-sound-volume'

export function isSoundEnabled(): boolean {
  try { return localStorage.getItem(SOUND_ENABLED_KEY) !== 'false' } catch { return true }
}

export function setSoundEnabled(v: boolean) {
  try { localStorage.setItem(SOUND_ENABLED_KEY, String(v)) } catch { devNoop('sound:setSoundEnabled') }
}

export function getSoundVolume(): number {
  try { const v = parseFloat(localStorage.getItem(SOUND_VOLUME_KEY) || '0.3'); return isFinite(v) ? Math.min(1, Math.max(0, v)) : 0.3 } catch { return 0.3 }
}

export function setSoundVolume(v: number) {
  try { localStorage.setItem(SOUND_VOLUME_KEY, String(Math.min(1, Math.max(0, v)))) } catch { devNoop('sound:setSoundVolume') }
}