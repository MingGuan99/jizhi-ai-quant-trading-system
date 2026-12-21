/**
 * N-P3-4 / E-P1-10: 剪贴板写入统一入口
 *
 * 优先序：Tauri clipboard-manager → navigator.clipboard → execCommand。
 * 浏览器环境自动跳过 Tauri 分支。
 */
import { getIsTauri } from './tauri'

export async function writeClipboardText(text: string): Promise<boolean> {
  if (getIsTauri()) {
    try {
      const { writeText } = await import('@tauri-apps/plugin-clipboard-manager')
      await writeText(text)
      return true
    } catch {
      // 降级浏览器 API
    }
  }

  if (typeof navigator !== 'undefined' && navigator.clipboard?.writeText) {
    try {
      await navigator.clipboard.writeText(text)
      return true
    } catch {
      // 降级 execCommand
    }
  }

  if (typeof document !== 'undefined') {
    try {
      const ta = document.createElement('textarea')
      ta.value = text
      ta.setAttribute('readonly', '')
      ta.style.position = 'fixed'
      ta.style.left = '-9999px'
      document.body.appendChild(ta)
      ta.select()
      const ok = document.execCommand('copy')
      document.body.removeChild(ta)
      if (ok) return true
    } catch {
      // 全失败 → toast
    }
  }

  const { toast } = await import('sonner')
  toast.error('复制失败：剪贴板不可用')
  return false
}
