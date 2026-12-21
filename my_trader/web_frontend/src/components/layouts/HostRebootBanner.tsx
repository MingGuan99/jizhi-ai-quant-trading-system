import { useEffect, useState } from 'react'
import { AlertTriangle, X } from 'lucide-react'
import { apiUrl } from '@/lib/auth'

/**
 * R11 ⚖C-8（2026-09-24 用户裁决「横幅」）：Windows 待重启防御横幅。
 *
 * OS 强制重启与睡眠同级风险：安装了系统更新 / 挂起文件重命名后，Windows 可能
 * 在未预期时自动重启，中断行情推送、条件单触发与策略。后端
 * ``my_trader_pkg.common.host_power.pending_reboot_status`` 做**只读**注册表
 * 检测，经 ``GET /api/health`` 的 ``host.reboot`` 段透出三态：
 *
 * - ``required``：命中待重启标记 ⇒ 顶栏显示本横幅（可关闭）；
 * - ``not_required``：不需要重启 ⇒ **不显示**；
 * - ``unknown``：非 Windows / 注册表读取失败 ⇒ **不显示**（不猜、不误报）。
 *
 * 开机身份已确认时，按本次开机及原因组记忆关闭状态。
 * 开机身份未知时，仅在当前页面记忆关闭状态。
 */

type RebootState = 'required' | 'not_required' | 'unknown'

interface RebootStatus {
  state: RebootState
  reasons: string[]
  reason_codes?: string[]
  boot_id?: string | null
  detail: string | null
}

const DISMISS_KEY = 'hx-reboot-banner-dismissed-v2'

function readDismissed(): string {
  try {
    return localStorage.getItem(DISMISS_KEY) ?? ''
  } catch {
    return ''
  }
}

function writeDismissed(sig: string): void {
  try {
    if (sig) localStorage.setItem(DISMISS_KEY, sig)
    else localStorage.removeItem(DISMISS_KEY)
  } catch {
    /* 隐私模式等写入失败：忽略，仅本次会话内不再显示 */
  }
}

export function HostRebootBanner() {
  const [status, setStatus] = useState<RebootStatus | null>(null)
  const [dismissedSig, setDismissedSig] = useState<string>(readDismissed)
  const [pageDismissedSig, setPageDismissedSig] = useState('')

  useEffect(() => {
    let cancelled = false
    let issued = 0
    let applied = 0
    function syncDismissal(event: StorageEvent) {
      if (event.key === DISMISS_KEY || event.key === null) setDismissedSig(readDismissed())
    }
    window.addEventListener('storage', syncDismissal)
    async function load() {
      const sequence = ++issued
      try {
        const r = await fetch(apiUrl('/api/health'), { credentials: 'include' })
        if (!r.ok) return
        const body = (await r.json()) as { host?: { reboot?: RebootStatus } }
        const reboot = body?.host?.reboot
        if (cancelled || !reboot || sequence < applied) return
        applied = sequence
        if (reboot.state === 'not_required') {
          writeDismissed('')
          setDismissedSig('')
          setPageDismissedSig('')
        }
        setStatus({
          state: reboot.state,
          reasons: Array.isArray(reboot.reasons) ? reboot.reasons : [],
          reason_codes: Array.isArray(reboot.reason_codes) ? reboot.reason_codes : undefined,
          boot_id: reboot.boot_id ?? null,
          detail: reboot.detail ?? null,
        })
      } catch {
        // 后端瞬断/重启: 保持上次状态, 下一轮轮询自动恢复
      }
    }
    void load()
    // 待重启状态变化慢（安装/更新触发），60s 轮询足够且开销极小
    const timer = setInterval(() => void load(), 60_000)
    return () => {
      cancelled = true
      clearInterval(timer)
      window.removeEventListener('storage', syncDismissal)
    }
  }, [])

  // unknown / not_required 一律不显示 —— 非 Windows 或读失败绝不误报「需要重启」
  if (!status || status.state !== 'required') return null

  const codes = status.reason_codes?.length ? status.reason_codes : status.reasons
  const bootId = typeof status.boot_id === 'string' ? status.boot_id.trim() : ''
  const reasonGroup = [...new Set(codes)].sort()
  const sig = JSON.stringify(bootId ? [bootId, reasonGroup] : reasonGroup)
  if ((bootId ? dismissedSig : pageDismissedSig) === sig) return null

  const why = status.reasons.length > 0 ? status.reasons.join('；') : '检测到待重启标记'

  return (
    <div
      role="status"
      aria-live="polite"
      className="flex items-center gap-3 border-b bg-amber-500/10 px-4 py-1.5 text-xs text-amber-600 dark:text-amber-400"
    >
      <AlertTriangle className="h-4 w-4 shrink-0" aria-hidden="true" />
      <span className="font-semibold">系统待重启</span>
      <details className="min-w-0 text-muted-foreground">
        <summary className="cursor-pointer">原因与影响</summary>
        <p>{why}。重启前可继续使用本终端，重启时行情与策略会中断。</p>
      </details>
      <button
        type="button"
        aria-label="关闭待重启提示"
        title={bootId ? '本次开机的相同原因不再提示' : '仅关闭当前页面的提示'}
        onClick={() => {
          if (!bootId) {
            setPageDismissedSig(sig)
            return
          }
          writeDismissed(sig)
          setDismissedSig(sig)
        }}
        className="ml-auto shrink-0 rounded p-0.5 hover:bg-amber-500/20"
      >
        <X className="h-3.5 w-3.5" />
      </button>
    </div>
  )
}
