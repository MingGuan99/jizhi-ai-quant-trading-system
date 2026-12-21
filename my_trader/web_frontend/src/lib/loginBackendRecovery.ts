import { fetchAuthConfig } from '@/lib/auth'
import { getIsTauri, startBackend } from '@/lib/tauri'

export const LOGIN_NETWORK_ERROR = '网络错误，请检查后端服务是否运行'

export function formatBackendStartError(err: unknown): string {
  if (err instanceof Error && err.message.trim()) return err.message
  if (typeof err === 'string' && err.trim()) return err
  return '未知错误'
}

export async function waitForBackendAuthConfig(
  timeoutMs = 15_000,
  intervalMs = 400,
): Promise<boolean> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const cfg = await fetchAuthConfig()
    if (cfg) return true
    await new Promise((r) => setTimeout(r, intervalMs))
  }
  return false
}

/**
 * 登录 fetch 被拒（后端未起 / 冷启动中）时的桌面端恢复。
 * 浏览器只返回网络错误；桌面端幂等拉起后端并等到 /api/auth/config 可探。
 * 失败文案不引导「到设置页查看日志」—— 登录页在鉴权门控下渲染，设置页
 * 不可达（2026-08-28 修正）；Rust start_backend 的错误已内联日志尾部，
 * 登录页另有日志尾部展示与重试按钮。
 */
export async function recoverFromLoginNetworkError(
  opts?: { readyTimeoutMs?: number },
): Promise<{ ok: boolean; message: string }> {
  if (!getIsTauri()) {
    return { ok: false, message: LOGIN_NETWORK_ERROR }
  }
  try {
    await startBackend(undefined, undefined, undefined, false)
  } catch (e) {
    return { ok: false, message: `后端启动失败：${formatBackendStartError(e)}` }
  }
  const ready = await waitForBackendAuthConfig(opts?.readyTimeoutMs ?? 15_000)
  if (!ready) {
    return {
      ok: false,
      message: '后端仍未就绪（8765 无响应）。请点击「重试登录」再拉起一次，或从托盘退出后重开',
    }
  }
  return { ok: true, message: '' }
}
