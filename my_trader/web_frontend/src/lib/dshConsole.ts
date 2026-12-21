// DSH 研究控制台接缝（《前端UI与DSH集成接缝_SPEC_20260828.md》裁-A 前端半边）。
// 入口 = Sidebar 底部「AI 研究控制台」按钮：探活 → 幂等启动 → 轮询就绪 → 打开 3081。
// 降级语义：DSH 未安装 / 无 Node / 启动超时一律 toast 指引，不阻塞主终端其余功能。

import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'

export interface DshStatus {
  running: boolean
  url: string
  /** dsh 0.1.2+ token 鉴权入口（后端从启动日志提取）；null = 未运行/未解析到 */
  entry_url?: string | null
  port: number
  node_available: boolean
  bat_available: boolean
  detail: string
}

export interface DshLaunchResult {
  ok: boolean
  launched: boolean
  url: string
  detail: string
}

export const DSH_OPEN_URL = 'http://127.0.0.1:3081'

export async function fetchDshStatus(): Promise<DshStatus> {
  const res = await fetch(apiUrl('/api/dsh/status'), {
    credentials: 'include',
    headers: await authHeaders(),
  })
  if (await handleAuthError(res)) throw new Error('unauthorized')
  if (!res.ok) throw new Error(`HTTP ${res.status}`)
  return res.json() as Promise<DshStatus>
}

export async function postDshLaunch(): Promise<DshLaunchResult> {
  const res = await fetch(apiUrl('/api/dsh/launch'), {
    credentials: 'include',
    method: 'POST',
    headers: await authHeaders(true),
    // 显式 intent：后端对盲探针（无 intent）422 拒绝，防无意图拉起本机进程
    body: JSON.stringify({ intent: 'open_console' }),
  })
  if (await handleAuthError(res)) throw new Error('unauthorized')
  if (!res.ok) {
    const detail = await res.text()
    throw new Error(detail || `HTTP ${res.status}`)
  }
  return res.json() as Promise<DshLaunchResult>
}

export function openDshConsole(url: string = DSH_OPEN_URL): void {
  // noopener+noreferrer：阻断 reverse-tabnabbing（与 ComplianceView 同款口径）
  window.open(url, '_blank', 'noopener,noreferrer')
}

/** 探活 →（未运行）启动 → 轮询就绪；返回可打开的 URL，失败抛错由调用方 toast。 */
export async function ensureDshRunning(maxWaitMs = 60000): Promise<string> {
  const first = await fetchDshStatus()
  if (first.running) return first.entry_url || first.url
  if (!first.bat_available) {
    throw new Error('DSH 工作区未随发行包安装（AI 控制台为增强可选功能）')
  }
  if (!first.node_available) {
    throw new Error('未检测到 Node.js，请先安装 Node 再使用 AI 研究控制台')
  }
  await postDshLaunch()
  const deadline = Date.now() + maxWaitMs
  for (;;) {
    await new Promise((resolve) => setTimeout(resolve, 3000))
    const st = await fetchDshStatus()
    // dsh 0.1.2-rc.1+ 默认 token 鉴权: 裸 URL 401, 优先用后端从启动日志提取的
    // 带 token 入口; 未解析到时回落裸 URL (与升级前行为一致)
    if (st.running) return st.entry_url || st.url
    if (Date.now() > deadline) {
      throw new Error(`启动超时（${Math.round(maxWaitMs / 1000)}s），可稍后在 dsh/web-3081.log 查看原因`)
    }
  }
}
