/**
 * 回测草稿持久化。
 * - 浏览器：localStorage（同步）
 * - Tauri：localStorage + plugin-store 双写（P3-1 2026-07-23）
 */
import { getIsTauri } from '@/lib/tauri'

export const DRAFT_SCHEMA_VERSION = 2

const TAURI_STORE_FILE = 'backtest-drafts.json'

function stripSchema<T>(parsed: Record<string, unknown>, fallback: T): T {
  if (
    !('__schema_version' in parsed) ||
    parsed.__schema_version !== DRAFT_SCHEMA_VERSION
  ) {
    return fallback
  }
  const { __schema_version: _v, ...rest } = parsed
  void _v
  return { ...fallback, ...rest } as T
}

export function safeParse<T>(key: string, fallback: T): T {
  try {
    const raw = localStorage.getItem(key)
    if (raw == null) return fallback
    const parsed = JSON.parse(raw)
    if (typeof parsed !== 'object' || parsed === null) return fallback
    return stripSchema(parsed as Record<string, unknown>, fallback)
  } catch {
    return fallback
  }
}

export function safeWrite<T>(key: string, value: T): void {
  try {
    localStorage.setItem(key, JSON.stringify({ ...value, __schema_version: DRAFT_SCHEMA_VERSION }))
  } catch {
    // 容量超限 / 隐身模式: 静默失败.
  }
  // P3-1: Tauri 桌面端同步镜像到 plugin-store（异步，失败不阻断）
  if (getIsTauri()) {
    void persistToTauriStore(key, value)
  }
}

async function persistToTauriStore<T>(key: string, value: T): Promise<void> {
  try {
    const { Store } = await import('@tauri-apps/plugin-store')
    const store = await Store.load(TAURI_STORE_FILE)
    await store.set(key, { ...value, __schema_version: DRAFT_SCHEMA_VERSION })
    await store.save()
  } catch (e) {
    console.warn('[storage] plugin-store 写入失败，已保留 localStorage:', e)
  }
}

/**
 * P3-1: 启动时从 Tauri store 拉取草稿（若存在且 schema 合法），覆盖 localStorage 冷启动值。
 * 浏览器环境直接返回 fallback/localStorage。
 */
export async function hydrateFromTauriStore<T>(key: string, fallback: T): Promise<T> {
  const local = safeParse(key, fallback)
  if (!getIsTauri()) return local
  try {
    const { Store } = await import('@tauri-apps/plugin-store')
    const store = await Store.load(TAURI_STORE_FILE)
    const raw = await store.get<Record<string, unknown>>(key)
    if (!raw || typeof raw !== 'object') return local
    return stripSchema(raw, fallback)
  } catch {
    return local
  }
}
