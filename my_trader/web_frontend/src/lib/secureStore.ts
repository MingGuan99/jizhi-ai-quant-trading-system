/**
 * 安全存储：Tauri Store + OS Keyring 封装
 *
 * - 非敏感配置（端口等）→ tauri-plugin-store（应用目录 JSON，不含 user_host）
 * - 敏感凭证（user_host）→ OS Keychain（Windows Credential Manager / macOS Keychain / Linux Secret Service）
 * - 纯浏览器 fallback → localStorage（明文，仅开发/演示用）
 */

import { getIsTauri, invoke, type TunnelConfig } from '@/lib/tauri'
import { safeGetLs, safeRemoveLs } from '@/lib/safeLs'

// ============================================================
// Tauri Store（非敏感配置，不含 user_host）
// ============================================================

interface TunnelStoreConfig {
  local_port: number
  remote_port: number
  remote_host?: string
  extra_args?: string[]
}

let _store: Awaited<ReturnType<typeof import('@tauri-apps/plugin-store').load>> | null = null

async function getStore() {
  if (!getIsTauri()) return null
  if (_store) return _store
  try {
    const { load } = await import('@tauri-apps/plugin-store')
    _store = await load('tunnel-config.json', { autoSave: 100, defaults: {} })
    return _store
  } catch {
    if (import.meta.env.DEV) console.warn('[secureStore] tauri-plugin-store 不可用，fallback 到 localStorage')
    return null
  }
}

/** 保存隧道配置到 Tauri Store（user_host 走 Keyring，不存入 Store） */
export async function saveTunnelConfig(config: TunnelSecureConfig): Promise<void> {
  const store = await getStore()
  if (store) {
    // 敏感字段 user_host 不存入 Store，走 Keyring
    const { user_host: _, ...safeConfig } = config
    await store.set('tunnel-config', safeConfig)
    return
  }
  // 浏览器 fallback：明文存 localStorage（仅开发用）
  try {
    localStorage.setItem('hx-ssh-tunnel-v2', JSON.stringify(config))
  } catch { /* quota exceeded */ }
}

/** 从 Tauri Store + Keyring 加载完整隧道配置 */
export async function loadTunnelConfig(): Promise<TunnelSecureConfig | null> {
  const store = await getStore()
  if (store) {
    const cfg = await store.get<TunnelStoreConfig>('tunnel-config')
    if (cfg) {
      // 从 Keyring 恢复 user_host
      const userHost = await loadTunnelCredential()
      return { ...cfg, user_host: userHost ?? '' }
    }
  }
  // 浏览器 fallback 或旧数据迁移
  try {
    const raw = localStorage.getItem('hx-ssh-tunnel-v2')
    if (raw) return JSON.parse(raw) as TunnelSecureConfig
  } catch { /* ignore */ }
  return null
}

// ============================================================
// OS Keyring（敏感凭证：user_host）
// ============================================================

const KEYRING_KEY_USER_HOST = 'ssh-tunnel-user-host'

/**
 * 通用密钥环助手（X-012/X-013, 2026-08-16）:
 * 任意敏感值(记住登录密码 / Tauri 模式 JWT token)统一经 Tauri
 * save/load/delete_credential_from_keyring 命令落 OS Keychain。
 * 非 Tauri 环境直接返回失败/空 —— 调用方应自行降级。
 */
export async function saveKeyringSecret(key: string, value: string): Promise<boolean> {
  if (!getIsTauri()) return false
  try {
    const result = await invoke<boolean>('save_credential_to_keyring', { key, value })
    // 命令无异常即视为写入成功(Rust 侧可能返回 true 或空值), 仅显式 false 判失败
    return result !== false
  } catch {
    if (import.meta.env.DEV) console.warn('[secureStore] keyring 写入失败')
    return false
  }
}

export async function loadKeyringSecret(key: string): Promise<string | null> {
  if (!getIsTauri()) return null
  try {
    const result = await invoke<string | null>('load_credential_from_keyring', { key })
    return result || null
  } catch {
    if (import.meta.env.DEV) console.warn('[secureStore] keyring 读取失败')
    return null
  }
}

export async function deleteKeyringSecret(key: string): Promise<void> {
  if (!getIsTauri()) return
  try {
    await invoke('delete_credential_from_keyring', { key })
  } catch { /* ignore */ }
}

/** 保存 user_host 到 OS Keychain。返回是否确认写入成功（迁移路径据此决定能否删除旧明文副本） */
export async function saveTunnelCredential(userHost: string): Promise<boolean> {
  if (getIsTauri()) {
    return saveKeyringSecret(KEYRING_KEY_USER_HOST, userHost)
  }
  // 浏览器 fallback: user_host 存在 config JSON 中（明文）
  // （已在 saveTunnelConfig 中一并保存）
  return true
}

/** 从 OS Keychain 加载 user_host */
export async function loadTunnelCredential(): Promise<string | null> {
  return loadKeyringSecret(KEYRING_KEY_USER_HOST)
}

/** 删除 OS Keychain 中的 user_host */
export async function deleteTunnelCredential(): Promise<void> {
  await deleteKeyringSecret(KEYRING_KEY_USER_HOST)
}

// ============================================================
// 旧数据迁移：localStorage → Tauri Store + Keyring
// ============================================================

/** 首次启动时将旧 localStorage 数据迁移到 Tauri Store + Keyring，迁移后删除旧数据 */
export async function migrateLegacyTunnelData(): Promise<void> {
  if (!getIsTauri()) return
  // V11 (2026-08-07): 走 safeGetLs —— 隐私模式/禁用 cookie 时 localStorage.getItem
  // 会抛 SecurityError, 直读会让本函数 reject 成 unhandledrejection
  const raw = safeGetLs('hx-ssh-tunnel-v2')
  if (!raw) return

  try {
    const legacy = JSON.parse(raw) as TunnelSecureConfig
    // "是否已迁移"必须直查 Store —— loadTunnelConfig 在 Store 为空时会回落读
    // 同一个 localStorage key 并返回含 user_host 的旧数据,用它判断会在
    // "恰好需要迁移"的场景下永远早退(迁移成死代码,明文永不删除)。
    const store = await getStore()
    if (!store) return // Store 不可用时不迁移也不删旧数据(读取仍可回落 localStorage)
    const existing = await store.get<TunnelStoreConfig>('tunnel-config')
    if (existing) return

    // 迁移配置到 Store（user_host 会被 saveTunnelConfig 剥离）
    await saveTunnelConfig(legacy)
    // 迁移 user_host 到 Keyring;写失败时**不得**删除旧明文(那是唯一副本)
    if (legacy.user_host) {
      const ok = await saveTunnelCredential(legacy.user_host)
      if (!ok) {
        if (import.meta.env.DEV) console.warn('[secureStore] keyring 写入失败,保留旧 localStorage 数据待下次重试')
        return
      }
    }
    // 删除旧 localStorage 数据（D-008: 用 safeRemoveLs，隐私模式下 removeItem 抛错
    // 不应让迁移半途——Store/Keyring 已写好、旧明文残留可在下次启动重试）
    safeRemoveLs('hx-ssh-tunnel-v2')
    if (import.meta.env.DEV) console.info('[secureStore] 旧 localStorage 数据已迁移至 Tauri Store + Keyring')
  } catch { /* ignore parse errors */ }
}

// ============================================================
// 类型
// ============================================================

export type TunnelSecureConfig = TunnelConfig
