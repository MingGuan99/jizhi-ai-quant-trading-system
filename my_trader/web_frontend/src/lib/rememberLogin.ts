/**
 * 登录页「记住用户名和密码」凭证持久化（2026-08-05 任务 #14；2026-08-16 X-012 收敛）
 *
 * 存储介质：
 * - **Tauri 桌面端**：密码经 OS Keychain（`save_credential_to_keyring`，Windows
 *   Credential Manager / macOS Keychain / Linux Secret Service），用户名存
 *   localStorage（非敏感）；
 * - **纯浏览器**：只记住用户名 —— 浏览器端没有安全密钥载体，旧版 XOR 混淆
 *   （固定密钥内嵌前端代码）可被任何能读 localStorage 的本机主体还原明文，
 *   已移除；密码不再落盘。
 *
 * 旧版格式（`u=...&p=...` XOR 混淆串）在读取时自动迁移：密码迁入 Keychain、
 * localStorage 改写为纯用户名（Tauri）；浏览器端则丢弃密码仅保留用户名。
 *
 * API 为异步（Keychain 调用）。默认不勾选；取消勾选后再次登录会清除已存凭证；
 * 登出**不**清除凭证（「记住」语义要求下次打开登录页仍可自动填充）。
 */

import { getIsTauri } from '@/lib/tauri'
import { safeGetLs, safeRemoveLs, safeSetLs } from '@/lib/safeLs'
import {
  deleteKeyringSecret,
  loadKeyringSecret,
  saveKeyringSecret,
} from '@/lib/secureStore'

export const REMEMBER_CRED_KEY = 'hx_remember_cred_v1'

/** 新版存储格式前缀: localStorage 值为 `v2:<username>`; 无前缀即旧版 XOR 格式(迁移)或损坏 */
const FORMAT_PREFIX = 'v2:'

const KEYRING_KEY = 'login-remember-credentials'

export interface RememberedCredentials {
  username: string
  /** Tauri Keychain 恢复的密码；浏览器模式恒为空串 */
  password: string
}

/** UTF-8 安全的 base64 解码（仅旧格式迁移用） */
function b64DecodeUnicode(s: string): string {
  return decodeURIComponent(escape(atob(s)))
}

const LEGACY_OBFUSCATE_KEY = 'HX-LOGIN-REMEMBER-V1'

function xorLatin1(raw: string): string {
  let out = ''
  for (let i = 0; i < raw.length; i += 1) {
    out += String.fromCharCode(raw.charCodeAt(i) ^ LEGACY_OBFUSCATE_KEY.charCodeAt(i % LEGACY_OBFUSCATE_KEY.length))
  }
  return out
}

/** 解析旧版 XOR 混淆格式（`u=<...>&p=<...>`）；失败返回 null。 */
function decodeLegacyCredentials(encoded: string): RememberedCredentials | null {
  try {
    const params = new URLSearchParams(encoded)
    const u = params.get('u')
    const p = params.get('p')
    if (!u || !p) return null
    const username = b64DecodeUnicode(xorLatin1(atob(u)))
    const password = b64DecodeUnicode(xorLatin1(atob(p)))
    return { username, password }
  } catch {
    return null
  }
}

/** 旧格式标记：新格式是纯用户名，不会含 `u=`/`&p=`。 */
function isLegacyFormat(raw: string): boolean {
  return raw.startsWith('u=') || raw.includes('&p=')
}

/**
 * 保存记住的凭证。返回是否落盘成功。
 *
 * - Tauri：用户名进 localStorage、密码进 Keychain，Keychain 写入失败返回 false；
 * - 浏览器：仅保存用户名（密码不落盘），返回 localStorage 写入结果。
 */
export async function saveRememberedCredentials(username: string, password: string): Promise<boolean> {
  const ok = safeSetLs(REMEMBER_CRED_KEY, `${FORMAT_PREFIX}${username}`)
  if (getIsTauri() && password) {
    const saved = await saveKeyringSecret(KEYRING_KEY, password)
    return ok && saved
  }
  return ok
}

/**
 * 读取记住的凭证；不存在或损坏返回 null。
 * 旧版 XOR 格式在此自动迁移（见文件头注释）。
 */
export async function loadRememberedCredentials(): Promise<RememberedCredentials | null> {
  const raw = safeGetLs(REMEMBER_CRED_KEY)
  if (!raw) return null

  let username: string
  if (raw.startsWith(FORMAT_PREFIX)) {
    username = raw.slice(FORMAT_PREFIX.length)
    if (!username) return null
  } else if (isLegacyFormat(raw)) {
    const legacy = decodeLegacyCredentials(raw)
    if (!legacy || !legacy.username) return null
    username = legacy.username
    if (getIsTauri() && legacy.password) {
      const saved = await saveKeyringSecret(KEYRING_KEY, legacy.password)
      if (saved) safeSetLs(REMEMBER_CRED_KEY, `${FORMAT_PREFIX}${username}`)
    } else {
      // 浏览器端：丢弃旧密码，只保留用户名
      safeSetLs(REMEMBER_CRED_KEY, `${FORMAT_PREFIX}${username}`)
    }
  } else {
    // 非 v2 前缀且非旧版格式 → 损坏数据, 按空处理(防御半写状态)
    return null
  }

  const password = getIsTauri() ? ((await loadKeyringSecret(KEYRING_KEY)) ?? '') : ''
  return { username, password }
}

/** 清除记住的凭证（取消勾选后登录成功时调用）。 */
export async function clearRememberedCredentials(): Promise<void> {
  safeRemoveLs(REMEMBER_CRED_KEY)
  await deleteKeyringSecret(KEYRING_KEY)
}
