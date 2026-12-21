export function safeGetLs(key: string): string | null {
  try { return localStorage.getItem(key) } catch { return null }
}

// R31-02：返回 boolean 表明落盘是否成功，让调用方能区分"静默忽略 quota / privacy 错误"与"用户感知的失败"。
// 既有调用方忽略返回值（void 兼容），保留 fire-and-forget 语义；交易/布局保存等关心持久化的调用方应判断返回值并提示用户。
export function safeSetLs(key: string, value: string): boolean {
  try { localStorage.setItem(key, value); return true } catch { return false }
}

export function safeRemoveLs(key: string): boolean {
  try { localStorage.removeItem(key); return true } catch { return false }
}
