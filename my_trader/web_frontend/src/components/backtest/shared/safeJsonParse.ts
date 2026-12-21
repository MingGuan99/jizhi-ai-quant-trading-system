/**
 * Q-P2-2: 安全 JSON.parse，损坏/非对象时回落默认值。
 */

/** 高级配置允许空文本；非空必须解析为 JSON 对象，错误文案由字段名补全。 */
export function validateJsonDict(text: string, fieldLabel: string): string | null {
  const trimmed = text.trim()
  if (!trimmed) return null
  try {
    const parsed: unknown = JSON.parse(trimmed)
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
      return `${fieldLabel} 必须是 JSON 对象 (dict)`
    }
    return null
  } catch (err) {
    return `JSON 解析失败: ${err instanceof Error ? err.message : String(err)}`
  }
}

export function safeParseRecord(
  raw: string | null | undefined,
  fallback: Record<string, unknown> = {},
): { value: Record<string, unknown>; reset: boolean } {
  if (raw == null || raw === '') {
    return { value: { ...fallback }, reset: false }
  }
  try {
    const parsed: unknown = JSON.parse(raw)
    if (parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed)) {
      return { value: parsed as Record<string, unknown>, reset: false }
    }
    return { value: { ...fallback }, reset: true }
  } catch {
    return { value: { ...fallback }, reset: true }
  }
}
