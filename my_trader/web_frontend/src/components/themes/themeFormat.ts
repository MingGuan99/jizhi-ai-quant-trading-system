import { safeGetLs } from '@/lib/safeLs'

const READ_TIME = new Intl.DateTimeFormat('zh-CN', {
  timeZone: 'Asia/Shanghai', year: 'numeric', month: '2-digit', day: '2-digit',
  hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
})

export function themeReadTime(timestamp: number): string {
  return READ_TIME.format(timestamp) + '（北京时间）'
}

export function fmtIntensity(value: number): string {
  if (!Number.isFinite(value)) return '—'
  const text = String(Number(value.toFixed(3)))
  return text.includes('.') ? text : text + '.0'
}

const detailTabs = ['intensity', 'members', 'relations'] as const
export type DetailTab = (typeof detailTabs)[number]
export const tabStorageKey = 'research.themes.defaultTab'

export function isDetailTab(value: string | null): value is DetailTab {
  return detailTabs.some((tab) => tab === value)
}

export function savedThemeTab(): DetailTab {
  const tab = safeGetLs(tabStorageKey)
  return isDetailTab(tab) ? tab : 'intensity'
}
