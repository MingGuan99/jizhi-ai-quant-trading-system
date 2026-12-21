import { useEffect, useState, useCallback } from 'react'

export type Theme = 'dark' | 'light'
/** 主题模式：'system' 跟随操作系统偏好并实时监听变化 */
export type ThemeMode = Theme | 'system'

const STORAGE_KEY = 'hx-theme'
const SYSTEM_QUERY = '(prefers-color-scheme: light)'

/** 读取操作系统当前浅色偏好（无 matchMedia 时回退 dark） */
export function systemPrefersLight(): boolean {
  return typeof window !== 'undefined' && window.matchMedia?.(SYSTEM_QUERY)?.matches === true
}

function readInitialMode(): ThemeMode {
  try {
    if (typeof localStorage === 'undefined') return 'system'
    const stored = localStorage.getItem(STORAGE_KEY)
    if (stored === 'light' || stored === 'dark' || stored === 'system') return stored
  } catch { /* privacy mode */ }
  return 'system'
}

export function useTheme() {
  const [mode, setModeState] = useState<ThemeMode>(readInitialMode)
  // system 模式下跟踪系统偏好，matchMedia change 事件触发重渲染
  const [systemLight, setSystemLight] = useState<boolean>(() => systemPrefersLight())

  useEffect(() => {
    const mql = window.matchMedia?.(SYSTEM_QUERY)
    if (!mql) return
    const onChange = (e: MediaQueryListEvent) => setSystemLight(e.matches)
    // 兼容旧版 Safari 的 addListener
    if (typeof mql.addEventListener === 'function') {
      mql.addEventListener('change', onChange)
      return () => mql.removeEventListener('change', onChange)
    }
    mql.addListener(onChange)
    return () => mql.removeListener(onChange)
  }, [])

  // 解析后的实际主题：system 模式跟随系统偏好
  const theme: Theme = mode === 'system' ? (systemLight ? 'light' : 'dark') : mode

  useEffect(() => {
    document.documentElement.classList.toggle('dark', theme === 'dark')
    document.documentElement.classList.toggle('light', theme === 'light')
  }, [theme])

  useEffect(() => {
    // 持久化用户选择的模式（'system'|'dark'|'light'）
    try { localStorage.setItem(STORAGE_KEY, mode) } catch { /* privacy mode */ }
  }, [mode])

  // K2-037：跨窗口同步——storage 事件仅在其他同源窗口写该 key 时触发（本窗口不触发），
  // 多屏交易台各窗口主题保持一致（与 B 组 F-019 行密度同步同族）。
  useEffect(() => {
    const onStorage = (e: StorageEvent) => {
      if (e.key !== STORAGE_KEY) return
      if (e.newValue === 'light' || e.newValue === 'dark' || e.newValue === 'system') {
        setModeState(e.newValue)
      }
    }
    window.addEventListener('storage', onStorage)
    return () => window.removeEventListener('storage', onStorage)
  }, [])

  /** 切换：基于解析后主题翻转并写入明确值（toggle 语义保留） */
  const toggle = useCallback(() => {
    setModeState((m) => {
      const resolved = m === 'system' ? (systemPrefersLight() ? 'light' : 'dark') : m
      return resolved === 'dark' ? 'light' : 'dark'
    })
  }, [])

  const setTheme = useCallback((t: ThemeMode) => {
    setModeState(t)
  }, [])

  return { theme, mode, toggle, setTheme }
}
