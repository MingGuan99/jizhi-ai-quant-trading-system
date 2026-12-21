import { useEffect, useMemo, useRef } from 'react'
import { useAppStore } from '@/stores/app'
import { INSTRUMENT_ID_RE } from '@/hooks/useMultiWindow'

// F-014 (2026-08-16): 与 useMultiWindow 口径对齐并兼容期货代码 —— 旧正则
// /^[A-Z0-9]{6}\.[A-Z]{2}$/ 只认 6 位+2 字母股票代码，期货（rb2510/IF2509）
// 子窗口 URL 的 inst 参数被拒、联动失效。在统一口径上叠加「至少 3 位连续数字」
// 约束，普通单词（invalid 等）仍被拒。
const INSTRUMENT_PATTERN = INSTRUMENT_ID_RE
const INSTRUMENT_DIGITS_RE = /\d{3}/

function isValidInstrument(id: string | null | undefined): id is string {
  return !!id && INSTRUMENT_PATTERN.test(id) && INSTRUMENT_DIGITS_RE.test(id)
}

export function useUrlInstrument() {
  const setSelected = useAppStore((s) => s.setSelectedInstrument)
  const quotes = useAppStore((s) => s.quotes)
  const selectedInstrument = useAppStore((s) => s.selectedInstrument)

  // 反向 effect 首次挂载跳过: 避免从 LS 恢复的 selectedInstrument 立即 replaceState
  // 污染 URL (用户未操作就改 URL 会污染历史; 也避免与多窗口 request_current 竞争)。
  const skipFirstReverseRef = useRef(true)

  const instParam = useMemo(() => {
    try {
      const inst = new URL(location.href).searchParams.get('inst')
      return isValidInstrument(inst) ? inst : null
    } catch {
      return null
    }
  }, [])

  // URL → store
  useEffect(() => {
    if (instParam) setSelected(instParam)
  }, [setSelected, instParam])

  // store → URL (反向同步)
  useEffect(() => {
    if (skipFirstReverseRef.current) {
      skipFirstReverseRef.current = false
      return
    }
    if (typeof window === 'undefined') return
    try {
      const url = new URL(location.href)
      const currentInst = url.searchParams.get('inst')
      // 只在两者不一致时写,避免无谓 history.replaceState
      if (selectedInstrument && selectedInstrument !== currentInst) {
        if (isValidInstrument(selectedInstrument)) {
          url.searchParams.set('inst', selectedInstrument)
          window.history.replaceState(window.history.state, '', url.toString())
        }
      } else if (!selectedInstrument && currentInst) {
        // selectedInstrument 被清空时,移除 URL 中的 inst 参数
        url.searchParams.delete('inst')
        window.history.replaceState(window.history.state, '', url.toString())
      }
    } catch {
      // 忽略 URL 写入失败(隐私模式等)
    }
  }, [selectedInstrument])

  // document.title 同步(原有)
  useEffect(() => {
    if (!instParam) return
    const q = quotes.get(instParam)
    if (q) {
      const title = `${instParam} · 极智AI量化交易终端`
      if (document.title !== title) document.title = title
    }
  }, [quotes, instParam])
}

export function isFocusWindow(): boolean {
  if (typeof window === 'undefined') return false
  try {
    return new URL(location.href).searchParams.get('focus') === '1'
  } catch {
    return false
  }
}

/**
 * 从 URL 读取启动视图（``?view=foo``）。多屏布局子窗口启动时使用，
 * 让"风险窗口"打开就直接落在 RiskView 而不是默认 dashboard。
 * 返回 null 表示未指定 → 走 LS_VIEW 持久化或 'workspace' 默认。
 */
export function getInitialViewFromUrl(): string | null {
  if (typeof window === 'undefined') return null
  try {
    const v = new URL(location.href).searchParams.get('view')
    return v && /^[a-zA-Z]+$/.test(v) ? v : null
  } catch {
    return null
  }
}
