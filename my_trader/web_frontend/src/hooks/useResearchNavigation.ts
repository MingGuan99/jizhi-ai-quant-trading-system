import { useCallback, useEffect, useMemo, useState } from 'react'
import { isAppView, type AppView } from '@/components/Sidebar.routes'

type ContextUpdates = Record<string, string | null>
type HistoryMode = 'push' | 'replace'
type ResearchPosition = { view: AppView; top: number; focus?: string }

const SCROLLER = '[data-research-scroll]'
const FOCUS_TARGET = '[data-research-focus]'
const POSITION_KEY = 'researchPosition'

function isResearchView(view: AppView) {
  return view === 'intelCollection' || view === 'marketState' || view === 'themes'
}

function rememberPosition(view: AppView, url: URL) {
  const position: ResearchPosition = {
    view,
    top: document.querySelector(SCROLLER)?.scrollTop ?? 0,
    focus: document.activeElement instanceof HTMLElement
      ? document.activeElement.dataset.researchFocus
      : undefined,
  }
  window.history.replaceState({ ...window.history.state, [POSITION_KEY]: position }, '', url)
}

function restorePosition(position: ResearchPosition) {
  const restore = () => {
    const scroller = document.querySelector(SCROLLER)
    if (!scroller || scroller.scrollHeight - scroller.clientHeight + 1 < position.top) return false
    scroller.scrollTop = position.top
    if (!position.focus) return true
    const target = [...document.querySelectorAll<HTMLElement>(FOCUS_TARGET)]
      .find((element) => element.dataset.researchFocus === position.focus)
    target?.focus({ preventScroll: true })
    return Boolean(target)
  }
  // 详情由懒加载和异步接口挂载，等弹层自身的开场焦点完成后再恢复。
  let frame = 0
  const queueRestore = () => {
    window.cancelAnimationFrame(frame)
    frame = window.requestAnimationFrame(() => {
      frame = window.requestAnimationFrame(() => {
        if (restore()) observer.disconnect()
      })
    })
  }
  const observer = new MutationObserver(queueRestore)
  observer.observe(document.body, { childList: true, subtree: true })
  queueRestore()
  const timeout = window.setTimeout(() => observer.disconnect(), 4_000)
  return () => {
    observer.disconnect()
    window.cancelAnimationFrame(frame)
    window.clearTimeout(timeout)
  }
}

export function useResearchNavigation(initialView: () => AppView) {
  const [route, setRoute] = useState(() => ({
    view: initialView(),
    search: window.location.search,
    restore: null as ResearchPosition | null,
  }))

  const change = useCallback((view: AppView, updates: ContextUpdates, mode: HistoryMode) => {
    if (!isResearchView(view) && !isResearchView(route.view)) {
      setRoute({ view, search: window.location.search, restore: null })
      return
    }
    const previous = new URL(window.location.href)
    const next = new URL(previous)
    next.searchParams.set('view', view)
    if (view !== route.view) {
      for (const key of [...next.searchParams.keys()]) {
        if (key.startsWith('ri_')) next.searchParams.delete(key)
      }
    }
    for (const [key, value] of Object.entries(updates)) {
      if (!key.startsWith('ri_')) continue
      if (value) next.searchParams.set(key, value)
      else next.searchParams.delete(key)
    }
    if (next.href === previous.href && view === route.view) return
    if (mode === 'push') {
      // 当前旧页可能由本地存储恢复，此时 URL 并未记下当前视图。
      previous.searchParams.set('view', route.view)
      rememberPosition(route.view, previous)
      const state = { ...window.history.state }
      delete state[POSITION_KEY]
      window.history.pushState(state, '', next)
    } else {
      window.history.replaceState(window.history.state, '', next)
    }
    setRoute({ view, search: next.search, restore: null })
  }, [route.view])

  const navigate = useCallback((view: AppView, params: Record<string, string> = {}) => {
    change(view, params, 'push')
  }, [change])
  const updateContext = useCallback((updates: ContextUpdates, mode: HistoryMode = 'replace') => {
    change(route.view, updates, mode)
  }, [route.view, change])

  useEffect(() => {
    const onPop = (event: PopStateEvent) => {
      const search = window.location.search
      const view = new URLSearchParams(search).get('view')
      if (!view || !isAppView(view)) return
      const position = (event.state as Record<string, ResearchPosition> | null)?.[POSITION_KEY]
      setRoute({ view, search, restore: position?.view === view ? position : null })
    }
    window.addEventListener('popstate', onPop)
    return () => window.removeEventListener('popstate', onPop)
  }, [])

  useEffect(() => {
    if (route.restore && isResearchView(route.view)) return restorePosition(route.restore)
  }, [route.restore, route.view])

  const context = useMemo(() => new URLSearchParams(route.search), [route.search])
  return { view: route.view, context, navigate, updateContext }
}
