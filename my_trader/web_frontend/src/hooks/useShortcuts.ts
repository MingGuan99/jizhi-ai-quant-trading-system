import { useEffect, useMemo, useRef, type RefObject } from 'react'
import { toast } from 'sonner'

type ShortcutAction = () => void

interface Shortcut {
  key: string
  ctrl?: boolean
  shift?: boolean
  alt?: boolean
  action: ShortcutAction
  description: string
  when?: () => boolean
}

// P0-1 修复: 引入 actionRef 模式解决 stale closure.
// 旧接口 registerShortcut(s: Shortcut) 一次性捕获 action,后续 render 的新 action 永不生效.
// 新接口允许传入 actionRef,触发时调用 actionRef.current() 永远拿最新闭包.
type ShortcutWithRef = Omit<Shortcut, 'action'> & { actionRef: RefObject<ShortcutAction | null> }

let shortcuts: Shortcut[] = []

function _comboKey(s: { key: string; ctrl?: boolean; shift?: boolean; alt?: boolean }): string {
  const mods: string[] = []
  if (s.ctrl) mods.push('C')
  if (s.shift) mods.push('S')
  if (s.alt) mods.push('A')
  return (mods.length > 0 ? mods.join('') + '+' : '') + s.key.toLowerCase()
}

const _conflictRegistry = new Map<string, string[]>()

export function registerShortcut(s: Shortcut | ShortcutWithRef) {
  const combo = _comboKey(s)
  const existing = shortcuts.filter(
    (x) => x.key.toLowerCase() === s.key.toLowerCase() && x.ctrl === s.ctrl && x.shift === s.shift && x.alt === s.alt,
  )
  if (existing.length > 0) {
    const existingDescs = existing.map((x) => x.description).join(', ')
    if (existingDescs !== s.description) {
      const msg = `快捷键冲突: "${combo.replace('C+', 'Ctrl+').replace('S+', 'Shift+').replace('A+', 'Alt+').toUpperCase()}" 同时绑定到 [${existingDescs}] 和 [${s.description}]，后者覆盖前者`
      if (import.meta.env.DEV) console.warn(`[useShortcuts] ${msg}`)
      _conflictRegistry.set(combo, [existingDescs, s.description])
    }
  }
  shortcuts = shortcuts.filter(
    (x) => !(x.key.toLowerCase() === s.key.toLowerCase() && x.ctrl === s.ctrl && x.shift === s.shift && x.alt === s.alt),
  )
  // P0-1 修复: 标准化处理 actionRef / action 两种形态. actionRef 形态下 action 永远走最新闭包.
  if ('actionRef' in s && s.actionRef) {
    const actionRef = s.actionRef
    shortcuts.push({
      key: s.key,
      ctrl: s.ctrl,
      shift: s.shift,
      alt: s.alt,
      description: s.description,
      when: s.when,
      action: () => {
        const fn = actionRef.current
        if (fn) fn()
      },
    })
  } else {
    shortcuts.push(s as Shortcut)
  }
}

export function unregisterShortcut(key: string, ctrl?: boolean, shift?: boolean, alt?: boolean) {
  const k = key.toLowerCase()
  shortcuts = shortcuts.filter(
    (x) => !(x.key.toLowerCase() === k && x.ctrl === ctrl && x.shift === shift && x.alt === alt),
  )
}

export function useGlobalShortcuts() {
  useEffect(() => {
    function handler(e: KeyboardEvent) {
      const tag = (e.target as HTMLElement | null)?.tagName
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return

      for (const s of shortcuts) {
        const keyMatch = e.key.toLowerCase() === s.key.toLowerCase()
        const ctrlMatch = s.ctrl ? e.ctrlKey || e.metaKey : !e.ctrlKey && !e.metaKey
        const shiftMatch = s.shift ? e.shiftKey : !e.shiftKey
        const altMatch = s.alt ? e.altKey : !e.altKey

        if (keyMatch && ctrlMatch && shiftMatch && altMatch) {
          if (s.when && !s.when()) continue
          e.preventDefault()
          s.action()
          return
        }
      }
    }

    window.addEventListener('keydown', handler)
    return () => window.removeEventListener('keydown', handler)
  }, [])
}

export function useShortcutRegistration(
  defs: Array<{ key: string; ctrl?: boolean; shift?: boolean; alt?: boolean; description: string; action: () => void }>,
) {
  const defsRef = useRef(defs)
  const defsKey = useMemo(
    () => defs.map((d) => `${d.key}:${d.ctrl}:${d.shift}:${d.alt}:${d.description}`).join('|'),
    [defs],
  )

  useEffect(() => {
    defsRef.current = defs
  }, [defs])

  // P0-1 修复: 为每个 def 维护独立的 actionRef,初始值是首次注册时的 action;
  // 后续每次 render 通过同步 useEffect 把 ref 指向最新 action (依赖 defs 引用,
  // 不依赖 defsKey 哈希,即便 key/combo 不变 action 也能更新).
  // 这样即便 defsKey 哈希不变 (action 引用变化不影响 hash),触发时取 ref.current()
  // 永远拿到最新闭包,彻底消除 stale closure.
  const actionRefsRef = useRef<Array<RefObject<ShortcutAction | null>>>([])

  // 同步 useEffect 始终在 render 后跑一次,把每个 ref 的 current 同步成最新 action.
  // (无依赖数组等同于每次 render 后都跑)
  useEffect(() => {
    const n = defs.length
    // 数量变化时调整 refs 数组长度
    if (actionRefsRef.current.length !== n) {
      actionRefsRef.current = Array.from({ length: n }, () => ({ current: null }))
    }
    for (let i = 0; i < n; i++) {
      actionRefsRef.current[i].current = defs[i].action
    }
  })

  useEffect(() => {
    const currentDefs = defsRef.current
    const seen = new Map<string, string>()
    for (const d of currentDefs) {
      const combo = _comboKey(d)
      const prev = seen.get(combo)
      if (prev !== undefined && prev !== d.description) {
        if (import.meta.env.DEV) console.warn(
          `[useShortcuts] 组件内快捷键冲突: "${combo.replace('C+', 'Ctrl+').replace('S+', 'Shift+').replace('A+', 'Alt+').toUpperCase()}" ` +
          `同时绑定到 [${prev}] 和 [${d.description}]`
        )
      }
      seen.set(combo, d.description)
    }
    const current = currentDefs.map((d, i) => {
      const actionRef = actionRefsRef.current[i] ?? { current: d.action }
      // 防御: 如果 actionRef 是新建的(初始渲染时),立刻同步一次
      if (!actionRef.current) actionRef.current = d.action
      registerShortcut({
        key: d.key,
        ctrl: d.ctrl,
        shift: d.shift,
        alt: d.alt,
        description: d.description,
        actionRef,
      })
      return { key: d.key, ctrl: d.ctrl, shift: d.shift, alt: d.alt }
    })
    return () => {
      for (const d of current) {
        unregisterShortcut(d.key, d.ctrl, d.shift, d.alt)
      }
    }
  }, [defsKey])
}

if (import.meta.hot) {
  import.meta.hot.dispose(() => { shortcuts = [] })
}

export function showShortcutsHelp() {
  const lines = shortcuts
    .map((s) => {
      const parts: string[] = []
      if (s.ctrl) parts.push('Ctrl')
      if (s.shift) parts.push('Shift')
      if (s.alt) parts.push('Alt')
      parts.push(s.key.toUpperCase())
      return `${parts.join('+')} — ${s.description}`
    })
    .join('\n')
  toast.info('快捷键列表', { description: lines })
}
