import { trapTabFocus } from '@/lib/focusTrap'
import { useState, useEffect, useRef, useMemo } from 'react'
import { createPortal } from 'react-dom'
import { X, Keyboard, Search } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { useFontZoom } from '@/contexts/font-zoom.hooks'
import { bindOverlayOpenFn, SHORTCUTS_TOGGLE_EVENT } from './ShortcutsOverlay.controller'
import { setTradingMode } from '@/hooks/useTradingShortcuts'

/**
 * 快捷键帮助浮层（Shift+? 触发）—— 顶级金融终端必备的"键盘速查表"。
 *
 * 内容应该 = App.tsx ``defs[]`` + useTradingShortcuts ``F*`` + ``Alt+1~5`` 的
 * 完整并集。新增快捷键时**必须**同步更新这里，否则用户找不到。
 */

const SHORTCUTS: Array<{ category: string; items: Array<{ keys: string; desc: string }> }> = [
  { category: '交易操作（全局有效）', items: [
    { keys: 'F1', desc: '快速买入（市价单）' },
    { keys: 'F2', desc: '快速卖出（市价单）' },
    { keys: 'F3', desc: '全部撤单' },
    { keys: 'F4', desc: '平仓（当前选中标的）' },
    { keys: 'Ctrl+Shift+E', desc: '紧急停止（Kill Switch）' },
  ]},
  { category: '下单数量（Alt+数字键）', items: [
    { keys: 'Alt+1', desc: '下单数量 = 100 股' },
    { keys: 'Alt+2', desc: '下单数量 = 200 股' },
    { keys: 'Alt+3', desc: '下单数量 = 500 股' },
    { keys: 'Alt+4', desc: '下单数量 = 1000 股' },
    { keys: 'Alt+5', desc: '下单数量 = 5000 股' },
  ]},
  { category: '导航', items: [
    { keys: 'Ctrl+1', desc: '仪表盘' },
    { keys: 'Ctrl+2', desc: '行情' },
    { keys: 'Ctrl+3', desc: '持仓' },
    { keys: 'Ctrl+4', desc: '委托' },
    { keys: 'Ctrl+5', desc: '策略' },
    { keys: 'Ctrl+6', desc: '告警' },
    { keys: 'Ctrl+7', desc: '业绩' },
    { keys: 'Ctrl+8', desc: '风险' },
    { keys: 'Ctrl+9', desc: '回测引擎' },
    { keys: 'Ctrl+0', desc: '成交流水' },
    { keys: 'Ctrl+Shift+J', desc: '交易日志' },
    // 聚焦单标的全屏模式下监听不注册（App.tsx `if (focused) return`），文案如实标注
    { keys: 'Ctrl+Shift+L', desc: '在仪表盘 ↔ 工作区之间切换（聚焦全屏模式除外）' },
  ]},
  { category: '布局与视图', items: [
    { keys: 'Ctrl+B', desc: '折叠 / 展开 侧栏' },
    { keys: 'Alt+↑', desc: '自选股列表：当前行上移一位' },
    { keys: 'Alt+↓', desc: '自选股列表：当前行下移一位' },
    { keys: 'Ctrl+W', desc: '工作区：关闭当前面板（dockview 内有效）' },
    { keys: 'Ctrl+Shift+]', desc: '工作区：切换到下一面板' },
    { keys: 'Ctrl+Shift+[', desc: '工作区：切换到上一面板' },
    // 股票池看盘页（PoolQuoteView）：F5 与同花顺 / 东方财富一致，在分时与 K 线间切换；
    // 池表上按 F5 直接以分时打开当前标的。看盘页内 F5 不会刷新整页。
    { keys: 'F5', desc: '股票池：K 线 ↔ 分时走势图（池表上按 = 直接看分时）' },
  ]},
  { category: '通用', items: [
    { keys: 'Ctrl+K', desc: '命令面板（按类别分组 + 最近使用 + 模糊匹配）' },
    // Shift+? 只「显示」：浮层打开后焦点自动落搜索 Input，useGlobalShortcuts 的
    // INPUT 守卫使 Shift+? 不再触发 toggle，关闭走 Escape / 关闭按钮 / 背景点击。
    { keys: 'Shift+?', desc: '显示快捷键帮助' },
    { keys: 'Escape', desc: '关闭弹窗 / 对话框 / 命令面板' },
    { keys: 'Enter', desc: '在命令面板里执行选中命令；在表格行上选中标的' },
    { keys: '↑ ↓', desc: '在命令面板 / 列表中上下导航' },
  ]},
]

export function ShortcutsOverlay() {
  const [open, setOpen] = useState(false)
  const [query, setQuery] = useState('')
  const panelRef = useRef<HTMLDivElement>(null)
  const inputRef = useRef<HTMLInputElement>(null)
  const previousFocusRef = useRef<HTMLElement | null>(null)
  const fontZoom = useFontZoom()

  useEffect(() => {
    // K2-096: 订阅事件总线 (多实例互不覆盖); bindOverlayOpenFn 保留为兼容桩
    bindOverlayOpenFn(setOpen)
    const onToggle = () => setOpen((prev) => !prev)
    window.addEventListener(SHORTCUTS_TOGGLE_EVENT, onToggle)
    return () => {
      bindOverlayOpenFn(null)
      window.removeEventListener(SHORTCUTS_TOGGLE_EVENT, onToggle)
    }
  }, [])

  // 打开时清空搜索 + 自动聚焦输入框; 关闭时恢复触发元素焦点 (与 SessionTimeoutWarning 对齐)
  useEffect(() => {
    if (open) {
      previousFocusRef.current = document.activeElement as HTMLElement
      // K2-011: 浮层打开期间把全局交易快捷键置于门闩后 (useTradingShortcuts 内
      // isTradingMode() 守卫), 防 F1~F5/Alt+1~5 穿透触发真实交易; 关闭时释放
      setTradingMode(true)
      // open 触发的 imperative 重置 (搜索框清空), 配合 raf focus — 派生 state 无法表达"清掉用户输入"
      // eslint-disable-next-line react-hooks/set-state-in-effect
      setQuery('')
      requestAnimationFrame(() => inputRef.current?.focus())
      return () => {
        setTradingMode(false)
        previousFocusRef.current?.focus()
        previousFocusRef.current = null
      }
    }
  }, [open])

  useEffect(() => {
    if (!open) return
    function onKey(e: KeyboardEvent) {
      // K2-095: Escape 关闭本浮层后 stopImmediatePropagation, 阻断下层弹层/全局监听连锁关闭
      if (e.key === 'Escape') {
        e.stopImmediatePropagation()
        e.preventDefault()
        setOpen(false)
        return
      }
      // K2-094: 浮层打开期间拦截 Ctrl+K / Ctrl+数字, 防穿透触发 App.tsx 全局面板切换。
      // 必须以 capture 注册: keydown 沿 capture(window→target) 先于所有 bubble 监听,
      // 否则 App.tsx 先注册的 window bubble 监听已执行, stopImmediatePropagation 无效.
      if (e.ctrlKey && !e.altKey && !e.shiftKey && !e.metaKey) {
        if (e.key === 'k' || e.key === 'K' || /^[0-9]$/.test(e.key)) {
          e.preventDefault()
          e.stopImmediatePropagation()
          return
        }
      }
      if (e.key !== 'Tab') return
      trapTabFocus(panelRef.current, e)
    }
    window.addEventListener('keydown', onKey, true)
    return () => window.removeEventListener('keydown', onKey, true)
  }, [open])

  // 按 query 过滤：匹 keys 或 desc，子串模糊匹配
  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase()
    if (!q) return SHORTCUTS
    const result: typeof SHORTCUTS = []
    for (const cat of SHORTCUTS) {
      const items = cat.items.filter(
        (it) => it.keys.toLowerCase().includes(q) || it.desc.toLowerCase().includes(q),
      )
      if (items.length > 0) result.push({ category: cat.category, items })
    }
    return result
  }, [query])

  // 总数显示在 header
  const totalCount = useMemo(() => SHORTCUTS.reduce((s, c) => s + c.items.length, 0), [])
  const filteredCount = useMemo(
    () => filtered.reduce((s, c) => s + c.items.length, 0),
    [filtered],
  )

  if (!open) return null

  const zoomStyle = fontZoom !== 1 ? { zoom: fontZoom } : undefined

  return createPortal(
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/50 backdrop-blur-sm"
      style={zoomStyle}
      onClick={() => setOpen(false)}
      role="dialog"
      aria-modal="true"
      aria-labelledby="shortcuts-title"
    >
      <div
        ref={panelRef}
        className="w-full max-w-md rounded-lg border bg-card shadow-2xl"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="flex items-center justify-between border-b px-4 py-3">
          <div className="flex items-center gap-2">
            <Keyboard className="h-4 w-4 text-primary" />
            <span id="shortcuts-title" className="text-sm font-semibold">快捷键</span>
            <span className="font-mono text-[10px] text-muted-foreground">
              {query ? `${filteredCount}/${totalCount}` : `共 ${totalCount} 个`}
            </span>
          </div>
          <Button variant="ghost" size="icon" className="h-7 w-7" onClick={() => setOpen(false)} aria-label="关闭快捷键帮助">
            <X className="h-4 w-4" />
          </Button>
        </div>
        <div className="border-b px-4 py-2">
          <div className="relative">
            <Search className="absolute left-2 top-1/2 h-3 w-3 -translate-y-1/2 text-muted-foreground" />
            <Input
              ref={inputRef}
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              placeholder="搜索快捷键或功能名…"
              className="h-7 pl-7 text-xs"
              aria-label="搜索快捷键"
            />
          </div>
        </div>
        <div className="max-h-80 overflow-y-auto p-4">
          {filtered.length === 0 ? (
            <div className="py-8 text-center text-xs text-muted-foreground">无匹配快捷键</div>
          ) : (
            filtered.map((cat) => (
              <div key={cat.category} className="mb-4 last:mb-0">
                <div className="mb-2 text-xs font-semibold text-muted-foreground">{cat.category}</div>
                <div className="space-y-1.5">
                  {cat.items.map((item) => (
                    <div key={item.keys} className="flex items-center justify-between gap-2 text-xs">
                      <span className="text-muted-foreground">{item.desc}</span>
                      <div className="flex shrink-0 gap-0.5">
                        {item.keys.split('+').map((k) => (
                          <kbd
                            key={k}
                            className="inline-flex h-5 min-w-5 items-center justify-center rounded border bg-muted px-1.5 font-mono text-[10px] font-semibold"
                          >
                            {k}
                          </kbd>
                        ))}
                      </div>
                    </div>
                  ))}
                </div>
              </div>
            ))
          )}
        </div>
        <div className="border-t bg-muted/30 px-4 py-1.5 text-[10px] text-muted-foreground">
          按 <kbd className="rounded border border-border/60 bg-card px-1 font-mono">ESC</kbd> 关闭 ·
          新增快捷键时请同步更新 ``ShortcutsOverlay`` 列表
        </div>
      </div>
    </div>,
    document.body,
  )
}
