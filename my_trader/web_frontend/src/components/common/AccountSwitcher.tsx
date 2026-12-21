/**
 * 多账户切换组件 (M17)
 *
 * 替代 Sidebar.tsx 中的原始 <select>，提供：
 * - 下拉列表：账户名称、账户 ID、连接状态指示灯（绿=已连接，灰=断开）
 * - 当前账户高亮 + 勾选标记
 * - 点击切换账户（调用 store.setActiveAccount）
 * - 账户余额摘要（来自 store.dashboard）
 * - 键盘导航（上/下箭头、Enter 选择、Esc 关闭）
 * - 暗色主题 + hover 状态
 * - 仅一个账户时只显示账户名（无下拉）
 */

import { useCallback, useEffect, useId, useMemo, useRef, useState } from 'react'
import { Check, ChevronDown, Circle, User } from 'lucide-react'
import { useAppStore } from '@/stores/app'
import { fmtCny } from '@/lib/format'
import { cn } from '@/lib/utils'
import { useAccountSwitch } from '@/hooks/useAccountSwitch'

// ---------------------------------------------------------------------------
// 组件
// ---------------------------------------------------------------------------

export function AccountSwitcher() {
  const accounts = useAppStore((s) => s.accounts)
  const activeAccountId = useAppStore((s) => s.activeAccountId)
  const globalConnected = useAppStore((s) => s.connected)
  const dashboard = useAppStore((s) => s.dashboard)
  // F-010 (2026-08-16)：非乐观切换统一实现（单一实现，防乐观竞态）
  const { switchAccount } = useAccountSwitch()

  const [isOpen, setIsOpen] = useState(false)
  const [highlightIndex, setHighlightIndex] = useState(-1)
  const containerRef = useRef<HTMLDivElement>(null)
  const triggerRef = useRef<HTMLButtonElement>(null)
  const pendingRef = useRef(false)

  // 当前活跃账户对象
  const activeAccount = useMemo(
    () => accounts.find((a) => a.id === activeAccountId),
    [accounts, activeAccountId],
  )

  // 键盘导航：可聚焦的账户列表
  const accountList = useMemo(() => accounts, [accounts])

  // 点击外部关闭
  useEffect(() => {
    function handleClickOutside(e: MouseEvent) {
      if (containerRef.current && !containerRef.current.contains(e.target as Node)) {
        setIsOpen(false)
      }
    }
    if (isOpen) {
      document.addEventListener('mousedown', handleClickOutside)
      return () => document.removeEventListener('mousedown', handleClickOutside)
    }
  }, [isOpen])

  // 打开时重置高亮
  useEffect(() => {
    if (isOpen) {
      const idx = accountList.findIndex((a) => a.id === activeAccountId)
      // isOpen 翻转时把高亮重置为当前账户 — 同时支持键盘上下移动覆盖, 因此不能用纯派生 useMemo
      // eslint-disable-next-line react-hooks/set-state-in-effect
      setHighlightIndex(idx >= 0 ? idx : 0)
    } else {
      setHighlightIndex(-1)
    }
  }, [isOpen, accountList, activeAccountId])

  const handleToggle = useCallback(() => {
    if (accounts.length > 1) {
      setIsOpen((prev) => !prev)
    }
  }, [accounts.length])

  const handleSelect = useCallback(
    async (id: string) => {
      // B4-003修复：加 pending 锁防并发切换竞态，对齐 TradeChannelSwitcher
      if (id === activeAccountId || pendingRef.current) {
        setIsOpen(false)
        return
      }
      // F-010 (2026-08-16)：非乐观切换 —— 后端确认成功才写 store；
      // 旧实现乐观更新在先, 在途窗口内下单请求已带新账户 id, 失败回滚前可能按错误账户路由。
      pendingRef.current = true
      setIsOpen(false)
      try {
        await switchAccount(id, activeAccountId)
      } finally {
        pendingRef.current = false
      }
    },
    [activeAccountId, switchAccount],
  )

  // 键盘导航
  const handleKeyDown = useCallback(
    (e: React.KeyboardEvent) => {
      if (!isOpen) {
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault()
          if (accounts.length > 1) setIsOpen(true)
        }
        return
      }

      switch (e.key) {
        case 'ArrowDown':
          e.preventDefault()
          setHighlightIndex((prev) =>
            prev < accountList.length - 1 ? prev + 1 : 0,
          )
          break
        case 'ArrowUp':
          e.preventDefault()
          setHighlightIndex((prev) =>
            prev > 0 ? prev - 1 : accountList.length - 1,
          )
          break
        case 'Enter':
          e.preventDefault()
          if (highlightIndex >= 0 && highlightIndex < accountList.length) {
            void handleSelect(accountList[highlightIndex].id)
          }
          break
        case 'Escape':
          e.preventDefault()
          setIsOpen(false)
          break
      }
    },
    [isOpen, accountList, highlightIndex, handleSelect, accounts.length],
  )

  // 余额摘要
  const balanceSummary = useMemo(() => {
    if (!dashboard) return null
    const equity = dashboard.total_equity
    // BUG-XTA-107: 「可用」取真可用（不含挂单冻结），旧引擎回退 cash
    const cash = dashboard.available_cash ?? dashboard.cash
    const pnl = dashboard.total_pnl
    if (equity == null && cash == null && pnl == null) return null
    return { equity, cash, pnl }
  }, [dashboard])

  // R49-01: WAI-ARIA APG listbox 模式 — 触发按钮始终保留焦点，由 aria-activedescendant
  // 指向当前高亮 option，让屏幕阅读器在 ArrowDown/Up 时朗读"X 选项，已选/未选"。
  // 与 CommandPalette 的 combobox 变体同款约定：useId 锚定稳定前缀，避免多个
  // AccountSwitcher 并存时 listbox / option id 冲突。
  // 必须在 early return 之前调用,以满足 react-hooks/rules-of-hooks (每次 render 调用顺序一致).
  const reactId = useId()

  // ── 单账户模式：仅显示账户名 ──
  if (accounts.length <= 1) {
    const name = activeAccount?.name || activeAccountId || '未登录'
    return (
      <div className="flex h-9 w-9 items-center justify-center" title={`账户：${name}`}>
        <User className="h-3.5 w-3.5 text-muted-foreground" />
      </div>
    )
  }

  const idPrefix = `account-switcher-${reactId}`
  const LISTBOX_ID = `${idPrefix}-listbox`
  const optionIdAt = (idx: number) => `${idPrefix}-option-${idx}`
  const activeOptionId = isOpen && highlightIndex >= 0 && highlightIndex < accountList.length
    ? optionIdAt(highlightIndex)
    : undefined

  // ── 多账户模式：下拉切换 ──
  return (
    <div ref={containerRef} className="relative">
      {/* 触发按钮 */}
      <button
        ref={triggerRef}
        onClick={handleToggle}
        onKeyDown={handleKeyDown}
        className={cn(
          'flex h-9 w-9 items-center justify-center rounded-md transition-colors',
          isOpen
            ? 'bg-accent text-accent-foreground'
            : 'text-muted-foreground hover:bg-muted hover:text-foreground',
        )}
        aria-label="切换账户"
        aria-expanded={isOpen}
        aria-haspopup="listbox"
        // R49-01: 展开时关联到 listbox + 当前高亮 option
        // 收起时不挂载（aria-controls 指向不存在的节点会让 AT 报错；aria-activedescendant 同理）
        {...(isOpen ? { 'aria-controls': LISTBOX_ID } : {})}
        {...(activeOptionId ? { 'aria-activedescendant': activeOptionId } : {})}
      >
        <div className="flex flex-col items-center gap-0.5">
          <User className="h-3 w-3" />
          <ChevronDown className={cn('h-2 w-2 transition-transform', isOpen && 'rotate-180')} />
        </div>
      </button>

      {/* 下拉面板 */}
      {isOpen && (
        <div
          id={LISTBOX_ID}
          role="listbox"
          aria-label="账户列表"
          className="absolute bottom-full left-1/2 z-50 mb-1 -translate-x-1/2 w-56 rounded-md border border-border bg-popover shadow-lg"
        >
          {/* 余额摘要 */}
          {balanceSummary && (
            <div className="border-b border-border px-3 py-2 text-[10px] text-muted-foreground">
              <div className="flex justify-between">
                <span>总权益</span>
                <span className="font-mono tabular-nums">
                  {fmtCny(balanceSummary.equity)}
                </span>
              </div>
              <div className="flex justify-between mt-0.5">
                <span>可用</span>
                <span className="font-mono tabular-nums">
                  {fmtCny(balanceSummary.cash)}
                </span>
              </div>
              {balanceSummary.pnl != null && (
                <div className="flex justify-between mt-0.5">
                  <span>盈亏</span>
                  <span
                    className={cn(
                      'font-mono tabular-nums',
                      balanceSummary.pnl > 0
                        ? 'text-up'
                        : balanceSummary.pnl < 0
                          ? 'text-down'
                          : '',
                    )}
                  >
                    {fmtCny(balanceSummary.pnl, { signed: true })}
                  </span>
                </div>
              )}
            </div>
          )}

          {/* 账户列表 */}
          <div className="max-h-48 overflow-y-auto py-1">
            {accountList.map((account, idx) => {
              const isActive = account.id === activeAccountId
              const isHighlighted = idx === highlightIndex
              return (
                <div
                  key={account.id}
                  // R49-01: 稳定 id 用于触发按钮 aria-activedescendant 锚定
                  id={optionIdAt(idx)}
                  role="option"
                  aria-selected={isActive}
                  className={cn(
                    'flex cursor-pointer items-center gap-2 px-3 py-1.5 text-xs transition-colors',
                    isHighlighted && 'bg-accent text-accent-foreground',
                    !isHighlighted && !isActive && 'hover:bg-accent/50',
                    isActive && !isHighlighted && 'bg-accent/20',
                  )}
                  onClick={() => void handleSelect(account.id)}
                  onMouseEnter={() => setHighlightIndex(idx)}
                >
                  {/* 连接状态指示灯 */}
                  <Circle
                    className={cn(
                      'h-2 w-2 shrink-0 fill-current',
                      (isActive && globalConnected) || account.connected
                        ? 'text-emerald-500'
                        : 'text-muted-foreground/40',
                    )}
                  />

                  {/* 账户名称 + ID */}
                  <div className="flex-1 min-w-0">
                    <div className="truncate font-medium">{account.name}</div>
                    <div className="truncate text-[10px] text-muted-foreground font-mono">
                      {account.id}
                    </div>
                  </div>

                  {/* 当前账户勾选标记 */}
                  {isActive && (
                    <Check className="h-3.5 w-3.5 shrink-0 text-primary" />
                  )}
                </div>
              )
            })}
          </div>
        </div>
      )}
    </div>
  )
}
