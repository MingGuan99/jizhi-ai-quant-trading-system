import { useCallback, type KeyboardEvent as ReactKeyboardEvent, type RefObject } from 'react'
import type { Virtualizer } from '@tanstack/react-virtual'
import type { VirtualItem } from './experimentTreeTypes'

interface UseExperimentTreeKeyboardArgs {
  jobIdsInOrder: string[]
  focusedJobId: string | null
  activeJob: string | null
  virtualItems: VirtualItem[]
  rowVirtualizer: Virtualizer<HTMLDivElement, Element>
  compareMode: boolean
  onSelectJob: (jobId: string) => void
  onToggleSelect: (jobId: string) => void
  setFocusedJobId: (id: string | null) => void
  parentRef?: RefObject<HTMLDivElement | null>
}

/** ↑↓ 移动焦点，Space/Enter 选中（对比模式 Space 切换勾选） */
export function useExperimentTreeKeyboard({
  jobIdsInOrder,
  focusedJobId,
  activeJob,
  virtualItems,
  rowVirtualizer,
  compareMode,
  onSelectJob,
  onToggleSelect,
  setFocusedJobId,
}: UseExperimentTreeKeyboardArgs) {
  return useCallback(
    (e: ReactKeyboardEvent<HTMLDivElement>) => {
      const tag = (e.target as HTMLElement).tagName
      if (tag === 'INPUT' || tag === 'TEXTAREA' || tag === 'SELECT') return
      if (jobIdsInOrder.length === 0) return

      if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
        e.preventDefault()
        if (focusedJobId == null) {
          const initial =
            activeJob && jobIdsInOrder.includes(activeJob)
              ? activeJob
              : e.key === 'ArrowDown'
                ? jobIdsInOrder[0]
                : jobIdsInOrder[jobIdsInOrder.length - 1]
          setFocusedJobId(initial)
          const itemIndex = virtualItems.findIndex(
            (i) => i.type === 'job' && i.job.job_id === initial,
          )
          if (itemIndex >= 0) rowVirtualizer.scrollToIndex(itemIndex)
          return
        }
        const idx = jobIdsInOrder.indexOf(focusedJobId)
        const base = idx < 0 ? 0 : idx
        const nextIdx =
          e.key === 'ArrowDown'
            ? Math.min(jobIdsInOrder.length - 1, base + 1)
            : Math.max(0, base - 1)
        const nextId = jobIdsInOrder[nextIdx]
        setFocusedJobId(nextId)
        const itemIndex = virtualItems.findIndex(
          (i) => i.type === 'job' && i.job.job_id === nextId,
        )
        if (itemIndex >= 0) rowVirtualizer.scrollToIndex(itemIndex)
        return
      }

      if (e.key === ' ' || e.key === 'Enter') {
        const target = focusedJobId ?? activeJob
        if (!target || !jobIdsInOrder.includes(target)) return
        e.preventDefault()
        if (compareMode && e.key === ' ') {
          onToggleSelect(target)
        } else {
          onSelectJob(target)
        }
      }
    },
    [
      jobIdsInOrder,
      focusedJobId,
      activeJob,
      virtualItems,
      rowVirtualizer,
      compareMode,
      onSelectJob,
      onToggleSelect,
      setFocusedJobId,
    ],
  )
}
