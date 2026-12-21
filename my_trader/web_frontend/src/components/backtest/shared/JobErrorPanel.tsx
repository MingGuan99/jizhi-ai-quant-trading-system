import { useState, useRef, useCallback } from 'react'
import { AlertTriangle, X, ChevronDown, ChevronUp } from 'lucide-react'
import { cn } from '@/lib/utils'
import { JobFailureCard } from './JobFailureCard'

interface JobErrorPanelProps {
  jobId: string
  error: string
  /** B1：结构化错误码，透传给 JobFailureCard */
  errorCode?: string | null
  onDismiss?: () => void
  defaultExpanded?: boolean
}

export function JobErrorPanel({ jobId, error, errorCode, onDismiss, defaultExpanded = false }: JobErrorPanelProps) {
  const [expanded, setExpanded] = useState(defaultExpanded)
  const preRef = useRef<HTMLPreElement>(null)

  // F-P3-6: 仅一处省略号，避免「...…」叠加
  const shortId = jobId.length > 8 ? `${jobId.slice(0, 8)}…` : jobId

  const toggle = useCallback(() => setExpanded((v) => !v), [])

  const handleKeyDown = useCallback((e: React.KeyboardEvent) => {
    if (e.key === 'Enter' || e.key === ' ') {
      e.preventDefault()
      toggle()
    }
  }, [toggle])

  // XSS-safe: use ref to set textContent, never innerHTML
  const setPreText = useCallback((el: HTMLPreElement | null) => {
    preRef.current = el
    if (el) el.textContent = error
  }, [error])

  return (
    <div data-testid="job-error-panel" className={cn(
      'flex items-center gap-3 border-b bg-destructive/5 p-4',
    )}>
      <AlertTriangle className="h-5 w-5 flex-shrink-0 text-destructive" />
      <div className="flex flex-1 flex-col gap-1">
        <div className="flex items-center gap-2">
          <span
            data-testid="job-error-header"
            role="button"
            tabIndex={0}
            onClick={toggle}
            onKeyDown={handleKeyDown}
            className="flex cursor-pointer items-center gap-1 text-sm font-medium text-destructive"
          >
            任务 {shortId} 失败
            {expanded ? <ChevronUp className="h-3 w-3" /> : <ChevronDown className="h-3 w-3" />}
          </span>
        </div>
        {expanded && (
          <>
            {/* A2-2（2026-07-24）：三段式失败解释在前（用户语言），原始错误在后（排查用） */}
            <JobFailureCard error={error} errorCode={errorCode} className="mt-1" />
            <pre
              ref={setPreText}
              data-testid="job-error-pre"
              className="mt-1 max-h-40 overflow-auto whitespace-pre-wrap break-all rounded bg-muted p-2 text-xs font-mono text-destructive"
            />
          </>
        )}
      </div>
      <button
        data-testid="job-error-dismiss"
        onClick={onDismiss ?? (() => {})}
        aria-label="关闭错误提示"
        className="flex-shrink-0 rounded p-1 text-muted-foreground hover:bg-accent"
      >
        <X className="h-4 w-4" />
      </button>
    </div>
  )
}
