import { useEffect, useState } from 'react'
import { getLogTail, type LogKind, type LogTailData } from '@/lib/scheduledTasksApi'

type State = { kind: 'loading' } | { kind: 'denied' } | { kind: 'failed' } | { kind: 'ok'; data: LogTailData }

/** 日志尾（仅管理员入口）：后端只读文件末尾 256 KB，坏字节已替换。 */
export function LogTail({ kind, task, lines = 200 }: { kind: LogKind; task?: string; lines?: number }) {
  const [state, setState] = useState<State>({ kind: 'loading' })

  useEffect(() => {
    const controller = new AbortController()
    getLogTail(kind, lines, task, controller.signal)
      .then(({ ok, status, data }) => {
        if (controller.signal.aborted) return
        if (ok && data) setState({ kind: 'ok', data })
        else setState({ kind: status === 403 ? 'denied' : 'failed' })
      })
      .catch(() => {
        if (!controller.signal.aborted) setState({ kind: 'failed' })
      })
    return () => controller.abort()
  }, [kind, task, lines])

  if (state.kind === 'loading') return <p className="text-xs text-muted-foreground">加载中…</p>
  if (state.kind === 'denied') return <p className="text-xs text-muted-foreground">日志仅管理员可见。</p>
  if (state.kind === 'failed') return <p className="text-xs text-destructive">日志读取失败，未显示推断内容。</p>
  const { data } = state
  if (!data.readable) return <p className="text-xs text-muted-foreground">日志文件不存在或不可读。</p>
  return (
    <div className="space-y-2" data-testid="st-log-tail">
      {data.truncated ? (
        <p className="text-[11px] text-muted-foreground">
          仅显示末尾部分{data.size_bytes != null ? `（文件共 ${Math.round(data.size_bytes / 1024)} KB）` : ''}。
        </p>
      ) : null}
      {data.lines.length === 0 ? (
        <p className="text-xs text-muted-foreground">日志为空。</p>
      ) : (
        <pre className="max-h-[60dvh] overflow-auto whitespace-pre-wrap break-all rounded bg-muted p-2 font-mono text-[11px]">
          {data.lines.join('\n')}
        </pre>
      )}
    </div>
  )
}
