import { Component, type ReactNode } from 'react'
import { captureException } from '@/lib/sentry'
import { isChunkLoadError } from '@/lib/lazyWithRetry'

interface Props {
  scope: string
  fallback?: (error: Error, reset: () => void) => ReactNode
  children: ReactNode
}

interface State {
  error: Error | null
  errorTime: number
  stackOpen: boolean
  copied: boolean
}

export class ErrorBoundary extends Component<Props, State> {
  state: State = { error: null, errorTime: 0, stackOpen: false, copied: false }
  // R41-03：复制成功后 2s 自动清 copied 旗的 setTimeout；卸载或 reset 时必须取消，
  // 否则 unmounted setState → React 警告（生产环境下还会污染 Sentry）。
  private copiedTimer: ReturnType<typeof setTimeout> | null = null

  static getDerivedStateFromError(error: Error): State {
    return { error, errorTime: Date.now(), stackOpen: false, copied: false }
  }

  componentDidCatch(error: Error, info: { componentStack?: string }) {
    if (import.meta.env.DEV) {
      console.error(`[ErrorBoundary:${this.props.scope}]`, error, info.componentStack)
    }
    try {
      captureException(error, { tags: { scope: this.props.scope } })
    } catch (e) {
      if (import.meta.env.DEV) {
        console.warn('[ErrorBoundary] sentry capture failed:', e)
      }
    }
  }

  componentWillUnmount() {
    if (this.copiedTimer !== null) {
      clearTimeout(this.copiedTimer)
      this.copiedTimer = null
    }
  }

  reset = () => {
    if (this.copiedTimer !== null) {
      clearTimeout(this.copiedTimer)
      this.copiedTimer = null
    }
    this.setState({ error: null, errorTime: 0, stackOpen: false, copied: false })
  }

  reload = () => {
    window.location.reload()
  }

  copyDetails = async () => {
    const err = this.state.error
    if (!err) return
    const detail = [
      `scope: ${this.props.scope}`,
      `time: ${new Date(this.state.errorTime).toISOString()}`,
      `message: ${err.message}`,
      `stack:`,
      err.stack ?? '(no stack)',
      `userAgent: ${navigator.userAgent}`,
    ].join('\n')
    try {
      await navigator.clipboard.writeText(detail)
      this.setState({ copied: true })
      if (this.copiedTimer !== null) clearTimeout(this.copiedTimer)
      this.copiedTimer = setTimeout(() => {
        this.copiedTimer = null
        this.setState({ copied: false })
      }, 2000)
    } catch {
      if (import.meta.env.DEV) {
        console.log('[ErrorBoundary clipboard fail, dump for manual copy]:\n', detail) // xt-pattern: XP-012
      }
    }
  }

  render() {
    if (this.state.error) {
      if (this.props.fallback) {
        return this.props.fallback(this.state.error, this.reset)
      }
      // 任务 #20 (2026-08-05): 动态 import / chunk 加载失败专属兜底。
      // React.lazy 失败后缓存 rejected promise, 「重试」重渲染无法恢复,
      // 必须引导用户整页刷新 (刷新后重新拉取模块即可恢复)。
      const chunkErr = isChunkLoadError(this.state.error)
      const isProd = import.meta.env.PROD
      const timeStr = this.state.errorTime
        ? new Date(this.state.errorTime).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
        : ''
      return (
        <div className="flex h-full w-full items-center justify-center bg-background p-6">
          <div className="w-full max-w-lg rounded-lg border border-destructive/40 bg-destructive/5 p-6 shadow-lg">
            {/* 顶部 icon + 标题 */}
            <div className="mb-3 flex items-start gap-3">
              <div className="shrink-0 rounded-full bg-destructive/15 p-2">
                {/* inline svg AlertOctagon，避免新增 lucide import 让边界类轻量 */}
                <svg
                  className="h-5 w-5 text-destructive"
                  fill="none"
                  viewBox="0 0 24 24"
                  stroke="currentColor"
                  strokeWidth={2}
                  strokeLinecap="round"
                  strokeLinejoin="round"
                  aria-hidden="true"
                >
                  <polygon points="7.86 2 16.14 2 22 7.86 22 16.14 16.14 22 7.86 22 2 16.14 2 7.86 7.86 2" />
                  <line x1="12" y1="8" x2="12" y2="12" />
                  <line x1="12" y1="16" x2="12.01" y2="16" />
                </svg>
              </div>
              <div className="min-w-0 flex-1">
                <div className="text-sm font-semibold text-destructive">
                  {chunkErr ? `${this.props.scope} 模块加载失败` : `${this.props.scope} 渲染失败`}
                </div>
                {timeStr && (
                  <div className="font-mono text-[10px] text-muted-foreground">{timeStr}</div>
                )}
              </div>
            </div>

            {/* 错误消息 */}
            <div className="mb-3 rounded border border-border/50 bg-background/60 p-3">
              <div className="font-mono text-[11px] text-muted-foreground">
                {chunkErr
                  ? '页面模块加载失败（多为 dev server 重启/网络瞬断/发版更新导致）。点击「刷新页面」重新加载即可恢复；如持续出现请清浏览器缓存后重试或联系管理员。'
                  : isProd
                    ? '组件渲染过程中出现异常。可点击"重试"恢复此区域，或刷新整个页面。如持续出现，可复制错误详情留存并向支持提供（详情仅保存在本机，不会自动上传）。'
                    : this.state.error.message}
              </div>
              {!isProd && this.state.error.stack && (
                <details
                  className="mt-2"
                  open={this.state.stackOpen}
                  onToggle={(e) => this.setState({ stackOpen: (e.currentTarget as HTMLDetailsElement).open })}
                >
                  <summary className="cursor-pointer text-[10px] text-muted-foreground hover:text-foreground">
                    {this.state.stackOpen ? '▾' : '▸'} 调用栈（仅 dev 显示）
                  </summary>
                  <pre className="mt-1 max-h-40 overflow-auto whitespace-pre-wrap break-all text-[10px] text-muted-foreground/80">
                    {this.state.error.stack}
                  </pre>
                </details>
              )}
            </div>

            {/* 操作按钮 */}
            <div className="flex flex-wrap items-center gap-2">
              {chunkErr ? (
                <button
                  type="button"
                  onClick={this.reload}
                  className="rounded bg-primary px-3 py-1.5 text-xs font-semibold text-primary-foreground hover:bg-primary/90"
                >
                  刷新页面
                </button>
              ) : (
                <button
                  type="button"
                  onClick={this.reset}
                  className="rounded bg-primary px-3 py-1.5 text-xs font-semibold text-primary-foreground hover:bg-primary/90"
                >
                  重试
                </button>
              )}
              {!chunkErr && (
                <button
                  type="button"
                  onClick={this.reload}
                  className="rounded border border-border px-3 py-1.5 text-xs hover:bg-muted"
                >
                  刷新页面
                </button>
              )}
              <button
                type="button"
                onClick={this.copyDetails}
                className="ml-auto rounded border border-border px-3 py-1.5 text-xs hover:bg-muted"
                aria-live="polite"
              >
                {this.state.copied ? '✓ 已复制' : '复制错误详情'}
              </button>
            </div>
          </div>
        </div>
      )
    }
    return this.props.children
  }
}

if (typeof window !== 'undefined') {
  if (!(window as unknown as Record<string, unknown>).__hxUnhandledInstalled) {
    window.addEventListener('unhandledrejection', (event: PromiseRejectionEvent) => {
      if (import.meta.env.DEV) {
        console.error('[Unhandled Promise Rejection]', event.reason)
      }
      try {
        const err = event.reason instanceof Error ? event.reason : new Error(String(event.reason))
        captureException(err, { tags: { source: 'unhandledrejection' } })
      } catch { /* sentry 未初始化 */ }
    })
    ;(window as unknown as Record<string, unknown>).__hxUnhandledInstalled = true
  }
}
