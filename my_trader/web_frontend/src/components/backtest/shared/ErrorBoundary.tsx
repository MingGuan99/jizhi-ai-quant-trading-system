import { Component, type ReactNode } from 'react'

/**
 * F1 修复 (2026-07-18): 回测页全局错误边界
 *
 * 捕获 Tab 内容区（DashboardView / TradesTable / RiskPanel 等）渲染期错误，
 * 只降级出错区域而不拖垮整个页面（Header / 左侧任务列表仍可操作）。
 * 降级面板提供"重试"按钮，点击后重置 state 尝试恢复 children 渲染。
 */

interface ErrorBoundaryProps {
  children: ReactNode
  /** 降级面板标题，默认 "渲染出错" */
  fallbackTitle?: string
}

interface ErrorBoundaryState {
  error: Error | null
}

export class ErrorBoundary extends Component<ErrorBoundaryProps, ErrorBoundaryState> {
  state: ErrorBoundaryState = { error: null }

  static getDerivedStateFromError(error: Error): ErrorBoundaryState {
    return { error }
  }

  componentDidCatch(error: Error, info: { componentStack?: string }) {
    // 保留控制台日志便于排查；Sentry 上报由全局 src/components/ErrorBoundary 负责，此处不重复
    console.error('[Backtest ErrorBoundary]', error, info.componentStack)
  }

  reset = () => {
    this.setState({ error: null })
  }

  render() {
    const { error } = this.state
    if (error) {
      return (
        // a11y 审计 (2026-07-18): role=alert 让屏幕阅读器感知渲染崩溃降级态
        <div role="alert" className="flex h-full items-center justify-center p-4">
          <div className="w-full max-w-md rounded border border-destructive/40 bg-card p-4">
            <div className="mb-2 text-xs font-semibold text-destructive">
              {this.props.fallbackTitle ?? '渲染出错'}
            </div>
            <div className="mb-3 break-all font-mono text-[var(--bt-font-sm)] text-muted-foreground">{error.message}</div>
            <button
              type="button"
              onClick={this.reset}
              className="rounded bg-primary px-3 py-1.5 text-xs font-semibold text-primary-foreground hover:bg-primary/90"
            >
              重试
            </button>
          </div>
        </div>
      )
    }
    return this.props.children
  }
}
