import * as Sentry from '@sentry/react'

export function initSentry() {
  const env = import.meta.env as Record<string, string | undefined>
  const dsn = env.VITE_SENTRY_DSN
  if (!dsn) {
    if (env.DEV) console.info('[sentry] VITE_SENTRY_DSN 未配置，跳过初始化')
    return
  }
  Sentry.init({
    dsn,
    environment: env.MODE,
    release: env.VITE_APP_VERSION,
    tracesSampleRate: 0.1,
    replaysSessionSampleRate: 0,
    replaysOnErrorSampleRate: 0.5,
    integrations: [
      Sentry.browserTracingIntegration(),
      Sentry.replayIntegration({ maskAllText: true, blockAllMedia: true }),
    ],
    // D-014: 上报清洗——剥离请求 URL 查询参数与认证头，超长 console 面包屑丢弃，
    // 防止 token/订单参数随错误上报流出到第三方（sentry.io）。
    beforeSend: (event) => {
      if (event.request?.url) {
        event.request.url = event.request.url.split('?')[0]
      }
      if (event.request?.headers) {
        delete event.request.headers.Authorization
        delete event.request.headers.Cookie
      }
      return event
    },
    beforeBreadcrumb: (breadcrumb) => {
      if (
        breadcrumb.category === 'console' &&
        breadcrumb.message &&
        breadcrumb.message.length > 500
      ) {
        return null
      }
      // AD-015 (PR3425 审计尾巴): fetch/xhr 面包屑的 data.url 原样透传查询串——
      // 若未来任何调用以 query 携带凭证/业务参数会随面包屑流出第三方。与 beforeSend
      // 的 event.request.url 同款剥除。当前全前端无 token-in-URL 调用点，属纵深加固。
      const data = breadcrumb.data as { url?: string } | undefined
      if (data?.url && data.url.includes('?')) {
        breadcrumb.data = { ...data, url: data.url.split('?')[0] }
      }
      return breadcrumb
    },
  })
}

export const captureException = Sentry.captureException
export const captureMessage = Sentry.captureMessage
