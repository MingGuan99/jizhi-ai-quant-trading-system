import { enableMapSet } from 'immer'
import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import App from './App'
import { ErrorBoundary } from './components/ErrorBoundary'
import { initSentry } from './lib/sentry'
import './lib/i18n'
// 壳层会话事件接线（O-1）：必须在 App 渲染前完成绑定，保证 ws/401 事件不漏接
import './lib/sessionWiring'
import './index.css'

enableMapSet()

initSentry()

const rootEl = document.getElementById('root')
if (!rootEl) throw new Error('#root not found')

createRoot(rootEl).render(
  <StrictMode>
    <ErrorBoundary scope="应用">
      <App />
    </ErrorBoundary>
  </StrictMode>,
)
