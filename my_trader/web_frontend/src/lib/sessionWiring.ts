/**
 * 壳层会话事件的集中接线（组合根模块，由 main.tsx 在 App 之前 import）。
 *
 * O-1 消解 (2026-07-25)：这里是唯一知道「事件 → 具体行为」的地方。
 * 产生方（stores/app、stores/websocket、lib/auth）只 emit，不再反向 import
 * 消费方；消费方（lib/initialData、hooks/useConnectionToast）保持原样，
 * 不感知总线。依赖方向：sessionWiring → 各模块 → lib/sessionBus，单向无环。
 *
 * 加载保证：main.tsx 在本模块之后才开始渲染 App，任何 ws 连接/401 都发生在
 * 绑定完成之后，不会出现「事件早于订阅」的漏接窗口。
 */

import { onSessionEvent } from '@/lib/sessionBus'
import { pendingSessionRefresh, inSessionRotationGrace } from '@/lib/sessionRefreshFlight'
import { verifyCurrentSession } from '@/lib/sessionVerify'
import { useAppStore } from '@/stores/app'
import { wsManager } from '@/stores/websocket'
import { resetConnectionToastFlag } from '@/hooks/useConnectionToast'
import {
  fetchInitialData,
  resetFetchRetryCount,
  subscribeInstruments,
  abortFetch,
} from '@/lib/initialData'
import { loadWatchlistInstruments } from '@/lib/watchlist'
import { devNoop } from '@/lib/utils'

/** F-002 (2026-08-16): leader 拉完全量数据后广播快照 —— follower 已不再自行拉 REST
 *  （websocket auth_success 分支区分 leader/follower），靠本广播 + 增量事件补数据。 */
function broadcastSnapshotAfterFetch(): void {
  if (wsManager.isLeader) {
    try { wsManager.broadcastSnapshot() } catch (err) { devNoop('sessionWiring:snapshot-broadcast', err) }
  }
}

function refetchInitialData(): void {
  resetFetchRetryCount()
  // fetchInitialData 内部有 _fetchInProgress 互斥与失败重试，这里只需触发
  fetchInitialData()
    .then(broadcastSnapshotAfterFetch)
    .catch((err) => devNoop('sessionWiring:fetchInitialData', err))
}

// ws auth_success（首连与重连）：拉全量初始数据（含全市场股票列表）
onSessionEvent('ws-authenticated', refetchInitialData)

// 引擎 snapshot_loaded：重排后重新拉取（去抖在 websocket 侧完成）
onSessionEvent('ws-snapshot-loaded', refetchInitialData)

// watchlist 周期刷新：把自选股喂进 Engine watch-list，失败静默
onSessionEvent('watchlist-refresh', () => {
  try {
    const instruments = loadWatchlistInstruments()
    // F-013 (2026-08-16): 与 initialData._ensureInitialSubscription 对齐 —— 后端
    // /api/quotes/subscribe 批量上限 100（超限 400，静默失败），自选股 >100 只时
    // 旧实现单次全量提交必然被拒。分批 ≤100 提交。
    for (let i = 0; i < instruments.length; i += 100) {
      subscribeInstruments(instruments.slice(i, i + 100)).catch(() => { /* silent */ })
    }
  } catch (err) {
    devNoop('sessionWiring:watchlist-refresh', err)
  }
})

// 本地登出：关 WS、重置连接 toast 的去重 flag
onSessionEvent('logout', () => {
  try {
    wsManager.shutdown()
  } catch (err) {
    devNoop('sessionWiring:logout-shutdown', err)
  }
  // F-010 (2026-08-16): 登出必须 abort 在途全量拉取 —— 否则旧账号的 fetch 在新账号
  // 登录后完成，会把旧账号数据写进新账号会话；旧请求的 401 还会把新登录账号踢下线。
  try {
    abortFetch()
  } catch (err) {
    devNoop('sessionWiring:logout-abort', err)
  }
  resetConnectionToastFlag()
})

// 进入免认证模式：强制重连，让匿名会话立刻拿到数据
onSessionEvent('auth-disabled', () => {
  try {
    wsManager.forceReconnect()
  } catch (err) {
    devNoop('sessionWiring:auth-disabled', err)
  }
})

onSessionEvent('token-refreshed', () => wsManager.forceReconnect())

// HTTP 401（session 失效）：仅在仍处于登录态时登出，避免重复 logout
onSessionEvent('unauthorized', async () => {
  // 服务端在响应续期前就已撤销旧凭证，同期请求的 401 需等轮换结果。
  if (pendingSessionRefresh && await pendingSessionRefresh) return
  // 轮换刚成功：旧凭证请求的迟到 401 属竞态，用新凭证重连，不登出。
  if (useAppStore.getState().authenticated && inSessionRotationGrace()) {
    try { wsManager.forceReconnect() } catch (err) { devNoop('sessionWiring:rotation-grace', err) }
    return
  }
  if (!useAppStore.getState().authenticated) return
  // 窗口外的 401 也可能只是旧凭证（服务端排队处理 / 其他窗口刚轮换）：用当前凭证复核，
  // 只有服务端明确拒绝当前凭证才登出（续期失败才跳登录）。
  const verdict = await verifyCurrentSession()
  if (verdict !== 'invalid') return
  const store = useAppStore.getState()
  if (store.authenticated) store.logout()
})
