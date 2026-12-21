/**
 * 壳层会话事件总线（叶子模块：不 import 任何 src 内模块，可被任意层依赖）。
 *
 * O-1 消解 (2026-07-25)：此前 stores/app ⇄ stores/websocket、app ⇄ lib/auth、
 * app ⇄ hooks/useConnectionToast、websocket → lib/initialData → app 之间存在
 * 逻辑双向依赖，靠函数体内动态 import（"创可贴"）规避模块初始化环。
 * 现统一改为：产生方 emitSessionEvent，消费方在 lib/sessionWiring.ts（组合根，
 * 由 main.tsx 在 App 之前加载）里集中绑定，依赖方向全部单向朝下。
 *
 * 事件全部无 payload —— 需要数据的场景由 handler 自行从 store/localStorage 取，
 * 保持总线契约最小。
 */

export type SessionEvent =
  /** ws 收到 auth_success：应拉取全量初始数据（连接与重连都会触发） */
  | 'ws-authenticated'
  /** 引擎 snapshot_loaded（websocket 侧已做 500ms 合并去抖后发出） */
  | 'ws-snapshot-loaded'
  /** watchlist 周期刷新 tick（120s）：应订阅自选股行情 */
  | 'watchlist-refresh'
  /** 本地登出：关连接、重置 toast、清理会话态 */
  | 'logout'
  /** 进入免认证模式：强制重连拿匿名会话数据 */
  | 'auth-disabled'
  /** 续期撤销了旧凭证，长连接需用新凭证重新握手 */
  | 'token-refreshed'
  /** HTTP 401（session 失效）：若仍处于登录态应登出。403 不走这里 */
  | 'unauthorized'

type Handler = () => void

const handlers = new Map<SessionEvent, Set<Handler>>()

/** 订阅会话事件，返回退订函数。handler 抛异常会被吞掉（保护 emit 现场，如 logout 路径）。 */
export function onSessionEvent(event: SessionEvent, fn: Handler): () => void {
  let set = handlers.get(event)
  if (!set) {
    set = new Set()
    handlers.set(event, set)
  }
  set.add(fn)
  return () => {
    set.delete(fn)
  }
}

/** 发出会话事件。同步逐个调用 handler；单个 handler 异常不影响其余 handler。 */
export function emitSessionEvent(event: SessionEvent): void {
  const set = handlers.get(event)
  if (!set) return
  for (const fn of [...set]) {
    try {
      fn()
    } catch (err) {
      // F-020 (2026-08-16): 异常不阻断会话流程，但必须留痕 —— 旧实现裸 catch 全静默，
      // 生产环境 logout/重连链路若 handler 内部抛错完全不可见。
      // （独立审计跟进：不留 DEV 门 —— 生产构建同样需要可见，否则原发现并未修复。）
      console.warn('[sessionBus] handler threw:', event, err)
    }
  }
}

/** 仅供测试：清空全部订阅。生产代码请勿调用。 */
export function _resetSessionBusForTest(): void {
  handlers.clear()
}
