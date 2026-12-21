/**
 * 服务端推送的 1m K 线增量 bar 全局事件总线.
 *
 * 设计: 不走 zustand store, 避免每 bar 都触发 React 重渲染. 直接订阅 push,
 * 由 `KLineChart` 在 useEffect 内调用 `klinecharts` 的 `subscribeBar` callback,
 * `klinecharts` 内部合并到当前 visible bar.
 *
 * 数据源: backend `KlineBarAggregator` 1Hz / instrument 节流的 `EVT_KLINE_UPDATE`
 * → web_monitor `_event_to_ws_topics` → WS `kline` 频道 → `stores/websocket.ts`
 * → `klineBarBus.emit(...)`.
 *
 * 与前端本地 `aggregate1m` 关系: 后者作 fallback. 服务端 bus 推到时直接覆盖
 * (Klinecharts subscribeBar 同 timestamp 即视为同一 bar 的更新, 比本地累积
 * 更准 — 服务端能感知 quote_update 的真实 timestamp, 不依赖客户端时钟).
 */

export interface KlineBarPayload {
  instrument_id: string
  period: string  // '1m'
  /** bucket 起点 ms epoch */
  t: number
  o: number
  h: number
  l: number
  c: number
  v: number
  /** quote 真实 timestamp (ns), 调试用 */
  timestamp_ns?: number
  /** DQ-XTC-053: 合成行情标识（--fake-quotes 链路透传，与 REST 字段同名同义） */
  synthetic?: boolean
}

type Listener = (bar: KlineBarPayload) => void

// per-instrument listener sets. 同标的允许多个 KLineChart 实例 (Tauri + 浏览器
// 同时打开 / dockview 多面板) 并行订阅. Map 而非 Record 是为了 immutable
// reference 不会让 selector 误以为状态变了.
const _listeners = new Map<string, Set<Listener>>()

// F-021 (2026-08-16): listener 异常日志按 1s 节流 —— 高频 bar × 持续异常 listener
// 会每条刷一次 console.error（1Hz×N 标的）。
let _lastListenerErrorLog = 0

export function subscribeKlineBar(instrumentId: string, listener: Listener): () => void {
  if (!instrumentId) return () => { /* noop */ }
  let bucket = _listeners.get(instrumentId)
  if (!bucket) {
    bucket = new Set()
    _listeners.set(instrumentId, bucket)
  }
  bucket.add(listener)
  return () => {
    const b = _listeners.get(instrumentId)
    if (!b) return
    b.delete(listener)
    if (b.size === 0) _listeners.delete(instrumentId)
  }
}

export function emitKlineBar(bar: KlineBarPayload): void {
  if (!bar || !bar.instrument_id) return
  const bucket = _listeners.get(bar.instrument_id)
  if (!bucket || bucket.size === 0) return
  // 复制 listener 集合再迭代, 防止 listener 在调用过程中调 unsubscribe 改集合
  // 引起的 'iterator mutation' 异常.
  for (const fn of Array.from(bucket)) {
    try {
      fn(bar)
    } catch (e) {
      // 单个 listener 异常不影响其它. 控制台留痕便于排查（1s 节流）.
      const now = Date.now()
      if (now - _lastListenerErrorLog > 1000) {
        _lastListenerErrorLog = now
        console.error('[kline-bar-bus] listener threw, dropping bar for', bar.instrument_id, e)
      }
    }
  }
}

/** 测试 / 切账户重置用 — 清掉所有订阅. */
export function _resetKlineBarBus(): void {
  _listeners.clear()
}

/** 调试: 返回当前订阅的 instrument 数, 单测断言用. */
export function _klineBarBusSize(): number {
  return _listeners.size
}
