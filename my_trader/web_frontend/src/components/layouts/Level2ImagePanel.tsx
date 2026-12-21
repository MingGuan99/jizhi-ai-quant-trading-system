import { useState, useEffect, useRef, useCallback } from 'react'
import type { QuoteData } from '@/types'
import { cn, devNoop } from '@/lib/utils'

function buildWsUrl(path: string): string {
  const env = import.meta.env as Record<string, string | undefined>
  const explicit = env.VITE_WS_URL
  const base = explicit
    ? explicit.replace(/\/$/, '')
    : `${location.protocol === 'https:' ? 'wss:' : 'ws:'}//${location.host}`
  return `${base}${path}`
}

interface Props {
  quote: QuoteData | undefined
}

export function Level2ImagePanel({ quote }: Props) {
  const [frameUrl, setFrameUrl] = useState<string | null>(null)
  const [connected, setConnected] = useState(false)
  const [error, setError] = useState<string | null>(null)
  // 资源所有权保存最新URL，卸载时不能读取首渲染捕获的空快照。
  const frameUrlRef = useRef<string | null>(null)
  const wsRef = useRef<WebSocket | null>(null)
  const subscribedRef = useRef<string | null>(null)
  const reconnectAttemptsRef = useRef(0)
  const reconnectTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null)
  // 卸载守卫:组件卸载后不再重连
  const mountedRef = useRef(true)
  // 当前期望标的守卫:切标的时新 connect 会刷新此 ref, 旧 onclose 闭包捕获的 quote.instrument_id
  // 与之不等 → 说明已被新 connect 取代, 跳过重连, 避免重连到旧 url 且与新连接并发。
  const activeInstrumentRef = useRef<string | null>(null)

  const clearReconnect = useCallback(() => {
    if (reconnectTimerRef.current) {
      clearTimeout(reconnectTimerRef.current)
      reconnectTimerRef.current = null
    }
  }, [])

  // K2-017：connect 只依赖 instrument_id 而非整个 quote 对象——quote 引用随行情
  // tick 每笔变化（父级 quotes Map 更新），旧实现 [quote] 依赖导致 effect 每 tick
  // 重跑：cleanup 关闭 WS → connect 重建 → 重新订阅，行情活跃时连接永远在抖动、
  // 深度图帧流无法连续到达。目标标的统一经 activeInstrumentRef 读取。
  const connect = useCallback(() => {
    if (!quote) return
    setConnected(false)
    activeInstrumentRef.current = quote.instrument_id
    const instId = activeInstrumentRef.current
    if (wsRef.current) {
      try { wsRef.current.close() } catch { devNoop('Level2ImagePanel:close0') }
      wsRef.current = null
    }
    clearReconnect()

    const url = buildWsUrl('/ws/level2_stream')

    try {
      const ws = new WebSocket(url)
      wsRef.current = ws
      ws.binaryType = 'blob'

      ws.onopen = () => {
        if (wsRef.current !== ws) return
        setConnected(true)
        setError(null)
        reconnectAttemptsRef.current = 0
        ws.send(JSON.stringify({ action: 'subscribe', instrument_id: instId }))
        subscribedRef.current = instId
      }

      ws.onmessage = (event) => {
        if (wsRef.current !== ws) return
        if (event.data instanceof Blob) {
          const url = URL.createObjectURL(event.data)
          if (frameUrlRef.current) URL.revokeObjectURL(frameUrlRef.current)
          frameUrlRef.current = url
          setFrameUrl(url)
        }
      }

      ws.onclose = () => {
        // 旧连接迟到关闭不能清空新连接所有权，否则后续卸载会漏关新连接。
        if (wsRef.current !== ws) return
        setConnected(false)
        wsRef.current = null
        // 守卫:切标的时新 connect 已刷新 activeInstrumentRef, 旧 onclose 闭包捕获的 instId
        // 与之不等 → 已被新 connect 取代; 卸载后 mountedRef=false。两种情况都跳过重连,
        // 否则旧闭包 connect() 会重连到旧 url 且与新连接并发两条。
        if (!mountedRef.current || activeInstrumentRef.current !== instId) {
          return
        }
        const delay = Math.min(1000 * Math.pow(1.5, reconnectAttemptsRef.current), 30000)
        reconnectAttemptsRef.current++
        reconnectTimerRef.current = setTimeout(() => {
          reconnectTimerRef.current = null
          // eslint-disable-next-line react-hooks/immutability -- 重连递归：onclose → setTimeout → connect()，自指 useCallback；ref 解环代价高且测试无覆盖
          connect()
        }, delay)
      }

      ws.onerror = () => {
        if (wsRef.current !== ws) return
        setError('连接失败')
        setConnected(false)
      }
    } catch {
      setError('WebSocket 不可用')
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps -- 仅需 instrument_id 触发重连；quote 其余字段变化（价格 tick）不得重建连接（K2-017）
  }, [quote?.instrument_id, clearReconnect])

  // 卸载守卫:仅在组件真正卸载时置 false (空依赖, 切标的时不触发)
  useEffect(() => {
    mountedRef.current = true
    return () => { mountedRef.current = false }
  }, [])

  useEffect(() => {
    connect()
    return () => {
      clearReconnect()
      if (wsRef.current) {
        try { wsRef.current.close() } catch { devNoop('Level2ImagePanel:close2') }
        wsRef.current = null
      }
    }
  }, [connect, clearReconnect])

  useEffect(() => {
    return () => {
      if (frameUrlRef.current) {
        URL.revokeObjectURL(frameUrlRef.current)
        frameUrlRef.current = null
      }
    }
  }, [])

  if (!quote) {
    return (
      <div className="flex h-full flex-col items-center justify-center text-xs text-muted-foreground">
        选择标的以查看 Level2 深度图
      </div>
    )
  }

  return (
    <div className="flex h-full flex-col">
      <div className="flex items-center gap-1.5 border-b border-border px-2 py-1 text-[10px] text-muted-foreground">
        <span>L2 深度图</span>
        <span
          aria-hidden="true"
          className={cn(
            'ml-auto h-1.5 w-1.5 rounded-full',
            connected ? 'bg-up' : error ? 'bg-down' : 'bg-muted-foreground/50',
          )}
        />
        <span className="text-[9px]">
          {connected ? '实时' : error ? '断开' : '连接中…'}
        </span>
      </div>

      <div className="flex-1 overflow-hidden">
        {frameUrl ? (
          <img
            src={frameUrl}
            alt="Level2 深度图"
            className="h-full w-full object-contain"
          />
        ) : (
          <div className="flex h-full items-center justify-center text-xs text-muted-foreground">
            {connected ? '等待帧…' : error ?? '等待连接…'}
          </div>
        )}
      </div>

      <div className="border-t border-border px-2 py-0.5 text-center text-[9px] text-muted-foreground">
        服务端渲染 · 像素不可逆
      </div>
    </div>
  )
}
