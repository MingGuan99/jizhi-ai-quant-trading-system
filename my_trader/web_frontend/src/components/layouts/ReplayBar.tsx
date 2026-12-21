import { useEffect, useState } from 'react'
import { Pause, Play, Square, Trash2, Circle, Disc, Gauge } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Select } from '@/components/ui/select'
import {
  isRecording, startRecording, stopRecording, clearRecording,
  getRecordingStats, play, type PlaybackHandle,
} from '@/lib/replay'
import { useAppStore } from '@/stores/app'
import { toast } from 'sonner'

/**
 * 录制 / 回放控制条
 *
 * 录制中所有 WS 业务帧写入 IndexedDB；
 * 回放时把帧重新派发到 useAppStore，UI 完全感受不到与实时的差异。
 */
export function ReplayBar() {
  const [recording, setRecording] = useState(isRecording())
  const [stats, setStats] = useState({ count: 0, spanMs: 0 })
  const [playback, setPlayback] = useState<PlaybackHandle | null>(null)
  const [progress, setProgress] = useState({ done: 0, total: 0 })
  const [speed, setSpeed] = useState('1')

  useEffect(() => {
    let alive = true
    const t = setInterval(async () => {
      if (!alive) return
      setStats(await getRecordingStats())
    }, 2000)
    return () => { alive = false; clearInterval(t) }
  }, [])

  async function toggleRecord() {
    if (recording) {
      stopRecording()
      setRecording(false)
      toast.info(`录制已停止（共 ${stats.count} 帧）`)
    } else {
      await startRecording()
      setRecording(true)
      toast.success('开始录制 WS 帧')
    }
  }

  async function startPlay() {
    if (playback) return
    try {
      const store = useAppStore.getState()
      const dispatch = (type: string, payload: unknown) => {
        const data = payload as Record<string, unknown> | undefined
        if (!data && type !== 'strategy_snapshot') return
        switch (type) {
          case 'quote':
            if (data?.instrument_id) store.upsertQuote(data as unknown as Parameters<typeof store.upsertQuote>[0])
            break
          case 'order_event':
            if (data?.order_id) store.prependOrder(data as unknown as Parameters<typeof store.prependOrder>[0])
            break
          case 'position_update':
            if (data?.instrument_id) store.upsertPosition(data as unknown as Parameters<typeof store.upsertPosition>[0])
            break
          case 'strategy_update':
            if (data?.strategy_id) store.upsertStrategy(data as unknown as Parameters<typeof store.upsertStrategy>[0])
            break
          case 'strategy_snapshot':
            if (Array.isArray(payload)) store.setStrategies(payload as Parameters<typeof store.setStrategies>[0])
            break
          case 'dashboard':
            store.setDashboard(data as unknown as Parameters<typeof store.setDashboard>[0])
            break
          case 'metrics':
            store.setSystemMetrics(data as unknown as Parameters<typeof store.setSystemMetrics>[0])
            break
          case 'alert':
            store.pushAlert(data as unknown as Parameters<typeof store.pushAlert>[0])
            break
        }
      }
      const handle = await play(dispatch, {
        speed: Math.max(0.5, parseFloat(speed) || 1),
        onProgress: (done, total) => setProgress({ done, total }),
      })
      setPlayback(handle)
      toast.info('开始回放…')
    } catch (e) {
      toast.error(`回放启动失败: ${e instanceof Error ? e.message : String(e)}`)
    }
  }

  function stopPlay() {
    playback?.stop()
    setPlayback(null)
    setProgress({ done: 0, total: 0 })
  }

  async function clearAll() {
    await clearRecording()
    setStats({ count: 0, spanMs: 0 })
    toast.success('已清空录制数据')
  }

  return (
    <div className="flex items-center gap-2 border-t bg-card px-3 py-1 text-[10px]">
      {recording ? <Disc className="h-3 w-3 animate-pulse text-destructive" /> : <Circle className="h-3 w-3 text-muted-foreground" />}
      <span className="font-mono">{stats.count} 帧 · {(stats.spanMs / 1000).toFixed(0)}s</span>

      <Button size="sm" variant="outline" className="h-6 px-2 text-[10px]" onClick={toggleRecord}>
        {recording ? <><Square className="mr-1 h-3 w-3" />停止录制</> : <><Disc className="mr-1 h-3 w-3" />开始录制</>}
      </Button>
      <Button size="sm" variant="outline" className="h-6 px-2 text-[10px]" onClick={clearAll} disabled={stats.count === 0}>
        <Trash2 className="mr-1 h-3 w-3" />清空
      </Button>

      <div className="ml-auto flex items-center gap-1">
        <Gauge className="h-3 w-3 text-muted-foreground" />
        <Select
          value={speed}
          onChange={(e) => setSpeed(e.target.value)}
          options={[
            { value: '0.5', label: '0.5x' },
            { value: '1', label: '1x' },
            { value: '2', label: '2x' },
            { value: '5', label: '5x' },
            { value: '10', label: '10x' },
          ]}
          className="h-6 w-16 text-[10px]"
        />
        {playback ? (
          <>
            <Button size="sm" variant="outline" className="h-6 px-2 text-[10px]" onClick={() => playback.pause()}>
              <Pause className="mr-1 h-3 w-3" />暂停
            </Button>
            <Button size="sm" variant="outline" className="h-6 px-2 text-[10px]" onClick={() => playback.resume()}>
              <Play className="mr-1 h-3 w-3" />继续
            </Button>
            <Button size="sm" variant="outline" className="h-6 px-2 text-[10px]" onClick={stopPlay}>
              <Square className="mr-1 h-3 w-3" />结束
            </Button>
            {progress.total > 0 && (
              <span className="font-mono text-muted-foreground">{progress.done}/{progress.total}</span>
            )}
          </>
        ) : (
          <Button size="sm" variant="outline" className="h-6 px-2 text-[10px]" disabled={stats.count === 0} onClick={() => void startPlay()}>
            <Play className="mr-1 h-3 w-3" />回放
          </Button>
        )}
      </div>
    </div>
  )
}
