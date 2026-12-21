/**
 * WS 帧录制 / 回放
 *
 * 录制：把 wsManager 收到的帧（quote / order_event / position_update / dashboard / metrics 等）
 *      连同 wallTime 写入 IndexedDB。
 * 回放：按时间间隔把帧重新派发到 useAppStore，UI 不区分实时还是回放。
 */
import { openDB, type IDBPDatabase } from 'idb'

interface FrameRecord {
  id?: number
  ts: number
  type: string
  payload: unknown
}

const DB_NAME = 'hx-replay'
const STORE = 'frames'
const DB_VER = 1

let _db: IDBPDatabase | null = null
let _recording = false

async function getDb(): Promise<IDBPDatabase> {
  if (_db) return _db
  _db = await openDB(DB_NAME, DB_VER, {
    upgrade(db) {
      if (!db.objectStoreNames.contains(STORE)) {
        const s = db.createObjectStore(STORE, { keyPath: 'id', autoIncrement: true })
        s.createIndex('ts', 'ts')
      }
    },
  })
  return _db
}

export function isRecording(): boolean {
  return _recording
}

export async function startRecording(): Promise<void> {
  await getDb()
  _recording = true
}

export function stopRecording(): void {
  _recording = false
}

export async function recordFrame(type: string, payload: unknown): Promise<void> {
  if (!_recording) return
  const db = await getDb()
  await db.add(STORE, { ts: Date.now(), type, payload })
}

export async function clearRecording(): Promise<void> {
  const db = await getDb()
  await db.clear(STORE)
}

export async function getRecordingStats(): Promise<{ count: number; spanMs: number }> {
  const db = await getDb()
  const count = await db.count(STORE)
  if (count === 0) return { count: 0, spanMs: 0 }
  const tx = db.transaction(STORE, 'readonly')
  const idx = tx.store.index('ts')
  const first = await idx.openCursor(undefined, 'next')
  const last = await idx.openCursor(undefined, 'prev')
  const span = first && last ? Math.max(0, (last.value.ts as number) - (first.value.ts as number)) : 0
  await tx.done
  return { count, spanMs: span }
}

export interface PlaybackHandle {
  stop: () => void
  pause: () => void
  resume: () => void
  setSpeed: (s: number) => void
  isDone: () => boolean
}

export async function play(
  dispatch: (type: string, payload: unknown) => void,
  opts: { speed?: number; onProgress?: (done: number, total: number) => void } = {},
): Promise<PlaybackHandle> {
  const db = await getDb()
  const all = await db.getAllFromIndex(STORE, 'ts') as FrameRecord[]
  // 守卫下限：speed=0 会让 (frame.ts - startTs) / speed = Infinity，setTimeout(Infinity) 永久挂起。
  // setSpeed 已有同样守卫，这里给初始值兜底，确保 opts.speed 传 0/负数时回放能正常推进。
  let speed = Math.max(0.1, opts.speed ?? 1)
  let stopped = false
  let paused = false
  let done = 0
  const total = all.length

  if (total === 0) {
    return { stop: () => {}, pause: () => {}, resume: () => {}, setSpeed: () => {}, isDone: () => true }
  }

  const startWall = Date.now()
  const startTs = all[0].ts

  const loop = async () => {
    for (let i = 0; i < all.length; i++) {
      if (stopped) return
      while (paused && !stopped) {
        await new Promise((r) => setTimeout(r, 50))
      }
      const frame = all[i]
      const targetWall = startWall + (frame.ts - startTs) / speed
      const wait = targetWall - Date.now()
      if (wait > 0) await new Promise((r) => setTimeout(r, wait))
      dispatch(frame.type, frame.payload)
      done = i + 1
      opts.onProgress?.(done, total)
    }
  }
  loop().catch(() => {
    if (import.meta.env.DEV) console.warn('[replay] play loop failed')
    import('sonner').then(({ toast }) => {
      toast.warning('回放过程中断，请重新开始')
    }).catch(() => { /* sonner 不可用 */ })
  })

  return {
    stop: () => { stopped = true },
    pause: () => { paused = true },
    resume: () => { paused = false },
    setSpeed: (s) => { speed = Math.max(0.1, Math.min(50, s)) },
    isDone: () => done >= total,
  }
}
