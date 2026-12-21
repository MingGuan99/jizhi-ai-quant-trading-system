/**
 * DSH 中级池评审心跳的日期口径与「最近一期」判定
 * （《前端UI与DSH集成接缝_SPEC_20260828.md》裁-C；`DshReviewBadge` 唯一消费者）。
 *
 * 心跳写盘方 = `dsh/intel_tasks/run_midpool_review.ps1`：
 *   `date` = `Get-Date -Format 'yyyyMMdd'`（如 `20261008`），经
 *   `/api/pools/dsh_review_status` 原样透传。旧角标按 ISO `YYYY-MM-DD` 的
 *   `slice(5)` 展示，生产口径下把 `20261008` 渲染成 `008`（2026-11-12 实证）。
 *   故此处统一把两种历史口径归一为 `YYYYMMDD`；非法值显式返回空串，不猜日期。
 *
 * 「最近一期」：17:30 工作日任务（`configs/scheduled_tasks.toml`
 * `mynautilustrader_dsh_midpool_review`）。工作日 17:30 后应已产出当日，此前与周末
 * 回退到最近工作日。心跳非最近一期时不按当日失败/完成呈现 —— 防把一个月前的失败
 * 心跳误报成当日失败（2026-10-08 心跳在 2026-11-12 页面显示为红色失败即此形态），
 * 角标改为中性「评审未更新 · MM-DD」并保留最近一次心跳明细，只改呈现口径、不隐藏事实。
 *
 * 节假日：以后端交易日历为准，这里只跳过周末。假日后首个工作日会把「上一工作日」
 * 判成假日 ⇒ 角标偏保守显示「无评审记录」，不会误报当日失败。
 */

import { cstDateKey } from '@/lib/format'
import { todayYmdCst } from './poolActions'

const DAY_MS = 24 * 60 * 60 * 1000

/** 17:30 工作日评审任务的截止时刻（HHmm，CST）。 */
const REVIEW_SLOT_HHMM = 1730

const _CN_WALL = new Intl.DateTimeFormat('en-US', {
  timeZone: 'Asia/Shanghai',
  weekday: 'short',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
})

function cnWall(now: Date): { weekday: string; hhmm: number } {
  const parts = _CN_WALL.formatToParts(now)
  const weekday = parts.find((p) => p.type === 'weekday')?.value ?? ''
  const hour = Number(parts.find((p) => p.type === 'hour')?.value ?? '0')
  const minute = Number(parts.find((p) => p.type === 'minute')?.value ?? '0')
  return { weekday, hhmm: hour * 100 + minute }
}

function isWeekend(weekday: string): boolean {
  return weekday === 'Sat' || weekday === 'Sun'
}

/** `YYYYMMDD` → `YYYY-MM-DD`（展示用；空串原样返回）。 */
export function formatReviewYmd(ymd: string): string {
  if (ymd.length !== 8) return ymd
  return `${ymd.slice(0, 4)}-${ymd.slice(4, 6)}-${ymd.slice(6, 8)}`
}

/**
 * 心跳 `date` 归一化为 `YYYYMMDD`；兼容生产紧凑口径与历史 ISO 口径，非法返回空串。
 *
 * 生产口径唯一权威是 ps1 的 `yyyyMMdd`（后端契约测试同源，见
 * `tests/web_monitor/test_dsh_console_router.py`）；ISO 兼容只为本机旧心跳文件兜底。
 */
export function normalizeReviewYmd(raw: string | undefined | null): string {
  if (!raw) return ''
  const compact = raw.replaceAll('-', '').slice(0, 8)
  if (!/^\d{8}$/.test(compact)) return ''
  const y = Number(compact.slice(0, 4))
  const m = Number(compact.slice(4, 6))
  const d = Number(compact.slice(6, 8))
  const probe = new Date(Date.UTC(y, m - 1, d))
  if (probe.getUTCFullYear() !== y || probe.getUTCMonth() !== m - 1 || probe.getUTCDate() !== d) {
    return ''
  }
  return compact
}

/**
 * 最近应已产出评审的交易日（`YYYYMMDD`，Asia/Shanghai）。
 *
 * 工作日 17:30 后 = 当日；此前 / 周末 = 最近一个工作日。用 CST 墙钟而非本机日界
 * （与池内其它交易日判定同一时区纪律）。
 */
export function latestReviewYmdCst(now = new Date()): string {
  const { weekday, hhmm } = cnWall(now)
  if (!isWeekend(weekday) && hhmm >= REVIEW_SLOT_HHMM) return todayYmdCst(now)
  let cursor = new Date(now.getTime() - DAY_MS)
  for (let i = 0; i < 10; i += 1) {
    if (!isWeekend(cnWall(cursor).weekday)) return cstDateKey(cursor.getTime()).replaceAll('-', '')
    cursor = new Date(cursor.getTime() - DAY_MS)
  }
  return cstDateKey(cursor.getTime()).replaceAll('-', '')
}
