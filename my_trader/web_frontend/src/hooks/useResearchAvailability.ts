import { useEffect, useState } from 'react'
import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'

/**
 * 研究面可用性（R11-A-5，2026-09-23）。
 *
 * 因子研究页的重计算链依赖 qlib；2026-11-10 用户裁决默认发行不含该库。
 * 本 hook 根据依赖可用性控制入口。后端
 * `GET /api/factors/availability` 恒 200 自述可用性，前端据此撤下导航入口
 * —— 不再把「依赖不可用」当成「页面坏了」摆给客户。
 *
 * R11 ⚖A-5①（同日裁决）：因子研究**不是付费功能** ⇒ 本面不得出现
 * 「付费 / 开通 / 升级可解锁 / 试用」类暗示，可用性**只**由依赖可得性决定
 * （反向断言见 `scripts/check_research_no_paywall.py`）。
 *
 * 取舍：
 * - **未回读前按可见**（首屏不闪；判定回来若不可用再撤下）；
 * - **探测本身失败按可见**（网络抖动 / 401 不该把入口藏掉 —— 宁可多点一次，
 *   不可让可用形态的客户找不到页面）。
 */
export interface ResearchAvailability {
  available: boolean
  reason: string
}

const ENDPOINT = '/api/factors/availability'

/** 未回读 / 探测失败时的默认值（共享常量：同值不再触发重渲染）。 */
export const RESEARCH_AVAILABLE: ResearchAvailability = { available: true, reason: '' }

let cache: ResearchAvailability | null = null
let inflight: Promise<ResearchAvailability> | null = null

/** 测试用：清模块级缓存，避免用例间互相污染。 */
export function resetResearchAvailabilityCache(): void {
  cache = null
  inflight = null
}

function degradedOf(body: unknown): ResearchAvailability | null {
  if (!body || typeof body !== 'object') return null
  const record = body as Record<string, unknown>
  if (record.available !== false) return null
  return { available: false, reason: typeof record.reason === 'string' ? record.reason : '' }
}

async function load(): Promise<ResearchAvailability> {
  if (cache) return cache
  if (!inflight) {
    inflight = (async (): Promise<ResearchAvailability> => {
      try {
        const res = await fetch(apiUrl(ENDPOINT), {
          credentials: 'include',
          headers: await authHeaders(),
        })
        if (await handleAuthError(res)) return RESEARCH_AVAILABLE
        if (!res.ok) return RESEARCH_AVAILABLE
        return degradedOf(await res.json()) ?? RESEARCH_AVAILABLE
      } catch {
        return RESEARCH_AVAILABLE
      }
    })()
    void inflight.then((value) => {
      cache = value
      inflight = null
    })
  }
  return inflight
}

/** 回读研究面可用性；未回读 / 探测失败时按可见（见文件头取舍）。 */
export function useResearchAvailability(): ResearchAvailability {
  const [state, setState] = useState<ResearchAvailability>(() => cache ?? RESEARCH_AVAILABLE)
  useEffect(() => {
    let alive = true
    void load().then((value) => {
      if (!alive) return
      // 同值不 setState —— 避免在「探测失败/本就可见」时产生无意义重渲染
      setState((prev) =>
        prev.available === value.available && prev.reason === value.reason ? prev : value,
      )
    })
    return () => {
      alive = false
    }
  }, [])
  return state
}

/** 入口是否挂出：未判定按可见，判定为不可用才撤下。 */
export function researchEntryVisible(availability: ResearchAvailability | null): boolean {
  return availability === null ? true : availability.available
}
