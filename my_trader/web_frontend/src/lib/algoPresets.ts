/**
 * 算法订单命名模板 (preset) 前端 helper.
 *
 * 与后端 `python/algo_presets.py` 一一对应; preset 列表通过
 * `GET /api/algo/presets` 拿到, 选定后通过 `POST /api/algo/orders`
 * 带 `preset_id` 字段触发. AlgoOrdersView 独立页已下沉为 AI 工具 +
 * OrderEntry 二级选项, preset 是后两条路径的语义化别名.
 */

import { authHeaders, apiUrl, fetchWithAuth, handleAuthError } from '@/lib/auth'

export type AlgoType = 'TWAP' | 'VWAP' | 'ICEBERG' | 'POV'

export interface AlgoPreset {
  id: string
  label: string
  description: string
  algo_type: AlgoType
  slices: number
  duration_sec: number
  display_qty: number
}

export interface AlgoPresetsResponse {
  presets: AlgoPreset[]
}

/**
 * 拉取后端内置算法模板列表.
 *
 * 调用方负责缓存 / mount-unmount guard; 这里只做一次 fetch.
 */
export async function fetchAlgoPresets(): Promise<AlgoPreset[]> {
  const { data } = await fetchWithAuth<AlgoPresetsResponse>('/api/algo/presets')
  return data?.presets ?? []
}

export interface SubmitAlgoOrderArgs {
  symbol: string
  side: 'BUY' | 'SELL'
  total_qty: number
  preset_id: string
  price_limit?: number | null
  notes?: string
  /** 覆盖模板默认 duration_sec (秒). 用户在 UI 上手调时使用. */
  duration_sec?: number | null
}

export interface SubmitAlgoOrderResult {
  ok: true
  id: string
}

export interface SubmitAlgoOrderError {
  ok: false
  detail: string
  status: number
}

/**
 * 通过 OrderEntry 二级选项启动算法切片单. 走 /api/algo/orders + preset_id.
 *
 * Returns
 * -------
 * - `ok: true` 时 `id` 为算法单 id (TWAP-xxxxxxxxxx).
 * - `ok: false` 时 `detail` 为人话错误.
 * - 401 已被 handleAuthError 处理; 调用方收到 `ok: false` 不需要额外踢登.
 */
export async function submitAlgoOrderByPreset(
  args: SubmitAlgoOrderArgs,
): Promise<SubmitAlgoOrderResult | SubmitAlgoOrderError> {
  const body: Record<string, unknown> = {
    preset_id: args.preset_id,
    symbol: args.symbol.trim().toUpperCase(),
    side: args.side,
    total_qty: args.total_qty,
  }
  if (args.price_limit != null && Number.isFinite(args.price_limit) && args.price_limit > 0) {
    body.price_limit = args.price_limit
  }
  if (args.notes) body.notes = args.notes
  if (args.duration_sec != null && args.duration_sec > 0) {
    body.duration_sec = args.duration_sec
  }
  try {
    const res = await fetch(apiUrl('/api/algo/orders'), {
      method: 'POST',
      headers: await authHeaders(true),
      // 与 fetchWithAuth/initialData 一致：Tauri 桌面端 cross-site 也走 cookie，
      // 浏览器版 HttpOnly cookie 也需显式 include 才会随请求发出。
      credentials: 'include',
      body: JSON.stringify(body),
    })
    if (await handleAuthError(res)) {
      return { ok: false, detail: 'session expired', status: res.status }
    }
    if (!res.ok) {
      const j = await res.json().catch(() => ({}))
      return {
        ok: false,
        detail: typeof j.detail === 'string' ? j.detail : `HTTP ${res.status}`,
        status: res.status,
      }
    }
    const j = await res.json()
    return { ok: true, id: String(j.id ?? '') }
  } catch (err) {
    // 网络中断 / JSON 解析失败 / authHeaders 抛出等：统一降级为 ok:false，
    // 调用方按 detail 提示用户，不再让异常冒泡到 OrderEntry 提交处理逻辑。
    return {
      ok: false,
      detail: err instanceof Error ? err.message : 'network error',
      status: 0,
    }
  }
}
