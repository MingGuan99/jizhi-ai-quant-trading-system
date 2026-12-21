/** backtestApi 传输层共享类型：快照指纹与 fetchWithAuth 统一返回形状。
 *
 * N-P2-2 行数护栏（shared/backtestApi.ts ≤650 行）：以上两类类型与 API 函数族无耦合，
 * 拆到独立小模块，避免响应接口继续增字段时再次顶破行数护栏。
 */
import type { fetchWithAuth } from '@/lib/auth'

/** 回测链路公开的三类快照指纹；旧 data_snapshot_hash 不属于新类型。 */
export interface SnapshotFingerprints {
  query_snapshot_hash?: string | null
  content_snapshot_hash?: string | null
  manifest_hash?: string | null
}

/** fetchWithAuth 统一返回形状 */
export type ApiResult<T> = Awaited<ReturnType<typeof fetchWithAuth<T>>>
