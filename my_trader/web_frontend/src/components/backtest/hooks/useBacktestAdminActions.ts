/**
 * N-P2-1: 自 BacktestPage 抽出的管理员动作（标的池预热 / 基准播种）。
 * 统一经 useBacktestApi，禁止直调 BacktestDataService。
 */
import { useCallback, useState } from 'react'
import { toast } from 'sonner'
import { useBacktestApi } from './useBacktestApi'

export type AdminBusy = 'warmup' | 'seed' | null

export interface UseBacktestAdminActionsReturn {
  adminBusy: AdminBusy
  handleWarmupUniverses: () => Promise<void>
  handleSeedBenchmark: () => Promise<void>
}

export function useBacktestAdminActions(): UseBacktestAdminActionsReturn {
  const { warmupUniverses, seedBenchmark } = useBacktestApi()
  const [adminBusy, setAdminBusy] = useState<AdminBusy>(null)

  const handleWarmupUniverses = useCallback(async () => {
    if (adminBusy) return
    setAdminBusy('warmup')
    try {
      const { ok, status, data } = await warmupUniverses()
      if (ok && data) {
        if (data.warmed_up) {
          toast.success(data.cached ? '标的池已预热 (缓存命中)' : '标的池预热完成')
        } else if (data.not_connected) {
          toast.warning(`标的池预热暂不可用 (xtquant 未连接, 可稍后重试): ${data.reason ?? '请先启动 MiniQMT 并连接'}`)
        } else if (data.disabled) {
          toast.warning(`标的池预热不可用: ${data.reason ?? 'xtquant 不可用'}`)
        } else {
          toast.error(`标的池预热失败: ${data.error ?? '未知错误'}`)
        }
      } else if (status === 403) {
        toast.error('权限不足，需要管理员角色')
      } else if (status === 0) {
        // I1-030: status=0 是 DataService 吞掉网络异常的产物 —— 显示网络错误而非「失败 (0)」
        toast.error('标的池预热失败：网络错误（无法连接 Web Monitor）')
      } else {
        toast.error(`标的池预热失败 (${status})`)
      }
    } catch (e: unknown) {
      toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      setAdminBusy(null)
    }
  }, [adminBusy, warmupUniverses])

  const handleSeedBenchmark = useCallback(async () => {
    if (adminBusy) return
    setAdminBusy('seed')
    try {
      const { ok, status, data } = await seedBenchmark()
      if (ok && data) {
        toast.success(`基准数据已生成 (${data.count ?? data.seeded?.length ?? 0} 个指数)`)
      } else if (status === 403) {
        toast.error('权限不足，需要管理员角色')
      } else if (status === 0) {
        // I1-203 (2026-08-17 盲核): seed 路径补 I1-030 同款 status=0 分流 ——
        // 网络异常不再显示「播种基准数据失败 (0)」
        toast.error('播种基准数据失败：网络错误（无法连接 Web Monitor）')
      } else {
        toast.error(`播种基准数据失败 (${status})`)
      }
    } catch (e: unknown) {
      toast.error(`网络错误: ${e instanceof Error ? e.message : String(e)}`)
    } finally {
      setAdminBusy(null)
    }
  }, [adminBusy, seedBenchmark])

  return { adminBusy, handleWarmupUniverses, handleSeedBenchmark }
}
