/**
 * I1-060 (2026-08-17) 拆分自 backtestApi.ts（god-component 行数棘轮 650 上限）：
 * 实盘部署域传输层 —— 门控状态 / 阈值解析 / 部署提交。
 */
import { fetchWithAuth } from '@/lib/auth'
import type { ApiResult } from './backtestApi'


export interface LiveDeployStatus {
  allow_live_trading: boolean
  dry_run: boolean
}

export function getLiveDeployStatus(): Promise<ApiResult<LiveDeployStatus>> {
  return fetchWithAuth<LiveDeployStatus>('/api/strategy/deploy/status', {})
}

/**
 * I1-060 (2026-08-17): 部署安全阈值（后端 GET /api/strategy/deploy/thresholds）。
 * 后端 _resolve_deploy_thresholds 支持默认 → env(MT_DEPLOY_*) → 每策略 DB 四层覆盖，
 * 前端硬编码阈值会与后端实判脱节（管理员调阈值后前端仍显示「全部通过」）。
 */
export interface DeployThresholds {
  min_win_rate: number
  min_sharpe: number
  max_drawdown: number
}

export interface DeployThresholdsResponse {
  by_strategy: Record<string, Partial<DeployThresholds>>
  defaults: DeployThresholds
  env_overrides: Record<string, string | null>
}

export function getDeployThresholds(): Promise<ApiResult<DeployThresholdsResponse>> {
  return fetchWithAuth<DeployThresholdsResponse>('/api/strategy/deploy/thresholds', {})
}

/** 镜像后端 _resolve_deploy_thresholds 优先级: defaults → env → 每策略 */
export function resolveDeployThresholds(
  res: DeployThresholdsResponse | null | undefined,
  strategyId: string | undefined,
  fallback: DeployThresholds,
): DeployThresholds {
  // I1-201: 形状守卫 —— 非阈值载荷（错误体/畸形响应）与缺失的 defaults
  // 直接回退；以 fallback 为基底保证三项键恒存在（旧实现 {...res.defaults}
  // 在 defaults 缺失时产出全 undefined，NaN 判定误报安全检查未通过）
  if (!res || typeof res.defaults !== 'object' || res.defaults === null) return fallback
  const t: DeployThresholds = { ...fallback, ...res.defaults }
  for (const k of ['min_win_rate', 'min_sharpe', 'max_drawdown'] as const) {
    const envRaw = res.env_overrides?.[k]
    if (typeof envRaw === 'string' && envRaw !== '') {
      const v = Number(envRaw)
      if (Number.isFinite(v)) t[k] = v
    }
  }
  const byStrategy = strategyId ? res.by_strategy?.[strategyId] : undefined
  if (byStrategy) {
    for (const k of ['min_win_rate', 'min_sharpe', 'max_drawdown'] as const) {
      const v = byStrategy[k]
      if (typeof v === 'number' && Number.isFinite(v)) t[k] = v
    }
  }
  return t
}

export interface DeploySafetyCheck {
  passed: boolean
  warnings: string[]
  /** P2-39: 指标不可用时后端 details 返回 null（旧类型 number 与实际 JSON 漂移）。 */
  details: Record<string, number | null>
}

export interface DeployToLiveResponse {
  deployment_id: string
  status: string
  config_path: string
  safety_checks: DeploySafetyCheck
  hot_reload: { notified: boolean; error?: string }
}

export interface DeployToLiveRequest {
  strategy_id: string
  parameters: Record<string, unknown>
  source_job_id: string
  symbol: string
  risk_limits: Record<string, unknown>
  /** 安全阈值未过时的服务端二次确认 (F-A02, 2026-08-16): 后端强制校验, 缺省 400 */
  confirm_override?: boolean
}

export function deployToLive(body: DeployToLiveRequest): Promise<ApiResult<DeployToLiveResponse>> {
  return fetchWithAuth<DeployToLiveResponse>('/api/strategy/deploy', {
    method: 'POST',
    body: JSON.stringify(body),
  })
}
