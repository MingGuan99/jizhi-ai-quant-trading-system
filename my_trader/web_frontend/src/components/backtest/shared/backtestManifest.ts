import type { BacktestEvidence } from '@/types/backtest'

/** 只展示原件，缺封套不从指标或旧 engine 推断执行路径。 */
export function manifestLabel(value: BacktestEvidence): string {
  const m = value.job_manifest
  if (!m || m.schema_version !== 1) return '未提供有效执行证据 · 不可确认引擎/统计资格'
  const pit = m.pit_status === 'verified' ? '历史可得性已证' : m.pit_status === 'invalid' ? '历史可得性无效' : '历史可得性未证'
  const usage = m.usage === 'historical_pit' && m.pit_status !== 'verified' ? '历史因果用途不可用' : m.usage === 'historical_pit' ? '历史因果用途已证' : '快照研究可查看'
  const risk = value.research_only === true || value.diagnostic_only === true || value.risk_engine_bypass === true || value.promotion_allowed === false ? '仅研究/诊断，不可晋级' : '晋级资格不由展示页判定'
  return `${m.engine} · ${m.semantic_mode ?? '模式不可确认'} · 输入证据 ${m.evidence_status} · ${pit} · ${usage} · ${risk}`
}

/** 私有导出保留原封套与九项顶层风险，不复制到封套内。 */
export function exportExecutionEvidence(v: BacktestEvidence) {
  return {
    job_manifest: v.job_manifest ?? null,
    execution_evidence_message: manifestLabel(v),
    engine_kind: v.engine_kind ?? null,
    valuation_kind: v.valuation_kind ?? null,
    nt_engine_run: v.nt_engine_run ?? null,
    risk_engine_bypass: v.risk_engine_bypass ?? null,
    research_only: v.research_only ?? null,
    diagnostic_only: v.diagnostic_only ?? null,
    tradable_nav_available: v.tradable_nav_available ?? null,
    promotion_allowed: v.promotion_allowed ?? null,
    promotion_requires: v.promotion_requires ?? null,
  }
}
export type ComparisonDifferences = Record<string, unknown>
/** 资格来自后端，普通并排不据此丢弃任何结果。 */
export function comparisonLabel(d: ComparisonDifferences | undefined): string {
  return d === undefined ? '统计比较资格未提供' : JSON.stringify(d)
}

/** 区分封套读取拒绝与普通404/网络失败，不在请求期补造原件。 */
export class BacktestManifestReadError extends Error {
  constructor() {
    super('执行证据缺失或无效，需完成历史数据转换；不可用于统计比较')
    this.name = 'BacktestManifestReadError'
  }
}
export function requireManifestResponse(status: number, data: unknown): void {
  if (status !== 409 || data === null || typeof data !== 'object') return
  const payload = data as Record<string, unknown>
  const detail = payload.detail
  const detailRaw = payload.detail_raw
  const detailCode = detail !== null && typeof detail === 'object' && 'code' in detail
    ? detail.code
    : typeof detail === 'string' && detail === 'backtest_manifest_invalid_or_migration_required'
      ? detail
      : undefined
  const code = detailCode ?? (typeof detailRaw === 'string' ? detailRaw : undefined)
  if (code === 'backtest_manifest_invalid_or_migration_required') {
    throw new BacktestManifestReadError()
  }
}
