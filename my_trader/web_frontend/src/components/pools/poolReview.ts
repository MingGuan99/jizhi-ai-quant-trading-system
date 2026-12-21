import type { PoolMember, ReviewDim } from './poolTypes'

export const REVIEW_LABELS: Record<string, string> = {
  purity: '受益纯度',
  landmine: '排雷',
  technical: '技术面',
  sentiment: '情绪',
  risk: '风控',
  horizon: '持有期',
  theme: '题材质量',
}

export const FOUR_Q_LABELS = {
  novelty: '新颖度',
  fermentation: '发酵度',
  breadth: '受益广度',
  risk: '兑现风险',
} as const

export const FILTER_MODE_LABELS: Record<string, string> = {
  auction_fast7: '竞价七角色快审',
  llm: 'LLM',
  llm_quick: 'LLM 快审',
  llm_cache: 'LLM 缓存',
  rule: '规则',
  rule_fallback: '规则降级',
  ebb_mid: '退潮快审',
}

export function isVetoed(member: Pick<PoolMember, 'veto' | 'final'>): boolean {
  const veto = member.veto ?? member.final?.veto
  if (typeof veto === 'string') return veto.trim().length > 0
  return Boolean(veto)
}

export function needsReview(member: Pick<PoolMember, 'needs_review' | 'final'>): boolean {
  return Boolean(member.needs_review ?? member.final?.needs_review)
}

export function dimTone(dim: ReviewDim | undefined): 'ok' | 'fail' | 'warn' | 'neutral' {
  if (!dim) return 'neutral'
  if (dim.failed) return 'warn'
  if (dim.pass === false) return 'fail'
  if (dim.pass === true) return 'ok'
  if (typeof dim.score === 'number') return dim.score >= 0.4 ? 'ok' : 'fail'
  return 'neutral'
}

export function dimSummary(dim: ReviewDim | undefined): string {
  if (!dim) return '无结论'
  const bits: string[] = []
  if (dim.failed) bits.push('角色失败')
  else if (dim.pass === true) bits.push('通过')
  else if (dim.pass === false) bits.push('未过')
  if (typeof dim.score === 'number' && Number.isFinite(dim.score)) {
    bits.push(`分 ${dim.score}`)
  }
  if (dim.stage) bits.push(dim.stage)
  if (dim.sector_rank != null) bits.push(`板块第 ${dim.sector_rank}`)
  return bits.join(' · ') || '有记录'
}

export function reviewDims(member: PoolMember): Array<[string, ReviewDim]> {
  return Object.entries(member.reviews ?? {}).filter(([, dim]) => dim && typeof dim === 'object')
}
