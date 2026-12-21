import { Activity, CheckCircle2, Clock3, Database, ShieldAlert, Users } from 'lucide-react'
import { cn } from '@/lib/utils'
import { isBcResearchStale } from './poolActions'
import type { PoolMember, PoolNode } from './poolTypes'

type PoolOverviewStripProps = {
  node: PoolNode | null
  members: PoolMember[]
  total?: number
  history?: boolean
  connected?: boolean
  /** 成分/统计是否属于另一个池（跨池过渡或加载失败残留）——true 时成分派生统计降级为占位符 */
  stale?: boolean
}

function countTradable(members: PoolMember[]): number {
  return members.filter((member) => member.tradability?.state === 'ok' || member.tradability?.state === 'watch').length
}

function countReview(members: PoolMember[]): number {
  return members.filter((member) => member.needs_review === true || member.final?.needs_review === true).length
}

/** RD-07：修改时间兜底的生成时间只作近似展示，降级标注，不冒充产物生成时间。 */
function generatedAtApproximate(node: PoolNode | null): boolean {
  return node?.generated_at_source === 'mtime_fallback' || node?.generated_at_source === 'db_mtime_approx'
}

function formatGeneratedAt(value: string | null | undefined): string {
  if (!value) return '—'
  const match = value.match(/T(\d{2}:\d{2})(?::\d{2})?/)
  return match?.[1] ?? value.replace('T', ' ')
}

const ST_QUALITY_FIELDS = [
  ['shadow', '影子模式'],
  ['daily_observation', '日线观察'],
  ['stage_uncertain', '阶段不确定'],
  ['stage_score_is_lower_bound', '分数下界'],
] as const

/** 路线 A：ms.scan 只渲染其真实存在的字段；ST 专有字段显式「不适用」。 */
const MS_QUALITY_FIELDS = [
  ['shadow', '影子模式'],
  ['snapshot_phase', '快照时段'],
  ['quality_status', '读面质量'],
  ['upstream_gaps', '上游缺口'],
] as const

const ST_ONLY_FIELDS = [
  ['daily_observation', '日线观察'],
  ['stage_uncertain', '阶段不确定'],
  ['stage_score_is_lower_bound', '分数下界'],
] as const

const ST_SNAPSHOT_PHASES = { preopen: '盘前', daily_observation: '日线观察', midday: '盘中', close: '盘后' } as const

function msQualityValue(node: PoolNode, key: (typeof MS_QUALITY_FIELDS)[number][0]): string {
  if (key === 'shadow') return typeof node.shadow === 'boolean' ? (node.shadow ? '是' : '否') : '未知'
  if (key === 'snapshot_phase') {
    return node.snapshot_phase ? (ST_SNAPSHOT_PHASES[node.snapshot_phase] ?? '未知') : '未知'
  }
  if (key === 'quality_status') {
    if (node.quality_status === 'complete') return '完整'
    if (node.quality_status === 'degraded') return '降级'
    return '未知'
  }
  if (!Array.isArray(node.upstream_gaps)) return '未知'
  return node.upstream_gaps.length ? `${node.upstream_gaps.length} 项` : '无'
}

function stateLabel(node: PoolNode | null): { label: string; tone: string } {
  if (!node) return { label: '等待加载', tone: 'border-border bg-muted/50 text-muted-foreground' }
  if (isBcResearchStale(node)) return { label: '研究批陈旧', tone: 'border-destructive/40 bg-destructive/10 text-destructive' }
  if (node.sla_state === '逾期') return { label: '逾期', tone: 'border-destructive/40 bg-destructive/10 text-destructive' }
  if (node.degraded || node.load_error) return { label: '需核验', tone: 'border-amber-500/40 bg-amber-500/10 text-amber-700 dark:text-amber-400' }
  if (!node.exists) return { label: '本日未产出', tone: 'border-border bg-muted/50 text-muted-foreground' }
  if (node.pool_id === 'ms.scan') {
    // ms 质量状态只由真降级决定；upstream_gaps 只作可见提示，不冒充「退化」。
    const gaps = Array.isArray(node.upstream_gaps) ? node.upstream_gaps.length : 0
    if (node.quality_status === 'degraded') {
      return { label: '降级', tone: 'border-amber-500/40 bg-amber-500/10 text-amber-700 dark:text-amber-400' }
    }
    if (node.quality_status !== 'complete') {
      return { label: '质量未知', tone: 'border-amber-500/40 bg-amber-500/10 text-amber-700 dark:text-amber-400' }
    }
    return gaps
      ? { label: `读面完整 · 上游缺口 ${gaps} 项`, tone: 'border-amber-500/40 bg-amber-500/10 text-amber-700 dark:text-amber-400' }
      : { label: '读面完整', tone: 'border-emerald-500/40 bg-emerald-500/10 text-emerald-700 dark:text-emerald-400' }
  }
  if (node.pool_id === 'st.scan') {
    if (ST_QUALITY_FIELDS.some(([key]) => typeof node[key] !== 'boolean')) {
      return { label: '质量未知', tone: 'border-amber-500/40 bg-amber-500/10 text-amber-700 dark:text-amber-400' }
    }
    if (ST_QUALITY_FIELDS.some(([key]) => node[key] === true)) {
      return { label: '观察结果', tone: 'border-amber-500/40 bg-amber-500/10 text-amber-700 dark:text-amber-400' }
    }
    if (node.snapshot_phase === 'preopen') {
      return { label: '盘前观察', tone: 'border-amber-500/40 bg-amber-500/10 text-amber-700 dark:text-amber-400' }
    }
    if (node.snapshot_phase === 'daily_observation') {
      return { label: '日线观察', tone: 'border-amber-500/40 bg-amber-500/10 text-amber-700 dark:text-amber-400' }
    }
  }
  if (node.empty) return { label: '合法空池', tone: 'border-border bg-muted/50 text-muted-foreground' }
  return { label: node.sla_state || '已加载', tone: 'border-emerald-500/40 bg-emerald-500/10 text-emerald-700 dark:text-emerald-400' }
}

function StatCard({
  label,
  value,
  note,
  icon: Icon,
  tone = 'text-foreground',
}: {
  label: string
  value: string | number
  note?: string
  icon: typeof Users
  tone?: string
}) {
  return (
    <div className="flex min-w-0 items-center gap-2 rounded-md border bg-background/70 px-3 py-2" data-testid={`pool-stat-${label}`}>
      <Icon className="h-4 w-4 shrink-0 text-muted-foreground" aria-hidden="true" />
      <div className="min-w-0">
        <div className="truncate text-[10px] text-muted-foreground">{label}</div>
        <div className={cn('tabular-nums text-sm font-semibold', tone)}>{value}</div>
        {note ? <div className="truncate text-[10px] text-muted-foreground">{note}</div> : null}
      </div>
    </div>
  )
}

export function PoolOverviewStrip({ node, members, total, history = false, connected = true, stale = false }: PoolOverviewStripProps) {
  const state = stateLabel(node)
  const showReadDates = Boolean(node?.use_biz_date &&
    (node.source_biz_date !== undefined || node.expected_source_biz_date !== undefined))
  // 盘后（close）快照不携带盘前观察专属字段：这些项是「不适用」，不是「未知」。
  // 输入证据仅在盘后件显式带了 daily_market_input 时才展示（此时缺项仍按「未知」）。
  const closeSnapshot = node?.pool_id === 'st.scan' && node.snapshot_phase === 'close'
  const hasInputEvidence = Boolean(node && (node.metadata_captured_at || node.source_observed_at ||
    node.source_cutoff || node.quality_status || node.historical_available_at))
  const loadedCount = members.length
  // C-F1（20261004 24h 审计）：stale = members/total 属于另一个池（目录树直切池的
  // 过渡期或加载失败残留）。此时成分派生统计降级为占位符 —— 节点级字段（label/
  // 状态/count）仍是当前池的，照常展示；绝不能把旧池数字当新池统计正常渲染。
  const totalCount = stale ? undefined : (total ?? node?.count ?? loadedCount)
  const truncated = totalCount !== undefined && totalCount > loadedCount
  const admitted = stale && node?.pool_id === 'st.core'
    ? undefined
    : node?.admitted_n ?? (stale ? undefined : members.filter((member) => member.admitted === true).length)
  const tradable = stale ? undefined : countTradable(members)
  const review = stale ? undefined : countReview(members)
  const dash = '—'

  return (
    <section className="shrink-0 border-b bg-muted/20 px-4 py-3" aria-label="当前股票池摘要" data-testid="pool-overview">
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div className="min-w-0">
          <div className="flex flex-wrap items-center gap-2">
            <h3 className="truncate text-base font-semibold">{node?.label ?? '选择一个股票池'}</h3>
            <span className={cn('inline-flex items-center gap-1 rounded-full border px-2 py-0.5 text-[10px] font-medium', state.tone)}>
              <Activity className="h-3 w-3" aria-hidden="true" />
              {state.label}
            </span>
            {node?.pool_id === 'st.scan' ? ST_QUALITY_FIELDS.map(([key, label]) => (
              <span key={key} className="rounded-full border px-2 py-0.5 text-[10px] text-muted-foreground" data-testid={`pool-quality-${key}`}>
                {label}：{typeof node[key] === 'boolean' ? (node[key] ? '是' : '否') : '未知'}
              </span>
            )) : null}
            {node?.pool_id === 'ms.scan' ? (
              <>
                {MS_QUALITY_FIELDS.map(([key, label]) => (
                  <span key={key} className="rounded-full border px-2 py-0.5 text-[10px] text-muted-foreground" data-testid={`pool-quality-${key}`}>
                    {label}：{msQualityValue(node, key)}
                  </span>
                ))}
                {ST_ONLY_FIELDS.map(([key, label]) => (
                  <span key={key} className="rounded-full border border-dashed px-2 py-0.5 text-[10px] text-muted-foreground/70" data-testid={`pool-quality-${key}`}>
                    {label}：不适用
                  </span>
                ))}
              </>
            ) : null}
            {history ? <span className="rounded-full border border-amber-500/40 bg-amber-500/10 px-2 py-0.5 text-[10px] text-amber-700 dark:text-amber-400">历史日只读</span> : null}
            {!connected && !history ? <span className="rounded-full border border-destructive/40 bg-destructive/10 px-2 py-0.5 text-[10px] text-destructive">行情离线</span> : null}
            {stale ? <span className="rounded-full border border-amber-500/40 bg-amber-500/10 px-2 py-0.5 text-[10px] text-amber-700 dark:text-amber-400" data-testid="pool-overview-stale">成分待载入</span> : null}
          </div>
          <div className="mt-1 flex flex-wrap items-center gap-x-3 gap-y-0.5 text-[10px] text-muted-foreground">
            <span className="font-mono">{node?.pool_id ?? '—'}</span>
            <span><Clock3 className="mr-1 inline h-3 w-3" aria-hidden="true" />产出 {generatedAtApproximate(node) ? <span title="来源为文件或库修改时间兜底，不是产物生成时间；SLA 不据此判定" data-testid="pool-generated-at-approx">≈{formatGeneratedAt(node?.generated_at)}（修改时间）</span> : formatGeneratedAt(node?.generated_at)}</span>
            <span><Database className="mr-1 inline h-3 w-3" aria-hidden="true" />版本 {node?.version_label ?? (node?.content_hash ? node.content_hash.slice(0, 8) : '—')}</span>
            {node?.sla_deadline ? <span>SLA {node.sla_deadline}</span> : null}
          </div>
          {showReadDates ? (
            <div className="mt-1 flex flex-wrap items-center gap-x-3 gap-y-0.5 text-[10px] text-muted-foreground" data-testid="pool-read-dates">
              <span>使用日 {node?.use_biz_date}</span>
              <span>来源日 {node?.source_biz_date ?? '未知'}</span>
            </div>
          ) : null}
          {isBcResearchStale(node) ? (
            <p className="mt-1 break-words text-xs font-medium text-destructive" role="status" data-testid="pool-research-stale">
              研究批 {node?.research_stale_biz_date ?? '当日'} {node?.research_failure_reason ? `失败：${node.research_failure_reason}` : '未产出（未运行或未完成）'}；以下为 {node?.latest_entered_at ?? '更早入池'} 的存量成员
              {node?.review_overdue_n ? `；其中 ${node.review_overdue_n} 条复核已过期` : ''}
              {node?.research_last_ok_biz_date ? `；最近成功研究批 ${node.research_last_ok_biz_date}` : '；尚无成功研究批'}
            </p>
          ) : null}
          {node?.pool_id === 'bc.scan' && node.carried_from ? (
            <p className={cn('mt-1 text-xs', node.sla_state === '逾期' ? 'font-medium text-destructive' : 'text-muted-foreground')} role="status" data-testid="pool-carried-from">
              {node.sla_state === '逾期' ? `逾期：${node.use_biz_date ?? '当日'} 初筛文件超过时限仍未发布，` : ''}当前沿用 {node.carried_from} 的产物
            </p>
          ) : null}
          {node?.pool_id === 'st.scan' ? (
            <div className="mt-1 flex flex-wrap items-center gap-x-3 gap-y-0.5 text-[10px] text-muted-foreground" data-testid="pool-snapshot-dates">
              <span>业务日 {node.biz_date}</span>
              <span>执行日 {node.execution_date ?? '未知'}</span>
              <span>行情截至 {node.market_asof ?? '未知'}</span>
              {closeSnapshot ? null : <span>可投域目标日 {node.target_universe_date ?? '未知'}</span>}
              <span>{showReadDates ? '数据来源日' : '来源日'} {node.source_date ?? '未知'}</span>
              <span>快照时段 {node.snapshot_phase ? ST_SNAPSHOT_PHASES[node.snapshot_phase] : '未知'}</span>
              {closeSnapshot ? null : (
                <>
                  <span>实际时段 {node.actual_phase === 'CONTINUOUS' ? '连续竞价' : (node.actual_phase ?? '未知')}</span>
                  <span>晚生成 {typeof node.late_generated === 'boolean' ? (node.late_generated ? '是' : '否') : '未知'}</span>
                  <span>仅建议 {typeof node.suggest_only === 'boolean' ? (node.suggest_only ? '是' : '否') : '未知'}</span>
                </>
              )}
              {closeSnapshot && !hasInputEvidence ? (
                <span data-testid="pool-snapshot-not-applicable">盘前观察专属项（目标日 / 实际时段 / 晚生成 / 仅建议 / 输入证据）：盘后快照不适用</span>
              ) : (
                <>
                  <span>输入捕获 {node.metadata_captured_at ?? '未知'}</span>
                  <span>源观察 {node.source_observed_at ?? '未知'}</span>
                  <span>输入截止 {node.source_cutoff ?? '未知'}</span>
                  <span>质量证据 {node.quality_status ?? '未知'}</span>
                  <span>PIT {node.historical_available_at ?? '未知'}</span>
                </>
              )}
            </div>
          ) : null}
          {node?.pool_id === 'ms.scan' ? (
            <div className="mt-1 flex flex-wrap items-center gap-x-3 gap-y-0.5 text-[10px] text-muted-foreground" data-testid="pool-ms-snapshot-dates">
              <span>业务日 {node.primary_source_date ?? node.biz_date ?? '未知'}</span>
              <span>快照时段 {node.snapshot_phase ? (ST_SNAPSHOT_PHASES[node.snapshot_phase] ?? '未知') : '未知'}</span>
              <span>影子模式 {typeof node.shadow === 'boolean' ? (node.shadow ? '是' : '否') : '未知'}</span>
              <span>读面质量 {node.quality_status === 'complete' ? '完整' : node.quality_status === 'degraded' ? '降级' : '未知'}</span>
              <span>上游缺口 {Array.isArray(node.upstream_gaps) ? (node.upstream_gaps.length ? node.upstream_gaps.join('；') : '无') : '未知'}</span>
              <span>可选缺维 {Array.isArray(node.optional_missing_dimensions) ? (node.optional_missing_dimensions.length ? node.optional_missing_dimensions.join('、') : '无') : '未知'}</span>
              <span>龙虎榜 {node.lhb_status ?? '未知'}{typeof node.lhb_available === 'boolean' ? `（${node.lhb_available ? '可用' : '不可用'}）` : ''}</span>
              <span>执行阻断 {node.execution_blocked === true ? '是' : node.execution_blocked === false ? '否' : '未知'}</span>
              <span>SLA 不适用</span>
              <span>晚生成 不适用</span>
              <span>日线观察 不适用</span>
              <span>阶段不确定 不适用</span>
              <span>分数下界 不适用</span>
            </div>
          ) : null}
        </div>
        <div className="grid min-w-[min(100%,32rem)] flex-1 grid-cols-2 gap-2 sm:grid-cols-4">
          <StatCard label="成分" value={totalCount === undefined ? dash : (truncated ? `${loadedCount}/${totalCount}` : totalCount)} note={totalCount === undefined ? '等待当前池成分载入' : (truncated ? '已加载 / 总数' : '当前池规模')} icon={Users} />
          <StatCard label="已准入" value={admitted ?? dash} note="池级准入" icon={CheckCircle2} tone="text-emerald-700 dark:text-emerald-400" />
          <StatCard label="可投 / 观察" value={tradable ?? dash} note={stale ? '等待当前池成分载入' : (loadedCount ? '按已加载成分统计' : '暂无成分')} icon={ShieldAlert} tone="text-primary" />
          <StatCard label="待复核" value={review ?? dash} note={stale ? '等待当前池成分载入' : (review ? '需要人工关注' : '当前无待复核')} icon={ShieldAlert} tone={review ? 'text-amber-700 dark:text-amber-400' : 'text-muted-foreground'} />
        </div>
      </div>
      {node?.input_publication?.status === 'BLOCKED' || node?.input_publication?.status === 'UNKNOWN' ? (
        <p className="mt-2 break-words text-xs text-amber-700 dark:text-amber-400" role="status" data-testid="pool-input-publication">
          行情输入发布 · {node.input_publication.business_day}：{node.input_publication.reason}。当前池数据保留供查看。
        </p>
      ) : null}
      {truncated ? (
        <p className="mt-2 text-[10px] text-amber-700 dark:text-amber-400">当前结果已按接口上限截断，统计中的可投/待复核只覆盖已加载成分。</p>
      ) : null}
    </section>
  )
}

