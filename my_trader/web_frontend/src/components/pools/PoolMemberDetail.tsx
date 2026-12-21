import { TradabilityCell } from './TradabilityCell'
import { formatEnteredAt } from './poolTime'
import {
  FILTER_MODE_LABELS,
  FOUR_Q_LABELS,
  REVIEW_LABELS,
  dimSummary,
  dimTone,
  isVetoed,
  needsReview,
  reviewDims,
} from './poolReview'
import type { PoolMember, PoolNode, PoolReasonDetail, ReviewDim, SimAccountRow } from './poolTypes'

const TONE: Record<string, string> = {
  ok: 'text-emerald-700',
  fail: 'text-red-700',
  warn: 'text-amber-700',
  neutral: 'text-muted-foreground',
}

type IdentityTone = 'ok' | 'fail' | 'warn' | 'neutral'

/** 第二签 decision 的上游受控枚举 → 中文；未见过的原值不猜（只显示未知）。 */
const SECOND_SIGN_LABELS: Record<string, string> = {
  approve: '已通过',
  approved: '已通过',
  reject: '已否决',
  rejected: '已否决',
  pending: '待审',
}

const SECOND_SIGN_SOURCE_LABELS: Record<string, string> = {
  human: '人工',
  model: '模型',
}

/** 只认严格布尔；缺失/类型不符一律按未知（null），不折叠成 false。 */
function asStrictBool(value: unknown): boolean | null {
  return typeof value === 'boolean' ? value : null
}

/** 任一 true 即 true；全部明确 false 才 false；其余（缺失/类型不符）未知。 */
function anyBool(...values: Array<boolean | null | undefined>): boolean | null {
  let seenFalse = false
  for (const value of values) {
    if (value === true) return true
    if (value === false) seenFalse = true
  }
  return seenFalse ? false : null
}

function boolText(value: boolean | null, onText: string, offText: string): string {
  if (value === true) return onText
  if (value === false) return offText
  return '未提供'
}

/** S-7：第二签只读投影。缺失显示「未提供」，未签署发布用 node.note 说明，不伪造结论。 */
function secondSignView(raw: unknown, unsigned: boolean): {
  label: string
  tone: IdentityTone
  details: string[]
} {
  const sign = raw !== null && typeof raw === 'object'
    ? (raw as { decision?: unknown; source?: unknown; reason?: unknown })
    : null
  const decision = typeof sign?.decision === 'string' ? sign.decision.trim().toLowerCase() : ''
  const source = typeof sign?.source === 'string' ? sign.source.trim() : ''
  const reason = typeof sign?.reason === 'string' ? sign.reason.trim() : ''
  const details: string[] = []
  if (source) details.push(SECOND_SIGN_SOURCE_LABELS[source] ?? `来源 ${source}`)
  if (reason) details.push(reason)
  if (!decision) {
    if (unsigned) {
      details.push('当日发布未签署，成员仅作研究观察')
      return { label: '未提供（发布未签署）', tone: 'warn', details }
    }
    return { label: '未提供', tone: 'neutral', details }
  }
  const label = SECOND_SIGN_LABELS[decision]
  if (!label) {
    details.unshift(`原始决定 ${decision}`)
    return { label: '未知', tone: 'neutral', details }
  }
  const tone: IdentityTone = decision === 'pending'
    ? 'warn'
    : decision === 'reject' || decision === 'rejected' ? 'fail' : 'ok'
  return { label, tone, details }
}

interface IdentityRow {
  key: string
  text: string
  tone?: string
}

/** S-7：研究/影子身份与执行边界。成员字段优先、节点字段兜底；未知一律「未提供」。 */
function stIdentityRows(
  member: PoolMember,
  node: PoolNode | null,
): { secondSign: ReturnType<typeof secondSignView>; rows: IdentityRow[] } {
  const deployable = asStrictBool(node?.deployable)
  const shadow = asStrictBool(member.shadow) ?? asStrictBool(node?.shadow)
  const suggestOnly = asStrictBool(member.suggest_only) ?? asStrictBool(node?.suggest_only)
  const observeOnly = asStrictBool(member.observe_only)
  const researchOnly = asStrictBool(member.research_only)
  const executionBlocked = anyBool(member.execution_blocked, node?.execution_blocked)
  return {
    secondSign: secondSignView(member.second_signature, node?.note === 'core_publication_unsigned'),
    rows: [
      { key: 'deployable', text: `部署资格：${boolText(deployable, '可部署（池级）', '不可部署（研究只读）')}` },
      { key: 'shadow', text: `影子身份：${boolText(shadow, '影子（st_shadow）', '非影子')}` },
      { key: 'suggest-only', text: `仅建议：${boolText(suggestOnly, '是', '否')}` },
      { key: 'observe-only', text: `观察限定（observe_only）：${boolText(observeOnly, '是', '否')}` },
      { key: 'research-only', text: `研究只读（research_only）：${boolText(researchOnly, '是', '否')}` },
      {
        key: 'execution-blocked',
        text: `执行边界：${boolText(executionBlocked, '不可执行（execution_blocked）', '未阻断')}`,
        tone: executionBlocked === true ? 'text-amber-700' : undefined,
      },
    ],
  }
}

function DimCard({ name, dim }: { name: string; dim: ReviewDim }) {
  const tone = dimTone(dim)
  const lines = [
    ...(dim.notes ? [dim.notes] : []),
    ...(dim.reason ? [dim.reason] : []),
    ...(dim.flags ?? []),
    ...(dim.evidence ?? []),
  ]
  return (
    <details className="rounded border px-2 py-1" data-review-dim={name}>
      <summary className="cursor-pointer text-[11px]">
        <span className="font-medium">{REVIEW_LABELS[name] ?? name}</span>
        <span className={`ml-2 ${TONE[tone]}`}>{dimSummary(dim)}</span>
      </summary>
      {lines.length === 0 ? (
        <p className="mt-1 text-muted-foreground">无证据摘要</p>
      ) : (
        <ul className="mt-1 list-disc space-y-0.5 pl-4 text-muted-foreground">
          {lines.map((line) => (
            <li key={line}>{line}</li>
          ))}
        </ul>
      )}
    </details>
  )
}

export function PoolMemberDetail({
  node,
  member,
  traces,
  lane,
  simAccount,
}: {
  node: PoolNode | null
  member: PoolMember | null
  traces: Array<{ pool_id: string; family: string }>
  lane?: string
  simAccount?: SimAccountRow | null
}) {
  if (!member) {
    return <p className="p-3 text-xs text-muted-foreground">单击表格行查看详情</p>
  }
  const inHigh = traces.some((t) => t.pool_id === 'chain.high')
  const dims = reviewDims(member)
  const fourQ = member.four_q
  const debate = member.debate
  const filterMode = member.filter_mode ?? member.final?.filter ?? null
  const notes = member.final?.notes ?? null
  const entered = formatEnteredAt(member.entered_ts || member.entered_at, node?.generated_at)
  const reasonDetail = (member.reason_detail ?? []).filter(
    (item): item is PoolReasonDetail =>
      typeof item?.label === 'string'
      && item.label.trim() !== ''
      && typeof item.value === 'string'
      && item.value.trim() !== '',
  )
  const extraFourQ = fourQ
    ? Object.entries(fourQ).filter(([key]) => !(key in FOUR_Q_LABELS))
    : []
  // S-7：只在短线程（st.scan/watch/core）展示第二签/影子/研究身份，不扩散到其它泳道。
  const isStPool = node?.lane === 'st' || lane === 'st'
  const identity = isStPool ? stIdentityRows(member, node) : null
  return (
    <div className="space-y-3 p-3 text-xs">
      <section>
        <div className="text-[10px] text-muted-foreground">身份</div>
        <div className="font-mono text-sm">{member.code}</div>
        <div>{member.instrument_id ?? '交易所未解析'}</div>
        {node ? (
          <div className="mt-1 text-muted-foreground">
            {node.lane} / {node.family} / {node.pool_id}
            {node.version_label ? ` · ${node.version_label}` : ''}
            {node.content_hash ? ` · ${node.content_hash}` : ''}
            {node.retain_days ? ` · 归档保留 ${node.retain_days} 日` : ''}
          </div>
        ) : null}
        {entered.text !== '--' ? (
          <div className="text-muted-foreground" title={entered.title}>
            入池 {entered.approximate ? '≈ ' : ''}{entered.text}（北京时间）
          </div>
        ) : (
          <div className="text-muted-foreground">入池时间未记录</div>
        )}
        {member.exited_at ? (
          <div className="text-muted-foreground">出池 {member.exited_at}</div>
        ) : null}
        {member.freshness != null && member.freshness !== '' ? (
          <div className="text-muted-foreground">时效 {String(member.freshness)}</div>
        ) : null}
      </section>
      <section data-testid="pool-member-reason">
        <div className="text-[10px] text-muted-foreground">入池理由</div>
        <p className="mt-0.5 whitespace-pre-wrap text-foreground">
          {member.reason_summary
            || (reasonDetail.length > 0 ? '详见下方依据' : '规则筛选，无文本理由')}
        </p>
        {reasonDetail.length > 0 ? (
          <dl className="mt-1 space-y-0.5">
            {reasonDetail.map((item, index) => (
              <div key={`${item.label}-${index}`} className="flex gap-1">
                <dt className="shrink-0 text-muted-foreground">{item.label}</dt>
                <dd className="min-w-0 break-words">{item.value}</dd>
              </div>
            ))}
          </dl>
        ) : null}
      </section>
      {(member.holders_n ?? 0) > 0 ? (
        <section>
          <div className="text-[10px] text-muted-foreground">跨户持有</div>
          <p>另有 {member.holders_n} 户持有 · {(member.holders ?? []).join('、')}</p>
        </section>
      ) : null}

      <section>
        <div className="text-[10px] text-muted-foreground">终审</div>
        <div className="mt-0.5 flex flex-wrap gap-1">
          <span>分级 {member.grade ?? member.final?.grade ?? '—'}</span>
          <span>准入 {member.admitted == null ? '—' : member.admitted ? '是' : '否'}</span>
          {member.position_cap || member.final?.position_cap ? (
            <span>仓位 {member.position_cap ?? member.final?.position_cap}</span>
          ) : null}
          {needsReview(member) ? <span className="text-amber-700">待复核</span> : null}
          {isVetoed(member) ? <span className="text-red-700">否决</span> : null}
        </div>
        {filterMode ? (
          <div className="mt-0.5 text-muted-foreground">
            过滤 {FILTER_MODE_LABELS[filterMode] ?? filterMode}
          </div>
        ) : null}
        {notes ? <p className="mt-1 text-muted-foreground">{notes}</p> : null}
        {member.veto_reason ? <p className="text-red-700">{member.veto_reason}</p> : null}
        {member.source_url ? (
          <a className="mt-1 block truncate text-primary underline" href={member.source_url} target="_blank" rel="noreferrer">
            来源外链
          </a>
        ) : null}
      </section>

      {identity ? (
        <section data-testid="pool-member-research-identity">
          <div className="text-[10px] text-muted-foreground">研究身份与执行边界</div>
          <div className="mt-0.5 flex flex-wrap gap-x-3 gap-y-0.5">
            <span data-testid="identity-second-sign" className={TONE[identity.secondSign.tone]}>
              第二签：{identity.secondSign.label}
            </span>
            {identity.secondSign.details.length > 0 ? (
              <span data-testid="identity-second-sign-detail" className="text-muted-foreground">
                {identity.secondSign.details.join(' · ')}
              </span>
            ) : null}
            {identity.rows.map((row) => (
              <span
                key={row.key}
                data-testid={`identity-${row.key}`}
                className={row.tone ?? 'text-muted-foreground'}
              >
                {row.text}
              </span>
            ))}
          </div>
          <p className="mt-1 text-[10px] text-muted-foreground">
            第二签/影子等仅为研究治理状态，不代表可执行或可部署；本面板只读展示，不改动交易入口。
          </p>
        </section>
      ) : null}

      {fourQ && Object.keys(fourQ).length > 0 ? (
        <section>
          <div className="text-[10px] text-muted-foreground">四问</div>
          <ul className="mt-0.5 space-y-0.5 text-muted-foreground">
            {(Object.keys(FOUR_Q_LABELS) as Array<keyof typeof FOUR_Q_LABELS>).map((key) => (
              fourQ[key] == null ? null : (
                <li key={key}>{FOUR_Q_LABELS[key]} {fourQ[key]}</li>
              )
            ))}
            {extraFourQ.map(([key, value]) => (
              <li key={key}>{key}：{String(value)}</li>
            ))}
          </ul>
        </section>
      ) : null}

      {dims.length > 0 ? (
        <section className="space-y-1">
          <div className="text-[10px] text-muted-foreground">评审</div>
          {dims.map(([name, dim]) => (
            <DimCard key={name} name={name} dim={dim} />
          ))}
        </section>
      ) : null}

      {debate && (debate.bull || debate.bear || debate.verdict) ? (
        <section>
          <div className="text-[10px] text-muted-foreground">多空辩论</div>
          {debate.verdict ? <div className="mt-0.5 font-medium">{debate.verdict}</div> : null}
          {debate.bull ? <p className="mt-1 text-muted-foreground">多方 {debate.bull}</p> : null}
          {debate.bear ? <p className="text-muted-foreground">空方 {debate.bear}</p> : null}
        </section>
      ) : null}

      <section>
        <div className="text-[10px] text-muted-foreground">可投性</div>
        <TradabilityCell value={member.tradability} />
        <ul className="mt-1 list-disc pl-4 text-muted-foreground">
          {(member.tradability?.reasons ?? []).map((r) => <li key={r}>{r}</li>)}
        </ul>
      </section>
      <section>
        <div className="text-[10px] text-muted-foreground">跨池轨迹</div>
        {traces.length === 0 ? (
          <p className="text-muted-foreground">本日未出现在其它池</p>
        ) : (
          <ul className="space-y-0.5">
            {traces.map((t) => (
              <li key={t.pool_id}>{t.family} · {t.pool_id}</li>
            ))}
          </ul>
        )}
        {node?.family === 'paper' ? (
          <p className="mt-1">实盘高级池：{inHigh ? '在' : '不在'}</p>
        ) : null}
      </section>
      {lane === 'sim' ? (
        <section>
          <div className="text-[10px] text-muted-foreground">执行绑定</div>
          <p>账户 {simAccount?.name ?? node?.label ?? '—'}</p>
          <p>买入窗 {simAccount?.buy_window ?? (node?.family === 'mc' ? '09:31–09:35' : '—')}</p>
          <p className="text-muted-foreground">注册宇宙 ≠ 可买名单</p>
        </section>
      ) : null}
    </div>
  )
}
