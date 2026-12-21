import { useEffect, useState } from 'react'
import { RefreshCw } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { Badge } from '@/components/ui/badge'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { fetchWithAuth } from '@/lib/auth'
import { openSymbolWindow } from '@/lib/tauri'
import type { AppView } from '@/components/Sidebar.routes'
import {
  briefDay,
  briefTime,
  formatFact,
  httpsSource,
  percentageGroup,
  validBrief,
  type Condition,
  type PreopenBrief,
} from './preopenBrief'

const names: Record<string, string> = {
  auction_premium: '涨停样本竞价溢价',
  auction_sample: '涨停竞价样本',
  mainline_open: '主线开盘确认',
  rotation_open: '轮动开盘确认',
  open_turnover: '开盘成交额',
  style_spread: '成长相对表现（创业板指减上证综指）',
  emotion_height: '情绪高度',
  emotion_promotion: '情绪晋级',
  emotion_negative: '情绪负反馈',
  theme_leader: '题材领涨',
  theme_capacity: '题材容量',
  index_style: '指数与风格',
  event_reference: '事件参照',
  risk_reference: '风险参照',
  ready: '解读版',
  facts_only: '事实版',
  pending: '待出刊',
  unavailable: '资料不可用',
  non_trading_day: '休市',
  calendar_unknown: '交易日历待核',
  available: '资料完整',
  partial: '部分覆盖',
  missing: '资料缺失',
  confirmed_empty: '已确认无条目',
  missing_source: '来源缺失',
  incomplete_coverage: '覆盖不完整',
  stale_source: '来源过期',
  invalid_time: '资料时点不合格',
  model_unavailable: '暂无模型解读',
  finish_reason_invalid: '模型响应未正常结束',
  validation_failed: '模型解读校验未通过',
  model_identity_error: '模型身份不符',
  empty_response: '模型响应为空',
  wall_clock_timeout: '模型响应超时',
  index_auction_unavailable: '指数竞价资料不可用',
  auction_snapshot_missing: '竞价快照缺失',
  auction_snapshot_unreadable: '竞价快照无法读取',
  security_not_covered: '标的未被竞价快照覆盖',
  core_coverage_insufficient: '关键代表覆盖不足',
  duplicate_security: '标的记录重复',
  source_date_mismatch: '来源日期不符',
  not_final_auction_time: '非最终竞价时点',
  invalid_capture_time: '采集时间不合格',
  auction_not_final: '竞价尚未封盘',
  invalid_security_status: '证券状态不合格',
  no_auction_trade: '无有效竞价成交',
  rejected: '资料不合格',
  divergence: '分歧',
  not_applicable: '不适用',
  insufficient_data: '有效样本不足，暂不显示概率',
  calibration_missing: '暂无校准产物，暂不显示概率',
  not_validated: '尚未通过校准',
  stale: '校准产物过期',
  calibrated: '已校准',
  deadline_missed: '已过出刊时间，暂无终稿',
  sources_missing: '来源不足',
  storage_error: '报告读取异常',
  mainline: '当前主线',
  secondary: '当前次线',
  rotation: '轮动候选',
  fading: '退潮观察',
  new_catalyst: '新发催化',
  unverified: '待核',
  continuation: '主线延续',
  weak: '分歧偏弱',
  up: '走强',
  flat: '震荡',
  down: '走弱',
  occurs: '达标',
  opening_structure: '当日开盘结构',
  theme_continuation: '主线延续',
  theme_promotion: '候选主线晋级',
  market_direction: '大盘未来三日方向',
  summary: '核心结论',
  driver: '驱动因素',
  scenario: '情景研判',
  watchpoint: '观察要点',
  risk: '关键风险',
}
const label = (key: string | null) => (key ? (names[key] ?? key) : '')
function condition(c: Condition) {
  return `${label(c.metric_key)} ${{ gt: '大于', lt: '小于', gte: '不低于', lte: '不高于', eq: '等于' }[c.operator] ?? c.operator} ${formatFact({ value: c.threshold, unit: c.unit })}`
}
interface Props {
  onNavigate?: (view: AppView, params?: Record<string, string>) => void
}
export function PreopenBriefView({ onNavigate }: Props = {}) {
  const [date, setDate] = useState(briefDay)
  const [revision, setRevision] = useState(0)
  const [result, setResult] = useState<{
    key: string
    report?: PreopenBrief
    error?: boolean
    readAt?: number
  } | null>(null)
  const [selected, setSelected] = useState<string | null>(null)
  const key = `${date}:${revision}`
  const current = result?.key === key ? result : null
  const report = current?.report
  useEffect(() => {
    let cancelled = false
    void (async () => {
      try {
        const response = await fetchWithAuth<unknown>(
          `/api/intel/preopen-brief?date=${encodeURIComponent(date)}`,
          { method: 'GET' },
        )
        if (!cancelled)
          setResult(
            response.ok && validBrief(response.data)
              ? { key, report: response.data, readAt: Date.now() }
              : { key, error: true },
          )
      } catch {
        if (!cancelled) setResult({ key, error: true })
      }
    })()
    return () => {
      cancelled = true
    }
  }, [date, key])
  const evidence = report?.evidence.find((e) => e.evidence_id === selected)
  function refs(ids: string[]) {
    if (!ids.length) return null
    const visibleCount = 2
    const evidenceLink = (id: string, index: number) => (
      <Button
        key={id}
        variant="ghost"
        size="sm"
        aria-label={`证据 ${id}`}
        onClick={() => {
          setSelected(id)
          window.setTimeout(
            () => document.getElementById('brief-evidence')?.focus(),
            0,
          )
        }}
      >
        证据 {index + 1}
      </Button>
    )
    return (
      <div className="flex flex-wrap items-baseline gap-1">
        {ids.slice(0, visibleCount).map(evidenceLink)}
        {ids.length > visibleCount && (
          <details>
            <summary className="cursor-pointer rounded px-2 text-xs text-muted-foreground focus-visible:ring-2 focus-visible:ring-ring">
              另 {ids.length - visibleCount} 条证据
            </summary>
            <div className="flex flex-wrap gap-1">
              {ids
                .slice(visibleCount)
                .map((id, index) => evidenceLink(id, visibleCount + index))}
            </div>
          </details>
        )}
      </div>
    )
  }
  function section(
    title: string,
    k: keyof PreopenBrief['sections'],
    children: React.ReactNode,
  ) {
    const s = report!.sections[k]
    const catalystOnly =
      k === 'themes' && s.items.length > 0 && !rankedThemesAvailable
    return (
      <Card>
        <CardHeader className="p-4 pb-2">
          <CardTitle aria-level={2} className="text-base">
            {title}
          </CardTitle>
          <p className="text-xs text-muted-foreground">
            {catalystOnly ? '仅有隔夜催化，缺少合格行情截面' : label(s.status)}
            {!catalystOnly && s.reason_code ? ` · ${label(s.reason_code)}` : ''}
          </p>
        </CardHeader>
        <CardContent className="space-y-3 p-4 pt-0">
          {children}
          {s.items.length === 0 && (
            <p className="text-sm text-muted-foreground">
              {s.status === 'confirmed_empty'
                ? '本栏目已核验，无符合条件的条目。'
                : '本栏目暂无合格资料。'}
            </p>
          )}
        </CardContent>
      </Card>
    )
  }
  function narratives(kind: string) {
    return report!.sections.narrative.items
      .filter((i) => i.kind === kind)
      .map((item, i) => (
        <div key={i} className="space-y-1 text-sm leading-relaxed">
          <p className="whitespace-pre-wrap break-words">{item.text}</p>
          {refs(item.evidence_ids)}
          {item.theme_refs?.map((id) => (
            <Button
              key={id}
              variant="link"
              className="text-foreground"
              onClick={() => onNavigate?.('themes', { ri_theme: id })}
            >
              题材 {id}
            </Button>
          ))}
        </div>
      ))
  }
  const themes = report?.sections.themes.items ?? []
  const shownByRole = new Map<string, number>()
  const shownThemes = themes.filter((theme) => {
    const shown = shownByRole.get(theme.role) ?? 0
    shownByRole.set(theme.role, shown + 1)
    return shown < 3
  })
  const shownThemeIds = new Set(shownThemes.map((theme) => theme.theme_id))
  const additionalThemes = themes.filter(
    (theme) => !shownThemeIds.has(theme.theme_id),
  )
  const rankedThemesAvailable = themes.some((theme) => theme.rank !== null)
  function themeRow(theme: (typeof themes)[number]) {
    return (
      <div key={theme.theme_id} className="border-b pb-2 text-sm">
        <Button
          variant="link"
          className="text-foreground"
          onClick={() =>
            onNavigate?.('themes', {
              ri_theme: theme.theme_id,
              ri_date: report?.reference_date ?? date,
            })
          }
        >
          {theme.label}
        </Button>
        <Badge variant="outline">{label(theme.role)}</Badge>
        <p>
          强度排名 {theme.rank ?? '待核'} · 可比交易日 {theme.comparable_days}
        </p>
        {refs(theme.evidence_ids)}
      </div>
    )
  }
  const forecasts = report?.sections.forecasts.items ?? []
  const groups = ['opening_structure', 'market_direction'].map((target) => ({
    target,
    items: forecasts.filter((f) => f.target === target),
  }))
  const numeric = new Map(
    groups.flatMap((g) => {
      const p = g.items.length === 3 ? percentageGroup(g.items) : null
      return g.items.map((f, i) => [f.forecast_id, p?.[i]] as const)
    }),
  )
  return (
    <section
      className="flex h-full min-h-0 w-full flex-col overflow-hidden"
      aria-label="盘前简报阅读页"
    >
      <header className="flex shrink-0 flex-wrap items-center gap-3 border-b bg-card px-6 py-3">
        <h1 className="text-lg font-semibold">盘前简报</h1>
        <label className="ml-auto flex items-center gap-2 text-sm">
          交易日
          <Input
            aria-label="交易日"
            type="date"
            value={date}
            max={briefDay()}
            className="w-auto"
            onChange={(e) => {
              if (e.target.value) {
                setDate(e.target.value)
                setSelected(null)
              }
            }}
          />
        </label>
        <Button variant="outline" onClick={() => setRevision((r) => r + 1)}>
          <RefreshCw aria-hidden="true" className="mr-2 h-4 w-4" />
          重新读取
        </Button>
      </header>
      <div className="min-h-0 flex-1 overflow-y-auto p-6" aria-busy={!current}>
        {!current && <p role="status">正在读取简报…</p>}
        {current?.error && (
          <p role="alert">请求失败，无法读取简报。请重新读取。</p>
        )}
        {report && (
          <div className="mx-auto max-w-6xl space-y-4">
            <div className="flex flex-wrap items-center gap-3">
              <Badge variant="outline">{label(report.status)}</Badge>
              <span className="text-sm">
                交易日 {report.trading_date} · 行情日{' '}
                {report.reference_date ?? '未提供'}
              </span>
              <p className="text-xs text-muted-foreground">
                数据截止 {briefTime(report.cutoff_at)} · 出刊{' '}
                {briefTime(report.generated_at)}（北京时间）
              </p>
              <p className="text-xs text-muted-foreground">
                报告 {report.report_id ?? '未出刊'} ·{' '}
                {report.model ?? '无模型解读'}
              </p>
            </div>
            {report.reason_code && (
              <p role="status">{label(report.reason_code)}</p>
            )}
            {!['ready', 'facts_only'].includes(report.status) && (
              <p role="status">
                {report.status === 'pending'
                  ? '当日终稿尚未发布，请稍后重新读取。'
                  : report.status === 'non_trading_day'
                    ? '该日休市，无盘前简报。'
                    : report.status === 'calendar_unknown'
                      ? '暂无法确认该日是否交易日。'
                      : '未取得该日有效终稿。'}
              </p>
            )}
            {['ready', 'facts_only'].includes(report.status) && (
              <>
                {section(
                  '核心结论',
                  'narrative',
                  <>
                    {narratives('summary')}
                    {narratives('driver')}
                  </>,
                )}
                {section(
                  '当前主次线与轮动',
                  'themes',
                  <>
                    {!shownByRole.has('mainline') && (
                      <p className="text-sm text-muted-foreground">
                        未确认主线
                      </p>
                    )}
                    {shownThemes.map(themeRow)}
                    {additionalThemes.length > 0 && (
                      <details>
                        <summary className="cursor-pointer rounded text-sm text-muted-foreground focus-visible:ring-2 focus-visible:ring-ring">
                          其余 {additionalThemes.length} 个题材
                        </summary>
                        <div className="space-y-2 pt-2">
                          {additionalThemes.map(themeRow)}
                        </div>
                      </details>
                    )}
                  </>,
                )}
                {report.auction_review &&
                  (() => {
                    const a = report.auction_review
                    const number = (
                      value: number | null | undefined,
                      unit: string,
                    ) =>
                      value == null ? '未取得' : formatFact({ value, unit })
                    return (
                      <Card>
                        <CardHeader className="p-4 pb-2">
                          <CardTitle aria-level={2} className="text-base">
                            09:25 集合竞价复核
                          </CardTitle>
                          <p className="text-sm">
                            {a.status === 'pending'
                              ? '待复核'
                              : a.status === 'insufficient_data'
                                ? '待核'
                                : a.result
                                  ? {
                                      continuation: '延续',
                                      divergence: '分歧',
                                      fading: '退潮',
                                    }[a.result]
                                  : '待核'}
                          </p>
                          <p className="text-xs text-muted-foreground">
                            交易日 {a.trading_date} · 目标{' '}
                            {briefTime(a.target_at)} · 复核{' '}
                            {briefTime(a.evaluated_at)}（北京时间）
                          </p>
                          <p className="text-xs text-muted-foreground">
                            仅复核股票竞价结构，指数作为辅助；竞价判断与日内标签口径不同。请在
                            09:25 后重新读取。
                          </p>
                        </CardHeader>
                        <CardContent className="space-y-3 p-4 pt-0 text-sm">
                          <h3 className="font-medium">冻结代表</h3>
                          {a.tracks.length === 0 && <p>未取得冻结代表。</p>}
                          {a.tracks.map((t) => (
                            <div key={t.security_id} className="border-b pb-2">
                              <p>
                                {t.security_id} ·{' '}
                                {t.roles.map(label).join('、')}{' '}
                                {t.theme_ids.length > 0 &&
                                  `· 题材 ${t.theme_ids.join('、')}`}
                              </p>
                              <p>
                                {t.status === 'pending'
                                  ? '待采集'
                                  : label(t.status)}
                                {t.reason_code
                                  ? ` · ${label(t.reason_code)}`
                                  : ''}{' '}
                                · 竞价 {number(t.price, '元')} · 昨收{' '}
                                {number(t.pre_close, '元')} · 价差{' '}
                                {number(
                                  t.price == null || t.pre_close == null
                                    ? null
                                    : t.price - t.pre_close,
                                  '元',
                                )}{' '}
                                · 涨跌 {number(t.change_ratio, 'ratio')}
                              </p>
                              <p className="text-xs text-muted-foreground">
                                行情 {briefTime(t.source_at)} · 采集{' '}
                                {briefTime(t.captured_at)}
                              </p>
                            </div>
                          ))}
                          {a.reason_codes.length > 0 && (
                            <p>
                              缺证原因：{a.reason_codes.map(label).join('、')}
                            </p>
                          )}
                          <h3 className="font-medium">观察动作</h3>
                          {a.actions.length ? (
                            a.actions.map((action) => (
                              <p key={action}>{action}</p>
                            ))
                          ) : (
                            <p>未提供观察动作。</p>
                          )}
                          {(
                            ['mainline', 'emotion', 'stock', 'index'] as const
                          ).map((group) =>
                            a.metrics[`${group}_expected`] != null ? (
                              <p key={group}>
                                {
                                  {
                                    mainline: '主线',
                                    emotion: '情绪',
                                    stock: '股票',
                                    index: '指数',
                                  }[group]
                                }
                                覆盖{' '}
                                {number(a.metrics[`${group}_available`], '')} /{' '}
                                {number(a.metrics[`${group}_expected`], '')} ·
                                覆盖率{' '}
                                {number(
                                  a.metrics[`${group}_coverage`],
                                  'ratio',
                                )}
                              </p>
                            ) : null,
                          )}
                          <details>
                            <summary className="cursor-pointer rounded text-sm text-muted-foreground focus-visible:ring-2 focus-visible:ring-ring">
                              查看判定条件
                            </summary>
                            {a.rules.length === 0 && <p>未提供判定条件。</p>}
                            {a.rules.map((rule) => (
                              <p key={rule.result}>
                                {label(rule.result)}：{rule.condition} ·{' '}
                                {rule.matched === null
                                  ? '待核'
                                  : rule.matched
                                    ? '符合'
                                    : '未符合'}{' '}
                                · {rule.action}
                              </p>
                            ))}
                          </details>
                        </CardContent>
                      </Card>
                    )
                  })()}
                {section(
                  '开盘观察',
                  'opening_watch',
                  <>
                    {narratives('watchpoint')}
                    {report.sections.opening_watch.items.map((w) => (
                      <div
                        id={`watch-${w.watch_id}`}
                        key={w.watch_id}
                        className="space-y-1 border-b pb-2 text-sm"
                      >
                        <h3 className="font-medium">{label(w.metric_key)}</h3>
                        <p>
                          {briefTime(w.window.start)} 至{' '}
                          {briefTime(w.window.end)}
                        </p>
                        <p>确认：{condition(w.confirm_if)}</p>
                        <p>证伪：{condition(w.falsify_if)}</p>
                        <p className="text-muted-foreground">
                          {(current?.readAt ?? 0) <
                          new Date(w.window.end).getTime()
                            ? '未到观察时点'
                            : '时点已到但资料不足（未验证）'}{' '}
                          · 冻结条件的实时结果请查详情。
                        </p>
                        <Button
                          variant="link"
                          className="text-foreground"
                          onClick={() => onNavigate?.('pools')}
                        >
                          查看竞价股票池
                        </Button>
                        <Button
                          variant="link"
                          className="text-foreground"
                          onClick={() => onNavigate?.('positions')}
                        >
                          查看盘中温度计
                        </Button>
                        {refs(w.evidence_ids)}
                      </div>
                    ))}
                  </>,
                )}
                <Card>
                  <CardHeader className="p-4">
                    <CardTitle aria-level={2} className="text-base">
                      关键风险
                    </CardTitle>
                  </CardHeader>
                  <CardContent className="space-y-2 p-4 pt-0">
                    {narratives('risk')}
                    {!report.sections.narrative.items.some(
                      (n) => n.kind === 'risk',
                    ) && (
                      <p className="text-sm text-muted-foreground">
                        暂无经核验的风险解读，不能据此认为没有风险。
                      </p>
                    )}
                  </CardContent>
                </Card>
                {section(
                  '未来情景与候选主线',
                  'forecasts',
                  <>
                    {narratives('scenario')}
                    {forecasts.map((f) => {
                      const p = f.probability
                      const directional = new Set([
                        ...f.supports,
                        ...f.counters,
                      ])
                      const background = f.evidence_ids.filter(
                        (id) => !directional.has(id),
                      )
                      const value = [
                        'opening_structure',
                        'market_direction',
                      ].includes(f.target)
                        ? numeric.get(f.forecast_id)
                        : p.status === 'calibrated' &&
                            p.value !== null &&
                            p.value >= 0 &&
                            p.value <= 1
                          ? Math.round(p.value * 100)
                          : undefined
                      return (
                        <div
                          key={f.forecast_id}
                          className="space-y-1 border-b pb-3 text-sm"
                        >
                          <h3 className="font-medium">
                            {label(f.target)} · {label(f.outcome_key)}{' '}
                            {value !== undefined ? `${value}%` : '—'}
                          </h3>
                          <p>
                            {f.from_date} 至 {f.until_date} · 有效起报日{' '}
                            {p.sample_days}
                          </p>
                          <p>判定条件：{f.decision_rule?.trim() || '未提供'}</p>
                          {value === undefined && (
                            <p className="text-muted-foreground">
                              {p.status === 'calibrated'
                                ? '概率组不完整，暂不显示数值'
                                : label(p.reason_code ?? p.status)}
                            </p>
                          )}
                          {f.theme_id && (
                            <Button
                              variant="link"
                              className="text-foreground"
                              onClick={() =>
                                onNavigate?.('themes', {
                                  ri_theme: f.theme_id!,
                                })
                              }
                            >
                              查看题材 {f.theme_id}
                            </Button>
                          )}
                          <div>
                            支持证据{' '}
                            {f.supports.length ? (
                              refs(f.supports)
                            ) : (
                              <span>未取得支持证据</span>
                            )}
                          </div>
                          <div>
                            反证{' '}
                            {f.counters.length ? (
                              refs(f.counters)
                            ) : (
                              <span>未取得反证</span>
                            )}
                          </div>
                          {background.length > 0 && (
                            <div>一般参考 {refs(background)}</div>
                          )}
                        </div>
                      )
                    })}
                  </>,
                )}
                {section(
                  '分类风向标',
                  'market_indicators',
                  <>
                    {report.sections.market_indicators.items.map((i) => (
                      <div
                        key={i.reference_id}
                        className="border-b pb-2 text-sm"
                      >
                        <h3 className="font-medium">
                          {i.security_id ?? i.reference_id}
                        </h3>
                        <p>
                          {i.roles.map(label).join('、')} · {i.selection_reason}
                        </p>
                        {i.security_id && (
                          <Button
                            variant="link"
                            className="text-foreground"
                            onClick={() =>
                              void openSymbolWindow(i.security_id!)
                            }
                          >
                            查看证券 {i.security_id}
                          </Button>
                        )}
                        {i.theme_ids.map((t) => (
                          <Button
                            key={t}
                            variant="link"
                            className="text-foreground"
                            onClick={() =>
                              onNavigate?.('themes', { ri_theme: t })
                            }
                          >
                            题材 {t}
                          </Button>
                        ))}
                        {refs(i.evidence_ids)}
                      </div>
                    ))}
                  </>,
                )}
                {section(
                  '前日市场复盘',
                  'market',
                  <>
                    {report.sections.market.items.map((m) => (
                      <div
                        key={JSON.stringify([
                          m.metric_key,
                          m.fact_refs,
                          m.evidence_ids,
                        ])}
                        className="text-sm"
                      >
                        {report.evidence
                          .flatMap((e) => e.facts)
                          .filter((f) => m.fact_refs.includes(f.fact_id))
                          .map((f) => (
                            <p key={f.fact_id}>
                              {f.label}：<strong>{formatFact(f)}</strong>{' '}
                              <span className="text-muted-foreground">
                                {f.basis}
                              </span>
                            </p>
                          ))}
                        {refs(m.evidence_ids)}
                      </div>
                    ))}
                  </>,
                )}
                {section(
                  '重要公告和政策',
                  'events',
                  <>
                    {report.sections.events.items.map((e) => (
                      <div key={e.event_id} className="text-sm">
                        <h3 className="font-medium">{e.title}</h3>
                        <p className="text-xs text-muted-foreground">
                          {e.doc_type} · {briefTime(e.published_at)} ·{' '}
                          {e.source_id}
                        </p>
                        {refs(e.evidence_ids)}
                      </div>
                    ))}
                  </>,
                )}
              </>
            )}
            <Card>
              <CardHeader className="p-4">
                <CardTitle aria-level={2} className="text-base">
                  来源覆盖与证据
                </CardTitle>
              </CardHeader>
              <CardContent className="space-y-3 p-4 pt-0">
                {report.sources.map((s) => (
                  <div key={s.source_id} className="text-sm">
                    <strong>{s.label}</strong> · {label(s.status)} · 业务日{' '}
                    {s.business_date ?? '未知'}
                    <p className="text-xs text-muted-foreground">
                      覆盖 {briefTime(s.coverage_start)} 至{' '}
                      {briefTime(s.coverage_end)} · 读取{' '}
                      {briefTime(s.observed_at)} {label(s.reason_code)}
                    </p>
                  </div>
                ))}
                <div className="flex flex-wrap gap-1">
                  {refs(report.evidence.map((e) => e.evidence_id))}
                </div>
                <div
                  id="brief-evidence"
                  tabIndex={-1}
                  className="rounded border p-3 focus-visible:ring-2 focus-visible:ring-ring"
                >
                  {evidence ? (
                    <>
                      <h3 className="text-sm font-medium">
                        {evidence.record_id}
                      </h3>
                      <p className="text-xs text-muted-foreground">
                        {evidence.source_id} · 业务日{' '}
                        {evidence.business_date ?? '未知'} · 资料时间{' '}
                        {briefTime(evidence.observed_at)} · 可用时间{' '}
                        {briefTime(evidence.available_at)}
                      </p>
                      {evidence.facts.map((f) => (
                        <p key={f.fact_id} className="text-sm">
                          {f.label}：{formatFact(f)} · {f.basis}
                        </p>
                      ))}
                      {httpsSource(evidence.url) && (
                        <a
                          className="text-sm text-foreground underline"
                          href={httpsSource(evidence.url)}
                          target="_blank"
                          rel="noopener noreferrer"
                        >
                          查看原文
                        </a>
                      )}
                    </>
                  ) : (
                    <p className="text-sm text-muted-foreground">
                      选择条目证据，查看同版来源与事实。
                    </p>
                  )}
                </div>
              </CardContent>
            </Card>
          </div>
        )}
      </div>
    </section>
  )
}
