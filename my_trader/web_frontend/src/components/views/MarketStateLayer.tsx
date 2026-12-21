import { useEffect, useState } from 'react'
import { Button } from '@/components/ui/button'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { fields, getStockMomentum, isQualifiedStockCode } from '@/lib/marketStateApi'
import type { MarketSnapshot, SnapshotFields } from '@/lib/marketStateApi'
import { LAYER_TABS, RANK_COLUMNS, layerStatus, snapshotNumber, snapshotText, snapshotTimestamp } from './MarketStatePanel.helpers'

import type { LayerTab, RankColumn } from './MarketStatePanel.helpers'

function CountRows({ data }: { data: unknown }) {
  const counts = fields(data)
  if (!counts || !Object.keys(counts).length) return <p>未提供</p>
  return <dl className="flex flex-wrap gap-x-4 gap-y-1">{Object.entries(counts).map(([label, value]) => (
    <div key={label} className="flex gap-1"><dt>{label}</dt><dd>{snapshotText(value)}</dd></div>
  ))}</dl>
}

const READING_REASONS: Record<string, string> = {
  missing_target_bar: '缺少当日收盘柱',
  missing_trading_bar: '交易日序列有缺柱',
  sample_below_minimum: '历史收益样本不足 60',
  zero_variance: '历史收益零方差',
  future_bar: '含截点之后的日柱',
  invalid_bar_date: '日柱日期或时间戳无效',
  duplicate_or_off_calendar_bar: '日柱重复或不在交易日历内',
  detail_unverified: '明细摘要无法核对',
  reading_unavailable: '所选日期无逐股明细',
}

function readingReason(reading: SnapshotFields | undefined): string {
  const reason = reading?.reason
  return typeof reason === 'string' ? READING_REASONS[reason] ?? '行情质量未通过' : '未提供'
}

function percentage(value: unknown): string {
  return typeof value === 'number' && Number.isFinite(value) ? snapshotNumber(value * 100, 2) + '%' : '未提供'
}

function MomentumSource({ reading }: { reading: SnapshotFields }) {
  const source = fields(reading.source)
  return <p className="text-muted-foreground">
    源日 {snapshotText(reading.source_date)} · 可得时间 {snapshotTimestamp(reading.available_at)}
    {' · 行情授权时间 '}{snapshotTimestamp(source?.published_at)}
    {typeof source?.pack_id === 'string' && <> · 行情包 <span className="break-all">{source.pack_id}</span></>}
  </p>
}

function IndexMomentum({ momentum }: { momentum: SnapshotFields }) {
  const rows = fields(momentum.index)?.readings
  return <>
    <h4 className="font-medium">指数动量温度（20 日标准分）</h4>
    <MomentumSource reading={momentum} />
    {!Array.isArray(rows) ? <p>截点前无合格指数日线</p> : (
      <table className="w-full text-left text-sm [&_td]:border-b [&_td]:p-2 [&_th]:border-b [&_th]:p-2" aria-label="指数动量温度">
        <thead><tr><th scope="col">指数</th><th scope="col">标准分</th><th scope="col">20 日收益</th><th scope="col">样本</th></tr></thead>
        <tbody>{rows.map(item => {
          const row = fields(item)
          const code = snapshotText(row?.qualified_id)
          return <tr key={code}>
            <td>
              <details>
                <summary className="cursor-pointer">{snapshotText(row?.name)} {code}</summary>
                <p>末柱 {snapshotText(row?.last_bar_date)} · {snapshotText(row?.metric_version)}</p>
                {row && fields(row.source) && <MomentumSource reading={row} />}
                {typeof row?.reason === 'string' && <p>{readingReason(row)}</p>}
              </details>
            </td>
            <td className="tabular-nums">{snapshotNumber(row?.z, 4)}</td>
            <td className="tabular-nums">{percentage(row?.ret20)}</td>
            <td>{snapshotText(row?.n)}</td>
          </tr>
        })}</tbody>
      </table>
    )}
  </>
}

function BoardReadings({ rows }: { rows: SnapshotFields }) {
  return <>
    <h4 className="font-medium">板内收盘广度</h4>
    <table className="w-full text-left text-sm [&_td]:border-b [&_td]:p-2 [&_th]:border-b [&_th]:p-2" aria-label="板内收盘广度">
      <thead><tr><th scope="col">板块</th><th scope="col">有效／应有</th><th scope="col">新高／新低</th><th scope="col">净广度</th><th scope="col">涨停</th></tr></thead>
      <tbody>{Object.entries(rows).map(([id, value]) => {
        const row = fields(value)
        const coverage = fields(row?.coverage)
        return <tr key={id}>
          <td><details>
            <summary className="cursor-pointer">{snapshotText(row?.name)}</summary>
            {row && <MomentumSource reading={row} />}
            <p>涨停可核 {snapshotText(coverage?.limit_up_check_n)} 只 · 综合温度待标定</p>
          </details></td>
          <td>{snapshotText(coverage?.breadth_n)} / {snapshotText(coverage?.expected_n)}</td>
          <td>{snapshotText(row?.c2_new_high_n)} / {snapshotText(row?.c2_new_low_n)}</td>
          <td className="tabular-nums">{typeof row?.c2_net_breadth_pct === 'number' ? snapshotNumber(row.c2_net_breadth_pct, 2) + '%' : '资料不足'}</td>
          <td>{snapshotText(row?.c5_limit_up_n)}</td>
        </tr>
      })}</tbody>
    </table>
  </>
}

function StockMomentum({ date, momentum, version }: { date: string; momentum: SnapshotFields | undefined; version?: string }) {
  const [input, setInput] = useState('')
  const [request, setRequest] = useState<{ code: string } | null>(null)
  const [reading, setReading] = useState<SnapshotFields | null | undefined>(null)
  const code = input.trim().toUpperCase()
  const coverage = fields(momentum?.stock)
  useEffect(() => {
    if (!request) return
    const controller = new AbortController()
    void getStockMomentum(date, request.code, controller.signal, version).then(result => {
      if (!controller.signal.aborted) setReading(result)
    }).catch(() => {
      if (!controller.signal.aborted) setReading(undefined)
    })
    return () => controller.abort()
  }, [date, request, version])
  return <>
    <h4 className="font-medium">个股动量（20 日标准分）</h4>
    {coverage && <p>
      已出数 {snapshotText(coverage.valid_n)} / {snapshotText(coverage.expected_n)}
      {' · 有当日收盘柱 '}{snapshotText(coverage.target_bar_n)} · 仅有特征 {snapshotText(coverage.feature_only_n)}
    </p>}
    <form className="flex flex-wrap items-end gap-2" onSubmit={event => {
      event.preventDefault()
      if (!isQualifiedStockCode(code)) return
      setReading(null)
      setRequest({ code })
    }}>
      <label className="flex items-center gap-2 text-sm">
        完整证券代码
        <Input value={input} placeholder="000001.SZ" maxLength={9} onChange={event => setInput(event.target.value)} />
      </label>
      <Button type="submit" size="sm" variant="outline" disabled={!isQualifiedStockCode(code)}>查询个股动量</Button>
    </form>
    {request && reading == null && <p role="status">{reading === null ? '正在读取个股动量' : '个股动量读取失败'}</p>}
    {reading && <div className="space-y-1">
      <p className="font-medium">{snapshotText(reading.name, '证券')} {snapshotText(reading.qualified_id)}</p>
      <MomentumSource reading={reading} />
      {reading.status === 'ok'
        ? <dl className="flex flex-wrap gap-x-4 gap-y-1">
          <div className="flex gap-1"><dt>标准分</dt><dd>{snapshotNumber(reading.z, 4)}</dd></div>
          <div className="flex gap-1"><dt>20 日收益</dt><dd>{percentage(reading.ret20)}</dd></div>
        </dl> : <p role="status">{readingReason(reading)}</p>}
      <p>末柱 {snapshotText(reading.last_bar_date)} · 历史收益样本 {snapshotText(reading.n)}</p>
      {fields(reading.features) && <details><summary className="cursor-pointer">本日个股特征</summary><CountRows data={reading.features} /></details>}
    </div>}
  </>
}

function BankHeat({ reading }: { reading: SnapshotFields }) {
  const member = fields(reading.membership)
  const coverage = fields(reading.coverage)
  return <details>
    <summary className="cursor-pointer font-medium">
      {snapshotText(reading.name)} {snapshotNumber(reading.heat, 2)}
    </summary>
    <p className="text-muted-foreground">源日 {snapshotText(reading.source_date)} · 可得时间 {snapshotTimestamp(reading.available_at)}</p>
    <p>横截面排名 {snapshotText(reading.heat_rank)} / {snapshotText(reading.ranked_n)} · 成分 {snapshotText(coverage?.expected_n)} 只</p>
    <p>行业资金流截面 {snapshotText(reading.flow_source)} · 上涨 {snapshotText(reading.up_count)} / 下跌 {snapshotText(reading.down_count)}</p>
    <p>逐股广度覆盖 {snapshotText(coverage?.breadth_n)} / {snapshotText(coverage?.expected_n)} · 成分参照日 {snapshotText(member?.asof)} · 时点成分 {snapshotText(member?.pit_membership)}</p>
    {Array.isArray(reading.member_codes) && <p className="break-words">{reading.member_codes.join('、')}</p>}
  </details>
}

const RANK_FIELDS = {
  industry: { heat: 'heat', limit_up: 'limit_up_cnt', board: 'max_board', momentum: 'net_inflow_yi' },
  concept: { heat: 'temperature', limit_up: 'lu', board: 'max_board', momentum: 'mom5' },
} as const

function RankTable({ rows, kind, columns, onTheme, side }: {
  rows: unknown
  kind: 'industry' | 'concept'
  columns: RankColumn[]
  onTheme?: (id: string) => void
  side: string
}) {
  if (!Array.isArray(rows)) return <p>未提供榜单</p>
  if (rows.length === 0) return <p>榜单没有记录</p>
  const isConcept = kind === 'concept'
  const headers: Record<RankColumn, string> = {
    ...RANK_COLUMNS, heat: isConcept ? '温度' : '热度', momentum: isConcept ? '5 日动量' : '净流入（亿元）',
  }
  return (
    <table className="w-full text-left text-sm [&_td]:border-b [&_td]:p-2 [&_th]:border-b [&_th]:p-2" aria-label={isConcept ? '概念温度榜' : '行业热度榜'}>
      <thead><tr>
        <th scope="col">{isConcept ? '题材' : '行业'}</th>
        {isConcept && <th scope="col">阶段</th>}
        {columns.map(column => <th scope="col" key={column} className="text-right">{headers[column]}</th>)}
      </tr></thead>
      <tbody>{rows.map((item, index) => {
        const row = fields(item)
        const name = row?.[isConcept ? 'theme_id' : 'industry']
        const nameText = snapshotText(name, isConcept ? '无法映射' : '未提供')
        const themeLabel = snapshotText(row?.name, nameText)
        return (
          <tr key={index}>
            <td>
              {isConcept && typeof name === 'string' && name.trim() && onTheme
                ? <Button size="sm" variant="link" className="h-auto p-0" data-research-focus={side + '-theme-' + name + '-' + index} onClick={() => onTheme(name)}>{themeLabel}</Button>
                : nameText}
            </td>
            {isConcept && <td>{snapshotText(row?.stage)}</td>}
            {columns.map(column => {
              const value = row?.[RANK_FIELDS[kind][column]]
              const display = column === 'momentum' && isConcept && typeof value === 'number'
                ? snapshotNumber(value * 100, 1) + '%' : snapshotText(value)
              return <td key={column} className="text-right tabular-nums">{display}</td>
            })}
          </tr>
        )
      })}</tbody>
    </table>
  )
}

export function MarketStateLayer({ snapshot, tab, columns, onTheme, side }: {
  snapshot: MarketSnapshot
  tab: LayerTab
  columns: RankColumn[]
  onTheme?: (id: string) => void
  side: string
}) {
  const layer = fields(fields(snapshot.layers)?.[tab])
  const momentum = fields(fields(snapshot.layers)?.momentum)
  const version = typeof snapshot.market_state_version === 'string' ? snapshot.market_state_version : undefined
  const recoveryBlock = fields(fields(snapshot.market_state_recovery_blocks)?.[tab])
  const boards = fields(momentum?.boards)
  const bank = fields(layer?.bank)
  const member = fields(layer?.membership)
  const temperature = fields(layer?.temperature)
  const covered = fields(layer?.slices)
  const excluded = fields(layer?.excluded_slices)
  const climax = layer?.status === 'ok' && Array.isArray(layer.temperature_rank)
    ? layer.temperature_rank.flatMap(item => {
        const row = fields(item)
        return row?.stage === '高潮' && typeof row.theme_id === 'string' && row.theme_id.trim()
          ? [row.theme_id] : []
      }) : []

  return (
    <Card>
      <CardHeader className="pb-2"><CardTitle className="text-sm">{LAYER_TABS[tab]}观察 · {layerStatus(layer?.status)}</CardTitle></CardHeader>
      <CardContent className="space-y-2 text-sm">
        {typeof layer?.note === 'string' && <p className="text-muted-foreground">{layer.note}</p>}
        {recoveryBlock?.status === 'blocked' && <p className="text-muted-foreground">
          {tab === 'industry' ? '行业补发待核同日成分和广度原件' : '概念补发待核同日五态原件'}
        </p>}
        {!layer && <p>本快照未提供该层</p>}
        {layer && tab === 'board_slices' && (
          <table className="w-full text-left text-sm [&_td]:border-b [&_td]:p-2 [&_th]:border-b [&_th]:p-2" aria-label="分市场涨停覆盖">
            <thead><tr><th scope="col">市场</th><th scope="col">范围</th><th scope="col">涨停</th><th scope="col">最高板</th></tr></thead>
            <tbody>{([[covered, '覆盖'], [excluded, '仅注记']] as const).flatMap(([group, scope]) =>
              Object.entries(group ?? {}).map(([name, row]) => (
                <tr key={scope + name}>
                  <td>{name}</td><td>{scope}</td>
                  <td>{snapshotText(fields(row)?.limit_up)}</td><td>{snapshotText(fields(row)?.max_board)}</td>
                </tr>
              )),
            )}</tbody>
          </table>
        )}
        {tab === 'board_slices' && boards && <BoardReadings rows={boards} />}
        {tab === 'board_slices' && momentum && <IndexMomentum momentum={momentum} />}
        {layer && tab === 'industry' && <>
          <p>主线行业 {snapshotText(layer.mainline_industry)} · 涨停数据 {layerStatus(layer.zt_status)}</p>
          <p>成分时点 {snapshotText(member?.asof)} · 陈旧 {snapshotText(member?.stale)} · 时点成分 {snapshotText(member?.pit_membership)}</p>
          <p>温度标定 {snapshotText(temperature?.status)} · 基线 {snapshotText(temperature?.baseline_n)} 日</p>
          {bank && <BankHeat reading={bank} />}
          <RankTable rows={layer.heat_rank} kind="industry" columns={columns} side={side} />
        </>}
        {layer && tab === 'concept' && <>
          <p>出温 {snapshotText(layer.n_with_temperature)} / {snapshotText(layer.n_themes)} · 模糊带 {snapshotText(layer.n_unclassified)} · 标定 {snapshotText(layer.calibration ?? temperature?.status)}</p>
          <h4 className="font-medium">阶段分布</h4>
          <CountRows data={layer.stage_n} />
          <RankTable rows={layer.temperature_rank} kind="concept" columns={columns} onTheme={onTheme} side={side} />
          {climax.length > 0 && <p className="text-amber-600">高潮排雷（拥挤兑现区）：{climax.slice(0, 5).join(' / ')}</p>}
        </>}
        {layer && tab === 'stock' && <>
          <p>股票数 {snapshotText(layer.n_codes)} · 已沉淀 {snapshotText(layer.days)} 日 · 标定 {snapshotText(layer.calibration)}</p>
          <h4 className="font-medium">特征覆盖</h4>
          <CountRows data={layer.coverage} />
          <h4 className="font-medium">来源状态</h4>
          <CountRows data={layer.source_status} />
        </>}
        {tab === 'stock' && <StockMomentum key={snapshot.date + (version ?? '')} date={snapshot.date} momentum={momentum} version={version} />}
      </CardContent>
    </Card>
  )
}
