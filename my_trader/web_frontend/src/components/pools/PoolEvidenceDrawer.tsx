import type { EvidenceResponse } from './poolTypes'

function Missing({ reason }: { reason?: string | null }) {
  return <p className="text-muted-foreground">{reason || '不可用'}</p>
}

export function PoolEvidenceDrawer({
  open,
  onClose,
  data,
}: {
  open: boolean
  onClose: () => void
  data: EvidenceResponse | null
}) {
  if (!open) return null
  const rolling = data?.reconcile.rolling ?? []
  const maxN = Math.max(1, ...rolling.map((r) => r.n || 0))
  return (
    <div className="fixed inset-0 z-40 flex items-end justify-center bg-black/30 p-4 sm:items-center">
      <div className="flex max-h-[85dvh] w-full max-w-lg flex-col overflow-hidden rounded-lg border bg-background shadow-lg">
        <header className="shrink-0 border-b px-4 py-2 text-sm font-medium">池证据</header>
        <div className="min-h-0 flex-1 overflow-y-auto px-4 py-3 text-xs space-y-3">
          {!data ? (
            <p className="text-muted-foreground">加载中或不可用</p>
          ) : (
            <>
              <section>
                <h4 className="mb-1 font-medium">命中率</h4>
                {data.reconcile.available ? (
                  <>
                    <p>当日 {data.reconcile.today_hits}/{data.reconcile.today_n}
                      {data.reconcile.rolling_accuracy != null
                        ? ` · 滚动 ${Math.round(data.reconcile.rolling_accuracy * 100)}%`
                        : ''}
                    </p>
                    {rolling.length > 0 ? (
                      <div className="mt-1 flex h-10 items-end gap-0.5">
                        {rolling.slice(-20).map((r) => (
                          <span
                            key={r.biz_date}
                            className="inline-block w-2 bg-primary/50"
                            style={{ height: `${Math.max(8, (r.n / maxN) * 100)}%` }}
                            title={`${r.biz_date} ${r.hits}/${r.n}`}
                          />
                        ))}
                      </div>
                    ) : null}
                  </>
                ) : <Missing reason={data.reconcile.reason} />}
              </section>
              <section>
                <h4 className="mb-1 font-medium">分级区分度</h4>
                {data.validate.available && data.validate.conclusion_ready ? (
                  <p>
                    IC={data.validate.ic_1d}
                    {data.validate.excess_1d_pp != null ? ` · 相对随机基线 ${data.validate.excess_1d_pp}pp` : ''}
                    {data.validate.baseline_mean != null ? `（基线 ${data.validate.baseline_mean}）` : ''}
                    {' · '}{data.validate.verdict}
                  </p>
                ) : <Missing reason={data.validate.reason ?? '样本不足，不下结论'} />}
              </section>
              <section>
                <h4 className="mb-1 font-medium">四问标定</h4>
                {data.calibrate.available && data.calibrate.conclusion_ready && data.calibrate.payload ? (
                  <ul className="space-y-0.5">
                    {Object.entries(data.calibrate.payload.dim_ic ?? {}).map(([k, v]) => {
                      const cur = data.calibrate.payload?.weight_current?.[k]
                      const sug = data.calibrate.payload?.weight_suggested?.[k]
                      const diff = cur != null && sug != null ? (sug - cur).toFixed(3) : '—'
                      return <li key={k}>{k}: IC {v} · 现行 {cur ?? '—'} → 建议 {sug ?? '—'} (Δ {diff})</li>
                    })}
                  </ul>
                ) : <Missing reason={data.calibrate.reason ?? '报告缺失'} />}
              </section>
              <section>
                <h4 className="mb-1 font-medium">规模纪律</h4>
                <p>
                  {data.scale.count}
                  {data.scale.soft_cap != null ? ` / 软 ${data.scale.soft_cap}` : ''}
                  {data.scale.hard_cap != null ? ` / 硬 ${data.scale.hard_cap}` : ''}
                </p>
                {data.scale.hard_cap != null ? (
                  <div className="mt-1 h-1.5 overflow-hidden rounded bg-muted">
                    <div
                      className="h-full bg-primary"
                      style={{ width: `${Math.min(100, (data.scale.count / Math.max(1, data.scale.hard_cap)) * 100)}%` }}
                    />
                  </div>
                ) : null}
                {data.scale.over_soft && data.scale.soft_cap != null ? <p className="text-amber-700">已超过软上限</p> : null}
                {(data.scale.truncated_n ?? 0) > 0 ? <p>截断 {data.scale.truncated_n} 只</p> : null}
              </section>
              <section>
                <h4 className="mb-1 font-medium">出池清单</h4>
                {data.exits.length === 0 ? <p className="text-muted-foreground">今日无出池</p> : (
                  <ul>{data.exits.map((e) => <li key={e.code}>{e.code} · {e.exit_reason || '未标注'}</li>)}</ul>
                )}
              </section>
              <section>
                <h4 className="mb-1 font-medium">行业分布</h4>
                {data.industry?.available ? (
                  <p>
                    覆盖率 {Math.round((data.industry.coverage ?? 0) * 100)}%
                    {data.industry.top?.length ? ` · ${data.industry.top.map((t) => `${t.industry} ${t.n}`).join(' / ')}` : ''}
                  </p>
                ) : <Missing reason={data.industry?.reason} />}
              </section>
              <section>
                <h4 className="mb-1 font-medium">题材集中度</h4>
                {data.theme_hhi?.available ? (
                  <p>HHI {data.theme_hhi.hhi}{data.theme_hhi.concentrated ? ' · 过度集中' : ''}</p>
                ) : <Missing reason={data.theme_hhi?.reason} />}
              </section>
              <section>
                <h4 className="mb-1 font-medium">与持仓重叠</h4>
                {data.position_overlap?.available ? (
                  <p>{data.position_overlap.count} 只与当前持仓重叠</p>
                ) : <Missing reason={data.position_overlap?.reason} />}
              </section>
              <section>
                <h4 className="mb-1 font-medium">池间冲突</h4>
                {data.conflicts?.available ? (
                  <p>{data.conflicts.count} 条</p>
                ) : <Missing reason={data.conflicts?.reason} />}
              </section>
              <section>
                <h4 className="mb-1 font-medium">淘汰 cohort</h4>
                {data.cohort?.available ? (
                  <p>
                    准入均值 {data.cohort.admitted?.mean_pct ?? '—'}%
                    · 淘汰均值 {data.cohort.exited?.mean_pct ?? '—'}%
                    {data.cohort.spread_pp != null ? ` · 差 ${data.cohort.spread_pp}pp` : ''}
                  </p>
                ) : <Missing reason={data.cohort?.reason} />}
              </section>
              <section>
                <h4 className="mb-1 font-medium">单票容量</h4>
                {data.capacity?.available ? (
                  <p>偏紧 {data.capacity.tight_n} 只</p>
                ) : <Missing reason={data.capacity?.reason} />}
              </section>
            </>
          )}
        </div>
        <footer className="shrink-0 border-t px-4 py-2 text-right">
          <button type="button" className="rounded border px-3 py-1 text-xs" onClick={onClose}>关闭</button>
        </footer>
      </div>
    </div>
  )
}
