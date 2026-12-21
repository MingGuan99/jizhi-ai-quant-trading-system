import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { fields } from '@/lib/marketStateApi'
import type { MarketSnapshot } from '@/lib/marketStateApi'
import { FACE_LABELS, FACE_ORDER, layerStatus, snapshotList, snapshotNumber, snapshotText, uStateLabel } from './MarketStatePanel.helpers'

function FaceInputs({ value }: { value: unknown }) {
  const inputs = fields(value)
  if (!inputs || !Object.keys(inputs).length) return null
  return <details className="mt-2">
    <summary className="cursor-pointer font-medium">展开输入</summary>
    <pre className="mt-2 whitespace-pre-wrap break-all text-xs">{JSON.stringify(inputs, null, 2)}</pre>
  </details>
}

export function MarketStateSnapshotDetails({ snapshot }: { snapshot: MarketSnapshot }) {
  const budget = fields(snapshot.R)
  const uncertainty = fields(snapshot.uncertainty)
  const chaos = snapshotList(uncertainty?.chaos_type)
  const readState = uncertainty?.u_state
  const faces = fields(snapshot.faces)
  const eFace = fields(faces?.E)
  const fallback = fields(fields(snapshot.data_readiness)?.e_face)?.r_e_fallback
  let emotionSource = '来源待核'
  if (fallback === true) emotionSource = '保守兜底'
  if (fallback === false && eFace?.status === 'stale') emotionSource = '上一交易日读数'
  if (fallback === false && eFace?.status === 'ok' && eFace.date === snapshot.date) emotionSource = '当日读数'
  const manual = fields(snapshot.manual_override)
  const hyst = fields(budget?.hysteresis)

  return <>
    <Card>
      <CardHeader className="pb-2"><CardTitle className="text-sm">状态分解</CardTitle></CardHeader>
      <CardContent className="space-y-3 text-sm">
        <div className="flex flex-wrap gap-x-5 gap-y-1 font-medium">
          <span>档位 {snapshotText(budget?.stage)}</span>
          <span>影子风险预算系数 {snapshotNumber(budget?.r_eff)}</span>
          <span>不确定性 {uStateLabel(typeof readState === 'string' ? readState : undefined)}</span>
          <span>混沌类型 {chaos?.join('、') || (chaos ? '无' : '未提供')}</span>
        </div>
        <div className="grid grid-cols-5 gap-2">
          {FACE_ORDER.map(faceKey => {
            const face = fields(faces?.[faceKey])
            return <section key={faceKey} className="min-w-0 break-words rounded-md border bg-muted/25 p-2">
              <h4 className="font-medium">{FACE_LABELS[faceKey]} {faceKey}</h4>
              <p>{snapshotText(face?.stage)} · {layerStatus(face?.status)}</p>
              <p className="text-xs text-muted-foreground">输入日 {snapshotText(face?.date)}</p>
              {typeof face?.note === 'string' && <p className="text-xs text-muted-foreground">{face.note}</p>}
              {faceKey === 'E' && <p className="mt-1 font-medium">{emotionSource}</p>}
              <FaceInputs value={face?.inputs} />
            </section>
          })}
        </div>
      </CardContent>
    </Card>
    <Card>
      <CardHeader className="pb-2"><CardTitle className="text-sm">系数形成</CardTitle></CardHeader>
      <CardContent className="space-y-2 text-sm">
        <ol className="list-decimal space-y-1 pl-5">
          <li>分量 r_e {snapshotNumber(budget?.r_e)} · r_t {snapshotNumber(budget?.r_t)} · r_v {snapshotNumber(budget?.r_v)}</li>
          <li>融合值 r {snapshotNumber(budget?.r)}</li>
          <li>混沌指标 Û {snapshotNumber(uncertainty?.U_hat)} · H {snapshotNumber(uncertainty?.H)}</li>
          <li>迟滞目标档 {snapshotText(hyst?.target_band)} · 上调确认 {snapshotText(hyst?.up_confirm)} · 驻留日数 {snapshotText(hyst?.residence_days)}</li>
          <li>{manual
            ? <>{manual.applied === false ? '已登记，本日未改变结果' : manual.applied === true ? '人工降档已应用' : '人工降档应用状态待核'} · 档位 {snapshotText(manual.band)} · 原因 {snapshotText(manual.reason)}</>
            : '人工降档未见记录'}</li>
          <li>最终 r_eff {snapshotNumber(budget?.r_eff)}</li>
        </ol>
        <details>
          <summary className="cursor-pointer font-medium">查看规则与参数</summary>
          <div className="mt-2 space-y-1 text-muted-foreground">
            <p>参数版本 {snapshotText(snapshot.parameter_version, '未知')} · 快照模式版本 {snapshotText(snapshot.schema_version)}</p>
            <p>组合／多策略：系数用于影子风险预算观测。</p>
            <p>短线单票：五面与分层读数仅供观察，交易行为不消费本快照。</p>
            <p>日批按已记录分量融合，再应用混沌限制、档位迟滞与同日人工降档。</p>
          </div>
        </details>
      </CardContent>
    </Card>
    <details className="rounded-lg border bg-card p-4 text-sm">
      <summary className="cursor-pointer font-medium">数据质量</summary>
      <QualityField label="缺失面" value={fields(snapshot.data_quality)?.missing_faces} />
      <QualityField label="陈旧面" value={fields(snapshot.data_quality)?.stale_faces} />
    </details>
  </>
}

function QualityField({ label, value }: { label: string; value: unknown }) {
  const names = snapshotList(value)
  return <p className="mt-2">{label} {names?.map(name => FACE_LABELS[name] ?? name).join('、') || (names ? '无' : '未提供')}</p>
}
