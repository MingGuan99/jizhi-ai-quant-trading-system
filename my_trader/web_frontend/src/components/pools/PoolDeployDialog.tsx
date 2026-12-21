import { useEffect, useState } from 'react'
import { defaultDeployPicked } from './poolActions'
import { TradabilityCell } from './TradabilityCell'
import type { DeployPreview, PoolMember } from './poolTypes'

function defaultPicked(members: PoolMember[]): Set<string> {
  return new Set(defaultDeployPicked(members))
}

export function PoolDeployDialog({
  open,
  sourceLabel,
  members,
  liveGate,
  d1LikelyDone,
  preview,
  onCancel,
  onSubmit,
  onPreviewChange,
}: {
  open: boolean
  sourceLabel: string
  members: PoolMember[]
  liveGate: { allow_live_trading: boolean; dry_run: boolean } | null
  d1LikelyDone: boolean
  preview: DeployPreview | null
  onCancel: () => void
  onSubmit: (picked: string[], mode: 'replace' | 'union', overrides: string[], nextDay: boolean) => void
  onPreviewChange?: (picked: string[], mode: 'replace' | 'union') => void
}) {
  const [picked, setPicked] = useState<Set<string>>(() => defaultPicked(members))
  const [mode, setMode] = useState<'replace' | 'union'>('replace')
  useEffect(() => {
    if (!open) return
    // eslint-disable-next-line react-hooks/set-state-in-effect -- 打开对话框时重置勾选/模式（open 变化的受控重置，非渲染期级联）
    setPicked(defaultPicked(members))
    setMode('replace')
  }, [open, members])
  const pickedKey = [...picked].sort().join(',')
  useEffect(() => {
    if (!open || !onPreviewChange) return
    onPreviewChange([...picked], mode)
  }, [open, pickedKey, mode, onPreviewChange, picked])
  if (!open) return null
  const blocked = members.filter((m) => m.tradability?.state === 'blocked' && picked.has(m.code))
  const submit = (nextDay: boolean) => {
    onSubmit([...picked], mode, blocked.map((b) => b.code), nextDay)
  }
  return (
    <div className="fixed inset-0 z-40 flex items-center justify-center bg-black/30 p-4">
      <div className="flex max-h-[85dvh] w-full max-w-lg flex-col overflow-hidden rounded-lg border bg-background shadow-lg">
        <header className="shrink-0 border-b px-4 py-2 text-sm font-medium">部署到实盘候选 · {sourceLabel}</header>
        <div className="min-h-0 flex-1 overflow-y-auto px-4 py-3 space-y-3 text-xs">
          <p>
            门控：{liveGate == null ? '未知' : liveGate.dry_run ? 'dry-run（允许部署，不会下单）' : '实盘门控已开'}
          </p>
          {preview?.require_review ? (
            <p className="text-amber-700">已开四眼：本次先落 pending，需另一管理员复核后 D1 才消费。</p>
          ) : null}
          {preview ? (
            <section className="space-y-1 rounded border px-2 py-1.5">
              <div className="font-medium">相对高级池</div>
              <p>新增 {preview.vs_high.added.length} · 已有 {preview.vs_high.already.length}</p>
              <div className="font-medium">相对已有 deployed</div>
              <p>新增 {preview.vs_deployed.added.length} · 已有 {preview.vs_deployed.already.length} · 将移除 {preview.vs_deployed.will_remove.length}</p>
            </section>
          ) : null}
          <div className="flex gap-2">
            <label><input type="radio" checked={mode === 'replace'} onChange={() => setMode('replace')} /> 替换</label>
            <label><input type="radio" checked={mode === 'union'} onChange={() => setMode('union')} /> 并入</label>
          </div>
          <ul className="space-y-1">
            {members.map((m) => (
              <li key={m.code} className="flex items-center gap-2">
                <input
                  type="checkbox"
                  checked={picked.has(m.code)}
                  onChange={() => {
                    const next = new Set(picked)
                    if (next.has(m.code)) next.delete(m.code)
                    else next.add(m.code)
                    setPicked(next)
                  }}
                />
                <span className="font-mono">{m.code}</span>
                <TradabilityCell value={m.tradability} />
              </li>
            ))}
          </ul>
          {blocked.length > 0 ? (
            <p className="text-amber-700">已勾选 {blocked.length} 只不可投标的，提交时需确认。</p>
          ) : null}
        </div>
        <footer className="flex shrink-0 justify-end gap-2 border-t px-4 py-2">
          <button type="button" className="rounded border px-3 py-1 text-xs" onClick={onCancel}>取消</button>
          {d1LikelyDone ? (
            <button
              type="button"
              className="rounded bg-primary px-3 py-1 text-xs text-primary-foreground"
              onClick={() => { submit(true) }}
            >
              仍然部署（次日）
            </button>
          ) : (
            <button
              type="button"
              className="rounded bg-primary px-3 py-1 text-xs text-primary-foreground"
              onClick={() => { submit(false) }}
            >
              继续确认
            </button>
          )}
        </footer>
      </div>
    </div>
  )
}
