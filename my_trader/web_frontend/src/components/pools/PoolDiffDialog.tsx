import type { PoolMember } from './poolTypes'

export function PoolDiffDialog({
  open,
  onClose,
  title,
  entered,
  stayed,
  exited,
}: {
  open: boolean
  onClose: () => void
  title: string
  entered: PoolMember[]
  stayed: PoolMember[]
  exited: PoolMember[]
}) {
  if (!open) return null
  return (
    <div className="fixed inset-0 z-40 flex items-center justify-center bg-black/30 p-4">
      <div className="flex max-h-[85dvh] w-full max-w-xl flex-col overflow-hidden rounded-lg border bg-background shadow-lg">
        <header className="shrink-0 border-b px-4 py-2 text-sm font-medium">{title}</header>
        <div className="min-h-0 flex-1 overflow-y-auto px-4 py-3 text-xs grid grid-cols-3 gap-3">
          <Col title={`进入 ${entered.length}`} rows={entered} />
          <Col title={`留在 ${stayed.length}`} rows={stayed} />
          <Col title={`淘汰 ${exited.length}`} rows={exited} />
        </div>
        <footer className="shrink-0 border-t px-4 py-2 text-right">
          <button type="button" className="rounded border px-3 py-1 text-xs" onClick={onClose}>关闭</button>
        </footer>
      </div>
    </div>
  )
}

function Col({ title, rows }: { title: string; rows: PoolMember[] }) {
  return (
    <div>
      <div className="mb-1 font-medium">{title}</div>
      <ul className="space-y-0.5">
        {rows.slice(0, 80).map((r) => <li key={r.code} className="font-mono">{r.code}</li>)}
      </ul>
    </div>
  )
}
