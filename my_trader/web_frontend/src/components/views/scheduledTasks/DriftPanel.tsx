import { useEffect, useState } from 'react'
import { Dialog } from '@/components/ui/dialog'
import { getDrift, type Drift, type RegistrationWindow } from '@/lib/scheduledTasksApi'
import { DRIFT_LABELS, reasonLabel, shortTaskName, windowText } from './statusLabels'
import { CommandBlock, Field } from './StatusBadges'

export function RegistrationWindowTag({ window }: { window: RegistrationWindow }) {
  return (
    <span
      data-testid="st-registration-window"
      data-in-window={window.in_window}
      className={window.in_window ? 'text-amber-600 dark:text-amber-400' : 'text-muted-foreground'}
    >
      {windowText(window)}
    </span>
  )
}

const short = (hash: string | null) => (hash ? hash.slice(0, 12) : '—')

function DriftBody() {
  const [drift, setDrift] = useState<Drift | null>(null)
  const [failed, setFailed] = useState(false)

  useEffect(() => {
    const controller = new AbortController()
    getDrift(controller.signal)
      .then(({ ok, data }) => {
        if (controller.signal.aborted) return
        if (ok && data) setDrift(data)
        else setFailed(true)
      })
      .catch(() => {
        if (!controller.signal.aborted) setFailed(true)
      })
    return () => controller.abort()
  }, [])

  return (
    <div className="space-y-3 text-xs" data-testid="st-drift">
      {failed ? <p className="text-destructive">漂移明细读取失败，未显示推断内容。</p> : null}
      {!drift && !failed ? <p className="text-muted-foreground">加载中…</p> : null}
      {drift ? (
        <>
          {!drift.readable ? (
            <p className="text-destructive">
              清单或登记收据不可读{drift.reason ? `（${reasonLabel(drift.reason)}）` : ''}，无法比对。
            </p>
          ) : drift.in_sync ? (
            <p>登记与清单一致，没有差异。</p>
          ) : (
            <p className="text-destructive">登记与清单不一致，派发已整体停止，须重注册。</p>
          )}
          <div className="space-y-1">
            <Field label="清单摘要">{short(drift.manifest_sha256)}</Field>
            <Field label="收据摘要">{short(drift.receipt_manifest_sha256)}</Field>
            <Field label="登记状态">{drift.registration_state ?? '—'}</Field>
            <Field label="注册窗口">
              <RegistrationWindowTag window={drift.registration_window} />
            </Field>
          </div>
          {drift.changes.length > 0 ? (
            <table className="w-full border-collapse text-left">
              <thead>
                <tr className="border-b text-muted-foreground">
                  <th className="py-1 pr-3 font-medium">任务</th>
                  <th className="py-1 font-medium">变化</th>
                </tr>
              </thead>
              <tbody>
                {drift.changes.map((item) => (
                  <tr key={`${item.task}:${item.change}`} className="border-b border-border/50">
                    <td className="py-1 pr-3 font-mono">{shortTaskName(item.task)}</td>
                    <td className="py-1">{DRIFT_LABELS[item.change] ?? item.change}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          ) : null}
          {!drift.entry_level_diff_available ? (
            <p className="text-muted-foreground">
              收据不保存逐任务摘要，入口与参数级的差异无法定位；上表只列出任务级差异。
            </p>
          ) : null}
          <div className="space-y-1">
            <p className="text-muted-foreground">重注册命令（须在注册窗口之外、提权终端执行；本页不执行）：</p>
            <CommandBlock command={drift.command} />
          </div>
        </>
      ) : null}
    </div>
  )
}

/** 对话框关闭时不挂载内容，每次打开都重新读取，不留上次的旧数据。 */
export function DriftPanel({ open, onClose }: { open: boolean; onClose: () => void }) {
  if (!open) return null
  return (
    <Dialog open onClose={onClose} title="清单漂移明细" className="max-w-2xl">
      <DriftBody />
    </Dialog>
  )
}
