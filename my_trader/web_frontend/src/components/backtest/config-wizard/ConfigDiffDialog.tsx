/**
 * L-4 R8 修复 (2026-07-21): 配置 diff 对比对话框.
 *
 * 逐字段比较 current draft 与 template draft, 显示:
 *   - 已修改字段 (前后值不同)
 *   - 仅模板有 (当前缺)
 *   - 仅当前有 (模板缺)
 *   - 完全一致字段 (灰色折叠)
 *
 * 简单实现: 浅层 key 比较 + JSON 序列化值对比. 嵌套对象递归一层.
 */
import { useMemo } from 'react'
import { Button } from '@/components/ui/button'
import { Dialog } from '@/components/ui/dialog'
import type { BacktestDraft } from '../shared/types'

/** I1-056: 键序无关的稳定序列化（嵌套对象键序不同不应误报「修改」） */
function stableStringify(v: unknown): string {
  if (Array.isArray(v)) return `[${v.map(stableStringify).join(',')}]`
  if (v && typeof v === 'object') {
    const keys = Object.keys(v as Record<string, unknown>).sort()
    return `{${keys.map((k) => `${JSON.stringify(k)}:${stableStringify((v as Record<string, unknown>)[k])}`).join(',')}}`
  }
  return JSON.stringify(v) ?? 'null'
}

interface ConfigDiffDialogProps {
  current: BacktestDraft
  template: BacktestDraft
  onClose: () => void
  onApply: () => void
}

interface DiffRow {
  key: string
  currentValue: unknown
  templateValue: unknown
  status: 'modified' | 'only-template' | 'only-current' | 'same'
}

function shallowDiff(cur: Record<string, unknown>, tpl: Record<string, unknown>): DiffRow[] {
  const keys = new Set<string>([...Object.keys(cur), ...Object.keys(tpl)])
  const rows: DiffRow[] = []
  for (const key of keys) {
    const inCur = key in cur
    const inTpl = key in tpl
    const cv = cur[key]
    const tv = tpl[key]
    if (inCur && !inTpl) {
      rows.push({ key, currentValue: cv, templateValue: undefined, status: 'only-current' })
    } else if (!inCur && inTpl) {
      rows.push({ key, currentValue: undefined, templateValue: tv, status: 'only-template' })
    } else {
      // I1-056: 键序无关的稳定序列化比较 —— 旧 JSON.stringify 对 universe/
      // sizing_params 等嵌套对象键序敏感（模板 vs 草稿组装顺序不同即误报「修改」）
      const cs = stableStringify(cv)
      const ts = stableStringify(tv)
      rows.push({
        key,
        currentValue: cv,
        templateValue: tv,
        status: cs === ts ? 'same' : 'modified',
      })
    }
  }
  return rows
}

function fmtValue(v: unknown): string {
  if (v == null) return '—'
  if (typeof v === 'string') return v.length > 80 ? v.slice(0, 80) + '…' : v
  if (typeof v === 'number' || typeof v === 'boolean') return String(v)
  try {
    const s = JSON.stringify(v)
    return s.length > 80 ? s.slice(0, 80) + '…' : s
  } catch {
    return String(v)
  }
}

export function ConfigDiffDialog({ current, template, onClose, onApply }: ConfigDiffDialogProps) {
  const rows = useMemo(() => {
    const cur = current as unknown as Record<string, unknown>
    const tpl = template as unknown as Record<string, unknown>
    return shallowDiff(cur, tpl).sort((a, b) => {
      // 排序: modified > only-template > only-current > same
      const order: Record<DiffRow['status'], number> = {
        modified: 0,
        'only-template': 1,
        'only-current': 2,
        same: 3,
      }
      return order[a.status] - order[b.status]
    })
  }, [current, template])

  const modifiedCount = rows.filter((r) => r.status === 'modified').length
  const onlyTplCount = rows.filter((r) => r.status === 'only-template').length
  const onlyCurCount = rows.filter((r) => r.status === 'only-current').length
  const sameCount = rows.filter((r) => r.status === 'same').length

  return (
    <Dialog open onClose={onClose} title="配置对比" className="max-w-3xl">
      <div className="max-h-[70vh] overflow-hidden rounded-lg border bg-background flex flex-col">
        {/* Header */}
        <div className="flex items-center justify-between border-b px-4 py-3">
          <div>
            <div className="text-xs text-muted-foreground mt-0.5">
              {modifiedCount} 修改 · {onlyTplCount} 仅模板有 · {onlyCurCount} 仅当前有 · {sameCount} 一致
            </div>
          </div>
        </div>

        {/* Diff table */}
        <div className="flex-1 overflow-auto max-h-[55vh]">
          <table className="w-full text-xs">
            <thead className="sticky top-0 bg-muted">
              <tr>
                <th className="px-2 py-1.5 text-left font-medium w-40">字段</th>
                <th className="px-2 py-1.5 text-left font-medium">当前草稿</th>
                <th className="px-2 py-1.5 text-left font-medium">模板</th>
                <th className="px-2 py-1.5 text-left font-medium w-20">状态</th>
              </tr>
            </thead>
            <tbody>
              {rows.map((r) => (
                <tr
                  key={r.key}
                  className={
                    r.status === 'modified'
                      ? 'bg-amber-50 border-b'
                      : r.status === 'only-template'
                      ? 'bg-green-50 border-b'
                      : r.status === 'only-current'
                      ? 'bg-blue-50 border-b'
                      : 'border-b opacity-60'
                  }
                >
                  <td className="px-2 py-1.5 font-mono break-all">{r.key}</td>
                  <td className="px-2 py-1.5 break-all">{fmtValue(r.currentValue)}</td>
                  <td className="px-2 py-1.5 break-all">{fmtValue(r.templateValue)}</td>
                  <td className="px-2 py-1.5">
                    {r.status === 'modified' && <span className="text-amber-600">修改</span>}
                    {r.status === 'only-template' && <span className="text-green-600">仅模板</span>}
                    {r.status === 'only-current' && <span className="text-blue-600">仅当前</span>}
                    {r.status === 'same' && <span className="text-muted-foreground">一致</span>}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>

        {/* Footer */}
        <div className="border-t px-4 py-3 flex justify-end gap-2">
          <Button variant="outline" size="sm" onClick={onClose}>
            取消
          </Button>
          <Button size="sm" onClick={onApply}>
            应用模板配置
          </Button>
        </div>
      </div>
    </Dialog>
  )
}
