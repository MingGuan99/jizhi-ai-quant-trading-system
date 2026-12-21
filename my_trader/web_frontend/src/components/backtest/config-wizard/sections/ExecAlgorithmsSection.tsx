import { EXEC_ALGORITHM_OPTIONS } from '../stepAdvancedOptions'

interface ExecAlgorithmsSectionProps {
  execAlgorithms?: string[]
  onExecAlgorithmsChange: (v: string[]) => void
}

/** 执行算法多选 */
export function ExecAlgorithmsSection({
  execAlgorithms,
  onExecAlgorithmsChange,
}: ExecAlgorithmsSectionProps) {
  // A2-1（2026-07-24）：标题改由 StepAdvanced 的 CollapsibleSection 折叠头承担
  return (
    <div className="space-y-2">
      <p className="text-xs text-muted-foreground">
        可多选；不勾选=使用默认成交逻辑。算法在回测中按所选顺序应用到子单。
      </p>
      <div className="grid grid-cols-2 gap-2">
        {EXEC_ALGORITHM_OPTIONS.map((opt) => {
          const checked = (execAlgorithms ?? []).includes(opt.value)
          return (
            <label
              key={opt.value}
              className="flex items-start gap-2 rounded-md border border-input p-2 cursor-pointer hover:bg-accent"
            >
              <input
                type="checkbox"
                className="mt-0.5"
                checked={checked}
                onChange={(e) => {
                  const current = execAlgorithms ?? []
                  const next = e.target.checked
                    ? [...current, opt.value]
                    : current.filter((x) => x !== opt.value)
                  onExecAlgorithmsChange(next.slice(0, 8))
                }}
              />
              <span className="text-xs">{opt.label}</span>
            </label>
          )
        })}
      </div>
      {(execAlgorithms ?? []).length > 0 && (
        <div className="text-xs text-muted-foreground">
          已选: {(execAlgorithms ?? []).join(', ')}
        </div>
      )}
    </div>
  )
}
