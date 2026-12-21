import { trapTabFocus } from '@/lib/focusTrap'
import { useState, useRef, useEffect } from 'react'
import { AlertOctagon, Clock, ShieldAlert } from 'lucide-react'
import { Button } from '@/components/ui/button'
import { apiUrl, authHeaders, handleAuthError } from '@/lib/auth'
import { toast } from 'sonner'
import { cn } from '@/lib/utils'

interface EmergencyStopDialogProps {
  open: boolean
  onClose: () => void
  onExecuted: () => void
}

const COUNTDOWN_SEC = 3

// 一键全平 report 形态：200 兼容形态直接是 body；债-52 (2026-09-14) 后端部分失败
// 改抛 503 时 report 内嵌在 detail 里 —— 两种形态共用本类型。
interface CloseAllReport {
  ok?: boolean
  error?: string
  emergency_stop?: { success?: boolean; error?: string } | null
  close_results?: Array<{
    symbol?: string
    account?: string
    success?: boolean
    error?: string
    deduped?: boolean
    result_unknown?: boolean
  }>
}

// 把一键全平失败 report 还原成人话文案（2026-08-16 审计定稿措辞）。
// AU-005：ok=false 可能来自阶段 1 紧急停止失败（此时 close_results 可全成功）——
// 「部分失败：0 笔未平掉」既数值误导又漏报策略仍在运行，必须区分失败来源。
// FU-003：close_results 为空（无持仓/未执行平仓）时「持仓平仓已提交」不实 ——
// 按是否有平仓执行记录措辞。
// 审计 2026-09-15（#5478 复核）：后端两类「结果未知」条目不带 success 字段 ——
// dedup 命中 {deduped, result_unknown} 与 diag 异常早退（report.error + 零平仓）。
// 旧实现只数 success===false → 「0 笔未平掉」把未知当安全；未知必须计入未平掉，
// 且 report.error 必须透出（后端「请人工核对持仓」提示此前被整段丢弃）。
function buildCloseAllFailMessage(report: CloseAllReport): string {
  const failedItems = (report.close_results ?? []).filter(
    (r) => r?.success === false || r?.result_unknown === true || r?.deduped === true,
  )
  const samples = failedItems
    .slice(0, 3)
    .map((r) => `${r.symbol ?? '?'}(${r.error ?? '未知原因'})`)
    .join('、')
  const stopFailed = report.emergency_stop?.success === false
  const closeResults = report.close_results ?? []
  const closeTail = failedItems.length > 0
    ? `，另有 ${failedItems.length} 笔持仓未平掉${samples ? `（${samples}）` : ''}`
    : closeResults.length > 0
      ? '（持仓平仓已提交）'
      : '（未执行持仓平仓）'
  const errorSuffix = report.error ? `（后端：${report.error}）` : ''
  return stopFailed
    ? `一键全平未完全成功：紧急停止失败${closeTail}，策略可能仍在运行，请立即人工处置${errorSuffix}`
    : `一键全平部分失败：${failedItems.length} 笔未平掉${samples ? `：${samples}` : ''}，请立即到持仓页人工处置${errorSuffix}`
}

export function EmergencyStopDialog({ open, onClose, onExecuted }: EmergencyStopDialogProps) {
  const [step, setStep] = useState<'confirm' | 'armed' | 'executing'>('confirm')
  const [countdown, setCountdown] = useState(COUNTDOWN_SEC)
  const [pending, setPending] = useState(false)
  // P1-J: 勾选后 execute 走 /api/commands/emergency_close_all
  // (停所有策略 + 撤所有挂单 + 市价平掉所有持仓); 不勾选仅紧急停止.
  const [closeAll, setCloseAll] = useState(false)
  const countdownRef = useRef<ReturnType<typeof setInterval> | null>(null)
  const dialogRef = useRef<HTMLDivElement>(null)
  const previousFocusRef = useRef<HTMLElement | null>(null)
  const stepRef = useRef(step)
  stepRef.current = step

  useEffect(() => {
    if (open) {
      // 对话框 open 切真时把内部状态机回归 confirm — 这是 imperative reset 语义, 用 key prop 重置要求调用方改写, 故保持 effect 写法
      // eslint-disable-next-line react-hooks/set-state-in-effect
      setStep('confirm')
      setCountdown(COUNTDOWN_SEC)
      setPending(false)
      setCloseAll(false)
    }
    return () => {
      if (countdownRef.current) {
        clearInterval(countdownRef.current)
        countdownRef.current = null
      }
    }
  }, [open])

  useEffect(() => {
    if (!open) return
    previousFocusRef.current = document.activeElement as HTMLElement
    const raf = requestAnimationFrame(() => {
      const firstBtn = dialogRef.current?.querySelector<HTMLElement>('button')
      firstBtn?.focus()
    })
    return () => {
      cancelAnimationFrame(raf)
      previousFocusRef.current?.focus()
      previousFocusRef.current = null
    }
  }, [open])

  useEffect(() => {
    if (!open) return
    function onKey(e: KeyboardEvent) {
      if (e.key === 'Escape') {
        // Kill Switch 状态机：confirm → 关闭；armed → 撤销倒计时（避免误关后仍执行）；
        // executing → 请求已在飞，不响应。
        const s = stepRef.current
        if (s === 'confirm') {
          onClose()
        } else if (s === 'armed') {
          cancelArm()
        }
        return
      }
      if (e.key !== 'Tab') return
      trapTabFocus(dialogRef.current, e)
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [open, onClose])

  function arm() {
    setStep('armed')
    let remaining = COUNTDOWN_SEC
    countdownRef.current = setInterval(() => {
      remaining--
      setCountdown(remaining)
      if (remaining <= 0) {
        if (countdownRef.current) {
          clearInterval(countdownRef.current)
          countdownRef.current = null
        }
        void execute()
      }
    }, 1000)
  }

  function cancelArm() {
    if (countdownRef.current) {
      clearInterval(countdownRef.current)
      countdownRef.current = null
    }
    setStep('confirm')
    setCountdown(COUNTDOWN_SEC)
  }

  async function execute() {
    if (pending) return
    setStep('executing')
    setPending(true)
    try {
      const endpoint = closeAll
        ? '/api/commands/emergency_close_all'
        : '/api/commands/emergency_stop'
      // F-025 (2026-08-16)：Kill Switch 是全站唯一无超时兜底的资金请求 —— 后端一键全平
      // 逐标的平仓可能远超 10s, 前端挂"执行中..."无限等待会错过人工处置窗口。30s 中止。
      const res = await fetch(apiUrl(endpoint), {
        method: 'POST',
        headers: await authHeaders(true),
        credentials: 'include',
        signal: AbortSignal.timeout(30_000),
      })
      // R40-01：紧急停止操作如果遇到 session 过期，立刻踢登，不再吞掉 401 为通用 error
      if (await handleAuthError(res)) { setStep('confirm'); return }
      if (!res.ok) {
        // F-024 (2026-08-16)：403 等失败时后端返回 JSON {"detail": ...}, 直接 throw res.text()
        // 会把原始 JSON 串怼到用户脸上 —— 解析出 detail 给人话, 非 JSON 按原文展示。
        // 债-52 (#5474 复核)：一键全平部分失败现为 503 + detail={message, report}(对象) ——
        // 旧代码只认 string 形态，对象会整坨原始 JSON 怼到 toast；report 形态走人话文案。
        const raw = await res.text()
        let parsed: { detail?: unknown } | null = null
        try {
          parsed = JSON.parse(raw) as { detail?: unknown } | null
        } catch { /* 响应体非 JSON 时按原文展示 */ }
        if (
          closeAll &&
          parsed &&
          typeof parsed.detail === 'object' &&
          parsed.detail !== null
        ) {
          const report = (parsed.detail as { report?: CloseAllReport }).report
          if (report && report.ok === false) {
            toast.error(buildCloseAllFailMessage(report))
            setStep('confirm')
            setCountdown(COUNTDOWN_SEC)
            return
          }
        }
        let message = raw
        if (parsed && typeof parsed.detail === 'string') message = parsed.detail
        throw new Error(message)
      }
      // F-001 (2026-08-16)：emergency_close_all 部分失败必须解析 report 逐笔核对，
      // 前端只看 HTTP 状态会误报"一键全平已执行"。债-52 (2026-09-14) 后端已改抛
      // 503 + detail.report(见上分支)；200 + ok=false 为兼容旧后端/网关的形态。
      if (closeAll) {
        const report = await res.json().catch(() => null) as CloseAllReport | null
        if (report && report.ok === false) {
          toast.error(buildCloseAllFailMessage(report))
          setStep('confirm')
          setCountdown(COUNTDOWN_SEC)
          return
        }
      }
      toast.success(
        closeAll
          ? '一键全平已执行：策略已停止、挂单已撤销、持仓已市价平仓'
          : '紧急停止已执行：所有未决订单已撤销，策略已停止',
      )
      onExecuted()
      onClose()
    } catch (e) {
      toast.error(`紧急停止失败: ${e instanceof Error ? e.message : String(e)}`)
      // 失败后回到 confirm 初始态, 让用户重新决策 (而非停在 armed 显示 "3s" 却不动)
      setStep('confirm')
      setCountdown(COUNTDOWN_SEC)
      if (countdownRef.current) {
        clearInterval(countdownRef.current)
        countdownRef.current = null
      }
    } finally {
      setPending(false)
    }
  }

  if (!open) return null

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 backdrop-blur-sm"
      role="dialog"
      aria-modal="true"
      aria-labelledby="emergency-stop-title"
      aria-describedby="emergency-stop-desc emergency-stop-consequences"
    >
      <div
        ref={dialogRef}
        className={cn(
          'mx-4 w-full max-w-md rounded-lg border-2 shadow-2xl',
          step === 'armed' && 'border-destructive bg-destructive/10',
          step === 'executing' && 'border-destructive bg-destructive/10',
          step === 'confirm' && 'border-destructive/60 bg-card',
        )}
      >
        <div className="space-y-4 p-6">
          <div className="flex items-center gap-3">
            <div className="rounded-full bg-destructive/20 p-2">
              <AlertOctagon className="h-6 w-6 text-destructive" />
            </div>
            <div>
              <h2 id="emergency-stop-title" className="text-base font-bold text-destructive">紧急停止 (Kill Switch)</h2>
              <p id="emergency-stop-desc" className="text-[11px] text-muted-foreground">此操作立即生效，已撤订单不可回滚；急停闩需管理员逐字确认原因后在线解除</p>
            </div>
          </div>

          {/* R51-01：把"执行后将"后果块挂上 id，与对话框 aria-describedby 关联，
              让 AT 在打开对话框时朗读完整动作后果（不只是"立即生效"一句话）。
              复核轮 20260929（BS-F03 配套）：副标题改写 —— 旧文案「此操作不可撤销」
              与新增的在线恢复通道（cmd_resume_trading）矛盾，且会误导操作员以为
              急停后必须重启进程；实际是「已撤订单不可回滚 + 急停闩可在线解除」。 */}
          <div
            id="emergency-stop-consequences"
            className="rounded border border-destructive/30 bg-destructive/5 p-3 text-[11px] space-y-1"
          >
            <div className="flex items-center gap-2 font-semibold text-destructive">
              <ShieldAlert className="h-3.5 w-3.5" aria-hidden="true" />
              执行后将：
            </div>
            <ul className="list-disc pl-5 space-y-0.5 text-muted-foreground">
              <li>撤销所有未决订单</li>
              <li>停止所有活跃策略</li>
              {closeAll && (
                <li className="font-semibold text-destructive">市价平掉所有持仓</li>
              )}
              <li>记录审计日志</li>
            </ul>
          </div>

          {step === 'confirm' && (
            <label className="flex cursor-pointer select-none items-center gap-2 text-[11px] text-muted-foreground">
              <input
                type="checkbox"
                checked={closeAll}
                onChange={(e) => setCloseAll(e.target.checked)}
                className="h-3.5 w-3.5 accent-destructive"
                aria-label="同时市价平掉所有持仓"
              />
              <span>
                同时<span className="font-semibold text-destructive">市价平掉所有持仓</span>
                （一键全平）
              </span>
            </label>
          )}

          {step === 'confirm' && (
            <div className="flex gap-2">
              <Button variant="outline" className="flex-1 h-9 text-xs" onClick={onClose}>
                取消
              </Button>
              <Button
                variant="destructive"
                className="flex-1 h-9 text-xs font-bold"
                onClick={arm}
              >
                确认执行
              </Button>
            </div>
          )}

          {step === 'armed' && (
            <div className="space-y-3">
              {/* R51-01：Kill Switch 倒计时是高紧急动态状态，role=alert 隐式 aria-live=assertive
                  + aria-atomic=true 让 NVDA/JAWS 每秒打断当前朗读，朗读 "执行紧急停止，3 秒后自动执行 / 2 秒 / 1 秒"，
                  避免 AT 用户因听不到倒计时而无法在自动执行前撤销。视觉数字仍由下方 tabular-nums span 呈现，
                  这里 sr-only 仅供屏幕阅读器。 */}
              <div role="alert" aria-live="assertive" aria-atomic="true" className="sr-only">
                {`紧急停止已激活，${countdown} 秒后自动执行，按 Escape 键或点击撤销按钮可取消`}
              </div>
              <div className="flex items-center justify-center gap-2">
                <Clock className="h-5 w-5 animate-pulse text-destructive" aria-hidden="true" />
                <span
                  className="font-mono text-2xl font-bold tabular-nums text-destructive"
                  aria-hidden="true"
                >
                  {countdown}s
                </span>
              </div>
              <div
                className="h-2 overflow-hidden rounded-full bg-muted"
                role="progressbar"
                aria-label="紧急停止倒计时"
                aria-valuemin={0}
                aria-valuemax={COUNTDOWN_SEC}
                aria-valuenow={countdown}
                aria-valuetext={`${countdown} 秒`}
              >
                <div
                  className="h-full bg-destructive transition-all duration-1000 ease-linear"
                  style={{ width: `${(countdown / COUNTDOWN_SEC) * 100}%` }}
                />
              </div>
              <p className="text-center text-[10px] text-muted-foreground">
                倒计时结束后自动执行，或点击下方按钮立即执行
              </p>
              <div className="flex gap-2">
                <Button variant="outline" className="flex-1 h-9 text-xs" onClick={cancelArm}>
                  撤销
                </Button>
                <Button
                  variant="destructive"
                  className="flex-1 h-9 text-xs font-bold"
                  onClick={() => {
                    if (countdownRef.current) {
                      clearInterval(countdownRef.current)
                      countdownRef.current = null
                    }
                    void execute()
                  }}
                  disabled={pending}
                >
                  立即执行
                </Button>
              </div>
            </div>
          )}

          {step === 'executing' && (
            // R51-01：执行中状态 role=status + aria-live=polite + aria-busy=true，AT 朗读"紧急停止执行中"，
            // 同时告知 AT 当前为忙状态（避免屏幕阅读器尝试与 dialog 内部其它元素交互）。
            <div
              className="flex items-center justify-center gap-2 py-4"
              role="status"
              aria-live="polite"
              aria-busy="true"
            >
              <div
                className="h-5 w-5 animate-spin rounded-full border-2 border-destructive border-t-transparent"
                aria-hidden="true"
              />
              <span className="text-sm font-semibold text-destructive">执行中...</span>
            </div>
          )}
        </div>
      </div>
    </div>
  )
}
