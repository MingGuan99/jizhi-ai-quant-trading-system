import type { MarketplaceTemplate } from '../shared/backtestMarketplaceApi'
import { useState, useRef, useCallback, useEffect, useMemo } from 'react'
import { Button } from '@/components/ui/button'
import { Sheet } from '@/components/ui/sheet'
import { toast } from 'sonner'
import { useAppStore } from '@/stores/app'
import { ConfigDiffDialog } from './ConfigDiffDialog'
import { WizardStepNav } from './WizardStepNav'
import { WizardStepBody } from './WizardStepBody'
import { applyStrategyDataTypeLinkage } from './dataTypeLinkage'
import { validateWizardDates } from './wizardDateValidation'
import type { BacktestDraft, BacktestSnapshotFingerprints, StrategyConfigSchema } from '../shared/types'
import type { BacktestStrategyInfo, PrecheckResponse } from '../shared/backtestDataService'

export interface ConfigWizardProps {
  draft: BacktestDraft
  onDraftChange: (d: BacktestDraft) => void
  /** C-P1-1: 返回 true 表示提交成功，向导才关闭；失败返回 false/undefined */
  onSubmit: () => boolean | void | Promise<boolean | void>
  submitting: boolean
  strategies: BacktestStrategyInfo[]
  strategiesLoading: boolean
  open: boolean
  onClose: () => void
  templates?: MarketplaceTemplate[]
  onApplyTemplate?: (templateId: string) => void
  /**
   * Stage 4 修复 (2026-07-21): 当前选中策略的配置 schema, 透传给 StepParameters
   * 渲染动态参数表单. 缺省 undefined 时 StepParameters 回退到纯 JSON textarea.
   */
  strategySchema?: StrategyConfigSchema
  /**
   * L-4 R8 修复 (2026-07-21): 一键重新运行模板 — 直接用模板 draft 提交回测,
   * 不修改当前 wizard localDraft, 由 BacktestPage 的 submitBacktestWith 实现.
   */
  onRerunTemplate?: (draft: BacktestDraft) => Promise<void>
  /**
   * A0-4 / A2-1（2026-07-24）：--bt-* 密度 CSS 变量。Sheet portal 到 document.body，
   * 不注入则向导内 var(--bt-font-*) 引用取不到值（密度档位对面板失效）。
   */
  densityVars?: React.CSSProperties
  /**
   * F-P2-3：前端预门禁。false 时禁用提交并展示旁注；后端 403 仍为真闸。
   * 缺省 true（兼容测试与既有调用）。
   */
  canSubmit?: boolean
  submitBlockedReason?: string
  /**
   * F-04 (2026-07-26 实测摩擦点): 打开向导时的初始步骤，缺省 0（策略）。
   * 克隆重跑等草稿已全预填的入口传 WIZARD_CONFIRM_STEP 直达确认页——
   * 实测克隆提交需连点 4 次「下一步」，与「一键重跑」诉求不符。
   */
  initialStep?: number
  snapshotFingerprints?: BacktestSnapshotFingerprints
}

// 合并 master (N-P2-1): 步骤定义与 master 版保持逐字一致, 以 props 传入 WizardStepNav
const STEPS = [
  { key: 'strategy', label: '策略' },
  { key: 'instrument', label: '标的' },
  { key: 'parameters', label: '参数' },
  { key: 'advanced', label: '高级' },
  { key: 'confirm', label: '确认' },
] as const

/** F-04: 确认页（最后一步）索引 —— 克隆重跑等全预填场景可直达，避免逐页点「下一步」 */
export const WIZARD_CONFIRM_STEP = STEPS.length - 1

export function ConfigWizard({
  draft,
  onDraftChange,
  onSubmit,
  submitting,
  strategies,
  strategiesLoading,
  open,
  onClose,
  templates,
  onApplyTemplate,
  strategySchema,
  onRerunTemplate,
  densityVars,
  canSubmit = true,
  submitBlockedReason,
  initialStep = 0,
  snapshotFingerprints,
}: ConfigWizardProps) {
  const [step, setStep] = useState(initialStep)
  // Stage 4 修复 (2026-07-21): 维护 localDraft, 使向导在 onDraftChange 为 mock
  // (不回写父级 state) 时仍能前进. 采用 React 19 "adjust state during render" 模式
  // (https://react.dev/reference/react/useState#storing-information-from-previous-renders)
  // 同步父级 draft, 避免 useEffect 内 setState 触发 cascading render (react-hooks/set-state-in-effect).
  const [localDraft, setLocalDraft] = useState<BacktestDraft>(draft)
  const [prevDraftRef, setPrevDraftRef] = useState<BacktestDraft>(draft)
  if (draft !== prevDraftRef) {
    setPrevDraftRef(draft)
    setLocalDraft(draft)
  }

  /** G9 (2026-07-21): 多策略并发状态 */
  const [multiMode, setMultiMode] = useState(false)
  const [multiSelected, setMultiSelected] = useState<string[]>(draft.strategies?.map((s) => s.strategy_id) ?? [])
  // I1-242 (2026-08-17 盲核): 多选状态与草稿 strategies 重同步 —— 应用含 strategies
  // 的模板/导入后 multiMode 仍为 false，UI 单策略展示但提交走多策略（新单选被静默
  // 忽略）；退出多选清空 strategies 后 multiMode 残留 true。与 localDraft 同款
  // render-adjust 模式：仅当 strategies 引用变化时按草稿重派生。
  const [prevStrategiesRef, setPrevStrategiesRef] = useState<BacktestDraft['strategies']>(draft.strategies)
  if (draft.strategies !== prevStrategiesRef) {
    const prevIds = prevStrategiesRef?.map((s) => s.strategy_id) ?? []
    setPrevStrategiesRef(draft.strategies)
    const ids = draft.strategies?.map((s) => s.strategy_id) ?? []
    setMultiSelected(ids)
    // I1-242R: 「进入多选」会以空集初始化 strategies（undefined→[]），与「退出
    // 多选残留清理」（非空→空）同为 ids.length===0 —— 前者是合法中间态，弹回会
    // 让多选入口在无预选策略时成为静默死按钮；仅后者触发 multiMode 回落。
    if (multiMode && ids.length === 0 && prevIds.length > 0) setMultiMode(false)
    if (!multiMode && ids.length >= 2) setMultiMode(true)
  }

  /**
   * L-4 R8 修复 (2026-07-21): 配置 diff 对比.
   * diffTarget 非 null 时显示与当前 localDraft 的逐字段对比对话框.
   */
  const [diffTarget, setDiffTarget] = useState<BacktestDraft | null>(null)
  /** B2：确认步预检；红态默认拦截，可「仍要提交」覆盖 */
  const [precheck, setPrecheck] = useState<PrecheckResponse | null>(null)
  const [forceSubmitDespitePrecheck, setForceSubmitDespitePrecheck] = useState(false)
  const handlePrecheckChange = useCallback((result: PrecheckResponse | null) => {
    setPrecheck(result)
    setForceSubmitDespitePrecheck(false)
  }, [])
  // R6: 免认证（authRequired=false）且非管理员的会话 —— 提交被禁时展示切换指引
  const authDisabledSession = useAppStore((s) => s.authRequired === false && s.userRole !== 'admin')
  const username = useAppStore((s) => s.username)
  const userRole = useAppStore((s) => s.userRole)

  const handleDraftChange = useCallback(
    (next: BacktestDraft) => {
      setLocalDraft(next)
      onDraftChange(next)
    },
    [onDraftChange],
  )

  /**
   * I1-035 (2026-08-17): 多选模式显式接线。
   * 旧实现入口按钮 onMultiSelectChange([]) 被 WizardStepBody 按「退出」语义处理，
   * setMultiMode(true) 无任何可达调用点 —— 多策略并发功能整体不可达。
   * 进入时若已单选某策略则预选该策略；退出时清空 draft.strategies 恢复单策略语义。
   */
  const applyMultiSelection = useCallback(
    (ids: string[]) => {
      setMultiMode(true)
      setMultiSelected(ids)
      // I1-243 (2026-08-17 盲核): toggle 只增删条目 —— 重建时保留已存在条目的
      // parameters（旧实现全部以顶层 draft.parameters 覆盖，step2 每策略编辑被抹掉）
      const prevParams = new Map((localDraft.strategies ?? []).map((s) => [s.strategy_id, s.parameters]))
      const strategiesArr = ids.map((sid) => ({
        strategy_id: sid,
        symbol: localDraft.symbol,
        parameters: prevParams.get(sid) ?? localDraft.parameters ?? '{}',
      }))
      const linked = applyStrategyDataTypeLinkage(
        multiSelected,
        ids,
        strategies,
        { ...localDraft, strategies: strategiesArr },
      )
      handleDraftChange(linked)
    },
    [multiSelected, localDraft, strategies, handleDraftChange],
  )

  const exitMultiMode = useCallback(() => {
    setMultiMode(false)
    setMultiSelected([])
    // 退出时清空草稿多策略数组并恢复 data_type 联动（残留 strategies 会让
    // 下次单策略提交仍走多策略路径）
    handleDraftChange(
      applyStrategyDataTypeLinkage(
        multiSelected,
        [],
        strategies,
        { ...localDraft, strategies: undefined },
      ),
    )
  }, [multiSelected, localDraft, strategies, handleDraftChange])

  /** I1-041: 各策略自己的 schema 映射（多策略模式按 strategy_id 取用） */
  const strategySchemas = useMemo(() => {
    const map: Record<string, StrategyConfigSchema> = {}
    for (const s of strategies) {
      if (s.schema) map[s.strategy_id] = s.schema
    }
    return map
  }, [strategies])

  const isFirst = step === 0
  const isLast = step === STEPS.length - 1

  const selectedStrategy = strategies.find((s) => s.strategy_id === localDraft.strategy_id)

  // LOW-34 修复 (2026-07-16): 步骤间校验, 必填字段为空时禁止跳到下一步/确认页.
  // Step 0 策略必选; Step 1 标的必填; Step 2 参数至少有默认 '{}'; Step 3 高级可选; Step 4 确认页无校验.
  const canProceed = useCallback((currentStep: number): boolean => {
    switch (currentStep) {
      case 0:
        // I1-245 (2026-08-17 盲核): 多选恰剩 1 个时提交会静默回退单策略路径
        // （跑 draft.strategy_id，与 UI 展示的并发选择不一致）—— 多策略并发至少 2 个
        return multiMode ? multiSelected.length >= 2 : !!localDraft.strategy_id
      case 1: {
        // 旧草稿 instrument_mode 缺省按 'single' 处理（types.ts 全 optional 兼容）
        if ((localDraft.instrument_mode ?? 'single') === 'universe') {
          // 实测后端: universe 存在时 symbol 仍必填 (extras.py A 股正则先校验);
          // universe.type/value 必填, max_size 缺省由 StepInstrument 按 100 处理
          return (
            !!localDraft.symbol.trim() &&
            !!localDraft.universe?.type &&
            !!localDraft.universe.value.trim()
          )
        }
        return !!localDraft.symbol.trim()
      }
      case 2:
        // I1-043: 日期校验纳入导航闸口（旧实现仅 StepParameters 展示红字，
        // start>end / 缺日期仍可「下一步」走到确认页）
        return localDraft.parameters.trim() !== '' && validateWizardDates(localDraft.start_date, localDraft.end_date).length === 0
      case 3:
        return true
      default:
        return true
    }
  }, [localDraft, multiMode, multiSelected.length])

  // P1-3: 键盘快捷键
  const stepRef = useRef(step)
  const openRef = useRef(open)
  const submittingRef = useRef(submitting)
  useEffect(() => {
    stepRef.current = step
    openRef.current = open
    submittingRef.current = submitting
  }, [step, open, submitting])

  const handleSubmit = useCallback(async () => {
    // F-P2-3: 非 admin 前端预门禁（后端 403 仍为真闸）
    if (!canSubmit) {
      toast.error(submitBlockedReason ?? '无权提交回测')
      return
    }
    // B2 热修：红态默认拦截非法输入（日期/标的）；允许用户二次确认强制提交，
    // 避免 catalog 预检与运行期 xtquant/合成链路脱钩时把主路径卡死。
    if (precheck && precheck.level === 'red' && !forceSubmitDespitePrecheck) {
      toast.error('数据预检未通过。若确认运行期数据源可用，可点「仍要提交」')
      return
    }
    const ok = await onSubmit()
    // C-P1-1: 仅成功关闭；显式 false 或校验早退（undefined 且未抛错）均不关
    if (ok === true) onClose()
  }, [onSubmit, onClose, precheck, forceSubmitDespitePrecheck, canSubmit, submitBlockedReason])

  // 打开向导时重置到入口步，避免上次停在中间步造成「跳步」错觉；
  // F-04: 入口步可经 initialStep 指定（克隆重跑等全预填场景直达确认页）
  useEffect(() => {
    if (open) {
      setStep(initialStep)
      setPrecheck(null)
      setForceSubmitDespitePrecheck(false)
    }
  }, [open, initialStep])

  useEffect(() => {
    if (!open) return
    function onKey(e: KeyboardEvent) {
      const target = e.target as HTMLElement
      const tag = target.tagName
      // 事件直接派发在 document 上时（如测试/程序化触发）无 getAttribute
      const role = typeof target.getAttribute === 'function' ? target.getAttribute('role') : null
      const isEditable =
        tag === 'TEXTAREA'
        || tag === 'INPUT'
        || tag === 'SELECT'
        || tag === 'BUTTON'
        || tag === 'A'
        || role === 'button'
      if (e.key === 'Escape') {
        // I1-052: diff 对话框打开时让对话框自己响应 Escape，向导不再叠加关闭
        // （旧实现同按 Escape 双层全关，用户只想关 diff 却丢了整个向导上下文）
        if (diffTarget) return
        e.preventDefault()
        onClose()
      } else if (
        // I1-038: Ctrl/Cmd+Enter 全局提交（兑现提交按钮声明的 aria-keyshortcuts，
        // 输入框内也可触发）；裸 Enter 不再劫持 INPUT/SELECT 的原生行为
        e.key === 'Enter'
        && (e.ctrlKey || e.metaKey)
        && tag !== 'TEXTAREA'
        && tag !== 'BUTTON'
        && tag !== 'A'
        && role !== 'button'
      ) {
        // I1-244 (2026-08-17 盲核): diff 对话框打开时挂起 Enter 提交 —— Dialog 无
        // 焦点陷阱，点击对比表后 activeElement=body，Enter 会在 diff 还开着时
        // 提交真实回测任务
        if (diffTarget) return
        e.preventDefault()
        if (stepRef.current === STEPS.length - 1 && !submittingRef.current) {
          void handleSubmit()
        }
      } else if (e.key === 'Enter' && !isEditable) {
        // 不在输入类控件内响应 Enter：
        // - textarea：多行编辑冲突
        // - input/select：原生行为（确认日期选择/提交输入）不应被劫持触发跳步/提交
        // - button/a：原生激活会与本处理器叠加重进（录屏复现为 1→4 跳步）
        // I1-244: diff 打开时同样挂起（防止误跳步）
        if (diffTarget) return
        e.preventDefault()
        const s = stepRef.current
        if (s === STEPS.length - 1) {
          if (!submittingRef.current) void handleSubmit()
        } else if (canProceed(s)) {
          setStep((prev) => prev + 1)
        }
      }
    }
    document.addEventListener('keydown', onKey)
    return () => document.removeEventListener('keydown', onKey)
  }, [open, onClose, handleSubmit, canProceed, diffTarget])

  /* A2-1（2026-07-24）：向导由 640px 居中弹窗升级为右侧宽 Drawer 工作台
     （方案文档 §四-A2-1）。左侧步骤导航常驻可点（已完成步骤可回跳）+ 实时配置摘要；
     右侧步骤内容独立滚动；底栏导航固定 —— A0 的「按钮永远可见可点」不变式保持。 */
  const summaryRows: Array<[string, string]> = [
    [
      '策略',
      multiMode
        ? `${multiSelected.length} 个（并发）`
        : selectedStrategy?.strategy_name || localDraft.strategy_id || '未选择',
    ],
    [
      '标的',
      (localDraft.instrument_mode ?? 'single') === 'universe'
        ? `标的池 ${localDraft.universe?.value || '未配置'}`
        : localDraft.symbol || '未填写',
    ],
    ['区间', `${localDraft.start_date} ~ ${localDraft.end_date}`],
    // I1-039: 旧模板/导入 JSON 可缺 initial_capital，裸 toLocaleString 会 TypeError 白屏
    ['初始资金', (localDraft.initial_capital ?? 0).toLocaleString('en-US')],
    ['数据类型', localDraft.data_type ?? 'bar'],
  ]

  // N-P2-1（2026-08-04）：左侧步骤导航 + 实时配置摘要抽为 WizardStepNav 子组件
  // （行数棘轮修复，ComparisonView / ScheduleCreateForm 同模式先例）
  const stepNav = (
    <WizardStepNav
      steps={STEPS}
      step={step}
      onStepSelect={(i) => setStep(i)}
      summaryRows={summaryRows}
    />
  )

  /* 原内联左栏导航/摘要已抽入 WizardStepNav (wizard-step-nav / wizard-summary
     testid 保留), 见 config-wizard/WizardStepNav.tsx —— PR-4 行数棘轮瘦身 */

  const navigation = (
    <div className="flex items-center justify-between">
      <Button
        variant="outline"
        onClick={() => setStep((s) => s - 1)}
        disabled={isFirst}
      >
        上一步
      </Button>

      {isLast ? (
        <div className="flex flex-col items-end gap-1">
          <div className="flex items-center gap-2">
            {precheck?.level === 'red' && !forceSubmitDespitePrecheck && (
              <Button
                type="button"
                variant="outline"
                data-testid="config-wizard-force-submit"
                onClick={() => setForceSubmitDespitePrecheck(true)}
              >
                仍要提交
              </Button>
            )}
            <Button
              data-testid="config-wizard-submit"
              onClick={() => { void handleSubmit() }}
              disabled={
                !canSubmit
                || submitting
                || (precheck?.level === 'red' && !forceSubmitDespitePrecheck)
              }
              title={!canSubmit ? (submitBlockedReason ?? '无权提交') : undefined}
              aria-keyshortcuts="Control+Enter"
            >
              {submitting ? '提交中...' : '提交'}
              {/* kbd 仅视觉提示, aria-hidden 避免渗入 accessible name (快捷键语义由 aria-keyshortcuts 传达) */}
              <kbd aria-hidden="true" className="ml-2 rounded border bg-muted/50 px-1.5 py-0.5 text-xs font-mono">Ctrl+Enter</kbd>
            </Button>
          </div>
          {!canSubmit && submitBlockedReason && (
            <div className="flex flex-col items-end gap-0.5">
              <p className="text-[var(--bt-font-xs)] text-muted-foreground" data-testid="config-wizard-submit-blocked">
                {submitBlockedReason}
              </p>
              {/* R6/F-05 (2026-07-25 实测): 免认证 dev 会话角色固定 viewer，提交主 CTA 被预
                  门禁禁用且原本只有一句原因 —— 补上可执行的切换指引，避免用户卡死 */}
              {authDisabledSession && (
                <p className="text-[var(--bt-font-xs)] text-muted-foreground" data-testid="config-wizard-submit-auth-hint">
                  当前为免认证会话（{username} · {userRole}）：请开启后端鉴权（MT_WEB_REQUIRE_AUTH=true）后以管理员账号登录再提交。
                </p>
              )}
            </div>
          )}
        </div>
      ) : (
        <Button
          disabled={!canProceed(step)}
          onClick={() => setStep((s) => s + 1)}
          aria-keyshortcuts="Enter"
        >
          下一步
          {/* AC-R3 修复 (2026-07-22): 快捷键 hint 为装饰性, aria-hidden 避免污染按钮可访问名 */}
          <kbd aria-hidden="true" className="ml-2 rounded border bg-muted/50 px-1.5 py-0.5 text-xs font-mono">Enter</kbd>
        </Button>
      )}
    </div>
  )

  return (
    <Sheet
      open={open}
      onClose={() => {
        // I1-052: diff 对话框打开时挂起 Sheet 的 Escape/背景关闭（用户只想关 diff）
        if (diffTarget) return
        onClose()
      }}
      side="right"
      title="新建回测"
      className="w-[min(960px,100vw)]"
      bodyClassName="p-0 overflow-hidden"
      style={densityVars}
      footer={(
        <div data-testid="wizard-footer">
          {navigation}
        </div>
      )}
    >
      <div className="flex h-full min-h-0 flex-1 overflow-hidden" data-testid="config-wizard-workbench">
        {stepNav}
        <div data-testid="wizard-body" className="min-h-0 flex-1 overflow-y-auto p-4">
          {/* 移动端（无左栏时）的当前步指示 */}
          <div className="mb-3 text-xs font-medium text-muted-foreground sm:hidden" aria-hidden="true">
            步骤 {step + 1}/{STEPS.length}：{STEPS[step].label}
          </div>
          {/* Step content（N-P2-1 2026-08-06: step 0-4 内容渲染抽至 WizardStepBody，行数棘轮） */}
          <WizardStepBody
            step={step}
            draft={localDraft}
            onDraftChange={handleDraftChange}
            strategies={strategies}
            strategiesLoading={strategiesLoading}
            templates={templates}
            onApplyTemplate={onApplyTemplate}
            strategySchema={strategySchema}
            strategySchemas={strategySchemas}
            onRerunTemplate={onRerunTemplate}
            onDiffTemplate={(templateDraft) => setDiffTarget(templateDraft)}
            multiMode={multiMode}
            multiSelected={multiSelected}
            onMultiSelectChange={applyMultiSelection}
            onEnterMultiMode={() => {
              // 预选当前已单选的策略，避免进入多选后一切从零开始
              applyMultiSelection(localDraft.strategy_id ? [localDraft.strategy_id] : [])
            }}
            onExitMultiMode={exitMultiMode}
            onPrecheckChange={handlePrecheckChange}
            strategyName={selectedStrategy?.strategy_name}
            snapshotFingerprints={snapshotFingerprints}
          />
        </div>
      </div>

      {/* L-4 R8 修复 (2026-07-21): 配置 diff 对比对话框 */}
      {diffTarget && (
        <ConfigDiffDialog
          current={localDraft}
          template={diffTarget}
          onClose={() => setDiffTarget(null)}
          onApply={() => {
            handleDraftChange(diffTarget)
            setDiffTarget(null)
            toast.success('已应用模板配置')
          }}
        />
      )}
    </Sheet>
  )
}
