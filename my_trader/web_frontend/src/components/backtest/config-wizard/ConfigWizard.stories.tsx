/**
 * 2026-08-05（better-harness 修复项）：重构后的 ConfigWizard（Sheet Drawer 工作台）
 * 主流程 Storybook 故事。覆盖五个步骤（策略 → 标的 → 参数 → 高级 → 确认）
 * 与提交门禁边界态（canSubmit=false / 策略加载中），使 UI 变更伴随可视化证据。
 *
 * ConfigWizard 的 draft 由父级控制，故事用有状态外壳（WizardHarness）承载，
 * 与 coverage80.interactions.test.tsx 的 harness 同模式。
 */
import { useState } from 'react'
import type { Meta, StoryObj } from '@storybook/react-vite'
import { ConfigWizard, WIZARD_CONFIRM_STEP } from './ConfigWizard'
import type { BacktestDraft, StrategyConfigSchema } from '../shared/types'
import type { BacktestStrategyInfo } from '../shared/backtestDataService'

const STRATEGIES: BacktestStrategyInfo[] = [
  {
    strategy_id: 'dual_ma',
    strategy_name: '双均线',
    category: '趋势',
    description: '快慢均线交叉进出',
    has_schema: true,
  },
  {
    strategy_id: 'rsi_revert',
    strategy_name: 'RSI 回归',
    category: '均值回归',
    description: 'RSI 超买超卖反转',
  },
  { strategy_id: 'tick_momentum', strategy_name: 'Tick 动量', category: '高频' },
]

const DUAL_MA_SCHEMA: StrategyConfigSchema = {
  fields: [
    { name: 'fast_period', type: 'int', default: 5, min: 2, max: 60, step: 1 },
    { name: 'slow_period', type: 'int', default: 20, min: 5, max: 240, step: 1 },
    { name: 'stop_loss_pct', type: 'float', default: 0.03, min: 0, max: 0.2, step: 0.005 },
  ],
}

const TEMPLATES = [
  { template_id: 'tpl-1', name: '茅台全年回测', description: '600519.SH 2024 全年双均线' },
]

function makeDraft(overrides: Partial<BacktestDraft> = {}): BacktestDraft {
  return {
    strategy_id: 'dual_ma',
    symbol: '600519.SH',
    start_date: '2024-01-01',
    end_date: '2024-12-31',
    initial_capital: 1_000_000,
    parameters: '{"fast_period": 5, "slow_period": 20}',
    oms_type: 'NETTING',
    account_type: 'CASH',
    book_type: 'L1_MBP',
    currency: 'CNY',
    ...overrides,
  }
}

interface HarnessProps {
  initialDraft?: BacktestDraft
  initialStep?: number
  strategies?: BacktestStrategyInfo[]
  strategiesLoading?: boolean
  strategySchema?: StrategyConfigSchema
  canSubmit?: boolean
  submitBlockedReason?: string
  submitting?: boolean
}

/** 有状态外壳：draft 受控回写，向导内部 localDraft 与父级同步 */
function WizardHarness({
  initialDraft,
  initialStep,
  strategies = STRATEGIES,
  strategiesLoading = false,
  strategySchema,
  canSubmit,
  submitBlockedReason,
  submitting = false,
}: HarnessProps) {
  const [draft, setDraft] = useState<BacktestDraft>(initialDraft ?? makeDraft())
  return (
    <ConfigWizard
      draft={draft}
      onDraftChange={setDraft}
      onSubmit={() => true}
      submitting={submitting}
      strategies={strategies}
      strategiesLoading={strategiesLoading}
      open
      onClose={() => {}}
      templates={TEMPLATES}
      strategySchema={strategySchema}
      canSubmit={canSubmit}
      submitBlockedReason={submitBlockedReason}
      initialStep={initialStep}
    />
  )
}

const meta: Meta = {
  title: 'Backtest/ConfigWizard',
  component: ConfigWizard,
  parameters: { layout: 'fullscreen' },
}

export default meta

type Story = StoryObj

/** 步骤 1/5 策略选择（默认入口）：策略卡片 + 配置模板区 */
export const StepStrategy: Story = {
  render: () => <WizardHarness />,
}

/** 步骤 1/5 策略加载中骨架态 */
export const StepStrategyLoading: Story = {
  render: () => <WizardHarness strategies={[]} strategiesLoading />,
}

/** 步骤 2/5 标的：单标的 / Universe 标的池切换 */
export const StepInstrument: Story = {
  render: () => <WizardHarness initialStep={1} />,
}

/** 步骤 3/5 参数：带策略 schema 的动态参数表单 */
export const StepParameters: Story = {
  render: () => <WizardHarness initialStep={2} strategySchema={DUAL_MA_SCHEMA} />,
}

/** 步骤 4/5 高级：OMS/账户/费用/数据类型等可选项 */
export const StepAdvanced: Story = {
  render: () => <WizardHarness initialStep={3} />,
}

/** 步骤 5/5 确认：配置汇总 + 数据预检面板（F-04 直达确认页入口） */
export const StepConfirm: Story = {
  render: () => <WizardHarness initialStep={WIZARD_CONFIRM_STEP} />,
}

/** 步骤 5/5 确认 + 提交门禁禁用（F-P2-3 前端预门禁旁注） */
export const StepConfirmSubmitBlocked: Story = {
  render: () => (
    <WizardHarness
      initialStep={WIZARD_CONFIRM_STEP}
      canSubmit={false}
      submitBlockedReason="当前角色（viewer）无权提交回测，请联系管理员"
    />
  ),
}

/** 步骤 5/5 确认 + 提交中状态 */
export const StepConfirmSubmitting: Story = {
  render: () => <WizardHarness initialStep={WIZARD_CONFIRM_STEP} submitting />,
}
