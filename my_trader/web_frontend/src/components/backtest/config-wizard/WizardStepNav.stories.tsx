/**
 * 2026-08-05（better-harness 修复项）：WizardStepNav（N-P2-1 从 ConfigWizard 抽出的
 * 左侧步骤导航栏）Storybook 故事。覆盖首步 / 中途（含已完成回跳）/ 确认步全完成
 * 三种进度状态与空摘要边界，为步骤导航 UI 变更提供可视化证据。
 */
import type { Meta, StoryObj } from '@storybook/react-vite'
import { WizardStepNav } from './WizardStepNav'

/** 与 ConfigWizard 内 STEPS 同构的步骤定义 */
const STEPS = [
  { key: 'strategy', label: '策略' },
  { key: 'instrument', label: '标的' },
  { key: 'parameters', label: '参数' },
  { key: 'advanced', label: '高级' },
  { key: 'confirm', label: '确认' },
]

const SUMMARY_ROWS: Array<[string, string]> = [
  ['策略', '双均线'],
  ['标的', '600519.SH'],
  ['区间', '2024-01-01 ~ 2024-12-31'],
  ['初始资金', '1,000,000'],
  ['数据类型', 'bar'],
]

const meta: Meta<typeof WizardStepNav> = {
  title: 'Backtest/WizardStepNav',
  component: WizardStepNav,
  args: {
    steps: STEPS,
    step: 0,
    onStepSelect: () => {},
    summaryRows: SUMMARY_ROWS,
  },
  parameters: { layout: 'fullscreen' },
  /** 组件根节点为 hidden sm:flex 侧栏，装饰容器给足宽度以展示 */
  decorators: [
    (Story) => (
      <div className="h-[560px] w-60 border">
        {/* 覆盖组件自带的 sm: 断点隐藏，Storybook 画布内始终可见 */}
        <style>{'[data-testid="wizard-step-nav"]{display:flex !important}'}</style>
        <Story />
      </div>
    ),
  ],
}

export default meta

type Story = StoryObj<typeof WizardStepNav>

/** 首步（步骤 0）：无已完成步骤，「下一步」是唯一前进路径 */
export const FirstStep: Story = {}

/** 中途（步骤 2 参数）：前两步已完成可回跳，当前步高亮，后续步禁用 */
export const MidFlow: Story = {
  args: { step: 2 },
}

/** 确认步（步骤 4）：全部前置步骤完成，摘要完整 */
export const ConfirmStep: Story = {
  args: { step: 4 },
}

/** 空摘要边界：草稿尚未填写任何内容时摘要行显示占位值 */
export const EmptySummary: Story = {
  args: {
    step: 0,
    summaryRows: [
      ['策略', '未选择'],
      ['标的', '未填写'],
      ['区间', '~ '],
      ['初始资金', '0'],
      ['数据类型', 'bar'],
    ],
  },
}
