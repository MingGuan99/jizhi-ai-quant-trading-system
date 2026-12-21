import type { Meta, StoryObj } from '@storybook/react-vite'
import { Button } from './button'

const meta: Meta<typeof Button> = {
  title: 'UI/Button',
  component: Button,
  args: { children: '按钮' },
  argTypes: {
    variant: { control: 'select', options: ['default', 'outline', 'ghost', 'destructive', 'up', 'down'] },
    size: { control: 'select', options: ['default', 'sm', 'lg', 'icon'] },
    disabled: { control: 'boolean' },
  },
}

export default meta

type Story = StoryObj<typeof Button>

export const Default: Story = {}
export const Outline: Story = { args: { variant: 'outline' } }
export const Up: Story = { args: { variant: 'up', children: '买入' } }
export const Down: Story = { args: { variant: 'down', children: '卖出' } }
export const Destructive: Story = { args: { variant: 'destructive', children: '紧急停止' } }
