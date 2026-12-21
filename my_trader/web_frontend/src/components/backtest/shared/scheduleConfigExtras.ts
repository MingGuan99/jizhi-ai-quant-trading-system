/**
 * Q-P2-1: 从 seed BacktestJob 提取定时任务需透传的高级配置字段。
 * 与 web_monitor/routers/backtest_schedule.py 执行路径已支持字段对齐。
 * BUG-BT-F802 (R8 2026-08-19): 补齐后端 job dict 持久化的五高级字段
 * (fill_price_mode/adjust_mode/data_period/exec_algorithms/per_venue_configs，
 * 与 exportSnapshot v3 / I1-021 同族) —— 旧清单缺失时 seed 为 next_open/前复权等
 * 非默认口径的定时任务回落默认口径，定时跑与 seed 任务配置漂移。
 * GAP-08：条件单、仓位和额外 venue 也必须随 seed 任务进入定时执行。
 */
import type { BacktestJob } from '@/types/backtest'

const EXTRA_KEYS = [
  'venue_config',
  'fill_model',
  'latency_model',
  'data_type',
  'data_source',
  'universe',
  'strategies',
  // BUG-BT-F802 五高级字段
  'fill_price_mode',
  'adjust_mode',
  'data_period',
  'exec_algorithms',
  'per_venue_configs',
  // GAP-08 高级 NT Engine 装配字段
  'conditional_orders',
  'sizing_method',
  'sizing_params',
  'extra_venues',
] as const

export type ScheduleConfigExtraKey = (typeof EXTRA_KEYS)[number]

/** 仅拷贝 seed 上已存在且非空的高级字段 */
export function extractScheduleConfigExtras(
  seed: BacktestJob | null | undefined,
): Record<string, unknown> {
  if (!seed) return {}
  const out: Record<string, unknown> = {}
  for (const key of EXTRA_KEYS) {
    const val = seed[key]
    if (val === undefined || val === null) continue
    if (typeof val === 'string' && val.trim() === '') continue
    out[key] = val
  }
  return out
}
