import type { WfSegment, GridComboResult } from '@/types/backtest'

export interface WfJobPatch {
  segment?: WfSegment
  segments?: never
  status?: string
  progress?: number
  started_at?: number
  /** 失败原因（后端 walkforward_progress FAILED 终态广播携带，2026-08-08 接通） */
  error?: string
}

export interface GridJobPatch {
  completed?: number
  total?: number
  progress?: number
  status?: string
  latest?: GridComboResult
  /** 失败原因（后端 grid_progress FAILED 终态广播携带，2026-08-08 接通） */
  error?: string
}

export interface EquityPoint {
  time: number
  value: number
}

export interface BacktestLogEntry {
  level: 'debug' | 'info' | 'warn' | 'error'
  message: string
  timestamp: number
}

export interface SingleJobProgress {
  progress?: number
  status?: string
  started_at?: number
  equity_curve_snapshot?: EquityPoint[]
}
