/** NT 内核只读快照契约；字段必须与诊断接口实现保持一致。 */

/** rc8 ``LiveNode`` 无该段公开读面时的降级标记（与后端 ``RC8_UNAVAILABLE_REASON`` 一致）。 */
export const RC8_UNAVAILABLE_REASON = 'rc8_unavailable' as const

export type KernelError =
  | 'engine_offline'
  | 'ipc_timeout'
  | 'ipc_error'
  | 'introspect_error'
  | null

export interface KernelComponentState {
  available: boolean
  state?: string | null
  is_running?: boolean | null
  trading_state?: string | null
  /** rc8 上该段无公开读面时的降级标记（区别于「故障」）。 */
  reason?: string | null
}

export interface KernelCacheCounts {
  available: boolean
  has_backing?: boolean
  orders_total?: number
  orders_open?: number
  orders_closed?: number
  orders_inflight?: number
  orders_emulated?: number
  positions_total?: number
  positions_open?: number
  positions_closed?: number
  instruments?: number
  accounts?: number
}

export interface KernelClientRow {
  client_id: string
  connected: boolean | null
  state?: string | null
}

export interface KernelSnapshot {
  schema_version: number
  node: {
    available: boolean
    trader_id?: string | null
    instance_id?: string | null
    machine_id?: string | null
    is_running?: boolean | null
    is_built?: boolean | null
    environment?: string | null
    /** rc8 节点生命周期态（IDLE/STARTING/RUNNING/…）。 */
    node_state?: string | null
    ts_created_ns?: number | null
    ts_started_ns?: number | null
    ts_shutdown_ns?: number | null
  }
  kernel: {
    available: boolean
    is_running?: boolean | null
    load_state?: boolean | null
    save_state?: boolean | null
  }
  components: {
    data_engine: KernelComponentState
    exec_engine: KernelComponentState
    risk_engine: KernelComponentState
    emulator: KernelComponentState
    trader: KernelComponentState
  }
  trader: {
    available: boolean
    strategy_states?: Record<string, string>
    actor_states?: Record<string, string>
    exec_algorithm_states?: Record<string, string>
  }
  cache: KernelCacheCounts
  clients: {
    available: boolean
    data: KernelClientRow[]
    exec: KernelClientRow[]
  }
  live_queues: {
    available: boolean
    data_engine: Record<string, number | null> | null
    exec_engine: Record<string, number | null> | null
    reason?: string | null
  }
  msgbus: {
    available: boolean
    topic_count?: number
    subscription_count?: number
    reason?: string | null
  }
}

export interface KernelSummary {
  available: boolean
  error: KernelError | string | null
  ts_ns: number | null
  snapshot: KernelSnapshot | null
  detail?: string
}
