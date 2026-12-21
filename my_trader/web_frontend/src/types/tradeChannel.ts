/** REST 快照与 trade_channel_changed 广播共用的交易通道条目。 */
export interface TradeChannelOption {
  id: string
  label: string
  description: string
  requires_windows?: boolean
  is_default?: boolean
  is_available?: boolean
  unavailable_reason?: string
  /** 能否运行时切入；False 表示只能重启切换（与 is_available 分开表达）。 */
  switch_available?: boolean
  restart_required?: boolean
  /** 切到该通道需要怎样重启（例：需以纸交易模式重启引擎（--paper-real））。 */
  restart_hint?: string
  /** rc8 没有公开动态 routing backend 时只能重启切换。 */
  restart_only?: boolean
  restart_reason?: string
}

export interface VenueRoutingCapability {
  schema_version?: string
  available: boolean
  runtime_switch_available?: boolean
  restart_only: boolean
  mode?: 'runtime' | 'restart_only' | string
  reason?: string
  restart_hint?: string
  backend?: { data?: boolean; exec?: boolean }
}

/** 同一后端快照载荷；部分字段仅 GET 对账或 POST 切换时携带。 */
export interface TradeChannelSnapshot {
  active_channel: string
  active_is_available?: boolean
  active_unavailable_reason?: string
  level1_whole_subscribed: boolean
  available_channels?: TradeChannelOption[]
  /** 引擎实际路由与 Web 持久化配置的对账结果。 */
  engine_active_channel?: string
  channel_diverged?: boolean
  /** 部分标的重订阅失败等切换告警。 */
  warnings?: string[]
  /** Engine 公开 venue routing backend 能力。 */
  venue_routing_capability?: VenueRoutingCapability
  routing_capability?: VenueRoutingCapability
  restart_only?: boolean
  runtime_switch_available?: boolean
  restart_reason?: string
  /** 引擎级：能否运行时切入别的通道；不代表激活通道不可用。 */
  switch_available?: boolean
  active_switch_available?: boolean
}
