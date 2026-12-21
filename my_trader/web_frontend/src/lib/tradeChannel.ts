/** 已冻结、不得出现在通道切换页的通道 id. */
export const FROZEN_TRADE_CHANNEL_IDS: ReadonlySet<string> = new Set(['huaxin'])

const FALLBACK_TRADE_CHANNEL = 'xtquant_miniqmt'

export function isFrozenTradeChannel(id: string | null | undefined): boolean {
  return !!id && FROZEN_TRADE_CHANNEL_IDS.has(id)
}

/** 从切换列表剔除冻结通道（华鑫柜台已冻结）. */
export function withoutFrozenTradeChannels<T extends { id: string }>(
  channels: readonly T[] | null | undefined,
): T[] {
  if (!channels?.length) return []
  return channels.filter((c) => !FROZEN_TRADE_CHANNEL_IDS.has(c.id))
}

/** 旧 localStorage / WS 若仍带着冻结通道，回落默认 MiniQMT. */
export function resolveTradeChannelId(id: string): string {
  return isFrozenTradeChannel(id) ? FALLBACK_TRADE_CHANNEL : id
}

/**
 * F4 (2026-09-15): 后端 409 倒向分叉的 detail 是结构化 dict
 * ({message, engine_routed, engine_channel}), 直接 String() 会得到
 * "[object Object]"。此处统一解包为可读文本, 两处切换入口
 * (TradeChannelSwitcher / BottomStatusBar)共用。
 */
export function tradeChannelErrorDetail(raw: unknown): string {
  if (typeof raw === 'string') return raw
  if (raw && typeof raw === 'object' && 'message' in raw) {
    const typed = raw as {
      message?: unknown
      routing_capability?: { restart_only?: boolean; reason?: unknown }
      restart_hint?: unknown
    }
    const msg = typed.message
    const reason = typed.routing_capability?.reason
    const hint = typed.restart_hint
    if (typeof msg === 'string' && msg) {
      const detail = typed.routing_capability?.restart_only && typeof reason === 'string' && reason
        ? `${msg}；${reason}`
        : msg
      // restart-only 拒切时必须说清「重启成哪种模式」；只给引擎级 reason
      // 时用户不知道该按 MiniQMT 还是纸交易重启（2026-11-15）。
      return typeof hint === 'string' && hint ? `${detail}；${hint}` : detail
    }
  }
  return ''
}

/** 把 POST /api/trade-channel 的失败码/detail 收成用户能照做的中文. */
export function formatTradeChannelSwitchError(
  status: number,
  detail: string,
  targetId = '',
): string {
  const raw = (detail || '').trim() || `HTTP ${status}`
  if (status === 503 || raw === 'engine_unavailable') {
    return '引擎未在线或命令通道已断，无法切换通道。请等黄条「命令通道异常」消失，或重启官方启动器后再试'
  }
  if (status === 504) {
    return '引擎切换超时（命令通道可能被行情重订堵住）。请重启官方启动器后再切纸交易，不要连点'
  }
  if (/subscribe_instruments|ConnectionError|failed after \d+ attempts/i.test(raw)) {
    return '引擎命令通道异常（订阅往返失败），纸交易未切成。请等黄条消失或重启官方启动器后再试'
  }
  if (targetId === 'paper' && /未知 channel_id/.test(raw)) {
    return '引擎未装配纸交易通道。请重启官方启动器（纸交易 sidecar 随引擎启动）'
  }
  if (/not wired|未装配/.test(raw)) {
    return '引擎尚未完成通道装配，请等引擎就绪后再切纸交易'
  }
  return raw
}

/** 该通道本身是否不可用（缺依赖/未装配/未注册），区别于「需重启才能切」。 */
export function isChannelUnavailable(option: {
  is_available?: boolean
}): boolean {
  return option.is_available === false
}

/**
 * 运行时能否直接切入该通道。
 *
 * rc8 没有公开动态 venue routing backend 时引擎只能 fail-closed 报
 * ``restart_only``：所有通道都切不过去，但这只说明「需重启切换」，
 * **不**代表激活通道不可用（它正在跑）。
 */
export function isChannelSwitchBlocked(
  option: { is_available?: boolean; switch_available?: boolean },
  restartOnly: boolean,
): boolean {
  if (restartOnly) return true
  if (option.switch_available === false) return true
  return isChannelUnavailable(option)
}

/** 需重启切换时的每行短提示（长原因只留顶部横幅一处）。 */
export function channelRestartHint(option: { restart_hint?: string }): string {
  return option.restart_hint || '需重启引擎后切换'
}
