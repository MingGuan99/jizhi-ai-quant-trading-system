/**
 * 告警 kind 注册表（R11-B-4, 2026-09-23）。
 *
 * 背景：`/api/monitor/alerts` 只回传 `level / title / message / timestamp / id`
 * （见 `web_monitor/ws_manager.py::AlertManager._create_alert_inner`），没有类别字段；
 * 而 `my_trader_pkg/adapters/alert_notifier.py::send_alert` 侧是有 `category` 的。
 * 在告警载荷补齐 `category` 之前，前端按**标题前缀**识别非系统类告警。
 *
 * 前缀是**跨端契约常量**：后端同名字面量在
 * `my_trader_pkg/reconciliation/eod_reconciliation.py::CORPORATE_ACTION_ALERT_MARKER`
 * （后端有单测钉死该串）—— 改名必须两端同步，否则角标静默消失。
 */

export type AlertKind = 'corporate_action'

export interface AlertKindMeta {
  kind: AlertKind
  /** 角标文案 */
  label: string
  /** 角标配色（与 AlertsView 现有 severity 角标同风格） */
  className: string
}

/** 公司行为（分红送转 / 配股 / 转股）事件的标题前缀，与后端常量逐字一致。 */
export const CORPORATE_ACTION_ALERT_MARKER = '【公司行为】'

const CORPORATE_ACTION_META: AlertKindMeta = {
  kind: 'corporate_action',
  label: '公司行为',
  className: 'bg-violet-500/15 text-violet-600 dark:text-violet-400',
}

/** 注册表：`{ 前缀 → kind 元数据 }`，按顺序首个命中即返回。 */
export const ALERT_KIND_REGISTRY: ReadonlyArray<{ prefix: string; meta: AlertKindMeta }> = [
  { prefix: CORPORATE_ACTION_ALERT_MARKER, meta: CORPORATE_ACTION_META },
]

/**
 * 按标题判定告警 kind；未命中注册表返回 `null`（渲染为普通系统告警，不加角标）。
 *
 * ack/silence 等既有行为一律不受影响 —— 本函数只影响展示层。
 */
export function classifyAlertKind(title: string): AlertKindMeta | null {
  const t = String(title ?? '')
  for (const entry of ALERT_KIND_REGISTRY) {
    if (t.startsWith(entry.prefix)) return entry.meta
  }
  return null
}
