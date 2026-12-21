"""IPC + WebSocket wire schema 单一真源

设计原则
--------
- 本文件定义所有线上协议字段名.后端 dataclass（``web_monitor/schemas.py``）与
  前端 TS interface（``web_frontend/src/types/index.ts``）的字段名**必须**与本文件
  的 wire-format 名一致；CI 阶段会有 schema 对比脚本（``scripts/check_wire_schema.py``）.
- ``ipc_bridge.WebIPCBridge._ingest_*`` 与 ``schemas.*Snapshot.to_dict`` 都从本文件
  读取字段集合，避免一边加一个新字段、另一边漏改.

字段类别
--------
``QUOTE_WIRE_FIELDS``  / ``POSITION_WIRE_FIELDS`` / ``ORDER_WIRE_FIELDS`` /
``STRATEGY_WIRE_FIELDS`` —— 每个 ``frozenset[str]``.

新增字段流程
------------
1. 在本文件相应集合里加字段名
2. 在 ``web_monitor/schemas.py`` 的对应 dataclass 加字段（字段名 = wire name）
3. 在 ``web_frontend/src/types/index.ts`` 同步加
4. ``pytest tests/test_wire_schema.py`` 必须通过

废弃字段流程
------------
1. 在本文件 ``DEPRECATED_*`` 集合里登记 + 注释里写下下线时间
2. ``to_dict`` 仍发；``ingest`` 加 fallback；TS interface 标 ``@deprecated``
3. 一个发布周期后从所有四处删除

命令字面量命名约定
-----------------
全部 ``CMD_*`` 常量的字面量(``str`` 值)分两组共存：

- **新增命令必须带 ``cmd_`` 前缀**(例: ``cmd_close_position`` / ``cmd_strategy_start``).
  ``scripts/check_wire_schema.py`` 的 ``check_cmd_naming_convention`` 在 CI 拦截违反.
- **历史命令不带 ``cmd_`` 前缀**(``CMD_SIMPLE_CONDITIONAL_*`` / ``CMD_REVERSE_REPO_*`` /
  ``CMD_IPO_*`` / ``CMD_OVERNIGHT_*`` / ``CMD_AFTER_HOURS_*`` / ``CMD_FUNDS_*`` /
  历史白名单在 lint 脚本的 ``HISTORICAL_NO_PREFIX_CMDS`` 集合, 仅追加不删除.

为什么不强行统一: 详见
``docs/architecture/wire_schema_naming_cleanup_assessment.md`` (PR #240) 的全量评估.
简要原因 — 改字面量需要 alias 表保活 6 个月 + handler audit 层 ~115 处同步修改 +
WORM 7 年保留期内双字面量历史断层, 综合成本远大于审美收益. 待未来 ``PROTOCOL_VERSION``
升级时再捆绑处理.

handler 内 ``self.audit(...)`` 字面量是另一个独立漂移层 (~115 处, 部分带前缀如
``cmd_submit_order``, 部分脱前缀如 ``close_position``), 不在本约定范围内 — 想统一
需独立议题, 因为涉及 commands.log 历史可读性.
"""

from __future__ import annotations

# -- IPC 协议版本 ────────────────────────────────────────────────────
# 每当日志/命令 schema 有非兼容变更时递增.
# messages.py 的 IPC_PROTOCOL_VERSION 与 COMPATIBLE_PROTOCOL_VERSIONS
# 从此处派生，保持单一真源.
PROTOCOL_VERSION: int = 5
MIN_PEER_VERSION: int = 4  # Engine 最低接受的 Web 端版本

# -- 帧线格式版本 ────────────────────────────────────────────────────
# 描述帧的二进制布局（帧头/帧尾结构），与应用层 PROTOCOL_VERSION 独立.
# 递增条件：帧头/帧尾字段变更（如新增版本号字节、CRC32 校验和）.
#   v1: 4B 长度前缀 + payload（历史格式，无帧头版本号、无校验和）
#   v2: 1B WIRE_VERSION + 4B 长度前缀 + payload + 4B CRC32 校验和
WIRE_VERSION: int = 2
MIN_COMPATIBLE_WIRE_VERSION: int = 2  # 最低兼容帧格式版本

# 版本变更日志（供人类阅读）
VERSION_HISTORY: dict[int, str] = {
    1: "初始版本（广播/命令分离，JSON 线协议）",
    2: "增加审计日志（commands.log），commands 消息增加 cmd_id/timestamp 字段",
    3: "增加幂等缓存（每 cmd_id 结果缓存 300s，飞行中占位 15s），增加 idle_heartbeat topic",
    4: "完整化 JSON Schema：所有消息增加 version 字段、消息类型枚举、严格校验字段存在性与类型",
    5: "P4 优化：IPC 协议增加 MsgPack 二进制序列化支持（与 JSON 自动协商共存）",
}

# 帧线格式版本变更日志
WIRE_VERSION_HISTORY: dict[int, str] = {
    1: "4B 长度前缀 + payload（历史格式，无帧头版本号、无校验和）",
    2: "1B 帧格式版本号 + 4B 长度前缀 + payload + 4B CRC32 校验和",
}


# ======================= 消息类型常量 =======================
# Engine → Web（事件推送）
EVT_ORDER_UPDATE: str = "order_update"
EVT_POSITION_UPDATE: str = "position_update"
EVT_STRATEGY_STATUS: str = "strategy_status"
EVT_DASHBOARD_METRICS: str = "dashboard_metrics"
EVT_SNAPSHOT_DATA: str = "snapshot_data"
# 行情通道：经过 EventBridge.publish_quote 差分 + 节流（默认 10Hz / instrument）后推送.
# 序列化默认使用 msgpack（2026-05-05 切换，比 JSON/orjson 快 3-5x + 体积小 30-50%）.
# 向后兼容：read_frame 通过首字节自动检测 msgpack/JSON 格式；
# Web Monitor 侧无需修改即可互通，也可显式设置 MT_IPC_SERIALIZATION=json 回退.
EVT_QUOTE_UPDATE: str = "quote_update"
# 服务端聚合的 1m K 线增量 (KlineBarAggregator 在 watch-list 标的的 quote_update
# 上累积). 每秒最多 1 条 / instrument 推送, 跨分钟自动滚动. 前端订阅 WS 'kline'
# 频道后用此事件直接喂 klinecharts subscribeBar, 不再依赖 frontend 本地
# ``aggregate1m`` (保留作 fallback).
EVT_KLINE_UPDATE: str = "kline_1m"
EVT_ALERT: str = "alert"
# 算法订单状态变更（每次 filled_qty / status 改变时由 AlgoExecutor 推送）
EVT_ALGO_UPDATE: str = "algo_update"
# 回测进度 / 完成
EVT_BACKTEST_UPDATE: str = "backtest_update"
# 条件单状态变更（OCO/Bracket/Trailing Stop 每次状态/价格变更推送）
# X-010 (2026-08-16): REST-only 事件 —— ipc_bridge._event_type_to_topic 无本事件
# 分支, Engine→Bridge 到达后不推 WS; 前端条件单状态经 REST 轮询/AI 工具链 IPC 获取.
EVT_CONDITIONAL_UPDATE: str = "conditional_update"
# TCA 记录（订单进入终态后由 TCAEngine 算出 IS / VWAP slippage / Eff Spread 即推）
EVT_TCA_UPDATE: str = "tca_update"
# 业绩归因快照（由 AttributionEngine 定期推送）
EVT_ATTRIBUTION_UPDATE: str = "attribution_update"
# 实时 NAV 估算快照（由 NAVActor 周期性推送）
EVT_NAV_UPDATE: str = "nav_update"
# （RD-009, 2026-09-22 退役）原 EVT_COMPLIANCE_UPDATE "compliance_update"：
# 全仓零 publish_event / 零字面量构造（仅 AI 转发白名单死成员）；合规数据
# 消费走 Web 进程内直读 risk/compliance_report（REST /api/compliance/*）。
# -- IPC 心跳：Engine 每 10s 发送，Web 侧检测超时即重连
EVT_HEARTBEAT: str = "heartbeat"
# -- Engine → Web 事件重放标记（增量重连时使用）
EVT_REPLAY: str = "replay"
EVT_REPLAY_DONE: str = "replay_done"
# -- Web → Engine 事件通道 ACK（双向可靠性：Web 确认已收到的事件序列号）
EVT_EVENTS_ACK: str = "events_ack"

# Web → Engine（请求类）
REQ_SNAPSHOT: str = "req_snapshot"
CMD_CLOSE_POSITION: str = "cmd_close_position"
CMD_REVERSE_POSITION: str = "cmd_reverse_position"
CMD_CANCEL_ORDER: str = "cmd_cancel_order"
CMD_SUBMIT_ORDER: str = "cmd_submit_order"
CMD_STRATEGY_START: str = "cmd_strategy_start"
CMD_STRATEGY_STOP: str = "cmd_strategy_stop"
CMD_STRATEGY_PAUSE: str = "cmd_strategy_pause"
CMD_STRATEGY_RESUME: str = "cmd_strategy_resume"
CMD_UPDATE_PARAMS: str = "cmd_update_params"
CMD_EMERGENCY_STOP: str = "cmd_emergency_stop"
# BS-F03（业务状态专项 20260928 终局轮，用户裁决「建设」）: 急停在线恢复命令——
# 与急停同族的运维命令；权限门槛=admin + confirm_halt_reason 双闸（见 risk_handler）。
CMD_RESUME_TRADING: str = "cmd_resume_trading"

# 算法订单（TWAP/VWAP/ICEBERG/POV）— 由 AlgoExecutorActor 在 Engine 侧执行
CMD_ALGO_START: str = "cmd_algo_start"
CMD_ALGO_PAUSE: str = "cmd_algo_pause"
CMD_ALGO_RESUME: str = "cmd_algo_resume"
CMD_ALGO_STOP: str = "cmd_algo_stop"
# 撤改追单
CMD_MODIFY_ORDER: str = "cmd_modify_order"
# 回测任务
CMD_BACKTEST_RUN: str = "cmd_backtest_run"
CMD_BACKTEST_CANCEL: str = "cmd_backtest_cancel"
# 条件单（OCO/Bracket/Trailing Stop）
CMD_CONDITIONAL_CREATE_OCO: str = "cmd_conditional_create_oco"
CMD_CONDITIONAL_CREATE_BRACKET: str = "cmd_conditional_create_bracket"
CMD_CONDITIONAL_CREATE_TRAILING: str = "cmd_conditional_create_trailing"
CMD_CONDITIONAL_CANCEL: str = "cmd_conditional_cancel"
CMD_CONDITIONAL_LIST: str = "cmd_conditional_list"
# 简单条件单（PRICE_ABOVE / PRICE_BELOW / TIME_AT 触发）
CMD_SIMPLE_CONDITIONAL_CREATE: str = "simple_conditional_create"
CMD_SIMPLE_CONDITIONAL_CANCEL: str = "simple_conditional_cancel"
CMD_SIMPLE_CONDITIONAL_LIST: str = "simple_conditional_list"
# 国债逆回购
CMD_REVERSE_REPO_AUTO: str = "reverse_repo_auto"
CMD_REVERSE_REPO_BEST_RATE: str = "reverse_repo_best_rate"
# 新股申购
CMD_IPO_SUBSCRIBE: str = "ipo_subscribe"
CMD_IPO_SUBSCRIBE_ALL: str = "ipo_subscribe_all"
CMD_IPO_LIST: str = "ipo_list"
# 隔夜预埋单
CMD_OVERNIGHT_PLACE: str = "overnight_place"
CMD_OVERNIGHT_CANCEL: str = "overnight_cancel"
CMD_OVERNIGHT_LIST: str = "overnight_list"
# 盘后固定价格交易（科创板/创业板 15:05-15:30）
CMD_AFTER_HOURS_PLACE: str = "after_hours_place"
CMD_AFTER_HOURS_BATCH: str = "after_hours_batch"
# 资金调拨（出入金 / 银证转账）
CMD_FUNDS_TRANSFER: str = "funds_transfer"
CMD_FUNDS_BALANCE: str = "funds_balance"
CMD_FUNDS_HISTORY: str = "funds_history"
# R11-B-2 / R11-B-3 (2026-09-23): 柜台侧转账流水（只读）+ 交割单导出
CMD_FUNDS_BANK_STREAM: str = "funds_bank_stream"
CMD_FUNDS_SETTLEMENT_EXPORT: str = "funds_settlement_export"

# 多账户管理
CMD_ACCOUNT_SWITCH: str = "account_switch"
CMD_ACCOUNT_LIST: str = "account_list"
EVT_ACCOUNT_STATUS: str = "account_status"

# 交易通道运行时切换（Web → Engine 通知重建 venue routing + 重新订阅）
# 当前激活通道由 trade_channel.TradeChannelManager 持久化；
# Web POST /api/trade-channel 切换后通过本命令通知 Engine 在 NT data/exec
# engine 上重新执行 register_venue_routing(SH/SZ/BJ → 新 client) + 重订阅.
CMD_TRADE_CHANNEL_SWITCH: str = "cmd_trade_channel_switch"
# 只读查询 Engine 侧 venue_router 实际激活通道（Web GET /api/trade-channel 对账用,
# 2026-08-08 通道切换审计 F3: engine 启动 fallback 分歧透出, 见
# docs/audit-archive/batch-20260930/channel_switch_audit_fix_20260808.md §4）
CMD_TRADE_CHANNEL_STATUS: str = "cmd_trade_channel_status"

# Pre-Trade 守卫聚合查询（Web /api/risk/guards 经此透传到 Engine 内部状态）
CMD_RISK_GUARDS_STATUS: str = "cmd_risk_guards_status"
# 风控规则定义只读查询（Web /api/risk/rules 经此透传；规则权威态在 Engine 的
# RiskRuleEngine 单例，web 进程直读 configs/risk_rules.json 会与已加载/启用态漂移）
CMD_RISK_RULES: str = "cmd_risk_rules"
# （RD-009, 2026-09-22 退役）原 CMD_COMPLIANCE_STATUS "cmd_compliance_status"：
# Web 全路由零 dispatch（47 行死通道）；实际合规数据消费走 Web 进程内直读
# risk/compliance_report（/compliance/generate、/compliance/list），非 IPC 透传。
# LRM 流动性查询透传（Web /api/liquidity/* 三端点经此查 Engine 真实实例）
CMD_LIQUIDITY_QUERY: str = "cmd_liquidity_query"
# 基础设施健康聚合查询（Web /api/infra/health 经此透传 quote_degradation / vpn 状态）
CMD_INFRA_HEALTH: str = "cmd_infra_health"
# NT 内核只读快照（Web /api/diagnostics/summary.kernel，禁止写字段）
CMD_KERNEL_SNAPSHOT: str = "cmd_kernel_snapshot"
# FOF/MOM 管理（多策略资金分配、绩效追踪、再平衡）
CMD_FOF_REBALANCE: str = "cmd_fof_rebalance"
CMD_FOF_SNAPSHOT: str = "cmd_fof_snapshot"
CMD_FOF_RISK: str = "cmd_fof_risk"
CMD_FOF_REPORT: str = "cmd_fof_report"
CMD_FOF_STRATEGIES: str = "cmd_fof_strategies"
CMD_FOF_PERFORMANCE: str = "cmd_fof_performance"
CMD_FOF_CAPITAL_FLOW: str = "cmd_fof_capital_flow"

# 策略市场（模板浏览 / 一键部署 / 实例管理）
CMD_MARKETPLACE_LIST_TEMPLATES: str = "marketplace_list_templates"
CMD_MARKETPLACE_GET_TEMPLATE: str = "marketplace_get_template"
CMD_MARKETPLACE_DEPLOY: str = "marketplace_deploy"
CMD_MARKETPLACE_LIST_INSTANCES: str = "marketplace_list_instances"
CMD_MARKETPLACE_CONTROL: str = "marketplace_control"
CMD_MARKETPLACE_GET_CATEGORIES: str = "marketplace_get_categories"
CMD_MARKETPLACE_GET_TAGS: str = "marketplace_get_tags"


# ──────────────────────────────────────────────────────────────────────────
# HFT Engine ↔ Strategy Worker 双进程协议
# ──────────────────────────────────────────────────────────────────────────

# HFT → Worker（事件推送）
EVT_BAR_FEED: str = "bar_feed"
EVT_QUOTE_FEED: str = "quote_feed"
EVT_POSITION_SYNC: str = "position_sync"
EVT_ORDER_RESULT: str = "order_result"
EVT_ACCOUNT_BALANCE: str = "account_balance"
EVT_INSTRUMENT_META: str = "instrument_meta"

# Worker → HFT（请求 / 命令）
# （RD-011, 2026-09-22 退役）原 CMD_UNSUBSCRIBE_BARS / CMD_UNSUBSCRIBE_QUOTES：
# Worker SDK（strategy_runtime）无 unsubscribe API，全仓零生产者（仓内
# ``self.unsubscribe_bars(`` 命中均为 NT Actor 进程内方法，非 IPC 发送）。
CMD_ORDER_INTENT: str = "cmd_order_intent"
CMD_CANCEL_INTENT: str = "cmd_cancel_intent"
CMD_SUBSCRIBE_BARS: str = "cmd_subscribe_bars"
CMD_SUBSCRIBE_QUOTES: str = "cmd_subscribe_quotes"
CMD_QUERY_POSITION: str = "cmd_query_position"
# （RD-011, 2026-09-22 退役）原 CMD_QUERY_ACCOUNT "cmd_query_account"：
# 全仓零 send/dispatch（Worker SDK 无此 API，YAGNI——feed 推送已覆盖）。
CMD_REGISTER_STRATEGY: str = "cmd_register_strategy"
CMD_UNREGISTER_STRATEGY: str = "cmd_unregister_strategy"

# 策略热加载/卸载（Engine↔Worker 双向）：
# - cmd_load_strategy / cmd_unload_strategy：探针 → Engine 转发至目标 Worker session
#   （Engine→Worker 下行命令），Worker 执行后回 ack，Engine 再 relay ack 给原请求方。
#   关联用 payload 里的 forward_id（见 strategy_bridge_actor._pending_forwards）。
# （RD-011, 2026-09-22 退役）原 CMD_QUERY_STRATEGIES "cmd_query_strategies"：
# 仓内 scripts/tools 零探针、Web/Worker 零 dispatch（宣称的探针面不存在）。
CMD_LOAD_STRATEGY: str = "cmd_load_strategy"
CMD_UNLOAD_STRATEGY: str = "cmd_unload_strategy"

# Engine → Web（回执）—— 约定：{request_type}_ack
ACK_SUFFIX: str = "_ack"

# 握手消息类型
EVT_HELLO: str = "hello"
EVT_HELLO_ACK: str = "hello_ack"

# 消息类型集合
EVENT_TYPES: frozenset[str] = frozenset(
    {
        EVT_ORDER_UPDATE,
        EVT_POSITION_UPDATE,
        EVT_STRATEGY_STATUS,
        EVT_DASHBOARD_METRICS,
        EVT_SNAPSHOT_DATA,
        EVT_QUOTE_UPDATE,
        EVT_KLINE_UPDATE,
        EVT_ALERT,
        EVT_ALGO_UPDATE,
        EVT_BACKTEST_UPDATE,
        EVT_CONDITIONAL_UPDATE,
        EVT_TCA_UPDATE,
        EVT_ATTRIBUTION_UPDATE,
        EVT_NAV_UPDATE,
        EVT_HEARTBEAT,
        EVT_ACCOUNT_STATUS,
        EVT_BAR_FEED,
        EVT_QUOTE_FEED,
        EVT_POSITION_SYNC,
        EVT_ORDER_RESULT,
        EVT_ACCOUNT_BALANCE,
        EVT_INSTRUMENT_META,
    }
)

STRATEGY_COMMAND_TYPES: frozenset[str] = frozenset(
    {
        CMD_ORDER_INTENT,
        CMD_CANCEL_INTENT,
        CMD_SUBSCRIBE_BARS,
        CMD_SUBSCRIBE_QUOTES,
        CMD_QUERY_POSITION,
        CMD_REGISTER_STRATEGY,
        CMD_UNREGISTER_STRATEGY,
        CMD_LOAD_STRATEGY,
        CMD_UNLOAD_STRATEGY,
    }
)

STRATEGY_FEED_EVENT_TYPES: frozenset[str] = frozenset(
    {
        EVT_BAR_FEED,
        EVT_QUOTE_FEED,
        EVT_POSITION_SYNC,
        EVT_ORDER_RESULT,
        EVT_ACCOUNT_BALANCE,
        EVT_INSTRUMENT_META,
    }
)

# -- 行情 ---------------------------------------------------------------
QUOTE_WIRE_FIELDS: frozenset[str] = frozenset(
    {
        "instrument_id",
        "exchange",
        "bid_price",
        "ask_price",
        "bid_size",
        "ask_size",
        "last_price",
        "volume",
        "turnover",
        "open",
        "high",
        "low",
        "pre_close",
        "upper_limit",
        "lower_limit",
        "num_trades",
        "timestamp_ns",
        # ── Deprecated (2026-05): bid_prices/sizes/ask_prices/sizes ──
        # Level2 十档原始数据已从 WebSocket 合规出口中移除.
        # 这些字段仍在 IPC events socket（Engine ↔ Bridge）上传输，
        # 但在 Bridge 层被合规过滤（ipc_bridge._event_type_to_topic）.
        # 前端替代方案：
        #   Layer 2 — l2_metrics: 不可逆衍生指标
        #   Layer 3 — l2_aggregated: 5档聚合区间 (K-匿名性 K≥2)
        "bid_prices",
        "bid_sizes",
        "ask_prices",
        "ask_sizes",
        "lot_size",
        # ── 前端辅助字段 (2026-07) ──
        # name: 标的中文名称，由后端 instrument_meta 填充
        # tick_size: 最小价格变动单位，前端用于推导价格格式化精度
        "name",
        "tick_size",
    }
)

# M-31 fix: 独立集合标记已废弃字段，供 ingest 侧 fallback / 前端 @deprecated 标注
# QUOTE_WIRE_FIELDS 中仍保留这些字段（IPC 仍需传输），此处仅做分类标记
DEPRECATED_QUOTE_FIELDS: frozenset[str] = frozenset(
    {
        "bid_prices",
        "bid_sizes",
        "ask_prices",
        "ask_sizes",
        "lot_size",
    }
)

# -- 持仓 ---------------------------------------------------------------
POSITION_WIRE_FIELDS: frozenset[str] = frozenset(
    {
        "instrument_id",
        "side",  # LONG / SHORT
        "quantity",
        "avg_entry_price",
        "unrealized_pnl",
        "realized_pnl",
        "margin_used",
        # CTP 期货今/昨仓拆分:A 股/其它 venue 缺省不填(前端显示 —),
        # 数据来自 CtpPositionLedger,经 position_today_yd provider 补到 NT 持仓 wire.
        "today_qty",
        "yesterday_qty",
        "timestamp_ns",
        "account_id",  # 多账户聚合：缺省 "default"
    }
)

# -- 订单/成交 ----------------------------------------------------------
# 历史踩坑：后端 OrderEventType 枚举权威拼写是 "CANCELED"（单 L），
# 前端历史使用 "CANCELLED"（双 L）.本文件锁定 wire 拼写为单 L，前端兼容双 L.
ORDER_WIRE_FIELDS: frozenset[str] = frozenset(
    {
        "order_id",
        "instrument_id",
        "side",  # BUY / SELL
        "order_type",
        "quantity",
        "price",
        "filled_quantity",
        "avg_fill_price",
        "status",  # SUBMITTED / ACCEPTED / REJECTED / CANCELED / PARTIALLY_FILLED / FILLED / EXPIRED
        "strategy_id",
        "timestamp_ns",
        "rejection_reason",
        "commission",
        "slippage",
        "decision_price",
        "arrival_price",
        "account_id",  # 多账户聚合：缺省 "default"
    }
)

# -- 策略 ---------------------------------------------------------------
STRATEGY_WIRE_FIELDS: frozenset[str] = frozenset(
    {
        "strategy_id",
        "strategy_name",
        "status",
        "parameters",
        "position_count",
        "order_count",
        "total_pnl",
        "win_rate",
        "sharpe_ratio",
        "max_drawdown",
        "trades_today",
        "last_update_ns",
    }
)


# -- 订单状态字符串 ----------------------------------------------------
# 后端权威拼写.前端读到这些值时应当能正确显示.
# 注意 CANCELED 是单 L —— 与英语词典一致，但与一些早期前端代码（"CANCELLED"）不同.
ORDER_STATUS_VALUES: frozenset[str] = frozenset(
    {
        "SUBMITTED",
        "ACCEPTED",
        "REJECTED",
        "CANCELED",
        "PARTIALLY_FILLED",
        "FILLED",
        "EXPIRED",
    }
)

# 前端兼容的别名（不建议新使用，但短期内仍可能从历史数据/旧客户端收到）
ORDER_STATUS_ALIASES: dict[str, str] = {
    "CANCELLED": "CANCELED",  # 双 L → 单 L
    "NEW": "SUBMITTED",  # 历史前端命名
}


# -- 策略生命周期状态字符串 --------------------------------------------
# 后端权威拼写,前后端统一口径 (P2-20260527-01 第2部分).
# 覆盖两条来源:
#   1. StrategyHandler.on_strategy_{start,stop,pause,resume} 成功后主动发布的
#      目标状态 (start/resume→RUNNING, stop→STOPPED, pause→PAUSED);
#   2. engine_assembly._strategy_status_str 从 NT ``ComponentState.name`` 读到的
#      REQ_SNAPSHOT 快照值 (READY/STARTING/STOPPING/... 及不可读时 UNKNOWN).
# 注意: 发布侧发"目标态"(stop→STOPPED), 快照侧发"瞬时态"(可能短暂读到 STOPPING),
# 二者存在极小不一致窗口 —— 前端应以最后一条事件/快照为准, 故白名单两类值都纳入.
STRATEGY_STATUS_VALUES: frozenset[str] = frozenset(
    {
        "RUNNING",
        "STOPPED",
        "PAUSED",
        "READY",
        "STARTING",
        "STOPPING",
        "RESUMING",
        "DEGRADED",
        "FAULTED",
        "DISPOSED",
        "UNKNOWN",
    }
)


# -- WebSocket 消息 envelope ------------------------------------------
# 所有从后端推到浏览器的 WS 消息都遵循 {type, data} 格式.type 是下面的常量之一.
WS_MESSAGE_TYPES: frozenset[str] = frozenset(
    {
        "quote",  # data: Quote
        "order_event",  # data: Order
        "position_update",  # data: Position
        "strategy_update",  # data: Strategy
        # X-007 (2026-08-16): strategy_snapshot 后端零发射(逐条 strategy_update 替代),
        # 从白名单移除; 回放链路(ReplayBar)走本地 dispatch 不受影响.
        "snapshot_loaded",  # data: {strategies: int, positions: int, orders: int}
        "dashboard",  # data: Dashboard
        "metrics",  # data: SystemMetrics
        "alert",  # data: {level: str, title: str, message: str, timestamp: float}
        "tca_update",  # data: TcaRecord（订单完成时即推）
        "attribution_update",  # data: AttributionSnapshot（每 30s 推一次）
        "walkforward_progress",  # data: {job_id, segment, status, progress} (backtest_optimization.py 推送; status: RUNNING 逐段进度 / DONE / FAILED / CANCELLED 终态, 终态时 segment=None, FAILED 时含 error)
        "grid_progress",  # data: {job_id, completed, total, progress, latest[, status, error]} (backtest_optimization.py 推送; 逐 combo 进度不带 status, 终态 DONE/FAILED/CANCELLED 广播带 status 且 latest=None, FAILED 时含 error)
        "backtest_update",  # HIGH-07 修复: 单次回测进度 (ipc_bridge._event_type_to_topic EVT_BACKTEST_UPDATE 推送)
        "algo_update",  # 算法订单状态/进度 (ipc_bridge._event_type_to_topic EVT_ALGO_UPDATE 推送)
        "risk_summary",  # 实时风险摘要 (ipc_bridge 随 EVT_DASHBOARD_METRICS tick 广播, 与 /api/risk/summary 同一实现)
        # ── 以下 5 类后端实际推送 (ipc_bridge._event_type_to_topic / KlineBarAggregator)，
        #    2026-08-08 契约对齐补齐 —— topic 白名单早已开放，type 白名单漏同步。
        "kline_update",  # data: {instrument_id, period, t, o, h, l, c, v, timestamp_ns?} (topic: kline)
        "l2_metrics",  # data: Level2Metrics.to_dict() (topic: l2_metrics)
        "l2_aggregated",  # data: Level2AggregatedDepth.to_dict() (topic: l2_aggregated)
        "account_status",  # data: {account_id, available_cash, ..., is_connected} (topic: accounts)
        "nav_update",  # data: NAVActor 实时估值 (topic: nav)
        "pong",  # data: 无
        "subscribed",  # data: {topics: [...]}
        "unsubscribed",  # data: {topics: [...]}
        "auth_success",
        # X-007 (2026-08-16): auth_failed 后端零发射(认证失败走 WS close(4001)),
        # 从白名单移除; 前端保留防御性处理分支.
        "error",  # data: {message: str}
        # X-006 (2026-08-16): ws_manager 背压暂停信号(暂停态首次生效发一次),
        # data: {queue_fill: float, consumer_rate_bps: float, paused: bool}
        "backpressure",
        # X-001 (2026-08-16): 交易通道切换广播(topic system.status),
        # data: 与 GET /api/trade-channel 响应同构(active_channel 等)
        "trade_channel_changed",
    }
)

# 前端可订阅的 topic 白名单（与 web_monitor/app.py 的 VALID_WS_TOPICS 一致）
WS_TOPICS: frozenset[str] = frozenset(
    {
        "quotes",
        "orders",
        "positions",
        "strategies",
        "dashboard",
        "system.metrics",
        "system.status",
        "tca",
        "attribution",
        "backtest.walkforward",
        "backtest.grid",  # Grid 网格搜索进度(对应 backtest.grid_progress 消息)
        "backtest.progress",  # H-09: 单次回测进度(EVT_BACKTEST_UPDATE → 前端 backtestProgressStore)
        # L2 微结构指标（app.py 已开放，schema 同步）
        "l2_metrics",
        "l2_aggregated",
        # NAVActor 实时估值（EVT_NAV_UPDATE → 前端 NAV 卡片/曲线）
        "nav",
        # 服务端 1m K 线增量（KlineBarAggregator → 前端 klinecharts subscribeBar）
        "kline",
        # 账户连接状态（ipc_bridge _event_type_to_topic(EVT_ACCOUNT_STATUS) → 前端 accounts store）
        "accounts",
        # 算法订单状态/进度（EVT_ALGO_UPDATE → 前端 AlgoOrdersView 实时刷新，替代 2s 盲轮询）
        "algo",
        # 实时风险摘要（dashboard tick 广播 → 前端 RiskView，替代 5s 轮询 /api/risk/summary）
        "risk",
    }
)


# ══════════════════════════════════════════════════════════════════════════
# HFT Engine ↔ Strategy Worker payload 字段集 (A-23 / F-20 阶段 3, 2026-05-09)
# ══════════════════════════════════════════════════════════════════════════
# 每个 frozenset 对应 ``ipc/strategy_protocol.py`` 一个 dataclass,
# 与 dataclass ``__dataclass_fields__`` 一一对应. 漂移由
# ``tests/test_strategy_protocol_wire_schema.py`` fail-fast.
#
# 注: 这里与 ``QUOTE_WIRE_FIELDS`` / ``ORDER_WIRE_FIELDS`` 不复用 — 后者是
# Engine ↔ Web Monitor envelope (含 Level2 十档、float 秒时间戳); 这里是
# HFT ↔ Worker 进程间精简协议(int ns 时间戳、单 last_price). 不同 envelope
# 不强制共享字段集.

# HFT → Worker
BAR_FEED_WIRE_FIELDS: frozenset[str] = frozenset(
    {
        "instrument_id",
        "bar_type",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "ts_event_ns",
        "ts_init_ns",
    }
)

QUOTE_FEED_WIRE_FIELDS: frozenset[str] = frozenset(
    {
        "instrument_id",
        "bid_price",
        "ask_price",
        "bid_size",
        "ask_size",
        "last_price",
        "ts_event_ns",
    }
)

POSITION_SYNC_WIRE_FIELDS: frozenset[str] = frozenset(
    {
        "instrument_id",
        "account_id",
        "quantity",
        "avg_px",
        "realized_pnl",
        "unrealized_pnl",
        "timestamp_ns",
        # 持仓归属策略；空串为未归属仓。
        "strategy_id",
        "position_stream_id",
        "position_sequence",
    }
)

ORDER_RESULT_WIRE_FIELDS: frozenset[str] = frozenset(
    {
        "event_id",
        "intent_id",
        "venue_order_id",
        "client_order_id",
        "status",
        "filled_quantity",
        "avg_fill_price",
        "rejection_reason",
        "timestamp_ns",
    }
)

ACCOUNT_BALANCE_WIRE_FIELDS: frozenset[str] = frozenset(
    {
        "account_id",
        "currency",
        "cash",
        "equity",
        "margin",
        "timestamp_ns",
    }
)

INSTRUMENT_META_WIRE_FIELDS: frozenset[str] = frozenset(
    {
        "instrument_id",
        "lot_size",
        "tick_size",
        "min_qty",
        "max_qty",
        "multiplier",
    }
)

# Worker → HFT
ORDER_INTENT_WIRE_FIELDS: frozenset[str] = frozenset(
    {
        "intent_id",
        "strategy_id",
        "instrument_id",
        "side",
        "order_type",
        "quantity",
        "price",
        "time_in_force",
        "post_only",
        "account_id",
        "metadata",
    }
)

CANCEL_INTENT_WIRE_FIELDS: frozenset[str] = frozenset(
    {
        "intent_id",
        "strategy_id",
        "venue_order_id",
    }
)

SUBSCRIBE_BARS_WIRE_FIELDS: frozenset[str] = frozenset(
    {
        "strategy_id",
        "bar_types",
    }
)

SUBSCRIBE_QUOTES_WIRE_FIELDS: frozenset[str] = frozenset(
    {
        "strategy_id",
        "instrument_ids",
    }
)

REGISTER_STRATEGY_WIRE_FIELDS: frozenset[str] = frozenset(
    {
        "strategy_id",
        "instrument_ids",
        "bar_types",
        "account_id",
    }
)

QUERY_POSITION_WIRE_FIELDS: frozenset[str] = frozenset(
    {
        "pending_intent_ids",
        "strategy_id",
        "instrument_ids",
        "snapshot_request_id",
    }
)


# -- F-20 阶段 1 识别清单(2026-05-07)-------------------------------------
# 仍散落在其他文件、待后续阶段整合到本文件的 IPC schema 元素:
#
# ✅ 已迁移: ``EVT_*`` / ``CMD_*`` 字符串常量、``REQ_SNAPSHOT``、``ACK_SUFFIX``、
#    ``EVENT_TYPES`` / ``STRATEGY_COMMAND_TYPES`` / ``STRATEGY_FEED_EVENT_TYPES``
#    从 ``ipc/messages.py`` → ``ipc/wire_schema.py`` (2026-05-07).
#    ``messages.py`` 通过 ``from .wire_schema import ...`` 保持向后兼容.
#
# 来自 ``ipc/nautilus_envelope.py``:
#   - ``NT_ENVELOPE_FIELDS`` 元字段映射表 — 阶段 2 已评估为不迁移
#     (元字段与 wire_schema 业务字段不在同一抽象层级,
#     见 docs/audit-archive/F20_IPC_Protocol_Unification_Blueprint.md §5.1).
#
# ✅ 来自 ``ipc/strategy_protocol.py`` — 阶段 3 已落地 (A-23, 2026-05-09):
#    各 dataclass 字段集 (``BAR_FEED_WIRE_FIELDS`` /
#    ``QUOTE_FEED_WIRE_FIELDS`` / ``ORDER_INTENT_WIRE_FIELDS`` 等) 已迁入
#    本文件; ``tests/test_strategy_protocol_wire_schema.py`` fail-fast.
#
# 详细计划: docs/audit-archive/F20_IPC_Protocol_Unification_Blueprint.md.

__all__ = [
    "ACCOUNT_BALANCE_WIRE_FIELDS",
    "ACK_SUFFIX",
    "BAR_FEED_WIRE_FIELDS",
    "CANCEL_INTENT_WIRE_FIELDS",
    "CMD_ACCOUNT_LIST",
    "CMD_ACCOUNT_SWITCH",
    "CMD_AFTER_HOURS_BATCH",
    "CMD_AFTER_HOURS_PLACE",
    "CMD_ALGO_PAUSE",
    "CMD_ALGO_RESUME",
    "CMD_ALGO_START",
    "CMD_ALGO_STOP",
    "CMD_BACKTEST_CANCEL",
    "CMD_BACKTEST_RUN",
    "CMD_CANCEL_INTENT",
    "CMD_CANCEL_ORDER",
    "CMD_CLOSE_POSITION",
    "CMD_LIQUIDITY_QUERY",
    "CMD_CONDITIONAL_CANCEL",
    "CMD_CONDITIONAL_CREATE_BRACKET",
    "CMD_CONDITIONAL_CREATE_OCO",
    "CMD_CONDITIONAL_CREATE_TRAILING",
    "CMD_CONDITIONAL_LIST",
    "CMD_EMERGENCY_STOP",
    "CMD_RESUME_TRADING",
    "CMD_FOF_CAPITAL_FLOW",
    "CMD_FOF_PERFORMANCE",
    "CMD_FOF_REBALANCE",
    "CMD_FOF_REPORT",
    "CMD_FOF_RISK",
    "CMD_FOF_SNAPSHOT",
    "CMD_FOF_STRATEGIES",
    "CMD_FUNDS_BALANCE",
    "CMD_FUNDS_BANK_STREAM",
    "CMD_FUNDS_HISTORY",
    "CMD_FUNDS_SETTLEMENT_EXPORT",
    "CMD_FUNDS_TRANSFER",
    "CMD_INFRA_HEALTH",
    "CMD_IPO_LIST",
    "CMD_IPO_SUBSCRIBE",
    "CMD_IPO_SUBSCRIBE_ALL",
    "CMD_KERNEL_SNAPSHOT",
    "CMD_LOAD_STRATEGY",
    "CMD_MARKETPLACE_CONTROL",
    "CMD_MARKETPLACE_DEPLOY",
    "CMD_MARKETPLACE_GET_CATEGORIES",
    "CMD_MARKETPLACE_GET_TAGS",
    "CMD_MARKETPLACE_GET_TEMPLATE",
    "CMD_MARKETPLACE_LIST_INSTANCES",
    "CMD_MARKETPLACE_LIST_TEMPLATES",
    "CMD_MODIFY_ORDER",
    "CMD_ORDER_INTENT",
    "CMD_OVERNIGHT_CANCEL",
    "CMD_OVERNIGHT_LIST",
    "CMD_OVERNIGHT_PLACE",
    "CMD_QUERY_POSITION",
    "CMD_REGISTER_STRATEGY",
    "CMD_REVERSE_POSITION",
    "CMD_REVERSE_REPO_AUTO",
    "CMD_REVERSE_REPO_BEST_RATE",
    "CMD_RISK_GUARDS_STATUS",
    "CMD_RISK_RULES",
    "CMD_SIMPLE_CONDITIONAL_CANCEL",
    "CMD_SIMPLE_CONDITIONAL_CREATE",
    "CMD_SIMPLE_CONDITIONAL_LIST",
    "CMD_STRATEGY_PAUSE",
    "CMD_STRATEGY_RESUME",
    "CMD_STRATEGY_START",
    "CMD_STRATEGY_STOP",
    "CMD_SUBMIT_ORDER",
    "CMD_SUBSCRIBE_BARS",
    "CMD_SUBSCRIBE_QUOTES",
    "CMD_TRADE_CHANNEL_STATUS",
    "CMD_TRADE_CHANNEL_SWITCH",
    "CMD_UNLOAD_STRATEGY",
    "CMD_UNREGISTER_STRATEGY",
    "CMD_UPDATE_PARAMS",
    "DEPRECATED_QUOTE_FIELDS",
    "EVENT_TYPES",
    "EVT_ACCOUNT_BALANCE",
    "EVT_ACCOUNT_STATUS",
    "EVT_ALERT",
    "EVT_ALGO_UPDATE",
    "EVT_ATTRIBUTION_UPDATE",
    "EVT_BACKTEST_UPDATE",
    "EVT_BAR_FEED",
    "EVT_CONDITIONAL_UPDATE",
    "EVT_DASHBOARD_METRICS",
    "EVT_EVENTS_ACK",
    "EVT_HEARTBEAT",
    "EVT_HELLO",
    "EVT_HELLO_ACK",
    "EVT_INSTRUMENT_META",
    "EVT_KLINE_UPDATE",
    "EVT_NAV_UPDATE",
    "EVT_ORDER_RESULT",
    "EVT_ORDER_UPDATE",
    "EVT_POSITION_SYNC",
    "EVT_POSITION_UPDATE",
    "EVT_QUOTE_FEED",
    "EVT_QUOTE_UPDATE",
    "EVT_REPLAY",
    "EVT_REPLAY_DONE",
    "EVT_SNAPSHOT_DATA",
    "EVT_STRATEGY_STATUS",
    "EVT_TCA_UPDATE",
    "INSTRUMENT_META_WIRE_FIELDS",
    "MIN_COMPATIBLE_WIRE_VERSION",
    "MIN_PEER_VERSION",
    "ORDER_INTENT_WIRE_FIELDS",
    "ORDER_RESULT_WIRE_FIELDS",
    "ORDER_STATUS_ALIASES",
    "ORDER_STATUS_VALUES",
    "ORDER_WIRE_FIELDS",
    "POSITION_SYNC_WIRE_FIELDS",
    "POSITION_WIRE_FIELDS",
    "PROTOCOL_VERSION",
    "QUERY_POSITION_WIRE_FIELDS",
    "QUOTE_FEED_WIRE_FIELDS",
    "QUOTE_WIRE_FIELDS",
    "REGISTER_STRATEGY_WIRE_FIELDS",
    "REQ_SNAPSHOT",
    "STRATEGY_COMMAND_TYPES",
    "STRATEGY_FEED_EVENT_TYPES",
    "STRATEGY_STATUS_VALUES",
    "STRATEGY_WIRE_FIELDS",
    "SUBSCRIBE_BARS_WIRE_FIELDS",
    "SUBSCRIBE_QUOTES_WIRE_FIELDS",
    "VERSION_HISTORY",
    "WIRE_VERSION",
    "WIRE_VERSION_HISTORY",
    "WS_MESSAGE_TYPES",
    "WS_TOPICS",
]
