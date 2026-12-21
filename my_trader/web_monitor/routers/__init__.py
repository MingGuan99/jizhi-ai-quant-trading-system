"""Web Monitor 路由层入口.

A-38 收敛 (2026-05-09): REST API vs WebSocket 边界文档化.

═══════════════════════════════════════════════════════════════
REST API (本目录, ``api_router`` / ``extras_router`` 等):
─────────────────────────────────────────────────────────────
- 用途: 客户端**主动查询**或**触发命令** (一次性请求/响应).
- 实现: FastAPI HTTP endpoint, 走 ``/api/*`` 前缀.
- 数据流: Client → REST → ``ipc_bridge`` → Engine (sync wait reply).
- 状态: **无服务端推送**, 客户端需轮询或刷新.
- 何时用: 用户点击按钮 (下单 / 撤单 / 切账户 / 取报表) /
  页面初始化拉历史 / 配置查询.

WebSocket (``web_monitor/ws_manager.py``, 在 ``app.py`` 注册 ``/ws``):
─────────────────────────────────────────────────────────────
- 用途: 服务端**主动推送**实时变更 (订单回报 / 行情 tick / NAV / 风控告警).
- 实现: ``WebSocketManager`` 维护连接池, 由 ``ipc_bridge`` 接收 Engine
  IPC 事件后向所有订阅客户端 broadcast (按 topic 过滤).
- 数据流: Engine → IPC events → ipc_bridge.dispatch → WebSocketManager
  → broadcast → Client.
- 状态: **服务端持续推**, 客户端不轮询.
- 何时用: 实时仪表盘 (订单状态变化 / 价格 / 持仓变动 / 系统告警).

═══════════════════════════════════════════════════════════════
谁负责什么 (SSOT 规则):
─────────────────────────────────────────────────────────────
- **历史/快照查询**: 走 REST (Engine 持久化的历史数据 / 当前快照)
- **实时变更通知**: 走 WebSocket (Engine 事件流的镜像)
- **写命令 (下单/撤单/配置变更)**: 走 REST (返回是否被 Engine 接受),
  之后的状态变更通过 WebSocket 推回客户端.
- **避免双通道竞争**: 不要同时用 REST 轮询 + WebSocket 推送同一数据
  (会让客户端状态不一致); 推送已有 WS 覆盖时, REST 仅用作冷启动 / 重连
  时拉初始全量.

═══════════════════════════════════════════════════════════════
"""

from .api import api_router
from .extras import extras_router
from .trade_channel import trade_channel_router

__all__ = ["api_router", "extras_router", "trade_channel_router"]
