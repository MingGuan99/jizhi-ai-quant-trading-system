"""HFT Engine 端的 Strategy IPC Server（步 B Phase 1 骨架）.

定位
----
本服务**专属于** HFT Engine ↔ Strategy Worker 双进程通信，**与
``engine_server.py`` 完全隔离**（不同 socket、不同协议、不同生命周期）.

为什么不复用 EngineIPCServer？
------------------------------
- EngineIPCServer 设计目标是 Engine ↔ Web，含事件回放（EventJournal/Buffer）、
  HMAC 挑战握手、协议版本协商、监管过滤等，对单进程组内的快速 RPC 而言负担过重
- Strategy IPC **已启用对等身份验证**（P0-03, 2026-06-10）：复用 Engine IPC 的
  SO_PEERCRED 检查，防止共享服务器上同 UID 恶意进程注入虚假下单意图.
  HMAC 挑战-响应认证已落地（2026-09-15 信任边界专项, F-2; 见 strategy_hmac.py）.
- 协议简洁：双向异步消息流 + 命令-回执（按 message id 关联）+ 广播推送

API 概览
--------
- :meth:`start` / :meth:`stop` —— 生命周期
- :meth:`register_handler(cmd_type, handler)` —— 注册业务回调；signature
  ``async (worker_id, msg_id, payload) -> dict | None``.返回值非空时
  自动回 ``{cmd_type}_ack``
- :meth:`broadcast_bar(bar)` / :meth:`broadcast_position_sync(pos)` /
  :meth:`broadcast_order_result(payload, *, target_worker=None)` ——
  按订阅过滤后推送
- :meth:`register_strategy(worker_id, payload)` —— 由 ``CMD_REGISTER_STRATEGY``
  默认 handler 调用，更新 worker → strategy 映射

并发模型
--------
单 asyncio loop（HFT Engine 主 loop）；每连接两个协程：reader + writer.
broadcast 通过 per-worker asyncio.Queue 投递，满则丢弃最旧帧并计数.

骨架阶段不做的事
----------------
- EventJournal / 重连重放（Worker 重连时由 HFT 端推全量持仓快照即可）
"""

from __future__ import annotations

import asyncio
import logging
import os
import socket
import sys
from collections import deque
from collections.abc import Awaitable, Callable
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.configs.ipc_config import ipc_config as _ipc_cfg

from . import messages
from .strategy_hmac import StrategyHmacMixin
from .strategy_protocol import (
    # C4-01 收敛 (2026-05-09): 协议版本协商
    CMD_STRATEGY_HELLO,
    # IPC-P0-02 (2026-06-12): 心跳
    CMD_STRATEGY_PONG,
    EVT_STRATEGY_HELLO_ACK,
    EVT_STRATEGY_PING,
    HEARTBEAT_MIN_VERSION,
    MIN_STRATEGY_PEER_VERSION,
    STRATEGY_PROTOCOL_VERSION,
    AccountBalancePayload,
    BarPayload,
    HelloPayload,
    InstrumentMetaPayload,
    OrderResultPayload,
    PositionSyncPayload,
    QuoteFeedPayload,
    RegisterStrategyPayload,
    SubscribeBarsPayload,
    SubscribeQuotesPayload,
    check_strategy_version,
)

logger = logging.getLogger(__name__)


def _echo_intent_id_on_fail(ack: dict[str, Any], payload: dict[str, Any]) -> None:
    """handler 超时/异常的失败 ack 带回原 payload 的 intent_id（若有）。"""
    intent_id = str(payload.get("intent_id") or "").strip()
    if intent_id:
        ack["intent_id"] = intent_id


_IS_WINDOWS = sys.platform.startswith("win")

# 建议3 续审收敛 (2026-08-08): 原模块级 env 常量 (DEFAULT_PER_WORKER_QUEUE /
# DEFAULT_PING_INTERVAL / DEFAULT_IDLE_TIMEOUT) 已删除 —— import 时快照 env
# 既绕过 ConfigManager 单源, 也让热重载/运行时覆写永不生效。现统一在
# ``__init__`` 构造时经 ``configs.ipc_config`` 访问器解析 (env 映射:
# MT_IPC_STRATEGY_PER_WORKER_QUEUE / MT_IPC_STRATEGY_PING_INTERVAL /
# MT_IPC_STRATEGY_IDLE_TIMEOUT, 默认值 2048 / 10.0 / 45.0 不变)。
#
# IPC-P0-02: 心跳参数说明。Linux 生产是 UDS(TCP keepalive 不适用), 对端挂死
# (进程活着但 loop 卡死)只能靠应用层 PING/PONG 检测。
# idle_timeout 必须 > 数个 ping_interval, 否则一次调度延迟即误踢。


import contextlib

from .socket_utils import _enable_tcp_nodelay, parse_tcp_path

CommandHandler = Callable[
    [str, str, dict[str, Any]],
    Awaitable["dict[str, Any] | None"],
]
"""命令回调签名：``async (worker_id, msg_id, payload) -> ack_payload | None``"""


# ── D-006: 发送队列消息优先级 ──────────────────────────────────────────
# 队列满时按消息优先级区分驱逐策略，防止高频行情(bar/quote)洪泛把未读的资金回报
# (order_result/account_balance/position_sync 等)挤出队列 → 成交回报丢失/账实背离。
#   * 高优先(资金回报 + 控制帧): 队列满时驱逐"最旧的低优先帧"腾位再入队；若无低优先
#     帧可驱逐(队列全为高优先)，保留已入队帧、丢弃新帧并告警。
#   * 低优先(仅 bar/quote 两类高频行情): 队列满时直接丢"新帧"，绝不驱逐已入队帧。
_PRIORITY_HIGH = 0
_PRIORITY_LOW = 1
# 仅把已知高频行情 feed 标为低优先；其余一律高优先(保守，资金/控制帧不被洪泛挤掉)。
_LOW_PRIORITY_MSG_TYPES: frozenset[str] = frozenset(
    {messages.EVT_BAR_FEED, messages.EVT_QUOTE_FEED}
)


def _frame_priority(msg_type: str) -> int:
    """消息类型 → 发送队列优先级(数值小=高优先)。"""
    return _PRIORITY_LOW if msg_type in _LOW_PRIORITY_MSG_TYPES else _PRIORITY_HIGH


def _send_queue_deque(session: _WorkerSession) -> deque[tuple[int, bytes]]:
    """发送队列底层 deque —— 私有属性访问的唯一收口点。

    asyncio.Queue 无公开 API 支持选择性驱逐；本队列不使用 task_done()/join()，
    生产者仅用 put_nowait(从不阻塞 put)，直接操作底层 deque 安全（驱逐语义
    详见 ``_evict_oldest_low_priority`` / ``_evict_oldest_restateable``）。
    """
    return session.send_queue._queue  # type: ignore[attr-defined]


def _frame_bytes_of(item: object) -> bytes | None:
    """容错提取队列项的帧字节: 项形如 (priority, frame); 非元组遗留项/空元组/
    非 bytes 帧视为不可判, 返回 None (调用方跳过不驱逐)。"""
    if isinstance(item, tuple) and item and isinstance(item[1], bytes):
        return item[1]
    return None


class _WorkerSession:
    """单个 Worker 连接的内部状态."""

    __slots__ = (
        "drop_count",
        # BUG-006 修复 (2026-06-17): 握手完成标志 — _broadcast 据此过滤未握手 session,
        # 避免未握手 Worker 收到广播帧导致协议状态错乱。
        "handshake_done",
        # IPC-P0-02 (2026-06-12): 心跳 — 最近一次收到任何入站帧的单调钟时刻.
        "last_recv_monotonic",
        "last_seq",
        # C4-01 收敛 (2026-05-09): 协议版本协商.
        "peer_protocol_version",
        "registered_strategies",
        "send_queue",
        "send_task",
        "subscribed_bar_types",
        "subscribed_instruments",
        "worker_id",
        "writer",
    )

    def __init__(self, worker_id: str, writer: asyncio.StreamWriter, queue_size: int) -> None:
        self.worker_id = worker_id
        self.writer = writer
        self.send_queue: asyncio.Queue[tuple[int, bytes]] = asyncio.Queue(maxsize=queue_size)
        self.send_task: asyncio.Task[None] | None = None
        self.subscribed_bar_types: set[str] = set()
        self.subscribed_instruments: set[str] = set()
        self.registered_strategies: dict[str, RegisterStrategyPayload] = {}
        self.drop_count: int = 0
        self.last_seq: int = 0
        # C4-01 收敛 (2026-05-09): Worker 协议版本 (握手时由 _handle_client 写入).
        self.peer_protocol_version: int = 0
        self.last_recv_monotonic: float = clock.monotonic_sec()
        self.handshake_done: bool = False


class StrategyIPCServer(StrategyHmacMixin):
    """HFT Engine 端的 Strategy IPC Server.

    生产部署：单实例由 ``run_hft_engine.py`` 持有；与 ``EngineIPCServer``
    并列启动但走独立 socket. HMAC 认证由 strategy_hmac.StrategyHmacMixin 提供。
    """

    def __init__(
        self,
        socket_path: str,
        *,
        per_worker_queue: int | None = None,
        ping_interval: float | None = None,
        idle_timeout: float | None = None,
    ) -> None:
        self._socket_path = socket_path
        # 单 worker 的发送队列容量；满则丢最旧帧。None → ConfigManager 单源默认 2048。
        self._per_worker_queue = max(
            64,
            int(per_worker_queue)
            if per_worker_queue is not None
            else _ipc_cfg.strategy_per_worker_queue(),
        )
        self._server: asyncio.AbstractServer | None = None
        self._sessions: dict[str, _WorkerSession] = {}
        self._sessions_lock = asyncio.Lock()
        self._handlers: dict[str, CommandHandler] = {}
        self._on_worker_ready_cb: Any | None = None
        self._started = False
        self._next_worker_seq = 0
        # IPC-P0-02: 心跳参数. ping_interval <= 0 时整体禁用(不发 PING 不判 idle).
        self._ping_interval = (
            float(ping_interval) if ping_interval is not None else _ipc_cfg.strategy_ping_interval()
        )
        self._idle_timeout = (
            float(idle_timeout) if idle_timeout is not None else _ipc_cfg.strategy_idle_timeout()
        )
        self._heartbeat_task: asyncio.Task[None] | None = None

        # 默认订阅与注册 handler；调用方可覆盖
        self.register_handler(messages.CMD_REGISTER_STRATEGY, self._default_register_strategy)
        self.register_handler(messages.CMD_UNREGISTER_STRATEGY, self._default_unregister_strategy)
        self.register_handler(messages.CMD_SUBSCRIBE_BARS, self._default_subscribe_bars)
        self.register_handler(messages.CMD_SUBSCRIBE_QUOTES, self._default_subscribe_quotes)
        self.register_handler(CMD_STRATEGY_PONG, self._default_pong)

    # ── 生命周期 ───────────────────────────────────────────────

    async def start(self) -> None:
        if self._started:
            return

        if _IS_WINDOWS:
            host, port = parse_tcp_path(self._socket_path)
            for _attempt in range(10):
                try:
                    self._server = await asyncio.start_server(self._handle_client, host, port)
                    break
                except OSError as e:
                    if _attempt < 9 and getattr(e, "errno", 0) == 10048:
                        port += 1
                        logger.warning(
                            "StrategyIPCServer: 端口 %s 已被占用 (残留进程?)，自动尝试端口 %s",
                            port - 1,
                            port,
                        )
                        continue
                    raise
            self._socket_path = f"tcp:{host}:{port}"
            logger.info("StrategyIPCServer 已启动 (TCP) host=%s port=%s", host, port)
        else:
            self._unlink_stale_unix_socket(self._socket_path)
            sock_dir = os.path.dirname(self._socket_path)
            if sock_dir and sys.platform.startswith("linux"):
                with contextlib.suppress(OSError):
                    os.makedirs(sock_dir, exist_ok=True)
            srv_sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                old_umask = os.umask(0o177)
                try:
                    srv_sock.bind(self._socket_path)
                finally:
                    os.umask(old_umask)
                # 必须用高层 asyncio.start_unix_server —— 它接收 (reader, writer)
                # 形式的回调；低层 loop.create_unix_server 接收 Protocol factory，
                # 把 coroutine 函数作为 factory 传进去会让 accept 静默失败.
                self._server = await asyncio.start_unix_server(
                    self._handle_client,
                    sock=srv_sock,
                )
            except Exception:
                srv_sock.close()
                raise
            logger.info("StrategyIPCServer 已启动 (UDS) %s", self._socket_path)

        self._started = True
        # IPC-P0-02: 心跳巡检 task (发 PING + 踢挂死会话). 仅作用于 v>=2 对端.
        if self._ping_interval > 0:
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

    async def stop(self) -> None:
        if not self._started:
            return
        self._started = False
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            try:
                await asyncio.wait_for(self._heartbeat_task, timeout=2.0)
            except (TimeoutError, asyncio.CancelledError):
                logger.debug("strategy_server: 心跳任务超时/取消, 继续停服", exc_info=True)
            except Exception:
                logger.warning("[strategy_ipc] heartbeat_task 异常终止", exc_info=True)
            self._heartbeat_task = None
        sessions = list(self._sessions.values())
        self._sessions.clear()
        for s in sessions:
            await self._tear_down_session(s)
        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except Exception:
                logger.exception("[strategy_ipc] server wait_closed 失败")
            self._server = None
        if not _IS_WINDOWS:
            self._unlink_stale_unix_socket(self._socket_path)

    @property
    def started(self) -> bool:
        return self._started

    @property
    def worker_count(self) -> int:
        return len(self._sessions)

    # ── 注册 / 广播 API ────────────────────────────────────────

    def register_handler(self, cmd_type: str, handler: CommandHandler) -> None:
        # 鲁棒性加固：handler 覆盖会丢掉旧 handler 关联的 in-flight 状态.
        # 默认 handler（CMD_REGISTER_STRATEGY 等）由 __init__ 注册，BridgeActor
        # 会用业务 handler 覆盖；此时记 INFO，让升级路径明确可观测.
        if cmd_type in self._handlers:
            existing = self._handlers[cmd_type]
            if existing is handler:
                return
            # 用 qualname 而非 repr，避免触发 bound-method 持有的 NT Component
            # __repr__（在测试 mock 环境下 trader_id=None 会抛 AttributeError）.
            logger.info(
                "Strategy IPC handler for %r overwritten (old=%s new=%s)",
                cmd_type,
                getattr(existing, "__qualname__", type(existing).__name__),
                getattr(handler, "__qualname__", type(handler).__name__),
            )
        self._handlers[cmd_type] = handler

    async def broadcast_bar(self, bar: BarPayload) -> int:
        return await self._broadcast(
            messages.EVT_BAR_FEED,
            bar.to_dict(),
            filter_fn=lambda s: bar.bar_type in s.subscribed_bar_types,
        )

    async def broadcast_quote(self, quote: QuoteFeedPayload) -> int:
        return await self._broadcast(
            messages.EVT_QUOTE_FEED,
            quote.to_dict(),
            filter_fn=lambda s: quote.instrument_id in s.subscribed_instruments,
        )

    async def broadcast_position_sync(self, pos: PositionSyncPayload) -> int:
        return await self._broadcast(
            messages.EVT_POSITION_SYNC,
            pos.to_dict(),
            # 完整快照含全部账户持仓，增量必须覆盖同一集合；行情订阅不参与。
            filter_fn=lambda _s: True,
        )

    async def broadcast_order_result(
        self,
        result: OrderResultPayload,
        *,
        target_worker: str | None = None,
    ) -> int:
        if target_worker is not None:
            session = self._sessions.get(target_worker)
            if session is None:
                return 0
            self._enqueue_to_session(session, messages.EVT_ORDER_RESULT, result.to_dict())
            return 1
        return await self._broadcast(
            messages.EVT_ORDER_RESULT,
            result.to_dict(),
            filter_fn=lambda _s: True,
        )

    async def broadcast_account_balance(
        self,
        balance: AccountBalancePayload,
        *,
        target_worker: str | None = None,
    ) -> int:
        if target_worker is not None:
            session = self._sessions.get(target_worker)
            if session is None:
                return 0
            self._enqueue_to_session(session, messages.EVT_ACCOUNT_BALANCE, balance.to_dict())
            return 1
        return await self._broadcast(
            messages.EVT_ACCOUNT_BALANCE,
            balance.to_dict(),
            filter_fn=lambda _s: True,
        )

    async def broadcast_instrument_meta(
        self,
        meta: InstrumentMetaPayload,
        *,
        target_worker: str | None = None,
    ) -> int:
        if target_worker is not None:
            session = self._sessions.get(target_worker)
            if session is None:
                return 0
            self._enqueue_to_session(session, messages.EVT_INSTRUMENT_META, meta.to_dict())
            return 1
        return await self._broadcast(
            messages.EVT_INSTRUMENT_META,
            meta.to_dict(),
            filter_fn=lambda _s: True,
        )

    # ── 默认 handler ──────────────────────────────────────────

    async def _default_register_strategy(
        self, worker_id: str, _msg_id: str, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        session = self._sessions.get(worker_id)
        if session is None:
            return {"success": False, "error": "worker not connected"}
        reg = RegisterStrategyPayload.from_dict(payload)
        # 同名策略重复注册告警 (存量 P3 闭环 2026-08-15): 与 strategies/registry.py
        # 的 overwrite 语义一致 —— 允许覆盖但必须留痕, 防静默覆盖误导排查。
        if reg.strategy_id in session.registered_strategies:
            logger.warning(
                "[strategy_ipc] worker=%s 策略 %s 重复注册，后者覆盖前者",
                worker_id,
                reg.strategy_id,
            )
        session.registered_strategies[reg.strategy_id] = reg
        for bt in reg.bar_types:
            session.subscribed_bar_types.add(bt)
        for iid in reg.instrument_ids:
            session.subscribed_instruments.add(iid)
        logger.info(
            "[strategy_ipc] worker=%s 注册策略 %s (bars=%d quotes=%d)",
            worker_id,
            reg.strategy_id,
            len(reg.bar_types),
            len(reg.instrument_ids),
        )
        return {"success": True}

    async def _default_unregister_strategy(
        self, worker_id: str, _msg_id: str, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        session = self._sessions.get(worker_id)
        if session is None:
            return {"success": False, "error": "worker not connected"}
        sid = str(payload.get("strategy_id", ""))
        session.registered_strategies.pop(sid, None)
        # 不主动收回订阅：可能多个策略共享同一 bar_type / instrument
        return {"success": True}

    async def _default_subscribe_bars(
        self, worker_id: str, _msg_id: str, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        session = self._sessions.get(worker_id)
        if session is None:
            return {"success": False, "error": "worker not connected"}
        sub = SubscribeBarsPayload.from_dict(payload)
        for bt in sub.bar_types:
            session.subscribed_bar_types.add(bt)
        return {"success": True, "subscribed": list(session.subscribed_bar_types)}

    async def _default_subscribe_quotes(
        self, worker_id: str, _msg_id: str, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        session = self._sessions.get(worker_id)
        if session is None:
            return {"success": False, "error": "worker not connected"}
        sub = SubscribeQuotesPayload.from_dict(payload)
        for iid in sub.instrument_ids:
            session.subscribed_instruments.add(iid)
        return {"success": True}

    async def _default_pong(
        self, _worker_id: str, _msg_id: str, _payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        # IPC-P0-02: last_recv_monotonic 已在读循环统一刷新; PONG 不回 ack.
        return None

    # ── 心跳巡检 (IPC-P0-02) ──────────────────────────────────

    async def _heartbeat_loop(self) -> None:
        """周期对 v>=2 会话发 PING, 并踢掉 idle 超时(挂死)的会话.

        - 对端进程死亡由内核 EOF/RST + 读循环兜底, 不依赖本机制;
          这里专治"进程活着但 event loop 卡死"——读循环永远阻塞、
          会话永不被踢、定向 order_result 静默丢失的盲区.
        - v1/legacy worker 不发 PING(它不认识该帧), 也不判 idle
          (它没有 PONG 流量, 安静时段必然"超时") —— 零回归.
        """
        while self._started:
            try:
                await asyncio.sleep(self._ping_interval)
                now = clock.monotonic_sec()
                async with self._sessions_lock:
                    sessions_snapshot = list(self._sessions.values())
                for session in sessions_snapshot:
                    if session.peer_protocol_version < HEARTBEAT_MIN_VERSION:
                        continue
                    idle = now - session.last_recv_monotonic
                    if self._idle_timeout > 0 and idle > self._idle_timeout:
                        logger.warning(
                            "[strategy_ipc] worker=%s 心跳超时 (%.1fs 无任何入站帧 > %.1fs), "
                            "判定挂死, 踢掉会话",
                            session.worker_id,
                            idle,
                            self._idle_timeout,
                        )
                        async with self._sessions_lock:
                            self._sessions.pop(session.worker_id, None)
                        await self._tear_down_session(session)
                        continue
                    self._enqueue_to_session(session, EVT_STRATEGY_PING, {"ts": clock.wall_sec()})
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("[strategy_ipc] heartbeat loop 异常 (继续运行)")

    # ── 客户端处理 ────────────────────────────────────────────

    async def _notify_worker_ready(self, worker_id: str) -> None:
        """HELLO 握手成功后通知注册方 (若有). 异常不阻断连接处理."""
        cb = self._on_worker_ready_cb
        if cb is None:
            return
        try:
            r = cb(worker_id)
            if asyncio.iscoroutine(r):
                await r
        except Exception as e:  # 回调失败不阻断 worker 会话
            logger.warning("[strategy_ipc] worker ready 回调异常: %s", e)

    def set_on_worker_ready(self, callback: Any) -> None:
        """注册 worker 握手完成回调 (BridgeActor 重推 instrument_meta 等)."""
        self._on_worker_ready_cb = callback

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        # 鲁棒性加固：连接建立瞬间禁 Nagle，避免间歇请求 RTT 尖峰
        _enable_tcp_nodelay(writer)
        # P0-03 (2026-06-10): 对等身份验证 —— 使用共享模块 ipc/peer_auth.
        # 防止共享服务器上同 UID 恶意进程连接 Strategy IPC socket 注入虚假下单意图.
        # HMAC 挑战-响应认证已落地 (信任边界专项 2026-09-15, F-2), 见 _handshake_hmac.
        from my_trader_pkg.ipc.peer_auth import check_peer_cred as _check_peer

        if not _check_peer(writer):
            logger.critical(
                "[strategy_ipc] 对等身份验证失败，拒绝连接 (peername=%s)",
                writer.get_extra_info("peername"),
            )
            writer.close()
            with contextlib.suppress(TimeoutError, Exception):
                await asyncio.wait_for(writer.wait_closed(), timeout=2.0)
            return
        self._next_worker_seq += 1
        worker_id = f"worker-{self._next_worker_seq:04d}"
        session = _WorkerSession(worker_id, writer, self._per_worker_queue)
        async with self._sessions_lock:
            self._sessions[worker_id] = session
        session.send_task = asyncio.create_task(self._writer_loop(session))
        logger.info(
            "[strategy_ipc] worker connected: %s (total=%d)", worker_id, len(self._sessions)
        )

        try:
            # C4-01 收敛 (2026-05-09): 握手协商 — 第一帧若是 CMD_STRATEGY_HELLO,
            # 检查兼容性并 ack；完整持仓快照契约要求显式 HELLO，旧端拒接。
            session.peer_protocol_version = MIN_STRATEGY_PEER_VERSION  # 默认按最低版本

            try:
                first_msg = await asyncio.wait_for(
                    messages.read_frame(reader),
                    timeout=2.0,
                )
            except TimeoutError:
                logger.info(
                    "[strategy_ipc] worker=%s 握手超时 (2s 内未发任何帧), 关闭连接",
                    worker_id,
                )
                writer.close()
                with contextlib.suppress(TimeoutError, Exception):
                    await asyncio.wait_for(writer.wait_closed(), timeout=2.0)
                return

            if first_msg is not None:
                session.last_recv_monotonic = clock.monotonic_sec()

            # 信任边界专项 (F-2, 2026-09-15): HMAC 挑战-响应认证 —— 有密钥必验,
            # 无密钥生产恒拒/非生产跳过 (旧 Worker 零回归); 失败 return 拆 session。
            if not await self._handshake_hmac(reader, session):
                return

            if first_msg is not None and str(first_msg.get("type", "")) == CMD_STRATEGY_HELLO:
                _hello_payload_dict = first_msg.get("payload") or {}
                if not isinstance(_hello_payload_dict, dict):
                    _hello_payload_dict = {}
                try:
                    peer_hello = HelloPayload.from_dict(_hello_payload_dict)
                except (TypeError, ValueError) as e:
                    logger.critical(
                        "[strategy_ipc] worker=%s HELLO payload 解析失败 %s, 关连接",
                        worker_id,
                        e,
                    )
                    return

                ok, reason = check_strategy_version(peer_hello)
                if not ok:
                    logger.critical(
                        "[strategy_ipc] worker=%s 协议版本不兼容: %s; "
                        "本端 version=%d min_peer=%d, 对端 version=%d min_peer=%d",
                        worker_id,
                        reason,
                        STRATEGY_PROTOCOL_VERSION,
                        MIN_STRATEGY_PEER_VERSION,
                        peer_hello.protocol_version,
                        peer_hello.min_peer_version,
                    )
                    # 发 ack 前关连接 (让 Worker 通过 EOF 感知拒绝, 不在协议上错位)
                    return

                session.peer_protocol_version = peer_hello.protocol_version
                logger.info(
                    "[strategy_ipc] worker=%s HELLO ok: peer_version=%d build=%r",
                    worker_id,
                    peer_hello.protocol_version,
                    peer_hello.build_info,
                )
                # 回 HELLO_ACK
                _hft_hello = HelloPayload(
                    role="hft",
                    protocol_version=STRATEGY_PROTOCOL_VERSION,
                    min_peer_version=MIN_STRATEGY_PEER_VERSION,
                    build_info="",
                )
                _ack_msg = messages.create_message(
                    EVT_STRATEGY_HELLO_ACK,
                    _hft_hello.to_dict(),
                )
                self._enqueue_to_session_raw(session, messages.encode_frame(_ack_msg))
                # BUG-006 修复: 标记握手完成,_broadcast 据此放行。
                session.handshake_done = True
                # 2026-08-21: worker 连接就绪时回调 (BridgeActor 注册,
                # 重推 instrument_meta / account_balance) —— 修复 probe 连接
                # 晚于 on_start 一次性广播导致 instrument_meta 丢失的竞态
                # (xtquant_channel e2e 实测: 负载高时连接晚 2s → meta 30s 超时)。
                await self._notify_worker_ready(worker_id)
            else:
                logger.warning(
                    "[strategy_ipc] worker=%s 首帧缺少 HELLO，拒绝未协商连接",
                    worker_id,
                )
                return

            while True:
                msg = await messages.read_frame(reader)
                if msg is None:
                    break
                # IPC-P0-02: 任何入站帧(含 PONG)都刷新心跳新鲜度.
                session.last_recv_monotonic = clock.monotonic_sec()
                await self._on_message(worker_id, msg)
        except asyncio.IncompleteReadError:
            logger.debug("strategy_server: worker 连接 EOF 结束: %r", worker_id, exc_info=True)
        except (ConnectionResetError, BrokenPipeError, OSError) as e:
            # Worker 抢断（kill -9 / Windows TCP RST）属正常断开路径，
            # 用 INFO 而非 exception 避免日志噪声.
            logger.info(
                "[strategy_ipc] worker=%s 断开 (%s: %s)",
                worker_id,
                type(e).__name__,
                e,
            )
        except Exception:
            logger.exception("[strategy_ipc] reader 异常 worker=%s", worker_id)
        finally:
            async with self._sessions_lock:
                self._sessions.pop(worker_id, None)
            await self._tear_down_session(session)
            logger.info(
                "[strategy_ipc] worker disconnected: %s (drops=%d remain=%d)",
                worker_id,
                session.drop_count,
                len(self._sessions),
            )

    async def _on_message(self, worker_id: str, msg: dict[str, Any]) -> None:
        msg_type = str(msg.get("type", ""))
        msg_id = str(msg.get("id", ""))
        payload = msg.get("payload") or {}
        if not isinstance(payload, dict):
            payload = {}
        handler = self._handlers.get(msg_type)
        if handler is None:
            logger.warning("[strategy_ipc] worker=%s 未注册处理器: %s", worker_id, msg_type)
            ack_type = messages.ack_type_of(msg_type)
            _unreg_ack: dict[str, Any] = {
                "success": False,
                "error": f"handler not registered: {msg_type}",
            }
            _echo_intent_id_on_fail(_unreg_ack, payload)
            ack_msg = messages.create_message(
                ack_type,
                _unreg_ack,
                message_id=msg_id,
            )
            session = self._sessions.get(worker_id)
            if session is not None:
                self._enqueue_to_session_raw(session, messages.encode_frame(ack_msg))
            return
        try:
            # BUG-011 修复: 添加 handler 超时保护，防止卡死 handler 阻塞整个 Worker 消息循环
            ack = await asyncio.wait_for(handler(worker_id, msg_id, payload), timeout=30.0)
        except TimeoutError:
            logger.error(
                "[strategy_ipc] handler %s 超时 (worker=%s, msg_id=%s, timeout=30s)",
                msg_type,
                worker_id,
                msg_id,
            )
            ack = {"success": False, "error": "handler timeout"}
            _echo_intent_id_on_fail(ack, payload)
        except Exception:
            logger.exception(
                "[strategy_ipc] handler %s 异常 (worker=%s, msg_id=%s)",
                msg_type,
                worker_id,
                msg_id,
            )
            ack = {"success": False, "error": "handler exception"}
            _echo_intent_id_on_fail(ack, payload)
        if ack is None:
            return
        ack_type = messages.ack_type_of(msg_type)
        ack_msg = messages.create_message(ack_type, ack, message_id=msg_id)
        session = self._sessions.get(worker_id)
        if session is not None:
            self._enqueue_to_session_raw(session, messages.encode_frame(ack_msg))

    async def _writer_loop(self, session: _WorkerSession) -> None:
        """批量 drain 写入循环.

        从 send_queue 取出第一帧（阻塞等待），然后非阻塞地尝试收集更多帧
        （最多 _BATCH_DRAIN_MAX 帧一批），一次性 write + drain，减少 syscall 数量.
        在 bar/quote 高频推送场景下，批次大小可达 10-50 帧.
        """
        writer = session.writer
        _BATCH_MAX = 64
        try:
            while True:
                _prio, frame = await session.send_queue.get()
                if frame is _SENTINEL_CLOSE:
                    break
                writer.write(frame)
                should_exit = False
                for _ in range(_BATCH_MAX):
                    try:
                        _next_prio, next_frame = session.send_queue.get_nowait()
                    except asyncio.QueueEmpty:
                        break
                    if next_frame is _SENTINEL_CLOSE:
                        should_exit = True
                        break
                    writer.write(next_frame)
                await writer.drain()
                if should_exit:
                    break
        except (ConnectionResetError, BrokenPipeError):
            logger.debug("strategy_server: 连接重置, 结束: %r", session.worker_id, exc_info=True)
        except Exception:
            logger.exception("[strategy_ipc] writer_loop 异常 worker=%s", session.worker_id)

    async def _tear_down_session(self, session: _WorkerSession) -> None:
        if session.send_task is not None and not session.send_task.done():
            try:
                session.send_queue.put_nowait((_PRIORITY_HIGH, _SENTINEL_CLOSE))
            except asyncio.QueueFull:
                # 队列满，强制取消
                session.send_task.cancel()
            try:
                await asyncio.wait_for(session.send_task, timeout=1.0)
            except (TimeoutError, asyncio.CancelledError):
                logger.debug("ipc_server: send_task 中止: %r", session.worker_id, exc_info=True)
            except Exception:
                # D-010: 本处拆除的是 session.send_task(写循环)，文案误抄成
                # heartbeat_task(那是 stop() 里另一处任务),订正以免误导排障。
                logger.warning("[strategy_ipc] send_task 异常终止", exc_info=True)
        try:
            session.writer.close()
            await session.writer.wait_closed()
        except (ConnectionResetError, BrokenPipeError):
            # 对端已被强杀 (kill -9 / Stop-Process -Force), 连接重置是预期行为,
            # 与 _writer_loop 的抑制策略保持一致, 避免误报 traceback.
            logger.debug("strategy_server: 关连接遇重置: %r", session.worker_id, exc_info=True)
        except Exception:
            logger.exception("[strategy_ipc] tear_down_session 失败 worker=%s", session.worker_id)

    # ── broadcast 内部 ────────────────────────────────────────

    async def _broadcast(
        self,
        msg_type: str,
        payload: dict[str, Any],
        *,
        filter_fn: Callable[[_WorkerSession], bool],
    ) -> int:
        if not self._sessions:
            return 0
        delivered = 0
        async with self._sessions_lock:
            sessions_snapshot = list(self._sessions.values())
        for session in sessions_snapshot:
            # BUG-006 修复: 未握手 session 不投递广播帧,避免协议状态错乱。
            if not session.handshake_done:
                continue
            if not filter_fn(session):
                continue
            if self._enqueue_to_session(session, msg_type, payload):
                delivered += 1
        return delivered

    def _enqueue_to_session(
        self, session: _WorkerSession, msg_type: str, payload: dict[str, Any]
    ) -> bool:
        # 返回 bool 投递成功标志(调用方据此累加 delivered); 原注解 -> None 与
        # `return self._enqueue_to_session_raw(...)`(bool)及调用方 `if ...:` 矛盾。
        try:
            frame = messages.encode_frame(messages.create_message(msg_type, payload))
        except Exception:
            logger.exception(
                "[strategy_ipc] 编码失败 worker=%s type=%s", session.worker_id, msg_type
            )
            return False
        return self._enqueue_to_session_raw(session, frame, _frame_priority(msg_type))

    def _enqueue_to_session_raw(
        self, session: _WorkerSession, frame: bytes, priority: int = _PRIORITY_HIGH
    ) -> bool:
        # D-006: 按消息优先级驱逐，防止 bar/quote 洪泛挤掉未读的资金回报帧。
        item = (priority, frame)
        try:
            session.send_queue.put_nowait(item)
            session.last_seq += 1
            return True
        except asyncio.QueueFull:
            logger.debug("strategy_server: 发送队列满, 走驱逐/丢弃: %r", priority, exc_info=True)

        if priority == _PRIORITY_LOW:
            # 低优先(bar/quote)满时丢"新帧"，绝不驱逐已入队帧(可能含资金回报)。
            session.drop_count += 1
            session.last_seq += 1
            logger.warning(
                "[strategy_ipc] worker=%s 发送队列满，丢弃低优先新帧 (累计 drops=%d, last_seq=%d)",
                session.worker_id,
                session.drop_count,
                session.last_seq,
            )
            return False

        # 高优先(资金回报): 驱逐"最旧的低优先帧"腾位后再入队。
        if self._evict_oldest_low_priority(session):
            with contextlib.suppress(asyncio.QueueFull):
                session.send_queue.put_nowait(item)
                session.last_seq += 1
                return True

        # 队列全为高优先帧、无低优先可驱逐: 优先驱逐「可重建」的高优先帧
        # (位置/资金/合约/心跳 —— Worker 侧可经 CMD_QUERY 全量重查补回),
        # 绝不丢订单结果/资金回报等不可重建帧(丢了 pending 永久悬挂)。
        if self._evict_oldest_restateable(session):
            with contextlib.suppress(asyncio.QueueFull):
                session.send_queue.put_nowait(item)
                session.last_seq += 1
                return True

        # 无可驱逐(队列全为不可重建帧): 保留已入队，丢弃新帧并告警(尾风险)。
        session.drop_count += 1
        session.last_seq += 1
        logger.error(
            "[strategy_ipc] worker=%s 发送队列满且全为不可重建高优先帧，丢弃新高优先帧 "
            "(累计 drops=%d, last_seq=%d) —— 请检查 Worker 消费速度",
            session.worker_id,
            session.drop_count,
            session.last_seq,
        )
        return False

    @staticmethod
    def _evict_oldest_low_priority(session: _WorkerSession) -> bool:
        """从发送队列移除"最旧的一个低优先帧"，成功返回 True。

        asyncio.Queue 无公开 API 支持选择性驱逐；本队列不使用 task_done()/join()，
        生产者仅用 put_nowait(从不阻塞 put)，故直接操作底层 deque 安全：del 后队列
        长度下降，后续 put_nowait 会唤醒可能阻塞在 get() 的 writer。
        """
        dq = _send_queue_deque(session)
        for idx, item in enumerate(dq):
            # item 形如 (priority, frame)；容错非元组遗留项(视为非低优先，不驱逐)。
            if isinstance(item, tuple) and item and item[0] == _PRIORITY_LOW:
                del dq[idx]
                return True
        return False

    @staticmethod
    def _evict_oldest_restateable(session: _WorkerSession) -> bool:
        """驱逐队列中最旧的「可重建」高优先帧(位置/资金/合约/心跳).

        债-42 (2026-09-14): 全高优先时旧实现丢新帧 —— 若新帧是订单结果/资金
        回报, Worker 侧 pending 永久悬挂(裸仓)。这些帧可由 CMD_QUERY 全量重查
        补回, 属可重建; 订单结果等不可重建帧绝不被驱逐。
        """
        from my_trader_pkg.ipc import messages
        from my_trader_pkg.ipc.strategy_protocol import EVT_STRATEGY_PING

        restateable = {
            messages.EVT_POSITION_SYNC,
            messages.EVT_ACCOUNT_BALANCE,
            messages.EVT_INSTRUMENT_META,
            EVT_STRATEGY_PING,  # messages 未 re-export 该常量(仅 protocol 定义)
        }
        dq = _send_queue_deque(session)
        for idx, item in enumerate(dq):
            frame = _frame_bytes_of(item)
            if frame is None:
                # 非元组遗留项/非 bytes 帧: 不可判, 不驱逐
                continue
            try:
                decoded = messages.frame_from_bytes(frame)
            except (ValueError, TypeError, UnicodeDecodeError) as e:
                # 解码失败视为不可判, 不驱逐
                logger.debug(
                    "[strategy_ipc] worker=%s 驱逐扫描帧解码失败, 跳过该帧: %s",
                    session.worker_id,
                    e,
                )
                continue
            if isinstance(decoded, dict) and decoded.get("type") in restateable:
                del dq[idx]
                return True
        return False

    # ── 工具 ──────────────────────────────────────────────────
    # P2-03 修复: _parse_tcp_path 已迁移到 socket_utils.parse_tcp_path

    @staticmethod
    def _unlink_stale_unix_socket(path: str) -> None:
        try:
            os.unlink(path)
        except FileNotFoundError:
            return
        except OSError as e:
            logger.warning("无法清理已存在的 socket %s: %s", path, e)


_SENTINEL_CLOSE: bytes = b"\x00CLOSE\x00"


__all__ = ["CommandHandler", "StrategyIPCServer"]
