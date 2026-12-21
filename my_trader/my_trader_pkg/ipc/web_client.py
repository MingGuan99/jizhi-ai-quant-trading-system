"""Web 侧 UDS 客户端

职责
----
1. ``events_client``  监听事件流：持续连 ``/tmp/hx_events.sock``，把帧解析成消息并
   分发给注册的回调.
2. ``cmd_client``  命令通道：构造命令帧 → 发送 → 以 ``id`` 匹配等待回执，
   支持超时（默认 3 秒）.

自动重连
--------
- 指数退避：1s, 2s, 4s, 8s, 封顶 15s
- 重连成功后自动重发订阅并触发 ``on_reconnect`` 钩子（用于立即拉 snapshot）

线程安全
--------
整个客户端运行在一个 asyncio 事件循环（Web 进程主循环）内，不跨线程调度.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import sys
import time
import uuid
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from my_trader_pkg.common.clock import clock

# C-19 修复：使用 configs 权威源
from my_trader_pkg.common.retry import RetryPolicy
from my_trader_pkg.configs.ipc_config import ipc_config as _ipc_cfg  # A-16
from my_trader_pkg.env_utils import env_str

from my_trader_pkg.configs import get_config

from . import messages
from .socket_utils import (
    DEFAULT_IPC_RECONNECT_BACKOFF as _DEFAULT_RECONNECT_BACKOFF_TUPLE,
)
from .socket_utils import (
    build_ipc_retry_policy,
)
from .socket_utils import parse_tcp_path

logger = logging.getLogger(__name__)

_IS_WINDOWS = sys.platform.startswith("win")


def _default_runtime_dir() -> str:
    """D-09 收敛（2026-05-08）：委托到 ``ipc.socket_utils._runtime_dir``
    权威实现.三处 ``_default_runtime_dir`` 复制粘贴的 XDG_RUNTIME_DIR +
    /run/user/<uid> + tempfile fallback 已统一.
    """
    from my_trader_pkg.ipc.socket_utils import _runtime_dir

    return _runtime_dir()


_DEFAULT_PORTS_BY_ENV = {
    "MT_IPC_EVENTS_PORT": 19876,
    "MT_IPC_CMDS_PORT": 19877,
}

# C-02: env-var 名称 → ConfigManager schema key 映射
_PORT_ENV_TO_SCHEMA_KEY = {
    "MT_IPC_EVENTS_PORT": "ipc.events_port",
    "MT_IPC_CMDS_PORT": "ipc.cmds_port",
}


def _resolve_tcp_target(path: str, *, default_port_env: str) -> tuple[str, int]:
    """解析 Windows TCP 目标 (host, port) —— 复用 socket_utils.parse_tcp_path 权威实现（G-012）.

    ``tcp:<port>`` / ``tcp:<host>:<port>`` / 纯数字端口走 parse_tcp_path
    （空 host 落回环 127.0.0.1 加固）；其余 UDS 风格路径回退 default_port_env
    对应的端口配置，与历史行为一致。
    """
    if path.startswith("tcp:") or path.isdigit():
        try:
            return parse_tcp_path(path)
        except ValueError as e:
            raise ValueError(
                f"Invalid TCP path format: {path!r}, expected tcp:<port> or tcp:<host>:<port>"
            ) from e
    # 关键：旧代码 fallback 一律是 "19876"（events 端口），即使 default_port_env
    # 是 MT_IPC_CMDS_PORT 也一样.当 MT_IPC_CMDS_PORT 未设置且 path 是 UDS 形式时，
    # 命令通道会错连 events 服务器，所有命令永远拿不到 ack.
    fallback = _DEFAULT_PORTS_BY_ENV.get(default_port_env, 19876)
    schema_key = _PORT_ENV_TO_SCHEMA_KEY.get(default_port_env)
    try:
        port = int(
            get_config().get_int(schema_key, fallback)
            if schema_key
            else env_str(default_port_env, str(fallback))
        )
    except (ValueError, TypeError):
        logger.warning(f"Invalid port value in env {default_port_env}, using fallback {fallback}")
        port = fallback
    return "127.0.0.1", port


async def _open_connection(
    path: str, *, default_port_env: str = "MT_IPC_EVENTS_PORT"
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """Platform-aware connection: UDS on Linux, TCP on Windows."""
    if _IS_WINDOWS:
        host, port = _resolve_tcp_target(path, default_port_env=default_port_env)
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port),
            timeout=5.0,
        )
        # 鲁棒性加固 #3：客户端侧也禁 Nagle，两端独立决定，单边禁用半解.
        _sock = writer.get_extra_info("socket")
        if _sock is not None:
            try:
                import socket as _socket_mod

                _sock.setsockopt(_socket_mod.IPPROTO_TCP, _socket_mod.TCP_NODELAY, 1)
            except (OSError, AttributeError):
                logger.debug("web_client: TCP_NODELAY 设置失败, 忽略: %r", _sock, exc_info=True)
        return reader, writer
    return await asyncio.wait_for(
        asyncio.open_unix_connection(path),
        timeout=5.0,
    )


EventCallback = Callable[[str, dict[str, Any]], Awaitable[None] | None]
"""事件分发回调签名 ``(event_type, payload) -> None | Awaitable``"""

# CRITICAL FIX: 旧实现 (a) 漏了 `import os`，整个模块直接 ImportError；
#              (b) 即便补上 import，"MT_IPC_RECONNECT_BACKOFF" 配错任何一个数值
#                  都会让 module 在 import 时 ValueError，整个 web 进程起不来.
# 这里加一层兜底：解析失败回落到默认序列.
_DEFAULT_RECONNECT_BACKOFF: list[float] = list(_DEFAULT_RECONNECT_BACKOFF_TUPLE)


def _parse_reconnect_backoff() -> list[float]:
    raw = ""
    try:
        from my_trader_pkg.configs import get_config

        raw = get_config().get_str("ipc.reconnect_backoff", "")
    except ImportError:
        raw = env_str("MT_IPC_RECONNECT_BACKOFF", "")
    if not raw.strip():
        return list(_DEFAULT_RECONNECT_BACKOFF)
    try:
        out = [float(x) for x in raw.split(",") if x.strip()]
    except ValueError:
        logger.warning(
            "MT_IPC_RECONNECT_BACKOFF=%r 不是合法的逗号分隔浮点数，回落到默认 %s",
            raw,
            _DEFAULT_RECONNECT_BACKOFF,
        )
        return list(_DEFAULT_RECONNECT_BACKOFF)
    # 至少留一项；负数视为 0，避免在 asyncio.wait_for(0, ...) 退化的同时不会变成无限等待.
    sane = [max(0.0, v) for v in out] or list(_DEFAULT_RECONNECT_BACKOFF)
    return sane


_RECONNECT_BACKOFF: list[float] = _parse_reconnect_backoff()


def _build_events_retry_policy() -> RetryPolicy:
    """C-14 收敛：委托到 socket_utils.build_ipc_retry_policy.

    MT_IPC_RECONNECT_BACKOFF 环境变量仍可通过 _parse_reconnect_backoff 配置，
    但退避计算统一走 RetryPolicy，确保 jitter / max cap 行为一致.
    """
    return build_ipc_retry_policy(_RECONNECT_BACKOFF)


_EVENTS_RETRY_POLICY = _build_events_retry_policy()


class EventsClient:
    """事件流客户端.

    启动后在后台循环连接 ``events_path``，读到的每条消息触发 ``on_event``.
    支持优雅关闭.
    """

    def __init__(
        self,
        events_path: str | None = None,
        *,
        on_event: EventCallback,
        on_reconnect: Callable[[], Awaitable[None] | None] | None = None,
    ) -> None:
        if events_path is None:
            # ENG-001（2026-08-16）：读 MT_IPC_EVENTS_SOCK 覆盖 —— 引擎侧路径经
            # engine_config 惰性解析可被 .env 定制，web 侧不同源消费会在定制后
            # 两侧分叉断链（此前双方都回落默认值才"碰巧"连通）。
            events_path = env_str("MT_IPC_EVENTS_SOCK") or str(
                Path(_default_runtime_dir()) / "hx_events.sock"
            )
        self._path = events_path
        self._on_event = on_event
        self._on_reconnect = on_reconnect

        self._task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._connected: bool = False
        self._last_seqs: dict[str, int] = {}
        self._last_global_seq: int = 0

    @property
    def connected(self) -> bool:
        return self._connected

    def start(self) -> None:
        """启动事件接收循环（需要在 asyncio loop 内调用）."""
        if self._task is not None and not self._task.done():
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError as e:
            raise RuntimeError(
                "EventsClient.start() 必须在运行中的 asyncio 事件循环内调用."
                "请确保在 async 函数或 asyncio.run() 内调用此方法."
            ) from e
        self._stop_event.clear()
        self._task = asyncio.create_task(self._run(), name="events_client_loop")

    async def stop(self) -> None:
        """请求停止并等待协程退出."""
        self._stop_event.set()
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=3.0)
            except TimeoutError:
                self._task.cancel()
            except Exception as e:
                logger.debug(f"events client stop: {e}")

    async def _run(self) -> None:
        attempt = 0
        _SHORT_LIVED_CONNECTION_SEC: float = 3.0
        while not self._stop_event.is_set():
            try:
                reader, writer = await _open_connection(self._path)
            except (FileNotFoundError, ConnectionRefusedError, OSError) as e:
                delay = _EVENTS_RETRY_POLICY.delay_for_attempt(attempt + 1)
                logger.warning(f"连接 events 失败 ({e})，{delay:.1f}s 后重试")
                attempt += 1
                await self._sleep_or_stop(delay)
                continue

            self._connected = True
            logger.info(f"events 已连接 → {self._path}")
            conn_started = clock.monotonic_sec()

            if self._on_reconnect is not None:
                try:
                    r = self._on_reconnect()
                    if asyncio.iscoroutine(r):
                        await r
                except Exception as e:
                    logger.exception(f"on_reconnect 钩子异常: {e}")

            try:
                await self._read_loop(reader, writer)
            except Exception as e:
                logger.warning(f"events 读循环异常: {type(e).__name__}: {e}")
            finally:
                self._connected = False
                try:
                    if not writer.is_closing():
                        writer.close()
                except Exception as e:
                    logger.debug(f"writer.close() failed: {e}")
                try:
                    await writer.wait_closed()
                except Exception as e:
                    logger.debug(f"writer.wait_closed() failed: {e}")

            if self._stop_event.is_set():
                break

            # 连接存活足够久才视为"稳定" → 重置 attempt；否则继续退避，
            # 避免 server 接受连接后立即断链导致我们陷入 tight loop.
            conn_duration = clock.monotonic_sec() - conn_started
            if conn_duration >= _SHORT_LIVED_CONNECTION_SEC:
                attempt = 0
                logger.info("events 断线，进入重连流程")
            else:
                delay = _EVENTS_RETRY_POLICY.delay_for_attempt(attempt + 1)
                logger.warning(f"events 短命连接（{conn_duration:.2f}s），退避 {delay:.1f}s 后重试")
                attempt += 1
                await self._sleep_or_stop(delay)

    async def _read_loop(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        # L11 修复：HEARTBEAT_TIMEOUT 从 25s → 15s，二次检查上限从 50s → 30s.
        # 极速交易系统对"假死"检测时延敏感——50s 才发现 Engine 卡住意味着
        # 30+ 秒看不到行情、风控数据陈旧.15s/30s 在 30s 心跳间隔下仍留有
        # 一倍的容忍度，不会因网络抖动误触发；环境变量 ``MT_IPC_HEARTBEAT_TIMEOUT``
        # 可在专用网络下进一步收紧.
        try:
            HEARTBEAT_TIMEOUT: float = max(5.0, min(_ipc_cfg.heartbeat_timeout(), 60.0))
        except (ValueError, TypeError):
            HEARTBEAT_TIMEOUT = 15.0

        # ACK 投递参数
        try:
            ACK_INTERVAL: float = max(0.5, min(_ipc_cfg.ack_interval(), 15.0))
        except (ValueError, TypeError):
            ACK_INTERVAL = 1.0

        # Keepalive：Engine 端 read_control 默认 15s ACK 超时即断连.静默期 seqs 不变会让 ACK 不发，
        # 进而被 Engine 判死.强制每 KEEPALIVE_INTERVAL 至少发一次 ACK 帧作为存活信号.
        try:
            KEEPALIVE_INTERVAL: float = max(1.0, min(_ipc_cfg.ack_keepalive_interval(), 30.0))
        except (ValueError, TypeError):
            KEEPALIVE_INTERVAL = 5.0

        # A-16 收敛 (2026-05-09): 帧读超时走 ConfigManager 单源.
        hello = await asyncio.wait_for(
            messages.read_frame(reader),
            timeout=_ipc_cfg.frame_read_timeout(),
        )
        if hello is None:
            logger.warning("events 握手失败：连接后收到 EOF")
            return
        hello_type = str(hello.get("type", ""))
        if hello_type != messages.EVT_HELLO:
            logger.warning(
                f"events 握手失败：期望 hello，收到 {hello_type}.对端可能运行不兼容的 IPC 协议版本."
            )
            return
        hello_payload = hello.get("payload") or {}
        if not isinstance(hello_payload, dict):
            hello_payload = {}
        peer_version = hello_payload.get("protocol_version", 0)
        if not isinstance(peer_version, int):
            peer_version = 0
        ok, detail = messages.check_protocol_version(peer_version)
        if not ok:
            logger.warning(f"events 握手失败：{detail}")
            return
        ack_extra: dict[str, Any] = {}
        if self._last_seqs:
            ack_extra["last_seqs"] = dict(self._last_seqs)
        challenge = hello_payload.get("challenge", "")
        if isinstance(challenge, str) and challenge:
            ipc_secret = messages.get_ipc_secret()
            if ipc_secret:
                ack_extra["hmac_response"] = messages.compute_ipc_hmac(ipc_secret, challenge)
        try:
            await messages.write_frame(writer, messages.create_hello_ack(ack_extra))
        except Exception as e:
            logger.warning(f"events 握手失败：发送 hello_ack 错误 {e}")
            return
        logger.info(f"events 握手成功：{detail}")
        # P2-20260520-04 FIX: 握手后重置 _last_global_seq 以应对 Engine 重启场景.
        # 旧实现假设 seq 跨 Engine 进程单调, 但 messages._EVENT_SEQ_COUNTER 是模块级
        # itertools.count(1), Engine 重启后从 1 重新计数, 长连 Web 客户端的旧高水位
        # 致新事件 seq <= 旧水位被静默 continue 丢弃, 监控面板冻结直到新 seq 爬过
        # 旧水位 (实测可达整个交易时段). 重置后:
        # - Engine 未重启时: ack_extra["last_seqs"] (上文 342-343 行已发送) 让 Engine
        #   重放 seq > 旧 per-type 水位的增量, 这些 replay 帧 seq > 0 均通过, 行为等价;
        # - Engine 已重启时: replay count=0, 新事件 seq=1,2,3... 不再被旧高水位过滤.
        # gap≥3 检测在 _last_global_seq > 0 时才生效 (438 行), 重置后首帧自动跳过 gap
        # 检查, 这是 reconnect 边界期望的行为 (Engine 内部 per-type 增量重放兜底).
        self._last_global_seq = 0

        _ack_counter = 0
        _ack_sent_seqs: dict[str, int] = {}
        _first_ack = True
        _last_ack_sent_ts: float = 0.0
        # 重放窗口标记 (2026-08-08 联调 F-3): Engine 增量重放可能经折叠产生
        # 不连续 global seq (见底下 gap 检测注释), 窗口内的 seq 跳变是"折叠产物"
        # 而非丢帧, 不得触发 gap≥3 重连, 否则每条新连接都在重放流中误判丢失
        # → 重连再重放, 永不收敛 (实测短命连接 0.28s, engine.online 恒 false).
        # 窗口关闭 (EVT_REPLAY_DONE) 后 live 帧的丢帧判定不受影响.
        _in_replay = False

        async def _ack_sender() -> None:
            nonlocal _ack_sent_seqs, _first_ack, _last_ack_sent_ts
            try:
                while not self._stop_event.is_set():
                    await asyncio.sleep(ACK_INTERVAL)
                    if self._stop_event.is_set():
                        break
                    _current_seqs = dict(self._last_seqs)
                    _now = clock.monotonic_sec()
                    _should_send = (
                        _first_ack
                        or _current_seqs != _ack_sent_seqs
                        or (_now - _last_ack_sent_ts) >= KEEPALIVE_INTERVAL
                    )
                    if _should_send:
                        try:
                            ack_msg = messages.create_events_ack(_current_seqs)
                            await messages.write_frame(writer, ack_msg)
                            _ack_sent_seqs = _current_seqs
                            _last_ack_sent_ts = _now
                            _first_ack = False
                        except (ConnectionError, BrokenPipeError, OSError) as e:
                            logger.debug(f"events ack 发送失败: {e}")
                            break
                        except Exception as e:
                            logger.warning(f"events ack 发送异常: {e}")
            except asyncio.CancelledError:
                logger.debug("web_client: ack_sender 已取消, 正常退出", exc_info=True)
            except Exception as e:
                logger.debug(f"events _ack_sender 退出: {e}")

        ack_task = asyncio.create_task(_ack_sender())

        # 用 monotonic 单独跟踪 heartbeat 时间，区分"心跳还在跳"与"任意帧抵达"，
        # 避免大量普通事件抵达时无法发现 heartbeat 任务死亡.
        last_heartbeat = clock.monotonic_sec()
        try:
            while not self._stop_event.is_set():
                try:
                    msg = await asyncio.wait_for(
                        messages.read_frame(reader), timeout=HEARTBEAT_TIMEOUT
                    )
                except TimeoutError:
                    logger.warning(
                        f"events 心跳超时（{HEARTBEAT_TIMEOUT:.0f}s 无数据），Engine 可能假死，触发重连"
                    )
                    return
                if msg is None:
                    return
                event_type = str(msg.get("type", ""))
                payload = msg.get("payload") or {}
                if not isinstance(payload, dict):
                    payload = {}
                # 任何已解析事件均视为心跳刷新（EVT_HEARTBEAT 由 Engine 周期广播
                # + 握手后首帧下发, 见 engine_server._heartbeat_broadcast）
                last_heartbeat = clock.monotonic_sec()
                if event_type == "heartbeat":
                    continue
                if event_type == messages.EVT_REPLAY:
                    _in_replay = True
                    _n = (
                        int(payload.get("count", 0)) if isinstance(payload.get("count"), int) else 0
                    )
                    logger.info(f"events 接收到增量重放: {_n} 条事件")
                    continue
                if event_type == messages.EVT_REPLAY_DONE:
                    _in_replay = False
                    logger.info("events 增量重放完成，进入正常接收")
                    continue
                if event_type in (messages.EVT_HELLO, messages.EVT_HELLO_ACK):
                    logger.debug("events 收到握手帧 %s（已握手完成，跳过）", event_type)
                    continue

                # 序列号间隙检测与去重：全局 seq 检测真正的丢帧，per-type 仅用于 ack
                _msg_seq = msg.get("seq")
                if isinstance(_msg_seq, int) and _msg_seq > 0:
                    if _msg_seq <= self._last_global_seq:
                        continue
                    # 全局 seq 1 的间隙属正常（不同事件类型交替发射），≥3 才触发重连
                    # F-3: 重放窗口 (EVT_REPLAY ~ EVT_REPLAY_DONE) 内 Engine 增量重放经折叠
                    # 可能产生不连续 global seq，属"折叠产物"而非丢帧，不得触发重连 —— 否则
                    # 每条新连接都在重放流中误判丢失 → 重连再重放，永不收敛.
                    if (
                        self._last_global_seq > 0
                        and _msg_seq > self._last_global_seq + 2
                        and not _in_replay
                    ):
                        gap = _msg_seq - self._last_global_seq - 1
                        logger.warning(
                            f"events 检测到事件丢失: global seq {self._last_global_seq}→{_msg_seq}"
                            f"（缺失 {gap} 条），触发重连以增量补齐"
                        )
                        return
                    self._last_global_seq = _msg_seq
                    self._last_seqs[event_type] = _msg_seq
                    _ack_counter += 1

                # 即便有大量普通事件，也要单独检查 heartbeat 鲜度.
                if clock.monotonic_sec() - last_heartbeat > HEARTBEAT_TIMEOUT * 2:
                    logger.warning(
                        "events 长时间未收到 heartbeat（已超过 %.0fs），怀疑 Engine 心跳任务异常，触发重连",
                        HEARTBEAT_TIMEOUT * 2,
                    )
                    return
                try:
                    result = self._on_event(event_type, payload)
                    if asyncio.iscoroutine(result):
                        await result
                except Exception as e:
                    logger.exception(f"事件 handler ({event_type}) 异常: {e}")
        finally:
            ack_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await ack_task

    async def _sleep_or_stop(self, seconds: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._stop_event.wait(), timeout=seconds)


class CommandClient:
    """命令通道客户端.

    维持一条长连接到 ``cmds_path``，并发 :meth:`send` 时按 ``id`` 路由
    响应给对应的 Future.
    """

    def __init__(
        self,
        cmds_path: str | None = None,
        *,
        default_timeout: float = 12.0,
    ) -> None:
        if cmds_path is None:
            # ENG-001（2026-08-16）：同 events 侧 —— 读 MT_IPC_CMDS_SOCK 覆盖，
            # 与引擎侧惰性解析同源，防定制后两侧路径分叉。
            cmds_path = env_str("MT_IPC_CMDS_SOCK") or str(
                Path(_default_runtime_dir()) / "hx_cmds.sock"
            )
        self._path = cmds_path
        # G-002: 默认等待必须 ≥ 引擎命令执行超时 (engine_server._CMD_EXEC_TIMEOUT=10s)。
        # 慢命令在 3~10s 内成功时旧 3s 默认会假超时, 用户重试(新 message_id)绕过
        # 引擎幂等缓存 → 重复下单。取值 12s = 10s + 2s 余量。
        self._default_timeout = default_timeout

        self._writer: asyncio.StreamWriter | None = None
        self._reader: asyncio.StreamReader | None = None
        self._reader_task: asyncio.Task[None] | None = None
        # 握手完成标志：仅当 hello_ack 已被本端 drain 完毕、协议握手通过后才置位。
        # 之前 fast-path 仅检查 writer 非 None，导致并发 send 在握手未完成时
        # 把 req_snapshot 字节先写入 buffer，server 收到的首帧 ≠ hello_ack 而拒绝。
        self._handshake_done: bool = False
        self._connect_lock = asyncio.Lock()
        self._pending: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._closed: bool = False
        self._health_task: asyncio.Task[None] | None = None
        self._health_interval: float = max(5.0, min(_ipc_cfg.cmd_health_interval(), 120.0))
        self._reconnect_backoff: list[float] = list(_DEFAULT_RECONNECT_BACKOFF_TUPLE)
        try:
            _raw_retry = _ipc_cfg.cmd_retry()
            self._max_retries: int = max(0, min(_raw_retry, 10))
        except (ValueError, TypeError):
            self._max_retries = 3
        try:
            _raw_retry_backoff = _ipc_cfg.cmd_retry_backoff()
            _cmd_base_delay: float = max(0.1, min(_raw_retry_backoff, 5.0))
        except (ValueError, TypeError):
            _cmd_base_delay = 0.5
        self._cmd_retry_policy = RetryPolicy(
            max_attempts=self._max_retries + 1,
            base_delay=_cmd_base_delay,
            backoff_factor=2.0,
            max_delay=15.0,
            jitter=True,
        )

    async def close(self) -> None:
        """优雅关闭：等待 reader_task 真正终止，再清理 pending.

        若 reader_task 未终止就返回，调用方在 close() 之后立刻重建客户端
        可能与旧 reader 的 finally 产生竞态（同时持有 _pending 引用）.
        """
        self._closed = True
        if self._health_task is not None:
            self._health_task.cancel()
            with contextlib.suppress(TimeoutError, asyncio.CancelledError):
                await asyncio.wait_for(self._health_task, timeout=1.0)
            self._health_task = None
        if self._reader_task is not None:
            self._reader_task.cancel()
            try:
                await asyncio.wait_for(self._reader_task, timeout=2.0)
            except (TimeoutError, asyncio.CancelledError):
                logger.debug("web_client: reader_task 超时/取消, 已退出", exc_info=True)
            except Exception as e:
                logger.debug(f"close: reader_task exit: {e}")
            self._reader_task = None
        if self._writer is not None:
            try:
                if not self._writer.is_closing():
                    self._writer.close()
                await self._writer.wait_closed()
            except Exception as e:
                logger.debug(f"close writer failed: {e}")
            self._writer = None
            self._reader = None
        self._handshake_done = False
        # 兜底：若 reader 的 finally 已执行，下面这段是 no-op
        for fut in list(self._pending.values()):
            if not fut.done():
                fut.set_exception(ConnectionError("CommandClient closed"))
        self._pending.clear()

    async def send(
        self,
        cmd_type: str,
        payload: dict[str, Any] | None = None,
        *,
        timeout: float | None = None,
        message_id: str | None = None,
    ) -> dict[str, Any]:
        """发送一条命令并等待回执.

        失败时自动重试（指数退避），截至 ``_max_retries`` 次.

        Returns
        -------
        dict
            ack payload，约定含 ``success`` 字段.

        Raises
        ------
        asyncio.TimeoutError
            超时（含所有重试尝试）未收到 ack.
        ConnectionError
            底层连接不可达，且已用尽所有重试次数.
        """
        if self._closed:
            raise ConnectionError("CommandClient closed")

        # IPC-P0-03/P1-03: 整个 send(含全部重试)复用同一 message_id。引擎幂等
        # 缓存以帧 id 为键 —— 若每次重试生成新 id,"帧已送达引擎、ack 因断连丢失"
        # 的命令会被引擎当作全新命令重复执行(下单/撤单重复)。复用同一 id 后:
        # 原命令已成功 → 命中成功缓存拿到同一 ack;仍在执行 → 收到 in-progress
        # 拒绝(fail-safe);已失败 → 占位已清,正常重跑。
        # IPC8-#2 (2026-09-15): 允许调用方传入固定 message_id —— 外层重试若各自
        # 生成新 id, 会把「已送达但 ack 丢失」的命令变成引擎视角的新命令重复执行。
        if message_id is None:
            message_id = messages.new_message_id()
        last_error: Exception | None = None
        for attempt in range(self._max_retries + 1):
            try:
                return await self._send_once(
                    cmd_type, payload, timeout=timeout, message_id=message_id
                )
            except TimeoutError:
                raise
            except ConnectionError as e:
                last_error = e
                if attempt < self._max_retries:
                    delay = self._cmd_retry_policy.delay_for_attempt(attempt + 1)
                    logger.warning(
                        f"命令 {cmd_type} 发送失败 (attempt {attempt + 1}/{self._max_retries + 1})，"
                        f"{delay:.1f}s 后重试: {e}"
                    )
                    await asyncio.sleep(delay)
                else:
                    raise ConnectionError(
                        f"send {cmd_type} failed after {self._max_retries + 1} attempts"
                    ) from last_error
            except Exception:
                raise
        raise ConnectionError(
            f"send {cmd_type} failed after {self._max_retries + 1} attempts"
        ) from last_error

    async def _send_once(
        self,
        cmd_type: str,
        payload: dict[str, Any] | None = None,
        *,
        timeout: float | None = None,
        message_id: str | None = None,
    ) -> dict[str, Any]:
        """单次命令发送（无重试）.

        message_id 由 :meth:`send` 在重试循环外生成并跨 attempt 复用,
        以保证引擎侧幂等缓存在断连重试场景下仍以同一键去重.
        """
        await self._ensure_connected()

        msg = messages.create_message(cmd_type, payload, message_id=message_id)
        cmd_id = msg["id"]
        # A-22 (2026-05-09 批次 3): 跨进程 trace_id — envelope 里 trace_id 是
        # server 端 dispatcher 注入 contextvar 用的同一个 id，这里在 web
        # 命令出站期间也把它压到本地 contextvar，让重试 / 连接重置 / 超时等
        # 客户端日志能与 server 端审计同 trace 对齐.
        from my_trader_pkg.common.tracing import use_trace_id as _use_trace

        _tid = str(msg.get("trace_id", "")) or None
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._pending[cmd_id] = fut

        try:
            if self._writer is None:
                raise RuntimeError("CommandClient writer is None, not connected")
            with _use_trace(_tid):
                await messages.write_frame(self._writer, msg)
        except ValueError:
            # F-029: 编码/帧长校验失败(如 payload 超 MAX_FRAME_SIZE)发生在
            # 任何字节写入之前 —— 连接仍健康。旧实现把它包装成 ConnectionError
            # 并 reset 连接:上层路由会误判「引擎不可达」→ 503,且 send() 的退避
            # 重试会对同一必然失败的载荷反复重试。此处原样上抛,不 reset、不重试。
            self._pending.pop(cmd_id, None)
            raise
        except Exception as e:
            self._pending.pop(cmd_id, None)
            await self._reset_connection()
            raise ConnectionError(f"send {cmd_type} failed: {e}") from e

        try:
            with _use_trace(_tid):
                return await asyncio.wait_for(
                    fut, timeout=timeout if timeout is not None else self._default_timeout
                )
        finally:
            self._pending.pop(cmd_id, None)

    # ------------------------------------------------------------------
    async def _ensure_connected(self) -> None:
        # 必须等握手完成才返回。仅检查 writer 状态会让并发 send 在握手未完成时
        # 把 req_xxx 字节先于 hello_ack 写入 buffer → server 端首帧 ≠ hello_ack → 握手拒绝。
        if self._handshake_done and self._writer is not None and not self._writer.is_closing():
            return
        async with self._connect_lock:
            if self._handshake_done and self._writer is not None and not self._writer.is_closing():
                return
            self._handshake_done = False
            if self._reader_task is not None and not self._reader_task.done():
                old_task = self._reader_task
                old_task.cancel()
                try:
                    await asyncio.wait_for(old_task, timeout=1.0)
                except TimeoutError:
                    # 建议2 (2026-08-08): 取消后 1s 内未退出 —— 极端线程阻塞/卡死
                    # 场景下旧读循环可能短暂与新读循环并存（对象引用守卫已把误杀风险
                    # 降到最低）。显式告警以便观测该极端场景是否真实发生。
                    logger.warning("cmds 旧 reader_task 取消后 1s 内未退出，新读循环可能短暂并存")
                except (asyncio.CancelledError, Exception):
                    # 正常取消完成（CancelledError）或对端异常 —— 保持静默，与旧语义等价
                    logger.debug("web_client: reader_task 退出: %r", old_task, exc_info=True)
                self._reader_task = None
            try:
                self._reader, self._writer = await _open_connection(
                    self._path, default_port_env="MT_IPC_CMDS_PORT"
                )
            except (FileNotFoundError, ConnectionRefusedError, OSError) as e:
                raise ConnectionError(f"connect cmds socket {self._path} failed: {e}") from e

            # A-16 收敛 (2026-05-09): 帧读超时走 ConfigManager 单源.
            hello = await asyncio.wait_for(
                messages.read_frame(self._reader),
                timeout=_ipc_cfg.frame_read_timeout(),
            )
            if hello is None:
                if self._writer and not self._writer.is_closing():
                    self._writer.close()
                    await self._writer.wait_closed()
                self._writer = None
                self._reader = None
                raise ConnectionError(
                    "cmds 握手失败：连接后收到 EOF.对端可能运行不兼容的 IPC 协议版本."
                )
            hello_type = str(hello.get("type", ""))
            if hello_type != messages.EVT_HELLO:
                if self._writer and not self._writer.is_closing():
                    self._writer.close()
                    await self._writer.wait_closed()
                self._writer = None
                self._reader = None
                raise ConnectionError(
                    f"cmds 握手失败：期望 hello，收到 {hello_type}."
                    f"对端可能运行不兼容的 IPC 协议版本."
                )
            hello_payload = hello.get("payload") or {}
            if not isinstance(hello_payload, dict):
                hello_payload = {}
            peer_version = hello_payload.get("protocol_version", 0)
            if not isinstance(peer_version, int):
                peer_version = 0
            ok, detail = messages.check_protocol_version(peer_version)
            if not ok:
                if self._writer and not self._writer.is_closing():
                    self._writer.close()
                    await self._writer.wait_closed()
                self._writer = None
                self._reader = None
                raise ConnectionError(f"cmds 握手失败：{detail}")

            ack_extra: dict[str, Any] = {}
            challenge = hello_payload.get("challenge", "")
            if isinstance(challenge, str) and challenge:
                ipc_secret = messages.get_ipc_secret()
                if ipc_secret:
                    ack_extra["hmac_response"] = messages.compute_ipc_hmac(ipc_secret, challenge)

            ack = messages.create_hello_ack(ack_extra)
            await messages.write_frame(self._writer, ack)
            logger.info(f"cmds 握手成功：{detail}")

            try:
                self._reader_task = asyncio.create_task(self._read_loop(), name="cmd_client_reader")
            except RuntimeError as exc:
                if self._writer:
                    try:
                        if not self._writer.is_closing():
                            self._writer.close()
                        await self._writer.wait_closed()
                    except Exception as e:
                        logger.debug(f"wait_closed failed: {e}")
                self._writer = None
                self._reader = None
                raise ConnectionError("Failed to create reader task") from exc
            # 握手完整完成（ack 已被 drain、reader_task 就绪），后续 send 才允许 write_frame。
            self._handshake_done = True
            logger.info(f"cmds 已连接 → {self._path}")
            if self._health_task is None or self._health_task.done():
                self._health_task = asyncio.create_task(
                    self._health_loop(), name="cmd_client_health"
                )

    async def _read_loop(self) -> None:
        # 身份守卫修复 (2026-08-08): 在循环入口捕获本实例绑定的 reader/writer。
        # 旧实现把 ``my_writer = self._writer`` 放在 finally 里捕获，随后
        # ``id(self._writer) == my_writer_id`` 恒为真 —— 守卫完全失效。
        # 失效场景：_ensure_connected 取消本任务但 wait_for 超时（1s）被吞掉后，
        # 新连接 (R2/W2) 已建立，而本"僵尸读循环"的 finally 才执行 ——
        # 恒真守卫会把**新连接**的 pending 全部 set_exception、self._writer 置 None
        # 并 close 掉 W2，健康连接被旧循环误杀；同时循环体若再次迭代还会从
        # self._reader（已是 R2）抢读 ack 帧。绑定局部引用后两处置零风险。
        my_reader = self._reader
        my_writer = self._writer
        try:
            while True:
                if my_reader is None:
                    raise RuntimeError("CommandClient reader is None, not connected")
                msg = await messages.read_frame(my_reader)
                if msg is None:
                    break
                msg_id = str(msg.get("id", ""))
                fut = self._pending.get(msg_id)
                if fut is None or fut.done():
                    logger.debug(f"未匹配的 ack id={msg_id} type={msg.get('type')}")
                    continue
                payload = msg.get("payload") or {}
                if not isinstance(payload, dict):
                    payload = {"success": False, "error": "invalid payload"}
                try:
                    fut.set_result(payload)
                except (asyncio.InvalidStateError, asyncio.CancelledError):
                    logger.debug(f"Future for {msg_id} already resolved, skipping ack")
        except (
            asyncio.IncompleteReadError,
            ValueError,
            ConnectionError,
            OSError,
        ) as e:
            # 协议 / 网络异常：都视为"对端连接结束"，info 级别足够，不刷栈
            logger.info(f"cmds 读循环结束: {type(e).__name__}({e})")
        except asyncio.CancelledError:
            logger.debug("web_client: cmds 读循环已取消, 正常退出", exc_info=True)
        except Exception as e:
            logger.exception(f"cmds 读循环异常: {e}")
        finally:
            # 仅当当前共享状态仍属于本循环绑定的连接时才清理；
            # 否则说明 _ensure_connected/_reset_connection 已接管并可能装好
            # 新连接，本循环只负责关掉自己那个旧 writer。
            if self._writer is my_writer:
                pending_copy = dict(self._pending)
                self._pending.clear()
                self._writer = None
                self._reader = None
                for fut in pending_copy.values():
                    if not fut.done():
                        try:
                            fut.set_exception(ConnectionError("cmds channel disconnected"))
                        except Exception as e:
                            logger.warning(f"Future set_exception failed: {e}")
            if my_writer is not None and self._writer is not my_writer:
                try:
                    if not my_writer.is_closing():
                        my_writer.close()
                    await my_writer.wait_closed()
                except Exception:
                    logger.debug("Old writer close failed during disconnect")

    async def _reset_connection(self) -> None:
        """断开当前连接（不标记 _closed）；下次 send() 会重连.

        关键：等待 reader_task 退出后再置 None，避免与后续 _ensure_connected
        产生"新旧 reader 并存"的竞态（两个 reader 同时读/写 self._pending）.

        CRITICAL FIX: 保存旧 writer 引用，只关闭旧 writer，避免关闭
        _ensure_connected 可能新建的 writer（竞态条件修复）.
        """
        pending_copy = dict(self._pending)
        self._pending.clear()
        for fut in pending_copy.values():
            if not fut.done():
                try:
                    fut.set_exception(ConnectionError("Connection reset"))
                except Exception as e:
                    logger.warning(f"Future set_exception failed during reset: {e}")

        old_task = self._reader_task
        old_writer = self._writer
        self._reader_task = None
        self._writer = None
        self._reader = None
        self._handshake_done = False
        if old_task is not None:
            old_task.cancel()
            try:
                await asyncio.wait_for(old_task, timeout=1.0)
            except (TimeoutError, asyncio.CancelledError):
                logger.debug("web_client: reset 旧 reader_task 退出: %r", old_task, exc_info=True)
            except Exception as e:
                logger.debug(f"_reset: reader_task exit: {e}")
        if old_writer is not None:
            try:
                if not old_writer.is_closing():
                    old_writer.close()
                await old_writer.wait_closed()
            except Exception as e:
                logger.debug(f"_reset: close old writer failed: {e}")

    async def _health_loop(self) -> None:
        """主动健康检查：定期探测命令通道连通性，断线时自动重连."""
        attempt = 0
        while not self._closed:
            await asyncio.sleep(self._health_interval)
            closed: bool = self._closed
            if closed:
                break
            if self._writer is not None and not self._writer.is_closing():
                attempt = 0
                continue
            logger.warning("cmds 健康检查：连接已断开，尝试主动重连...")
            try:
                await self._ensure_connected()
                attempt = 0
                logger.info("cmds 主动重连成功")
            except Exception as e:
                # R4-02-IPC 修复 + 二次审计修补(2026-06-12): 旧实现计算了
                # _cmd_retry_policy.delay_for_attempt() 但**从未 await sleep**,
                # 退避完全失效, 连续重连失败时按 _health_interval 紧循环刷日志
                # 抢占 GIL. 第一次修复加 sleep, 但日志与实际退避不一致 ——
                # 实际退避 = delay + _health_interval (因为 while 循环开头
                # 还有 await sleep(_health_interval)), 但日志只说 delay.
                # 二次修补: 在 sleep(delay) 之前**先** await
                # sleep(_health_interval), 让总退避更接近指数退避语义.
                # 同时 attempt 重置后再 delay_for_attempt, 与旧版数值等价.
                attempt += 1
                delay = self._cmd_retry_policy.delay_for_attempt(attempt)
                logger.warning(
                    "cmds 主动重连失败 (%d 次): %s, 实际 %.1fs 后重试 (delay=%.1fs + 周期 %.1fs)",
                    attempt,
                    e,
                    delay + self._health_interval,
                    delay,
                    self._health_interval,
                )
                await asyncio.sleep(delay)

    def _persist_emergency_fallback(
        self,
        cmd_type: str,
        payload: dict[str, Any] | None,
        error: Exception | None,
    ) -> Path:
        """I-P1-6: IPC 全失败时将紧急命令写入本地降级文件, 避免静默丢失."""
        fallback_dir = Path("logs") / "emergency_fallback"
        fallback_dir.mkdir(parents=True, exist_ok=True)
        record = {
            "cmd_type": cmd_type,
            "payload": payload or {},
            "error": str(error) if error is not None else None,
            "timestamp": time.time(),
        }
        # G-018: 毫秒时间戳 + 8 位随机后缀, 同毫秒多次失败不互相覆盖
        path = fallback_dir / f"emergency_{int(time.time() * 1000)}_{uuid.uuid4().hex[:8]}.json"
        path.write_text(
            json.dumps(record, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
        )
        return path

    async def send_emergency(
        self, cmd_type: str, payload: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        """发送紧急命令（如紧急停止），使用更短超时和重试.

        紧急命令享有最高优先级：
        1. 连接失败时立即重试（不等待健康检查）
        2. 使用 1 秒超时（符合项目规则 10.3 的 1 秒 SLO）
        3. 最多重试 3 次
        4. IPC 全失败时写入 ``logs/emergency_fallback/`` 降级文件 (I-P1-6)
        """
        max_retries = 3
        last_error: Exception | None = None
        # IPC8-#2 (2026-09-15): 外层重试复用同一 message_id —— 引擎幂等缓存以帧 id
        # 为键, 新 id 会让「帧已送达但 ack 丢失」的紧急命令被当新命令重复执行。
        emergency_message_id = messages.new_message_id()
        for attempt in range(max_retries):
            try:
                return await self.send(
                    cmd_type, payload, timeout=1.0, message_id=emergency_message_id
                )
            except ConnectionError as e:
                last_error = e
                logger.warning(
                    "紧急命令发送失败 (attempt %d/%d): %s",
                    attempt + 1,
                    max_retries,
                    e,
                )
                if attempt < max_retries - 1:
                    await self._reset_connection()
                    try:
                        await self._ensure_connected()
                    except Exception as conn_err:
                        logger.warning("紧急命令重连失败: %s", conn_err)
            except TimeoutError as e:
                last_error = e
                logger.warning(
                    "紧急命令超时 (attempt %d/%d)",
                    attempt + 1,
                    max_retries,
                )
        try:
            fallback_path = self._persist_emergency_fallback(cmd_type, payload, last_error)
            logger.critical(
                "紧急命令 IPC 全部失败, 已写入降级文件: %s (cmd=%s)",
                fallback_path,
                cmd_type,
            )
        except (OSError, TypeError) as e:
            # G-018: 兜底文件写失败不得掩盖原始错误 —— 调用方只关心命令通道失败,
            # 原始 ConnectionError/TimeoutError 仍需原样上抛。
            logger.critical("紧急命令 IPC 全部失败, 且降级文件写入失败: %s (cmd=%s)", e, cmd_type)
        raise ConnectionError(f"紧急命令发送失败（{max_retries} 次重试后）: {last_error}")
