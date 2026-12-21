"""Strategy Worker 端的 IPC Client（步 B Phase 1 骨架）.

定位
----
对 :class:`~ipc.strategy_server.StrategyIPCServer` 的客户端镜像.
提供 ``connect`` / ``send_command`` / ``run_forever`` 三大原语，
事件回调通过 :meth:`set_event_handler` 注入（一般由 ``WorkerEngine`` 注入）.

不提供事项
----------
- 自动重连退避（在 Phase 2 联调时可借鉴 ``ipc/web_client.py`` 实现，单独叠一层）
- 命令-回执显式 await（命令默认 fire-and-forget；ack 走事件流，由调用方
  按需在 event_handler 中根据 message id 关联）

线程模型
--------
单 asyncio loop（Worker 主 loop）.connect / send / receive 都在该 loop 内串行.
"""

from __future__ import annotations

import asyncio
import logging
import sys
from collections.abc import Awaitable, Callable
from typing import Any

from my_trader_pkg.common.tracing import use_trace_id as _use_trace

from . import messages
from .socket_utils import (
    DEFAULT_IPC_RECONNECT_BACKOFF as _DEFAULT_RECONNECT_BACKOFF,
)
from .socket_utils import (
    _enable_tcp_nodelay,
    build_ipc_retry_policy,
    default_strategy_socket_path,
    parse_tcp_path,
)

# C4-01 收敛 (2026-05-09): 协议版本协商
from .strategy_protocol import (
    CMD_STRATEGY_HELLO,
    # 信任边界专项 (2026-09-15, F-2): HMAC 挑战-响应
    CMD_STRATEGY_HMAC_RESPONSE,
    # IPC-P0-02 (2026-06-12): 心跳
    CMD_STRATEGY_PONG,
    EVT_STRATEGY_HELLO_ACK,
    EVT_STRATEGY_HMAC_CHALLENGE,
    EVT_STRATEGY_PING,
    HEARTBEAT_MIN_VERSION,
    MIN_STRATEGY_PEER_VERSION,
    STRATEGY_PROTOCOL_VERSION,
    HelloPayload,
    check_strategy_version,
)

logger = logging.getLogger(__name__)

_IS_WINDOWS = sys.platform.startswith("win")

EventHandler = Callable[[str, dict[str, Any]], Awaitable[None]]
"""事件分发回调签名：``async (msg_type, payload) -> None``."""


class StrategyIPCClient:
    """Worker 端 IPC 客户端.

    使用方式::

        client = StrategyIPCClient(default_strategy_socket_path())
        client.set_event_handler(my_handler)
        await client.connect()
        await client.send_command(CMD_REGISTER_STRATEGY, payload)
        await client.run_forever()
    """

    def __init__(
        self,
        socket_path: str,
        *,
        connect_timeout: float = 5.0,
        reconnect_backoff: tuple[float, ...] | None = None,
        on_reconnect: Callable[[], Awaitable[None] | None] | None = None,
        on_disconnect: Callable[[], Awaitable[None] | None] | None = None,
        heartbeat_timeout: float | None = None,
    ) -> None:
        self._socket_path = socket_path
        self._connect_timeout = connect_timeout
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._event_handler: EventHandler | None = None
        self._send_lock = asyncio.Lock()
        self._closed = False
        self._reconnect_backoff = (
            tuple(reconnect_backoff) if reconnect_backoff else _DEFAULT_RECONNECT_BACKOFF
        )
        # C-14 收敛：委托到 socket_utils.build_ipc_retry_policy，统一退避计算
        self._retry_policy = build_ipc_retry_policy(self._reconnect_backoff)
        # 鲁棒性加固：on_reconnect 在每次（重新）建立连接成功后触发，
        # 让 WorkerEngine 重新走 register/subscribe 流程；on_disconnect
        # 在断线时触发，让上层清理 _pending_intents 等"上一条命的状态".
        self._on_reconnect = on_reconnect
        self._on_disconnect = on_disconnect
        self._stop_event = asyncio.Event()
        # C4-01 收敛 (2026-05-09): HFT 端协议版本 (握手成功后写入).
        self._peer_protocol_version: int = 0
        # IPC-P0-02 (2026-06-12): HFT 端 v>=2 时 run_forever 的读超时.
        # HFT 周期发 PING(默认 10s) → 正常链路必有入站流量; 超过该时长
        # 静默说明 HFT 挂死/链路僵死 → 断开走 on_disconnect(drain 在途
        # intent 为 CONNECTION_LOST)+ 重连. <=0 禁用. 必须 > HFT 端
        # MT_IPC_STRATEGY_PING_INTERVAL 的数倍, 否则误判.
        # 建议3 续审收敛 (2026-08-08): 默认值改经 ConfigManager 单源
        # (schema ipc.strategy_heartbeat_timeout, env 映射
        # MT_IPC_STRATEGY_HEARTBEAT_TIMEOUT=45.0 不变), 替代直达 env_float。
        from my_trader_pkg.configs.ipc_config import ipc_config as _ipc_cfg

        self._heartbeat_timeout = (
            float(heartbeat_timeout)
            if heartbeat_timeout is not None
            else _ipc_cfg.strategy_heartbeat_timeout()
        )

    # ── 配置 ──────────────────────────────────────────────────

    def set_event_handler(self, handler: EventHandler) -> None:
        self._event_handler = handler

    def set_on_reconnect(self, cb: Callable[[], Awaitable[None] | None] | None) -> None:
        self._on_reconnect = cb

    def set_on_disconnect(self, cb: Callable[[], Awaitable[None] | None] | None) -> None:
        self._on_disconnect = cb

    @property
    def connected(self) -> bool:
        return self._writer is not None and not self._closed

    # ── 生命周期 ───────────────────────────────────────────────

    async def connect(self) -> None:
        """单次连接尝试.失败抛异常.WorkerEngine 一般用 ``run_with_reconnect``."""
        if self._writer is not None:
            return
        if _IS_WINDOWS:
            host, port = parse_tcp_path(self._socket_path)
            self._reader, self._writer = await asyncio.wait_for(
                asyncio.open_connection(host, port),
                timeout=self._connect_timeout,
            )
        else:
            self._reader, self._writer = await asyncio.wait_for(
                asyncio.open_unix_connection(self._socket_path),
                timeout=self._connect_timeout,
            )
        self._closed = False
        # 鲁棒性加固 #3：禁 Nagle.对 UDS 是 no-op（自动跳过）.
        _enable_tcp_nodelay(self._writer)  # type: ignore[arg-type]
        logger.info("[strategy_ipc_client] 已连接 %s", self._socket_path)

        # C4-01 收敛 (2026-05-09): 协议版本协商.
        # 连接建立后立即发 STRATEGY_HELLO, 等待 HFT 端的 HELLO_ACK.
        # 不兼容时 HFT 会直接关连接 (read_frame 返 None), 我们抛 RuntimeError
        # 让上层 connect_with_retry / run_with_reconnect 走重试或停机路径.
        try:
            await self._negotiate_protocol_version()
        except Exception:
            await self.close()
            raise

        # 停机竞态修复 (2026-08-08): stop()/close() 与 connect() 并发时存在盲区 ——
        # 若 stop() 恰好落在 ``open_unix_connection`` 挂起期间, close() 会因
        # ``self._writer is None``(尚未赋值)而空转, 只置 ``_closed``/``_stop_event``;
        # 本协程随后完成连接并把 ``_closed`` 重置回 False(见上), 握手也可能成功。
        # 若不在这里兜底, 新连接将既无人 run_forever 读、也无人 close() ——
        # client 侧连接未优雅关闭, HFT 侧挂一个永无流量的僵尸会话直至心跳超时(45s)
        # 才被踢掉。握手成功后统一检查一次停机标记: 已置位则立即关闭新连接并抛
        # ConnectionError(停机语义; connect_with_retry 只重试网络类异常, 该异常
        # 会冒泡到 run_with_reconnect 令其退出, 符合停机预期)。
        if self._closed or self._stop_event.is_set():
            logger.info("[strategy_ipc_client] connect 完成时停机标记已置位 (竞态), 关闭新连接")
            await self.close()
            raise ConnectionError("[strategy_ipc_client] connect 与 stop() 竞态, 连接已关闭")

    async def _negotiate_protocol_version(self) -> None:
        """C4-01 协议握手 — 发 HELLO, 等 HELLO_ACK, 校验版本兼容性.

        失败模式:
        - HFT 关连接 (version 不兼容) → read_frame 返 None → RuntimeError
        - HMAC 阶段 HFT 关连接 (密钥不一致 / 服务端 5s 认证窗口超时)
          → read_frame 返 None → RuntimeError（J8-03: 自述为 HMAC 认证失败,
          不再误报「协议版本不兼容」）
        - HFT 响应非 HELLO_ACK → RuntimeError
        - HELLO_ACK payload 不可解析 → RuntimeError
        - 兼容窗口外 (本端检查) → RuntimeError + critical 日志

        握手成功后 HFT 端的 protocol_version 写入 ``self._peer_protocol_version``,
        供日志 / 后续协议演进决策用.
        """
        worker_hello = HelloPayload(
            role="worker",
            protocol_version=STRATEGY_PROTOCOL_VERSION,
            min_peer_version=MIN_STRATEGY_PEER_VERSION,
            build_info="",
        )
        hello_msg = messages.create_message(CMD_STRATEGY_HELLO, worker_hello.to_dict())
        assert self._writer is not None and self._reader is not None
        self._writer.write(messages.encode_frame(hello_msg))
        await self._writer.drain()

        try:
            ack_msg = await asyncio.wait_for(messages.read_frame(self._reader), timeout=5.0)
        except TimeoutError as e:
            # 握手 HELLO_ACK 超时通常是 HFT Engine 启动初期被行情洪峰占满 event loop
            # (如 xtquant 首次全推 2 万+ 标的瞬时拥塞),属"可恢复的临时拥塞"。
            # 抛 asyncio.TimeoutError 让 connect_with_retry 走退避重试,而非冒泡到
            # run_with_reconnect 直接退出。协议不兼容(ack_msg is None / 类型异常)
            # 仍抛 RuntimeError —— 那是不可恢复的,不该重试。
            raise TimeoutError("[C4-01] 握手 HELLO_ACK 等待超时 (5s)") from e

        # 信任边界专项 (F-2, 2026-09-15): 服务端配置了 IPC 密钥时会在 HELLO 之后、
        # HELLO_ACK 之前发 HMAC 挑战帧 —— 用共享密钥算响应后继续握手。
        # 旧服务端不发挑战 (首帧即 HELLO_ACK), 本分支零额外延迟。
        if ack_msg is not None and str(ack_msg.get("type", "")) == EVT_STRATEGY_HMAC_CHALLENGE:
            secret = messages.get_ipc_secret()
            if not secret:
                raise RuntimeError(
                    "[strategy_ipc] HFT 要求 HMAC 认证但本进程无 IPC 密钥 "
                    "(MT_IPC_SECRET / .ipc_secret 缺失)；生产部署必须配置后重试"
                )
            challenge_payload = ack_msg.get("payload") or {}
            if not isinstance(challenge_payload, dict):
                challenge_payload = {}
            challenge = str(challenge_payload.get("challenge", ""))
            if not challenge:
                raise RuntimeError("[strategy_ipc] HMAC 挑战帧缺 challenge 字段")
            assert self._writer is not None
            self._writer.write(
                messages.encode_frame(
                    messages.create_message(
                        CMD_STRATEGY_HMAC_RESPONSE,
                        {"hmac": messages.compute_ipc_hmac(secret, challenge)},
                    )
                )
            )
            await self._writer.drain()
            try:
                ack_msg = await asyncio.wait_for(messages.read_frame(self._reader), timeout=5.0)
            except TimeoutError as e:
                raise TimeoutError("[C4-01] HMAC 响应后等待 HELLO_ACK 超时 (5s)") from e
            if ack_msg is None:
                # J8-03（Tier 增量审计 2026-09-17）: HMAC 阶段的 EOF 与「协议版本
                # 不兼容」是两种不同故障 —— 服务端 HMAC 5s 窗口到期或摘要不匹配
                # (_verify_peer_hmac 任一失败分支) 都会关连接, 客户端在此读到 EOF。
                # 旧实现落进下方通用出口自述「协议版本不兼容」, 把排障方向引向
                # 版本协商 (而真实原因是密钥不一致 / HFT 启动期 event loop 拥塞)。
                # 本出口显式自述认证失败, 不改变可重试性 (密钥错重试无意义)。
                raise RuntimeError(
                    "[strategy_ipc] HMAC 认证阶段 HFT 关连接 —— 密钥不一致 "
                    "(核对 MT_IPC_SECRET / .ipc_secret / per-launch token) 或服务端 "
                    "认证窗口 (5s) 超时 (HFT 启动期 event loop 拥塞)"
                )

        if ack_msg is None:
            raise RuntimeError(
                "[C4-01] 握手时 HFT 关连接 — 协议版本不兼容; "
                f"本端 version={STRATEGY_PROTOCOL_VERSION} min_peer={MIN_STRATEGY_PEER_VERSION}"
            )
        if str(ack_msg.get("type", "")) != EVT_STRATEGY_HELLO_ACK:
            raise RuntimeError(
                f"[C4-01] 握手响应类型异常: 期望 {EVT_STRATEGY_HELLO_ACK}, "
                f"收到 {ack_msg.get('type')!r}"
            )

        ack_payload = ack_msg.get("payload")
        if not isinstance(ack_payload, dict):
            raise RuntimeError(
                f"[C4-01] HELLO_ACK payload 必须是对象，收到 {type(ack_payload).__name__}"
            )
        try:
            hft_hello = HelloPayload.from_dict(ack_payload)
        except (TypeError, ValueError) as e:
            raise RuntimeError(f"[C4-01] HELLO_ACK payload 解析失败: {e}") from e

        ok, reason = check_strategy_version(hft_hello)
        if not ok:
            logger.critical(
                "[C4-01] 协议版本不兼容: %s; 本端 version=%d min_peer=%d, "
                "HFT version=%d min_peer=%d",
                reason,
                STRATEGY_PROTOCOL_VERSION,
                MIN_STRATEGY_PEER_VERSION,
                hft_hello.protocol_version,
                hft_hello.min_peer_version,
            )
            raise RuntimeError(f"[C4-01] {reason}")

        self._peer_protocol_version = hft_hello.protocol_version
        logger.info(
            "[strategy_ipc_client] 握手 ok: HFT version=%d build=%r",
            hft_hello.protocol_version,
            hft_hello.build_info,
        )

    async def close(self) -> None:
        """关闭当前底层连接（不一定意味着永久停机）.

        run_forever 内部读到 EOF 后会调本方法 reset socket，但 run_with_reconnect
        不应把这视为"用户停机".用户停机请显式调 ``stop()``.
        """
        if self._closed:
            return
        self._closed = True
        w = self._writer
        self._writer = None
        self._reader = None
        if w is not None:
            try:
                w.close()
                await asyncio.wait_for(w.wait_closed(), timeout=2.0)
            except TimeoutError:
                logger.warning("StrategyClient.close: wait_closed 超时(2s)，强制结束")
            except ConnectionError:
                logger.debug("StrategyClient.close: 连接已关闭")
            except Exception:
                logger.debug("strategy_client: close writer 异常: %r", type(w), exc_info=True)

    async def stop(self) -> None:
        """用户主动停机：触发 _stop_event，唤醒所有 run_with_reconnect / connect_with_retry.

        与 close() 分开：close() 是连接级 reset；stop() 是 client 级终止.
        """
        self._stop_event.set()
        await self.close()

    async def connect_with_retry(
        self,
        *,
        max_attempts: int | None = None,
    ) -> None:
        """重试式 connect，失败按 ``_reconnect_backoff`` 退避.

        Why 场景 A：旧实现 ``connect`` 抛 ConnectionRefused 后 Worker 进程立即
        退出.本机进程 假定 HFT 一定先起，但开发联调 / 升级窗口里这个假设破裂.
        新增重试让 Worker 静静等到 HFT 就绪.``max_attempts=None`` 表示无限重试，
        由外部 ``stop()`` / ``close()`` 唤醒退出.
        """
        attempt = 0
        while not self._closed and not self._stop_event.is_set():
            try:
                await self.connect()
                return
            except (TimeoutError, ConnectionRefusedError, FileNotFoundError, OSError) as e:
                attempt += 1
                if max_attempts is not None and attempt >= max_attempts:
                    raise
                delay = self._retry_policy.delay_for_attempt(attempt)
                logger.warning(
                    "[strategy_ipc_client] 连接失败 (%s)，%.1fs 后重试",
                    e,
                    delay,
                )
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                    # stop 被触发：直接退出
                    return
                except TimeoutError:
                    logger.debug("strategy_client: wait stop 超时, 继续: %r", delay, exc_info=True)
                    continue

    async def run_with_reconnect(self) -> None:
        """阻塞循环：connect → on_reconnect → run_forever → 断后 on_disconnect → 重连.

        外部 ``close()`` 触发 ``_stop_event`` 时退出.该入口是场景 C
        （HFT 崩溃后重启）的 Worker 端核心修复.
        """
        attempt = 0
        _SHORT_CONN_SEC = 3.0
        while not self._closed and not self._stop_event.is_set():
            try:
                await self.connect_with_retry()
            except Exception:
                logger.exception("[strategy_ipc_client] connect_with_retry 异常退出")
                return
            if self._closed or self._stop_event.is_set():
                # 双保险 (2026-08-08): connect() 尾部已做停机竞态检查并会抛
                # ConnectionError 走上面的 except 分支; 此处兜底覆盖"连接成功返回
                # 但停机标记恰好在其后到达"的残留窗口, 确保 return 前连接已关闭。
                await self.close()
                return

            # 连接成功：触发 on_reconnect（重新 register/subscribe + 清理僵尸 intent）
            if self._on_reconnect is not None:
                try:
                    r = self._on_reconnect()
                    if asyncio.iscoroutine(r):
                        await r
                except Exception:
                    logger.exception("[strategy_ipc_client] on_reconnect 异常")

            from my_trader_pkg.common.clock import clock as _clk

            conn_started = _clk.monotonic_sec()
            try:
                await self.run_forever()
            except Exception:
                logger.exception("[strategy_ipc_client] run_forever 异常")
            finally:
                # run_forever 内部已 close()；通知上层清理 in-flight 状态
                if self._on_disconnect is not None:
                    try:
                        r = self._on_disconnect()
                        if asyncio.iscoroutine(r):
                            await r
                    except Exception:
                        logger.exception("[strategy_ipc_client] on_disconnect 异常")

            if self._stop_event.is_set():
                return

            # close() 在 run_forever 末尾被调用，这里需要 reset 状态以重连
            self._closed = False
            self._reader = None
            self._writer = None

            # 短命连接退避，避免 server accept→close 死循环
            if _clk.monotonic_sec() - conn_started < _SHORT_CONN_SEC:
                attempt += 1
                delay = self._retry_policy.delay_for_attempt(attempt)
                logger.warning("[strategy_ipc_client] 短命连接，退避 %.1fs 后重连", delay)
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                    return
                except TimeoutError:
                    logger.debug("strategy_client: 退避超时, 继续重连: %r", delay, exc_info=True)
            else:
                attempt = 0
                logger.info("[strategy_ipc_client] 断线，进入重连流程")

    # ── 发送 / 接收 ───────────────────────────────────────────

    async def send_command(self, msg_type: str, payload: dict[str, Any]) -> None:
        if self._writer is None:
            raise RuntimeError("StrategyIPCClient 未连接，无法 send_command")
        msg = messages.create_message(msg_type, payload)
        # A-22 (2026-05-09 批次 3): 跨进程 trace_id 链路 — envelope 里
        # `messages.create_message` 自动注入 trace_id（没有则 new_trace_id），
        # 这里把它同步压栈到本地 contextvar，让出站日志/异常行能与 server 端
        # dispatcher use_trace_id 注入的同一条 trace_id 对齐.
        _tid = str(msg.get("trace_id", "")) or None
        frame = messages.encode_frame(msg)
        try:
            with _use_trace(_tid):
                async with self._send_lock:
                    self._writer.write(frame)
                    # A-16 收敛 (2026-05-09): 写入 drain 超时走 ConfigManager 单源.
                    from my_trader_pkg.configs.ipc_config import ipc_config as _ipc_cfg

                    await asyncio.wait_for(
                        self._writer.drain(),
                        timeout=_ipc_cfg.send_drain_timeout(),
                    )
        # 审计修复 (2026-08-08): except 顺序必须 TimeoutError 在前 —— 内建
        # TimeoutError 是 OSError 子类 (PEP 3151), 若 OSError 元组在前会先捕获
        # drain 超时, 使超时误报为"连接断开"且 TimeoutError 分支沦为死代码。
        except TimeoutError:
            with _use_trace(_tid):
                # 原日志硬编码 "drain 10s", 但实际超时阈值走 ConfigManager 单源
                # ``ipc.send_drain_timeout``(可配)。配置非默认 10s 时日志误导排障;
                # 与 send_commands 对齐改报动态值。
                logger.error(
                    "send_command 超时 (type=%s): drain %ss 未完成",
                    msg_type,
                    _ipc_cfg.send_drain_timeout(),
                )
            raise
        except (ConnectionResetError, BrokenPipeError, OSError) as e:
            with _use_trace(_tid):
                logger.error("send_command 连接断开 (type=%s): %s", msg_type, e)
            raise

    async def send_commands(self, commands: list[tuple[str, dict[str, Any]]]) -> None:
        """批量发送多条命令，合并为一次 drain.

        适用于批量 OrderIntent / 订阅等场景.调用方保证 commands 非空.
        每条命令独立编码（独立的 message id + ts），但 write 批量汇聚后
        一次 drain，比逐条 send_command 省 N-1 次 syscall.
        """
        if self._writer is None:
            raise RuntimeError("StrategyIPCClient 未连接，无法 send_commands")
        if not commands:
            return
        from my_trader_pkg.configs.ipc_config import ipc_config as _ipc_cfg

        async with self._send_lock:
            for msg_type, payload in commands:
                msg = messages.create_message(msg_type, payload)
                self._writer.write(messages.encode_frame(msg))
            try:
                await asyncio.wait_for(
                    self._writer.drain(),
                    timeout=_ipc_cfg.send_drain_timeout(),
                )
            # 审计修复 (2026-08-08): TimeoutError 必须在 OSError 元组之前
            # (TimeoutError 是 OSError 子类), 否则超时误报为"连接异常"。
            except TimeoutError:
                logger.error("send_commands 超时: drain %ss 未完成", _ipc_cfg.send_drain_timeout())
                raise
            except (ConnectionResetError, BrokenPipeError, OSError) as e:
                logger.error("send_commands 连接异常: %s", e)
                raise

    async def run_forever(self) -> None:
        reader = self._reader
        if reader is None:
            if self._closed:
                # close() 在 run_forever 真正执行前抢先到达 —— 视为正常退出
                return
            raise RuntimeError("StrategyIPCClient 未连接，无法 run_forever")
        # IPC-P0-02: 仅当对端 (HFT) 协议 >= 2 时启用读超时 —— v2 HFT 周期发
        # PING, 活链路必有入站流量; v1 HFT 不发 PING, 安静时段读超时会误判,
        # 故保持旧无超时行为 (零回归).
        read_timeout = (
            self._heartbeat_timeout
            if self._heartbeat_timeout > 0 and self._peer_protocol_version >= HEARTBEAT_MIN_VERSION
            else None
        )
        try:
            while not self._closed:
                if read_timeout is not None:
                    try:
                        msg = await asyncio.wait_for(
                            messages.read_frame(reader), timeout=read_timeout
                        )
                    except TimeoutError:
                        logger.warning(
                            "[strategy_ipc_client] %.0fs 无任何入站帧(含心跳) — "
                            "HFT 挂死或链路僵死, 断开重连",
                            read_timeout,
                        )
                        break
                else:
                    msg = await messages.read_frame(reader)
                if msg is None:
                    break
                msg_type = str(msg.get("type", ""))
                payload = msg.get("payload") or {}
                if not isinstance(payload, dict):
                    payload = {}
                if msg_type == EVT_STRATEGY_PING:
                    # IPC-P0-02: 心跳应答, 不进业务分发.
                    try:
                        await self.send_command(CMD_STRATEGY_PONG, payload)
                    except Exception:
                        # 写失败说明连接已坏, 由读循环 EOF/异常路径兜底断开.
                        logger.debug(
                            "[strategy_ipc_client] PONG 发送失败 (连接问题由读循环兜底)",
                            exc_info=True,
                        )
                    continue
                if self._event_handler is None:
                    continue
                try:
                    await self._event_handler(msg_type, payload)
                except Exception:
                    logger.exception("[strategy_ipc_client] event_handler 异常 type=%s", msg_type)
        except asyncio.IncompleteReadError:
            logger.debug("strategy_client: 读 EOF, 连接断开: %r", self._socket_path, exc_info=True)
        except (ConnectionResetError, BrokenPipeError):
            logger.debug("strategy_client: 连接重置重连: %r", self._socket_path, exc_info=True)
        except Exception:
            logger.exception("[strategy_ipc_client] run_forever 异常")
        finally:
            await self.close()

    # ── 工具 ──────────────────────────────────────────────────
    # P2-03 修复: _parse_tcp_path 已迁移到 socket_utils.parse_tcp_path


__all__ = ["EventHandler", "StrategyIPCClient", "default_strategy_socket_path"]
