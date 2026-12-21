import asyncio
import contextlib
import json
import logging
import os
import threading
import time
from collections import defaultdict, deque

from my_trader_pkg.env_utils import env_bool
from dataclasses import dataclass, field
from typing import Any, Protocol, Self


class WebSocketProtocol(Protocol):
    async def send_json(self, data: Any) -> None: ...
    async def send_text(self, data: str) -> None: ...
    async def close(self, code: int = 1000, reason: str = "") -> None: ...


try:
    import psutil

    PSUTIL_AVAILABLE = True
except ImportError:
    psutil = None
    PSUTIL_AVAILABLE = False

if PSUTIL_AVAILABLE:
    _METRICS_EXCEPTIONS: tuple[type[Exception], ...] = (psutil.Error, OSError)
else:
    _METRICS_EXCEPTIONS = (OSError,)

logger = logging.getLogger(__name__)

# D-11(c) (行情热路径设计集 §11): 广播级预编码开关 (默认开; =0 回退每连接
# send_json 旧行为)。_seq 是广播级字段 → 每连接消息本体相同, 广播时一次
# json.dumps (参数与 starlette WebSocket.send_json 逐字节一致), 队列存
# str 由 send_text 直发。

# open_files 指标（Windows）：进程内**不做** psutil 句柄枚举 —— 2026-09-15
# 实盘栈实证 psutil.Process.open_files() 的 C 扩展在 NtQuerySystemInformation/
# NtQueryObject 枚举期间长时间持有 GIL（正常路径即有 ~0.5s 连续停顿，命中阻塞型
# 句柄时无限期持有），事件循环整体饿死。线程池 + result(timeout) 是假保护
# （超时到期后仍需重新竞争 GIL），唯一安全形态见 _safe_open_files_count。


@dataclass
class ConnectionInfo:
    websocket: WebSocketProtocol
    subscriptions: set[str] = field(default_factory=set)
    last_heartbeat: float = 0.0
    send_queue: asyncio.Queue | None = None
    queue_full_count: int = 0
    created_at: float = field(default_factory=time.monotonic)
    authenticated: bool = False
    max_queue_size: int = 1000
    # 背压反馈：记录客户端消费速率（成功发送字节 / 时间），用于判断是否应暂停推送
    _bytes_sent_recent: deque[tuple[float, int]] = field(default_factory=lambda: deque(maxlen=60))
    _backpressure_paused: bool = False
    _last_backpressure_check: float = 0.0
    # X-006: 背压暂停信号是否已向本连接发出(暂停态首次生效发一次, 恢复后复位)
    backpressure_signaled: bool = False

    def get_send_queue(self) -> asyncio.Queue:
        if self.send_queue is None:
            self.send_queue = asyncio.Queue(maxsize=self.max_queue_size)
        return self.send_queue

    @property
    def connection_duration(self) -> float:
        return time.monotonic() - self.created_at

    def record_sent_bytes(self, byte_count: int) -> None:
        """记录成功发送的字节数，用于背压计算。"""
        now = time.monotonic()
        self._bytes_sent_recent.append((now, byte_count))

    def get_consumer_rate_bps(self) -> float:
        """获取最近 5 秒的消费速率（bytes/sec）。"""
        now = time.monotonic()
        window = 5.0
        total_bytes = 0
        earliest = now - window
        for ts, count in self._bytes_sent_recent:
            if ts >= earliest:
                total_bytes += count
        return total_bytes / window if window > 0 else 0.0

    def get_queue_fill_ratio(self) -> float:
        """获取当前队列填充率 (0.0~1.0+)。"""
        q = self.send_queue
        if q is None:
            return 0.0
        return q.qsize() / q.maxsize if q.maxsize > 0 else 0.0

    def should_apply_backpressure(self) -> bool:
        """判断是否应施加背压（暂停推送非关键消息）。

        条件：
        1. 队列填充率 > 80% 且消费速率 < 10KB/s（客户端消费跟不上）
        2. 队列填充率 > 95%（无论消费速率，立即暂停）
        """
        now = time.monotonic()
        if now - self._last_backpressure_check < 1.0:
            return self._backpressure_paused

        self._last_backpressure_check = now
        fill_ratio = self.get_queue_fill_ratio()
        consumer_rate = self.get_consumer_rate_bps()

        if fill_ratio > 0.95 or fill_ratio > 0.80 and consumer_rate < 10_000:
            self._backpressure_paused = True
        elif fill_ratio < 0.50:
            self._backpressure_paused = False

        return self._backpressure_paused


class WebSocketManager:
    _BROADCAST_CONCURRENCY = 64

    def __init__(
        self,
        heartbeat_interval: int = 30,
        cleanup_interval: int = 60,
        max_connections: int = 100,
        max_queue_size: int = 1000,
        max_unauthenticated_connections: int = 30,
        unauth_timeout_seconds: int = 30,
    ):
        self._connections: dict[str, ConnectionInfo] = {}
        self._topic_subscribers: dict[str, set[str]] = defaultdict(set)
        self._lock = asyncio.Lock()
        self._heartbeat_interval = heartbeat_interval
        self._cleanup_task: asyncio.Task | None = None
        self._cleanup_interval = cleanup_interval
        self._max_connections = max_connections
        self._max_queue_size = max_queue_size
        self._max_unauthenticated_connections = max_unauthenticated_connections
        self._unauth_timeout_seconds = unauth_timeout_seconds
        self._running = False
        self._total_connections = 0
        self._total_messages_sent = 0
        self._total_messages_dropped = 0
        self._metrics_collector: SystemMetricsCollector | None = None
        # M-32 FIX: 广播消息序列号，用于客户端检测丢帧
        self._broadcast_seq: int = 0

    @property
    def max_connections(self) -> int:
        return self._max_connections

    async def connect(self, conn_id: str, websocket: Any) -> None:
        reject_reason: str | None = None
        async with self._lock:
            if len(self._connections) >= self._max_connections:
                reject_reason = "Server capacity exceeded"
            elif (
                sum(1 for c in self._connections.values() if not c.authenticated)
                >= self._max_unauthenticated_connections
            ):
                reject_reason = "Too many unauthenticated connections"
            else:
                self._connections[conn_id] = ConnectionInfo(
                    websocket=websocket,
                    last_heartbeat=time.monotonic(),
                    authenticated=False,
                    max_queue_size=self._max_queue_size,
                )
                self._total_connections += 1
                logger.info(f"WebSocket connected: {conn_id}, total: {len(self._connections)}")
                return
        # LV-B3-03 (2026-09-16): 拒连 close 移出锁 —— 原实现锁内 await
        # websocket.close() 是持锁网络 IO, 半开客户端可让所有 ws 操作串行阻塞;
        # 与 disconnect 的「锁内摘除、锁外 close」模式对齐。
        logger.warning(f"Rejecting {conn_id}: {reject_reason}")
        try:
            await websocket.close(code=1008, reason=reject_reason or "rejected")
        except Exception:
            logger.debug(f"Failed to close rejected WebSocket {conn_id}")

    async def authenticate(self, conn_id: str) -> bool:
        async with self._lock:
            if conn_id in self._connections:
                self._connections[conn_id].authenticated = True
                logger.info(f"WebSocket authenticated: {conn_id}")
                return True
        return False

    async def disconnect(self, conn_id: str) -> None:
        ws = None
        async with self._lock:
            if conn_id in self._connections:
                ws = self._connections[conn_id].websocket
                for topic in list(self._connections[conn_id].subscriptions):
                    self._topic_subscribers[topic].discard(conn_id)
                    if topic in self._topic_subscribers and not self._topic_subscribers[topic]:
                        del self._topic_subscribers[topic]
                del self._connections[conn_id]
                logger.info(
                    f"WebSocket disconnected: {conn_id}, remaining: {len(self._connections)}"
                )
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                logger.debug(f"WebSocket close failed for {conn_id} (likely already closed)")

    async def subscribe(self, conn_id: str, topics: list[str]) -> None:
        async with self._lock:
            if conn_id in self._connections:
                for topic in topics:
                    self._connections[conn_id].subscriptions.add(topic)
                    self._topic_subscribers[topic].add(conn_id)

    async def unsubscribe(self, conn_id: str, topics: list[str]) -> None:
        async with self._lock:
            if conn_id in self._connections:
                for topic in topics:
                    self._connections[conn_id].subscriptions.discard(topic)
                    self._topic_subscribers[topic].discard(conn_id)

    async def _send_with_backpressure(
        self,
        conn_id: str,
        conn_info: ConnectionInfo,
        data: dict | str,
        is_critical: bool = False,
    ) -> tuple[str, bool, bool]:
        """发送消息，带背压控制。

        Returns
        -------
        tuple[str, bool, bool]
            (conn_id, message_sent, connection_alive)
            - message_sent=True: 消息成功入队
            - message_sent=False, connection_alive=True: 背压暂停(连接存活,消息未发)
            - message_sent=False, connection_alive=False: 连接死亡(应断开)
        """
        # 非关键消息：检查背压
        # 审计修复(GLM-5.1): 队列完全满时不走背压路径,让下方的 QueueFull 逻辑处理死连接判定
        # F-003/F-006 (2026-08-16 审计): 单次采样暂停态, 暂停解除时补发 paused:false
        # 恢复帧(前端降级横幅据此复位); 关键消息在持续暂停期直通且不复位信号标记,
        # 避免每条关键广播后重发暂停信号(should_apply_backpressure 内置 1s 节流缓存).
        paused_now = conn_info.should_apply_backpressure()
        if not is_critical and paused_now and conn_info.get_queue_fill_ratio() < 1.0:
            # X-006 (2026-08-16): 背压信号仅在暂停态**首次生效**时发一次(旧实现每条
            # 被暂停消息都塞一条信号 → 客户端被信号刷屏), 且按 {type, data} envelope
            # 契约发送; "backpressure" 已入 WS_MESSAGE_TYPES 白名单(三源一致)。
            if not conn_info.backpressure_signaled:
                backpressure_msg = {
                    "type": "backpressure",
                    "data": {
                        "queue_fill": conn_info.get_queue_fill_ratio(),
                        "consumer_rate_bps": conn_info.get_consumer_rate_bps(),
                        "paused": True,
                    },
                }
                try:
                    conn_info.get_send_queue().put_nowait(backpressure_msg)
                    # F-005 (2026-08-16 审计): 仅在信号成功入队后置位; 队列满投递
                    # 失败时保持未标记, 下一条被暂停消息重试, 避免本次暂停期信号丢失。
                    conn_info.backpressure_signaled = True
                except asyncio.QueueFull:
                    logger.debug("背压暂停信号入队失败，队列满待重试: %r", conn_id, exc_info=True)
                    pass
            # 审计修复(GLM-5.1): 背压暂停返回 (False, True) — 消息未发但连接存活
            # 峰值负载审计 PL-3 (2026-09-28): 暂停分支的消息同样被丢弃（未入队未
            # 发送），必须计入 _total_messages_dropped —— 修前面板只看该计数时，
            # 背压暂停期真实丢帧量为 0 的假象（对齐 QueueFull 丢帧的计数语义）。
            self._total_messages_dropped += 1
            return conn_id, False, True
        # F-003 (2026-08-16 审计): 暂停态已解除 → 若曾发过暂停信号, 补发恢复帧再复位
        # 标记(前端 backpressurePaused 唯一写点即本信号, 无恢复帧会永久卡降级横幅).
        if not paused_now and conn_info.backpressure_signaled:
            conn_info.backpressure_signaled = False
            resume_msg = {
                "type": "backpressure",
                "data": {
                    "queue_fill": conn_info.get_queue_fill_ratio(),
                    "consumer_rate_bps": conn_info.get_consumer_rate_bps(),
                    "paused": False,
                },
            }
            with contextlib.suppress(asyncio.QueueFull):
                conn_info.get_send_queue().put_nowait(resume_msg)

        try:
            conn_info.get_send_queue().put_nowait(data)
            conn_info.queue_full_count = max(0, conn_info.queue_full_count - 1)
            return conn_id, True, True
        except asyncio.QueueFull:
            conn_info.queue_full_count += 1
            if conn_info.queue_full_count >= 10:
                logger.warning(
                    f"Connection {conn_id} queue full {conn_info.queue_full_count} times, marking as dead"
                )
                self._total_messages_dropped += 1
                return conn_id, False, False
            logger.debug(f"Connection {conn_id} queue full, dropping oldest message")
            with contextlib.suppress(asyncio.QueueEmpty):
                conn_info.get_send_queue().get_nowait()
            try:
                conn_info.get_send_queue().put_nowait(data)
                conn_info.queue_full_count = max(0, conn_info.queue_full_count - 1)
            except asyncio.QueueFull:
                self._total_messages_dropped += 1
                logger.debug(f"Connection {conn_id} queue still full after drain, dropping message")
                return conn_id, False, True
            return conn_id, True, True

    async def _drain_send_queue(self, conn_id: str, conn_info: ConnectionInfo) -> bool:
        """排空发送队列。返回 False 表示连接已确认死亡，调用方必须收割断开。

        send_json 抛错 = 底层 WS 已关闭（如 "Cannot call 'send' once a close
        message has been sent"）。死连接不可能自愈，吞掉异常正常返回会让僵尸
        连接永远留在 _connections：每条广播都重试 send 刷 warning（长稳
        run_0808_c 实测 14542 条）且队列持续堆积。失败即判死，无需回灌队列
        —— disconnect 会删除整个 ConnectionInfo，重连的客户端拿到的是新队列。
        """
        try:
            q = conn_info.get_send_queue()
            batch_size = 0
            max_batch = 100
            while not q.empty() and batch_size < max_batch:
                data = q.get_nowait()
                try:
                    # D-11(c): 预编码帧 (str) 走 send_text; 背压信号等
                    # 直插 dict 保持 send_json (队列双形态兼容)
                    if isinstance(data, str):
                        await conn_info.websocket.send_text(data)
                    else:
                        await conn_info.websocket.send_json(data)
                    batch_size += 1
                    self._total_messages_sent += 1
                except Exception as e:
                    logger.warning(
                        f"Connection {conn_id} send_json failed during drain, "
                        f"marking connection dead, qsize_remaining={q.qsize()}: {e}"
                    )
                    return False
            if not q.empty():
                logger.debug(
                    f"Connection {conn_id} queue partially drained ({batch_size} sent, {q.qsize()} remaining)"
                )
            return True
        except Exception as e:
            logger.warning(f"Failed to drain queue for {conn_id}, marking dead: {e}")
            return False

    async def _broadcast_to_connections(
        self, connections_snapshot: dict[str, ConnectionInfo], data: dict, is_critical: bool = False
    ) -> int:
        if not connections_snapshot:
            return 0

        # M-32 FIX: 为每条广播消息附加递增序列号
        self._broadcast_seq += 1
        data_with_seq = {**data, "_seq": self._broadcast_seq}

        # D-11(c): 广播级预编码 —— _seq 为广播级字段, 每连接消息本体相同 →
        # 一次 json.dumps (参数与 starlette WebSocket.send_json 逐字节一致:
        # separators=(',',':') + ensure_ascii=False), 队列存 str 由
        # send_text 直发 (省每连接重复序列化 + len(str(...)) 估算).
        # 预编码失败 (不可序列化/NaN) → 整帧丢弃 + warning, 不再把异常摊到
        # 连接级误杀健康连接 (fail-safe). 回滚: MT_WS_PREENCODE=0.
        wire_payload: str | dict = data_with_seq
        wire_bytes = -1
        if env_bool("MT_WS_PREENCODE", True):
            try:
                # allow_nan=True 显式声明: 与 starlette send_json 逐字节一致是 D-11(c)
                # 设计约束(回退路径默认 True), 不可收紧; 显式化过 json_no_allow_nan 棘轮.
                wire_payload = json.dumps(
                    data_with_seq, separators=(",", ":"), ensure_ascii=False, allow_nan=True
                )
                wire_bytes = len(wire_payload.encode("utf-8"))
            except (TypeError, ValueError) as e:
                logger.warning(f"WS 广播预编码失败, 整帧丢弃: {e}")
                return 0

        sent_count = 0
        dead_connections = []

        _BROADCAST_CONCURRENCY = self._BROADCAST_CONCURRENCY
        semaphore = asyncio.Semaphore(_BROADCAST_CONCURRENCY)

        async def _limited_send(conn_id: str, conn_info: Any) -> Any:
            async with semaphore:
                return await self._send_with_backpressure(
                    conn_id, conn_info, wire_payload, is_critical
                )

        queue_tasks = []
        for conn_id, conn_info in connections_snapshot.items():
            queue_tasks.append(_limited_send(conn_id, conn_info))

        results: list[Any] = []
        if queue_tasks:
            results = await asyncio.gather(*queue_tasks, return_exceptions=True)
            for result in results:
                if isinstance(result, Exception):
                    continue
                cid, message_sent, connection_alive = result
                # 审计修复(GLM-5.1): 仅 connection_alive=False 才断开(区分背压暂停 vs 死连接)
                if not connection_alive:
                    dead_connections.append(cid)
                # 记录成功发送的字节数，用于背压计算 —— D-11(c): 预编码路径
                # 用精确字节数; 回退路径保留旧 str() 估算
                elif message_sent and cid in connections_snapshot:
                    conn_info = connections_snapshot[cid]
                    if wire_bytes >= 0:
                        estimated_bytes = wire_bytes
                    else:
                        estimated_bytes = len(str(data_with_seq).encode("utf-8"))
                    conn_info.record_sent_bytes(estimated_bytes)

        drain_tasks = []
        drain_conn_ids = []
        for conn_id, conn_info in connections_snapshot.items():
            if conn_id in dead_connections:
                continue
            if conn_info.get_send_queue().empty():
                continue
            drain_tasks.append(self._drain_send_queue(conn_id, conn_info))
            drain_conn_ids.append(conn_id)

        sent_count = (
            sum(1 for r in results if not isinstance(r, Exception) and r[1])
            if queue_tasks
            else 0  # r[1]=message_sent
        )
        drained_ok = 0
        if drain_tasks:
            drain_results = await asyncio.gather(*drain_tasks, return_exceptions=True)
            for i, result in enumerate(drain_results):
                # drain 返回 False 或抛异常 = 连接已死，必须收割（原实现吞异常
                # 正常返回 → 僵尸连接永不回收，每条广播重试 send 刷 warning）
                if isinstance(result, Exception) or result is False:
                    dead_connections.append(drain_conn_ids[i])
                else:
                    drained_ok += 1

        sent_count += drained_ok

        for cid in dead_connections:
            await self.disconnect(cid)

        return sent_count

    def has_topic_subscribers(self, topic: str) -> bool:
        """L2-N5 订阅探针: 该 topic 是否有活跃订阅连接 (供桥侧短路计算)."""
        return bool(self._topic_subscribers.get(topic))

    async def broadcast_to_topic(self, topic: str, data: dict, is_critical: bool = False) -> int:
        """向订阅特定主题的客户端广播。

        Parameters
        ----------
        topic: 主题名
        data: 广播数据
        is_critical: 是否为关键消息（如订单更新）。关键消息会忽略背压限制。
        """
        async with self._lock:
            subscribers = set(self._topic_subscribers.get(topic, set()))
            connections_snapshot = {
                cid: self._connections[cid] for cid in subscribers if cid in self._connections
            }
        return await self._broadcast_to_connections(connections_snapshot, data, is_critical)

    async def broadcast_all(self, data: dict, is_critical: bool = False) -> int:
        """向所有客户端广播。

        Parameters
        ----------
        data: 广播数据
        is_critical: 是否为关键消息。关键消息会忽略背压限制。
        """
        async with self._lock:
            connections_snapshot = dict(self._connections)
        return await self._broadcast_to_connections(connections_snapshot, data, is_critical)

    @property
    def connection_count(self) -> int:
        return len(self._connections)

    @property
    def active_topics(self) -> set[str]:
        return set(self._topic_subscribers.keys())

    @property
    def total_connections(self) -> int:
        return self._total_connections

    @property
    def total_messages_sent(self) -> int:
        return self._total_messages_sent

    @property
    def total_messages_dropped(self) -> int:
        return self._total_messages_dropped

    def get_topic_subscriber_count(self, topic: str) -> int:
        return len(self._topic_subscribers.get(topic, set()))

    async def update_heartbeat(self, conn_id: str) -> bool:
        async with self._lock:
            if conn_id in self._connections:
                self._connections[conn_id].last_heartbeat = time.monotonic()
                return True
        return False

    async def _cleanup_inactive_connections(self) -> None:
        now = time.monotonic()
        to_disconnect = []
        async with self._lock:
            for conn_id, conn_info in self._connections.items():
                if now - conn_info.last_heartbeat > self._heartbeat_interval * 2:
                    to_disconnect.append((conn_id, "inactive"))
                elif (
                    not conn_info.authenticated
                    and (now - conn_info.created_at) > self._unauth_timeout_seconds
                ):
                    to_disconnect.append((conn_id, "unauthenticated"))
        for conn_id, reason in to_disconnect:
            async with self._lock:
                conn_info_now: Any = self._connections.get(conn_id)
                if conn_info_now is None:
                    continue
                if (
                    reason == "inactive"
                    and now - conn_info_now.last_heartbeat <= self._heartbeat_interval * 2
                ):
                    continue
                if reason == "unauthenticated" and (
                    conn_info_now.authenticated
                    or (now - conn_info_now.created_at) <= self._unauth_timeout_seconds
                ):
                    continue
            logger.warning(f"Connection {conn_id} {reason}, disconnecting")
            await self.disconnect(conn_id)

    async def _cleanup_loop(self) -> None:
        logger.info("WebSocket cleanup task started")
        while self._running:
            try:
                await self._cleanup_inactive_connections()
                await asyncio.sleep(self._cleanup_interval)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Cleanup loop error: {e}")
                await asyncio.sleep(self._cleanup_interval)
        logger.info("WebSocket cleanup task stopped")

    async def start_cleanup(self) -> None:
        if self._running:
            return
        self._running = True
        self._cleanup_task = asyncio.create_task(self._cleanup_loop())

    async def stop_cleanup(self) -> None:
        self._running = False
        if self._cleanup_task:
            self._cleanup_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._cleanup_task
            self._cleanup_task = None


def _check_loadavg_supported() -> bool:
    """Probe once whether getloadavg() actually works on this platform."""
    try:
        os.getloadavg()
        return True
    except (AttributeError, OSError):
        return False


class SystemMetricsCollector:
    _instance: Any = None
    # 类级声明: __new__ 动态挂到实例上的旗标, 供 mypy 识别 (原先三处 has-type
    # 行内豁免注释的成因); 运行时实例属性总在 __new__/初始化路径赋值, 行为不变。
    _initialized: bool = False
    _init_lock = threading.Lock()

    def __new__(cls) -> Self:
        with cls._init_lock:
            if cls._instance is None:
                instance = super().__new__(cls)
                instance._initialized = False
                try:
                    instance._do_init()
                except Exception:
                    instance._initialized = False
                    raise
                cls._instance = instance
        return cls._instance

    def _do_init(self) -> None:
        if self._initialized:
            return
        try:
            self._pid = os.getpid()
            if PSUTIL_AVAILABLE:
                self._process = psutil.Process(self._pid)
            else:
                self._process = None
            self._latency_history: deque[float] = deque(maxlen=300)
            # P2-20260521-03 FIX: 旧实现 deque[int] 配 sum/len 取均值, 因调用方
            # 永远传 1 致 throughput_per_sec 恒为 1.0; 改为 deque[(ts_sec, count)]
            # 二元组, _calc_throughput_avg 按时间窗口算「最近 N 秒内总计数 / N」.
            self._throughput_history: deque[tuple[float, int]] = deque(maxlen=2000)
            self._metrics_cache: dict | None = None
            self._metrics_cache_ts: float = 0.0
            self._metrics_lock = threading.Lock()
            self._load_avg_available = hasattr(os, "getloadavg") and _check_loadavg_supported()
            self._initialized = True
        except Exception:
            self._initialized = False
            raise

    def _ensure_process(self) -> None:
        if (self._process is None or self._process.pid != os.getpid()) and PSUTIL_AVAILABLE:
            try:
                self._process = psutil.Process(os.getpid())
            except psutil.NoSuchProcess:
                self._process = None

    def collect(self) -> dict:
        now = time.monotonic()
        if self._metrics_cache is not None and (now - self._metrics_cache_ts) < 2.0:
            return self._metrics_cache
        result = self._collect_fresh()
        self._metrics_cache = result
        self._metrics_cache_ts = now
        return result

    def _collect_fresh(self) -> dict:
        try:
            self._ensure_process()
            if self._process is None:
                return {
                    "timestamp": time.time(),
                    "memory_rss_mb": 0,
                    "memory_vms_mb": 0,
                    "memory_percent": 0,
                    "cpu_percent": 0,
                    "cpu_cores": os.cpu_count() or 1,
                    "load_1m": None,
                    "load_5m": None,
                    "load_15m": None,
                    "open_files": 0,
                    "threads": 0,
                    "latency_p99_ns": 0,
                    "throughput_per_sec": 0,
                    "uptime_seconds": 0,
                }
            mem = self._process.memory_info()
            cpu_percent = self._process.cpu_percent(interval=None)
            cpu_count = os.cpu_count() or 1
            if self._load_avg_available:
                try:
                    if PSUTIL_AVAILABLE and hasattr(psutil, "getloadavg"):
                        load_avg = list(psutil.getloadavg())
                    else:
                        load_avg = list(os.getloadavg())
                except (AttributeError, OSError):
                    load_avg = None
            else:
                load_avg = None

            metrics = {
                "timestamp": time.time(),
                "cpu_percent": round(cpu_percent / cpu_count, 2),
                "cpu_cores": cpu_count,
                "memory_rss_mb": round(mem.rss / 1024 / 1024, 2),
                "memory_vms_mb": round(mem.vms / 1024 / 1024, 2),
                "memory_percent": round(self._process.memory_percent(), 2),
                "load_1m": round(load_avg[0], 2) if load_avg else None,
                "load_5m": round(load_avg[1], 2) if load_avg else None,
                "load_15m": round(load_avg[2], 2) if load_avg else None,
                "open_files": self._safe_open_files_count(),
                "threads": self._process.num_threads(),
                "latency_p99_ns": self._calc_latency_p99(),
                "throughput_per_sec": self._calc_throughput_avg(),
                "uptime_seconds": time.time() - self._process.create_time(),
            }
            return metrics
        except _METRICS_EXCEPTIONS + (TypeError,) as e:
            logger.error(f"System metrics collection error: {e}")
            return {
                "timestamp": time.time(),
                "error": type(e).__name__,
                "memory_rss_mb": 0,
                "memory_vms_mb": 0,
                "memory_percent": 0,
                "cpu_percent": 0,
                "cpu_cores": os.cpu_count() or 1,
                "load_1m": None,
                "load_5m": None,
                "load_15m": None,
                "open_files": 0,
                "threads": 0,
                "latency_p99_ns": 0,
                "throughput_per_sec": 0,
                "uptime_seconds": 0,
            }

    def _safe_open_files_count(self) -> int:
        try:
            # Windows: psutil.Process.open_files() 的句柄枚举（NtQuerySystemInformation
            # + 逐句柄 NtQueryObject）在 C 扩展里长时间持有 GIL —— 正常路径实测即有
            # ~0.5s 连续停顿，命中阻塞型句柄时无限期持有。线程池 + result(timeout)
            # 是假保护：超时到期后 Condition.wait 仍需重新竞争 GIL 才能返回，事件
            # 循环整体饿死（2026-09-15 实盘栈 py-spy 实证 timeout=2/gotit=False
            # 永挂，登录/股票池/health 全超时）。进程内一律不做句柄枚举，指标降级 0；
            # POSIX 走 /proc 直读（快、无此风险）。
            if os.name == "nt":
                return 0
            if not PSUTIL_AVAILABLE or self._process is None:
                return 0
            if not hasattr(self._process, "open_files"):
                return 0
            return len(self._process.open_files())
        except Exception as e:
            logger.debug(f"Failed to count open files: {e}")
            return 0

    def record_latency(self, latency_ns: float) -> None:
        with self._metrics_lock:
            self._latency_history.append(latency_ns)

    def record_throughput(self, count: int) -> None:
        # P2-20260521-03 FIX: 记录 (ts_sec, count) 二元组以便 _calc_throughput_avg
        # 按真实时间窗口计算速率.
        with self._metrics_lock:
            self._throughput_history.append((time.time(), int(count)))

    def _calc_latency_p99(self) -> float:
        with self._metrics_lock:
            if not self._latency_history:
                return 0.0
            sorted_lat = sorted(self._latency_history)
            idx = int(len(sorted_lat) * 0.99)
            return sorted_lat[min(idx, len(sorted_lat) - 1)]

    def _calc_throughput_avg(self, window_seconds: float = 10.0) -> float:
        """计算最近 `window_seconds` 秒内的每秒事件吞吐.

        P2-20260521-03 FIX: 旧实现对样本取算术平均, 调用方永远传 1 致结果恒为 1.0,
        与字段名 `throughput_per_sec` (每秒事件数) 语义脱钩. 改为按时间窗口聚合
        计数: 窗口内 count 总和 / 窗口秒数.
        """
        if window_seconds <= 0:
            window_seconds = 10.0
        with self._metrics_lock:
            if not self._throughput_history:
                return 0.0
            cutoff = time.time() - window_seconds
            total = sum(c for ts, c in self._throughput_history if ts >= cutoff)
        return total / window_seconds


class AlertManager:
    def __init__(self, max_size: int = 500):
        self._alerts: deque[dict] = deque(maxlen=max_size)
        self._max_alerts = max_size
        self._thresholds = {
            "cpu_percent": 80.0,
            "memory_percent": 85.0,
            "connection_count": 80,
            "latency_p99_ns": 100000.0,
        }
        self._cooldowns: dict[str, float] = {}
        self._cooldown_interval = 300.0
        self._lock = threading.Lock()
        # R5-04 (2026-09-20): 告警 id 化（实例级单调自增）+ ack/silence 状态。
        # 内存态即可（进程重启即失效），与 deque(maxlen) 共存；
        # _level_silence: level → silenced_until(epoch)，判火闸处抑制同类新告警。
        self._next_alert_id = 1
        self._level_silence: dict[str, float] = {}

    def check_and_alert(
        self,
        metrics: dict,
        connection_count: int,
        max_connections: int,
    ) -> list[dict]:
        alerts_to_log = []
        with self._lock:
            now = time.monotonic()
            # F-036: 告警展示时间戳必须用 wall-clock(epoch ms);cooldown 判定
            # 继续用 monotonic(NTP 调时不影响窗口),两者分离。
            now_wall = time.time()
            new_alerts = []

            cpu = metrics.get("cpu_percent", 0)
            if cpu > self._thresholds["cpu_percent"] and self._fire_allowed(
                "cpu_high", "warning", now, now_wall
            ):
                alert = self._create_alert_inner(
                    "warning",
                    "CPU使用率过高",
                    f"CPU: {cpu}% (阈值: {self._thresholds['cpu_percent']}%)",
                    now_wall,
                )
                new_alerts.append(alert)
                alerts_to_log.append(alert)

            mem = metrics.get("memory_percent", 0)
            if mem > self._thresholds["memory_percent"] and self._fire_allowed(
                "memory_high", "warning", now, now_wall
            ):
                alert = self._create_alert_inner(
                    "warning",
                    "内存使用率过高",
                    f"内存: {mem}% (阈值: {self._thresholds['memory_percent']}%)",
                    now_wall,
                )
                new_alerts.append(alert)
                alerts_to_log.append(alert)

            if max_connections > 0:
                conn_pct = (connection_count / max_connections) * 100
                if conn_pct > self._thresholds["connection_count"] and self._fire_allowed(
                    "connections_high", "warning", now, now_wall
                ):
                    alert = self._create_alert_inner(
                        "warning",
                        "连接数接近上限",
                        f"连接: {connection_count}/{max_connections} ({conn_pct:.0f}%)",
                        now_wall,
                    )
                    new_alerts.append(alert)
                    alerts_to_log.append(alert)

            latency = metrics.get("latency_p99_ns", 0)
            if latency > self._thresholds["latency_p99_ns"] and self._fire_allowed(
                "latency_high", "critical", now, now_wall
            ):
                alert = self._create_alert_inner(
                    "critical",
                    "延迟过高",
                    f"P99延迟: {latency / 1000:.0f}μs (阈值: {self._thresholds['latency_p99_ns'] / 1000:.0f}μs)",
                    now_wall,
                )
                new_alerts.append(alert)
                alerts_to_log.append(alert)

        for alert in alerts_to_log:
            logger.warning(
                f"[ALERT] [{alert['level'].upper()}] {alert['title']}: {alert['message']}"
            )

        return new_alerts

    def _should_fire(self, alert_type: str, now: float) -> bool:
        last_fired = self._cooldowns.get(alert_type, 0)
        if now - last_fired < self._cooldown_interval:
            return False
        self._cooldowns[alert_type] = now
        return True

    def _fire_allowed(self, alert_type: str, level: str, now: float, now_wall: float) -> bool:
        """R5-04: 判火闸 = level 静默检查 + 原冷却闸。静默期内同类新告警不产。"""
        if self._level_silence.get(level, 0) > now_wall:
            return False
        return self._should_fire(alert_type, now)

    def _create_alert_inner(self, level: str, title: str, message: str, timestamp: float) -> dict:
        # R5-04: 统一赋单调自增 id 与 ack/silence 字段（内存态）
        alert = {
            "id": self._next_alert_id,
            "level": level,
            "title": title,
            "message": message,
            "timestamp": timestamp * 1000,
            "acknowledged": False,
            "silenced_until": None,
        }
        self._next_alert_id += 1
        self._alerts.append(alert)
        return alert

    # ── R5-04: ack / silence ─────────────────────────────────────
    def ack_alert(self, alert_id: int) -> bool:
        """标记单条告警为已确认（灰显不删除）。未知 id 返回 False。"""
        with self._lock:
            for a in self._alerts:
                if a.get("id") == alert_id:
                    a["acknowledged"] = True
                    return True
            return False

    def silence_alert(
        self,
        *,
        alert_id: int | None = None,
        level: str | None = None,
        minutes: int = 30,
    ) -> dict:
        """静默告警：按 id 单条，或按 level 批量（判火闸同步抑制新告警）.

        Returns
        -------
        dict
            {"ok": bool, "affected": int, "until": float|None}
        """
        if minutes <= 0:
            return {"ok": False, "affected": 0, "until": None}
        until = time.time() + minutes * 60
        with self._lock:
            affected = 0
            if alert_id is not None:
                for a in self._alerts:
                    if a.get("id") == alert_id:
                        a["silenced_until"] = until * 1000  # 展示层口径同 timestamp(ms)
                        affected = 1
                        break
                if affected == 0:
                    return {"ok": False, "affected": 0, "until": None}
            elif level is not None:
                self._level_silence[level] = until
                for a in self._alerts:
                    if a.get("level") == level and not a.get("acknowledged"):
                        a["silenced_until"] = until * 1000
                        affected += 1
            else:
                return {"ok": False, "affected": 0, "until": None}
            return {"ok": True, "affected": affected, "until": until * 1000}

    def get_alerts(self, limit: int = 50, level: str | None = None) -> list[dict]:
        with self._lock:
            # 关键：collections.deque 不支持切片（self._alerts[-limit:] 会
            # TypeError: sequence index must be integer or slice）。
            # 之前的实现仅在 level 给定时把 alerts 转成 list，level=None 时崩。
            # 必须先 list(...) 再切片。
            if level:
                alerts = [a for a in self._alerts if a["level"] == level]
            else:
                alerts = list(self._alerts)
            if limit <= 0:
                return []
            return alerts[-limit:]

    @property
    def total_count(self) -> int:
        with self._lock:
            return len(self._alerts)

    def clear_alerts(self) -> None:
        with self._lock:
            self._alerts.clear()

    def add_external_alert(self, alert: dict) -> None:
        with self._lock:
            # R5-04: 外部告警统一赋 id 与 ack/silence 字段（一处覆盖全部外部来源）
            alert.setdefault("id", self._next_alert_id)
            if alert.get("id") == self._next_alert_id:
                self._next_alert_id += 1
            alert.setdefault("acknowledged", False)
            alert.setdefault("silenced_until", None)
            self._alerts.append(alert)
            logger.info(
                "外部告警: [%s] %s: %s",
                alert.get("level", "info").upper(),
                alert.get("title", ""),
                alert.get("message", ""),
            )
