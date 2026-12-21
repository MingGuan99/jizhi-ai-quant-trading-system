"""KafkaEventTap — IPC 事件 → Redpanda/Kafka 流总线 (Phase 2 S2.1, 2026-05-15).

定位
----
**Tap (抄送) 而非替换**。在 ``EngineIPCServer._enqueue_event`` 已经完成
JSON 编码 + 写入 ``EventBuffer`` + ``EventJournal`` 之后, 把同一帧
**复制一份**到 aiokafka producer 的发送队列, 再异步推到 Redpanda。

- 不动 ``EventBuffer`` / ``EventJournal``
- 不动 IPC 帧协议
- 不动 Web 客户端契约
- 不动 HFT 热路径 (publish_event 同步部分只新增一次 ``Queue.put_nowait``)

红线 (AI_NATIVE_PLATFORM_ARCHITECTURE.md §3, §5.3)
=================================================
**R1 HFT 延迟**:

- ``tap()`` **同步入口** 只做 ``Queue.put_nowait`` (~100ns), 永不 await。
- 队列满 → 立即落 DLQ 文件 → 仍不阻塞。
- aiokafka 实际 I/O 在独立的 ``_drain_loop`` task 上, 不卡 event loop。

**R2 进程隔离**:

- 本模块只运行在 HFT Engine 进程内 (与 ``EngineIPCServer`` 同进程)。
- 失败模式 (broker 挂 / 缓冲满) 走 DLQ 文件, 不导致 HFT 进程退出。
- 配置默认关 (``kafka.enabled=False``), 灰度开启。

**R3 双通道无感**:

- Topic 名 venue-neutral (``md.quote.snap.v1``, 而不是 ``md.quote.huaxin``)。
- Partition key 是 ``instrument_id`` (SH/SZ/BJ), 不是 channel。
- ``via_channel`` 透传到 Kafka message header, 不上升到 topic 名。

**L2 raw 红线**:

- 本模块 **defensive 复用** ``engine_server._L2_RESTRICTED_EVENT_TYPES``
  (虽然 ``_enqueue_event`` 上游已经把 L2 raw 拦掉了, 这里再守一道)。

降级策略
========
1. **broker 不可达**:启动时连接超时 → 进入 ``degraded=True`` 模式,
   `tap()` 直接落 DLQ。后台 task 每 30s 重试连接, 恢复后切回正常。
2. **queue 满**:`put_nowait` 抛 `QueueFull` → 立即落 DLQ。
3. **send 超时 / aiokafka 内部错误**:drain task 捕获, 帧落 DLQ。
4. **DLQ 写盘失败**:计入 metrics, 但不抛, 不阻塞 tap。

DLQ 文件格式
============
路径: ``<dlq_dir>/<topic>/<YYYY-MM-DDTHH>.ndjson.gz``
- 一行一条 JSON, 内容是 NDJSON 帧原文 (与 Kafka topic 内格式一致)
- 按小时滚动, gzip 压缩
- 后续 PR-C 的 ``audit_kafka_forwarder`` 可扩展为回灌 DLQ

配置
====
全部走 ``configs.KafkaConfig``:
- ``kafka.enabled``        (bool, 默认 False)
- ``kafka.brokers``        (str, 默认 "127.0.0.1:19092")
- ``kafka.topic_prefix``   (str, 默认 "")
- ``kafka.dlq_dir``        (str, 默认 "logs/kafka_dlq")
- ``kafka.tap_queue_size`` (int, 默认 8192)
- ``kafka.send_timeout_ms``(int, 默认 2000)
- ``kafka.linger_ms``      (int, 默认 20)
"""

from __future__ import annotations

import asyncio
import gzip
import logging
import os
import socket
import threading
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

logger = logging.getLogger("hx.ipc.kafka_tap")


# ──────────────────────────────────────────────────────────────────
# Topic 路由表 (与 infra/redpanda/topics.yaml 对齐, 必须手工同步)
# ──────────────────────────────────────────────────────────────────

EVENT_TYPE_TO_TOPIC: dict[str, str] = {
    # 行情类
    "quote_update": "md.quote.snap.v1",
    "EVT_QUOTE_UPDATE": "md.quote.snap.v1",
    "bar_feed": "md.bar.1m.v1",
    "EVT_BAR_FEED": "md.bar.1m.v1",
    # 订单/账户类
    "order_update": "oms.order.v1",
    "EVT_ORDER_UPDATE": "oms.order.v1",
    "position_update": "oms.order.v1",
    "EVT_POSITION_UPDATE": "oms.order.v1",
    "account_status": "oms.order.v1",
    "EVT_ACCOUNT_STATUS": "oms.order.v1",
    "nav_update": "oms.order.v1",
    "EVT_NAV_UPDATE": "oms.order.v1",
}
"""``event_type`` → topic. 未在表中的事件类型: tap 直接 skip。

字符串大小写与 ``messages.py`` 常量保持一致——同时映射 lower-case 与
``EVT_`` 前缀两种风格, 因为不同版本 IPC 帧 ``type`` 字段格式略有差异。
"""


# M-15 fix: L2_RESTRICTED 唯一权威源迁移到 constants.py
import contextlib

from .constants import L2_RESTRICTED_EVENT_TYPES as _L2_RESTRICTED_EVENT_TYPES

# kafka_tap 额外禁入类型 (与 topics.yaml.forbidden_event_types 对齐)
_KAFKA_TAP_FORBIDDEN_TYPES: frozenset[str] = _L2_RESTRICTED_EVENT_TYPES | frozenset(
    {
        "EVT_QUOTE_TICK_RAW",
        "EVT_TRADE_TICK_RAW",
        "EVT_ORDER_QUEUE_RAW",
        "EVT_L2_SNAPSHOT_RAW",
    }
)


# ──────────────────────────────────────────────────────────────────
# 配置 dataclass
# ──────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class KafkaTapConfig:
    """KafkaEventTap 配置 (从 configs.KafkaConfig 或显式注入)."""

    brokers: str = "127.0.0.1:19092"
    topic_prefix: str = ""
    dlq_dir: str = "logs/kafka_dlq"
    queue_size: int = 8192
    send_timeout_ms: int = 2000
    linger_ms: int = 20
    # producer 重连重试间隔 (秒); broker 失联后多久尝试一次
    reconnect_interval_s: float = 30.0
    # 是否启用 idempotent producer (默认 True, 保单 order 内顺序)
    enable_idempotence: bool = True

    @classmethod
    def from_config(cls) -> KafkaTapConfig:
        """从全局 configs.KafkaConfig 构造."""
        from my_trader_pkg.configs import kafka_config

        return cls(
            brokers=kafka_config.brokers(),
            topic_prefix=kafka_config.topic_prefix(),
            dlq_dir=kafka_config.dlq_dir(),
            queue_size=kafka_config.tap_queue_size(),
            send_timeout_ms=kafka_config.send_timeout_ms(),
            linger_ms=kafka_config.linger_ms(),
        )


# ──────────────────────────────────────────────────────────────────
# 指标 (lazy, 复用 Prometheus client)
# ──────────────────────────────────────────────────────────────────


class _Metrics:
    """KafkaEventTap 指标. 模块级单例, lazy 初始化避免无 prometheus_client 时崩."""

    def __init__(self) -> None:
        self._enabled = False
        self.tap_in: Any = None
        self.tap_dropped_queue_full: Any = None
        self.tap_filtered_l2: Any = None
        self.tap_skipped_unmapped: Any = None
        self.send_ok: Any = None
        self.send_failed: Any = None
        self.dlq_written: Any = None
        self.dlq_write_failed: Any = None
        self.queue_depth: Any = None
        self.degraded: Any = None
        self._init_lock = threading.Lock()

    def ensure(self) -> None:
        if self._enabled:
            return
        with self._init_lock:
            enabled: bool = self._enabled
            if enabled:
                return
            try:
                from prometheus_client import Counter, Gauge
            except ImportError:
                logger.debug("prometheus_client 不可用, KafkaEventTap 指标禁用")
                return
            self.tap_in = Counter(
                "hx_kafka_tap_in_total", "Frames entering KafkaEventTap.tap()", ["event_type"]
            )
            self.tap_dropped_queue_full = Counter(
                "hx_kafka_tap_dropped_queue_full_total",
                "Frames dropped because internal queue is full",
                ["topic"],
            )
            self.tap_filtered_l2 = Counter(
                "hx_kafka_tap_filtered_l2_total",
                "L2 raw frames defensively rejected by tap",
                ["event_type"],
            )
            self.tap_skipped_unmapped = Counter(
                "hx_kafka_tap_skipped_unmapped_total",
                "Frames skipped because event_type has no topic mapping",
                ["event_type"],
            )
            self.send_ok = Counter("hx_kafka_send_ok_total", "Successful aiokafka sends", ["topic"])
            self.send_failed = Counter(
                "hx_kafka_send_failed_total",
                "Failed aiokafka sends (after which the frame goes to DLQ)",
                ["topic", "reason"],
            )
            self.dlq_written = Counter(
                "hx_kafka_dlq_written_total", "Frames written to local DLQ files", ["topic"]
            )
            self.dlq_write_failed = Counter(
                "hx_kafka_dlq_write_failed_total", "DLQ write failures", ["topic", "reason"]
            )
            self.queue_depth = Gauge("hx_kafka_tap_queue_depth", "Current tap queue depth")
            self.degraded = Gauge(
                "hx_kafka_tap_degraded",
                "1 = tap in degraded mode (broker unreachable, DLQ-only), 0 = normal",
            )
            self._enabled = True


_metrics = _Metrics()


# ──────────────────────────────────────────────────────────────────
# DLQ 写入 (gzip ndjson, 按小时滚动)
# ──────────────────────────────────────────────────────────────────


class _DLQWriter:
    """本地兜底文件:broker 失联时直接落盘。

    线程安全:`tap()` 在 event loop 线程调用 ``write``;但 _DLQWriter
    内部用普通 ``threading.Lock`` 防止与 drain task 并发写。
    """

    def __init__(self, dlq_dir: str) -> None:
        self._dir = Path(dlq_dir)
        self._lock = threading.Lock()
        # 缓存当前正在写的 gzip handle. key = (topic, hour_bucket_iso)
        self._handles: dict[tuple[str, str], Any] = {}

    @staticmethod
    def _hour_bucket() -> str:
        return datetime.now(UTC).strftime("%Y-%m-%dT%H")

    def _open_handle(self, topic: str) -> Any:
        bucket = self._hour_bucket()
        key = (topic, bucket)
        h = self._handles.get(key)
        if h is not None:
            return h
        # 关掉旧 bucket
        for old_key in list(self._handles.keys()):
            if old_key[0] == topic and old_key != key:
                with contextlib.suppress(Exception):
                    self._handles[old_key].close()
                self._handles.pop(old_key, None)

        topic_dir = self._dir / topic
        topic_dir.mkdir(parents=True, exist_ok=True)
        path = topic_dir / f"{bucket}.ndjson.gz"
        # mode 'ab' = append binary; gzip 支持追加 (会产生多 member 文件,
        # 但 gunzip / pandas.read_csv 都能正确解出全部内容).
        h = gzip.open(path, "ab", compresslevel=3)  # noqa: SIM115 — 句柄池存 self._handles,复用后统一关闭
        self._handles[key] = h
        return h

    def write(self, topic: str, frame: bytes) -> bool:
        """写一帧到 DLQ。frame 应是已包含尾部换行的 NDJSON 字节,
        或者纯 JSON 字节(本函数会补换行)。

        Returns
        -------
        bool: True 写入成功, False 写入失败 (已记 metric)。
        """
        try:
            with self._lock:
                h = self._open_handle(topic)
                if not frame.endswith(b"\n"):
                    h.write(frame + b"\n")
                else:
                    h.write(frame)
            _metrics.ensure()
            if _metrics.dlq_written is not None:
                _metrics.dlq_written.labels(topic=topic).inc()
            return True
        except Exception as e:
            logger.warning("DLQ write failed topic=%s err=%s", topic, e)
            _metrics.ensure()
            if _metrics.dlq_write_failed is not None:
                _metrics.dlq_write_failed.labels(topic=topic, reason=type(e).__name__).inc()
            return False

    def close(self) -> None:
        with self._lock:
            for h in self._handles.values():
                with contextlib.suppress(Exception):
                    h.close()
            self._handles.clear()


# ──────────────────────────────────────────────────────────────────
# Producer 抽象 (允许测试注入 stub)
# ──────────────────────────────────────────────────────────────────


class _ProducerFactory:
    """默认走 aiokafka.AIOKafkaProducer; 测试可替换。"""

    def __init__(
        self,
        *,
        bootstrap_servers: str,
        client_id: str,
        linger_ms: int,
        enable_idempotence: bool,
        request_timeout_ms: int,
    ) -> None:
        self._bootstrap = bootstrap_servers
        self._client_id = client_id
        self._linger_ms = linger_ms
        self._enable_idempotence = enable_idempotence
        self._request_timeout_ms = request_timeout_ms

    async def create(self) -> Any:
        from aiokafka import AIOKafkaProducer

        producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap,
            client_id=self._client_id,
            linger_ms=self._linger_ms,
            compression_type="lz4",
            enable_idempotence=self._enable_idempotence,
            acks="all" if self._enable_idempotence else 1,
            request_timeout_ms=self._request_timeout_ms,
            # idempotent 模式下 aiokafka 自带 retries; 这里不额外加
        )
        await producer.start()
        return producer


ProducerFactory = Callable[[], Any]
"""测试注入: async () -> producer-like; 必须实现 ``send(topic, value, key, headers)``
和 ``stop()``。"""


# ──────────────────────────────────────────────────────────────────
# 主体: KafkaEventTap
# ──────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class _PendingItem:
    topic: str
    key: bytes | None
    frame: bytes
    headers: list[tuple[str, bytes]]


class KafkaEventTap:
    """IPC 事件 → Kafka 抄送器。

    使用
    ----
    ::

        cfg = KafkaTapConfig.from_config()
        tap = KafkaEventTap(cfg)
        await tap.start()                 # 建立 producer 连接 (失败 → degraded)
        # ... 在 EngineIPCServer._enqueue_event 末尾:
        tap.tap(frame, event_type, seq, payload=payload)
        # ...
        await tap.stop()

    线程模型
    --------
    - ``tap()`` 必须在 event loop 线程调用 (与 ``_enqueue_event`` 相同),
      做的事情极少:`Queue.put_nowait` + 几个 dict 查询。
    - 后台 ``_drain_loop`` task 负责把 queue 里的项目实际推到 aiokafka producer,
      处理 send 失败 → DLQ 兜底。
    - 后台 ``_reconnect_loop`` task 在 ``degraded=True`` 期间每 N 秒尝试重连。
    """

    def __init__(
        self,
        config: KafkaTapConfig | None = None,
        *,
        producer_factory: Callable[..., Any] | None = None,
        topic_map: dict[str, str] | None = None,
    ) -> None:
        self._cfg = config or KafkaTapConfig.from_config()
        self._producer_factory_override = producer_factory
        self._topic_map = topic_map or EVENT_TYPE_TO_TOPIC

        self._producer: Any = None
        self._queue: asyncio.Queue[_PendingItem] | None = None
        self._dlq = _DLQWriter(self._cfg.dlq_dir)

        self._drain_task: asyncio.Task | None = None
        self._reconnect_task: asyncio.Task | None = None
        self._stopped = asyncio.Event()
        self._started = False

        # degraded = broker 不可达,直接 DLQ; 周期性尝试恢复
        self._degraded = False

        # 进程内自增 seq, 用于 Kafka message header (与帧内 seq 同步)
        self._counter_lock = threading.Lock()
        self._send_attempts = 0

    # ── 公共生命周期 ─────────────────────────────────────────────

    @property
    def is_started(self) -> bool:
        return self._started

    @property
    def is_degraded(self) -> bool:
        return self._degraded

    @property
    def queue_depth(self) -> int:
        return self._queue.qsize() if self._queue is not None else 0

    async def start(self) -> None:
        """建立 producer 连接 + 启动后台 drain task。

        broker 不可达不 raise, 进入 degraded 模式由 _reconnect_loop 恢复。
        """
        if self._started:
            return
        _metrics.ensure()
        self._queue = asyncio.Queue(maxsize=self._cfg.queue_size)
        self._stopped = asyncio.Event()

        await self._try_connect()  # 失败 → self._degraded = True, 不 raise

        # drain task 总是要起:即使 degraded, queue 里的项目也要被处理(直接 DLQ)
        self._drain_task = asyncio.create_task(self._drain_loop(), name="kafka_tap_drain")
        # reconnect task 总是要起:进入 degraded 后周期性恢复
        self._reconnect_task = asyncio.create_task(
            self._reconnect_loop(), name="kafka_tap_reconnect"
        )
        self._started = True
        logger.info(
            "KafkaEventTap started (brokers=%s degraded=%s queue=%d)",
            self._cfg.brokers,
            self._degraded,
            self._cfg.queue_size,
        )

    async def stop(self, *, flush_timeout_s: float = 5.0) -> None:
        """优雅关闭:发完 queue 里的项目 → 关 producer → 关 DLQ。"""
        if not self._started:
            return
        self._stopped.set()
        # 等 drain 把 queue 清空
        if self._drain_task is not None:
            try:
                await asyncio.wait_for(self._drain_task, timeout=flush_timeout_s)
            except TimeoutError:
                logger.warning(
                    "KafkaEventTap drain didn't finish in %.1fs, cancelling", flush_timeout_s
                )
                self._drain_task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await self._drain_task
            self._drain_task = None
        if self._reconnect_task is not None:
            self._reconnect_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._reconnect_task
            self._reconnect_task = None
        if self._producer is not None:
            try:
                await self._producer.stop()
            except Exception:
                logger.exception("KafkaEventTap producer.stop() failed")
            self._producer = None
        self._dlq.close()
        self._started = False
        logger.info("KafkaEventTap stopped")

    # ── 公共入口 (HFT event loop 调用) ───────────────────────────

    def tap(
        self,
        frame: bytes,
        event_type: str,
        seq: int,
        *,
        payload: dict[str, Any] | None = None,
        instrument_id: str = "",
    ) -> None:
        """**同步**入队一帧;永远不阻塞。

        必须在 event loop 线程调用 (同 ``EngineIPCServer._enqueue_event``)。
        失败模式:
        - 未启动:silently skip (允许配置默认关时一切正常)
        - L2 raw:defensive 拦截 (上游已拦,这里再守一道)
        - 未映射 topic:silently skip
        - queue 满:直接 DLQ
        - degraded 模式:直接 DLQ
        """
        if not self._started or self._queue is None:
            return

        # L2 raw 红线 (与 engine_server 同步, 含 kafka_tap 额外禁入)
        if event_type in _KAFKA_TAP_FORBIDDEN_TYPES:
            if _metrics.tap_filtered_l2 is not None:
                _metrics.tap_filtered_l2.labels(event_type=event_type).inc()
            return

        topic_base = self._topic_map.get(event_type)
        if topic_base is None:
            if _metrics.tap_skipped_unmapped is not None:
                _metrics.tap_skipped_unmapped.labels(event_type=event_type).inc()
            return
        topic = (self._cfg.topic_prefix or "") + topic_base

        if _metrics.tap_in is not None:
            _metrics.tap_in.labels(event_type=event_type).inc()

        # Partition key 提取
        key_bytes = self._extract_key(topic_base, payload, instrument_id)

        # Message headers
        headers: list[tuple[str, bytes]] = [
            ("event_type", event_type.encode("utf-8", errors="replace")),
            ("seq", str(seq).encode("ascii")),
            ("schema_version", b"1"),
        ]
        if payload is not None:
            via = payload.get("via_channel") or payload.get("channel")
            if isinstance(via, str) and via:
                headers.append(("via_channel", via.encode("utf-8", errors="replace")))
            trace_id = payload.get("trace_id")
            if isinstance(trace_id, str) and trace_id:
                headers.append(("trace_id", trace_id.encode("ascii", errors="replace")))

        item = _PendingItem(topic=topic, key=key_bytes, frame=frame, headers=headers)

        # degraded → 直接 DLQ, 不入 queue
        if self._degraded:
            self._dlq.write(topic, frame)
            return

        try:
            self._queue.put_nowait(item)
            if _metrics.queue_depth is not None:
                _metrics.queue_depth.set(self._queue.qsize())
        except asyncio.QueueFull:
            if _metrics.tap_dropped_queue_full is not None:
                _metrics.tap_dropped_queue_full.labels(topic=topic).inc()
            self._dlq.write(topic, frame)

    # ── 内部: 连接管理 ──────────────────────────────────────────

    async def _try_connect(self) -> None:
        """尝试连接 broker。

        - 连接失败 (broker 不可达 / 超时等) → degraded=True, **不 raise**
        - aiokafka 未安装 → **raise RuntimeError**, 这是部署 bug 不是降级场景
        """
        if self._producer is not None:
            return
        try:
            if self._producer_factory_override is not None:
                self._producer = await self._producer_factory_override()
            else:
                factory = _ProducerFactory(
                    bootstrap_servers=self._cfg.brokers,
                    client_id=f"hx-engine-tap-{socket.gethostname()}-{os.getpid()}",
                    linger_ms=self._cfg.linger_ms,
                    enable_idempotence=self._cfg.enable_idempotence,
                    request_timeout_ms=self._cfg.send_timeout_ms * 2,
                )
                self._producer = await factory.create()
            self._degraded = False
            if _metrics.degraded is not None:
                _metrics.degraded.set(0)
            logger.info("KafkaEventTap producer connected (brokers=%s)", self._cfg.brokers)
        except ImportError as e:
            # aiokafka 未安装 — 部署配置错误, 不要静默降级
            raise RuntimeError(
                "kafka.enabled=True 但 aiokafka 未安装。"
                '请运行 `uv pip install ".[kafka]"` 安装,'
                "或把 kafka.enabled 设为 False。"
                f"原始错误: {e}"
            ) from e
        except Exception as e:
            self._degraded = True
            if _metrics.degraded is not None:
                _metrics.degraded.set(1)
            logger.warning(
                "KafkaEventTap producer connect failed (degraded=True): %s; will retry every %.1fs",
                e,
                self._cfg.reconnect_interval_s,
            )

    async def _reconnect_loop(self) -> None:
        """degraded 期间周期性尝试重连。"""
        try:
            while not self._stopped.is_set():
                try:
                    await asyncio.wait_for(
                        self._stopped.wait(), timeout=self._cfg.reconnect_interval_s
                    )
                    return  # 收到 stop
                except TimeoutError:
                    logger.debug("重连超时按继续重试: degraded=%r", self._degraded, exc_info=True)
                    pass
                if not self._degraded:
                    continue
                # 尝试重连
                await self._try_connect()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("KafkaEventTap reconnect loop crashed")

    # ── 内部: drain ──────────────────────────────────────────────

    async def _drain_loop(self) -> None:
        """从 queue 取出帧 → 走 aiokafka producer。失败 → DLQ。"""
        assert self._queue is not None
        timeout = self._cfg.send_timeout_ms / 1000.0
        try:
            while not (self._stopped.is_set() and self._queue.empty()):
                try:
                    item = await asyncio.wait_for(self._queue.get(), timeout=0.5)
                except TimeoutError:
                    logger.debug("drain 取帧超时按继续轮询: %r", self._stopped, exc_info=True)
                    continue

                if _metrics.queue_depth is not None:
                    _metrics.queue_depth.set(self._queue.qsize())

                if self._producer is None:
                    # degraded 模式或刚启动:直接 DLQ
                    self._dlq.write(item.topic, item.frame)
                    self._queue.task_done()
                    continue

                try:
                    fut = await self._producer.send(
                        item.topic,
                        value=item.frame,
                        key=item.key,
                        headers=item.headers,
                    )
                    # aiokafka.send 返回 future,await 该 future = 确认 leader ack。
                    # 用 wait_for 加超时;超时视为发送失败 → DLQ。
                    await asyncio.wait_for(fut, timeout=timeout)
                    if _metrics.send_ok is not None:
                        _metrics.send_ok.labels(topic=item.topic).inc()
                except TimeoutError:
                    if _metrics.send_failed is not None:
                        _metrics.send_failed.labels(topic=item.topic, reason="timeout").inc()
                    self._dlq.write(item.topic, item.frame)
                except Exception as e:
                    reason = type(e).__name__
                    if _metrics.send_failed is not None:
                        _metrics.send_failed.labels(topic=item.topic, reason=reason).inc()
                    self._dlq.write(item.topic, item.frame)
                    # producer 内部错误 → 退化, 后续帧走 DLQ + reconnect_loop 恢复
                    if not self._is_recoverable(e):
                        logger.warning(
                            "KafkaEventTap producer unrecoverable err=%s, going degraded", e
                        )
                        self._degraded = True
                        if _metrics.degraded is not None:
                            _metrics.degraded.set(1)
                        if self._producer is not None:
                            with contextlib.suppress(Exception):
                                await self._producer.stop()
                            self._producer = None
                finally:
                    self._queue.task_done()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("KafkaEventTap drain loop crashed")

    @staticmethod
    def _is_recoverable(e: Exception) -> bool:
        """判断 aiokafka 异常是否可恢复 (短期性)。

        - asyncio.TimeoutError, BufferError 视为短期性
        - 其他 aiokafka 异常视为不可恢复, 强制重连
        """
        return isinstance(e, (asyncio.TimeoutError, BufferError))

    # ── 内部: key 提取 ──────────────────────────────────────────

    @staticmethod
    def _extract_key(
        topic_base: str, payload: dict[str, Any] | None, instrument_id: str
    ) -> bytes | None:
        """按 topic 类别提取 partition key。

        约定 (与 topics.yaml 对齐):
        - md.*    → instrument_id
        - oms.*   → client_order_id || account_id
        - audit.* → trace_id || client_order_id (本模块不处理)
        """
        if topic_base.startswith("md."):
            if instrument_id:
                return instrument_id.encode("utf-8", errors="replace")
            if payload:
                iid = payload.get("instrument_id") or payload.get("symbol")
                if isinstance(iid, str) and iid:
                    return iid.encode("utf-8", errors="replace")
            return None

        if topic_base.startswith("oms."):
            if payload:
                for k in ("client_order_id", "order_id", "account_id"):
                    v = payload.get(k)
                    if isinstance(v, str) and v:
                        return v.encode("utf-8", errors="replace")
                    if isinstance(v, int):
                        return str(v).encode("ascii")
            return None

        return None


__all__ = [
    "EVENT_TYPE_TO_TOPIC",
    "KafkaEventTap",
    "KafkaTapConfig",
]
