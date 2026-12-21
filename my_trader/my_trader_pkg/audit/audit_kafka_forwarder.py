"""审计 jsonl → Kafka 流转发器 (Phase 2 S2.1 PR-C, 2026-05-15).

定位
====
独立 sidecar 进程, 与 HFT Engine / Strategy Worker / AI Service 三进程平级。
持续 tail 本地审计 jsonl 文件, **原文行**(不解析、不重签)推送到 Kafka。

源 → topic 映射 (与 ``infra/redpanda/topics.yaml`` 对齐)
-----------------------------------------------------
- ``logs/ai_decision.jsonl`` → ``audit.decision.v1``    (partition key = trace_id)
- ``logs/risk_audit.jsonl``  → ``audit.risk.v1``         (partition key = client_order_id)

为什么是独立进程而不是 KafkaEventTap 的一部分?
=============================================
- ``ai_decision.jsonl`` 由 ``ai_tools.audit`` 在 AI Service 进程里写,
  HFT Engine 进程的 ``KafkaEventTap`` 看不见这个文件。
- ``risk_audit.jsonl`` 由风控管道在 HFT Engine 写, 但走 ``ipc/engine_server``
  的内存事件路径 (不入 jsonl)。文件落盘由 ``common.audit.AuditWriter`` 单独
  做, 与事件循环异步。
- 把审计转发独立成进程, 失败模式与 HFT/AI 完全解耦:Kafka 挂了不影响
  审计文件继续被写入, forwarder 重启后从 checkpoint 续转。

红线对应 (架构 §3, §5.3)
========================
- **R1**:本模块**不在** HFT 进程内运行。与其他三进程独立 本机进程 unit。
- **R2**:崩溃 / OOM 只影响 forwarder 自己;审计文件继续写, 重启后 catch-up。
- **审计完整性**:
  * **原文产出**:每行 jsonl 内容 (含 ``_hmac_sig``) **原样** produce, 不重新编码。
    消费侧用同一把 ``MT_AUDIT_HMAC_KEY`` 验证 HMAC 链。
  * **顺序**:topic ``audit.*`` 都是 1-partition, 单 producer 保单源顺序;
    consumer 看到的 offset 顺序 = 文件行顺序。
  * **不丢**:checkpoint 在 send 成功后才更新;send 失败的行下次重试。
    重启不会跳过未确认的行 (代价是 send 失败的行可能被重复转发 —
    consumer 用 ``(file, position)`` header 自行去重)。

Checkpoint 文件
===============
JSON, 默认路径 ``logs/audit_kafka_forwarder_state.json``::

    {
      "version": 1,
      "updated_at": "2026-05-15T...",
      "files": {
        "logs/ai_decision.jsonl": {
          "dev": 0, "inode": 0, "position": 12345,
          "rotated_seen": 3
        },
        ...
      }
    }

文件 rotation 检测:每次 poll 比对 (dev, inode);变了 → 视为 rotation,
继续从新文件 offset 0 读。(原文件剩余尾部如已超过上次 position 才有遗漏风险,
common.audit.AuditWriter 的 rotation 触发条件是文件大小, 不会在写入中途切。)

CLI
===
::

    # 默认: 长驻
    python -m audit_kafka_forwarder

    # 一次性: 把当前所有未转发的行送完然后退出 (用于补抓 / 测试)
    python -m audit_kafka_forwarder --once

环境变量
========
- ``MT_KAFKA_BROKERS``                  brokers 地址 (默认 ``127.0.0.1:19092``)
- ``MT_KAFKA_TOPIC_PREFIX``             topic 前缀
- ``MT_AUDIT_FORWARDER_STATE_FILE``     checkpoint 文件路径
- ``MT_AUDIT_FORWARDER_POLL_MS``        tail 轮询间隔 (默认 250ms)
- ``MT_AUDIT_FORWARDER_FLUSH_INTERVAL`` 多少行 flush 一次 checkpoint (默认 100)
- ``MT_WEB_LOG_DIR``                        审计 jsonl 所在目录 (默认 ``logs``)
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import os
import signal
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from typing import Any

logger = logging.getLogger("hx.audit_kafka_forwarder")


# ──────────────────────────────────────────────────────────────────
# 源文件 → topic 映射 + partition key 字段
# 与 infra/redpanda/topics.yaml 对齐, 修改时同步两边。
# ──────────────────────────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class AuditSource:
    name: str  # 人读名 (日志/指标用)
    relative_path: str  # log_dir 下的相对路径
    topic: str  # 目标 topic (不含前缀)
    partition_key_field: str  # jsonl 行内字段, 优先从顶层取, 再从 payload 取


AUDIT_SOURCES: tuple[AuditSource, ...] = (
    AuditSource(
        name="ai_decision",
        relative_path="ai_decision.jsonl",
        topic="audit.decision.v1",
        partition_key_field="trace_id",
    ),
    AuditSource(
        name="risk_audit",
        relative_path="risk_audit.jsonl",
        topic="audit.risk.v1",
        partition_key_field="client_order_id",
    ),
)


# ──────────────────────────────────────────────────────────────────
# 文件状态 & checkpoint 存储
# ──────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class FileState:
    """单个被 tail 文件的进度状态。

    P2-20260521-04 FIX: 区分 `position` (已读位置) 与 `committed_position` (已确认
    send 成功位置). 旧实现 checkpoint 写 `position` (一个 list(read_new_lines()) 即
    跳到批末), 批内 _maybe_flush_state 触发时把 checkpoint 越过未确认行, 进程在
    该窗口硬崩溃后这些行被永久跳过 (违背 docstring「重启不会跳过未确认的行」).
    现在 checkpoint 持久化 `committed_position`, 仅在 send 成功后由 forwarder 推进;
    load 时把 committed_position 作为 position 初值, 重启从已确认位置继续读.
    """

    path: str
    dev: int = 0
    inode: int = 0
    position: int = 0
    rotated_seen: int = 0  # 检测到 rotation 的次数 (运维诊断)
    committed_position: int = 0  # P2-20260521-04: 已确认 send 成功的最大行末偏移

    def to_dict(self) -> dict[str, Any]:
        # 关键: 落盘只写 committed_position. 重启用它作 position 初值 (见 from_dict),
        # 保证 at-least-once 不丢: 任何未确认 send 的行在重启后会被重新读取/转发.
        return {
            "dev": self.dev,
            "inode": self.inode,
            "position": self.committed_position,
            "rotated_seen": self.rotated_seen,
        }

    @classmethod
    def from_dict(cls, path: str, d: dict[str, Any]) -> FileState:
        # 历史 checkpoint 没有 committed_position 字段, 把 position 当 committed 初值
        # (兼容旧 schema; 由于旧实现也会写 position 到批末, 旧 checkpoint 仍可能丢
        # 已读但未确认的行 -- 一次性升级损耗, 之后不再丢).
        pos = int(d.get("position", 0))
        return cls(
            path=path,
            dev=int(d.get("dev", 0)),
            inode=int(d.get("inode", 0)),
            position=pos,
            rotated_seen=int(d.get("rotated_seen", 0)),
            committed_position=pos,
        )


class CheckpointStore:
    """checkpoint JSON 文件的读写。原子写入 (write tmp + rename)。"""

    SCHEMA_VERSION: int = 1

    def __init__(self, path: Path) -> None:
        self._path = path

    @property
    def path(self) -> Path:
        return self._path

    def load(self) -> dict[str, FileState]:
        if not self._path.exists() or self._path.stat().st_size == 0:
            return {}
        try:
            d = json.loads(self._path.read_text(encoding="utf-8"))
        except Exception as e:
            logger.warning("checkpoint load 失败 (%s), 从 0 重新开始: %s", self._path, e)
            return {}
        if d.get("version") != self.SCHEMA_VERSION:
            logger.warning(
                "checkpoint schema 不匹配 (got %s, want %s); 从 0 重新开始",
                d.get("version"),
                self.SCHEMA_VERSION,
            )
            return {}
        files = d.get("files") or {}
        return {p: FileState.from_dict(p, s) for p, s in files.items()}

    def save(self, states: dict[str, FileState]) -> None:
        payload = {
            "version": self.SCHEMA_VERSION,
            "updated_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "files": {p: s.to_dict() for p, s in states.items()},
        }
        self._path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._path.with_suffix(self._path.suffix + ".tmp")
        try:
            tmp.write_text(
                json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
            )
            os.replace(tmp, self._path)
        except Exception as e:
            logger.warning("checkpoint save 失败 (%s): %s", self._path, e)
            with contextlib.suppress(Exception):
                tmp.unlink(missing_ok=True)


# ──────────────────────────────────────────────────────────────────
# Tail 读取 (rotation-aware)
# ──────────────────────────────────────────────────────────────────


class JsonlTailReader:
    """对单个 jsonl 文件做 rotation-aware tail。

    用法
    ----
    reader = JsonlTailReader(Path(".../ai_decision.jsonl"), state=...)
    while True:
        for line in reader.read_new_lines():
            ...  # process
        await asyncio.sleep(0.25)

    rotation 检测
    ------------
    每次读取前 stat 文件: 若 (dev, inode) 与上次不同, 视为 rotation。
    旧文件的剩余 tail 不再回读 (假设 rotation 触发条件是大小, 不会切到一半)。
    """

    def __init__(self, path: Path, state: FileState | None = None) -> None:
        self._path = path
        self.state = state or FileState(path=str(path))
        self._fh: Any = None  # 当前打开的 file handle
        self._partial: bytes = b""

    @property
    def path(self) -> Path:
        return self._path

    def close(self) -> None:
        if self._fh is not None:
            with contextlib.suppress(Exception):
                self._fh.close()
            self._fh = None

    def rewind_to(self, position: int) -> None:
        """把 reader 回退到指定 position。

        用途:produce 失败时, 把已读但未确认 send 的行让 reader 在下次轮询
        时重新 yield。会重置 _fh 和 partial buffer。
        """
        self.state.position = max(0, position)
        if self._fh is not None:
            self._open_fresh(self.state.position)

    def _open_fresh(self, position: int) -> bool:
        """**不做 rotation 判断**, 纯粹 (重新) 打开文件 + seek + 同步 state.dev/inode.

        Returns:
            是否成功打开（文件在 close 后消失时为 False；调用方据此判活）。
        """
        self.close()
        if not self._path.exists():
            return False
        st = self._path.stat()
        self.state.dev = getattr(st, "st_dev", 0)
        self.state.inode = getattr(st, "st_ino", 0)
        self._fh = open(self._path, "rb")  # noqa: SIM115 — 长生命周期句柄存 self._fh,由 self.close() 关闭
        # 越过 EOF 时 seek 会 silently 把 position 设为请求值, 后续 read 返回 b''
        # 但 truncate 后 file size < position, 我们要重头开始。
        if position > st.st_size:
            position = 0
        self._fh.seek(position)
        self.state.position = position
        self._partial = b""
        return True

    def _stat_differs_from_state(self) -> bool:
        """若 state 已有非零 dev/inode 且当前文件 stat 不匹配, 视为 rotation 信号。

        - 首次打开 (state.dev=state.inode=0): 不算 rotation
        - 文件不存在: 不算 (caller 已检查)
        - truncate-in-place: size < state.position → 算 rotation
        """
        if self.state.dev == 0 and self.state.inode == 0:
            return False
        if not self._path.exists():
            return False
        st = self._path.stat()
        cur_dev = getattr(st, "st_dev", 0)
        cur_ino = getattr(st, "st_ino", 0)
        if cur_dev != self.state.dev or cur_ino != self.state.inode:
            return True
        return st.st_size < self.state.position

    def _drain_current(self) -> Iterable[tuple[bytes, int]]:
        """从当前 _fh 读到 EOF, 切行后 yield (line, position_after)."""
        if self._fh is None:
            return
        while True:
            chunk = self._fh.read(65536)
            if not chunk:
                break
            self._partial += chunk
            while True:
                idx = self._partial.find(b"\n")
                if idx < 0:
                    break
                line = self._partial[: idx + 1]
                self._partial = self._partial[idx + 1 :]
                self.state.position += len(line)
                yield line, self.state.position

    def read_new_lines(self) -> Iterable[tuple[bytes, int]]:
        """yield (line_bytes_with_newline, position_after_this_line)。

        语义
        ----
        - 文件不存在: yield 空, 静默
        - 首次打开 (无 _fh): 从 state.position 开始 (允许从 checkpoint 续读)
        - rotation 检测:
            * 模式 A (handle 在我们手上时 rotation 已发生):
              先 drain 当前 fd 到 EOF, 再 _stat_differs_from_state() → 重开
            * 模式 B (restart 后第一次打开发现 stat 与 state 不匹配):
              直接重开并 rotated_seen+=1
        - partial line (没读到 ``\\n``): 缓存到下次
        """
        if not self._path.exists():
            return

        # 模式 B: 首次打开, 但 state 有记录 → 比对 stat 与 state
        if self._fh is None:
            is_rotation_at_open = self._stat_differs_from_state()
            opened = self._open_fresh(0 if is_rotation_at_open else self.state.position)
            if not opened:
                return
            if is_rotation_at_open:
                self.state.rotated_seen += 1
                logger.info(
                    "%s: 启动期检测到 rotation (rotated_seen=%d)",
                    self._path.name,
                    self.state.rotated_seen,
                )
        else:
            # 已有 handle: 模式 A — 先把当前 fd 读到 EOF, 再判 rotation
            yield from self._drain_current()
            if self._stat_differs_from_state():
                self.state.rotated_seen += 1
                logger.info(
                    "%s: 运行中检测到 rotation (rotated_seen=%d)",
                    self._path.name,
                    self.state.rotated_seen,
                )
                self._open_fresh(0)
                if self._fh is None:
                    return

        yield from self._drain_current()


# ──────────────────────────────────────────────────────────────────
# Partition key 提取
# ──────────────────────────────────────────────────────────────────


def _extract_partition_key(line: bytes, field_name: str) -> bytes | None:
    """从一行 jsonl 提取 partition key。

    优先级:
    1. 顶层字段 (``trace_id`` / ``client_order_id``)
    2. ``payload`` 子对象中的同名字段

    解析失败 / 字段缺失 → 返回 None (Kafka producer 会做轮询路由)。
    """
    if not line:
        return None
    try:
        d = json.loads(line)
    except Exception:
        return None
    if not isinstance(d, dict):
        return None
    v = d.get(field_name)
    if v is None:
        payload = d.get("payload")
        if isinstance(payload, dict):
            v = payload.get(field_name)
    if v is None:
        return None
    if isinstance(v, str) and v:
        return v.encode("utf-8", errors="replace")
    if isinstance(v, (int, float)):
        return str(v).encode("ascii")
    return None


# ──────────────────────────────────────────────────────────────────
# Producer 抽象 (与 kafka_tap.py 风格一致, 测试可注入)
# ──────────────────────────────────────────────────────────────────


class _ForwarderProducerFactory:
    def __init__(self, *, bootstrap_servers: str, client_id: str) -> None:
        self._bootstrap = bootstrap_servers
        self._client_id = client_id

    async def create(self) -> Any:
        from aiokafka import AIOKafkaProducer

        producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap,
            client_id=self._client_id,
            linger_ms=50,  # 审计流量低, 攒批一点不影响延迟
            compression_type="lz4",
            enable_idempotence=True,
            acks="all",
        )
        await producer.start()
        return producer


# ──────────────────────────────────────────────────────────────────
# Forwarder 主体
# ──────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class ForwarderConfig:
    log_dir: str = "logs"
    brokers: str = "127.0.0.1:19092"
    topic_prefix: str = ""
    state_file: str = "logs/audit_kafka_forwarder_state.json"
    poll_interval_ms: int = 250
    flush_lines_interval: int = 100
    flush_seconds_interval: float = 5.0
    send_timeout_s: float = 10.0
    client_id: str = "hx-audit-forwarder"

    @classmethod
    def from_env(cls) -> ForwarderConfig:
        import socket

        from my_trader_pkg.env_utils import env_int, env_str

        try:
            from my_trader_pkg.configs import kafka_config

            brokers = kafka_config.brokers()
            topic_prefix = kafka_config.topic_prefix()
        except Exception:
            brokers = env_str("MT_KAFKA_BROKERS", "127.0.0.1:19092")
            topic_prefix = env_str("MT_KAFKA_TOPIC_PREFIX", "")

        log_dir = env_str("MT_WEB_LOG_DIR", "")
        if not log_dir:
            log_dir = str(runtime_log_dir(root=Path(__file__).resolve().parents[2]))

        return cls(
            log_dir=log_dir,
            brokers=brokers,
            topic_prefix=topic_prefix,
            state_file=env_str(
                "MT_AUDIT_FORWARDER_STATE_FILE",
                str(Path(log_dir) / "audit_kafka_forwarder_state.json"),
            ),
            poll_interval_ms=env_int("MT_AUDIT_FORWARDER_POLL_MS", 250),
            flush_lines_interval=env_int("MT_AUDIT_FORWARDER_FLUSH_INTERVAL", 100),
            client_id=f"hx-audit-forwarder-{socket.gethostname()}-{os.getpid()}",
        )


class AuditKafkaForwarder:
    """主体。

    线程模型:全部 asyncio 单线程 (一个进程一个 forwarder, 不需要 multi-thread)。
    """

    def __init__(
        self,
        config: ForwarderConfig | None = None,
        *,
        producer_factory: Callable[[], Any] | None = None,
        sources: Iterable[AuditSource] = AUDIT_SOURCES,
    ) -> None:
        self._cfg = config or ForwarderConfig.from_env()
        self._producer_factory_override = producer_factory
        self._sources = tuple(sources)

        self._producer: Any = None
        self._checkpoint = CheckpointStore(Path(self._cfg.state_file))
        self._readers: dict[str, JsonlTailReader] = {}
        # source.relative_path → (source, reader)
        self._source_for_path: dict[str, AuditSource] = {}

        self._stopped = asyncio.Event()
        self._started = False
        self._lines_since_flush = 0
        self._last_flush_ts = 0.0

    @property
    def is_started(self) -> bool:
        return self._started

    # ── 生命周期 ────────────────────────────────────────────────

    async def start(self) -> None:
        if self._started:
            return

        # 1) 建 producer
        if self._producer_factory_override is not None:
            self._producer = await self._producer_factory_override()
        else:
            factory = _ForwarderProducerFactory(
                bootstrap_servers=self._cfg.brokers,
                client_id=self._cfg.client_id,
            )
            self._producer = await factory.create()

        # 2) 加载 checkpoint
        states = self._checkpoint.load()
        log_dir = Path(self._cfg.log_dir)
        for src in self._sources:
            full_path = log_dir / src.relative_path
            key = str(full_path)
            self._source_for_path[key] = src
            state = states.get(key) or FileState(path=key)
            self._readers[key] = JsonlTailReader(full_path, state=state)

        self._last_flush_ts = time.monotonic()
        self._started = True
        logger.info(
            "AuditKafkaForwarder started (brokers=%s topics=%s sources=%d)",
            self._cfg.brokers,
            ",".join((self._cfg.topic_prefix or "") + s.topic for s in self._sources),
            len(self._sources),
        )

    async def stop(self) -> None:
        if not self._started:
            return
        self._stopped.set()
        # 最后一次 flush
        await self._flush_state(force=True)
        for r in self._readers.values():
            r.close()
        self._readers.clear()
        if self._producer is not None:
            try:
                await self._producer.stop()
            except Exception:
                logger.exception("producer.stop 异常")
            self._producer = None
        self._started = False
        logger.info("AuditKafkaForwarder stopped")

    # ── 主循环 ──────────────────────────────────────────────────

    async def run(self, *, run_once: bool = False) -> None:
        """主循环;``run_once=True`` 时把当前所有未转发的行送完然后退出。"""
        if not self._started:
            await self.start()

        poll_interval_s = max(0.01, self._cfg.poll_interval_ms / 1000.0)

        try:
            while not self._stopped.is_set():
                drained_any = await self._drain_once()
                if run_once and not drained_any:
                    break
                await self._maybe_flush_state(time_based=True)
                if self._stopped.is_set():
                    break
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stopped.wait(), timeout=poll_interval_s)
        finally:
            await self._flush_state(force=True)

    def trigger_stop(self) -> None:
        """signal handler 可以调这个。"""
        self._stopped.set()

    # ── 内部:转发一轮 ─────────────────────────────────────────

    async def _drain_once(self) -> bool:
        """对每个 source 读出新行并 produce。返回是否有任何行被处理。"""
        any_processed = False
        for path_str, reader in self._readers.items():
            src = self._source_for_path[path_str]
            topic = (self._cfg.topic_prefix or "") + src.topic
            try:
                lines = list(reader.read_new_lines())
            except Exception:
                logger.exception("%s tail 异常", path_str)
                continue
            for line_bytes, position_after in lines:
                # 跳过空行 (rotation 边界 / 误写)
                if line_bytes.strip() in (b"", b"\n"):
                    continue
                key = _extract_partition_key(line_bytes, src.partition_key_field)
                headers = [
                    ("source", src.name.encode("ascii")),
                    ("file", src.relative_path.encode("utf-8", errors="replace")),
                    ("position_after", str(position_after).encode("ascii")),
                    ("schema_version", b"1"),
                ]
                try:
                    fut = await self._producer.send(
                        topic, value=line_bytes, key=key, headers=headers
                    )
                    await asyncio.wait_for(fut, timeout=self._cfg.send_timeout_s)
                    any_processed = True
                    # P2-20260521-04 FIX: 确认 send 成功后才推进 committed_position.
                    # _flush_state 持久化 committed_position (见 FileState.to_dict),
                    # 批内 flush 也不会越过未确认行.
                    reader.state.committed_position = position_after
                    self._lines_since_flush += 1
                    await self._maybe_flush_state(time_based=False)
                except Exception as e:
                    logger.warning(
                        "%s 发送失败 (将在下次轮询重试): topic=%s err=%s",
                        path_str,
                        topic,
                        e,
                    )
                    # 把 reader 回退到这一行**之前**, 并重置 _fh + partial,
                    # 让下次 read_new_lines 重新 yield 这一行。
                    reader.rewind_to(position_after - len(line_bytes))
                    # 打断本 source 的剩余处理, 跳到下一 source
                    break
        return any_processed

    # ── 内部:checkpoint ──────────────────────────────────────

    async def _maybe_flush_state(self, *, time_based: bool) -> None:
        if not self._readers:
            return
        if time_based:
            elapsed = time.monotonic() - self._last_flush_ts
            if elapsed < self._cfg.flush_seconds_interval:
                return
        elif self._lines_since_flush < self._cfg.flush_lines_interval:
            return
        await self._flush_state(force=False)

    async def _flush_state(self, *, force: bool) -> None:
        if not self._readers:
            return
        states = {r.state.path: r.state for r in self._readers.values()}
        # 同步 IO; jsonl 写盘极快, 不需要 run_in_executor
        self._checkpoint.save(states)
        self._lines_since_flush = 0
        self._last_flush_ts = time.monotonic()


# ──────────────────────────────────────────────────────────────────
# CLI
# ──────────────────────────────────────────────────────────────────


def _setup_signals(forwarder: AuditKafkaForwarder, loop: asyncio.AbstractEventLoop) -> None:
    def _handler() -> None:
        logger.info("收到停机信号, 优雅退出中...")
        forwarder.trigger_stop()

    for sig_name in ("SIGTERM", "SIGINT"):
        sig = getattr(signal, sig_name, None)
        if sig is None:
            continue
        try:
            loop.add_signal_handler(sig, _handler)
        except (NotImplementedError, RuntimeError):
            # Windows 不支持 loop.add_signal_handler; 用 signal.signal 兜底
            with contextlib.suppress(Exception):
                signal.signal(sig, lambda *_: _handler())


async def _amain(args: argparse.Namespace) -> int:
    cfg = ForwarderConfig.from_env()
    forwarder = AuditKafkaForwarder(cfg)
    loop = asyncio.get_running_loop()
    _setup_signals(forwarder, loop)
    try:
        await forwarder.start()
    except Exception as e:
        logger.error("forwarder 启动失败: %s", e)
        return 2
    try:
        await forwarder.run(run_once=args.once)
    finally:
        await forwarder.stop()
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="审计 jsonl → Kafka 流转发器 (Phase 2 S2.1 PR-C)")
    parser.add_argument(
        "--once",
        action="store_true",
        help="把当前所有未转发的行送完然后退出 (用于补抓 / 测试)",
    )
    parser.add_argument(
        "--log-level",
        default=os.environ.get("MT_WEB_LOG_LEVEL", "INFO"),
        help="日志级别 (DEBUG/INFO/WARNING/ERROR)",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=args.log_level.upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    return asyncio.run(_amain(args))


if __name__ == "__main__":
    raise SystemExit(main())
