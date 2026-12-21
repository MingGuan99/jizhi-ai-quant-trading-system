"""B3 审计事件 SQLite 双写 Sink.

将 DynAuditEmitter 发出的事件批量写入 audit_events 表（persistence.py v17 迁移建表）.
设计原则：
- 缓冲批量写入（默认 50 条 flush 一次），减少 SQLite I/O
- fail-safe：flush 异常仅 warning，不阻塞 emitter
- pool 可外部注入（测试友好）
"""

from __future__ import annotations

import contextlib
import json
import logging
import threading
import time
from typing import Any

logger = logging.getLogger("hx.dyn_audit_sqlite")

# 默认缓冲阈值
_DEFAULT_BUFFER_SIZE = 50

# flush 持续失败时的缓冲硬上限: 超限丢最旧并计数告警, 防止持久 DB 故障下
# 内存无界增长 (2026-08-28 审计 L-1; 原设计"失败保留待重试"在故障永续时无界)
_MAX_RETAINED = 10_000


class DynAuditSqliteSink:
    """审计事件 SQLite 写入 Sink（callable + flush）.

    作为 callable 注册到 DynAuditEmitter.set_sqlite_sink()，
    每条事件调用一次 __call__，内部缓冲满后自动 flush.
    """

    def __init__(self, buffer_size: int = _DEFAULT_BUFFER_SIZE) -> None:
        self._buffer: list[dict[str, Any]] = []
        self._buffer_size = buffer_size
        self._dropped: int = 0
        self._lock = threading.Lock()
        # R8 C3 (2026-09-06): flush 互斥 —— emitter 心跳线程与业务线程可并发触发
        # flush, 旧实现两个 flush 各自快照同一份 buffer 都执行 INSERT → 整批重复
        # 入库。_flush_lock 与 _lock 分离: 不在 I/O 期间持 _lock (append 不被 DB 阻塞)。
        self._flush_lock = threading.Lock()
        self._pool: Any = None  # 可外部注入

    # ── pool 获取 ─────────────────────────────────────────────────

    def _get_pool(self) -> Any:
        """获取连接池. 优先使用外部注入的 _pool，否则走全局 get_pool()."""
        if self._pool is not None:
            return self._pool
        from my_trader_pkg.engine.persistence import get_pool

        return get_pool()

    # ── callable 入口 ─────────────────────────────────────────────

    def __call__(self, record: dict[str, Any]) -> None:
        """将事件记录加入 buffer，满时自动 flush."""
        with self._lock:
            if len(self._buffer) >= _MAX_RETAINED:
                dropped = len(self._buffer) - _MAX_RETAINED + 1
                del self._buffer[:dropped]
                self._dropped += dropped
                logger.warning(
                    "[dyn_audit_sqlite] 缓冲超硬上限 %d, 丢最旧 %d 条 (累计丢 %d, DB 持久故障?)",
                    _MAX_RETAINED,
                    dropped,
                    self._dropped,
                )
            self._buffer.append(record)
            should_flush = len(self._buffer) >= self._buffer_size
        if should_flush:
            self.flush()

    # ── flush ─────────────────────────────────────────────────────

    def flush(self) -> None:
        """将 buffer 中所有记录写入 audit_events 表.

        写入成功后才清空 buffer，失败时保留记录待下次重试。
        故障时仅 warning，不抛异常.
        """
        with self._flush_lock:
            with self._lock:
                if not self._buffer:
                    return
                records = self._buffer[:]

            began = False
            try:
                pool = self._get_pool()
                conn = pool.get()
                now_ms = int(time.time() * 1000)
                # R8 C3 (2026-09-06): 显式事务包裹整批 (对齐 vpn_resilience BUG-002
                # 同型修复) —— 连接池为 autocommit, 旧实现逐条 INSERT 立即提交,
                # 第 N 条失败时前 N-1 条已落库而 buffer 保留全部记录, 下次 flush
                # 重复 INSERT (audit_events.seq 无唯一约束不拦截) → 审计表重复行。
                conn.execute("BEGIN")
                began = True
                for rec in records:
                    payload = rec.get("payload", {})
                    payload_str = (
                        json.dumps(
                            payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False
                        )
                        if isinstance(payload, dict)
                        else str(payload)
                    )
                    conn.execute(
                        "INSERT INTO audit_events"
                        "(seq, ts_ns, process, trace_id, category, event, severity, payload, created_at_ms) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            rec.get("seq", 0),
                            rec.get("ts_ns", 0),
                            rec.get("process", ""),
                            rec.get("trace_id", ""),
                            rec.get("category", ""),
                            rec.get("event", ""),
                            rec.get("severity", "INFO"),
                            payload_str,
                            now_ms,
                        ),
                    )
                conn.execute("COMMIT")
                # 写入成功后才清空已写入的记录
                with self._lock:
                    self._buffer = self._buffer[len(records) :]
            except Exception as e:
                # 只回滚本 flush 自己开启的事务 (2026-09-07 午间审计): 连接池
                # per-thread 共享, BEGIN 失败 (外层显式事务在途时嵌套) 一律
                # ROLLBACK 会把外层事务一并回滚 —— 同线程 _batch_upsert 等
                # 显式事务用户的写入会静默丢失。BEGIN 未成功时整批未写入,
                # buffer 保留记录即可。
                if began:
                    with contextlib.suppress(Exception):
                        conn.execute("ROLLBACK")
                logger.warning(
                    "[dyn_audit_sqlite] flush failed (%d records retained): %s", len(records), e
                )


def install_sqlite_sink(emitter: Any) -> DynAuditSqliteSink:
    """创建 DynAuditSqliteSink 并注册到 emitter.

    Parameters
    ----------
    emitter : DynAuditEmitter
        目标 emitter 实例.

    Returns
    -------
    DynAuditSqliteSink
        创建的 sink 实例（可进一步注入 pool 等）.
    """
    sink = DynAuditSqliteSink()
    emitter.set_sqlite_sink(sink)
    return sink


__all__ = [
    "DynAuditSqliteSink",
    "install_sqlite_sink",
]
