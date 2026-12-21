"""ABJournal — Decision + Outcome 两阶段 append-only 日志 (Phase 4 S4.2).

记录格式 (单行 JSON)
====================
**Decision** (``ABRouter.route`` 写)::

    {"kind": "decision", "decision_id": "abd-...", "experiment_id": "...",
     "variant": "champion|candidate", "key": "...", "ts": 1715760000.123,
     "traffic_pct_at_decision": 10, "status_at_decision": "active",
     "forced_reason": "", "tag": ""}

**Outcome** (业务侧后续 ``record_outcome`` 写)::

    {"kind": "outcome", "decision_id": "abd-...", "ts": 1715760001.456,
     "success": true, "pnl": 123.45, "latency_ms": 45.6, "error": null,
     "extra": {}}

写入路径
========
- 默认: ``logs/ab_decisions.jsonl``
- ``MT_ABLIVE_LOG_DIR`` / ``MT_ABLIVE_LOG_NAME`` 覆盖目录 / 文件名
- 复用 ``common.audit.AuditWriter`` 的轮转 + 独立 sidecar 哈希链（**行内无签名**，
  与 ``ai_decision.jsonl`` 不同源；完整口径唯一权威见
  ``common/journal_support.get_jsonl_writer`` docstring，2026-09-30 勘误）
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

from my_trader_pkg.common.journal_support import (
    get_jsonl_writer,
    iter_jsonl_records,
    reset_jsonl_writer,
    resolve_log_dir,
)
from my_trader_pkg.env_utils import env_int, env_str

from .types import ABDecision, ABOutcome

logger = logging.getLogger("hx.ab_live.journal")


ABJournalSink = Callable[[ABDecision | ABOutcome], None]


class ABJournal:
    """In-memory deque + 可选磁盘 sink. 线程安全, 失败转 logger.

    Parameters
    ----------
    persistent : bool
        ``True`` (默认) 启 AuditWriter 落盘; 测试可置 ``False``.
    sink : ABJournalSink, optional
        额外下游 sink (Kafka / Iceberg writer).
    in_memory_limit : int
        内存队列上限. 默认 50_000 (decisions + outcomes 合计).
    """

    def __init__(
        self,
        *,
        persistent: bool = True,
        sink: ABJournalSink | None = None,
        in_memory_limit: int = 50_000,
    ) -> None:
        self._lock = threading.Lock()
        self._decisions: list[ABDecision] = []
        self._outcomes: list[ABOutcome] = []
        self._sink = sink
        self._limit = max(0, int(in_memory_limit))
        self._writer = _get_ab_writer() if persistent else None

    # ──────────────────────────────────────────────────────────────
    # 写入
    # ──────────────────────────────────────────────────────────────

    def append_decision(self, decision: ABDecision) -> None:
        """记一次 route(). 永不抛."""
        with self._lock:
            self._decisions.append(decision)
            self._trim_locked()
        self._fan_out(decision)

    def append_outcome(self, outcome: ABOutcome) -> None:
        """记一次回报. 永不抛."""
        with self._lock:
            self._outcomes.append(outcome)
            self._trim_locked()
        self._fan_out(outcome)

    def _trim_locked(self) -> None:
        if self._limit <= 0:
            return
        total = len(self._decisions) + len(self._outcomes)
        if total <= self._limit:
            return
        drop = max(1, self._limit // 10)
        # 先砍 decisions 的最早一部分, 再砍 outcomes
        if len(self._decisions) >= drop:
            del self._decisions[:drop]
            return
        remain = drop - len(self._decisions)
        self._decisions.clear()
        if len(self._outcomes) >= remain:
            del self._outcomes[:remain]
        else:
            self._outcomes.clear()

    def _fan_out(self, record: ABDecision | ABOutcome) -> None:
        if self._writer is not None:
            try:
                self._writer.write_jsonl(record.to_dict())
            except Exception:
                logger.exception("ab journal AuditWriter 落盘异常")
        if self._sink is not None:
            try:
                self._sink(record)
            except Exception:
                logger.exception("ab journal sink 异常 (不影响主流程)")

    # ──────────────────────────────────────────────────────────────
    # 读取
    # ──────────────────────────────────────────────────────────────

    def decisions(self) -> list[ABDecision]:
        with self._lock:
            return list(self._decisions)

    def outcomes(self) -> list[ABOutcome]:
        with self._lock:
            return list(self._outcomes)

    def __len__(self) -> int:
        with self._lock:
            return len(self._decisions) + len(self._outcomes)

    def clear(self) -> None:
        with self._lock:
            self._decisions.clear()
            self._outcomes.clear()


# ──────────────────────────────────────────────────────────────────────────────
# AuditWriter 单例（H-04: 机制收敛到 common.journal_support）
# ──────────────────────────────────────────────────────────────────────────────


def _resolve_log_dir() -> str:
    """落盘目录解析（保留无参签名供 cli / ai_tools / 测试调用）—— 委托 journal_support."""
    return resolve_log_dir("MT_ABLIVE_LOG_DIR")


# 默认日志文件名单一权威 (R8 B 线「journal env 胶水」清偿, 2026-09-22):
# 原本在 journal writer 落盘与 cli 默认读路径两处双写字面量, 归一为本常量。
AB_LOG_NAME_DEFAULT = "ab_decisions.jsonl"


def _get_ab_writer() -> Any:
    """``logs/ab_decisions.jsonl`` 的 AuditWriter 单例 (与 shadow / ai_decision 同源)."""
    return get_jsonl_writer(
        cache_key="ab_live",
        log_dir=resolve_log_dir("MT_ABLIVE_LOG_DIR"),
        log_name=env_str("MT_ABLIVE_LOG_NAME", AB_LOG_NAME_DEFAULT),
        max_bytes=env_int("MT_ABLIVE_LOG_MAX_BYTES", 50 * 1024 * 1024),
        backup_count=env_int("MT_ABLIVE_LOG_BACKUP", 30),
        retention_days=env_int("MT_ABLIVE_LOG_RETENTION_DAYS", 365),
        check_every=env_int("MT_ABLIVE_LOG_CHECK_EVERY", 200),
    )


def reset_ab_writer() -> None:
    """测试辅助 — 清掉 writer 单例."""
    reset_jsonl_writer("ab_live")


# ──────────────────────────────────────────────────────────────────────────────
# Reader (供 ABReportBuilder 离线扫描)
# ──────────────────────────────────────────────────────────────────────────────


def iter_journal_lines(
    path: str | Path,
    *,
    since_ts: float | None = None,
    until_ts: float | None = None,
    kinds: Iterable[str] | None = None,
) -> Iterable[dict[str, Any]]:
    """流式读 JSONL. ``kinds`` 过滤 e.g. ``{"decision"}`` 或 ``{"outcome"}``."""
    return iter_jsonl_records(
        path,
        since_ts=since_ts,
        until_ts=until_ts,
        kinds=kinds,
        log_label="ab journal",
    )


__all__ = [
    "ABJournal",
    "ABJournalSink",
    "iter_journal_lines",
    "reset_ab_writer",
]
