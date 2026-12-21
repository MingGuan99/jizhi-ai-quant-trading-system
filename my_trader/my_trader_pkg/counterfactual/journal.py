"""CFJournal — 反事实运行的 append-only 日志 (Phase 4 S4.3, 2026-05-15).

记录路径
========
- 默认: ``logs/cf_scenarios.jsonl``（轮转 + 独立 sidecar 哈希链，**行内无签名**；
  完整口径唯一权威见 ``common/journal_support.get_jsonl_writer``，2026-09-30 勘误）
- env 覆盖: ``MT_CF_LOG_DIR`` / ``MT_CF_LOG_NAME``
"""

from __future__ import annotations

import json
import logging
import math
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

from .types import CFRunResult

logger = logging.getLogger("hx.counterfactual.journal")


CFJournalSink = Callable[[CFRunResult], None]

# 默认日志文件名单一权威 (R8 B 线「journal env 胶水」清偿, 2026-09-22):
# 原本在 journal writer 落盘与 cli 默认读路径两处双写字面量, 归一为本常量。
CF_LOG_NAME_DEFAULT = "cf_scenarios.jsonl"


class CFJournal:
    """In-memory + 可选磁盘 sink. 写盘失败转 logger 不抛 (R1).

    Parameters
    ----------
    persistent : bool
        ``True`` (默认) 启 AuditWriter 落盘.
    sink : CFJournalSink, optional
        额外下游 sink.
    in_memory_limit : int
        队列上限, 默认 5_000.
    """

    def __init__(
        self,
        *,
        persistent: bool = True,
        sink: CFJournalSink | None = None,
        in_memory_limit: int = 5_000,
    ) -> None:
        self._lock = threading.Lock()
        self._runs: list[CFRunResult] = []
        self._sink = sink
        self._limit = max(0, int(in_memory_limit))
        self._writer = _get_cf_writer() if persistent else None

    def append(self, result: CFRunResult) -> None:
        """记一次 run; 永不抛."""
        with self._lock:
            self._runs.append(result)
            if self._limit and len(self._runs) > self._limit:
                drop = max(1, self._limit // 10)
                del self._runs[:drop]
        if self._writer is not None:
            try:
                self._writer.write_jsonl(result.to_dict())
            except Exception:
                logger.exception("cf journal write 失败 run_id=%s", result.run_id)
        if self._sink is not None:
            try:
                self._sink(result)
            except Exception:
                logger.exception("cf journal sink 异常 run_id=%s (不影响主流程)", result.run_id)

    def runs(self) -> list[CFRunResult]:
        with self._lock:
            return list(self._runs)

    def runs_for_scenario(self, scenario_id: str) -> list[CFRunResult]:
        with self._lock:
            return [r for r in self._runs if r.scenario_id == scenario_id]

    def __len__(self) -> int:
        with self._lock:
            return len(self._runs)

    def clear(self) -> None:
        with self._lock:
            self._runs.clear()


# ──────────────────────────────────────────────────────────────────────────────
# AuditWriter singleton (H-04: 机制收敛到 common.journal_support)
# ──────────────────────────────────────────────────────────────────────────────


def _resolve_log_dir() -> str:
    """落盘目录解析（保留无参签名供 cli / 测试调用）—— 委托 journal_support."""
    return resolve_log_dir("MT_CF_LOG_DIR")


def _get_cf_writer() -> Any:
    return get_jsonl_writer(
        cache_key="counterfactual",
        log_dir=resolve_log_dir("MT_CF_LOG_DIR"),
        log_name=env_str("MT_CF_LOG_NAME", CF_LOG_NAME_DEFAULT),
        max_bytes=env_int("MT_CF_LOG_MAX_BYTES", 50 * 1024 * 1024),
        backup_count=env_int("MT_CF_LOG_BACKUP", 30),
        retention_days=env_int("MT_CF_LOG_RETENTION_DAYS", 365),
    )


def reset_cf_writer() -> None:
    reset_jsonl_writer("counterfactual")


def iter_journal_lines(
    path: str | Path,
    *,
    since_ts: float | None = None,
    until_ts: float | None = None,
) -> Iterable[dict[str, Any]]:
    return iter_jsonl_records(
        path,
        since_ts=since_ts,
        until_ts=until_ts,
        log_label="cf journal",
    )


_TAIL_CHUNK_BYTES = 1024 * 1024
"""tail 回读的单块字节数 (O-008: 活动文件默认上限 50MB, 1MB 块够覆盖末尾记录)."""


def _finite_tree(v: Any) -> bool:
    """递归校验 JSON 值树内无非有限 float (OF-001: 存量 Infinity 字面量记录
    json.loads 能读回 inf, 若进 /runs 兜底结果会让 JSONResponse 持续 500)."""
    if isinstance(v, float):
        return math.isfinite(v)
    if isinstance(v, dict):
        return all(_finite_tree(x) for x in v.values())
    if isinstance(v, list):
        return all(_finite_tree(x) for x in v)
    return True


def tail_jsonl_records(path: str | Path, n: int) -> list[dict[str, Any]]:
    """读取 JSONL 末尾最多 ``n`` 条 ``cf_run`` 记录, 按文件顺序返回.

    O-008: ``MT_CF_AUTOWRITE_ENABLED`` 关闭 (默认) 时 web 进程内存 journal 为空,
    ``GET /api/cf/runs`` 用本函数回读磁盘兜底, 保证「最近运行」与「聚合报告」
    不完全割裂. 只扫末尾若干块, 不全量解析; 坏行跳过.

    OF-002: 跨块边界行按字节 carry 拼接 (在 bytes 层找 ``\\n`` —— UTF-8 多字节
    序列每字节 >=0x80 不会与 0x0A 混淆, 故块内解码永远是字符边界), 跨块记录
    不再丢失; OF-001: 含非有限 float 的存量毒记录 (``Infinity``/``NaN`` 字面量)
    直接跳过, 防止读回后打挂 JSON 序列化.
    """
    if n <= 0:
        return []
    p = Path(path)
    try:
        size = p.stat().st_size
        with p.open("rb") as f:
            pos = size
            lines: list[str] = []
            pending = b""  # 尚缺前缀的块首残行 (更靠文件尾的块的半行后缀)
            while pos > 0 and len(lines) <= n:
                read_len = min(_TAIL_CHUNK_BYTES, pos)
                pos -= read_len
                f.seek(pos)
                raw = f.read(read_len) + pending
                if pos > 0:
                    nl = raw.find(b"\n")
                    if nl == -1:
                        # 整块无换行: 超长记录前缀, 留待与更早块拼接
                        pending = raw
                        continue
                    pending = raw[:nl]
                    body = raw[nl + 1 :]
                else:
                    pending = b""
                    body = raw
                lines = body.decode("utf-8", errors="replace").splitlines() + lines
                if pos == 0 or len(lines) > n:
                    break
    except OSError:
        return []
    out: list[dict[str, Any]] = []
    for line in reversed(lines):
        line = line.strip()
        if not line:
            continue
        try:
            rec = json.loads(line)
        except json.JSONDecodeError:
            logger.debug("cf journal 尾读记录解析失败按跳过继续: line=%r", line, exc_info=True)
            continue
        if rec.get("kind") == "cf_run" and _finite_tree(rec):
            out.append(rec)
        if len(out) >= n:
            break
    out.reverse()
    return out


__all__ = [
    "CFJournal",
    "CFJournalSink",
    "CF_LOG_NAME_DEFAULT",
    "iter_journal_lines",
    "reset_cf_writer",
    "tail_jsonl_records",
]
