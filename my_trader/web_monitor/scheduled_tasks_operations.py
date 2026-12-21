"""计划任务页的操作记录：本页写操作的审计行与人工结清留痕（只读、有界）。

审计行由 ``web_monitor.audit_log.write_audit_log`` 写入 ``commands.log``，格式
``{ts} | {event} | {args_json} | OK/FAIL[ | error][ | trace_id=..][ | sig=..]``。这里只读
当前文件末尾 512 KB，按事件名前缀 :data:`AUDIT_PREFIX` 过滤；``args_json`` 用 JSON 解码器
按边界截取，原因文本里出现的 `` | `` 不会错位。轮转出去的旧文件不读。
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

from my_trader_pkg.common.unknown import Unknown

logger = logging.getLogger(__name__)

AUDIT_PREFIX = "scheduled_tasks."
SETTLEMENT_LOG = "data/project_schedule_settlements.jsonl"
RECENT_LIMIT = 50
_TAIL_BYTES = 512 * 1024
_DECODER = json.JSONDecoder()


def _tail_lines(path: Path) -> list[str] | None | Unknown:
    """文件末尾行（三态）：确认不存在 → ``None``；在盘读不回 → ``Unknown``。"""
    if not path.is_file():
        return None
    try:
        with path.open("rb") as handle:
            size = handle.seek(0, 2)
            start = max(0, size - _TAIL_BYTES)
            handle.seek(start)
            raw = handle.read(_TAIL_BYTES)
    except OSError as exc:
        logger.warning("操作记录文件不可读: %s (%r)", path, exc)
        return Unknown("tail unreadable")
    lines = raw.decode("utf-8", errors="replace").splitlines()
    return lines[1:] if start > 0 and lines else lines


def _audit_path() -> Path:
    from my_trader_pkg.common.audit import get_commands_audit_writer

    return get_commands_audit_writer(success_format="OK/FAIL").path


def _decode_envelope(rest: str) -> tuple[dict[str, Any], int] | None:
    """按 JSON 边界解出审计行信封；不是合法 JSON 对象前缀返回 ``None``。"""
    try:
        envelope, end = _DECODER.raw_decode(rest)
    except ValueError as exc:
        logger.debug("审计行不是合法 JSON 前缀: %r", exc)
    else:
        if isinstance(envelope, dict):
            return envelope, end
    return None


def parse_audit_line(line: str) -> dict[str, Any] | None:
    """解析一条本页审计行；不是本页事件或结构不符返回 ``None``。"""
    ts, sep, rest = line.partition(" | ")
    event, sep2, rest = rest.partition(" | ")
    if not sep or not sep2 or not event.startswith(AUDIT_PREFIX):
        return None
    decoded = _decode_envelope(rest)
    if decoded is None:
        return None
    envelope, end = decoded
    tail = rest[end:].split(" | ")
    if len(tail) < 2 or tail[0] != "":
        return None
    status = tail[1]
    if status not in {"OK", "FAIL"}:
        return None
    args: Any = envelope.get("args")
    if isinstance(args, str):
        try:
            args = json.loads(args)
        except ValueError:
            args = {}
    error = next((part for part in tail[2:] if not part.startswith(("trace_id=", "sig="))), None)
    return {
        "ts": ts,
        "action": event,
        "success": status == "OK",
        "args": args if isinstance(args, dict) else {},
        "error": error,
    }


def recent_audit() -> tuple[bool, list[dict[str, Any]]]:
    try:
        lines = _tail_lines(_audit_path())
    except (OSError, RuntimeError, ValueError):
        logger.debug("审计日志落点解析失败", exc_info=True)
        lines = None
    if not isinstance(lines, list):
        return False, []
    entries = [entry for line in lines if (entry := parse_audit_line(line)) is not None]
    return True, entries[-RECENT_LIMIT:][::-1]


def recent_settlements(state: Path | None) -> tuple[bool, list[dict[str, Any]]]:
    """人工结清留痕；文件不存在算可读的空记录（从未结清过）。"""
    if state is None:
        return False, []
    path = state / SETTLEMENT_LOG
    if not path.exists():
        return True, []
    lines = _tail_lines(path)
    if not isinstance(lines, list):
        return False, []
    entries: list[dict[str, Any]] = []
    for line in lines:
        try:
            value = json.loads(line)
        except ValueError as exc:
            logger.debug("人工结清留痕行不是合法 JSON，跳过: %r (%r)", line, exc)
            continue
        if isinstance(value, dict):
            entries.append(value)
    return True, entries[-RECENT_LIMIT:][::-1]


def operations(state: Path | None) -> dict[str, Any]:
    audit_ok, audit = recent_audit()
    settle_ok, settlements = recent_settlements(state)
    return {
        "audit_readable": audit_ok,
        "audit": audit,
        "settlements_readable": settle_ok,
        "settlements": settlements,
    }
