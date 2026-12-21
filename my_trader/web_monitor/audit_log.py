"""审计日志模块 —— 收敛到 common.audit.AuditWriter

项目规则 7.2 要求：所有人工干预（Web 下发的命令）必须写入 logs/commands.log，
格式：{iso_ts} | {cmd} | {args_json_sanitized} | {success:bool} | {error?}

审计日志保留期 >= 180 天；代码中不得提供关闭审计的开关。

D-05 架构收敛（2026-05-07）：消除与 common/audit.py 的完整重复实现,
本模块退化为薄包装层，内部统一委托 ``common.audit.AuditWriter``.

D-02 收敛（2026-05-08）：``_sanitize_args`` 脱敏实现统一委托到
``common.audit.sanitize_dict``，消除两套 sensitive_keys 集合并存的重复.
"""

from __future__ import annotations

import json
import logging
from typing import Any

from my_trader_pkg.common.audit import (
    AuditWriter,
    get_commands_audit_writer,
    sanitize_dict,
)

_logger = logging.getLogger(__name__)

_LOG_DIR_ENV = "MT_WEB_LOG_DIR"


def _get_writer() -> AuditWriter:
    """G-02 收敛 (2026-05-08 v5): 走 ``common.audit.get_commands_audit_writer``
    集中工厂, 与 ``client_lifecycle`` 共享同一 commands.log 配置, 避免
    各自实例化时 max_bytes/backup_count/retention_days 漂移.

    web_monitor 历史用 ``success_format="OK/FAIL"`` 默认值,
    与 client_lifecycle 的 ``"True/False"`` 不同 — 保留差异（同进程内
    web_monitor 与 trading engine 不会同时写, 故格式独立无冲突）.
    """
    return get_commands_audit_writer(success_format="OK/FAIL")


def _sanitize_args(args: dict | None) -> str:
    """脱敏参数中的敏感字段（委托到 common.audit.sanitize_dict）.

    D-02 收敛（2026-05-08）：本函数原维护一份独立的 sensitive_keys
    集合（~37 行），现已全部委托到 ``common.audit.sanitize_dict``
    作为唯一权威源.
    """
    if not args:
        return "{}"
    sanitized = sanitize_dict(args)
    return json.dumps(sanitized, ensure_ascii=False, default=str)


def write_audit_log(
    cmd: str,
    args: dict | None = None,
    success: bool = True,
    error: str | None = None,
    source_ip: str = "",
    trace_id: str | None = None,
    *,
    raise_on_error: bool = False,
) -> None:
    """写一条 Web 命令审计记录（薄包装 common.audit.AuditWriter）。

    raise_on_error=True（AUDIT-8836 C1）：审计写失败时向上抛异常，供需要
    fail-closed 的调用点（如诊断包导出：审计落不了盘就拒绝数据外发）使用；
    默认 False 保持既有 fail-open 语义，所有既有调用方行为不变。
    """
    writer = _get_writer()
    args_str = _sanitize_args(args) if args else "{}"

    enriched: dict[str, Any] = {"cmd": cmd, "args": args_str}
    if source_ip:
        enriched["ip"] = source_ip

    writer.write(
        event_type=cmd,
        success=success,
        args=enriched,
        error=error or "",
        trace_id=trace_id or "",
        raise_on_error=raise_on_error,
    )


def verify_audit_log_line(line: str) -> bool:
    """验证审计日志行 HMAC 签名 — 委托到 common.audit.verify_audit_line.

    G-01 收敛 (2026-05-08): 原 15 行独立 HMAC 验证实现已收敛到
    ``common.audit.verify_audit_line`` 作为唯一权威源.
    """
    from my_trader_pkg.common.audit import verify_audit_line

    return verify_audit_line(line)
