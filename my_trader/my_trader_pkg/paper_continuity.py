"""Paper/NT Sandbox 跨日连续性恢复协议。

Sandbox 不提供可安全注入的持仓状态，因此协议把账本事实固化为版本化、幂等的
恢复计划；启动器在没有人工核对前不得把该计划当作真实持仓，也不得合成
``OrderFilled``。真实恢复仍须在支持持仓查询的账户适配器上执行。
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

SCHEMA_VERSION = "paper-continuity-recovery.v1"


def build_recovery_plan(
    *, date: str, lane: str, account_id: str, positions: list[dict[str, Any]]
) -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "date": date,
        "lane": lane,
        "account_id": account_id,
        "engine_state": "sandbox_not_hydratable",
        "requires_manual_reconcile": bool(positions),
        "positions": positions,
        "actions": [
            "query_broker_or_authoritative_paper_ledger",
            "compare_quantity_and_average_price",
            "approve_recovery_before_new_orders",
        ]
        if positions
        else [],
    }


def write_recovery_plan(path: Path, plan: dict[str, Any]) -> None:
    """原子写入恢复计划，避免杀进程时留下半个 JSON。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(
        json.dumps(plan, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8"
    )
    os.replace(tmp, path)


def load_recovery_plan(path: Path) -> dict[str, Any] | None:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, ValueError):
        return None
    return (
        value if isinstance(value, dict) and value.get("schema_version") == SCHEMA_VERSION else None
    )


__all__ = ["SCHEMA_VERSION", "build_recovery_plan", "load_recovery_plan", "write_recovery_plan"]
