"""运行时能力快照，供 API 在执行前做确定性校验。"""

from __future__ import annotations
from dataclasses import dataclass, asdict
from datetime import datetime, UTC
from typing import Iterable


@dataclass(frozen=True)
class Capability:
    name: str
    enabled: bool
    reason: str = ""


def capability_snapshot(capabilities: Iterable[Capability]) -> dict:
    items = sorted((asdict(c) for c in capabilities), key=lambda x: x["name"])
    return {
        "schema_version": "capability.v1",
        "generated_at": datetime.now(UTC).isoformat(),
        "capabilities": items,
    }


def require_capability(snapshot: dict, name: str) -> None:
    for item in snapshot.get("capabilities", []):
        if item.get("name") == name:
            if item.get("enabled"):
                return
            raise RuntimeError(f"CAPABILITY_UNAVAILABLE:{name}:{item.get('reason', '')}")
    raise RuntimeError(f"CAPABILITY_UNKNOWN:{name}")
