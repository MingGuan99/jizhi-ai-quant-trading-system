"""B6 信号事件数据结构 + 发射函数.

SignalEvent 是策略信号的标准数据载体；
emit_signal_event 将信号写入 dyn_audit JSONL 审计流.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Any


def _gen_signal_id() -> str:
    """生成 12 位唯一信号 ID（hex）."""
    return os.urandom(6).hex()


@dataclass
class SignalEvent:
    """策略信号事件."""

    signal_id: str = field(default_factory=_gen_signal_id)
    strategy_id: str = ""
    instrument_id: str = ""
    direction: str = ""
    score: float = 0.0
    reason: str = ""
    trace_id: str = ""
    extra: dict[str, Any] = field(default_factory=dict)


def emit_signal_event(sig: SignalEvent) -> int:
    """将 SignalEvent 写入 dyn_audit 审计流.

    Returns
    -------
    int
        分配的 seq（>0 成功），0 表示失败.
    """
    try:
        from my_trader_pkg.common.dyn_audit import (
            CAT_SIGNAL,
            SEV_INFO,
            get_dyn_audit_emitter,
        )

        emitter = get_dyn_audit_emitter()
        payload: dict[str, Any] = {
            "signal_id": sig.signal_id,
            "strategy_id": sig.strategy_id,
            "instrument_id": sig.instrument_id,
            "direction": sig.direction,
            "score": sig.score,
            "reason": sig.reason,
        }
        # extra 字段合并到 payload
        if sig.extra:
            payload.update(sig.extra)

        seq = emitter.emit(
            category=CAT_SIGNAL,
            event="SIGNAL_GENERATED",
            severity=SEV_INFO,
            payload=payload,
            trace_id=sig.trace_id,
        )
        return seq
    except Exception:
        return 0


__all__ = ["SignalEvent", "emit_signal_event"]
