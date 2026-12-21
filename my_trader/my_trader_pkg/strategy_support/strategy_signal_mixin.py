"""B6 策略信号 Mixin：为策略类提供 _emit_signal 能力.

用法：
    class MyStrategy(StrategySignalMixin):
        ...
        self._emit_signal("600000.SSE", "BUY", score=0.9, reason="金叉")

设计：
- _signal_audit_enabled=False 时零开销（不构造 SignalEvent，不调用 emitter）
- strategy_id 自动 fallback 到类名
- trace_id 从 _current_trace_id 属性传播
- 额外 kwargs 透传到 SignalEvent.extra
"""

from __future__ import annotations
from typing import Any


class StrategySignalMixin:
    """策略信号发射 Mixin."""

    _signal_audit_enabled: bool = True

    def _emit_signal(
        self: Any,
        instrument_id: str,
        direction: str,
        *,
        score: float = 0.0,
        reason: str = "",
        **kwargs: Any,
    ) -> str:
        """发射一条策略信号事件.

        Parameters
        ----------
        instrument_id : str
            合约/标的 ID.
        direction : str
            方向（BUY / SELL / CLOSE 等）.
        score : float
            信号强度分数.
        reason : str
            信号原因描述.
        **kwargs
            额外字段，透传到 SignalEvent.extra.

        Returns
        -------
        str
            12 位 signal_id；_signal_audit_enabled=False 时返回 "".
        """
        if not self._signal_audit_enabled:
            return ""

        from my_trader_pkg.common.signal_event import SignalEvent, emit_signal_event

        sig = SignalEvent(
            strategy_id=getattr(self, "strategy_id", self.__class__.__name__),
            instrument_id=instrument_id,
            direction=direction,
            score=score,
            reason=reason,
            trace_id=getattr(self, "_current_trace_id", ""),
            extra=kwargs,
        )
        emit_signal_event(sig)
        return sig.signal_id


__all__ = ["StrategySignalMixin"]
