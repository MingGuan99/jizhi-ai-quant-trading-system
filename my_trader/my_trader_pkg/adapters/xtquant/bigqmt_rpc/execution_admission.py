"""BigQMT 通道层准入；只消费 ChannelAdmissionContext。"""

from __future__ import annotations

from typing import Iterable

from .dto import ChannelAdmissionContext, ChannelAdmissionDecision
from .health import HealthState


class ExecutionAdmission:
    """不实现业务风控，不调用 RiskEngine/RiskPipeline/LiveTradingAdmission。"""

    _CAPABILITIES = {
        "submit": "order_stock",
        "order_stock": "order_stock",
        "cancel": "cancel_order_stock",
        "cancel_order_stock": "cancel_order_stock",
        "cancel_order_stock_sysid": "cancel_order_stock_sysid",
        "query": None,
    }
    _CAPABILITY_ALIASES = {
        "order_stock": frozenset({"order_stock", "execution.submit"}),
        "cancel_order_stock": frozenset({"cancel_order_stock", "execution.cancel"}),
        "cancel_order_stock_sysid": frozenset({"cancel_order_stock_sysid", "execution.cancel"}),
    }

    def __init__(self, *, required_capabilities: Iterable[str] = ()) -> None:
        self.required_capabilities = frozenset(required_capabilities)

    def admit(
        self, context: ChannelAdmissionContext, *, operation: str | None = None
    ) -> ChannelAdmissionDecision:
        op = operation or context.operation
        execution_health = str(context.execution_health).upper()
        if execution_health == HealthState.BLOCKED.value:
            return self._deny("execution_health_blocked", "channel_unavailable")
        if execution_health != HealthState.HEALTHY.value:
            return self._deny("execution_health_not_healthy", "channel_unavailable")
        if not context.lease_valid:
            return self._deny("lease_invalid", "channel_unavailable")
        required = set(self.required_capabilities)
        capability = self._CAPABILITIES.get(op)
        if capability:
            required.add(capability)
        missing = required.difference(context.capabilities)
        if (
            capability
            and capability in missing
            and self._CAPABILITY_ALIASES[capability].intersection(context.capabilities)
        ):
            missing.remove(capability)
        if missing:
            return self._deny("capability_missing", "unsupported")
        if (
            context.requires_fresh_data
            and str(context.data_health).upper() != HealthState.HEALTHY.value
        ):
            return self._deny("data_health_not_healthy", "channel_unavailable")
        return ChannelAdmissionDecision(True, "channel", "execution_admission_allowed", "ok")

    def check(
        self, context: ChannelAdmissionContext, *, operation: str | None = None
    ) -> ChannelAdmissionDecision:
        return self.admit(context, operation=operation)

    @staticmethod
    def _deny(rule_id: str, cause: str) -> ChannelAdmissionDecision:
        return ChannelAdmissionDecision(False, "channel", rule_id, cause)


__all__ = ["ExecutionAdmission"]
