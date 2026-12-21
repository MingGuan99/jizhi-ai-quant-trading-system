"""统一风控守卫检查结果类型

消除 ``check_can_trade`` / ``check_can_open`` / ``check_can_order`` 返回值碎片化：
``tuple[bool,str]`` vs ``bool`` vs ``*CheckResult(dataclass)`` → 统一为 ``GuardResult``.

使用方式::

    from my_trader_pkg.common.guard_result import GuardResult

    result = GuardResult(True, guard_name="EnginePositionGuard")
    if not result.allowed:
        logger.warning(result.reason)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class GuardResult:
    allowed: bool = True
    reason: str = ""
    guard_name: str = ""
    severity: str = "ok"
    details: dict[str, Any] = field(default_factory=dict)

    WARNINGS: list[str] = field(default_factory=list)

    def to_tuple(self) -> tuple[bool, str]:
        return (self.allowed, self.reason)

    @staticmethod
    def allow(guard_name: str = "", details: dict[str, Any] | None = None) -> GuardResult:
        return GuardResult(
            allowed=True,
            guard_name=guard_name,
            severity="ok",
            details=details if details is not None else {},
        )

    @staticmethod
    def deny(
        reason: str,
        guard_name: str = "",
        severity: str = "violation",
        details: dict[str, Any] | None = None,
    ) -> GuardResult:
        return GuardResult(
            allowed=False,
            reason=reason,
            guard_name=guard_name,
            severity=severity,
            details=details if details is not None else {},
        )

    @staticmethod
    def warn(
        reason: str, guard_name: str = "", details: dict[str, Any] | None = None
    ) -> GuardResult:
        return GuardResult(
            allowed=True,
            reason=reason,
            guard_name=guard_name,
            severity="warning",
            details=details if details is not None else {},
        )

    def add_warning(self, msg: str) -> None:
        self.WARNINGS.append(msg)
        if self.severity == "ok":
            self.severity = "warning"


@dataclass
class PipelineResult:
    """风控流水线聚合结果 — A-01 统一原 risk_pipeline 与 pre_trade_pipeline 的双版本.

    合并了原 risk_pipeline.PipelineResult (allowed/rejected/results/reasons)
    和原 pre_trade_pipeline.PipelineResult (allowed/reason/blocking_guard/checked/warnings/elapsed_ns)
    的所有字段，作为唯一权威定义 (pre_trade_pipeline 2026-07-25 移除后，
    本类继续作为 ``adapters.common.risk_pipeline`` 的聚合结果类型).
    """

    allowed: bool = True
    rejected: bool = False
    results: list[GuardResult] = field(default_factory=list)
    reasons: list[str] = field(default_factory=list)
    blocking_guard: str = ""
    warnings: list[str] = field(default_factory=list)
    elapsed_ns: int = 0

    def add(self, result: GuardResult) -> None:
        """添加一个 GuardResult 到聚合结果（risk_pipeline 风格）."""
        self.results.append(result)
        if not result.allowed:
            self.allowed = False
            self.rejected = True
            self.reasons.append(result.reason)
            if not self.blocking_guard:
                self.blocking_guard = result.guard_name
            detail_info = f" | details={result.details}" if result.details else ""
            import logging as _logging

            _logging.getLogger(__name__).warning(
                "风控拦截 [%s]: %s%s", result.guard_name, result.reason, detail_info
            )
        if result.severity == "warning":
            self.warnings.append(f"[{result.guard_name}] {result.reason}")
        for w in result.WARNINGS:
            self.warnings.append(f"[{result.guard_name}] {w}")

    def add_check(self, result: GuardResult) -> None:
        """添加一个 GuardResult 到聚合结果（pre_trade_pipeline 风格，兼容 severity 语义）."""
        self.results.append(result)
        if not result.allowed and self.allowed:
            self.allowed = False
            self.rejected = True
            self.reasons.append(result.reason)
            self.blocking_guard = result.guard_name
        if result.severity == "warning":
            self.warnings.append(f"[{result.guard_name}] {result.reason}")
        for w in result.WARNINGS:
            self.warnings.append(f"[{result.guard_name}] {w}")

    @property
    def reason(self) -> str:
        """兼容 pre_trade_pipeline 的 reason 属性 — 返回第一个拒绝原因."""
        return self.reasons[0] if self.reasons else ""

    @property
    def checked(self) -> list[GuardResult]:
        """兼容 pre_trade_pipeline 的 checked 属性."""
        return self.results


__all__ = ["GuardResult", "PipelineResult"]
