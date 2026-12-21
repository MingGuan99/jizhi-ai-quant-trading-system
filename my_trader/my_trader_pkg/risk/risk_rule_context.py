"""风控规则引擎的数据模型与规则上下文（自 risk_rule_engine.py 机械抽取，2026-09-29）。

抽取动机：python_large_files 二级线（>800 行）——主模块回到阈值以下。
类体/函数体零改动；risk_rule_engine.py 末段重导出保兼容（既有 import 不变）。
Layer 2.8 权威与维护仍随 risk_rule_engine（见其 docstring）。
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger("hx.risk_rule_engine")

_BUSINESS_RULES_AVAILABLE = False
try:
    from business_rules.variables import (
        BaseVariables,
        numeric_rule_variable,
        select_rule_variable,
        string_rule_variable,
    )

    _BUSINESS_RULES_AVAILABLE = True
except ImportError:
    BaseVariables = object
    numeric_rule_variable = None
    string_rule_variable = None
    select_rule_variable = None


@dataclass
class RuleEvaluationResult:
    """规则评估结果."""

    rejected: bool = False
    triggered_rules: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    actions_taken: list[str] = field(default_factory=list)
    # R6-04：规则可请求的自动处置（决策层只记录，执行由 apply_remediation 落地）
    halt_requested: bool = False
    emergency_stop_requested: bool = False


@dataclass
class RuleDefinition:
    """规则定义."""

    name: str
    priority: int = 0
    enabled: bool = True
    conditions: list[dict[str, Any]] = field(default_factory=list)
    actions: list[dict[str, Any]] = field(default_factory=list)
    description: str = ""


def _coerce_priority(value: Any, rule_name: str) -> int:
    """校验 priority 为 int（排除 bool）——J3-B1 RRE-03（2026-09-28）。

    字符串 priority（如 ``"high"``）会在 ``evaluate`` 的 ``sorted(key=priority)``
    抛 TypeError 且不在任何规则级 except 内 ⇒ 穿透到 ``validate_risk_rules``
    外层 deny+break：修文件前**每单全拒**（含后段所有 guard 被 break 跳过）。
    加载/添加入口即拒，坏值不进内存。
    """
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(
            f"规则 {rule_name!r} priority 必须是 int，实得 {value!r}（{type(value).__name__}）"
        )
    return value


class RiskRuleContext(BaseVariables):
    """风控规则上下文，作为规则条件判断的数据源.

    business-rules 集成：继承 ``BaseVariables``，通过
    ``@numeric_rule_variable`` / ``@string_rule_variable`` 装饰器暴露
    字段给 business-rules 引擎的条件表达式.
    """

    _ALLOWED_EXTRA: frozenset[str] = frozenset(
        {
            "price",
            "quantity",
            "order_type",
            "market_cap",
            "volatility",
            "sector",
            "exchange",
            "order_id",
            "order_price",
            "order_quantity",
            "session_phase",
            "same_strategy_pending",
            "cross_strategy_pending",
            "ts_submit_ns",
        }
    )

    def __init__(
        self,
        *,
        instrument_id: str = "",
        side: str = "",
        order_value: float = 0.0,
        position_value: float | None = 0.0,
        total_value: float | None = 0.0,
        position_ratio: float | None = 0.0,
        daily_pnl: float | None = 0.0,
        daily_pnl_ratio: float | None = 0.0,
        industry: str | None = "",
        industry_ratio: float | None = 0.0,
        price_change_pct: float | None = 0.0,
        is_trading_hours: bool = True,
        **kwargs: Any,
    ) -> None:
        self.instrument_id = instrument_id
        self.side = side
        self.order_value = order_value
        self.position_value = position_value
        self.total_value = total_value
        self.position_ratio = position_ratio
        self.daily_pnl = daily_pnl
        self.daily_pnl_ratio = daily_pnl_ratio
        self.industry = industry
        self.industry_ratio = industry_ratio
        self.price_change_pct = price_change_pct
        self.is_trading_hours = is_trading_hours
        self._rejected = False
        self._reject_reason = ""
        self._warnings: list[str] = []
        self._actions_taken: list[str] = []
        # R6-04：自动处置请求标志（由 halt_trading/trigger_emergency_stop 动作置位）
        self._halt_requested = False
        self._emergency_stop_requested = False

        for k, v in kwargs.items():
            if k in self._ALLOWED_EXTRA:
                setattr(self, k, v)
            else:
                raise ValueError(
                    f"RiskRuleContext 拒绝注入未授权属性: {k} (值类型: {type(v).__name__})"
                )

    # ── 安全取值辅助方法 ────────────────────────────────
    # 取值异常时调 self.reject() 置 _rejected 标志,返回 0.0。返回值不影响最终裁决:
    # 引擎 run_all 后在 `if not triggered and context.rejected: result.rejected=True`
    # (本文件下方)对 reject 标志做 fail-closed 兜底,reject 不会被返回值架空,
    # 故无需返回 inf(inf 反而打破既有契约 test_safe_float_nonexistent_returns_zero)。
    def _safe_float(self, attr_name: str) -> float:
        # 失败路径统一「置 reject 标志（fail-closed）+ 中性值」；except 内不直接
        # return（fail_open_returns 靶面），单出口收尾。
        outcome = 0.0
        try:
            val = getattr(self, attr_name)
            if val is None:
                logger.error("RiskRuleContext 属性 %s 为 None", attr_name)
                self.reject(f"风控上下文属性 {attr_name} 为 None，规则不可评估")
                return 0.0
            result = float(val)
            # D-001 修复: 非有限值 (NaN/Inf) 会绕过阈值比较 → 风控静默失效 (fail-open)。
            # 例如 NaN daily_pnl 使 `daily_pnl < -threshold` 恒为 False，日亏软规则不
            # 触发且不拒单。非有限值视为不可评估，走 reject 路径 (fail-closed)。
            if not math.isfinite(result):
                logger.error("RiskRuleContext 属性 %s 为非有限值: %s", attr_name, result)
                self.reject(f"风控上下文属性 {attr_name} 为非有限值 ({result})，规则不可评估")
                return 0.0
            return result
        except AttributeError:
            logger.error("RiskRuleContext 缺少属性: %s", attr_name)
            self.reject(f"风控上下文缺少必需属性 {attr_name}，规则不可评估")
        except (TypeError, ValueError) as e:
            logger.error("RiskRuleContext 属性 %s 类型转换异常: %s", attr_name, e)
            self.reject(f"风控上下文属性 {attr_name} 类型无效")
        except Exception as e:
            logger.error("RiskRuleContext 属性 %s 取值异常: %s", attr_name, e, exc_info=True)
            self.reject(f"风控上下文属性 {attr_name} 评估异常")
        return outcome

    def _safe_str(self, attr_name: str) -> str:
        outcome = ""
        try:
            val = getattr(self, attr_name)
            if val is None:
                logger.error("RiskRuleContext 属性 %s 为 None", attr_name)
                self.reject(f"风控上下文属性 {attr_name} 为 None，规则不可评估")
                return ""
            return str(val)
        except AttributeError:
            logger.error("RiskRuleContext 缺少属性: %s", attr_name)
            self.reject(f"风控上下文缺少必需属性 {attr_name}，规则不可评估")
        except Exception as e:
            logger.error("RiskRuleContext 属性 %s 取值异常: %s", attr_name, e, exc_info=True)
            self.reject(f"风控上下文属性 {attr_name} 评估异常")
        return outcome

    # ── business-rules 变量声明 ──────────────────────────
    if _BUSINESS_RULES_AVAILABLE:

        @numeric_rule_variable
        def position_ratio_var(self) -> float:
            return self._safe_float("position_ratio")

        @numeric_rule_variable
        def daily_pnl_var(self) -> float:
            return self._safe_float("daily_pnl")

        @numeric_rule_variable
        def daily_pnl_ratio_var(self) -> float:
            return self._safe_float("daily_pnl_ratio")

        @numeric_rule_variable
        def order_value_var(self) -> float:
            return self._safe_float("order_value")

        @numeric_rule_variable
        def position_value_var(self) -> float:
            return self._safe_float("position_value")

        @numeric_rule_variable
        def total_value_var(self) -> float:
            return self._safe_float("total_value")

        @numeric_rule_variable
        def industry_ratio_var(self) -> float:
            return self._safe_float("industry_ratio")

        @numeric_rule_variable
        def price_change_pct_var(self) -> float:
            return self._safe_float("price_change_pct")

        @string_rule_variable
        def instrument_id_var(self) -> str:
            return self._safe_str("instrument_id")

        @string_rule_variable
        def side_var(self) -> str:
            return self._safe_str("side")

        @string_rule_variable
        def industry_var(self) -> str:
            return self._safe_str("industry")

        @select_rule_variable(options=lambda: ["BUY", "SELL"])
        def side_enum(self) -> str:
            return self._safe_str("side")

    @property
    def rejected(self) -> bool:
        return self._rejected

    def reject(self, reason: str = "") -> None:
        self._rejected = True
        self._reject_reason = reason
        self._actions_taken.append(f"REJECT: {reason}")

    def warn(self, message: str) -> None:
        self._warnings.append(message)
        self._actions_taken.append(f"WARN: {message}")

    def log_action(self, action: str) -> None:
        self._actions_taken.append(action)

    # ── R6-04：自动处置请求（决策层只置标志+留痕，不直接执行）──
    @property
    def halt_requested(self) -> bool:
        return self._halt_requested

    @property
    def emergency_stop_requested(self) -> bool:
        return self._emergency_stop_requested

    @property
    def actions_taken(self) -> list[str]:
        """已记录动作留痕的只读副本（公共口，消费方断言用）。"""
        return list(self._actions_taken)

    def request_halt(self, reason: str = "") -> None:
        """规则请求「停止交易」处置（置标志 + 留痕；执行由 apply_remediation 落地）。"""
        self._halt_requested = True
        self._actions_taken.append(f"HALT: {reason}")

    def request_emergency_stop(self, reason: str = "") -> None:
        """规则请求「紧急停机」处置（置标志 + 留痕；执行由 apply_remediation 落地）。"""
        self._emergency_stop_requested = True
        self._actions_taken.append(f"EMERGENCY_STOP: {reason}")
