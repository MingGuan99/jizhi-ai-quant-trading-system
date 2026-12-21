"""NT BacktestEngine 高级仓位 sizing 装配。

该模块是回测请求 ``sizing_method``/``sizing_params`` 的唯一解析源。它不改实盘
风控，只在策略已经构造订单、即将进入 NT ``OrderFactory`` 时按初始资金和首个数据
价格计算买入数量；卖出数量始终保留策略原值，避免破坏平仓语义。
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

SUPPORTED_SIZING_METHODS = frozenset(
    {"equal_weight", "kelly", "fixed_fractional", "risk_parity", "volatility_target"}
)


class SizingConfigError(ValueError):
    """仓位参数不满足明确契约。"""


@dataclass(frozen=True)
class SizingPlan:
    method: str
    params: dict[str, float]
    initial_capital: float
    reference_price: float
    lot_size: int = 100

    def fraction(self) -> float:
        p = self.params
        if self.method == "equal_weight":
            value = p.get("weight", 1.0)
        elif self.method == "kelly":
            win_rate = p.get("win_rate", 0.5)
            payoff = p.get("win_loss_ratio", 1.0)
            edge = win_rate - (1.0 - win_rate) / payoff
            value = p.get("kelly_fraction", 0.5) * max(0.0, edge)
        elif self.method == "fixed_fractional":
            value = p.get("fixed_fraction", 0.1)
        elif self.method == "risk_parity":
            value = p.get("risk_budget", 0.1) / p.get("volatility", 0.2)
        else:
            value = p.get("target_volatility", 0.15) / p.get("volatility", 0.2)
        return max(0.0, min(float(value), 1.0))

    def quantity(self, requested: Any) -> int:
        explicit = self.params.get("target_quantity")
        if explicit is not None:
            raw: float = float(int(explicit))
        else:
            raw = self.initial_capital * self.fraction() / self.reference_price
        lot = max(1, int(self.lot_size))
        qty = int(math.floor(raw / lot + 1e-9)) * lot
        if qty <= 0:
            raise SizingConfigError(
                f"sizing 计算出的买入数量为 0 (method={self.method}, price={self.reference_price})"
            )
        return qty


def _number(params: dict[str, Any], key: str, default: float) -> float:
    raw = params.get(key, default)
    if isinstance(raw, bool):
        raise SizingConfigError(f"sizing_params.{key} 必须是有限数字")
    try:
        value = float(raw)
    except (TypeError, ValueError, OverflowError) as exc:
        raise SizingConfigError(f"sizing_params.{key} 必须是有限数字") from exc
    if not math.isfinite(value):
        raise SizingConfigError(f"sizing_params.{key} 必须是有限数字")
    return value


def build_sizing_plan(
    method: Any,
    params: Any,
    *,
    initial_capital: float,
    reference_price: float,
    lot_size: int = 100,
) -> SizingPlan | None:
    """校验并生成一份可安装到 NT Strategy 的 sizing 计划。"""
    if method in (None, ""):
        return None
    name = str(method).strip().lower()
    if name not in SUPPORTED_SIZING_METHODS:
        raise SizingConfigError(f"不支持的 sizing_method: {method!r}")
    if not math.isfinite(float(initial_capital)) or float(initial_capital) <= 0:
        raise SizingConfigError("initial_capital 必须为正有限数字")
    if not math.isfinite(float(reference_price)) or float(reference_price) <= 0:
        raise SizingConfigError("sizing 需要正的 reference_price")
    raw = params if isinstance(params, dict) else {}
    out = {str(k): _number(raw, str(k), 0.0) for k in raw}
    ranges = {
        "weight": (0.0, 1.0),
        "kelly_fraction": (0.0, 1.0),
        "win_rate": (0.0, 1.0),
        "win_loss_ratio": (1e-9, 1e6),
        "fixed_fraction": (0.0, 1.0),
        "risk_budget": (0.0, 1.0),
        "target_volatility": (1e-9, 10.0),
        "volatility": (1e-9, 10.0),
        "target_quantity": (1.0, 1e12),
    }
    for key, (low, high) in ranges.items():
        if key in out and not low <= out[key] <= high:
            raise SizingConfigError(f"sizing_params.{key} 超出范围 [{low}, {high}]")
    return SizingPlan(
        method=name,
        params=out,
        initial_capital=float(initial_capital),
        reference_price=float(reference_price),
        lot_size=max(1, int(lot_size or 100)),
    )


class _SizingOrderFactoryProxy:
    """只包装订单工厂的构造方法，保持 NT Strategy/OrderFactory API 其余属性不变。"""

    _ORDER_BUILDERS = frozenset(
        {
            "market",
            "limit",
            "stop_market",
            "stop_limit",
            "trailing_stop_market",
            "trailing_stop_limit",
        }
    )

    def __init__(self, factory: Any, plan: SizingPlan) -> None:
        self._factory = factory
        self._plan = plan

    def __getattr__(self, name: str) -> Any:
        target = getattr(self._factory, name)
        if name not in self._ORDER_BUILDERS or not callable(target):
            return target

        def build(*args: Any, **kwargs: Any) -> Any:
            side = kwargs.get("order_side") or kwargs.get("side")
            side_text = str(getattr(side, "name", side)).upper()
            if "BUY" in side_text and "quantity" in kwargs:
                kwargs["quantity"] = self._plan.quantity(kwargs["quantity"])
            return target(*args, **kwargs)

        return build


def install_sizing(strategy: Any, plan: SizingPlan) -> None:
    """在 NT ``engine.add_strategies`` 后安装，确保工厂已由 NT 注入。"""
    if vars(strategy).get("_backtest_sizing_plan") is not None:
        return
    factory = getattr(strategy, "order_factory", None)
    if factory is None:
        raise SizingConfigError("NT Strategy 尚未注入 order_factory，无法接线 sizing")
    strategy.order_factory = _SizingOrderFactoryProxy(factory, plan)
    strategy._backtest_sizing_plan = plan


def plan_from_job(job: dict[str, Any]) -> SizingPlan | None:
    """从回测 job 生成计划；reference_price 是高级参数契约的一部分。"""
    method = job.get("sizing_method")
    if method in (None, ""):
        return None
    params_raw = job.get("sizing_params")
    params: dict[str, Any] = params_raw if isinstance(params_raw, dict) else {}
    reference = params.get("reference_price")
    if reference is None and params.get("target_quantity") is not None:
        reference = 1.0
    if reference is None:
        raise SizingConfigError("sizing_params.reference_price 必须提供（用于可复现 NT 数量装配）")
    return build_sizing_plan(
        method,
        params,
        initial_capital=float(job.get("initial_capital") or 0),
        reference_price=float(reference),
        lot_size=int(params.get("lot_size", 100) or 100),
    )


__all__ = [
    "SUPPORTED_SIZING_METHODS",
    "SizingConfigError",
    "SizingPlan",
    "build_sizing_plan",
    "install_sizing",
    "plan_from_job",
]
