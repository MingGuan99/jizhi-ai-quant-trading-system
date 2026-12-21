"""Mutators — 内置的 5 类反事实输入突变器 (Phase 4 S4.3, 2026-05-15).

每个 mutator 都实现:
- ``apply(state) -> mutated_state``  纯函数, 不改入参 (深拷贝必要 keys)
- ``to_mutation() -> CFMutation``    序列化为 :class:`CFMutation` 用于 journal

内置:
- :class:`PriceShiftMutator`     —— 在 ``state["price"]`` 上加百分点偏移
- :class:`ModelSwapMutator`      —— 把 ``state["model_id"]`` 换成另一版本
- :class:`PositionScaleMutator`  —— ``state["position"] *= factor``
- :class:`RiskThresholdMutator`  —— 调 ``state["risk_thresholds"][k] = v``
- :class:`LatencyInjectMutator`  —— 加 ``state["latency_ms"]`` 模拟撮合延迟

允许通过 :func:`apply_mutations` 连续应用多个 mutator (按顺序), 每个 mutator
仅依赖 state 内自己关心的 key, 互不耦合.
"""

from __future__ import annotations

import copy
import logging
import math
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, TypeGuard

from .types import CFMutation

logger = logging.getLogger("hx.counterfactual.mutators")


def _require_finite(name: str, value: float) -> None:
    """突变参数必须是有限数值 (O-004: 极端值经 pnl 放大出 NaN/Inf 会打挂响应)."""
    if not math.isfinite(value):
        raise ValueError(f"{name} 必须为有限数值: {value!r}")


def _require_finite_state(key: str, value: Any) -> float:
    """CF-N3 (2026-09-30): state 中被 mutator 触达的数值必须有限.

    NaN/Inf 基线值经乘法/加法原样传播, 会毒化 mutated_state 与下游 PnL 聚合;
    此处显式 raise ValueError, 由 simulator 的 mutation_error 分支承接进
    result.error (不反噬调用方). 负值不拦 (语义上允许探索, 仅登记不阻断).
    """
    v = float(value)
    if not math.isfinite(v):
        raise ValueError(f"state[{key!r}] 非有限数值 ({value!r}), 拒绝应用突变")
    return v


def _is_number(value: Any) -> TypeGuard[int | float]:
    """数值且非 bool (O-013: True 是 int 子类, 不得被当 1.0 参与缩放)."""
    return isinstance(value, (int, float)) and not isinstance(value, bool)


# ──────────────────────────────────────────────────────────────────────────────
# Base
# ──────────────────────────────────────────────────────────────────────────────


class BaseMutator:
    """Mutator 抽象基类.

    子类实现 ``mutation_type``(str class attr) 和 :meth:`apply`.
    """

    mutation_type: str = ""

    def apply(self, state: dict[str, Any]) -> dict[str, Any]:
        raise NotImplementedError

    def to_mutation(self) -> CFMutation:
        raise NotImplementedError

    @classmethod
    def from_params(cls, params: dict[str, Any]) -> BaseMutator:
        raise NotImplementedError


# ──────────────────────────────────────────────────────────────────────────────
# PriceShiftMutator
# ──────────────────────────────────────────────────────────────────────────────


@dataclass
class PriceShiftMutator(BaseMutator):
    """把 ``state["price"]`` 调整 ``delta_pct``% (e.g. -0.5 = 跌 0.5%).

    若 state 没有 ``price`` 字段则原样返回 (并不抛, 让 simulator 决定是否报错).
    """

    delta_pct: float
    price_key: str = "price"
    mutation_type: str = "price_shift"

    def __post_init__(self) -> None:
        _require_finite("delta_pct", self.delta_pct)
        if self.delta_pct <= -100.0 or self.delta_pct > 1e4:
            raise ValueError(f"delta_pct 超出合理范围 (-100, 1e4]: {self.delta_pct!r}")

    def apply(self, state: dict[str, Any]) -> dict[str, Any]:
        out = copy.deepcopy(state)
        if self.price_key in out and _is_number(out[self.price_key]):
            # CF-N3: 触达键先过有限性校验 (NaN price × 系数 = NaN 毒化下游)
            base = _require_finite_state(self.price_key, out[self.price_key])
            out[self.price_key] = base * (1.0 + self.delta_pct / 100.0)
        elif self.price_key in out:
            logger.warning(
                "PriceShiftMutator: state[%r]=%r 非数值, 跳过 (O-013 静默 no-op 提示)",
                self.price_key,
                out[self.price_key],
            )
        return out

    def to_mutation(self) -> CFMutation:
        return CFMutation(
            mutation_type=self.mutation_type,
            params={"delta_pct": self.delta_pct, "price_key": self.price_key},
        )

    @classmethod
    def from_params(cls, params: dict[str, Any]) -> PriceShiftMutator:
        return cls(
            delta_pct=float(params.get("delta_pct", 0.0)),
            price_key=str(params.get("price_key") or "price"),
        )


# ──────────────────────────────────────────────────────────────────────────────
# ModelSwapMutator
# ──────────────────────────────────────────────────────────────────────────────


@dataclass
class ModelSwapMutator(BaseMutator):
    """把 ``state["model_id"]`` 换成 ``to_model_id``. 不验证模型存在性 —
    那是 predictor 的责任."""

    to_model_id: str
    model_key: str = "model_id"
    mutation_type: str = "model_swap"

    def __post_init__(self) -> None:
        # CF-N12: 空目标模型 id 是无意义突变 (把 model_id 换成 ""), 构造期拒绝;
        # parse_mutation/from_params 路径同样经此拦截 → simulator mutation_error 承接
        if not isinstance(self.to_model_id, str) or not self.to_model_id.strip():
            raise ValueError(f"to_model_id 不能为空: {self.to_model_id!r}")
        self.to_model_id = self.to_model_id.strip()

    def apply(self, state: dict[str, Any]) -> dict[str, Any]:
        out = copy.deepcopy(state)
        out[self.model_key] = self.to_model_id
        return out

    def to_mutation(self) -> CFMutation:
        return CFMutation(
            mutation_type=self.mutation_type,
            params={"to_model_id": self.to_model_id, "model_key": self.model_key},
        )

    @classmethod
    def from_params(cls, params: dict[str, Any]) -> ModelSwapMutator:
        return cls(
            to_model_id=str(params.get("to_model_id", "")),
            model_key=str(params.get("model_key") or "model_id"),
        )


# ──────────────────────────────────────────────────────────────────────────────
# PositionScaleMutator
# ──────────────────────────────────────────────────────────────────────────────


@dataclass
class PositionScaleMutator(BaseMutator):
    """``state["position"] *= factor``. 负值翻向 / 0 平仓."""

    factor: float
    position_key: str = "position"
    mutation_type: str = "position_scale"

    def __post_init__(self) -> None:
        _require_finite("factor", self.factor)
        if abs(self.factor) > 1e6:
            raise ValueError(f"factor 超出合理范围 [-1e6, 1e6]: {self.factor!r}")

    def apply(self, state: dict[str, Any]) -> dict[str, Any]:
        out = copy.deepcopy(state)
        if self.position_key in out and _is_number(out[self.position_key]):
            # CF-N3: 触达键先过有限性校验 (Inf position × factor = Inf 毒化下游)
            base = _require_finite_state(self.position_key, out[self.position_key])
            scaled = base * float(self.factor)
            # 整数仓位 → 取整
            if isinstance(state[self.position_key], int):
                scaled = int(scaled)
            out[self.position_key] = scaled
        elif self.position_key in out:
            logger.warning(
                "PositionScaleMutator: state[%r]=%r 非数值, 跳过 (O-013 静默 no-op 提示)",
                self.position_key,
                out[self.position_key],
            )
        return out

    def to_mutation(self) -> CFMutation:
        return CFMutation(
            mutation_type=self.mutation_type,
            params={"factor": self.factor, "position_key": self.position_key},
        )

    @classmethod
    def from_params(cls, params: dict[str, Any]) -> PositionScaleMutator:
        return cls(
            factor=float(params.get("factor", 1.0)),
            position_key=str(params.get("position_key") or "position"),
        )


# ──────────────────────────────────────────────────────────────────────────────
# RiskThresholdMutator
# ──────────────────────────────────────────────────────────────────────────────


@dataclass
class RiskThresholdMutator(BaseMutator):
    """更新 ``state["risk_thresholds"][threshold_key] = value``.

    ``risk_thresholds`` 若不存在会自动建空 dict 然后写.
    """

    threshold_key: str
    value: float
    mutation_type: str = "risk_threshold"

    def __post_init__(self) -> None:
        _require_finite("value", self.value)
        # CF-N12: 空阈值键是无效突变 (写进 risk_thresholds[""] 无业务含义), 构造期拒绝
        if not isinstance(self.threshold_key, str) or not self.threshold_key.strip():
            raise ValueError(f"threshold_key 不能为空: {self.threshold_key!r}")
        self.threshold_key = self.threshold_key.strip()

    def apply(self, state: dict[str, Any]) -> dict[str, Any]:
        out = copy.deepcopy(state)
        rt = out.setdefault("risk_thresholds", {})
        if isinstance(rt, dict):
            rt[self.threshold_key] = self.value
        else:
            logger.warning("RiskThresholdMutator: state['risk_thresholds']=%r 非 dict, 跳过", rt)
        return out

    def to_mutation(self) -> CFMutation:
        return CFMutation(
            mutation_type=self.mutation_type,
            params={"threshold_key": self.threshold_key, "value": self.value},
        )

    @classmethod
    def from_params(cls, params: dict[str, Any]) -> RiskThresholdMutator:
        return cls(
            threshold_key=str(params.get("threshold_key", "")),
            value=float(params.get("value", 0.0)),
        )


# ──────────────────────────────────────────────────────────────────────────────
# LatencyInjectMutator
# ──────────────────────────────────────────────────────────────────────────────


@dataclass
class LatencyInjectMutator(BaseMutator):
    """``state["latency_ms"] = base_latency + extra_ms``.

    用于模拟下单链路延迟变化对 fill / 滑点的影响.
    """

    extra_ms: float
    latency_key: str = "latency_ms"
    mutation_type: str = "latency_inject"

    def __post_init__(self) -> None:
        _require_finite("extra_ms", self.extra_ms)
        if self.extra_ms < 0.0 or self.extra_ms > 1e6:
            raise ValueError(f"extra_ms 超出合理范围 [0, 1e6]: {self.extra_ms!r}")

    def apply(self, state: dict[str, Any]) -> dict[str, Any]:
        out = copy.deepcopy(state)
        # OF-007: base 非数值 (含 bool, O-013 —— True 是 int 子类) 按 0.0 处理
        # 并警告, 不再被 float(True)=1.0 隐式参与
        raw_base = out.get(self.latency_key)
        if _is_number(raw_base):
            # CF-N3: 基线延迟非有限 (NaN + extra_ms = NaN) → 显式拒绝
            base = _require_finite_state(self.latency_key, raw_base)
        else:
            if raw_base is not None:
                logger.warning(
                    "LatencyInjectMutator: state[%r]=%r 非数值, 按 0.0 处理 (OF-007)",
                    self.latency_key,
                    raw_base,
                )
            base = 0.0
        out[self.latency_key] = base + float(self.extra_ms)
        return out

    def to_mutation(self) -> CFMutation:
        return CFMutation(
            mutation_type=self.mutation_type,
            params={"extra_ms": self.extra_ms, "latency_key": self.latency_key},
        )

    @classmethod
    def from_params(cls, params: dict[str, Any]) -> LatencyInjectMutator:
        return cls(
            extra_ms=float(params.get("extra_ms", 0.0)),
            latency_key=str(params.get("latency_key") or "latency_ms"),
        )


# ──────────────────────────────────────────────────────────────────────────────
# Registry / dispatcher
# ──────────────────────────────────────────────────────────────────────────────


_MUTATOR_REGISTRY: dict[str, type[BaseMutator]] = {
    "price_shift": PriceShiftMutator,
    "model_swap": ModelSwapMutator,
    "position_scale": PositionScaleMutator,
    "risk_threshold": RiskThresholdMutator,
    "latency_inject": LatencyInjectMutator,
}


def parse_mutation(mutation: CFMutation | dict[str, Any]) -> BaseMutator:
    """把 :class:`CFMutation` 或等价 dict 转回对应的 mutator 实例."""
    if isinstance(mutation, CFMutation):
        mt = mutation.mutation_type
        params = mutation.params
    else:
        mt = mutation.get("type", "")
        params = mutation.get("params") or {}
    cls = _MUTATOR_REGISTRY.get(mt)
    if cls is None:
        raise ValueError(f"未知 mutation type: {mt!r}")
    return cls.from_params(dict(params))


def apply_mutations(
    state: dict[str, Any],
    mutations: Sequence[BaseMutator | CFMutation | dict[str, Any]],
) -> dict[str, Any]:
    """按顺序应用一组 mutators 到 state, 返回最终 state.

    输入可混合: ``BaseMutator`` 实例 / ``CFMutation`` / 等价 dict.
    """
    out = state
    for m in mutations:
        mutator = m if isinstance(m, BaseMutator) else parse_mutation(m)
        out = mutator.apply(out)
    return out


__all__ = [
    "BaseMutator",
    "LatencyInjectMutator",
    "ModelSwapMutator",
    "PositionScaleMutator",
    "PriceShiftMutator",
    "RiskThresholdMutator",
    "apply_mutations",
    "parse_mutation",
]
