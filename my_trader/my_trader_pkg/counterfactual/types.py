"""Counterfactual Simulator 数据模型 (Phase 4 S4.3, 2026-05-15)."""

from __future__ import annotations

import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any, Literal

CFScenarioStatus = Literal["draft", "active", "archived"]
"""Scenario 状态: draft 创建未启用 (不接受 run), active 可跑, archived 只读历史."""


def new_scenario_id(prefix: str = "cf") -> str:
    """生成新 scenario id."""
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


def new_run_id() -> str:
    return f"cfr-{uuid.uuid4().hex[:16]}"


# ──────────────────────────────────────────────────────────────────────────────
# Mutation
# ──────────────────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class CFMutation:
    """单次反事实输入的"突变"描述. 由 mutator 序列化 / 解析.

    e.g. ``{"type": "price_shift", "delta_pct": -0.5}`` —
    把 baseline_state.price 调低 0.5%.
    """

    mutation_type: str
    params: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"type": self.mutation_type, "params": dict(self.params)}

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> CFMutation:
        return cls(mutation_type=d.get("type", ""), params=dict(d.get("params") or {}))


# ──────────────────────────────────────────────────────────────────────────────
# Scenario
# ──────────────────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class CFScenario:
    """反事实场景定义. 一个 scenario 可重复跑多次 (变 mutation 参数).

    Fields
    ------
    scenario_id : str
        唯一标识, 推荐 ``cf-<uuid>`` 由 ``new_scenario_id`` 生成.
    title : str
        给人看的简短描述, e.g. "5/15 工商银行买入 100 手".
    baseline_state : dict
        快照: 当时市场 / 持仓 / 模型分数等, 任意 JSON-able 字典.
    baseline_outcome : dict
        实际结果: pnl / fill_price / 风控放行 / 错误等.
    description : str
    status : CFScenarioStatus
    metadata : dict
    """

    scenario_id: str
    title: str = ""
    baseline_state: dict[str, Any] = field(default_factory=dict)
    baseline_outcome: dict[str, Any] = field(default_factory=dict)
    description: str = ""
    status: CFScenarioStatus = "draft"
    metadata: dict[str, Any] = field(default_factory=dict)
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def __post_init__(self) -> None:
        if not isinstance(self.scenario_id, str) or not self.scenario_id.strip():
            raise ValueError("scenario_id 必填")
        self.scenario_id = self.scenario_id.strip()
        if self.status not in ("draft", "active", "archived"):
            raise ValueError(f"非法 status: {self.status!r}")

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> CFScenario:
        return cls(
            scenario_id=d["scenario_id"],
            title=d.get("title", ""),
            baseline_state=dict(d.get("baseline_state") or {}),
            baseline_outcome=dict(d.get("baseline_outcome") or {}),
            description=d.get("description", ""),
            status=d.get("status", "draft"),
            metadata=dict(d.get("metadata") or {}),
            created_at=float(d.get("created_at", time.time())),
            updated_at=float(d.get("updated_at", time.time())),
        )


# ──────────────────────────────────────────────────────────────────────────────
# Run Result
# ──────────────────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class CFRunResult:
    """单次 ``CFSimulator.run`` 的输出."""

    run_id: str
    scenario_id: str
    ts: float
    """epoch seconds."""

    mutations_applied: list[CFMutation]

    mutated_state: dict[str, Any]
    """突变后的输入快照, 给可解释性面板看."""

    counterfactual_outcome: dict[str, Any]
    """跑出的新结果."""

    baseline_outcome: dict[str, Any]
    """复制自 scenario, 方便单条 result 包含完整对照."""

    delta_pnl: float | None = None
    """``counterfactual.pnl - baseline.pnl``, 二者都是 float 时才填."""

    delta_summary: dict[str, Any] = field(default_factory=dict)
    """所有数值键的差 (兜底; e.g. {"pnl": -50.0, "slippage_bp": 1.2})."""

    error: str | None = None
    """predictor 抛错时填; mutated_state / counterfactual_outcome 仍尽量填."""

    predictor_id: str = ""
    tag: str = ""

    pnl_is_estimate: bool = False
    """CF-N9 (2026-09-30): PnL 口径标记 —— predictor 声明 ``pnl_is_estimate``
    (如 lgbm_champion 的 score×position×price 无费用毛口径估算) 时透传,
    报告/前端不得与含费 PnL 直接对比."""

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": "cf_run",
            "run_id": self.run_id,
            "scenario_id": self.scenario_id,
            "ts": self.ts,
            "mutations_applied": [m.to_dict() for m in self.mutations_applied],
            "mutated_state": dict(self.mutated_state),
            "counterfactual_outcome": dict(self.counterfactual_outcome),
            "baseline_outcome": dict(self.baseline_outcome),
            "delta_pnl": self.delta_pnl,
            "delta_summary": dict(self.delta_summary),
            "error": self.error,
            "predictor_id": self.predictor_id,
            "tag": self.tag,
            "pnl_is_estimate": self.pnl_is_estimate,
        }

    def summary(self) -> str:
        """单行可读总结, 给 CLI 出报告时用."""
        muts = ", ".join(m.mutation_type for m in self.mutations_applied) or "no-mutation"
        if self.error:
            return f"[{self.scenario_id}] mutations={muts} ERROR={self.error}"
        delta = (
            f"delta_pnl={self.delta_pnl:+.2f}" if self.delta_pnl is not None else "delta_pnl=n/a"
        )
        return f"[{self.scenario_id}] mutations={muts} {delta}"


__all__ = [
    "CFMutation",
    "CFRunResult",
    "CFScenario",
    "CFScenarioStatus",
    "new_run_id",
    "new_scenario_id",
]
