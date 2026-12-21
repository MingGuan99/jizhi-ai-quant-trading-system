"""A/B Live 数据类型 (Phase 4 S4.2, 2026-05-15).

把数据模型与行为分开:
- :class:`ABExperiment` —— 实验配置 (持久化对象, registry 来回)
- :class:`ABDecision` —— 单次 route() 的决策记录 (写 journal)
- :class:`ABOutcome` —— 决策的后续回报 (单独事件, 通过 decision_id 关联)

设计取舍
========
- 显式状态机 (draft/active/paused/completed/archived) 替代单 bool,
  paused 与 archived 语义不同 (前者可恢复, 后者只读历史).
- ``traffic_pct`` 范围 0-100 整数, 1% 粒度足够灰度场景, 避免浮点累积误差.
- ``ABDecision`` 不带回报数据 (PnL / 错误), 通过两阶段写入解耦 — router 不需要
  知道下游成功与否.
"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Literal

# ──────────────────────────────────────────────────────────────────────────────
# 变体与状态常量
# ──────────────────────────────────────────────────────────────────────────────


ABVariant = Literal["champion", "candidate"]

VARIANT_CHAMPION: ABVariant = "champion"
VARIANT_CANDIDATE: ABVariant = "candidate"

ABExperimentStatus = Literal["draft", "active", "paused", "completed", "archived"]


# ──────────────────────────────────────────────────────────────────────────────
# Experiment config
# ──────────────────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class ABExperiment:
    """灰度实验配置. 通常由 ops 通过 REST/CLI 创建, 由 ``ABRouter`` 读.

    Fields
    ------
    experiment_id : str
        全局唯一标识, 建议 ``<domain>_<purpose>_<version>``,
        e.g. ``trader_agent_v2_canary``.
    description : str
        给运维看的简短说明.
    traffic_pct : int
        发往 candidate 的流量百分比 (0-100). 0 = 强制全部 champion (尚未启用),
        100 = 强制全部 candidate (完成灰度).
    status : ABExperimentStatus
        - ``draft``: 创建后未启用, route() 返回 champion
        - ``active``: traffic_pct 生效, route() 按分桶返回
        - ``paused``: 临时停灰, route() 返回 champion (历史 decision 保留)
        - ``completed``: 灰度结束, route() 返回最终 variant (按 ``final_variant``)
        - ``archived``: 只读, route() 强制 champion 并 warning
    sticky : bool
        ``True`` (默认): 按 ``key`` 哈希分配, 同 key 总落到同 variant (回放友好);
        ``False``: 每次 route() 都掷骰子, 不保证稳定.
    final_variant : ABVariant
        ``status=completed`` 时强制返回的 variant. 默认 ``champion`` (保守).
    metadata : dict
        e.g. ``{"owner": "alice", "target_models": ["alpha_v3", "alpha_v4"]}``.
    created_at : float
    updated_at : float
    """

    experiment_id: str
    description: str = ""
    traffic_pct: int = 0
    status: ABExperimentStatus = "draft"
    sticky: bool = True
    final_variant: ABVariant = VARIANT_CHAMPION
    metadata: dict[str, Any] = field(default_factory=dict)
    created_at: float = field(default_factory=time.time)
    updated_at: float = field(default_factory=time.time)

    def __post_init__(self) -> None:
        if not isinstance(self.experiment_id, str) or not self.experiment_id.strip():
            raise ValueError("experiment_id 必填, 不能为空字符串")
        self.experiment_id = self.experiment_id.strip()
        if not isinstance(self.traffic_pct, int) or not (0 <= self.traffic_pct <= 100):
            raise ValueError(f"traffic_pct 必须是 [0, 100] 整数, got {self.traffic_pct!r}")
        if self.status not in ("draft", "active", "paused", "completed", "archived"):
            raise ValueError(f"非法 status: {self.status!r}")
        if self.final_variant not in (VARIANT_CHAMPION, VARIANT_CANDIDATE):
            raise ValueError(f"非法 final_variant: {self.final_variant!r}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "experiment_id": self.experiment_id,
            "description": self.description,
            "traffic_pct": self.traffic_pct,
            "status": self.status,
            "sticky": self.sticky,
            "final_variant": self.final_variant,
            "metadata": dict(self.metadata),
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ABExperiment:
        return cls(
            experiment_id=data["experiment_id"],
            description=data.get("description", ""),
            traffic_pct=int(data.get("traffic_pct", 0)),
            status=data.get("status", "draft"),
            sticky=bool(data.get("sticky", True)),
            final_variant=data.get("final_variant", VARIANT_CHAMPION),
            metadata=dict(data.get("metadata") or {}),
            created_at=float(data.get("created_at", time.time())),
            updated_at=float(data.get("updated_at", time.time())),
        )


# ──────────────────────────────────────────────────────────────────────────────
# Decision + Outcome (两阶段日志)
# ──────────────────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class ABDecision:
    """一次 ``ABRouter.route()`` 的输出 + journal 记录."""

    decision_id: str
    """uuid hex, ``record_outcome`` 用此关联."""

    experiment_id: str
    variant: ABVariant
    key: str
    """sticky 输入 key (空字符串表示非 sticky 调用)."""

    ts: float
    """epoch seconds."""

    traffic_pct_at_decision: int
    """记录决策时的 traffic_pct, 防止 registry 后续变更后无法重放."""

    status_at_decision: ABExperimentStatus
    """决策时实验状态, 同上."""

    forced_reason: str = ""
    """``status=paused/archived`` / ``MT_ABLIVE_ENABLED=0`` 等强制 champion 的原因."""

    tag: str = ""
    """调用方自定义 (e.g. ``"intraday"`` / ``"eod"`` / 业务侧 trace_id)."""

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": "decision",
            "decision_id": self.decision_id,
            "experiment_id": self.experiment_id,
            "variant": self.variant,
            "key": self.key,
            "ts": self.ts,
            "traffic_pct_at_decision": self.traffic_pct_at_decision,
            "status_at_decision": self.status_at_decision,
            "forced_reason": self.forced_reason,
            "tag": self.tag,
        }


@dataclass(slots=True)
class ABOutcome:
    """对一条 :class:`ABDecision` 的事后回报. 解耦于 route() 调用栈."""

    decision_id: str
    ts: float
    success: bool
    pnl: float | None = None
    latency_ms: float | None = None
    error: str | None = None
    # MS-C-08 (2026-09-14): 口径可比性字段 —— 缺失 (None) 即「口径未登记」,
    # 消费方做跨臂差值比较前必须核对; 生产者接线登记 T-OBSERVE。
    pnl_basis: str | None = None  # pnl 计价基准标签 (entry/close/venue)
    risk_flagged: bool = False  # 该决策是否被风控标记 (缺省 False 仅向后兼容)
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": "outcome",
            "decision_id": self.decision_id,
            "ts": self.ts,
            "success": self.success,
            "pnl": self.pnl,
            "latency_ms": self.latency_ms,
            "error": self.error,
            "pnl_basis": self.pnl_basis,
            "risk_flagged": self.risk_flagged,
            "extra": dict(self.extra),
        }


def new_decision_id() -> str:
    """生成新决策 id (16 hex chars, 与 shadow.new_record 同模式)."""
    return f"abd-{uuid.uuid4().hex[:16]}"


__all__ = [
    "VARIANT_CANDIDATE",
    "VARIANT_CHAMPION",
    "ABDecision",
    "ABExperiment",
    "ABExperimentStatus",
    "ABOutcome",
    "ABVariant",
    "new_decision_id",
]
