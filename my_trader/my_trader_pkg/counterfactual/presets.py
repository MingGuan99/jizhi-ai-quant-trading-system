"""Counterfactual 快捷场景模板 (Sprint 3-C, 2026-05-19).

前端 ``CounterfactualView`` 顶部 3 个 Chip 一键创建反事实场景, 复用
``counterfactual.mutators`` 已有的 5 类 mutator, 不另起体系.

为什么是 3 个 preset
====================
对齐 NEXT_STEPS_AI_NATIVE_PLUG_IN.md §5.3 步骤 2 列出的最常见 trader 提问:

- ``slippage_3bps``    —— 如果撮合价多滑 3 个 bp, PnL 还正不正?
- ``position_halved``  —— 如果仓位砍半, 风险敞口和 PnL 怎么走?
- ``latency_50ms``     —— 如果下单链路慢 50ms, fill_price 会不会变?

每个 preset 给前端送的 metadata:

- ``preset_id``        —— 路由 + 单测用稳定 id
- ``label``            —— Chip 中文文案
- ``description``      —— Tooltip / 详情
- ``mutation_type``    —— 对应内置 mutator
- ``mutation_params``  —— 已 freeze 的参数, 调用方拿到直接灌

注意
====
- preset 只是一组 (label, mutation) 的命名常量集合, **不带 baseline_state**.
  前端走 ``POST /api/cf/scenarios/from_preset`` 时, 后端要么要求 caller 传
  baseline_state, 要么从最近一笔 ``ai_decision`` 抓 — 当前实现走"caller 传"路径,
  避免动 audit log schema (与 Sprint 3-C 的 audit 隔离守则一致).
- preset 的参数是产品决策 (与一线 trader 沟通后的"最有信息量"那一组),
  不是配置 — 如要改, 改本文件再发 PR, 不走 env / config 热更.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .mutators import (
    BaseMutator,
    LatencyInjectMutator,
    PositionScaleMutator,
    PriceShiftMutator,
)
from .types import CFMutation


@dataclass(frozen=True)
class CFPreset:
    """单个快捷场景模板."""

    preset_id: str
    label: str
    description: str
    mutation_type: str
    mutation_params: dict[str, Any]

    def build_mutator(self) -> BaseMutator:
        """实例化对应 mutator. 与 ``parse_mutation`` 同入口, 复用注册表."""
        from .mutators import parse_mutation

        return parse_mutation(CFMutation(self.mutation_type, dict(self.mutation_params)))

    def to_dict(self) -> dict[str, Any]:
        return {
            "preset_id": self.preset_id,
            "label": self.label,
            "description": self.description,
            "mutation_type": self.mutation_type,
            "mutation_params": dict(self.mutation_params),
        }


# ──────────────────────────────────────────────────────────────────────────────
# 3 个产品预设
# ──────────────────────────────────────────────────────────────────────────────
# 1bp = 0.01% → PriceShiftMutator.delta_pct 单位是百分点, 3bp = 0.03%.
# 滑点方向: 撮合更不利, 多头来说是 price 上移 (买贵了), 这里取 +0.03%
# (前端再做空头反向, 不在本文件耦合方向逻辑).
_SLIPPAGE_3BPS = CFPreset(
    preset_id="slippage_3bps",
    label="滑点 +3bps",
    description="撮合价比 baseline 高 3 个基点 (0.03%), 检验 PnL 抗滑能力.",
    mutation_type="price_shift",
    mutation_params={"delta_pct": 0.03},
)

_POSITION_HALVED = CFPreset(
    preset_id="position_halved",
    label="持仓砍半",
    description="把 baseline 仓位 × 0.5, 看风险敞口减半后的 PnL / 信号利用率.",
    mutation_type="position_scale",
    mutation_params={"factor": 0.5},
)

_LATENCY_50MS = CFPreset(
    preset_id="latency_50ms",
    label="延迟 +50ms",
    description="下单链路额外慢 50ms, 验证滑点 / fill_price 是否对延迟敏感.",
    mutation_type="latency_inject",
    mutation_params={"extra_ms": 50.0},
)


_REGISTRY: dict[str, CFPreset] = {
    _SLIPPAGE_3BPS.preset_id: _SLIPPAGE_3BPS,
    _POSITION_HALVED.preset_id: _POSITION_HALVED,
    _LATENCY_50MS.preset_id: _LATENCY_50MS,
}


def list_presets() -> list[CFPreset]:
    """按稳定顺序返回所有 preset (与注册表插入顺序一致)."""
    return list(_REGISTRY.values())


def get_preset(preset_id: str) -> CFPreset | None:
    return _REGISTRY.get(preset_id)


__all__ = [
    "CFPreset",
    "LatencyInjectMutator",
    "PositionScaleMutator",
    "PriceShiftMutator",
    "get_preset",
    "list_presets",
]
