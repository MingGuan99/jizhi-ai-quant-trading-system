"""模型衰减自动回滚：默认关闭，只消费原 registry 的可核验历史部署资格。

目标选择、事务内资格复验与原审计共用 ModelRegistry。显式目标也须满足自动
回滚资格；人工 rollback_champion 的首部署与显式部署授权语义由原接口保留。
"""

from __future__ import annotations

import logging
from typing import Any

from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.env_utils import env_bool

logger = logging.getLogger("hx.model_rollback_trigger")


def auto_rollback_enabled() -> bool:
    """自动回滚总开关（默认关：自动滚回冠军属高危动作，须显式 opt-in）。"""
    return env_bool("MT_MODEL_AUTO_ROLLBACK", False)


def resolve_rollback_target(
    registry: Any,
    model_id: str,
    current_version_id: str | None = None,
    *,
    environment: str = "production",
) -> str | None | Unknown:
    """取同模型、请求环境最近合格历史部署；确定无目标为 None，读取失败为 Unknown。"""
    try:
        context = registry.get_auto_rollback_context(model_id, environment=environment)
        if context is None or (
            current_version_id is not None and context["current_version_id"] != current_version_id
        ):
            return None
        targets = context["target_version_ids"]
        return targets[0] if targets else None
    except Exception as exc:
        logger.warning(
            "resolve_rollback_target: 历史资格读取失败 model=%s", model_id, exc_info=True
        )
        return Unknown(f"回滚历史资格读取失败: {type(exc).__name__}: {exc}")


def _build_reason(alerts: list[Any]) -> str:
    parts = []
    for a in alerts[:5]:
        parts.append(
            f"{getattr(a, 'alert_type', '?')}({getattr(a, 'metric', '?')}="
            f"{getattr(a, 'current_value', '?'):.4g}<{getattr(a, 'threshold', '?')})"
            if isinstance(getattr(a, "current_value", None), (int, float))
            else str(getattr(a, "alert_type", "decay"))
        )
    return (
        "[auto-rollback] 模型衰减触发: " + "; ".join(parts)
        if parts
        else "[auto-rollback] 模型衰减触发"
    )


def maybe_auto_rollback(
    *,
    model_id: str,
    decay_alerts: list[Any],
    registry: Any,
    current_version_id: str | None = None,
    to_version_id: str | None = None,
    enabled: bool | None = None,
    min_alerts: int = 1,
    alert_types: set[str] | None = None,
    triggered_by: str = "auto_decay",
    environment: str = "production",
    reason: str = "",
) -> dict[str, Any]:
    """衰减告警达阈值且开关开启时，把 champion 原子滚回上一版。

    Returns
    -------
    dict
        ``{"rolled_back": bool, "reason": str, ...}``；``rolled_back=True`` 时附
        ``rollback_id`` / ``to_version_id`` / ``from_version_id`` / ``alert_count``。
        任何「不回滚」分支都带明确 ``reason``（disabled / below_threshold /
        no_rollback_target），绝不静默。
    """
    if enabled is None:
        enabled = auto_rollback_enabled()
    if not enabled:
        return {"rolled_back": False, "reason": "disabled"}

    # RSHB-01 (anchor-wave3): 调用方 (model_monitor.generate_report) 传的是模型
    # name, 而 list_versions / get_champion_version / rollback_champion 均按
    # models.id (uuid) 匹配 → name 恒不命中 → R6-09 自动回滚链结构性
    # no_rollback_target. 进 registry 前先解析成真 id (registry 无该接口的
    # 轻量替身按原值走).
    try:
        _m = registry.get_model_by_name(model_id)
    except AttributeError:
        _m = None
    if _m is not None:
        model_id = _m["id"]

    alerts = list(decay_alerts or [])
    if alert_types:
        alerts = [a for a in alerts if getattr(a, "alert_type", None) in alert_types]
    if len(alerts) < min_alerts:
        return {"rolled_back": False, "reason": "below_threshold", "alert_count": len(alerts)}

    try:
        context = registry.get_auto_rollback_context(model_id, environment=environment)
    except Exception:
        logger.warning("auto-rollback: 冠军资格不可核验 model=%s", model_id, exc_info=True)
        context = None
    if context is None:
        return {"rolled_back": False, "reason": "no_champion", "environment": environment}
    if current_version_id is not None and current_version_id != context["current_version_id"]:
        return {"rolled_back": False, "reason": "stale_champion", "environment": environment}
    current_version_id = context["current_version_id"]
    target = to_version_id or resolve_rollback_target(
        registry, model_id, current_version_id, environment=environment
    )
    if is_unknown(target):
        return {
            "rolled_back": False,
            "reason": "no_rollback_target",
            "alert_count": len(alerts),
            "from_version_id": current_version_id,
            "error": target.reason,
        }
    if not target or target not in context["target_version_ids"]:
        return {
            "rolled_back": False,
            "reason": "no_rollback_target",
            "alert_count": len(alerts),
            "from_version_id": current_version_id,
        }

    reason_txt = reason or _build_reason(alerts)
    try:
        rollback_id = registry.rollback_champion(
            model_id,
            to_version_id=target,
            reason=reason_txt,
            triggered_by=triggered_by,
            environment=environment,
            expected_deployment_id=context["current_deployment_id"],
            expected_from_version_id=current_version_id,
        )
    except Exception as e:  # 回滚失败要响亮留痕，但不掀翻监控循环（BLE001 已在 ruff ignore 列表）
        logger.error(
            "auto-rollback 失败 model=%s target=%s: %s", model_id, target, e, exc_info=True
        )
        return {
            "rolled_back": False,
            "reason": "rollback_failed",
            "error": str(e),
            "to_version_id": target,
            "from_version_id": current_version_id,
        }
    logger.warning(
        "模型衰减自动回滚已执行: model=%s %s→%s rollback_id=%s alerts=%d",
        model_id,
        current_version_id,
        target,
        rollback_id,
        len(alerts),
    )
    return {
        "rolled_back": True,
        "rollback_id": rollback_id,
        "to_version_id": target,
        "from_version_id": current_version_id,
        "alert_count": len(alerts),
        "reason": reason_txt,
    }


__all__ = [
    "auto_rollback_enabled",
    "maybe_auto_rollback",
    "resolve_rollback_target",
]
