"""R5-12 (2026-09-20): shadow 达标 → ab_live canary 灰度桥.

裁决背景：原晋级链 shadow 达标后经 ``promotion.py`` 直接 ``is_champion=True``
（``promotion.py:9`` 自注「不接 A/B 真单分流」）——观测一致性 ≠ 真单表现，
中间缺一层小流量灰度。本模块提供「shadow eligible → 自动建 ab_live canary →
运维观察 → 再晋 champion」的桥，env 开关 ``MT_SHADOW_PROMOTE_VIA_ABLIVE=1``
时由 ``promotion.py`` 调用；缺省关闭，直晋路径零回归。
"""

from __future__ import annotations

import logging
import os
import time
from typing import Any

logger = logging.getLogger(__name__)

#: 桥的默认 canary 流量百分比（小流量真单灰度）
DEFAULT_CANARY_TRAFFIC_PCT = 10


def via_ablive_enabled() -> bool:
    """``MT_SHADOW_PROMOTE_VIA_ABLIVE`` 开关判定（默认关）."""
    return os.environ.get("MT_SHADOW_PROMOTE_VIA_ABLIVE", "").strip() in ("1", "true", "yes", "on")


def create_shadow_canary(
    version_id: str,
    *,
    traffic_pct: int = DEFAULT_CANARY_TRAFFIC_PCT,
    notes: str = "",
    registry_path: str | None = None,
) -> dict[str, Any]:
    """为 shadow 达标版本创建 ab_live canary 实验（active 状态，小流量）.

    Parameters
    ----------
    version_id : str
        shadow 达标的模型版本 ID（作为 experiment 的 candidate 标识记入 metadata）.
    traffic_pct : int
        发往 candidate 的真单流量百分比（默认 10%）.
    notes : str
        备注（记入 description / metadata）.
    registry_path : str | None
        ABExperimentRegistry 存储路径（None 用默认解析）.

    Returns
    -------
    dict
        ``{"success": bool, "experiment_id": str, "traffic_pct": int, "status": str, ...}``；
        任何异常 fail-safe 返回 ``{"success": False, "error": ...}``（不阻断晋级决策链）.
    """
    try:
        from my_trader_pkg.ab_live.registry import ABExperimentRegistry
        from my_trader_pkg.ab_live.types import ABExperiment

        experiment_id = f"shadow_canary_{version_id}"
        reg = ABExperimentRegistry(registry_path) if registry_path else ABExperimentRegistry()
        existing = reg.get(experiment_id)
        if existing is not None and existing.status == "active":
            return {
                "success": True,
                "experiment_id": experiment_id,
                "traffic_pct": existing.traffic_pct,
                "status": existing.status,
                "note": "canary_already_active",
            }
        exp = ABExperiment(
            experiment_id=experiment_id,
            description=f"shadow 达标自动灰度: {version_id}" + (f" | {notes}" if notes else ""),
            traffic_pct=int(traffic_pct),
            status="active",
            sticky=True,
            metadata={
                "source": "shadow_promotion",
                "candidate_version_id": version_id,
                "created_by": "canary_bridge",
                "created_ts": time.time(),
            },
        )
        reg.upsert(exp)
        logger.info(
            "R5-12 canary_bridge: shadow 版本 %s 已建 ab_live canary（traffic=%d%%）",
            version_id,
            traffic_pct,
        )
        return {
            "success": True,
            "experiment_id": experiment_id,
            "traffic_pct": exp.traffic_pct,
            "status": exp.status,
        }
    except Exception as exc:  # pragma: no cover - 防御性
        logger.warning("R5-12 canary_bridge 建灰度失败（fail-safe）: %s", exc)
        return {"success": False, "error": f"{type(exc).__name__}: {exc}"}
