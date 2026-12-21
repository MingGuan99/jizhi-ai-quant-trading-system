"""Shadow → Champion 半自动晋升 (2026-07-13).

流程
====
1. ``evaluate_report(report)`` — 只读: 按门控阈值给出 eligible 建议
2. ``apply_promotion(...)`` — 写: ``deploy_version(is_champion=True)`` + lineage
   需 ``confirm=True`` 或 ``MT_SHADOW_PROMOTE_CONFIRM=1``; 默认 ``MT_SHADOW_PROMOTE_APPLY=0``

不接 A/B 真单分流 (观测 ≠ 资金路径).
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any

from my_trader_pkg.env_utils import env_str, env_str_raw

logger = logging.getLogger("hx.shadow.promotion")


def _env_float(name: str, default: float) -> float:
    raw = env_str_raw(name)
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        # C4-F2 (2026-09-30): 解析失败静默回落 → 留痕告警（回落行为不变, 只加可见性）
        logger.warning("shadow.promotion: env %s=%r 非数字, 回落默认 %r", name, raw, default)
        return default


def _env_int(name: str, default: int) -> int:
    raw = env_str_raw(name)
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        # C4-F2 (2026-09-30): 同上 —— 静默回落加告警留痕
        logger.warning("shadow.promotion: env %s=%r 非整数, 回落默认 %r", name, raw, default)
        return default


def _canary_traffic_pct() -> int:
    """SHD-N5 (2026-09-30): ``MT_SHADOW_CANARY_TRAFFIC_PCT`` 安全解析.

    原实现 ``int(os.environ.get(...))`` 位于 canary_bridge try 块外, env 为
    非数字时直接 ``ValueError`` 炸穿 ``apply_promotion`` / CLI。现与 bridge 的
    fail-safe 声明对齐: 解析失败记 warning 回落默认 (10), 不阻断晋级决策链。
    """
    from my_trader_pkg.shadow.canary_bridge import DEFAULT_CANARY_TRAFFIC_PCT

    raw = os.environ.get("MT_SHADOW_CANARY_TRAFFIC_PCT", "").strip()
    if not raw:
        return DEFAULT_CANARY_TRAFFIC_PCT
    try:
        return int(raw)
    except ValueError:
        logger.warning(
            "shadow.promotion: MT_SHADOW_CANARY_TRAFFIC_PCT=%r 非整数, 回落默认 %d",
            raw,
            DEFAULT_CANARY_TRAFFIC_PCT,
        )
        return DEFAULT_CANARY_TRAFFIC_PCT


def evaluate_report(
    report: dict[str, Any],
    *,
    min_pairs: int | None = None,
    min_agreement: float | None = None,
    max_error_rate: float | None = None,
) -> dict[str, Any]:
    """根据 daily-report JSON 给出晋升建议 (不写 registry)."""
    min_pairs = int(
        min_pairs if min_pairs is not None else _env_int("MT_SHADOW_PROMOTE_MIN_PAIRS", 500)
    )
    min_agreement = float(
        min_agreement
        if min_agreement is not None
        else _env_float("MT_SHADOW_PROMOTE_MIN_AGREEMENT", 0.90)
    )
    max_error_rate = float(
        max_error_rate
        if max_error_rate is not None
        else _env_float("MT_SHADOW_PROMOTE_MAX_ERROR_RATE", 0.01)
    )

    champions = set(report.get("champion_version_ids") or [])
    suggestions: list[dict[str, Any]] = []
    for ver in report.get("versions") or []:
        if not isinstance(ver, dict):
            continue
        vid = str(ver.get("version_id") or "")
        if not vid or vid in champions:
            continue
        n_pairs = int(ver.get("n_pairs") or 0)
        n_errors = int(ver.get("n_errors") or 0)
        n_timeouts = int(ver.get("n_timeouts") or 0)
        agreement = ver.get("agreement_mean")
        reasons: list[str] = []
        if n_pairs < min_pairs:
            reasons.append(f"n_pairs={n_pairs} < {min_pairs}")
        err_rate = (n_errors + n_timeouts) / max(n_pairs, 1)
        if n_pairs > 0 and err_rate > max_error_rate:
            reasons.append(f"error_rate={err_rate:.4f} > {max_error_rate}")
        if agreement is None:
            reasons.append("agreement_mean 缺失")
        elif float(agreement) < min_agreement:
            reasons.append(f"agreement_mean={agreement} < {min_agreement}")
        suggestions.append(
            {
                "version_id": vid,
                "eligible": not reasons,
                "reasons": reasons,
                "n_pairs": n_pairs,
                "agreement_mean": agreement,
                "error_rate": round(err_rate, 6) if n_pairs else None,
            }
        )

    eligible = [s for s in suggestions if s["eligible"]]
    # 多候选时取 agreement 最高
    recommended = None
    if eligible:
        recommended = max(
            eligible,
            key=lambda s: float(s["agreement_mean"] if s["agreement_mean"] is not None else -1.0),
        )

    return {
        "model_id": report.get("model_id"),
        "total_records": report.get("total_records"),
        "thresholds": {
            "min_pairs": min_pairs,
            "min_agreement": min_agreement,
            "max_error_rate": max_error_rate,
        },
        "suggestions": suggestions,
        "recommended": recommended,
    }


def apply_promotion(
    version_id: str,
    *,
    registry_db: str | Path | None = None,
    confirm: bool = False,
    notes: str = "",
    parent_version_id: str | None = None,
    bypass_evidence: bool = False,
) -> dict[str, Any]:
    """将 ``version_id`` 部署为 champion.

    门控: ``confirm`` 或 ``MT_SHADOW_PROMOTE_CONFIRM`` 真值; 另需
    ``MT_SHADOW_PROMOTE_APPLY`` 真值 (防误触). 真值口径统一走
    ``env_utils.env_bool`` (1/true/yes/on, 大小写无关) —— R8 B 线 F-05:
    不再手搓第三种 bool 方言.

    勘误 (SHD-N3, 2026-09-30): 灰度桥开启且建灰度成功时, 返回 ``success=True``
    的语义是「已建灰度」而非「已晋升 champion」—— 该分支 ``deploy_id`` /
    ``lineage_id`` 均为 ``None``, champion 未变; 结果 dict 以 ``canary_status``
    区分 ``created:<experiment_id>`` / ``failed:<原因>`` / ``disabled``。

    留痕 (SHD-N2, 2026-09-30): ``bypass_evidence=True`` 的晋升 (零证据豁免) 在
    结果 dict 带 ``bypass_evidence=True`` 且 deploy_notes 追加豁免标记 —— 事后
    可审计哪些 champion 是绕过报告证据闸强推的。

    ``bypass_evidence`` 由**调用方声明**, 本函数不自读
    ``MT_SHADOW_PROMOTE_BYPASS_EVIDENCE`` (独立审计 2026-09-30, #6799 复核):
    证据闸在 :mod:`shadow.cli`, 本函数体内无闸可绕; 该 env 只表示「允许绕过」,
    不表示「本次真的绕过了」—— CLI 未显式给 ``--version-id`` 时版本号取自
    ``evaluate_report`` 推荐清单 (证据已实际使用), 自读 env 会把这类证据齐全的
    晋升在持久化的 ``deploy_notes`` 上永久误标为零证据豁免, 污染「哪些 champion
    是强推的」这一审计问答面。
    """
    from my_trader_pkg.env_utils import env_bool

    apply_ok = env_bool("MT_SHADOW_PROMOTE_APPLY", False)
    confirm_env = env_bool("MT_SHADOW_PROMOTE_CONFIRM", False)
    if not apply_ok:
        return {
            "success": False,
            "error": "apply_disabled",
            "note": "设 MT_SHADOW_PROMOTE_APPLY=1 并传 confirm=True 才可晋升",
        }
    if not (confirm or confirm_env):
        return {
            "success": False,
            "error": "confirm_required",
            "note": "需 confirm=True 或 MT_SHADOW_PROMOTE_CONFIRM=1",
        }

    from my_trader_pkg.research.model_registry import ModelRegistry

    # SHD-N2 (2026-09-30): 零证据豁免晋升全程留痕 —— 结果 dict 带
    # ``bypass_evidence=True`` + logger.warning + deploy_notes 追加豁免标记;
    # 不改变豁免可用性（豁免裁决见 cli.py MS-C-09 / C8-5 注释）。
    # 判据 = 调用方声明（缘由见 docstring），本函数不自读 env。
    if bypass_evidence:
        logger.warning(
            "shadow.promotion: 零证据豁免晋升 version_id=%s —— 本次晋升未经报告"
            "证据闸核验, 已在 deploy_notes 留痕",
            version_id,
        )

    # R5-12 (2026-09-20): shadow→ab_live 灰度桥 —— env 开关开启时，达标版本
    # 先建 ab_live canary（小流量真单灰度）而不直晋 champion；缺省关闭，
    # 直晋路径零回归。桥的 fail-safe：建灰度失败不阻断本晋级决策（记 note）。
    from my_trader_pkg.shadow.canary_bridge import create_shadow_canary, via_ablive_enabled

    # SHD-N3 (2026-09-30): 灰度桥三态留痕 —— created / failed / disabled,
    # 消灭「fail-open 回落直晋无痕」。
    canary_status = "disabled"
    if via_ablive_enabled():
        # C8-1 (2026-09-22): 修复 env 名错位 —— 原读 ``MT_ABLIVE_REGISTRY``（全仓
        # 无此权威 env，权威名是 ab_live/registry._resolve_default_path 的
        # ``MT_ABLIVE_REGISTRY_PATH``）。按前者配置时灰度写入孤立文件，真单路由
        # 读权威链不变 → ``apply_promotion`` 返回 success「已建灰度」＝灰度假开。
        # 现复用 registry 同源 helper 解析，与 router 侧 ``get_default_registry()``
        # 恒解析到同一文件。
        from my_trader_pkg.ab_live.registry import _resolve_default_path

        canary = create_shadow_canary(
            version_id,
            traffic_pct=_canary_traffic_pct(),
            notes=notes or "",
            registry_path=str(_resolve_default_path()),
        )
        if canary.get("success"):
            canary_status = f"created:{canary.get('experiment_id')}"
            result: dict[str, Any] = {
                "success": True,
                "version_id": version_id,
                "deploy_id": None,
                "lineage_id": None,
                "model_id": None,
                "canary": canary,
                "canary_status": canary_status,
                "note": "via_ablive: 已建小流量灰度，未直晋 champion（观察后再晋）",
            }
            if bypass_evidence:
                result["bypass_evidence"] = True
            return result
        canary_status = f"failed:{canary.get('error')}"
        # 回落直晋是既定 fail-safe（保持不变），但升级 error 级 + canary_status
        # 留痕 + deploy_notes 追加灰度失败事实（SHD-N3）。
        logger.error("shadow.promotion: ab_live 灰度桥失败，回落直晋路径: %s", canary.get("error"))

    db = registry_db or env_str("MT_MODEL_REGISTRY_DB", "") or "data/model_registry.db"
    reg = ModelRegistry(str(db))
    ver = reg.get_version(version_id)
    if ver is None:
        return {"success": False, "error": f"version_not_found: {version_id}"}

    deploy_notes = notes or f"shadow_promotion:{version_id}"
    if bypass_evidence:
        deploy_notes += " [零证据豁免晋升: 未经报告证据闸核验]"
    if canary_status.startswith("failed:"):
        deploy_notes += f" [ab_live 灰度桥失败回落直晋: {canary_status}]"
    deploy_id = reg.deploy_version(
        model_version_id=version_id,
        environment="production",
        is_champion=True,
        deploy_notes=deploy_notes,
    )
    lineage_id = None
    try:
        lineage_id = reg.record_lineage(
            version_id,
            parent_version_id=parent_version_id,
            relationship="promote",
            notes=notes or "shadow semi-auto promotion",
        )
    except Exception as exc:
        logger.warning("shadow.promotion: lineage 记录失败 (非阻断): %s", exc)

    # 尝试热刷新默认 gateway 缓存 (若 AI Service 进程内)
    try:
        from my_trader_pkg.ml.inference_gateway import (
            get_default_gateway,
            load_lgbm_booster_artifact,
        )

        gw = get_default_gateway()
        gw.invalidate_champion_cache(ver.get("model_id"))
        if ver.get("model_artifact_path"):
            gw.load_from_registry(
                version_id,
                artifact_loader=load_lgbm_booster_artifact,
                replace=True,
            )
    except Exception as exc:
        logger.info(
            "shadow.promotion: gateway 热加载跳过 (%s); 重启 AI Service 后生效",
            exc,
        )

    result = {
        "success": True,
        "version_id": version_id,
        "deploy_id": deploy_id,
        "lineage_id": lineage_id,
        "model_id": ver.get("model_id"),
        "canary_status": canary_status,
    }
    if bypass_evidence:
        result["bypass_evidence"] = True
    return result
