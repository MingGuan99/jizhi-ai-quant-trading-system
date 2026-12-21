"""MSAS 状态塔聚合 —— 综合风险档 R 融合 + 迟滞 + 混沌折扣 + 快照装配 (纯函数).

SPEC docs/市场状态自适应系统_SPEC_20260910.md §5.2/§5.3/§5.4.2:
- r = r_E × r_T × r_V, clip [0,1]; 四档标签 R0-R3
- 迟滞: 升级连续 2 日确认 + 混沌阻升不阻降 + r 非对称限幅 (升级 ≤+0.2/日, 降级无幅)
- 混沌分型响应 (多型并存取最保守): A min(r×(1−δ·Û), 档位下限) / B z 插值(在 fuse_r
  内实现) / C r=0 / D 固定常量 0.2 / E min(r, 0.5)
"""

from __future__ import annotations

from typing import Any

from my_trader_pkg.intel.market_state import constants as C

_BAND_UPPER = {"R0": 0.25, "R1": 0.5, "R2": 0.75, "R3": 1.0}
_BAND_LOWER = {"R0": 0.0, "R1": 0.25, "R2": 0.5, "R3": 0.75}
_BAND_INDEX = {"R0": 0, "R1": 1, "R2": 2, "R3": 3}


def r_band(r: float) -> str:
    """四档标签 (§5.2): R0 [0,0.25] / R1 (0.25,0.5] / R2 (0.5,0.75] / R3 (0.75,1]."""
    if r <= 0.25:
        return "R0"
    if r <= 0.5:
        return "R1"
    if r <= 0.75:
        return "R2"
    return "R3"


def band_upper(band: str) -> float:
    return _BAND_UPPER.get(band, 1.0)


def band_lower(band: str) -> float:
    return _BAND_LOWER.get(band, 0.0)


def _e_coeff_boundary(score: float) -> float | None:
    """B 型 z 插值 (§5.4.2 C19 修订): E 面温度分落在**段界相邻整数对** → 相邻两段
    系数取中值 (不跳档, 不丢弃 z 距离信息)。

    触发集 = ``C.E_BOUNDARY_PAIRS`` (由 ``E_SCORE_BOUNDS`` 派生的段界对表, 与
    ``chaos.u2_boundary_hits`` 同一权威); 2026-09-12 回标定由「断点 ±1 整数档」
    收窄为跨界整数对 (两者同为整数域, 故触发集改动不影响取值本身)。
    """
    near = int(round(score))
    for pair, (lo_stage, hi_stage) in C.E_BOUNDARY_PAIRS:
        if near in pair:
            return (C.R_E_COEFF[lo_stage] + C.R_E_COEFF[hi_stage]) / 2.0
    return None


def fuse_r(
    faces: dict[str, dict[str, Any]], *, boundary_faces: list[str] | None = None
) -> dict[str, Any]:
    """r = r_E × r_T × r_V (纯函数); 缺失面按最保守档代入 (§5.3.3 fail-closed)."""
    boundary_faces = boundary_faces or []
    e = faces.get("E", {})
    e_stage = e.get("stage")
    r_e: float
    interp = False
    if e_stage in C.R_E_COEFF:
        r_e = C.R_E_COEFF[e_stage]
        score = (e.get("z_info") or {}).get("score")
        if "E" in boundary_faces and isinstance(score, (int, float)):
            mid = _e_coeff_boundary(float(score))
            if mid is not None:
                r_e = mid
                interp = True
    else:
        r_e = 0.0  # E 缺失 → 最保守 (瓦解 0.0)
    t = faces.get("T", {})
    r_t = C.R_T_COEFF.get(str(t.get("stage")), C.R_T_UNKNOWN)
    v = faces.get("V", {})
    sigma = (v.get("z_info") or {}).get("sigma")
    if isinstance(sigma, (int, float)) and float(sigma) > 0:
        r_v = min(C.SIGMA_TARGET / float(sigma), 1.0)
    else:
        r_v = C.R_V_FLOOR_UNKNOWN
    r = min(max(r_e * r_t * r_v, 0.0), 1.0)
    return {
        "r_e": round(r_e, 4),
        "r_t": round(r_t, 4),
        "r_v": round(r_v, 4),
        "r": round(r, 4),
        "band": r_band(r),
        "e_boundary_interp": interp,
    }


def chaos_discount(r: float, chaos: dict[str, Any]) -> float:
    """混沌分型响应 (§5.4.2; 多型并存取最保守 r_eff 取最小, C18 修订)."""
    types = list(chaos.get("chaos_type") or [])
    if not types:
        return r
    candidates = [r]
    if "A" in types:
        candidates.append(
            min(
                r * (1.0 - C.CHAOS_A_DELTA * float(chaos.get("U_hat") or 0.0)),
                band_lower(r_band(r)),
            )
        )
    if "C" in types:
        candidates.append(0.0)
    if "D" in types:
        candidates.append(C.CHAOS_D_R_EFF)
    if "E" in types:
        candidates.append(min(r, C.CHAOS_E_R_CAP))
    return round(min(candidates), 4)


def apply_hysteresis(
    prev: dict[str, Any] | None,
    r_candidate: float,
    u_state: str,
) -> dict[str, Any]:
    """迟滞 (§5.3): 升级连续 2 日确认 (混沌阻升: u_state≠clear 不计入确认) /
    降级即时 / r 非对称限幅 (升级 ≤+0.2/日, 降级无幅)."""
    band_c = r_band(r_candidate)
    if prev is None:
        return {
            "r_eff": r_candidate,
            "stage": band_c,
            "hysteresis": {"up_confirm": 0, "residence_days": 1, "target_band": band_c},
        }
    prev_r = prev.get("R", {})
    prev_band = prev_r.get("stage") or "R0"
    prev_r_eff = prev_r.get("r_eff")
    prev_hyst = prev_r.get("hysteresis") or {}
    prev_up = int(prev_hyst.get("up_confirm") or 0)
    prev_res = int(prev_hyst.get("residence_days") or 1)
    idx_c = _BAND_INDEX.get(band_c, 0)
    idx_p = _BAND_INDEX.get(prev_band, 0)
    up = 0
    if idx_c > idx_p:
        up = prev_up + 1 if u_state == "clear" else prev_up  # 混沌阻升
        eff_band = band_c if up >= C.UPGRADE_CONFIRM_DAYS else prev_band
    elif idx_c < idx_p:
        eff_band = band_c  # 降级即时 (快降)
    else:
        eff_band = band_c
    res = 1 if eff_band != prev_band else prev_res + 1
    r_eff = r_candidate
    if eff_band != band_c:  # 升级被确认闸拦下 → 收进上一档
        r_eff = min(r_eff, band_upper(prev_band))
    if isinstance(prev_r_eff, (int, float)) and r_eff > prev_r_eff:
        r_eff = min(r_eff, float(prev_r_eff) + C.R_UP_STEP_LIMIT)  # 非对称限幅
    return {
        "r_eff": round(r_eff, 4),
        "stage": r_band(r_eff),
        "hysteresis": {"up_confirm": up, "residence_days": res, "target_band": band_c},
    }


def apply_manual_lower(
    r_eff: float, manual: dict[str, Any] | None
) -> tuple[float, dict[str, Any] | None]:
    """人工降档 (只降不升, §8.3): 命中当日台账 → r_eff 收进人工档上限."""
    if not manual:
        return r_eff, None
    cap = band_upper(str(manual.get("band") or "R3"))
    if r_eff > cap:
        return cap, {
            "applied": True,
            "band": manual.get("band"),
            "by": manual.get("by"),
            "reason": manual.get("reason"),
        }
    return r_eff, {
        "applied": False,
        "band": manual.get("band"),
        "by": manual.get("by"),
        "reason": manual.get("reason"),
    }


def assemble_snapshot(
    biz_date: Any,
    faces: dict[str, dict[str, Any]],
    chaos: dict[str, Any],
    r_ctx: dict[str, Any],
    hyst: dict[str, Any],
    manual_ctx: dict[str, Any] | None,
    generated_at: str,
) -> dict[str, Any]:
    """快照装配 (§10.1 schema)."""
    stale_faces = sorted(f for f, d in faces.items() if d.get("status") == "stale")
    missing_faces = sorted(f for f, d in faces.items() if d.get("status") == "missing")
    return {
        "date": biz_date.isoformat(),
        "schema_version": C.SCHEMA_VERSION,
        "faces": {
            f: {
                "stage": d.get("stage"),
                "status": d.get("status"),
                "date": d.get("date"),
                "note": d.get("note") or "",
                "inputs": d.get("inputs") or {},
            }
            for f, d in faces.items()
        },
        "R": {
            "r": r_ctx["r"],
            "r_e": r_ctx["r_e"],
            "r_t": r_ctx["r_t"],
            "r_v": r_ctx["r_v"],
            "r_eff": hyst["r_eff"],
            "stage": hyst["stage"],
            "hysteresis": hyst["hysteresis"],
            "e_boundary_interp": r_ctx["e_boundary_interp"],
        },
        "uncertainty": {
            "u_state": chaos["u_state"],
            "chaos_type": chaos["chaos_type"],
            "U_hat": chaos["U_hat"],
            "H": chaos["H"],
        },
        "manual_override": manual_ctx,
        "data_quality": {"stale_faces": stale_faces, "missing_faces": missing_faces},
        "generated_at": generated_at,
    }


__all__ = [
    "r_band",
    "band_upper",
    "band_lower",
    "fuse_r",
    "chaos_discount",
    "apply_hysteresis",
    "apply_manual_lower",
    "assemble_snapshot",
]
