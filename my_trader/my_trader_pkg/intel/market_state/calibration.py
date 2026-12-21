"""MSAS 回标定复验/标定入口 (只读诊断) —— SPEC §5.4.5 遗留项的可复跑工具。

用途（2026-09-12 回标定后设立）：把「§5.4.4 覆盖率闸复验」与「`U2_V_SIGMA_K` 终值
标定」从"到点重新翻口径"变成一条命令：

    python -m my_trader_pkg.intel.market_state.run --calibration

报告四块（全部只读，不写任何状态）：
1. **影子窗口**：回标定生效日（`RECALIBRATION_SINCE`）起已积累的交易日数 → 是否够
   ``need_days``（默认 20）；未到期时给出还差几日 —— 到点前**不得**据小样本定标。
2. **覆盖率闸**：``store.compute_coverage`` 的 chaos/mixed 占比 + 是否破 §5.4.4 阈值。
3. **U2 暴露率（E/V 分面归因）**：逐日**重算五面**后统计 B 型命中 —— 为什么必须重算：
   ``assemble_snapshot`` 按设计**剥掉 z_info**（快照只留 stage/status/inputs/note），
   故 U2 判定所需的 score / band / boundary 不在快照里。
4. **U1 面齐度**：逐日参与 H 计算的面数与 H 取值分布 —— 面不齐时熵阈值标定无意义
   （三面投票的 H 天然偏高）。

纪律：本模块**只诊断不建议阈值取值**；任何阈值变更走 SPEC §13 四步审批（建议 →
人工审批 → 单测 → 棘轮），且与功能 PR 分开（§7.3）。
"""

from __future__ import annotations

import datetime as _dt
import logging
from typing import Any

from my_trader_pkg.intel.market_state import chaos as _chaos
from my_trader_pkg.intel.market_state import constants as C
from my_trader_pkg.intel.market_state import faces as _faces
from my_trader_pkg.intel.market_state import store as _store

logger = logging.getLogger("intel.market_state.calibration")

# 回标定生效日（PR #5155 合入后首个自然交易日 2026-09-14；此前的快照是旧 U2 语义，
# 不计入影子窗口）
RECALIBRATION_SINCE = _dt.date(2026, 9, 14)
# 影子窗口默认长度（SPEC §6.1 每层影子期 ≥20 交易日）
SHADOW_NEED_DAYS = 20
# U2 暴露率重算的日期上限（重算五面要读行情，限窗防长跑）
EXPOSURE_MAX_DAYS = 40
# U1 面齐度「齐」的判据：五面中至少 4 面有读数（缺面会让 H 偏高，见 §5.4.5 遗留）
U1_MIN_FACES = 4


def _snapshot_dates(cfg: Any) -> list[_dt.date]:
    """快照日期（升序）；目录不可读 → 空（诚实降级）。"""
    try:
        files = sorted(cfg.market_state_dir.glob("state_*.json"))
    except OSError as e:
        logger.debug("快照目录不可读: %r", e)
        return []
    out: list[_dt.date] = []
    for p in files:
        stem = p.name[len("state_") : -len(".json")]
        try:
            out.append(_dt.date.fromisoformat(f"{stem[:4]}-{stem[4:6]}-{stem[6:8]}"))
        except ValueError as e:  # 非日期文件名跳过 (诚实)
            logger.debug("快照文件名非日期, 跳过 %s: %r", p.name, e)
    return sorted(out)


def shadow_window(
    cfg: Any, *, need_days: int = SHADOW_NEED_DAYS, since: _dt.date = RECALIBRATION_SINCE
) -> dict[str, Any]:
    """回标定后影子窗口进度: 新语义快照天数 / 是否到期 / 还差几日。"""
    dates = [d for d in _snapshot_dates(cfg) if d >= since]
    n = len(dates)
    return {
        "since": since.isoformat(),
        "days": n,
        "need_days": need_days,
        "days_remaining": max(0, need_days - n),
        "ready": n >= need_days,
        "first": dates[0].isoformat() if dates else None,
        "last": dates[-1].isoformat() if dates else None,
    }


def coverage_gate(cfg: Any, *, since: _dt.date | None = None) -> dict[str, Any]:
    """§5.4.4 覆盖率闸 (阈值: chaotic>60% 或 mixed+chaotic>80% → 回标定信号)。

    ``since`` 传回标定生效日 → **只统计新语义快照**（旧语义快照混入会把复验带偏）；
    窗口内尚无快照时调用侧应传 None（退化为全史, 至少在窗口成熟前仍能看趋势）。
    """
    cov = _store.compute_coverage(cfg, since=since)
    return {
        **cov,
        "chaotic_max": C.COVERAGE_CHAOTIC_MAX,
        "mixed_max": C.COVERAGE_MIXED_MAX,
    }


def u2_exposure(
    cfg: Any, dates: list[_dt.date], *, max_days: int = EXPOSURE_MAX_DAYS
) -> dict[str, Any]:
    """逐日重算五面 → E/V 两面的 B 型命中率 (分面归因; 快照不含 z_info 故必须重算)。

    ``dates`` 超 ``max_days`` → 只取最近 ``max_days`` 天 (限窗, 并在返回里标注)。
    失败日不计入 ``n_days``/``rate_*`` 分母 (与 u1 同口径), 数量落 ``failed_days``;
    ``sampled_from/to`` = 首末**成功**日 (IC-1, 2026-09-15)。
    """
    picked = sorted(dates)[-max_days:]
    hits = {"E": 0, "V": 0, "none": 0}
    u2_ready = 0
    failed = 0
    ok_days: list[_dt.date] = []
    for d in picked:
        try:
            e = _faces.read_face_e(cfg, d)
            v = _faces.read_face_v(cfg, d)
        except Exception as ex:  # 单日失败跳过 (不因一天异常毁整报告)
            logger.warning("U2 暴露归因: %s 面读取失败 (%r), 跳过该日", d, ex)
            failed += 1
            continue
        ok_days.append(d)
        h = _chaos.u2_boundary_hits({"E": e, "V": v})
        if not h:
            hits["none"] += 1
        for f in ("E", "V"):
            if f in h:
                hits[f] += 1
        if (v.get("z_info") or {}).get("band") is not None:
            u2_ready += 1
    # 分母只数成功读取日 (与 u1_face_completeness 同口径): 失败日既不能算命中,
    # 也不能算分母 —— 否则 rate_any=(n-none)/n 把失败日隐式计成 B 型暴露,
    # U2 终值标定按名义天数而非有效天数定档 (2026-09-15 增量审计 IC-1)。
    n = len(ok_days)
    return {
        "n_days": n,
        "failed_days": failed,
        "sampled_from": ok_days[0].isoformat() if ok_days else None,
        "sampled_to": ok_days[-1].isoformat() if ok_days else None,
        "hit_E": hits["E"],
        "hit_V": hits["V"],
        "no_b_type": hits["none"],
        "rate_E": round(hits["E"] / n, 4) if n else None,
        "rate_V": round(hits["V"] / n, 4) if n else None,
        "rate_any": round((n - hits["none"]) / n, 4) if n else None,
        "v_calibrated_days": u2_ready,
        "note": (
            "B 型 = E 面段界相邻整数对 或 V 面距分位段界在 k×σ 带内 (SPEC §5.4.5); "
            "v_calibrated_days < n_days 说明所跑代码未含回标定 (V 面 z_info 无 band 字段) —— 自检用"
        ),
    }


def u1_face_completeness(
    cfg: Any, dates: list[_dt.date], *, max_days: int = EXPOSURE_MAX_DAYS
) -> dict[str, Any]:
    """U1 面齐度: 逐日参与 H 的面数与 H 取值分布 (面不齐时熵阈值标定无意义)。"""
    from collections import Counter

    picked = sorted(dates)[-max_days:]
    face_n: Counter[int] = Counter()
    h_vals: list[float] = []
    for d in picked:
        try:
            allf = _faces.read_all_faces(cfg, d)
        except Exception as ex:  # 单日失败跳过
            logger.warning("U1 面齐度: %s 读取失败 (%r), 跳过该日", d, ex)
            continue
        stages = {f: (allf.get(f) or {}).get("stage") for f in ("T", "E", "B", "F", "V")}
        face_n[sum(1 for v in stages.values() if v is not None)] += 1
        h_vals.append(_chaos.vote_entropy(stages))
    n = len(h_vals)
    complete = sum(c for k, c in face_n.items() if k >= U1_MIN_FACES)
    return {
        "n_days": n,
        "face_count_hist": {str(k): v for k, v in sorted(face_n.items())},
        "days_with_ge_min_faces": complete,
        "min_faces": U1_MIN_FACES,
        "h_mixed_hits": sum(1 for h in h_vals if h >= C.U1_H_MIXED),
        "h_chaotic_hits": sum(1 for h in h_vals if h >= C.U1_H_CHAOTIC),
        "note": f"面齐（≥{U1_MIN_FACES} 面）前 U1 熵阈值不标定 —— 缺面会让三票分布天然偏高",
    }


def build_calibration_report(
    cfg: Any, *, need_days: int = SHADOW_NEED_DAYS, max_days: int = EXPOSURE_MAX_DAYS
) -> dict[str, Any]:
    """回标定复验报告（只读; 到期前基线口径, 到期后为终值标定输入）。"""
    window = shadow_window(cfg, need_days=need_days)
    dates = _snapshot_dates(cfg)
    # 覆盖率闸按窗口统计 (窗口无快照时退化为全史并在 verdict 里说明)
    cov = coverage_gate(cfg, since=RECALIBRATION_SINCE if window["days"] else None)
    exposure = u2_exposure(cfg, dates, max_days=max_days)
    u1 = u1_face_completeness(cfg, dates, max_days=max_days)
    ready = bool(window["ready"]) and bool(cov.get("n"))
    verdict = (
        "窗口到期: 可据本报告做 U2_V_SIGMA_K 终值标定与覆盖率闸复验 (走 §13 四步审批)"
        if ready
        else f"窗口未到期: 还差 {window['days_remaining']} 个交易日 —— 期间禁据小样本定标"
    )
    return {
        "as_of": None,  # 由调用侧填 (now_cn) —— 便于纯函数化测试
        "window": window,
        "coverage_gate": cov,
        "u2_exposure": exposure,
        "u1_face_completeness": u1,
        "ready": ready,
        "verdict": verdict,
    }


__all__ = [
    "RECALIBRATION_SINCE",
    "SHADOW_NEED_DAYS",
    "shadow_window",
    "coverage_gate",
    "u2_exposure",
    "u1_face_completeness",
    "build_calibration_report",
]
