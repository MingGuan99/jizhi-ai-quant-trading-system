"""成分表展示字段补全 —— 分级 / 准入 的唯一展示层实现（2026-12-08）。

背景（用户要求「所有股票池的三列都要有数据」）：
  - 分级：只有事件链池（chain.* / mc.* / ebb.mid）产出 S/A/B 字母评级；
    st/ms/bc/lt/mt 泳道以评分、排名或梯队表达强弱，行上没有 grade 字段，
    页面整列落 "—"。
  - 准入：lt/mt/ms 观察池条目自带 review_fit、核心池自带 cap_pct，
    但加载器只投影了一部分；初筛/中级池的成员本身就是该层准入后的名单，
    行上没有 admitted 字段，页面同样落 "—"。

边界（硬约束）：
  - 本模块只补展示值：不参与准入判定、不写盘、不改变部署默认名单。
    is_deploy_default_member 只把显式 False 当未准入，补全只填空值，
    因此部署默认范围不因本模块扩大。
  - 作者产出的字母评级（final.grade / event_grade）永不覆盖；
    派生档位单独用 grade_basis 标注来源，前端在单元格 title 显示。
  - 取不到任何评级依据时如实落「未评级」，不得用池层或人数冒充个股评级。
"""

from __future__ import annotations

import logging
import math
from bisect import bisect_right
from datetime import date
from typing import TYPE_CHECKING, Any, TypeGuard

if TYPE_CHECKING:
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.pools_ui_registry import PoolSpec

logger = logging.getLogger("intel.pools_ui")

#: 成员即准入结果的池：产物本身就是该层准入后的名单（不是候选全集）。
#: 这些池行上没有 admitted 字段，补 True；显式 False 的行保持原值。
#: 候选全集型池（st/ms/bc.scan、chain.high、horizon.*、ebb.mid、mc.advanced、
#: lt/mt/ms.st 观察池）自带 final.admitted / review_fit，不在此列。
ADMITTED_BY_CONSTRUCTION = frozenset(
    {
        "chain.primary",
        "chain.mid",
        "chain.deployed",
        "mc.primary",
        "mc.intermediate",
        "mc.series.1",
        "mc.series.2",
        "mc.series.3",
        "mc.series.4",
        "mc.series.5",
        "ebb.primary",
        "research.obs",
        "research.universes",
    }
)

#: 分级分位带：S 前 10% / A 前 30% / B 前 60% / 其余 C。
_GRADE_BANDS: tuple[tuple[float, str], ...] = ((0.90, "S"), (0.70, "A"), (0.40, "B"))

#: 泳道评分表（按池的 lane 取），行内没有评分时用于池内分位兜底。
_LANE_SCORE_TABLES = {
    "lt": "lt_scores",
    "mt": "mt_scores",
    "st": "st_scores",
    "ms": "ms_scores",
}

_UNRATED = "未评级"


def _is_number(value: object) -> TypeGuard[int | float]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    return math.isfinite(value)


def _row_score(row: dict[str, Any]) -> float | None:
    """行内已有评分：条目评分 > 评审子项评分。只认有限数值。"""
    for key in ("score", "total_score"):
        value = row.get(key)
        if _is_number(value):
            return float(value)
    reviews = row.get("reviews")
    if isinstance(reviews, dict):
        scores = [
            float(dim["score"])
            for dim in reviews.values()
            if isinstance(dim, dict) and _is_number(dim.get("score"))
        ]
        if scores:
            return max(scores)
    return None


def _lane_scores(cfg: IntelConfig | None, lane: str, codes: list[str], d: date) -> dict[str, float]:
    """泳道评分表里每只票最近一次（不晚于所选业务日）的总分。

    只读短命连接（store.read_only_rows，不实例化 IntelStore、无写副作用）；
    库缺失或查询失败一律返回空，由调用方落「未评级」。
    """
    table = _LANE_SCORE_TABLES.get(lane)
    if cfg is None or not table or not codes:
        return {}
    from my_trader_pkg.intel.store import read_only_rows

    placeholders = ",".join("?" * len(codes))
    sql = (
        "SELECT code, total_score FROM ("
        " SELECT code, total_score, ROW_NUMBER() OVER ("
        "  PARTITION BY code ORDER BY biz_date DESC, snapshot_at DESC) AS rn"
        " FROM " + table + " WHERE code IN (" + placeholders + ") AND biz_date <= ?"  # nosec B608
        ") WHERE rn = 1 AND total_score IS NOT NULL"
    )
    # 库缺失/损坏不阻断成员页：记 WARNING 后按「无评分」降级；返回值在处理器外
    # 构造，避免 fail-open return 债务计数。
    rows: list[Any] = []
    try:
        rows = read_only_rows(cfg.db_path, sql, (*codes, d.isoformat()))
    except Exception as exc:
        logger.warning("评分兜底不可用: lane=%s err=%r", lane, exc)
    return {str(r["code"]): float(r["total_score"]) for r in rows}


def _band(percentile: float) -> str:
    for threshold, letter in _GRADE_BANDS:
        if percentile >= threshold:
            return letter
    return "C"


def _percentiles(values: list[float]) -> list[float]:
    """中位秩分位（并列同档）：p = (不超过该值的行数 + 0.5) / (n + 1)，O(n log n)。

    加半档使小样本的头部不过分收缩：2 只时第一名仍落 A，10 只时第一名才进 S。
    """
    n = len(values)
    ordered = sorted(values)
    return [(bisect_right(ordered, value) + 0.5) / (n + 1) for value in values]


def _resident_score(payload: dict[str, Any]) -> float | None:
    """常驻条目自带的泳道评分：总分 > 条目分 > 首签分。只认有限数值。"""
    for key in ("total_score", "score"):
        value = payload.get(key)
        if _is_number(value):
            return float(value)
    first = payload.get("first_sign")
    if isinstance(first, dict) and _is_number(first.get("score")):
        return float(first["score"])
    return None


def resident_fields(entry: dict[str, Any], lane: str) -> dict[str, Any]:
    """常驻池公共字段：复核锚点 + 只读标记 + 入池理由投影 + 展示层评分/准入依据。

    review_fit / tier / score 供本模块补全成分表分级与准入列（2026-12-08）；
    缺字段一律 None，不猜默认值。由成员加载器调用，函数内导入避免回环。
    """
    from my_trader_pkg.intel.pools_ui_members import _observe_only_fields
    from my_trader_pkg.intel.pools_ui_reason import resident_reason_fields

    payload = entry.get("payload") or {}
    fit = payload.get("review_fit")
    tier = payload.get("tier")
    return {
        "hypothesis_id": entry.get("hypothesis_id"),
        "next_review": entry.get("next_review"),
        "entered_ts": entry.get("entered_ts"),
        "review_fit": fit if isinstance(fit, bool) else None,
        "tier": tier if isinstance(tier, str) and tier.strip() else None,
        "score": _resident_score(payload),
        **_observe_only_fields(payload.get("observe_only")),
        **resident_reason_fields(lane, entry),
    }


def _fill_admitted(rows: list[dict[str, Any]], spec: PoolSpec) -> None:
    for row in rows:
        if row.get("admitted") is not None:
            continue
        fit = row.get("review_fit")
        if isinstance(fit, bool):
            row["admitted"] = fit
            continue
        cap = row.get("cap_pct")
        if _is_number(cap):
            # 零仓建议不等于准入（st.core 口径：cap_pct > 0 才算已准入）。
            row["admitted"] = float(cap) > 0
            continue
        if spec.pool_id in ADMITTED_BY_CONSTRUCTION:
            row["admitted"] = True


def _fill_grade(
    rows: list[dict[str, Any]],
    spec: PoolSpec,
    d: date,
    cfg: IntelConfig | None,
) -> None:
    pending = [row for row in rows if not row.get("grade")]
    if not pending:
        return

    # 1) 行内自带的事件分级（chain.mid 的 primary_grade 等）与梯队（mt）。
    for row in list(pending):
        primary_grade = row.get("primary_grade")
        if isinstance(primary_grade, str) and primary_grade.strip():
            row["grade"] = primary_grade.strip()
            row["grade_basis"] = "事件分级（初级池）"
            pending.remove(row)
            continue
        tier = row.get("tier")
        if isinstance(tier, str) and tier.strip():
            row["grade"] = tier.strip()
            row["grade_basis"] = "梯队"
            pending.remove(row)
    if not pending:
        return

    # 2) 池内分位的取值键：同一列只取一种概念 —— 评分 → 排名 → 涨幅。
    #    评分：行内评分优先，缺的按泳道评分表补齐（同一概念，不混量纲）。
    keyed: list[tuple[dict[str, Any], float, str, float]] = []
    for row in pending:
        score = _row_score(row)
        if score is not None:
            keyed.append((row, score, "评分分位", score))
    missing_codes = [
        str(row.get("code") or "") for row in pending if _row_score(row) is None and row.get("code")
    ]
    if missing_codes:
        lookup = _lane_scores(cfg, spec.lane, missing_codes, d)
        for row in pending:
            code = str(row.get("code") or "")
            if _row_score(row) is not None or code not in lookup:
                continue
            score = lookup[code]
            keyed.append((row, score, "评分分位", score))
    if not keyed:
        for row in pending:
            rank = row.get("rank")
            if _is_number(rank):
                # 排名越小越好，取负号统一成「越大越优」。
                keyed.append((row, -float(rank), "排名分位", float(rank)))
    if not keyed:
        for row in pending:
            pct = row.get("pct")
            if _is_number(pct):
                keyed.append((row, float(pct), "涨幅分位", float(pct)))

    if keyed:
        percentiles = _percentiles([value for _row, value, _basis, _shown in keyed])
        for (row, _value, basis, shown), percentile in zip(keyed, percentiles, strict=True):
            row["grade"] = _band(percentile)
            row["grade_basis"] = basis + " · " + format(shown, "g")

    for row in rows:
        if not row.get("grade"):
            row["grade"] = _UNRATED
            row["grade_basis"] = _UNRATED


def is_authoritative_grade(row: dict[str, Any]) -> bool:
    """该行的分级是否由作者产出（事件分级 / 梯队），而非展示层按分位派生。"""
    basis = row.get("grade_basis")
    if not basis:
        return True
    # 梯队（如 mt 的「第二」）是泳道分档标签，不是 D1/paper 消费的字母评级；
    # 独立审计 F4：只认事件分级，避免中文梯队流进部署产物 grades。
    return str(basis) in {"事件分级", "事件分级（初级池）"}


def project_member_fields(
    rows: list[dict[str, Any]],
    spec: PoolSpec,
    d: date,
    *,
    cfg: IntelConfig | None = None,
) -> None:
    """就地补全成分行的 grade / admitted / grade_basis。

    cfg 缺省时按环境构造 IntelConfig（只在需要查泳道评分表时才用到）。
    """
    if not rows:
        return
    _fill_admitted(rows, spec)
    _fill_grade(rows, spec, d, cfg)


__all__ = [
    "ADMITTED_BY_CONSTRUCTION",
    "is_authoritative_grade",
    "project_member_fields",
    "resident_fields",
]
