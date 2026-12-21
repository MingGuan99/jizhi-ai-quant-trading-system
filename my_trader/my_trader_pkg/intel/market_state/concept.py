"""MSAS 概念层 (M3 正式层) —— SPEC docs/市场状态自适应系统_SPEC_20260910.md §6.4.

概念温度 = 题材五态 × 题材内涨停生态 × 题材指数动量（SPEC §6.4 三要素）。三者的
**派生权威在 `intel/theme_stage`**（ms 批 16:25 落 `data/intel/theme_stage/stage_*.json`），
本模块只读该工件做聚合与排名 —— 零新增行情读取、零重算（权威源唯一，SPEC §5.1 纪律）。

温度合成（等权初版，标定域；SPEC §6.1 缺失语义逐项登记）::

    五态分   = ms/scoring 的 THEME_STAGE_SCORE（启动 .5 / 发酵 .8 / 高潮 .6 / 退潮 .2 / 冰点 .1）
              —— **复用评分侧同一张表**（单一权威，禁另立一套五态分值）
    生态强度 = 该题材当日涨停家数的**横截面分位**（0-1）
    动量强度 = 该题材成员等权 5 日动量的**横截面分位**（0-1）
    概念温度 = (0.5×五态分 + 0.3×生态分位 + 0.2×动量分位) × 10  → [0,10]

三要素任一缺失 → 该要素按缺失跳过并**按可用权重重归**（与评分侧 `_sub_weighted` 同
纪律）；三要素全缺 → 温度 = None（不硬塞档）。

**温度与五态的分工（勿误读为冗余）**：温度是**多角度热度合成**（连续量, 供排行/轮动
研究）；五态是**周期位置分类**（离散档, 供节奏评分）。故五态为 None（模糊带）的题材
仍可能因高涨停/强动量进入温度榜首 —— 两者在载荷中**并列输出**（`stage` 与
`temperature`），消费侧按用途各取所需，不互相替代。

诚实边界（与 M2 同纪律）：
- 工件缺失（当日 ms 批未跑/生态缺数据）→ ``status=insufficient``，不产温度（禁当 0）；
- 横截面分位不需要历史基线（当日可出）；**时序温度分位待基线积累**（登记 `baseline_n`）；
- 落 ``market_state/layers/concept_YYYYMMDD.json`` 全题材明细（研究侧读，该序列即未来标定基线）。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.num_utils import to_finite_float
from my_trader_pkg.intel.market_state import constants as C
from my_trader_pkg.intel.theme_stage import STAGES
from my_trader_pkg.intel.theme_stage import artifact_path as stage_artifact_path

logger = logging.getLogger("intel.market_state.concept")

# 三要素权重（等权初版 → 标定域；SPEC §6.1/M3 标定后按 IC 定权重）
W_STAGE = 0.5
W_ECOLOGY = 0.3
W_MOMENTUM = 0.2


def concept_artifact_path(cfg: Any, biz_date: _dt.date) -> Path:
    return Path(cfg.market_state_dir) / "layers" / f"concept_{biz_date.strftime('%Y%m%d')}.json"


def _stage_scores() -> dict[str, float]:
    """五态→分值表 (复用评分侧同一权威表; 导入失败 → 空表, 温度诚实 None)。"""
    try:
        from my_trader_pkg.intel.ms.scoring import THEME_STAGE_SCORE

        return dict(THEME_STAGE_SCORE)
    except Exception as e:  # 评分模块不可用 → 不另立一套分值 (宁缺勿双实现)
        logger.warning("五态分值表装载失败 (温度诚实 None): %r", e)
        return {}


def _rank_map(values: dict[str, float]) -> dict[str, float]:
    """横截面分位 (0-1, ≤ 计数占比); 无信息量截面 → 空 (调用侧按缺失跳过)。

    审计 2026-09-12 · TH-B5-01: 退化为**空集 / 单元素 / 全同值**的截面不含
    横截面信息 —— 原实现按「≤ 计数占比」会给出满格 1.0（全 lu=0 时每个题材
    的「生态强度」都是最高档, 与冰点语义相反, 且直接抬高温度榜）。此处与
    `theme_stage.theme_amount_share_pct`「单元素横截面分位恒 100, 无信息量,
    禁伪造」同纪律: 返回空 dict 让调用侧按**缺失**处理（按可用权重重归）。
    """
    if not values:
        return {}
    vals = list(values.values())
    n = len(vals)
    if n < 2 or all(v == vals[0] for v in vals):
        return {}
    return {k: sum(1 for v in vals if v <= x) / n for k, x in values.items()}


def concept_daily_metrics(
    cfg: Any, biz_date: _dt.date, *, top_n: int = C.INDUSTRY_TOP_N
) -> dict[str, Any]:
    """M3 概念层日频装配: 读 theme_stage 工件 → 全题材概念温度 + 热力图排行。

    返回状态 dict 进状态快照 ``layers.concept``（``temperature_rank`` / ``stage_n``
    等 M3 字段; legacy ``top`` / ``intensity_note`` 键已于 2026-09-13 随死代码清除）。
    """
    path = stage_artifact_path(cfg, biz_date)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.debug("题材五态工件不可读 (%s): %r", path.name, e)
        return {
            "status": "insufficient",
            "note": f"题材五态工件缺失 ({path.name}) —— 当日 ms 批未跑或涨停生态缺数据",
            "calibration": "uncalibrated",
        }

    if not isinstance(payload, dict):
        logger.debug("题材五态工件结构非法 (%s): 根非 dict", path.name)
        return {
            "status": "insufficient",
            "note": f"题材五态工件结构非法 ({path.name}) —— 根非对象",
            "calibration": "uncalibrated",
        }
    if payload.get("date") != biz_date.isoformat():
        return {
            "status": "insufficient",
            "note": f"题材五态工件业务日不符或缺失 ({path.name})",
            "calibration": "uncalibrated",
        }
    raw_stages = payload.get("stages")
    raw_inputs = payload.get("inputs")
    if (raw_stages is not None and not isinstance(raw_stages, dict)) or (
        raw_inputs is not None and not isinstance(raw_inputs, dict)
    ):
        logger.debug("题材五态工件结构非法 (%s): stages/inputs 非 dict", path.name)
        return {
            "status": "insufficient",
            "note": f"题材五态工件结构非法 ({path.name}) —— 内层非对象",
            "calibration": "uncalibrated",
        }
    stages: dict[str, str | None] = raw_stages or {}
    # 逐题材子输入只收 dict 表 (结构损坏的条目丢弃并留痕, 不编造读数)
    inputs: dict[str, dict[str, Any]] = {
        str(t): v for t, v in (raw_inputs or {}).items() if isinstance(v, dict)
    }
    dropped = len(raw_inputs or {}) - len(inputs)
    if dropped:
        logger.debug("题材五态工件 inputs 有 %d 个非 dict 条目已丢弃 (%s)", dropped, path.name)
    if not stages:
        return {"status": "insufficient", "note": "题材五态工件为空", "calibration": "uncalibrated"}

    score_of = _stage_scores()
    # 叶值同样走数值归一单一权威（非法/非有限/超大整数/字符串数字/bool → 缺测）。
    # 2026-09-14 同型收口: 原写法 ``float(v.get("lu") or 0)`` 会把 "9"/True 静默
    # 当数字、把 10**400 抛 OverflowError; ``mom5`` 的 isinstance 判型还放行 bool。
    lu_vals: dict[str, float] = {}
    mom_vals: dict[str, float] = {}
    for t, v in inputs.items():
        lu = to_finite_float(v.get("lu"))
        if lu is not None:
            lu_vals[t] = lu
        mom = to_finite_float(v.get("mom5"))
        if mom is not None:
            mom_vals[t] = mom
    lu_rank = _rank_map(lu_vals)
    mom_rank = _rank_map(mom_vals)

    rows: dict[str, dict[str, Any]] = {}
    for theme, stage in stages.items():
        parts: list[tuple[float, float]] = []
        if stage is not None and stage in score_of:
            parts.append((score_of[stage], W_STAGE))
        if theme in lu_rank:
            parts.append((lu_rank[theme], W_ECOLOGY))
        if theme in mom_rank:
            parts.append((mom_rank[theme], W_MOMENTUM))
        temperature: float | None = None
        if parts:
            wsum = sum(w for _, w in parts)
            temperature = round(10.0 * sum(v * w for v, w in parts) / wsum, 4)
        rows[theme] = {
            "theme_id": theme,
            "stage": stage,
            "lu": (inputs.get(theme) or {}).get("lu"),
            "max_board": (inputs.get(theme) or {}).get("max_board"),
            "mom5": (inputs.get(theme) or {}).get("mom5"),
            "temperature": temperature,
            "status": "ok" if temperature is not None else "no_data",
        }

    ranked = sorted(
        ({"theme_id": t, **v} for t, v in rows.items() if v["temperature"] is not None),
        key=lambda r: (-float(r["temperature"]), str(r["theme_id"])),
    )
    stage_n = {s: sum(1 for v in stages.values() if v == s) for s in STAGES}
    n_unclassified = sum(1 for v in stages.values() if v is None)

    artifact = {
        "date": biz_date.isoformat(),
        "schema_version": C.SCHEMA_VERSION,
        "calibration": "uncalibrated",
        "source": "theme_stage artifact (五态+子输入)",
        "weights": {"stage": W_STAGE, "ecology": W_ECOLOGY, "momentum": W_MOMENTUM},
        "n_themes": len(stages),
        "stage_n": stage_n,
        "n_unclassified": n_unclassified,
        "n_with_temperature": len(ranked),
        # 跳过/缺测计数落产物 (2026-09-14): 「结构损坏被丢弃」与「本就无子输入」
        # 在读数上可判别 —— 不留静默降级面
        "n_inputs_dropped": dropped,
        "n_lu_missing": len([t for t in stages if t not in lu_vals]),
        "n_mom5_missing": len([t for t in stages if t not in mom_vals]),
        "rows": rows,
    }
    art = concept_artifact_path(cfg, biz_date)
    try:
        art.parent.mkdir(parents=True, exist_ok=True)
        atomic_write_json(art, artifact)
    except OSError as e:
        logger.warning("概念层明细落盘失败 (%s): %s", art.name, str(e)[:120])
        return {
            "status": "error",
            "note": f"概念层明细落盘失败 ({art.name}): {str(e)[:120]}",
            "calibration": "uncalibrated",
        }

    return {
        "status": "ok",
        "calibration": "uncalibrated",
        "note": "概念温度 = 五态×0.5 + 涨停生态分位×0.3 + 动量分位×0.2 (横截面初版, 标定 pending)",
        "n_themes": len(stages),
        "stage_n": stage_n,
        "n_unclassified": n_unclassified,
        "n_with_temperature": len(ranked),
        "n_inputs_dropped": dropped,
        "n_lu_missing": len([t for t in stages if t not in lu_vals]),
        "n_mom5_missing": len([t for t in stages if t not in mom_vals]),
        "temperature_rank": ranked[:top_n],
        "temperature": {
            "status": "uncalibrated",
            "note": "横截面温度已出; 时序分位/区分度报告待历史积累 (SPEC §9)",
        },
        "gaps": [
            "拥挤度/生态占比为当日横截面分位 (时序分位待 250 日基线)",
            "五态阈值与三要素权重为标定域初值 (SPEC §13 四步审批)",
        ],
        "artifact": f"layers/{art.name}",
    }


__all__ = ["concept_daily_metrics", "concept_artifact_path"]
