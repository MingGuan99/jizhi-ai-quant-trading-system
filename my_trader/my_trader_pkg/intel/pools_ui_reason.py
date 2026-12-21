"""股票池入池理由投影 —— 简要理由 + 详细依据（只读、可回放、不臆造）.

用户裁决（2026-12-08）：所有股票池的入池理由都要简要写出；详情面板给出详细依据，
作为人工决策参考。本模块只消费条目自身已落盘的评审 / 研究字段，缺证据时返回空，
由前端保留既有兜底文案，不生成无来源的结论。

数据源（按泳道）::

    bc_scan   reviews.bc_scan   分型 / 形态 / 评分 / 轨道 / 行业 / 数据缺口
    st_scan   reviews.st_scan   分型 / 五维评分 / 封板 / 数据缺口
    ms_scan   reviews.ms_scan   路径 / 连板 / 评分 / 数据缺口
    lt_scan   reviews.lt_scan   五因子 / 路径 / 数据缺口
    mt_scan   reviews.mt_scan   五因子 / 路径 / 数据缺口
    st_core   reviews.st_core   分型 / 仓位 / 破位 / 说明
    bc_watch  payload.research  研究决策 / 六维理由 / 计划 / 历史对标
    bc_review 行内字段          论证 / 驱动 / 失效条件 / 退出计划
    其余常驻   payload 字段      review_fit / play_type / total_score / cap_pct / ...

只读约束：本模块是纯函数，不做 I/O、不写库、不改动交易入口。
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

from my_trader_pkg.adapters.common.safe_parse import safe_float

#: 简要理由上限（表格列与 CSV 共用；超出由 UI 截断）。
REASON_SUMMARY_MAX = 160
#: 详情最多条数（防止大池响应膨胀；证据优先级已按泳道排好）。
REASON_DETAIL_MAX = 10
_DETAIL_VALUE_MAX = 180

_PLAY_LABELS: dict[str, str] = {
    "low_suck": "低吸潜伏",
    "pullback": "断板回踩",
    "open_board": "一字开板",
    "sideways_gap": "横盘断档",
    "rub_line": "揉搓线",
    "n_shape": "N字",
    "tail_reversal": "尾盘反包",
    "tail": "尾盘",
    "broken_board": "断板",
    "other": "其他",
}
_TRACK_LABELS: dict[str, str] = {"track1": "一轨", "track2": "观察轨"}
_PATH_LABELS: dict[str, str] = {
    "unclassified": "未分类",
    "board_leader": "板块龙头",
    "trend_surge": "趋势加速",
    "event_pulse": "事件脉冲",
}
_BUCKET_LABELS: dict[str, str] = {"large": "大额", "mid": "中额", "small": "小额"}
_MS_PATH_LABELS = _PATH_LABELS
_DIM_LABELS: dict[str, str] = {
    "growth": "成长",
    "quality": "质量",
    "industry": "行业",
    "valuation": "估值",
    "position": "位置",
    "momentum": "动量",
    "earnings": "业绩",
    "catalyst": "催化",
    "flow": "资金",
    "emotion": "情绪",
    "theme": "题材",
    "leader": "龙头",
    "capital": "资金",
    "rhythm": "节奏",
    "identity": "辨识度",
    "purity": "受益纯度",
    "landmine": "排雷",
    "technical": "技术面",
    "sentiment": "情绪",
    "horizon": "持有期",
    "risk": "风控",
}
_FOUR_Q_LABELS: dict[str, str] = {
    "novelty": "新颖度",
    "fermentation": "发酵度",
    "breadth": "受益广度",
    "risk": "兑现风险",
}
_RESEARCH_DIM_ORDER = ("identity", "pattern", "theme", "env", "risk", "bonus")
_RESEARCH_DIM_LABELS: dict[str, str] = {
    "identity": "辨识度",
    "pattern": "形态",
    "theme": "题材",
    "env": "环境",
    "risk": "风险",
    "bonus": "加分",
}
_RESEARCH_STATE_LABELS: dict[str, str] = {
    "pass": "通过",  # nosec B105 —— 研究状态标签键（pass/fail），非凭据
    "fail": "未过",
    "failed": "未过",
    "insufficient": "证据不足",
}
_RESEARCH_DECISION_LABELS: dict[str, str] = {
    "watch_admit": "研究准入",
    "watch_pending": "研究待定",
    "watch_reject": "研究否决",
    "reject": "研究否决",
    "pending": "研究待定",
    "approve": "研究通过",
}


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _text(value: Any, limit: int = _DETAIL_VALUE_MAX) -> str:
    if value is None or isinstance(value, bool):
        return ""
    if isinstance(value, (Mapping, list, tuple)):
        return ""
    text = str(value).strip()
    return text[:limit]


def _texts(value: Any, limit: int = 60) -> list[str]:
    if not isinstance(value, (list, tuple)):
        return []
    out: list[str] = []
    for item in value:
        text = _text(item, limit)
        if text:
            out.append(text)
    return out


def _number(value: Any) -> float | None:
    # 复用 safe_parse.safe_float（唯一权威：None/bool/NaN/Inf/溢出都回 default），
    # 不在此另写 try/except fail-open —— 质量棘轮 code_debt_fail_open_returns 对新增
    # 文件零容忍（2026-12-08 L3 现场红）。
    num = safe_float(value, default=math.nan)
    return num if math.isfinite(num) else None


def _num_text(value: Any, digits: int = 2) -> str:
    num = _number(value)
    if num is None:
        return ""
    text = f"{num:.{digits}f}"
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text


def _money_text(value: Any) -> str:
    num = _number(value)
    if num is None:
        return ""
    if abs(num) >= 1e8:
        return f"{_num_text(num / 1e8, 2)}亿"
    if abs(num) >= 1e4:
        return f"{_num_text(num / 1e4, 1)}万"
    return _num_text(num, 0)


def _clock_text(value: Any) -> str:
    raw = _text(value, 16)
    if len(raw) == 6 and raw.isdigit():
        return f"{raw[:2]}:{raw[2:4]}:{raw[4:]}"
    return raw


def _item(label: str, value: str) -> dict[str, str] | None:
    text = value.strip()
    if not text:
        return None
    return {"label": label, "value": text[:_DETAIL_VALUE_MAX]}


def _finish(parts: list[str], items: list[dict[str, str] | None]) -> dict[str, Any]:
    summary = " · ".join(part for part in parts if part)
    detail = [item for item in items if item is not None][:REASON_DETAIL_MAX]
    return {"summary": summary[:REASON_SUMMARY_MAX], "detail": detail}


def _admission_text(final: Mapping[str, Any]) -> str:
    admitted = final.get("admitted")
    if admitted is True:
        return "准入"
    if admitted is False:
        return "未准入"
    return "准入未定"


def _review_text(final: Mapping[str, Any]) -> str:
    if final.get("needs_review") is True:
        return "待复核"
    return ""


def _join(*parts: str) -> str:
    return " · ".join(part for part in parts if part)


def _bc_play_text(play: str, state: str, hits: list[str]) -> str:
    label = _PLAY_LABELS.get(play, play)
    if play == "low_suck" and state == "none":
        return "低吸兜底（无形态）"
    if state == "hit" and hits:
        return f"{label}形态"
    if state == "all_unverifiable":
        return f"{label}（形态不可判）" if label else "形态不可判"
    return label


def _bc_scan_reason(
    entry: Mapping[str, Any],
    final: Mapping[str, Any],
    review: Mapping[str, Any],
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    del payload
    play = _text(review.get("play_type") or final.get("play_type"), 24)
    state = _text(review.get("pattern_state") or final.get("pattern_state"), 24)
    hits = _texts(review.get("pattern_hits"))
    unver = _texts(review.get("pattern_unverifiable"))
    track = _text(review.get("track") or final.get("track"), 16)
    score = _number(review.get("score"))
    if score is None:
        score = _number(final.get("score"))
    board = _number(review.get("board_count"))
    board_n = int(board) if board is not None and board > 0 else 0
    industry = _text(review.get("industry"), 40)
    play_text = _bc_play_text(play, state, hits)

    score_text = f"分{_num_text(score, 3)}" if score is not None else ""
    board_text = f"{board_n}板" if board_n else ""
    track_text = _TRACK_LABELS.get(track, track)
    summary = [play_text, score_text, track_text, board_text]

    items: list[dict[str, str] | None] = []
    pattern_bits = [play_text]
    if hits:
        pattern_bits.append(f"命中 {'、'.join(hits)}")
    if unver:
        pattern_bits.append(f"不可判 {'、'.join(unver)}")
    items.append(_item("分型", "；".join(bit for bit in pattern_bits if bit)))

    score_bits = [f"综合 {_num_text(score, 3)}"] if score is not None else []
    for label, key in (("识别", "recog_score"), ("形态", "pattern_score"), ("加成", "bonus_score")):
        value = _num_text(review.get(key), 3)
        if value:
            score_bits.append(f"{label} {value}")
    items.append(_item("评分", " · ".join(score_bits)))

    track_bits = []
    if track_text:
        track_bits.append(track_text)
    if final.get("yield_to_st") is True:
        track_bits.append("让位于 ST")
    coeff = _num_text(final.get("position_coeff"), 2)
    if coeff:
        track_bits.append(f"仓位系数 {coeff}")
    items.append(_item("轨道", " · ".join(track_bits)))

    structure_bits = []
    if industry:
        structure_bits.append(f"行业 {industry}")
    if board_text:
        structure_bits.append(f"连板 {board_n}")
    turnover = _mapping(review.get("top_turnover"))
    if turnover.get("value") is not None:
        amount = _money_text(turnover.get("value"))
        bucket = _text(turnover.get("bucket"), 16)
        bucket = _BUCKET_LABELS.get(bucket, bucket)
        structure_bits.append(f"成交额 {amount}" + (f"（{bucket}）" if bucket else ""))
    items.append(_item("结构", " · ".join(structure_bits)))

    missing = _texts(review.get("missing"), 40)
    notes = _text(final.get("notes"), 100)
    gap_bits = list(missing)
    if notes:
        gap_bits.append(notes)
    items.append(_item("数据缺口", "；".join(gap_bits) or "无"))

    final_bits = [_admission_text(final)]
    if _review_text(final):
        final_bits.append(_review_text(final))
    if final.get("position_cap"):
        final_bits.append(f"仓位 {_text(final.get('position_cap'), 24)}")
    items.append(_item("终审", " · ".join(final_bits)))
    return _finish(summary, items)


def _st_scan_reason(
    entry: Mapping[str, Any],
    final: Mapping[str, Any],
    review: Mapping[str, Any],
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    del entry, payload
    play = _text(review.get("play_type"), 24)
    score = _number(review.get("score"))
    dims = _mapping(review.get("dims"))
    industry = _text(review.get("industry"), 40)
    board = _number(review.get("board_count"))
    notes = _text(final.get("notes"), 100)

    score_text = f"总分 {_num_text(score, 2)}" if score is not None else ""
    head_dims = []
    for key in ("emotion", "theme"):
        value = _num_text(dims.get(key), 1)
        if value:
            head_dims.append(f"{_DIM_LABELS[key]} {value}")
    summary = [play, score_text, " / ".join(head_dims), notes]

    items: list[dict[str, str] | None] = []
    play_bits = [play]
    if board is not None and board > 0:
        play_bits.append(f"连板 {int(board)}")
    if industry:
        play_bits.append(f"行业 {industry}")
    items.append(_item("分型", " · ".join(bit for bit in play_bits if bit)))

    score_bits = []
    if score is not None:
        score_bits.append(f"总分 {_num_text(score, 2)}")
    dim_bits = []
    for key in ("emotion", "theme", "leader", "capital", "position"):
        value = _num_text(dims.get(key), 1)
        if value:
            dim_bits.append(f"{_DIM_LABELS[key]} {value}")
    if dim_bits:
        score_bits.append("、".join(dim_bits))
    score_value = score_bits[0] if score_bits else ""
    if len(score_bits) > 1:
        score_value = f"{score_bits[0]}（{score_bits[1]}）"
    items.append(_item("评分", score_value))

    seal = _money_text(review.get("seal_amount"))
    seal_bits = []
    if seal:
        seal_bits.append(f"封单 {seal}")
    first_seal = _clock_text(review.get("first_seal"))
    if first_seal:
        seal_bits.append(f"首封 {first_seal}")
    break_times = _number(review.get("break_times"))
    if break_times is not None:
        seal_bits.append(f"开板 {int(break_times)} 次")
    turnover = _num_text(review.get("turnover"), 2)
    if turnover:
        seal_bits.append(f"换手 {turnover}%")
    items.append(_item("封板", "；".join(seal_bits)))

    missing = _texts(review.get("missing"), 40)
    gap_bits = list(missing)
    if notes:
        gap_bits.append(notes)
    items.append(_item("数据缺口", "；".join(gap_bits) or "无"))

    final_bits = [_admission_text(final)]
    if _review_text(final):
        final_bits.append(_review_text(final))
    items.append(_item("终审", " · ".join(final_bits)))
    return _finish(summary, items)


def _ms_scan_reason(
    entry: Mapping[str, Any],
    final: Mapping[str, Any],
    review: Mapping[str, Any],
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    del entry, payload
    path_type = _text(review.get("path_type"), 24)
    path_label = _MS_PATH_LABELS.get(path_type, path_type)
    score = _number(review.get("score"))
    board = _number(review.get("board_count"))
    board_n = int(board) if board is not None and board > 0 else 0
    limit_up = review.get("is_limit_up") is True
    limit_pct = _number(review.get("limit_pct"))
    notes = _text(final.get("notes"), 100)

    board_text = f"{board_n}板" if board_n else ""
    score_text = f"分{_num_text(score, 3)}" if score is not None else ""
    summary = [path_label, board_text, score_text, notes]

    items: list[dict[str, str] | None] = []
    path_value = path_label
    if path_type and path_label != path_type:
        path_value = f"{path_label}（{path_type}）"
    items.append(_item("路径", path_value))
    shape_bits = []
    if board_text:
        shape_bits.append(f"连板 {board_n}")
    shape_bits.append("涨停" if limit_up else "未涨停")
    if limit_up and limit_pct is not None:
        shape_bits.append(f"涨停幅度 {_num_text(limit_pct * 100, 1)}%")
    items.append(_item("形态", "；".join(shape_bits)))
    items.append(_item("评分", f"综合 {_num_text(score, 3)}" if score is not None else ""))
    items.append(_item("数据缺口", "；".join(_texts(review.get("missing"), 40)) or "无"))
    final_bits = [_admission_text(final)]
    if _review_text(final):
        final_bits.append(_review_text(final))
    items.append(_item("终审", " · ".join(final_bits)))
    return _finish(summary, items)


def _ms_trend_reason(
    entry: Mapping[str, Any],
    final: Mapping[str, Any],
    review: Mapping[str, Any],
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    del entry, payload
    score = _number(review.get("score"))
    dims = _mapping(review.get("dims"))
    path_type = _text(review.get("path_type"), 24)
    path_label = _PATH_LABELS.get(path_type, path_type)
    summary_dims = []
    for key in ("momentum", "catalyst"):
        value = _num_text(dims.get(key), 2)
        if value:
            summary_dims.append(f"{_DIM_LABELS[key]} {value}")
    summary = [
        path_label,
        f"分{_num_text(score, 3)}" if score is not None else "",
        " · ".join(summary_dims),
    ]
    factor_bits = []
    for key in ("rhythm", "identity", "momentum", "catalyst", "flow"):
        value = _num_text(dims.get(key), 2)
        factor_bits.append(f"{_DIM_LABELS[key]} {value or '未提供'}")
    items = [
        _item("路径", path_label),
        _item("因子", " / ".join(factor_bits)),
        _item("评分", f"综合 {_num_text(score, 3)}" if score is not None else ""),
        _item("数据缺口", "；".join(_texts(review.get("missing"), 40)) or "无"),
        _item(
            "终审", " · ".join(bit for bit in (_admission_text(final), _review_text(final)) if bit)
        ),
    ]
    return _finish(summary, items)


def _lt_scan_reason(
    entry: Mapping[str, Any],
    final: Mapping[str, Any],
    review: Mapping[str, Any],
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    del entry, payload
    score = _number(review.get("score"))
    dims = _mapping(review.get("dims"))
    path_type = _text(review.get("path_type"), 24)
    summary_dims = []
    for key in ("growth", "quality", "valuation", "position"):
        value = _num_text(dims.get(key), 2)
        if value:
            summary_dims.append(f"{_DIM_LABELS[key]} {value}")
    summary = [" · ".join(summary_dims), f"分{_num_text(score, 3)}" if score is not None else ""]

    items: list[dict[str, str] | None] = []
    factor_bits = []
    for key in ("growth", "quality", "industry", "valuation", "position"):
        value = _num_text(dims.get(key), 2)
        factor_bits.append(f"{_DIM_LABELS[key]} {value or '未提供'}")
    items.append(_item("因子", " / ".join(factor_bits)))
    items.append(_item("评分", f"综合 {_num_text(score, 3)}" if score is not None else ""))
    items.append(_item("路径", _PATH_LABELS.get(path_type, path_type)))
    items.append(_item("数据缺口", "；".join(_texts(review.get("missing"), 40)) or "无"))
    final_bits = [_admission_text(final)]
    if _review_text(final):
        final_bits.append(_review_text(final))
    items.append(_item("终审", " · ".join(final_bits)))
    return _finish(summary, items)


def _mt_scan_reason(
    entry: Mapping[str, Any],
    final: Mapping[str, Any],
    review: Mapping[str, Any],
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    del entry, payload
    score = _number(review.get("score"))
    dims = _mapping(review.get("dims"))
    path_type = _text(review.get("path_type"), 24)
    summary_dims = []
    for key in ("momentum", "earnings", "catalyst"):
        value = _num_text(dims.get(key), 2)
        if value:
            summary_dims.append(f"{_DIM_LABELS[key]} {value}")
    summary = [" · ".join(summary_dims), f"分{_num_text(score, 3)}" if score is not None else ""]

    items: list[dict[str, str] | None] = []
    factor_bits = []
    for key in ("momentum", "earnings", "catalyst", "valuation", "flow"):
        value = _num_text(dims.get(key), 2)
        factor_bits.append(f"{_DIM_LABELS[key]} {value or '未提供'}")
    items.append(_item("因子", " / ".join(factor_bits)))
    items.append(_item("评分", f"综合 {_num_text(score, 3)}" if score is not None else ""))
    items.append(_item("路径", _PATH_LABELS.get(path_type, path_type)))
    items.append(_item("数据缺口", "；".join(_texts(review.get("missing"), 40)) or "无"))
    final_bits = [_admission_text(final)]
    if _review_text(final):
        final_bits.append(_review_text(final))
    items.append(_item("终审", " · ".join(final_bits)))
    return _finish(summary, items)


def _st_core_reason(
    entry: Mapping[str, Any],
    final: Mapping[str, Any],
    review: Mapping[str, Any],
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    del entry, payload
    play = _text(review.get("play_type"), 24)
    cap_pct = _number(review.get("cap_pct"))
    notes = _text(review.get("notes") or final.get("notes"), 100)
    chase = review.get("chase") is True
    break_pct = _num_text(review.get("break_pct"), 1)
    summary = [play, f"仓位 {_num_text(cap_pct, 1)}%" if cap_pct is not None else "", notes]

    items = [
        _item("分型", play),
        _item("仓位", f"建议上限 {_num_text(cap_pct, 1)}%" if cap_pct is not None else ""),
        _item("纪律", "追涨类" if chase else ""),
        _item("破位线", f"-{break_pct}%" if break_pct else ""),
        _item("说明", notes),
        _item(
            "终审", " · ".join(bit for bit in (_admission_text(final), _review_text(final)) if bit)
        ),
    ]
    return _finish(summary, items)


def _generic_scan_reason(
    entry: Mapping[str, Any],
    final: Mapping[str, Any],
    reviews: Mapping[str, Any],
) -> dict[str, Any]:
    items: list[dict[str, str] | None] = []
    summary_bits: list[str] = []
    for name, raw_dim in reviews.items():
        dim = _mapping(raw_dim)
        if not dim:
            continue
        bits = []
        if dim.get("pass") is True:
            bits.append("通过")
        elif dim.get("pass") is False:
            bits.append("未过")
        score = _num_text(dim.get("score"), 3)
        if score:
            bits.append(f"分 {score}")
        notes = _text(dim.get("notes"), 80)
        if notes:
            bits.append(notes)
        label = _DIM_LABELS.get(str(name), str(name))
        value = " · ".join(bits)
        if value:
            summary_bits.append(f"{label} {value}")
            items.append(_item(label, value))

    agent_reason = _text(entry.get("agent_reason"), 120)
    agent_score = _num_text(entry.get("agent_score"), 3)
    if agent_reason:
        items.append(_item("评审理由", agent_reason))
    if agent_score:
        items.append(_item("评审分", agent_score))
    veto_reason = _text(entry.get("veto_reason"), 80)
    if veto_reason:
        items.append(_item("否决原因", veto_reason))

    four_q = _mapping(entry.get("four_q") or entry.get("four_q_json"))
    four_bits = []
    for key, label in _FOUR_Q_LABELS.items():
        value = _num_text(four_q.get(key), 2)
        if value:
            four_bits.append(f"{label} {value}")
    if four_bits:
        items.append(_item("四问", " · ".join(four_bits)))

    notes = _text(final.get("notes"), 100)
    if notes:
        items.append(_item("终审说明", notes))
    return _finish(summary_bits[:3] or [notes], items)


def scan_reason(
    entry: Mapping[str, Any], payload: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """JSON 扫描条目的入池理由（简要 + 详细）；无证据返回空 summary/detail。"""
    reviews = _mapping(entry.get("reviews"))
    final = _mapping(entry.get("final"))
    builders = (
        ("bc_scan", _bc_scan_reason),
        ("st_scan", _st_scan_reason),
        ("ms_scan", _ms_scan_reason),
        ("ms_trend", _ms_trend_reason),
        ("lt_scan", _lt_scan_reason),
        ("mt_scan", _mt_scan_reason),
        ("st_core", _st_core_reason),
    )
    for lane, builder in builders:
        review = _mapping(reviews.get(lane))
        if review:
            return builder(entry, final, review, payload)
    return _generic_scan_reason(entry, final, reviews)


def scan_reason_fields(
    entry: Mapping[str, Any], payload: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """返回可直接并入成员行的 ``reason_summary`` / ``reason_detail`` 字段。"""
    reason = scan_reason(entry, payload)
    out: dict[str, Any] = {}
    if reason["summary"]:
        out["reason_summary"] = reason["summary"]
    if reason["detail"]:
        out["reason_detail"] = reason["detail"]
    return out


def _bc_watch_reason(entry: Mapping[str, Any], payload: Mapping[str, Any]) -> dict[str, Any]:
    research = _mapping(payload.get("research"))
    plan = _mapping(payload.get("plan"))
    dims = _mapping(research.get("dims"))
    decision = _text(research.get("decision"), 24)
    confidence = _num_text(research.get("confidence"), 2)
    play = _text(
        payload.get("play_type") or research.get("play_type") or plan.get("entry_type"),
        24,
    )
    thesis = _text(plan.get("thesis") or entry.get("thesis"), 140)

    summary = (
        [thesis] if thesis else [decision and _RESEARCH_DECISION_LABELS.get(decision, decision)]
    )
    if not thesis and confidence:
        summary.append(f"置信 {confidence}")
    if not thesis and play:
        summary.append(_PLAY_LABELS.get(play, play))

    items: list[dict[str, str] | None] = []
    if decision:
        decision_text = _RESEARCH_DECISION_LABELS.get(decision, decision)
        items.append(
            _item("研究结论", _join(decision_text, f"置信 {confidence}" if confidence else ""))
        )
    bonus_item: dict[str, str] | None = None
    for key in _RESEARCH_DIM_ORDER:
        dim = _mapping(dims.get(key))
        if not dim:
            continue
        reason_text = _text(dim.get("reason"), 140)
        state = _text(dim.get("state"), 16)
        value = reason_text or _RESEARCH_STATE_LABELS.get(state, state)
        item = _item(_RESEARCH_DIM_LABELS.get(key, key), value)
        if key == "bonus":
            # 加分项通常是「证据不足」，优先级低于失效条件/数据缺口，放最后。
            bonus_item = item
        else:
            items.append(item)
    if thesis:
        items.append(_item("研究计划", thesis))
    falsify = _texts(plan.get("falsify"), 60)
    if falsify:
        items.append(_item("失效条件", "；".join(falsify)))
    missing = _texts(research.get("missing"), 50)
    if missing:
        items.append(_item("数据缺口", "；".join(missing)))
    analog = _mapping(research.get("analog"))
    if analog.get("historical_outcome"):
        similarity = _num_text(analog.get("similarity"), 2)
        items.append(
            _item(
                "历史对标",
                _text(analog.get("historical_outcome"), 120)
                + (f"（相似度 {similarity}）" if similarity else ""),
            )
        )
    items.append(bonus_item)
    if not any(summary):
        for key in _RESEARCH_DIM_ORDER:
            dim_reason = _text(_mapping(dims.get(key)).get("reason"), 120)
            if dim_reason:
                summary = [dim_reason]
                break
    return _finish(summary, items)


def _resident_st_reason(entry: Mapping[str, Any], payload: Mapping[str, Any]) -> dict[str, Any]:
    play = _text(payload.get("play_type"), 24)
    score = _num_text(payload.get("total_score"), 2)
    fit = payload.get("review_fit")
    cap_pct = _number(payload.get("cap_pct"))
    reviewed = _text(payload.get("reviewed_at"), 24)
    env_stage = _text(payload.get("env_stage"), 24)
    notes = _text(entry.get("exit_reason"), 60)

    summary = [play]
    if score:
        summary.append(f"总分 {score}")
    if fit is True:
        summary.append("深度研究通过")
    elif fit is False:
        summary.append("深度研究未通过")
    if cap_pct is not None:
        summary.append(f"仓位 {_num_text(cap_pct, 1)}%")
    summary.append(notes)

    items = [
        _item(
            "研究结论", _join("通过" if fit is True else "未通过" if fit is False else "", reviewed)
        ),
        _item("分型", play),
        _item("评分", f"总分 {score}" if score else ""),
        _item("仓位", f"建议上限 {_num_text(cap_pct, 1)}%" if cap_pct is not None else ""),
        _item("环境", env_stage),
    ]
    return _finish(summary, items)


def _resident_lt_reason(entry: Mapping[str, Any], payload: Mapping[str, Any]) -> dict[str, Any]:
    fit = payload.get("review_fit")
    sector = _text(payload.get("sector_id"), 40)
    reviewed = _text(payload.get("reviewed_at"), 24)
    observe_only = payload.get("observe_only")
    notes = _text(entry.get("exit_reason"), 60)

    summary = [
        "深度研究通过" if fit is True else "深度研究未通过" if fit is False else "",
        sector,
        "观察限定（observe_only）" if observe_only is True else "",
        notes,
    ]
    items = [
        _item(
            "研究结论", _join("通过" if fit is True else "未通过" if fit is False else "", reviewed)
        ),
        _item("板块", sector),
        _item("复核日", reviewed),
        _item("观察限定", "是" if observe_only is True else "否" if observe_only is False else ""),
    ]
    return _finish(summary, items)


def _resident_mt_reason(entry: Mapping[str, Any], payload: Mapping[str, Any]) -> dict[str, Any]:
    fit = payload.get("review_fit")
    theme = _text(payload.get("theme"), 40)
    tier = _text(payload.get("tier"), 16)
    reviewed = _text(payload.get("reviewed_at"), 24)
    verify_points = _texts(payload.get("verify_points"), 60)
    notes = _text(entry.get("exit_reason"), 60)

    summary = [
        theme,
        f"{tier}梯队" if tier else "",
        "深度研究通过" if fit is True else "深度研究未通过" if fit is False else "",
        notes,
    ]
    items = [
        _item(
            "研究结论", _join("通过" if fit is True else "未通过" if fit is False else "", reviewed)
        ),
        _item("主题", theme),
        _item("层级", tier),
        _item("验证点", "；".join(verify_points)),
    ]
    return _finish(summary, items)


def _resident_ms_reason(entry: Mapping[str, Any], payload: Mapping[str, Any]) -> dict[str, Any]:
    path_type = _text(entry.get("path_type") or payload.get("path_type"), 24)
    path_label = _MS_PATH_LABELS.get(path_type, path_type)
    entry_price = _num_text(entry.get("entry_price"), 3)
    cap = _text(payload.get("position_cap"), 24)
    observe_only = payload.get("observe_only")
    summary = [
        path_label,
        f"入场参考 {entry_price}" if entry_price else "",
        f"仓位 {cap}" if cap else "",
    ]
    items = [
        _item("路径", path_label),
        _item("入场参考", entry_price),
        _item("仓位上限", cap),
        _item("观察限定", "是" if observe_only is True else "否" if observe_only is False else ""),
    ]
    return _finish(summary, items)


def resident_reason(
    family: str, entry: Mapping[str, Any], payload: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    """常驻表（watch/core）条目的入池理由。"""
    source = _mapping(payload if payload is not None else entry.get("payload"))
    if family == "bc":
        return _bc_watch_reason(entry, source)
    if family == "st":
        return _resident_st_reason(entry, source)
    if family == "lt":
        return _resident_lt_reason(entry, source)
    if family == "mt":
        return _resident_mt_reason(entry, source)
    if family == "ms":
        return _resident_ms_reason(entry, source)
    return {"summary": "", "detail": []}


def resident_reason_fields(
    family: str, entry: Mapping[str, Any], payload: Mapping[str, Any] | None = None
) -> dict[str, Any]:
    reason = resident_reason(family, entry, payload)
    out: dict[str, Any] = {}
    if reason["summary"]:
        out["reason_summary"] = reason["summary"]
    if reason["detail"]:
        out["reason_detail"] = reason["detail"]
    return out


def bc_review_reason(row: Mapping[str, Any]) -> dict[str, Any]:
    """bc.review（盘前作战清单）行内理由：论证 / 驱动 / 失效 / 退出。"""
    thesis = _text(row.get("thesis"), 140)
    play = _text(row.get("play_type"), 24)
    score = _num_text(row.get("score"), 3)
    track = _text(row.get("track"), 16)
    risk_flag = _text(row.get("risk_flag"), 60)
    driver = _text(row.get("driver"), 40)
    summary = (
        [thesis]
        if thesis
        else [
            _PLAY_LABELS.get(play, play),
            f"分{score}" if score else "",
            _TRACK_LABELS.get(track, track),
            risk_flag,
        ]
    )

    items: list[dict[str, str] | None] = [
        _item("论证", thesis),
        _item("驱动", driver),
        _item(
            "分型",
            " · ".join(
                bit for bit in (_PLAY_LABELS.get(play, play), f"分 {score}" if score else "") if bit
            ),
        ),
        _item("轨道", _TRACK_LABELS.get(track, track)),
        _item("风险", risk_flag or "无"),
    ]
    entry_ref = _num_text(row.get("entry_ref"), 3)
    stop_ref = _num_text(row.get("stop_ref"), 3)
    if entry_ref or stop_ref:
        items.append(
            _item(
                "参考价",
                "；".join(
                    bit
                    for bit in (
                        f"入场 {entry_ref}" if entry_ref else "",
                        f"止损 {stop_ref}" if stop_ref else "",
                    )
                    if bit
                ),
            )
        )
    falsify = _texts(row.get("falsify"), 60)
    if falsify:
        items.append(_item("失效条件", "；".join(falsify)))
    exit_plan = _text(row.get("exit_plan"), 120)
    if exit_plan:
        items.append(_item("退出计划", exit_plan))
    return _finish(summary, items)


def bc_review_reason_fields(row: Mapping[str, Any]) -> dict[str, Any]:
    reason = bc_review_reason(row)
    out: dict[str, Any] = {}
    if reason["summary"]:
        out["reason_summary"] = reason["summary"]
    if reason["detail"]:
        out["reason_detail"] = reason["detail"]
    return out


def core_entry_reason(entry: Mapping[str, Any], source: str) -> dict[str, Any]:
    """核心池发布条目理由；只认发布件自带字段，不读常驻旁证。"""
    reviews = _mapping(entry.get("reviews"))
    final = _mapping(entry.get("final"))
    review = _mapping(reviews.get(source))
    if source == "st_core" and review:
        return _st_core_reason(entry, final, review)
    return _generic_scan_reason(entry, final, reviews)


def core_entry_reason_fields(entry: Mapping[str, Any], source: str) -> dict[str, Any]:
    reason = core_entry_reason(entry, source)
    out: dict[str, Any] = {}
    if reason["summary"]:
        out["reason_summary"] = reason["summary"]
    if reason["detail"]:
        out["reason_detail"] = reason["detail"]
    return out


__all__ = [
    "REASON_DETAIL_MAX",
    "REASON_SUMMARY_MAX",
    "bc_review_reason",
    "bc_review_reason_fields",
    "core_entry_reason",
    "core_entry_reason_fields",
    "resident_reason",
    "resident_reason_fields",
    "scan_reason",
    "scan_reason_fields",
]
