"""长线池组合退出评审 (从 portfolio 拆出, 2026-09-11 L3 大文件清偿).

拆分只为让 ``portfolio.py`` 回到 1000 行棘轮内; 语义零改动(原样迁移)。
本模块不 import ``portfolio``(单向依赖), 故 ``portfolio`` 可安全回引。
"""

from __future__ import annotations

import datetime as _dt
from typing import Any

from my_trader_pkg.common.tz_utils import cn_trading_day
from my_trader_pkg.common.unknown import is_unknown
from my_trader_pkg.intel.fin_ttm import valid_period
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.lt.scoring import (
    PATH_CYCLE_PRICE,
    PATH_SUPPLY_CLEAR,
    core_rebalance,
)

# 周期类路径 (§8.3 cycle_peak 专属路径 6/7)
CYCLICAL_PATHS = frozenset({PATH_CYCLE_PRICE, PATH_SUPPLY_CLEAR})

# 浮点比较容差 (与 portfolio 同口径; 拆分时随 review 块迁入)
_EPS = 1e-9

# 逻辑五查 (§8.3 logic_broken 触发面; 键为受控枚举, 标签随 SPEC 原文)
LOGIC_CHECKS: tuple[str, ...] = (
    "industry_space",
    "competitive_share",
    "cashflow",
    "management",
    "policy",
)
LOGIC_CHECK_LABELS: dict[str, str] = {
    "industry_space": "行业空间收窄",
    "competitive_share": "竞争格局份额持续流失",
    "cashflow": "现金流恶化",
    "management": "管理层失信",
    "policy": "政策逆转",
}
# 非证伪取值 (五查结论白名单; 其余任何取值均视为该查证伪命中, 容上游词表差异)
_LOGIC_CHECK_OK = frozenset({"ok", "pass", "unknown", "none", ""})


def _as_map(x: Any) -> dict[str, Any]:
    """dict / 带 code 的行列表 → {code: 行}; 其他 → {} (缺数据不编造)."""
    if isinstance(x, dict):
        return {str(k): v for k, v in x.items()}
    if isinstance(x, (list, tuple)):
        out: dict[str, Any] = {}
        for row in x:
            if isinstance(row, dict) and row.get("code"):
                out[str(row["code"])] = row
        return out
    return {}


def _first_num(*vals: Any) -> float | None:
    """按序取第一个可用数值; 0.0 是合法值 (不能当 falsy 丢掉)."""
    for v in vals:
        f = _num(v)
        if f is not None:
            return f
    return None


def _normalize_members(members: Any) -> tuple[list[str], dict[str, dict[str, Any]]]:
    """成员归一: ``str`` 或 ``dict`` (须带 ``code``); 去重保序.

    返回 (codes, {code: 原条目}); 纯字符串成员以 ``{"code": c}`` 占位,
    使后续 ``entry.get(...)`` 统一 (无字段 = 事实缺失, 不是默认值)。
    """
    if members is None:
        return [], {}
    order: list[str] = []
    entries: dict[str, dict[str, Any]] = {}
    for m in members:
        if isinstance(m, str):
            code, entry = m.strip(), {"code": m.strip()}
        elif isinstance(m, dict):
            code = str(m.get("code") or "").strip()
            entry = m
        else:
            raise TypeError(f"members 元素须为 str 或 dict, 实得 {type(m).__name__}")
        if not code or code in entries:
            continue
        order.append(code)
        entries[code] = entry
    return order, entries


def _num(v: Any) -> float | None:
    """数值归一; 非数值/bool/NaN 无穷 → None (bool 是 int 子类, 显式排除)."""
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        f = float(v)
        return f if f == f and f not in (float("inf"), float("-inf")) else None
    return None


def _truthy(v: Any) -> bool:
    """布尔事实归一 (字符串按白名单, 防 "false" 被 bool() 判真)."""
    if isinstance(v, str):
        return v.strip().lower() in {"1", "true", "yes", "y"}
    return bool(v) if v is not None else False


def _fact(entry: dict[str, Any], score: dict[str, Any], key: str) -> Any:
    """事实取值顺序: holdings/members 条目 → scores 行顶层 → scores payload.

    显式条目优先 (调用方注入的最新事实); 全缺失 → None (调用方按缺数据处理)。
    """
    if key in entry and entry[key] is not None:
        return entry[key]
    if key in score and score[key] is not None:
        return score[key]
    payload = score.get("payload")
    if isinstance(payload, dict) and payload.get(key) is not None:
        return payload[key]
    return None


def _check_status(
    violations: list[dict[str, Any]],
    unknown: list[dict[str, Any]],
) -> dict[str, str]:
    """各约束状态一览: ok / capped / exceeded / unknown.

    优先级 ``exceeded > unknown > capped``: 「已降权处置」不得掩盖「有规则未评估」
    (缺数据的约束不能因为顺带降了权就显示为达标)。
    """
    kinds = ("count", "single_cap", "sector_cap", "style_structure", "equity_band", "capacity")
    out = dict.fromkeys(kinds, "ok")
    for v in violations:
        k = str(v.get("kind") or "")
        key = {
            "count_min": "count",
            "count_max": "count",
            "single_cap": "single_cap",
            "sector_cap": "sector_cap",
            "style_structure": "style_structure",
            "equity_band_upper": "equity_band",
            "equity_band_lower": "equity_band",
            "capacity_cap": "capacity",
        }.get(k)
        if key is None:
            continue
        if v.get("severity") == "exceeded":
            out[key] = "exceeded"
        elif out[key] == "ok":
            out[key] = "capped"
    for u in unknown:
        key = {
            "sector_map": "sector_cap",
            "style_map": "style_structure",
            "adv_20d": "capacity",
            "valuation_percentile": "equity_band",
        }.get(str(u.get("kind") or ""))
        if key is not None and out[key] in ("ok", "capped"):
            out[key] = "unknown"
    return out


def review_exits(
    cfg: Any,
    holdings: Any,
    *,
    scores: Any = None,
    hypo: Any = None,
    prices: Any = None,
    realized: Any = None,
    today: _dt.date | None = None,
) -> dict[str, Any]:
    """§8.3 七类退出建议 + §6.3 兑现率连续复核 (建议性输出, 不自动执行).

    七类触发语义 (全部数据驱动; 数据源未接线者记 unknown, 不假装「无事件」):
    - ``logic_broken``     逻辑五查任一证伪 (五查结论由上游研究批注入
      ``logic_checks``; 键见 ``LOGIC_CHECKS``, 非白名单取值即视为证伪);
    - ``target_reached``   现价 ≥ 目标价 (``eps_neutral × pe_target``, §6.3 口径)
      或个股估值分位 > ``lt_valuation_exit_percentile`` (80%);
    - ``earnings_miss``    最近 ``lt_fulfillment_consecutive_low``(2) 个季度兑现率
      (实际/假设) 全部 < ``lt_fulfillment_min_ratio``(70%), 或审计非标 / 商誉减值;
    - ``cycle_peak``       周期类路径 (``cycle_price``/``supply_clear``) 价格或
      订单增速二阶导 < 0;
    - ``crowding_reverse`` 机构持仓 > 30% 且距高点 < 10%;
    - ``regulatory``       监管事件标记 (监管点名/立案/停牌自查 由情报链注入);
    - ``seasonal_review``  季度重评结论: 显式标记 ``buffer_out``, 或复用
      ``scoring.core_rebalance`` 缓冲带 (持股数超上限时) 判定的出池集合。

    参数:
    - ``holdings``: ``[code, ...]`` 或带事实字段的条目 (``logic_checks`` /
      ``institution_pct`` / ``distance_from_high_pct`` / ``cycle`` /
      ``regulatory_event`` / ``audit_qualified`` / ``goodwill_impairment`` /
      ``buffer_out`` / ``price`` / ``pe_pctile`` / ``path_type``);
    - ``scores``: ``{code: lt_scores 行}`` (缺字段时的事实兜底, 见 ``_fact``);
    - ``hypo``: ``{code: lt_hypotheses 行}`` (``eps_*``/``pe_target``/
      ``target_price``/``horizon_months``);
    - ``prices``: ``{code: 现价}``;
    - ``realized``: ``{code: [季度序列]}``, 元素为 float 或
      ``{"period","actual","assumed"}`` —— **actual/assumed 必须同口径 (每股)**;
      ``assumed`` 缺省时按假设路径线性折算: 第 k 季假设 = ``eps_neutral × k / 季数``
      (季数 = ``horizon_months / 3``, 默认 36 月 → 12 季), 折算来源随结果留痕。

    返回: ``{as_of, n_holdings, suggest_only, auto_execute, suggestions,
    by_reason, fulfillment, logic_review, orders, unknown}``。
    """
    # 七类退出理由受控枚举: 权威家是 lt.pools (禁复制字面量)。
    # 函数内导入而非模块顶层 —— 接线后 pools 会模块级 import 本模块, 顶层导入
    # 在「pools 先被执行」时会读到半初始化模块 (常量段未执行) 而 ImportError。
    from my_trader_pkg.intel.lt.pools import (
        EXIT_CROWDING_REVERSE,
        EXIT_CYCLE_PEAK,
        EXIT_EARNINGS_MISS,
        EXIT_LOGIC_BROKEN,
        EXIT_REGULATORY,
        EXIT_SEASONAL_REVIEW,
        EXIT_TARGET_REACHED,
    )

    actions: dict[str, dict[str, Any]] = {
        EXIT_LOGIC_BROKEN: {"action": "clear", "label": "无条件清仓", "min_reduce_pct": None},
        EXIT_TARGET_REACHED: {
            "action": "reduce_or_clear",
            "label": "减仓至清仓 (达目标价/估值分位>80%)",
            "min_reduce_pct": None,
        },
        EXIT_EARNINGS_MISS: {"action": "reduce", "label": "减仓 ≥50%", "min_reduce_pct": 50.0},
        EXIT_CYCLE_PEAK: {
            "action": "clear",
            "label": "清仓 (周期二阶导转负)",
            "min_reduce_pct": None,
        },
        EXIT_CROWDING_REVERSE: {"action": "reduce", "label": "减仓 ≥50%", "min_reduce_pct": 50.0},
        EXIT_REGULATORY: {
            "action": "clear",
            "label": "清仓 + 入黑名单通道",
            "min_reduce_pct": None,
        },
        EXIT_SEASONAL_REVIEW: {
            "action": "remove_from_pool",
            "label": "移除 (缓冲带语义)",
            "min_reduce_pct": None,
        },
    }

    codes, entries = _normalize_members(holdings)
    score_map = _as_map(scores)
    hypo_map = _as_map(hypo)
    price_map = _as_map(prices)
    realized_map = _as_map(realized)
    biz_date = business_day(today)

    suggestions: list[dict[str, Any]] = []
    by_reason: dict[str, list[str]] = {r: [] for r in actions}
    fulfillment: dict[str, dict[str, Any]] = {}
    logic_review: list[dict[str, Any]] = []
    unknown_bucket: dict[str, list[str]] = {}
    unknown_notes: dict[str, str] = {}

    def _mark_unknown(kind: str, codes_missing: list[str], note: str) -> None:
        unknown_bucket.setdefault(kind, []).extend(codes_missing)
        unknown_notes.setdefault(kind, note)

    def _suggest(
        code: str,
        reason: str,
        evidence: list[str],
        severity: str = "normal",
    ) -> None:
        spec = actions[reason]
        suggestions.append(
            {
                "code": code,
                "exit_reason": reason,
                "action": spec["action"],
                "action_label": spec["label"],
                "min_reduce_pct": spec["min_reduce_pct"],
                "evidence": evidence,
                "severity": severity,
                "suggest_only": True,
            }
        )
        by_reason[reason].append(code)

    # 季度缓冲带派生 (复用权威实现, 不重算公式): 仅当全部持仓有评分才可判末位
    derived_out: set[str] = set()
    ranked: list[dict[str, Any]] = []
    score_missing: list[str] = []
    for c in codes:
        total = _num(_fact(entries[c], score_map.get(c) or {}, "total_score"))
        if total is None:
            score_missing.append(c)
        else:
            ranked.append({"code": c, "total_score": total})
    if codes and not score_missing:
        derived_out = set(core_rebalance(cfg, prev_active=set(codes), ranked=ranked)["exited"])
    elif score_missing:
        _mark_unknown(
            "score",
            score_missing,
            "评分缺失 → 季度缓冲带末位判定无法核验 (不重算, 权威在 core_rebalance)",
        )

    for c in codes:
        entry = entries[c]
        score_row = score_map.get(c) or {}
        h = hypo_map.get(c) or {}

        # ① logic_broken: 五查结论注入
        checks = _fact(entry, score_row, "logic_checks")
        hits: list[str] = []
        if isinstance(checks, dict):
            hits = [
                str(k)
                for k, v in checks.items()
                if str(v or "").strip().lower() not in _LOGIC_CHECK_OK
            ]
        if _truthy(_fact(entry, score_row, "logic_broken")):
            hits.append("manual_flag")
        if hits:
            _suggest(
                c,
                EXIT_LOGIC_BROKEN,
                [f"五查证伪: {k}" for k in hits],
                severity="high",
            )
        elif not isinstance(checks, dict) or any(k not in checks for k in LOGIC_CHECKS):
            _mark_unknown("logic_checks", [c], "逻辑五查结论未注入/未覆盖 → 证伪判定无法核验")

        # ② target_reached: 目标价 (eps_neutral × pe_target) 或估值分位 > 80%
        price = _first_num(price_map.get(c), _fact(entry, score_row, "price"))
        eps_n = _num(h.get("eps_neutral"))
        pe_t = _num(h.get("pe_target"))
        target_price = _first_num(h.get("target_price"))
        if target_price is None and eps_n is not None and pe_t is not None and pe_t > 0:
            target_price = eps_n * pe_t
        pe_pctile = _first_num(
            _fact(entry, score_row, "pe_pctile"),
            _fact(entry, score_row, "valuation_percentile"),
        )
        hit_price = (
            price is not None
            and target_price is not None
            and target_price > 0
            and price >= target_price - _EPS
        )
        hit_val = (
            pe_pctile is not None and pe_pctile > float(cfg.lt_valuation_exit_percentile) + _EPS
        )
        if hit_price or hit_val:
            ev: list[str] = []
            if hit_price:
                ev.append(f"现价 {price:g} ≥ 目标价 {target_price:g}")
            if hit_val:
                ev.append(f"估值分位 {pe_pctile:.4f} > {float(cfg.lt_valuation_exit_percentile):g}")
            _suggest(c, EXIT_TARGET_REACHED, ev)
        if target_price is None:
            _mark_unknown(
                "target_price", [c], "目标价缺失 (假设无 eps_neutral/pe_target) → 达价判定无法核验"
            )
        elif price is None:
            _mark_unknown("price", [c], "现价缺失 → 达价判定无法核验")
        if pe_pctile is None:
            _mark_unknown("pe_pctile", [c], "估值分位缺失 → 分位止盈判定无法核验")

        # ③ earnings_miss: 连续 N 季兑现率 < 阈值 / 审计非标 / 商誉减值
        ful = _fulfillment(cfg, c, realized_map.get(c), h, biz_date)
        if ful is not None:
            fulfillment[c] = ful
        audit_bad = _truthy(_fact(entry, score_row, "audit_qualified"))
        goodwill = _truthy(_fact(entry, score_row, "goodwill_impairment"))
        miss_ev: list[str] = []
        if ful is not None and ful["logic_review"]:
            ratios = " / ".join(
                f"{p['period']}={p['ratio']:.2f}"
                for p in ful["periods"][-int(cfg.lt_fulfillment_consecutive_low) :]
                if p["ratio"] is not None
            )
            miss_ev.append(
                f"连续 {ful['consecutive_below']} 季兑现率 "
                f"<{float(cfg.lt_fulfillment_min_ratio):.0%} ({ratios})"
            )
        elif ful is None:
            _mark_unknown("fulfillment", [c], "无实际/假设利润序列 → 兑现率复核无法核验")
        elif ful["period_issue"]:
            _mark_unknown("fulfillment", [c], ful["period_issue"])
        elif all(p["ratio"] is None for p in ful["periods"]):
            _mark_unknown(
                "fulfillment",
                [c],
                "假设利润不可用 (无显式 assumed 且无可用 eps_neutral) → 兑现率无法核验",
            )
        if audit_bad:
            miss_ev.append("审计非标")
        if goodwill:
            miss_ev.append("商誉减值")
        if miss_ev:
            _suggest(c, EXIT_EARNINGS_MISS, miss_ev, severity="high" if audit_bad else "normal")
        if ful is not None and ful["logic_review"]:
            logic_review.append(
                {
                    "code": c,
                    "trigger": "fulfillment_below_floor",
                    "consecutive_below": ful["consecutive_below"],
                    "threshold_ratio": float(cfg.lt_fulfillment_min_ratio),
                    "periods": [p["period"] for p in ful["periods"][-ful["consecutive_below"] :]],
                    "action": "逻辑复核 (§6.3): 对照实际业绩兑现度重评假设, 留痕",
                }
            )

        # ④ cycle_peak: 周期类路径二阶导转负 (非周期路径不适用, 不记 unknown)
        path = str(_fact(entry, score_row, "path_type") or score_row.get("path_type") or "")
        cycle = _fact(entry, score_row, "cycle")
        cycle = cycle if isinstance(cycle, dict) else {}
        d_price = _first_num(
            cycle.get("price_2nd_deriv"), _fact(entry, score_row, "price_2nd_deriv")
        )
        d_order = _first_num(
            cycle.get("order_2nd_deriv"), _fact(entry, score_row, "order_2nd_deriv")
        )
        flag_cycle = _truthy(_fact(entry, score_row, "cycle_peak"))
        if path in CYCLICAL_PATHS:
            neg = [
                n for n, d in (("价格", d_price), ("订单", d_order)) if d is not None and d < 0.0
            ]
            if flag_cycle or neg:
                ev = [f"{n}增速二阶导转负" for n in neg] or ["研究批标记 cycle_peak"]
                _suggest(c, EXIT_CYCLE_PEAK, ev)
            if d_price is None and d_order is None and not flag_cycle:
                _mark_unknown(
                    "cycle_deriv", [c], "周期路径但价格/订单二阶导缺失 → cycle_peak 无法核验"
                )
        elif not path:
            _mark_unknown("path_type", [c], "路径类型缺失 → cycle_peak 是否适用无法判定")

        # ⑤ crowding_reverse: 机构持仓 > 30% 且距高点 < 10%
        inst = _first_num(
            _fact(entry, score_row, "institution_pct"),
            _fact(entry, score_row, "institution_holding_pct"),
        )
        dist = _first_num(
            _fact(entry, score_row, "distance_from_high_pct"),
            _fact(entry, score_row, "distance_from_high"),
        )
        if inst is not None and dist is not None:
            if (
                inst > float(cfg.lt_crowding_institution_pct) + _EPS
                and dist < float(cfg.lt_crowding_near_high_pct) - _EPS
            ):
                _suggest(
                    c,
                    EXIT_CROWDING_REVERSE,
                    [
                        f"机构持仓 {inst:g}% > {float(cfg.lt_crowding_institution_pct):g}%",
                        f"距高点 {dist:g}% < {float(cfg.lt_crowding_near_high_pct):g}%",
                    ],
                )
        else:
            _mark_unknown(
                "crowding",
                [c],
                "机构持仓/距高点数据缺失 (数据源未接入) → 拥挤反转无法核验",
            )

        # ⑥ regulatory: 监管事件标记
        reg = (
            _truthy(_fact(entry, score_row, "regulatory_event"))
            or _truthy(_fact(entry, score_row, "halt_self_check"))
            or str(_fact(entry, score_row, "risk_event") or "").strip().lower() == "regulatory"
        )
        if reg:
            _suggest(c, EXIT_REGULATORY, ["监管点名/立案/停牌自查 (事件注入)"], severity="high")
        else:
            _mark_unknown(
                "regulatory_event",
                [c],
                "监管事件源缺失 = 未核验 (非「无事件」) → regulatory 判定无法核验",
            )

        # ⑦ seasonal_review: 显式标记 或 缓冲带派生结论
        if _truthy(_fact(entry, score_row, "buffer_out")) or _truthy(
            _fact(entry, score_row, "seasonal_review")
        ):
            _suggest(c, EXIT_SEASONAL_REVIEW, ["季度重评标记出池"])
        elif c in derived_out:
            _suggest(
                c,
                EXIT_SEASONAL_REVIEW,
                [f"季度缓冲带: 总分跌出末位×{float(cfg.lt_buffer_out_factor):g}"],
            )

    unknown = [
        {"kind": k, "codes": v, "note": unknown_notes.get(k, "")}
        for k, v in sorted(unknown_bucket.items())
    ]
    return {
        "as_of": biz_date.isoformat(),
        "n_holdings": len(codes),
        "suggest_only": True,
        "auto_execute": False,
        "suggestions": suggestions,
        "by_reason": by_reason,
        "fulfillment": fulfillment,
        "logic_review": logic_review,
        "orders": [],
        "unknown": unknown,
    }


_QUARTER_ENDS = {"Q1": "0331", "Q2": "0630", "Q3": "0930", "Q4": "1231"}


def _fulfillment_period(label: str) -> tuple[int, str | None] | None:
    """返回季度序号与标准期末日，只有相对序列的 Qn 无法定位到日期。"""
    label = label.upper()
    if not label.isascii():
        return None
    if label.startswith("Q") and 1 < len(label) <= 5 and label[1:].isdigit():
        quarter = int(label[1:])
        return (quarter, None) if quarter else None
    suffix = _QUARTER_ENDS.get(label[-2:])
    if suffix and len(label) == 6:
        label = label[:4] + suffix
    elif len(label) == 10 and label[4] == label[7] == "-":
        label = label[:4] + label[5:7] + label[8:]
    period = valid_period(label)
    if period and period[:4] != "0000":
        return int(period[:4]) * 4 + int(period[4:6]) // 3, period
    return None


def _ordered_fulfillment_series(
    series: list[Any] | tuple[Any, ...], biz_date: _dt.date
) -> tuple[list[tuple[int | None, Any]], str]:
    labels = [
        str(item.get("period") or "").strip() if isinstance(item, dict) else "" for item in series
    ]
    as_of = biz_date.isoformat().replace("-", "")
    available: list[tuple[str, Any, tuple[int, str | None] | None]] = []
    for label, item in zip(labels, series, strict=True):
        normalized = _fulfillment_period(label)
        if normalized is not None and normalized[1] is not None and normalized[1] > as_of:
            continue
        available.append((label, item, normalized))
    if not available:
        return [], "复核日及以前缺少季度兑现率记录"

    observed: list[tuple[int | None, Any]] = [(None, item) for _, item, _ in available]
    if not any(label for label, _, _ in available):
        return observed, ""

    by_quarter: dict[int, Any] = {}
    has_dates: bool | None = None
    for label, item, normalized in available:
        if normalized is None:
            return observed, "兑现率季度标识不可比较，无法核验连续季度"
        quarter, period_end = normalized
        has_date = period_end is not None
        if has_dates is not None and has_dates != has_date:
            return observed, "兑现率季度标识不可比较，无法核验连续季度"
        has_dates = has_date
        previous = by_quarter.get(quarter)
        if previous is not None and any(
            _num(previous.get(key)) != _num(item.get(key)) for key in ("actual", "assumed")
        ):
            return observed, "同一季度兑现率输入冲突，无法核验连续季度"
        if previous is None or label < str(previous.get("period")).strip():
            by_quarter[quarter] = item
    return sorted(by_quarter.items()), ""


def _fulfillment(
    cfg: Any,
    code: str,
    series: Any,
    hyp: dict[str, Any],
    biz_date: _dt.date,
) -> dict[str, Any] | None:
    """兑现率序列 (§6.3: 实际利润/假设利润) + 连续低兑现判定.

    ``series`` 缺失 → None (调用方记 unknown)。假设缺省时按 ``eps_neutral``
    线性路径折算 (第 k 季 = eps_neutral × k / 季数), 折算来源随每期留痕;
    假设 ≤0 或按季折算不可用 → 该期 ratio=None (不猜测), 不参与连续判定。
    已到期的显式季度去重按期末排序，折算按实际季距推进；旧无标签序列沿用列表顺序。
    """
    if not isinstance(series, (list, tuple)) or not series:
        return None
    horizon = _num(hyp.get("horizon_months"))
    quarters = max(1, round((horizon if horizon else 36.0) / 3.0))
    eps_n = _num(hyp.get("eps_neutral"))
    thr = float(cfg.lt_fulfillment_min_ratio)
    ordered, period_issue = _ordered_fulfillment_series(series, biz_date)
    first_quarter = ordered[0][0] if ordered else None
    periods: list[dict[str, Any]] = []
    streak = 0
    previous_quarter: int | None = None
    for idx, (quarter, item) in enumerate(ordered, start=1):
        default_label = "未知" if period_issue else f"Q{idx}"
        if isinstance(item, dict):
            label = str(item.get("period") or default_label)
            actual = _num(item.get("actual"))
            assumed = _num(item.get("assumed"))
            source = "explicit"
        else:
            label = default_label
            actual = _num(item)
            assumed = None
            source = "unknown"
        if assumed is None and not period_issue and eps_n is not None and eps_n > 0:
            elapsed = (
                quarter - first_quarter + 1
                if quarter is not None and first_quarter is not None
                else idx
            )
            assumed = eps_n * elapsed / quarters
            source = "derived_linear"
        if assumed is None:
            source = "unknown"
        ratio = (
            round(actual / assumed, 6) if actual is not None and assumed and assumed > 0 else None
        )
        periods.append(
            {
                "period": label,
                "actual": actual,
                "assumed": None if assumed is None else round(assumed, 6),
                "ratio": ratio,
                "assumed_source": source,
            }
        )
        if previous_quarter is not None and quarter != previous_quarter + 1:
            streak = 0
        streak = streak + 1 if not period_issue and ratio is not None and ratio < thr else 0
        previous_quarter = quarter
    need = int(cfg.lt_fulfillment_consecutive_low)
    return {
        "code": code,
        "periods": periods,
        "threshold_ratio": thr,
        "consecutive_below": streak,
        "logic_review": not period_issue and streak >= need,
        "period_issue": period_issue,
    }


def drawdown_review(cfg: Any, nav_series: Any, positions: Any) -> dict[str, Any]:
    """§9.2 回撤应对: 组合回撤 ≥30% → 全持仓逻辑复核; 个股 ≥30% 同样只复核.

    **本函数不存在机械价格止损路径** (§9.3 纪律): 恒返回 ``orders=[]`` /
    ``mechanical_stop_used=False`` / ``no_mechanical_stop=True``; 复核清单为
    待研究结论的空白五查模板 (``result=None``), 不代替研究判断, 也不清仓。

    参数:
    - ``nav_series``: 净值序列 (浮点或 ``{"date","nav"}``); ``Unknown`` / 空 /
      单点 → 记 unknown (``Unknown`` 带读取失败原因，不迭代、不折叠为空);
    - ``positions``: ``[code, ...]`` 或带 ``drawdown_pct`` (正数=回撤幅度) /
      ``price`` + ``peak_price`` 的条目; 缺数据 → 该票 drawdown_pct=None 并记
      unknown (峰值是 ``Unknown`` 时单列 ``position_peak`` 原因)。
    """
    codes, entries = _normalize_members(positions)
    navs: list[float] = []
    nav_unknown_reason = ""
    if is_unknown(nav_series):
        nav_unknown_reason = nav_series.reason
    else:
        for item in nav_series if nav_series is not None else []:
            v = (
                _first_num(item.get("nav"), item.get("value"))
                if isinstance(item, dict)
                else _num(item)
            )
            if v is not None:
                navs.append(v)
    unknown: list[dict[str, Any]] = []

    pf: dict[str, Any] = {
        "n_points": len(navs),
        "nav": navs[-1] if navs else None,
        "peak": max(navs) if navs else None,
        "drawdown_pct": None,
        "threshold_pct": float(cfg.lt_drawdown_portfolio_review_pct),
        "triggered": False,
        "status": "unknown",
    }
    if len(navs) >= 2 and pf["peak"] and pf["peak"] > 0:
        dd = (pf["peak"] - navs[-1]) / pf["peak"] * 100.0
        pf["drawdown_pct"] = round(dd, 4)
        pf["triggered"] = dd >= float(cfg.lt_drawdown_portfolio_review_pct) - _EPS
        pf["status"] = "ok"
    else:
        note = (
            f"净值序列读取失败 → 组合回撤无法计算 (不占位): {nav_unknown_reason}"
            if nav_unknown_reason
            else "净值序列不足 2 点 → 组合回撤无法计算 (不占位)"
        )
        unknown.append({"kind": "nav_series", "codes": [], "note": note})

    pos_rows: list[dict[str, Any]] = []
    dd_unknown: list[str] = []
    peak_unknown: dict[str, str] = {}
    for c in codes:
        entry = entries[c]
        dd = _first_num(entry.get("drawdown_pct"), entry.get("max_drawdown_pct"))
        source = "explicit"
        if dd is None:
            price = _first_num(entry.get("price"))
            peak = _first_num(entry.get("peak_price"), entry.get("high_price"))
            peak_reason = ""
            if peak is None:
                for key in ("peak_price", "high_price"):
                    raw = entry.get(key)
                    if is_unknown(raw):
                        peak_reason = raw.reason
                        break
            if price is not None and peak is not None and peak > 0:
                dd = (peak - price) / peak * 100.0
                source = "price_vs_peak"
            if dd is None and peak_reason:
                peak_unknown[c] = peak_reason
        if dd is None:
            dd_unknown.append(c)
            source = "unknown"
        triggered = dd is not None and dd >= float(cfg.lt_drawdown_position_review_pct) - _EPS
        deep = dd is not None and dd > float(cfg.lt_drawdown_position_deep_pct) + _EPS
        pos_rows.append(
            {
                "code": c,
                "drawdown_pct": None if dd is None else round(dd, 4),
                "source": source,
                "triggered": triggered,
                "severity": ("deep" if deep else "normal") if triggered else None,
            }
        )
    if dd_unknown:
        unknown.append(
            {
                "kind": "position_drawdown",
                "codes": dd_unknown,
                "note": "个股回撤数据缺失 → 该票个股触发无法核验 (不按 0 占位)",
            }
        )
    if peak_unknown:
        unknown.append(
            {
                "kind": "position_peak",
                "codes": sorted(peak_unknown),
                "note": "个股峰值取数失败 → 该票回撤无法核验 (不按 0 占位)",
                "reasons": peak_unknown,
            }
        )

    pf_triggered = bool(pf["triggered"])
    review_list: list[dict[str, Any]] = []
    for row in pos_rows:
        triggers: list[str] = []
        if pf_triggered:
            # 组合级触发: 全持仓逐票复核 (含回撤数据缺失的票 —— 全持仓语义)
            triggers.append("portfolio_drawdown")
        if row["triggered"]:
            triggers.append("position_drawdown")
        if not triggers:
            continue
        review_list.append(
            {
                "code": row["code"],
                "triggers": triggers,
                "drawdown_pct": row["drawdown_pct"],
                "severity": (
                    "deep"
                    if row["severity"] == "deep"
                    else ("deep" if pf_triggered and (pf["drawdown_pct"] or 0) > 50.0 else "normal")
                ),
                "checks": [
                    {"check": k, "label": LOGIC_CHECK_LABELS[k], "result": None}
                    for k in LOGIC_CHECKS
                ],
                "status": "pending",
                "action": "逻辑复核 (§9.2): 五查逐票过一遍, 不清仓",
            }
        )

    return {
        "as_of": cn_trading_day().isoformat(),
        "portfolio": pf,
        "positions": pos_rows,
        "review_list": review_list,
        "no_mechanical_stop": True,
        "mechanical_stop_used": False,
        "orders": [],
        "auto_execute": False,
        "unknown": unknown,
    }
