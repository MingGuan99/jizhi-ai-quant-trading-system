"""只根据冻结证据生成分层、情景与预先声明的观察条件。"""

from collections import defaultdict
from math import isfinite
from typing import Any

from my_trader_pkg.intel.market_state.constants import V_INDEX_SYMS

from .calendar import CalendarUnavailable, next_sessions
from .contracts import (
    THEME_MEMBER_COVERAGE,
    THEME_MIN_MEMBERS,
    THEME_UP_BREADTH,
    EvidenceBundle,
    forecast_decision_rule,
    market_direction_outcome,
    section,
)


def _number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and isfinite(value)


def classify_themes(inputs: dict[str, Any]) -> list[dict[str, Any]]:
    """按输入最后交易日分层；回放方可传截至结果日的同口径输入。"""
    sessions = sorted(set(inputs.get("sessions", [])))
    if not sessions:
        return []
    aliases = inputs.get("aliases", {})
    canonical = lambda key: aliases.get(key, key)
    catalysts: dict[str, set[str]] = defaultdict(set)
    for theme, evidence_ids in inputs.get("theme_catalysts", {}).items():
        catalysts[canonical(theme)].update(evidence_ids)
    days: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    for raw in sorted(inputs.get("themes", []), key=lambda row: row["theme_id"]):
        if not _number(raw.get("composite")):
            continue
        row = dict(raw, theme_id=canonical(raw["theme_id"]))
        old = days[row["date"]].get(row["theme_id"])
        if old is None or row["composite"] > old["composite"]:
            days[row["date"]][row["theme_id"]] = row
    ranks = {}
    for day, rows in days.items():
        ordered = sorted(rows.values(), key=lambda r: (-r["composite"], r["theme_id"]))
        ranks[day] = {r["theme_id"]: (i + 1, (i + 1) / len(ordered)) for i, r in enumerate(ordered)}
    members: dict[tuple[str, str], dict[str, dict[str, Any]]] = defaultdict(dict)
    for row in inputs.get("members", []):
        if row.get("eligible") is True:
            members[row["date"], canonical(row["theme_id"])][row["security_id"]] = row

    def metrics(day: str, theme: str) -> tuple[bool, float | None, float, int]:
        rows = list(members[day, theme].values())
        known = [r for r in rows if _number(r.get("return_ratio"))]
        coverage = len(known) / len(rows) if rows else 0.0
        breadth = sum(r["return_ratio"] > 0 for r in known) / len(known) if known else None
        covered = len(known) >= THEME_MIN_MEMBERS and coverage >= THEME_MEMBER_COVERAGE
        return covered, breadth, coverage, len(rows) - len(known)

    def is_mainline(day: str, theme: str) -> bool:
        end = sessions.index(day)
        window = sessions[max(0, end - 2) : end + 1]
        rows = [row for d in window if (row := days[d].get(theme)) is not None]
        valid, breadth, _, _ = metrics(day, theme)
        return (
            len(window) == 3
            and len(rows) == 3
            and rows[-1]["grade"] == "S"
            and sum(r["grade"] in {"S", "A"} for r in rows) >= 2
            and valid
            and breadth is not None
            and breadth > THEME_UP_BREADTH
        )

    day = sessions[-1]
    result: list[dict[str, Any]] = []
    for row in sorted(days[day].values(), key=lambda r: ranks[day][r["theme_id"]][0]):
        theme = row["theme_id"]
        history = [days[d].get(theme) for d in sessions[-3:]]
        comparable = sum(r is not None for r in history)
        valid, breadth, coverage, missing = metrics(day, theme)
        complete = len(sessions) >= 3 and comparable == 3 and valid
        catalyst = catalysts.get(theme, set())
        previous = sessions[-2] if len(sessions) >= 2 else None
        fading = any(is_mainline(d, theme) for d in sessions[-3:-1]) and (
            row["grade"] in {"B", "C"}
            or (
                row["grade"] == "A"
                and previous is not None
                and theme in ranks.get(previous, {})
                and ranks[day][theme][1] > ranks[previous][theme][1]
            )
        )
        improving = (
            comparable == 3
            and len(sessions) >= 3
            and ranks[sessions[-3]][theme][1] > ranks[sessions[-2]][theme][1] > ranks[day][theme][1]
        )
        if fading:
            role = "fading"
        elif not complete:
            role = "unverified"
        elif is_mainline(day, theme):
            role = "mainline"
        elif row["grade"] in {"S", "A"}:
            role = "secondary"
        elif catalyst or improving:
            role = "rotation"
        else:
            role = "unverified"
        ids = sorted(
            {eid for r in history if r for eid in r.get("evidence_ids", [])}
            | {eid for r in members[day, theme].values() for eid in r.get("evidence_ids", [])}
            | set(catalyst)
        )
        result.append(
            dict(
                theme_id=theme,
                label=row.get("label", theme),
                role=role,
                rank=ranks[day][theme][0],
                comparable_days=comparable,
                evidence_ids=ids,
                breadth=breadth,
                coverage=coverage,
                covered=valid,
                missing_members=missing,
            )
        )
    for theme, catalyst_ids in sorted(catalysts.items()):
        if theme not in days[day] and catalyst_ids:
            result.append(
                dict(
                    theme_id=theme,
                    label=theme,
                    role="new_catalyst",
                    rank=None,
                    comparable_days=0,
                    evidence_ids=sorted(catalyst_ids),
                    breadth=None,
                    coverage=0.0,
                    covered=False,
                    missing_members=0,
                )
            )
    return result


def _theme_signals(
    inputs: dict[str, Any], themes: list[dict[str, Any]], day: str, quote_ids: set[str]
) -> dict[str, tuple[set[str], set[str]]]:
    aliases = inputs.get("aliases", {})
    negative: dict[str, set[str]] = defaultdict(set)
    for row in inputs["members"]:
        if (
            row["date"] == day
            and row.get("eligible") is True
            and _number(row.get("return_ratio"))
            and row["return_ratio"] <= 0
        ):
            key = row["theme_id"]
            # 成员同时引用题材截面和个股日线；下跌只能证伪该成员的强度。
            negative[aliases.get(key, key)].update(quote_ids.intersection(row["evidence_ids"]))
    for row in inputs["themes"]:
        if row["date"] == day and row.get("grade") in {"B", "C"}:
            key = row["theme_id"]
            negative[aliases.get(key, key)].update(row["evidence_ids"])
    signals = {}
    for theme in themes:
        key = theme["theme_id"]
        evidence = set(theme["evidence_ids"])
        signals[key] = evidence - negative[key], evidence & negative[key]
    return signals


def build_analysis(evidence: EvidenceBundle) -> dict[str, dict[str, Any]]:
    """返回封闭公开字段；缺校准产物时始终不产生概率数值。"""
    allowed = {row["evidence_id"] for row in evidence.evidence}

    def ids(row: dict[str, Any]) -> list[str]:
        return sorted(set(row.get("evidence_ids", [])) & allowed)

    inputs = dict(evidence.inputs)
    for key in (
        "themes",
        "members",
        "securities",
        "indices",
        "event_securities",
        "auction_samples",
        "turnover_history",
    ):
        inputs[key] = [
            dict(row, evidence_ids=ids(row))
            for row in inputs.get(key, [])
            if ids(row) or key == "members"
        ]
    inputs["theme_catalysts"] = {
        key: sorted(set(value) & allowed)
        for key, value in inputs.get("theme_catalysts", {}).items()
    }
    themes = classify_themes(inputs)
    public_keys = ("theme_id", "label", "role", "rank", "comparable_days", "evidence_ids")
    theme_items = [{key: row[key] for key in public_keys} for row in themes]
    refs: dict[str, dict[str, Any]] = {}

    def add_reference(row: dict[str, Any], role: str, theme: str | None = None) -> None:
        sid = row["security_id"]
        ref = refs.setdefault(
            sid,
            dict(
                reference_id="security:" + sid,
                security_id=sid,
                roles=[],
                theme_ids=[],
                selection_reason="",
                watch_ids=[],
                evidence_ids=[],
            ),
        )
        if role not in ref["roles"]:
            ref["roles"].append(role)
        if theme is not None and theme not in ref["theme_ids"]:
            ref["theme_ids"].append(theme)
        ref["selection_reason"] = "、".join(ref["roles"])
        ref["evidence_ids"] = sorted(set(ref["evidence_ids"]) | set(ids(row)))

    securities = inputs["securities"]
    amount_key = lambda row: (
        -row["amount"] if _number(row.get("amount")) else 0,
        row["security_id"],
    )
    boards = sorted(
        [r for r in securities if _number(r.get("board_height")) and r["board_height"] >= 2],
        key=lambda r: (-r["board_height"], *amount_key(r)),
    )
    height = boards[0]["board_height"] if boards else None
    leaders = [r for r in boards if r["board_height"] == height][:3]
    for row in leaders:
        add_reference(row, "emotion_height")
    selected = {r["security_id"] for r in leaders}
    for row in [r for r in boards if r["security_id"] not in selected][:3]:
        add_reference(row, "emotion_promotion")
    negative = sorted(
        [r for r in securities if r.get("negative") and _number(r.get("return_ratio"))],
        key=lambda r: (r["return_ratio"], *amount_key(r)),
    )[:3]
    for row in negative:
        add_reference(row, "emotion_negative")
        add_reference(row, "risk_reference")
    for theme in themes:
        if theme["role"] not in {"mainline", "secondary"}:
            continue
        rows = [
            r
            for r in inputs["members"]
            if r["date"] == evidence.reference_date.isoformat()
            and inputs.get("aliases", {}).get(r["theme_id"], r["theme_id"]) == theme["theme_id"]
            and r.get("eligible") is True
            and _number(r.get("return_ratio"))
        ]
        rows.sort(key=lambda r: (-r["return_ratio"], *amount_key(r)))
        if rows:
            add_reference(rows[0], "theme_leader", theme["theme_id"])
            rest = sorted(rows[1:], key=amount_key)
            if rest:
                add_reference(rest[0], "theme_capacity", theme["theme_id"])
    for security_id in V_INDEX_SYMS:
        for row in inputs["indices"]:
            if row["security_id"] == security_id:
                add_reference(row, "index_style")
                if security_id == "000001.SH":
                    add_reference(row, "risk_reference")
    for row in inputs["event_securities"][:3]:
        add_reference(row, "event_reference")

    forecasts: list[dict[str, Any]] = []
    try:
        end = next_sessions(evidence.trading_date, 2)[-1].isoformat()
    except (CalendarUnavailable, IndexError):
        end = None
    start = evidence.trading_date.isoformat()

    def forecast(
        target: str,
        outcome: str,
        support: set[str],
        counter: set[str],
        theme: str | None = None,
        context: set[str] | None = None,
    ) -> None:
        same_day = target in {"theme_continuation", "opening_structure"}
        references = support | counter | (context or set())
        if not references or (not same_day and end is None):
            return
        forecasts.append(
            dict(
                forecast_id=":".join((target, theme or "market", outcome)),
                target=target,
                theme_id=theme,
                from_date=start,
                until_date=start if same_day else end,
                outcome_key=outcome,
                decision_rule=forecast_decision_rule(target, outcome),
                probability=dict(
                    status="insufficient_data",
                    value=None,
                    reason_code="insufficient_data",
                    sample_days=0,
                    artifact_version=None,
                ),
                supports=sorted(support - counter),
                counters=sorted(counter - support),
                evidence_ids=sorted(references),
            )
        )

    day = evidence.reference_date.isoformat()
    quote_ids = {
        row["evidence_id"]
        for row in evidence.evidence
        if row.get("source_id") == "stock_daily" and row.get("business_date") == day
    }
    signals = _theme_signals(inputs, themes, day, quote_ids)
    if any(t["role"] in {"mainline", "secondary"} for t in themes):
        mainline_support: set[str] = set()
        rotation_support: set[str] = set()
        weak_support: set[str] = set()
        for row in themes:
            support, counter = signals[row["theme_id"]]
            if row["role"] == "mainline":
                mainline_support.update(support)
            elif row["role"] in {"secondary", "rotation"}:
                rotation_support.update(support)
            if row["role"] in {"mainline", "secondary", "rotation", "fading"}:
                weak_support.update(counter)
        context = mainline_support | rotation_support | weak_support
        forecast(
            "opening_structure", "continuation", mainline_support, weak_support, context=context
        )
        forecast(
            "opening_structure", "rotation", rotation_support, mainline_support, context=context
        )
        forecast(
            "opening_structure",
            "weak",
            weak_support,
            mainline_support | rotation_support,
            context=context,
        )
    for theme in themes:
        support, counter = signals[theme["theme_id"]]
        if theme["role"] == "mainline":
            forecast("theme_continuation", "occurs", support, counter, theme["theme_id"])
        elif theme["role"] in {"secondary", "rotation", "new_catalyst"}:
            forecast("theme_promotion", "occurs", support, counter, theme["theme_id"])
    sh = refs.get("000001.SH")
    if sh:
        benchmark = set(sh["evidence_ids"])
        by_outcome: dict[str, set[str]] = defaultdict(set)
        for row in evidence.evidence:
            eid = row["evidence_id"]
            if eid in benchmark:
                for fact in row.get("facts", []):
                    if fact["label"] == "return_ratio" and _number(fact["value"]):
                        by_outcome[market_direction_outcome(fact["value"])].add(eid)
        directional = set().union(*by_outcome.values())
        for outcome in ("up", "flat", "down"):
            support = by_outcome[outcome]
            forecast("market_direction", outcome, support, directional - support, context=benchmark)
    watches: list[dict[str, Any]] = []

    def watch(metric: str, selected_refs: list[dict[str, Any]], binary: bool = False) -> None:
        if not selected_refs:
            return
        watch_id = "watch:" + metric
        for ref in selected_refs:
            ref["watch_ids"].append(watch_id)

        def condition(operator: str, threshold: int) -> dict[str, Any]:
            return dict(
                metric_key=metric,
                operator=operator,
                threshold=threshold,
                unit="boolean" if binary else "ratio",
            )

        watches.append(
            dict(
                watch_id=watch_id,
                window=dict(
                    start=start
                    + ("T09:15:00+08:00" if metric == "auction_premium" else "T09:30:00+08:00"),
                    end=start
                    + ("T09:25:00+08:00" if metric == "auction_premium" else "T09:45:00+08:00"),
                ),
                metric_key=metric,
                reference_ids=[r["reference_id"] for r in selected_refs],
                confirm_if=condition(
                    "eq" if binary else "gt", 1 if binary or metric == "open_turnover" else 0
                ),
                falsify_if=condition(
                    "eq" if binary else "lt", 1 if metric == "open_turnover" else 0
                ),
                evidence_ids=sorted({eid for r in selected_refs for eid in r["evidence_ids"]}),
            )
        )

    auction_refs = []
    for row in inputs["auction_samples"]:
        add_reference(row, "auction_sample")
        auction_refs.append(refs[row["security_id"]])
    watch("auction_premium", auction_refs)
    watch(
        "mainline_open",
        [
            r
            for r in refs.values()
            if any(t["role"] == "mainline" and t["theme_id"] in r["theme_ids"] for t in themes)
        ],
        True,
    )
    watch(
        "rotation_open",
        [
            r
            for r in refs.values()
            if any(
                t["role"] in {"secondary", "rotation"} and t["theme_id"] in r["theme_ids"]
                for t in themes
            )
        ],
        True,
    )
    history = {row.get("date"): row for row in inputs["turnover_history"]}
    if len(history) >= 5:
        recent = [history[d] for d in sorted(history)[-5:]]
        ref = dict(
            reference_id="metric:open_turnover",
            security_id=None,
            roles=["market_turnover"],
            theme_ids=[],
            selection_reason="最近五个完整交易日同窗成交额中位数",
            watch_ids=[],
            evidence_ids=sorted({eid for row in recent for eid in ids(row)}),
        )
        refs["metric:open_turnover"] = ref
        watch("open_turnover", [ref])
    if sh and "399006.SZ" in refs:
        watch("style_spread", [sh, refs["399006.SZ"]])

    def output(items: list[dict[str, Any]], partial: bool = False) -> dict[str, Any]:
        return (
            section(
                "partial" if partial else "available",
                items,
                "incomplete_coverage" if partial else None,
            )
            if items
            else section("missing", reason_code="missing_source")
        )

    return dict(
        themes=output(
            theme_items,
            any(t["role"] == "unverified" for t in themes)
            or all(t["role"] == "new_catalyst" for t in themes),
        ),
        forecasts=output(forecasts),
        opening_watch=output(watches, True),
        market_indicators=output(list(refs.values()), True),
    )
