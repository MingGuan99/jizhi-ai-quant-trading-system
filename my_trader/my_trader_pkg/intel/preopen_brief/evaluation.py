"""独立历史标签、滚动基率及校准产物。

离线 JSON 输入为 {reports: [...], outcomes: {起报日: {...}}}。
每份冻结报告附 evaluation_inputs（opening、reference_close）和 proofs；结果附
opening_bars、index_closes、theme_days（结果日 -> classify_themes 的原始 inputs）
和 proofs。proofs 为非空来源列表，每条含 source_id/record_id/sha256/available_at，
lineage 必须为 scheduled，pit_exact 必须为 true。模拟输入仅能证明算法行为，
不能证明历史真实性；真实来源审计仍由离线操作者承担。评估不会访问生产库。
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import date, datetime, time, timedelta
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import tempfile
from typing import Any, cast

from my_trader_pkg.common.tz_utils import CN_TZ
from . import calendar as official_calendar
from .contracts import (
    OPEN_LABEL_END,
    OPEN_LABEL_START,
    OPEN_RANK_SHARE,
    OPEN_THEME_COVERAGE,
    THEME_MEMBER_COVERAGE,
    THEME_MIN_MEMBERS,
    THEME_UP_BREADTH,
    market_direction_outcome,
)

DEFINITION_VERSION = "v1"
FEATURE_VERSION = "v1"
_LOGGER = logging.getLogger(__name__)
TARGETS = {
    "opening_structure": ("continuation", "rotation", "weak"),
    "theme_continuation": ("occurs",),
    "theme_promotion": ("occurs",),
    "market_direction": ("up", "flat", "down"),
}


def _finite(value: Any, *, positive: bool = False) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and (not positive or value > 0)
    )


def _stamp(value: Any) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError("时刻缺少时区")
    return parsed.astimezone(CN_TZ)


def _json(data: Any) -> str:
    return json.dumps(
        data, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":")
    )


def _digest(data: Any) -> str:
    return hashlib.sha256(_json(data).encode()).hexdigest()


def _proofs_valid(proofs: Any, cutoff: datetime) -> bool:
    if not isinstance(proofs, list) or not proofs:
        return False
    try:
        for item in proofs:
            if (
                item.get("lineage") != "scheduled"
                or item.get("pit_exact") is not True
                or not item.get("source_id")
                or not item.get("record_id")
                or not isinstance(item.get("sha256"), str)
                or len(item["sha256"]) != 64
                or any(c not in "0123456789abcdef" for c in item["sha256"])
                or _stamp(item["available_at"]) > cutoff
            ):
                return False
        return True
    except (KeyError, TypeError, ValueError) as exc:
        _LOGGER.warning("盘前评估来源凭据合同损坏，拒绝计入历史样本：%s", type(exc).__name__)
    return False


def opening_label(frozen: dict, bars: list[dict], trading_date: date) -> str | None:
    """仅使用精确覆盖 [09:44,09:45) 的已归一化分钟线。"""
    if frozen.get("classification_confirmed") is not True:
        return None
    themes = frozen.get("themes", [])
    if not themes or len({t["theme_id"] for t in themes}) != len(themes):
        return None
    start = datetime.combine(trading_date, OPEN_LABEL_START, CN_TZ)
    end = datetime.combine(trading_date, OPEN_LABEL_END, CN_TZ)
    prices: dict[str, float] = {}
    duplicate: set[str] = set()
    for bar in bars:
        try:
            if _stamp(bar["start_at"]) != start or _stamp(bar["end_at"]) != end:
                continue
            if not _finite(bar.get("close"), positive=True):
                continue
            key = bar["security_id"]
            if key in prices:
                duplicate.add(key)
            prices[key] = bar["close"]
        except (KeyError, ValueError, TypeError) as exc:
            _LOGGER.warning("盘前开盘标签分钟线合同损坏，保留行情缺口：%s", type(exc).__name__)
            continue
    for key in duplicate:
        prices.pop(key, None)
    usable: list[tuple[str, str, float, float]] = []
    for theme in themes:
        members = [m for m in theme.get("members", []) if m.get("eligible", True)]
        if len({m["security_id"] for m in members}) != len(members):
            return None
        returns = [
            prices[m["security_id"]] / m["previous_close"] - 1
            for m in members
            if m["security_id"] in prices and _finite(m.get("previous_close"), positive=True)
        ]
        if len(returns) < THEME_MIN_MEMBERS or len(returns) < THEME_MEMBER_COVERAGE * len(members):
            if theme["role"] == "mainline":
                return None
            continue
        usable.append(
            (
                theme["theme_id"],
                theme["role"],
                sum(returns) / len(returns),
                sum(r > 0 for r in returns) / len(returns),
            )
        )
    if len(usable) < OPEN_THEME_COVERAGE * len(themes):
        return None
    usable.sort(key=lambda item: (-item[2], item[0]))
    top = usable[: math.ceil(len(usable) * OPEN_RANK_SHARE)]
    qualified = [item for item in top if item[3] > THEME_UP_BREADTH]
    if any(item[1] == "mainline" for item in qualified):
        return "continuation"
    return "rotation" if qualified else "weak"


def market_label(reference_close: float, closes: dict, days: list[date]) -> str | None:
    """第三交易日与 D 收盘比较；中间日缺失亦不可判定。"""
    if len(days) != 3 or not _finite(reference_close, positive=True):
        return None
    values = [closes.get(day.isoformat()) for day in days]
    if not all(_finite(value, positive=True) for value in values):
        return None
    return market_direction_outcome(cast(float, values[-1]) / reference_close - 1)


def theme_label(results: dict[str, bool | None], days: list[date]) -> int | None:
    values = [results.get(day.isoformat()) for day in days]
    if any(value is True for value in values):
        return 1
    return 0 if values and all(value is False for value in values) else None


def rolling_base_rate(rows: list[dict], classes: tuple[str, ...]) -> dict[str, float]:
    """最多 60 个独立起报日；先按日聚合同类候选。"""
    grouped: dict[str, list] = defaultdict(list)
    for row in rows:
        grouped[row["day"]].append(row["label"])
    days = sorted(grouped)[-60:]
    if len(classes) == 1:
        rates = [sum(grouped[d]) / len(grouped[d]) for d in days]
        return {"occurs": sum(rates) / len(rates) if rates else 0.5}
    return {
        key: (1 + sum(sum(v == key for v in grouped[d]) / len(grouped[d]) for d in days))
        / (len(days) + len(classes))
        for key in classes
    }


def _empty_target(reason: str = "insufficient_data") -> dict:
    return {
        "status": reason,
        "reason_code": reason,
        "training_range": None,
        "calibration_range": None,
        "validation_range": None,
        "sample_days": 0,
        "method": "rolling_60_base_rate_v1",
        "outcomes": {},
        "metrics": {},
        "bins": {},
        "input_digest": "",
    }


def _items(report: dict) -> list[dict]:
    sections = report.get("sections", report)
    forecasts = sections.get("forecasts", {})
    return forecasts.get("items", []) if isinstance(forecasts, dict) else []


def _theme_results(raw: dict, theme_id: str, days: list[date], calendar: Any) -> dict:
    from .analysis import classify_themes

    results = {}
    for day in days:
        snapshot = raw.get("theme_days", {}).get(day.isoformat())
        if not isinstance(snapshot, dict):
            continue
        deadline = datetime.combine(calendar.next_sessions(day, 1)[0], time(6, 40), CN_TZ)
        if not _proofs_valid(snapshot.get("proofs"), deadline):
            continue
        inputs = snapshot.get("inputs", {})
        sessions = inputs.get("sessions", [])
        expected = [d.isoformat() for d in calendar.previous_sessions(day, 2)] + [day.isoformat()]
        if [str(d) for d in sessions][-3:] != expected:
            continue
        aliases = snapshot.get("aliases", {})
        resolved = aliases.get(theme_id, theme_id)
        if not isinstance(resolved, str):
            continue
        matches = [t for t in classify_themes(inputs) if t["theme_id"] == resolved]
        if (
            len(matches) == 1
            and matches[0].get("comparable_days") == 3
            and _finite(matches[0].get("coverage"))
            and matches[0]["coverage"] >= 0.8
            and _finite(matches[0].get("breadth"))
        ):
            results[day.isoformat()] = matches[0]["role"] == "mainline"
    return results


def _historical_rows(
    reports: list[dict], outcomes: dict, definition_version: str, calendar: Any
) -> dict:
    rows: dict[str, list[dict]] = {target: [] for target in TARGETS}
    counts: dict[str, int] = defaultdict(int)
    for report in reports:
        counts[report.get("trading_date", "")] += 1
    for report in reports:
        try:
            day = date.fromisoformat(report["trading_date"])
            cutoff = datetime.combine(day, time(6, 40), CN_TZ)
            raw = outcomes.get(day.isoformat(), {})
            if (
                counts[day.isoformat()] != 1
                or report.get("definition_version") != definition_version
                or report.get("feature_version") != FEATURE_VERSION
                or _stamp(report["cutoff_at"]) != cutoff
                or calendar.classify_day(day) not in ("trading", "trading_day")
                or not _proofs_valid(report.get("proofs"), cutoff)
            ):
                continue
            window = [day] + calendar.next_sessions(day, 2)
            maturity = datetime.combine(
                calendar.next_sessions(window[-1], 1)[0], time(6, 40), CN_TZ
            )
            opening_deadline = datetime.combine(
                calendar.next_sessions(day, 1)[0], time(6, 40), CN_TZ
            )
            inputs = report.get("evaluation_inputs", {})
            seen: set[tuple[str, str]] = set()
            for forecast in _items(report):
                target = forecast["target"]
                if target not in TARGETS:
                    continue
                identity = (target, forecast.get("theme_id") or "")
                if identity in seen:
                    continue
                seen.add(identity)
                final = (
                    opening_deadline
                    if target in ("opening_structure", "theme_continuation")
                    else maturity
                )
                if not _proofs_valid(raw.get("proofs"), final):
                    continue
                label: str | int | None
                if target == "opening_structure":
                    label = opening_label(
                        inputs.get("opening", {}), raw.get("opening_bars", []), day
                    )
                elif target == "market_direction":
                    label = market_label(
                        inputs.get("reference_close"), raw.get("index_closes", {}), window
                    )
                else:
                    result_days = [day] if target == "theme_continuation" else window
                    label = theme_label(
                        _theme_results(raw, forecast["theme_id"], result_days, calendar),
                        result_days,
                    )
                if label is not None:
                    rows[target].append(
                        {"day": day.isoformat(), "mature_at": final.isoformat(), "label": label}
                    )
        except (KeyError, ValueError, TypeError, AttributeError) as exc:
            _LOGGER.warning(
                "盘前历史预测或独立结果合同损坏，拒绝该日起报样本：%s", type(exc).__name__
            )
            continue
    return rows


def _daily(rows: list[dict], classes: tuple[str, ...]) -> dict[str, dict[str, float]]:
    grouped: dict[str, list] = defaultdict(list)
    for row in rows:
        grouped[row["day"]].append(row["label"])
    return {
        day: {
            key: (
                sum(values) / len(values)
                if len(classes) == 1
                else sum(value == key for value in values) / len(values)
            )
            for key in classes
        }
        for day, values in grouped.items()
    }


def _score(prediction: dict, actual: dict) -> float:
    return sum((prediction[key] - actual[key]) ** 2 for key in prediction)


def _fit_target(rows: list[dict], classes: tuple[str, ...], valid_as_of: date) -> dict:
    end = datetime.combine(valid_as_of, time(23, 59, 59), CN_TZ)
    rows = [row for row in rows if _stamp(row["mature_at"]) <= end]
    days = sorted({row["day"] for row in rows})
    result = _empty_target()
    result["sample_days"] = len(days)
    result["input_digest"] = _digest(rows)
    if len(days) < 120:
        return result
    calibration_start, validation_start = days[-60], days[-30]
    # 跨段标签退出；绝不把未来兑现结果带入此前训练。
    train = [
        d
        for d in days
        if d < calibration_start
        and all(
            _stamp(r["mature_at"]).date().isoformat() < calibration_start
            for r in rows
            if r["day"] == d
        )
    ]
    calibrate = [
        d
        for d in days
        if calibration_start <= d < validation_start
        and all(
            _stamp(r["mature_at"]).date().isoformat() < validation_start
            for r in rows
            if r["day"] == d
        )
    ]
    validate = [d for d in days if d >= validation_start]
    # 留出跨段窗口后向前扩训练/校准区间，仍保持最少 60/30/30。
    if len(calibrate) < 30:
        needed = 30 - len(calibrate)
        extra = train[-needed:]
        calibrate = extra + calibrate
        boundary = calibrate[0] if calibrate else validation_start
        train = [
            d
            for d in train
            if d < boundary
            and all(
                _stamp(r["mature_at"]).date().isoformat() < boundary for r in rows if r["day"] == d
            )
        ]
    result.update(
        training_range=[train[0], train[-1]] if train else None,
        calibration_range=[calibrate[0], calibrate[-1]] if calibrate else None,
        validation_range=[validate[0], validate[-1]],
        sample_days=len(train) + len(calibrate) + len(validate),
    )
    if len(train) < 60 or len(calibrate) < 30 or len(validate) < 30:
        return result
    actual = _daily(rows, classes)
    for segment in (calibrate, validate):
        if any(sum(actual[d][key] > 0 for d in segment) < 5 for key in classes):
            return result
    predictions = {}
    for day in calibrate + validate:
        origin = datetime.combine(date.fromisoformat(day), time(6, 40), CN_TZ)
        predictions[day] = rolling_base_rate(
            [r for r in rows if r["day"] < day and _stamp(r["mature_at"]) < origin], classes
        )
    scores = [_score(predictions[d], actual[d]) for d in validate]
    # 当前候选就是经时序核验的滚动无条件基率；保留可复算比较，禁止假称模型提升。
    result["metrics"] = {
        "brier": sum(scores) / len(scores),
        "baseline_brier": sum(scores) / len(scores),
        "windows": [
            {"days": 15, "brier": sum(s) / 15, "baseline_brier": sum(s) / 15}
            for s in (scores[-30:-15], scores[-15:])
        ],
        "split_days": {
            "training": len(train),
            "calibration": len(calibrate),
            "validation": len(validate),
        },
        "class_days": {
            part: {key: sum(actual[d][key] > 0 for d in segment) for key in classes}
            for part, segment in (("calibration", calibrate), ("validation", validate))
        },
    }
    bins: dict[str, list[dict[str, Any]]] = {}
    for key in classes:
        values = []
        for bucket in range(5):
            selected = [d for d in validate if min(int(predictions[d][key] * 5), 4) == bucket]
            values.append(
                {
                    "lower": bucket / 5,
                    "upper": (bucket + 1) / 5,
                    "days": len(selected),
                    "prediction_mean": sum(predictions[d][key] for d in selected) / len(selected)
                    if selected
                    else None,
                    "occurrence_rate": sum(actual[d][key] for d in selected) / len(selected)
                    if selected
                    else None,
                }
            )
        bins[key] = values
    result["bins"] = bins
    result["status"] = "not_validated"
    result["reason_code"] = "out_of_sample_bin_failed"
    current = rolling_base_rate(rows, classes)
    for key, value in current.items():
        selected_bucket = bins[key][min(int(value * 5), 4)]
        if (
            selected_bucket["days"] < 10
            or abs(selected_bucket["prediction_mean"] - selected_bucket["occurrence_rate"]) > 0.15
        ):
            return result
    result.update(
        status="calibrated",
        reason_code=None,
        outcomes={key: {"value": value, "baseline": value} for key, value in current.items()},
    )
    return result


def evaluate_forecasts(
    reports: list[dict],
    outcomes: dict,
    *,
    definition_version: str,
    calendar: Any = None,
    valid_as_of: date | None = None,
) -> dict:
    """重算标签与按日起报的校准；不回写任何冻结报告。"""
    calendar = calendar or official_calendar
    valid_as_of = valid_as_of or datetime.now(CN_TZ).date()
    rows = _historical_rows(reports, outcomes, definition_version, calendar)
    return {
        "schema_version": 1,
        "definition_version": definition_version,
        "feature_version": FEATURE_VERSION,
        "valid_as_of": valid_as_of.isoformat(),
        "targets": {
            key: _fit_target(value, TARGETS[key], valid_as_of) for key, value in rows.items()
        },
    }


def _valid_target(target: dict, classes: tuple[str, ...], valid_as_of: date) -> bool:
    if target.get("status") != "calibrated" or target.get("method") != "rolling_60_base_rate_v1":
        return False
    counts = target.get("metrics", {}).get("split_days", {})
    if (
        any(
            type(counts.get(k)) is not int or counts[k] < n
            for k, n in (("training", 60), ("calibration", 30), ("validation", 30))
        )
        or type(target.get("sample_days")) is not int
        or target["sample_days"] < 120
        or not isinstance(target.get("input_digest"), str)
        or len(target["input_digest"]) != 64
    ):
        return False
    ranges = [target.get(k) for k in ("training_range", "calibration_range", "validation_range")]
    if any(not isinstance(r, list) or len(r) != 2 for r in ranges):
        return False
    parsed = [[date.fromisoformat(d) for d in r] for r in cast(list[list[str]], ranges)]
    if (
        any(r[0] > r[1] for r in parsed)
        or not parsed[0][1]
        < parsed[1][0]
        <= parsed[1][1]
        < parsed[2][0]
        <= parsed[2][1]
        <= valid_as_of
    ):
        return False
    metrics = target["metrics"]
    comparisons = [metrics] + metrics.get("windows", [])
    if len(comparisons) != 3 or any(
        not _finite(m.get("brier"))
        or not _finite(m.get("baseline_brier"))
        or not 0 <= m["brier"] <= len(classes)
        or not 0 <= m["baseline_brier"] <= len(classes)
        or m["brier"] > m["baseline_brier"] + 1e-12
        for m in comparisons
    ):
        return False
    for part in ("calibration", "validation"):
        if any(
            type(metrics.get("class_days", {}).get(part, {}).get(key)) is not int
            or metrics["class_days"][part][key] < 5
            for key in classes
        ):
            return False
    values = target.get("outcomes", {})
    if set(values) != set(classes):
        return False
    for key in classes:
        value = values[key].get("value")
        baseline = values[key].get("baseline")
        if (
            not _finite(value)
            or not 0 <= value <= 1
            or not _finite(baseline)
            or not 0 <= baseline <= 1
        ):
            return False
        buckets = target.get("bins", {}).get(key, [])
        if len(buckets) != 5:
            return False
        if any(
            b.get("lower") != i / 5
            or b.get("upper") != (i + 1) / 5
            or type(b.get("days")) is not int
            or b["days"] < 0
            for i, b in enumerate(buckets)
        ):
            return False
        bucket = buckets[min(int(value * 5), 4)]
        if (
            bucket["days"] < 10
            or any(
                not _finite(bucket.get(k)) or not 0 <= bucket[k] <= 1
                for k in ("prediction_mean", "occurrence_rate")
            )
            or abs(bucket["prediction_mean"] - bucket["occurrence_rate"]) > 0.15
        ):
            return False
    return len(classes) == 1 or math.isclose(
        sum(values[k]["value"] for k in classes), 1, abs_tol=1e-9
    )


def _read_json(path: Path) -> dict:
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("重复 JSON 字段")
            result[key] = value
        return result

    if path.stat().st_size > 20_000_000:
        raise ValueError("JSON 超出大小限制")
    result = json.loads(
        path.read_text(encoding="utf-8"),
        object_pairs_hook=pairs,
        parse_constant=lambda value: (_ for _ in ()).throw(ValueError(value)),
    )
    if not isinstance(result, dict):
        raise ValueError("JSON 根必须是对象")
    return result


def load_probabilities(cfg: Any, cutoff_at: datetime, analysis: dict) -> dict[str, dict]:
    """运行侧只读；任一多分类值无效则整组关闭。"""
    items = _items(analysis)
    result = {
        item["forecast_id"]: {
            "status": "insufficient_data",
            "value": None,
            "reason_code": "calibration_missing",
            "sample_days": 0,
            "artifact_version": None,
        }
        for item in items
    }
    path = Path(cfg.report_dir) / "preopen_brief" / "calibration.json"
    try:
        artifact = _read_json(path)
    except FileNotFoundError:
        return result
    except (OSError, ValueError, TypeError):
        artifact = {}
    digest = _digest(artifact)
    try:
        valid_as_of = date.fromisoformat(artifact["valid_as_of"])
        header_ok = (
            artifact.get("schema_version") == 1
            and artifact.get("definition_version") == DEFINITION_VERSION
            and artifact.get("feature_version") == FEATURE_VERSION
            and cutoff_at.tzinfo is not None
            and valid_as_of < cutoff_at.astimezone(CN_TZ).date()
        )
        if not header_ok:
            raise ValueError("产物版本或日期不合格")
        calendar = getattr(cfg, "preopen_brief_calendar", official_calendar)
        today = cutoff_at.astimezone(CN_TZ).date()
        expiry = calendar.next_sessions(valid_as_of, 21)[-1]
        stale = today >= expiry
    except (KeyError, TypeError, ValueError, AttributeError, IndexError):
        valid_as_of, header_ok, stale = date.min, False, False
    for item in items:
        probability = result[item["forecast_id"]]
        target_name = item.get("target")
        target = (
            artifact.get("targets", {}).get(target_name, {})
            if isinstance(artifact.get("targets"), dict)
            else {}
        )
        if not isinstance(target, dict):
            target = {}
        state = "not_validated"
        value = None
        try:
            if header_ok and target_name in TARGETS:
                if target.get("status") == "insufficient_data":
                    state = "insufficient_data"
                elif _valid_target(target, TARGETS[target_name], valid_as_of):
                    validation_end = date.fromisoformat(target["validation_range"][1])
                    target_expiry = calendar.next_sessions(validation_end, 21)[-1]
                    state = "stale" if stale or today >= target_expiry else "calibrated"
                    # 只有来源分析认可的完整输入目标可显示概率。
                    context = analysis.get("calibration_context", {})
                    if (
                        context.get("definition_version") != DEFINITION_VERSION
                        or context.get("feature_version") != FEATURE_VERSION
                        or target_name not in context.get("eligible_targets", [])
                    ):
                        state = "not_validated"
                    if state == "calibrated":
                        value = target["outcomes"][item["outcome_key"]]["value"]
        except (KeyError, TypeError, ValueError, AttributeError, OverflowError):
            state, value = "not_validated", None
        probability.update(
            status=state,
            value=value,
            reason_code=None if state == "calibrated" else state,
            sample_days=target.get("sample_days", 0)
            if type(target.get("sample_days")) is int
            else 0,
            artifact_version=digest,
        )
    return result


def publish_calibration(report: dict, path: Path) -> None:
    """只向显式离线路径原子发布，发布前重验全部数值目标。"""
    valid_as_of = date.fromisoformat(report["valid_as_of"])
    if (
        report.get("schema_version") != 1
        or report.get("definition_version") != DEFINITION_VERSION
        or report.get("feature_version") != FEATURE_VERSION
        or set(report.get("targets", {})) != set(TARGETS)
    ):
        raise ValueError("校准根合同不合格")
    for key, target in report["targets"].items():
        if target.get("status") == "calibrated":
            if not _valid_target(target, TARGETS[key], valid_as_of):
                raise ValueError("校准目标不合格")
        elif (
            target.get("status") not in ("insufficient_data", "not_validated")
            or target.get("outcomes") != {}
        ):
            raise ValueError("未通过目标不得带数值")
    encoded = _json(report)
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        dir=path.parent,
        prefix=".calibration-",
        suffix=".tmp",
        delete=False,
    ) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise
    try:
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="离线盘前预测标签与校准；不读取生产数据库")
    parser.add_argument(
        "--input", type=Path, required=True, help="冻结 reports 与独立 outcomes JSON"
    )
    parser.add_argument("--output", type=Path, required=True, help="显式独立校准产物路径")
    parser.add_argument("--valid-as-of", type=date.fromisoformat, required=True)
    args = parser.parse_args()
    payload = _read_json(args.input)
    report = evaluate_forecasts(
        payload["reports"],
        payload["outcomes"],
        definition_version=DEFINITION_VERSION,
        valid_as_of=args.valid_as_of,
    )
    publish_calibration(report, args.output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
