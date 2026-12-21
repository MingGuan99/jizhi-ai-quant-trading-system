"""独立盘前出刊任务：冻结、占用预算、生成和封存。"""

from __future__ import annotations
import hashlib
import json
import multiprocessing
import sqlite3
import time
import uuid
from datetime import datetime, timedelta
from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel import llm
from . import storage, prompt
from .analysis import classify_themes
from .calendar import classify_day
from .contracts import (
    CUTOFF,
    START,
    LAST_START,
    MODEL_DEADLINE,
    PUBLICATION_DEADLINE,
    report_shell,
    section,
)

RESPONSE_MODELS = frozenset({"deepseek-flash"})


def _request(user, queue):
    try:
        queue.put(
            (
                "ok",
                llm.call_usage(
                    prompt.SYSTEM,
                    user,
                    tier="flash",
                    exact_model="deepseek-flash",
                    response_format={"type": "json_object"},
                    retries=0,
                    max_tokens=4096,
                    reasoning_effort="low",
                    timeout=60.0,
                ),
            )
        )
    except llm.IntelLLMUnavailable as exc:
        queue.put(("error", exc.partial_usage))


def _bounded_call(user, timeout):
    wall_started = time.monotonic()
    ctx = multiprocessing.get_context("spawn")
    queue = ctx.Queue()
    worker = ctx.Process(target=_request, args=(user, queue), daemon=True)
    worker.start()
    try:
        result = queue.get(timeout=max(0.0, timeout - (time.monotonic() - wall_started)))
        if result[0] == "ok":
            return result[1]
        raise llm.IntelLLMUnavailable("model_unavailable", partial_usage=result[1])
    except __import__("queue").Empty:
        raise llm.IntelLLMUnavailable("wall_clock_timeout") from None
    finally:
        if worker.is_alive():
            worker.terminate()
        worker.join(timeout=0)
        queue.close()


def _cost(cfg, attempt):
    # 仅绑定既有 insert_cost；禁止 IntelStore 构造器触发整库迁移。
    from my_trader_pkg.intel.store import IntelStore

    conn = sqlite3.connect(cfg.db_path.resolve().as_uri() + "?mode=rw", uri=True, timeout=1)
    try:
        adapter = object.__new__(IntelStore)
        adapter._conn = conn
        llm.record_cost(
            adapter,
            attempt["usage"],
            tier="PREOPEN_BRIEF",
            cluster_id=attempt["attempt_id"],
            ts=attempt["started_at"],
            exit_code=attempt["reason_code"],
            default_model="deepseek-flash",
        )
    finally:
        conn.close()


def calibration_context(bundle, analysis):
    """只为有已验当前事实支撑的已定义目标启用校准加载。"""
    known_evidence = {item["evidence_id"] for item in bundle.evidence}
    current_evidence = {
        item["evidence_id"]
        for item in bundle.evidence
        if item["business_date"] == bundle.reference_date.isoformat()
    }
    eligible_targets = []
    if any(
        row.get("security_id") == "000001.SH"
        and row.get("evidence_ids")
        and set(row["evidence_ids"]) <= current_evidence
        for row in bundle.inputs.get("indices", [])
    ):
        eligible_targets.append("market_direction")
    verified_themes = [
        item
        for item in analysis["themes"]["items"]
        if item["role"] != "unverified"
        and item["comparable_days"] >= 3
        and item["evidence_ids"]
        and set(item["evidence_ids"]) <= known_evidence
        and set(item["evidence_ids"]) & current_evidence
    ]
    if any(item["role"] == "mainline" for item in verified_themes):
        eligible_targets.append("theme_continuation")
    if any(item["role"] in {"secondary", "rotation", "new_catalyst"} for item in verified_themes):
        eligible_targets.append("theme_promotion")
    ranked_themes = [item for item in classify_themes(bundle.inputs) if item["rank"] is not None]
    covered_themes = [
        item
        for item in ranked_themes
        if item["covered"]
        and item["comparable_days"] == 3
        and set(item["evidence_ids"]) <= known_evidence
        and set(item["evidence_ids"]) & current_evidence
    ]
    covered_ids = {item["theme_id"] for item in covered_themes}
    if (
        ranked_themes
        and len(covered_themes) * 5 >= len(ranked_themes) * 4
        and all(
            item["theme_id"] in covered_ids for item in ranked_themes if item["role"] == "mainline"
        )
    ):
        eligible_targets.append("opening_structure")
    return {
        "definition_version": "v1",
        "feature_version": "v1",
        "eligible_targets": eligible_targets,
    }


def run_job(cfg, *, now=None, model_call=None, collector=None, analyser=None, classify=None):
    now = now or (lambda: datetime.now(CN_TZ))
    started = now().astimezone(CN_TZ)
    day = started.date()
    root = storage.day_dir(cfg, day)
    root.mkdir(parents=True, exist_ok=True)
    with exclusive_file_lock(root / "job.lock"):
        existing = storage.read_report(cfg, day)
        if existing is not None:
            return 0 if existing.status == "ready" else 1
        status = (classify or classify_day)(day)
        if status != "trading":
            return 0 if status == "non_trading" else 2

        def failure(reason):
            storage.write_json(
                root / "failure.json",
                {
                    "reason_code": reason,
                    "started_at": started.isoformat(),
                    "completed_at": now().isoformat(),
                },
            )
            return 2

        if not START <= started.time().replace(tzinfo=None) <= LAST_START:
            return failure("deadline_missed")
        frozen_before_collect = storage.read_json(root / "input.json")
        if frozen_before_collect is not None:
            report = frozen_before_collect["facts_report"]
            if not any(report["sections"][key]["items"] for key in ("market", "events", "themes")):
                return failure("sources_missing")
            if now() >= datetime.combine(day, PUBLICATION_DEADLINE, CN_TZ):
                return failure("deadline_missed")
            report["generated_at"] = now().isoformat()
            storage.publish(cfg, day, report)
            return 1
        if collector is None:
            from .evidence import collect_evidence

            collector = collect_evidence
        if analyser is None:
            from .analysis import build_analysis

            analyser = build_analysis
        cutoff = datetime.combine(day, CUTOFF, CN_TZ)
        bundle = collector(cfg, day, cutoff)
        analysis = analyser(bundle)
        from .evaluation import load_probabilities

        from copy import deepcopy

        calibration_analysis = deepcopy(analysis)
        calibration_analysis["calibration_context"] = calibration_context(bundle, analysis)
        probabilities = load_probabilities(cfg, cutoff, calibration_analysis)
        for item in analysis["forecasts"]["items"]:
            if item["forecast_id"] in probabilities:
                item["probability"] = probabilities[item["forecast_id"]]
        data, allowed = prompt.payload(bundle, analysis)
        encoded = json.dumps(data, ensure_ascii=False, sort_keys=True, allow_nan=False)
        digest = hashlib.sha256(encoded.encode()).hexdigest()
        report = report_shell(
            day, "facts_only", reference_date=bundle.reference_date, cutoff_at=cutoff
        )
        report.update(
            sources=bundle.sources, evidence=bundle.evidence, report_id=f"{day}.{digest[:16]}"
        )
        report["sections"].update(market=bundle.market, events=bundle.events, **analysis)
        report["sections"]["narrative"] = section("missing", reason_code="model_unavailable")
        attempts = storage.read_json(root / "attempts.json", [])
        frozen = storage.read_json(root / "input.json")
        # 未知 HTTP 结果或恢复任务只使用首次冻结事实，不自动补发。
        if frozen is not None:
            report = frozen["facts_report"]
        else:
            storage.write_json(
                root / "input.json",
                {
                    "input_digest": digest,
                    "prompt_version": prompt.PROMPT_VERSION,
                    "payload": data,
                    "facts_report": report,
                },
            )
        has_fact = any(report["sections"][key]["items"] for key in ("market", "events", "themes"))
        if not has_fact:
            return failure("sources_missing")
        eligible = bool(data["sections"]["market"]) and (
            bool(data["sections"]["events"]) or bundle.events["status"] == "confirmed_empty"
        )
        if frozen is None and eligible and not attempts:
            for _ in range(2):
                remaining = (datetime.combine(day, MODEL_DEADLINE, CN_TZ) - now()).total_seconds()
                if remaining < 60:
                    break
                attempt = {
                    "attempt_id": uuid.uuid4().hex,
                    "trading_date": day.isoformat(),
                    "reference_date": bundle.reference_date.isoformat(),
                    "cutoff_at": cutoff.isoformat(),
                    "schema_version": 1,
                    "requested_model": "deepseek-flash",
                    "started_at": now().isoformat(),
                    "input_digest": digest,
                    "prompt_version": prompt.PROMPT_VERSION,
                    "reason_code": "result_unknown",
                    "usage": {},
                    "cost_status": "pending",
                }
                attempts.append(attempt)
                storage.write_json(root / "attempts.json", attempts)
                before = time.monotonic()
                retry = False
                try:
                    if model_call is None:
                        text, usage = _bounded_call(encoded, 60)
                    else:
                        text, usage = model_call(
                            prompt.SYSTEM,
                            encoded,
                            tier="flash",
                            exact_model="deepseek-flash",
                            response_format={"type": "json_object"},
                            retries=0,
                            max_tokens=4096,
                            reasoning_effort="low",
                            timeout=60.0,
                        )
                    attempt["usage"] = usage
                    if time.monotonic() - before >= 60 or now() >= datetime.combine(
                        day, MODEL_DEADLINE, CN_TZ
                    ):
                        attempt["reason_code"] = "wall_clock_timeout"
                    elif usage.get("response_model") not in RESPONSE_MODELS:
                        attempt["reason_code"] = "model_identity_error"
                    elif usage.get("finish_reason") != "stop":
                        attempt["reason_code"] = "finish_reason_invalid"
                    elif not text.strip():
                        attempt["reason_code"] = "empty_response"
                        retry = True
                    else:
                        items = prompt.validate(text, data, allowed)
                        report.update(status="ready", model=usage["response_model"])
                        report["sections"]["narrative"] = section("available", items)
                        attempt["reason_code"] = "ok"
                except llm.IntelLLMUnavailable as exc:
                    attempt["usage"] = exc.partial_usage
                    attempt["reason_code"] = (
                        "wall_clock_timeout"
                        if str(exc) == "wall_clock_timeout"
                        else "model_unavailable"
                    )
                except (ValueError, TypeError, KeyError):
                    attempt["reason_code"] = "validation_failed"
                if report["status"] != "ready":
                    report["sections"]["narrative"] = section(
                        "missing", reason_code=attempt["reason_code"]
                    )
                storage.write_json(root / "attempts.json", attempts)
                try:
                    _cost(cfg, attempt)
                    attempt["cost_status"] = "recorded"
                except (OSError, sqlite3.Error, AttributeError, ValueError):
                    attempt["cost_status"] = "failed"
                attempt["completed_at"] = now().isoformat()
                storage.write_json(root / "attempts.json", attempts)
                if not retry:
                    break
        if now() >= datetime.combine(day, PUBLICATION_DEADLINE, CN_TZ):
            return failure("deadline_missed")
        report["generated_at"] = now().isoformat()
        storage.publish(cfg, day, report)
        return 0 if report["status"] == "ready" else 1


def main():
    from my_trader_pkg.intel.run_batch import _load_dotenv
    from my_trader_pkg.intel.config import IntelConfig

    _load_dotenv()
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--scheduled", action="store_true")
    args = parser.parse_args()
    code = run_job(IntelConfig.from_env())
    return 0 if args.scheduled and code == 1 else code


if __name__ == "__main__":
    raise SystemExit(main())
