"""历史池重算的应用服务，供 Web 与离线命令共用。"""

from __future__ import annotations

import json
import logging
import re
import sqlite3
from base64 import b32encode
from collections.abc import Callable
from datetime import date, datetime
from pathlib import Path
from threading import Event, Thread
from typing import Any, Protocol

from my_trader_pkg.common.atomic_io import atomic_write_file
from my_trader_pkg.common.edition_scope import momentum_confirm_chain_available
from my_trader_pkg.research import platform_experiment
from my_trader_pkg.research.pool_comparison_inputs import (
    BEIJING,
    VALID_STATES,
    Arm,
    ArmResult,
    FrozenPoolInput,
    PoolComparisonRequest,
    rule_registry,
    rule_version,
    run_pool_arm,
    validate_run,
)
from my_trader_pkg.research.pool_comparison_store import (
    ComparisonStore,
    Conflict,
    Lease,
    NotFound,
    Subject,
)

_LOG = logging.getLogger(__name__)
ARMS: tuple[Arm, ...] = ("baseline", "variant")


class NtStage(Protocol):
    def __call__(
        self,
        request: PoolComparisonRequest,
        frozen: FrozenPoolInput,
        baseline: ArmResult,
        variant: ArmResult,
        *,
        cancelled: Callable[[], bool],
    ) -> dict[str, Any]: ...


CAPABILITIES = {
    "full_domain": "available",
    "candidate_timestamps": "available",
    "strict_pit": "available",
    "materialized_series": "available",
    "frozen_nt_market": "building",
    "nautilus_backtest": "building",
}
_LAYER_OPTIONS = {
    "lt": ("primary", "watch", "core"),
    "mt": ("primary", "watch", "core"),
    "ms": ("primary", "watch", "core"),
    "st": ("primary", "watch", "core"),
    "bc": ("primary",),
    "mc": ("primary", "intermediate", "advanced"),
}


def _validate_request(request: PoolComparisonRequest) -> None:
    if request.layer not in _available_layers().get(request.lane, ()):
        raise ValueError("股票池层未登记")
    if request.decision_at(request.end_date) > datetime.now(BEIJING):
        raise ValueError("历史比较不能申请未来时点")


def _available_layers() -> dict[str, tuple[str, ...]]:
    return {
        lane: layers
        for lane, layers in _LAYER_OPTIONS.items()
        if lane != "mc" or momentum_confirm_chain_available()[0]
    }


def _json(value: Any) -> str:
    return platform_experiment.encoded(value).decode("utf-8")


def _hash(value: Any) -> str:
    return platform_experiment.digest(platform_experiment.encoded(value))


def _implementation() -> str:
    return _hash(platform_experiment._implementation("lt_primary"))


def _summary(attempt: dict[str, Any]) -> dict[str, Any]:
    return {
        "comparison_id": attempt["comparison_id"],
        "attempt_id": attempt["id"],
        "previous_attempt_id": attempt["parent_id"],
        "ordinal": attempt["ordinal"],
        "state": attempt["state"],
        "result_quality": attempt["result_quality"],
        "cancel_requested": bool(attempt["cancel_requested"]),
        "reason": attempt["reason"],
        "created_at": attempt["created_at"],
        "finished_at": attempt["finished_at"],
        "strict_comparable": bool(attempt.get("strict_comparable")),
    }


def _pool_day(row: dict[str, Any] | None) -> dict[str, Any] | None:
    if row is None:
        return None
    return {k: v for k, v in row.items() if k not in {"candidates", "artifact"}}


def _comparable(row: dict[str, Any] | None) -> bool:
    return row is not None and row.get("effective_state") in VALID_STATES


class PoolComparisonService:
    def __init__(
        self,
        root: Path,
        *,
        nt_stage: NtStage | None = None,
        market_state_dir: Path | None = None,
    ) -> None:
        self.root = root.resolve()
        self.nt_stage = nt_stage
        self.market_state_dir = market_state_dir.resolve() if market_state_dir is not None else None
        self.store = ComparisonStore(self.root / "comparisons.sqlite")

    def _capabilities(self) -> dict[str, str]:
        if self.nt_stage is None:
            return CAPABILITIES
        return {**CAPABILITIES, "frozen_nt_market": "available", "nautilus_backtest": "available"}

    def options(self) -> dict[str, Any]:
        registry = rule_registry()
        available = self.root / "inputs"
        inputs = sorted(
            path.stem
            for path in available.glob("*.json")
            if re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", path.stem)
        )
        return {
            **registry,
            "input_ids": inputs,
            "capabilities": [
                {
                    "lane": lane,
                    "layer": layer,
                    **(
                        self._capabilities()
                        if (lane, layer) == ("lt", "primary")
                        else dict.fromkeys(CAPABILITIES, "building")
                    ),
                }
                for lane, layers in _available_layers().items()
                for layer in layers
            ],
        }

    def _sealed(self, digest: str) -> Path:
        return self.root / "sealed" / f"{digest}.json"

    def preflight(self, owner: str, request: PoolComparisonRequest) -> dict[str, Any]:
        _validate_request(request)
        normalized = request.model_dump(mode="json")
        base = {"request": normalized, "preflight_id": None, "input_manifest_sha256": None}
        if (request.lane, request.layer) != ("lt", "primary"):
            return {
                **base,
                "capabilities": dict.fromkeys(CAPABILITIES, "building"),
                "blocker": "adapter_building",
            }
        try:
            frozen = FrozenPoolInput.from_path(self.root / "inputs" / f"{request.input_id}.json")
        except FileNotFoundError:
            return {**base, "capabilities": self._capabilities(), "blocker": "sealed_input_missing"}
        except (OSError, ValueError):
            _LOG.warning(
                "登记的股票池历史输入无法读取，input_id=%s", request.input_id, exc_info=True
            )
            return {**base, "capabilities": self._capabilities(), "blocker": "sealed_input_invalid"}
        validate_run(request, frozen)
        sha = frozen.sha256
        path = self._sealed(sha)
        try:
            atomic_write_file(
                path, lambda tmp: tmp.write_bytes(frozen.canonical()), durable=True, overwrite=False
            )
        except FileExistsError:
            try:
                FrozenPoolInput.from_path(path, expected_sha=sha)
            except (OSError, ValueError) as exc:
                raise Conflict("封存对象已损坏，请修复登记输入后重新预检") from exc
        rules = [
            rule_version(r, frozen.primary_capacity)
            for r in (request.baseline_rule_id, request.variant_rule_id)
        ]
        diff = {
            key: {"baseline": rules[0]["parameters"][key], "variant": value}
            for key, value in rules[1]["parameters"].items()
            if rules[0]["parameters"][key] != value
        }
        from my_trader_pkg.research.pool_comparison_lt import input_coverage

        coverage = input_coverage(request, frozen)
        coverage.update(implementation_sha256=_implementation(), rules=rules)
        preview = self.store.add_preflight(owner, _hash(normalized), sha, _json(coverage), ttl=900)
        return {
            **coverage,
            "preflight_id": preview,
            "input_manifest_sha256": sha,
            "request": normalized,
            "rule_diff": diff,
            "capabilities": self._capabilities(),
            "input_source": frozen.source,
        }

    def create(
        self,
        owner: str,
        key: str,
        request: PoolComparisonRequest,
        preview: str,
        sha: str,
    ) -> dict[str, Any]:
        normalized = request.model_dump(mode="json")

        def verify(implementation_sha: str) -> None:
            _validate_request(request)
            if _implementation() != implementation_sha:
                raise Conflict("初筛实现已更新，请重新预检")
            try:
                frozen = FrozenPoolInput.from_path(self._sealed(sha), expected_sha=sha)
                validate_run(request, frozen)
            except (OSError, ValueError) as exc:
                raise Conflict("封存对象已失效，请重新预检") from exc

        return _summary(
            self.store.create(
                owner, key, _json(normalized), _hash(normalized), preview, sha, verify
            )
        )

    def list_comparisons(self, subject: Subject, limit: int, offset: int) -> dict[str, Any]:
        return {
            "limit": limit,
            "offset": offset,
            "items": [
                self._public(cmp, attempt)
                for cmp, attempt in self.store.list_comparisons(subject, limit, offset)
            ],
        }

    @staticmethod
    def _public(cmp: dict[str, Any], attempt: dict[str, Any]) -> dict[str, Any]:
        return {
            **_summary(attempt),
            "current_attempt_id": cmp["current_attempt"],
            "owner": cmp["owner"],
            "request": json.loads(cmp["request"]),
            "input_manifest_sha256": cmp["input_sha"],
        }

    def detail(
        self, subject: Subject, identity: str, attempt_id: str | None = None
    ) -> dict[str, Any]:
        cmp, attempt, arms = self.store.detail(subject, identity, attempt_id)
        coverage = json.loads(cmp["coverage"])
        return {
            **self._public(cmp, attempt),
            "rules": coverage["rules"],
            "progress": {
                "requested_days": len(coverage["trade_dates"]),
                "finished_arms": len(arms),
                "total_arms": 2,
            },
            "arms": {
                arm["arm"]: {
                    "state": "FAILED" if arm["reason"] else "DONE",
                    "reason": arm["reason"],
                    "reused_from": arm["reused_from"],
                }
                for arm in arms
            },
        }

    def attempts(self, subject: Subject, identity: str) -> dict[str, Any]:
        return {"items": [_summary(row) for row in self.store.attempts(subject, identity)]}

    def cancel(self, subject: Subject, identity: str) -> dict[str, Any]:
        return _summary(self.store.cancel(subject, identity))

    def retry(self, subject: Subject, identity: str, key: str, previous: str) -> dict[str, Any]:
        return _summary(self.store.retry(subject, identity, key, previous))

    def _verified_arm(self, receipt: str, input_sha: str) -> ArmResult:
        ref = json.loads(receipt)
        directory = (self.root / ref["directory"]).resolve()
        if not directory.is_relative_to(self.root / "runs"):
            raise Conflict("实验索引访问范围非法")
        report_path = directory / "report.json"
        report_bytes = report_path.read_bytes()
        if platform_experiment.digest(report_bytes) != ref["report_sha256"]:
            raise Conflict("实验报告摘要不匹配")
        report = platform_experiment.decode_json(report_bytes)
        run = ArmResult(directory, {}, report)
        stage = report["stages"]["lt-primary"]
        index_bytes = run.index_path.read_bytes()
        if platform_experiment.digest(index_bytes) != stage["sha256"]:
            raise Conflict("逐日索引摘要不匹配")
        data = platform_experiment.decode_json(index_bytes)
        if data["input_manifest_sha256"] != input_sha:
            raise Conflict("实验的封存输入不匹配")
        return ArmResult(directory, data, report)

    def _results(
        self,
        subject: Subject,
        identity: str,
        attempt_id: str | None,
    ) -> tuple[dict[str, Any], dict[str, Any], dict[str, dict[str, Any]]]:
        cmp, attempt, arms = self.store.detail(subject, identity, attempt_id)
        rows = {}
        for arm in arms:
            if arm["receipt"] is not None:
                try:
                    rows[arm["arm"]] = self._verified_arm(arm["receipt"], cmp["input_sha"]).data[
                        "days"
                    ]
                except (OSError, ValueError, TypeError, KeyError) as exc:
                    raise Conflict("已登记的实验产物不可读") from exc
        return json.loads(cmp["coverage"]), attempt, rows

    def days(
        self,
        subject: Subject,
        identity: str,
        attempt_id: str | None,
        limit: int,
        offset: int,
    ) -> dict[str, Any]:
        coverage, attempt, rows = self._results(subject, identity, attempt_id)
        dates = coverage["trade_dates"]
        return {
            "attempt_id": attempt["id"],
            "total": len(dates),
            "limit": limit,
            "offset": offset,
            "unprocessed": sum(any(day not in rows.get(arm, {}) for arm in ARMS) for day in dates),
            "items": [
                {"date": day, **{arm: _pool_day(rows.get(arm, {}).get(day)) for arm in ARMS}}
                for day in dates[offset : offset + limit]
            ],
        }

    def diff(
        self,
        subject: Subject,
        identity: str,
        attempt_id: str | None,
        day: date,
    ) -> dict[str, Any]:
        coverage, attempt, rows = self._results(subject, identity, attempt_id)
        as_of = day.isoformat()
        if as_of not in coverage["trade_dates"]:
            raise NotFound("该日期不在请求交易日历内")
        baseline, variant = (rows.get(arm, {}).get(as_of) for arm in ARMS)
        common = _comparable(baseline) and _comparable(variant)
        left, right = baseline or {}, variant or {}
        left_members, right_members = set(left.get("members", [])), set(right.get("members", []))
        left_candidates, right_candidates = left.get("candidates", {}), right.get("candidates", {})
        return {
            "date": as_of,
            "attempt_id": attempt["id"],
            "baseline": _pool_day(baseline),
            "variant": _pool_day(variant),
            "data_status": "comparable_pool_members" if common else "unavailable",
            "added": sorted(right_members - left_members) if common else [],
            "removed": sorted(left_members - right_members) if common else [],
            "kept": sorted(right_members & left_members) if common else [],
            "items": [
                {
                    "code": code,
                    "baseline": left_candidates.get(code),
                    "variant": right_candidates.get(code),
                    "baseline_member": code in left_members,
                    "variant_member": code in right_members,
                }
                for code in sorted(left_candidates.keys() | right_candidates.keys())
            ],
        }

    def candles(
        self,
        subject: Subject,
        identity: str,
        attempt_id: str,
        arm: Arm,
        decision_day: date,
        instrument_id: str,
        *,
        before_ts: int | None = None,
        limit: int = 480,
    ) -> dict[str, Any]:
        """只给已有终态日索引证据的成员读取封存日线。"""
        cmp, attempt, arms = self.store.detail(subject, identity, attempt_id)
        receipt = next((row["receipt"] for row in arms if row["arm"] == arm), None)
        if receipt is None or attempt["state"] not in {"DONE", "FAILED"}:
            raise NotFound("该尝试尚无可读的规则臂产物")

        try:
            request = PoolComparisonRequest.model_validate_json(cmp["request"])
            run = self._verified_arm(receipt, cmp["input_sha"])
            rule_id = request.baseline_rule_id if arm == "baseline" else request.variant_rule_id
            if run.data["rule"]["id"] != rule_id:
                raise ValueError("规则臂身份不匹配")
            row = run.data["days"].get(decision_day.isoformat())
        except (OSError, ValueError, TypeError, KeyError) as exc:
            raise Conflict("已登记的实验产物不可读") from exc

        code, _, venue = instrument_id.partition(".")
        if row is None or not _comparable(row) or code not in row["members"]:
            raise NotFound("该规则臂在所选决策日无此成员")

        try:
            decision_at = datetime.fromisoformat(row["decision_at"])
            if decision_at != request.decision_at(decision_day):
                raise ValueError("决策时点与作业不一致")
            frozen = FrozenPoolInput.from_path(
                self._sealed(cmp["input_sha"]), expected_sha=cmp["input_sha"]
            )
            publication_day = date.fromisoformat(row["published_on"])
            record = frozen.decision_inputs[publication_day]
        except (OSError, ValueError, TypeError, KeyError) as exc:
            raise Conflict("作业封存输入或成员证据不可读") from exc

        if not any(c.code == code and c.venue == venue for c in record.candidates):
            raise NotFound("该规则臂在所选决策日无此成员")

        from my_trader_pkg.research.strict_chart import PublishedDailySource, read_strict_chart

        binding = frozen.chart_publications.get(decision_day)
        source = None
        if binding is not None and self.market_state_dir is not None:
            source = PublishedDailySource(
                state_dir=self.market_state_dir,
                business_day=binding.business_day,
                publication_sha256=binding.publication_sha256,
                pack_sha256=binding.pack_sha256,
                manifest_sha256=binding.manifest_sha256,
            )
        return read_strict_chart(
            source,
            decision_at=decision_at,
            instrument_id=instrument_id,
            before_ts=before_ts,
            limit=limit,
        )

    def backtests(self, subject: Subject, identity: str, attempt_id: str | None) -> dict[str, Any]:
        _, attempt, _ = self.store.detail(subject, identity, attempt_id)
        result = {"attempt_id": attempt["id"], "strict_comparable": False, "items": []}
        if attempt["nt_sha"] is None:
            return {**result, "state": "building" if self.nt_stage is None else "not_run"}
        try:
            receipt = self._nt_path(attempt["id"]).read_bytes()
            if platform_experiment.digest(receipt) != attempt["nt_sha"]:
                raise ValueError("NT 回执摘要不匹配")
            saved = platform_experiment.decode_json(receipt)
        except (OSError, ValueError) as exc:
            raise Conflict("已登记的 NT 回执不可读") from exc
        return {**result, **saved, "state": attempt["state"]}

    def _nt_path(self, attempt_id: str) -> Path:
        return self.root / "runs" / attempt_id / "nt.json"

    def _finish_nt(
        self,
        lease: Lease,
        request: PoolComparisonRequest,
        frozen: FrozenPoolInput,
        baseline: ArmResult,
        variant: ArmResult,
    ) -> None:
        if self.nt_stage is None:
            raise RuntimeError("NT 回测阶段未注册")
        try:
            report = self.nt_stage(
                request, frozen, baseline, variant, cancelled=lambda: not self.store.active(lease)
            )
            data = platform_experiment.encoded(report)
            atomic_write_file(
                self._nt_path(lease.attempt_id),
                lambda p: p.write_bytes(data),
                durable=True,
                overwrite=False,
            )
        except Exception:
            if self.store.active(lease):
                _LOG.exception("历史股票池 NT 回测失败，attempt=%s", lease.attempt_id)
            self.store.finish(lease, "FAILED", "partial", "nt_execution_failed")
            return
        reason = report["reason"]
        quality = report["result_quality"]
        # blocked 表示没有可用的分段绩效（封存行情/执行配置等前置不成立），
        # 不能降级成 partial 让 DONE 被轮询方当作有效结果。
        failed = reason == "nt_segment_incomplete" or quality == "blocked"
        self.store.finish(
            lease,
            "FAILED" if failed else "DONE",
            quality,
            reason,
            nt_sha=platform_experiment.digest(data),
            strict=not failed
            and request.mode == "strict_pit"
            and report["strict_comparable"] is True,
        )

    def run_one(self) -> bool:
        lease = self.store.claim()
        if lease is None:
            return False
        stop = Event()

        def heartbeat() -> None:
            while not stop.wait(self.store.lease_seconds / 3):
                try:
                    if not self.store.renew(lease):
                        return
                except sqlite3.Error:
                    _LOG.exception("股票池比较续租失败，attempt=%s", lease.attempt_id)

        worker = Thread(target=heartbeat, name="pool-comparison-heartbeat", daemon=True)
        worker.start()
        try:
            self._execute(lease)
        finally:
            stop.set()
            worker.join()
        return True

    def _execute(self, lease: Lease) -> None:
        if _implementation() != lease.implementation_sha:
            self.store.finish(lease, "FAILED", "blocked", "implementation_changed")
            return
        request = PoolComparisonRequest.model_validate_json(lease.request)
        try:
            frozen = FrozenPoolInput.from_path(
                self._sealed(lease.input_sha), expected_sha=lease.input_sha
            )
        except (OSError, ValueError):
            self.store.finish(lease, "FAILED", "blocked", "sealed_input_unavailable")
            return
        outcomes = {}
        results: dict[Arm, ArmResult] = {}
        failed = False
        for arm in ARMS:
            if not self.store.active(lease):
                break
            try:
                run, receipt, reused = self._arm(lease, request, frozen, arm)
                results[arm] = run
                outcomes[arm] = run.data["days"]
                arm_failed = any(row["state"] == "failed" for row in outcomes[arm].values())
                failed |= arm_failed
                if not self.store.arm(
                    lease,
                    arm,
                    receipt=receipt,
                    reason="some_days_failed" if arm_failed else None,
                    reused_from=reused,
                ):
                    break
            except Exception:
                _LOG.exception("历史股票池单臂执行失败，attempt=%s arm=%s", lease.attempt_id, arm)
                failed = True
                if not self.store.arm(lease, arm, receipt=None, reason="arm_execution_failed"):
                    break
        common = [
            day
            for day, row in outcomes.get("baseline", {}).items()
            if _comparable(row) and _comparable(outcomes.get("variant", {}).get(day))
        ]
        if (
            self.nt_stage is not None
            and not failed
            and len(results) == 2
            and self.store.active(lease)
        ):
            self._finish_nt(lease, request, frozen, results["baseline"], results["variant"])
            return
        quality = "partial" if common else "blocked"
        self.store.finish(
            lease,
            "FAILED" if failed else "DONE",
            quality,
            "arm_failed" if failed else "nt_stage_building" if common else "no_common_days",
        )

    def _arm(
        self,
        lease: Lease,
        request: PoolComparisonRequest,
        frozen: FrozenPoolInput,
        arm: Arm,
    ) -> tuple[ArmResult, str, str | None]:
        prior = self.store.parent_arm(lease, arm)
        if prior and prior["receipt"] is not None:
            try:
                run = self._verified_arm(prior["receipt"], lease.input_sha)
                series_intact = (
                    platform_experiment.digest(run.series_db.read_bytes())
                    == run.data["series_sha256"]
                )
                code_same = _hash(run.report["code"]["lt_primary"]) == _implementation()
                days_ok = all(row["state"] != "failed" for row in run.data["days"].values())
                if series_intact and code_same and days_ok:
                    return run, prior["receipt"], lease.parent_id
            except (OSError, ValueError, TypeError, KeyError):
                _LOG.warning("历史股票池前轮缓存失效，attempt=%s arm=%s", lease.parent_id, arm)
        # 完整尝试标识用 Base32 编码，给 Windows 上的初筛原子写留出临时文件名空间。
        folder_id = b32encode(bytes.fromhex(lease.attempt_id)).decode("ascii").rstrip("=")
        branch = self.root / "runs" / f"{folder_id}-{arm[0]}"
        run = run_pool_arm(request, frozen, arm, branch)
        receipt = _json(
            {
                "directory": run.directory.relative_to(self.root).as_posix(),
                "report_sha256": platform_experiment.digest(
                    (run.directory / "report.json").read_bytes()
                ),
            }
        )
        return run, receipt, None
