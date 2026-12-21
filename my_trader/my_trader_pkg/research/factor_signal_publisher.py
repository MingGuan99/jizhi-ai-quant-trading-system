"""因子信号发布器 —— 因子研究 → 策略信号落地闭环

工作流
------
::

    因子诊断结果 (FactorDiagnostics)
    → IC_IR > 阈值 + 分层回测 spread > 阈值
    → 按因子值排序生成多空信号
    → 准备不可变日期对象，校验后原子切换 active/<factor_id>.json
    → NautilusTrader FactorSignalStrategy 读取消费

信号文件契约
-----------
与 ``signal_publisher.py`` 兼容的 Parquet 格式：

| 列              | 类型           | 说明                          |
|----------------|----------------|-------------------------------|
| instrument_id  | string         | ``600000.SH`` 风格            |
| score          | float64        | 标准化后的因子值（方向已对齐） |
| score_raw      | float64        | 原始因子值                    |
| rank           | int32          | 当日截面 rank（1 = 最优）     |
| score_norm     | float64        | 截面 z-score                  |
| industry       | str / null     | 申万一级行业（可选）          |

设计要点
--------
- 依赖 factor_metrics 的 diagnose_factor() 产出
- 发布阈值可配置；支持 Pipeline 自动发布和前端手动触发
- 日期对象和元数据先准备并验证；整个因子提交仅由一个原子指针决定可见性
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from pathlib import Path
from my_trader_pkg.common.atomic_io import (
    atomic_write_json,
    atomic_write_parquet,
)
from typing import Any

import numpy as np
import pandas as pd
from my_trader_pkg.common.clock import clock

from .factor_expression import EvalContext, evaluate
from .factor_metrics import (
    FactorDiagnostics,
    diagnose_factor,
)
from .factor_receipt_bridge import (
    register_factor_receipt_artifact as _register_factor_receipt_artifact,
    resolve_factor_runtime_context as _resolve_factor_runtime_context,
    restore_active_factor_pointer as _restore_active_factor_pointer,
    serialize_publication as _publication_payload,
    validate_factor_platform_run as _validate_factor_platform_run,
    validate_factor_quality_context as _validate_factor_quality_context,
)
from .factor_signal_batch import (
    publish_from_pipeline_diagnostics,
    publish_from_pipeline_diagnostics_offline,
)
from .qlib_dump import from_qlib_symbol
from .factor_signal_store import (
    commit_factor_candidate,
    describe_factor_object,
    factor_publication_lock,
    new_factor_candidate,
    resolve_factor_commit,
)
from .factor_signal_queries import DEFAULT_SIGNAL_ROOT

logger = logging.getLogger(__name__)


def _default_factor_id(expression: str) -> str:
    return "factor_" + hashlib.md5(expression.encode(), usedforsecurity=False).hexdigest()[:10]


@dataclass
class SignalThresholds:
    ic_ir_min: float = 0.5
    spread_min: float = 0.002
    score_min: float = 3.0
    ic_positive_ratio_min: float = 0.55
    rank_autocorr_min: float = 0.7
    rank_autocorr_max: float = 0.99


@dataclass
class SignalCheckResult:
    passed: bool
    ic_ir: float
    ic_ir_ok: bool
    spread: float
    spread_ok: bool
    score: float
    score_ok: bool
    ic_positive_ratio: float
    ic_positive_ratio_ok: bool
    rank_autocorr: float
    rank_autocorr_ok: bool
    reasons: list[str] = field(default_factory=list)


@dataclass
class SignalPublication:
    factor_id: str
    expression: str
    published_at: str
    n_dates: int
    n_instruments_avg: float
    signal_root: str
    diagnostics_snapshot: dict[str, Any]
    thresholds: dict[str, float]
    check_result: dict[str, Any]
    commit_id: str = ""
    manifest_sha256: str = ""
    dates: list[str] = field(default_factory=list)


@dataclass
class BatchPublishResult:
    total_candidates: int
    passed: int
    rejected: int
    publications: list[SignalPublication]
    failures: list[dict[str, str]]
    elapsed_s: float


@dataclass(frozen=True)
class FactorSignalPublishRequest:
    request_id: str
    subject: str
    idempotency_key: str
    scope: dict[str, str]
    expression: str
    signal_root: str
    thresholds: dict[str, float]
    created_at: str
    platform_run_id: str | None = None


@dataclass(frozen=True)
class FactorSignalPublishReceipt:
    request_id: str
    idempotency_key: str
    subject: str
    owner: str
    status: str
    receipt_id: str
    publication: SignalPublication | None = None
    error: str | None = None
    finished_at: str = ""
    core_artifact_id: str = ""
    core_ledger_status: str = "offline_evidence_only"
    core_ledger_error: str | None = None
    quality_evidence_ref: dict[str, Any] | None = None
    quality_receipt_id: str | None = None
    bridge: str | dict[str, Any] | None = None


_PUBLISH_REQUEST_SUBJECT = "factor.signal.publish"
_DEACTIVATE_REQUEST_SUBJECT = "factor.signal.deactivate"
_PUBLISH_WORKER_OWNER = "factor-signal-owner-worker"


def _request_digest(payload: dict[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode()
    ).hexdigest()


def _publication_from_payload(payload: dict[str, Any] | None) -> SignalPublication | None:
    return SignalPublication(**payload) if isinstance(payload, dict) else None


def create_factor_signal_publish_request(
    expression: str,
    *,
    signal_root: str | Path,
    thresholds: SignalThresholds | None = None,
    scope: dict[str, str] | None = None,
    idempotency_key: str | None = None,
    platform_run_id: str | None = None,
    ledger: Any | None = None,
    runtime_context: Any | None = None,
) -> FactorSignalPublishRequest:
    root = Path(signal_root)
    if ledger is not None or runtime_context is not None or platform_run_id is not None:
        ledger, platform_run_id = _resolve_factor_runtime_context(
            ledger, platform_run_id, runtime_context
        )
    threshold_payload = asdict(thresholds or SignalThresholds())
    scope_payload = {str(k): str(v) for k, v in (scope or {}).items()}
    identity = {
        "subject": _PUBLISH_REQUEST_SUBJECT,
        "expression": expression,
        "signal_root": str(root),
        "thresholds": threshold_payload,
        "scope": scope_payload,
        "platform_run_id": platform_run_id,
    }
    key = (idempotency_key or _request_digest(identity)).strip()
    if not re.fullmatch(r"[A-Za-z0-9_.:-]{8,128}", key):
        raise ValueError("idempotency_key 必须是 8-128 位安全标识")
    request_id = "req_" + hashlib.sha256(key.encode()).hexdigest()[:24]
    payload = {
        "schema": 1,
        "request_id": request_id,
        "subject": _PUBLISH_REQUEST_SUBJECT,
        "idempotency_key": key,
        "scope": scope_payload,
        "expression": expression,
        "signal_root": str(root),
        "thresholds": threshold_payload,
        "created_at": pd.Timestamp.now(tz="UTC").isoformat(),
        "platform_run_id": platform_run_id,
    }
    path = root / "requests" / f"{request_id}.json"
    if path.exists():
        payload = json.loads(path.read_text(encoding="utf-8"))
        if payload.get("platform_run_id") != platform_run_id:
            raise ValueError("幂等请求的 platform_run_id 不一致")
    else:
        atomic_write_json(path, payload, durable=True, overwrite=False)
    return FactorSignalPublishRequest(
        request_id=str(payload["request_id"]),
        subject=str(payload["subject"]),
        idempotency_key=str(payload["idempotency_key"]),
        scope=dict(payload["scope"]),
        expression=str(payload["expression"]),
        signal_root=str(payload["signal_root"]),
        thresholds={str(k): float(v) for k, v in payload["thresholds"].items()},
        created_at=str(payload["created_at"]),
        platform_run_id=payload.get("platform_run_id"),
    )


def _load_factor_signal_publish_receipt(
    path: Path,
    request: FactorSignalPublishRequest,
    *,
    receipt_id: str,
    owner: str,
    offline_evidence_only: bool,
) -> FactorSignalPublishReceipt | None:
    """只读回放同请求已有收据，忙锁和锁内复查共用同一身份校验。"""
    # 收据缺失与收据损坏分开表达：只有 FileNotFoundError 视为「本次请求尚无收据」，
    # 解码/IO 错误照常抛出，不折叠成确定空结论。
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        raw = None
    if raw is None:
        return None
    stored = json.loads(raw)
    stored_ledger_status = str(stored.get("core_ledger_status", "offline_evidence_only"))
    if not offline_evidence_only and stored_ledger_status not in {
        "pending",
        "registered",
        "blocked",
    }:
        raise ValueError("已有 receipt 未绑定有效 CoreLedger，拒绝作为 owner 运行消费")
    return FactorSignalPublishReceipt(
        request_id=request.request_id,
        idempotency_key=request.idempotency_key,
        subject=request.subject,
        owner=str(stored.get("owner", owner)),
        status=str(stored.get("status", "failed")),
        receipt_id=receipt_id,
        publication=_publication_from_payload(stored.get("publication")),
        error=stored.get("error"),
        finished_at=str(stored.get("finished_at", "")),
        core_artifact_id=str(stored.get("core_artifact_id", "")),
        core_ledger_status=stored_ledger_status,
        core_ledger_error=stored.get("core_ledger_error"),
        quality_evidence_ref=stored.get("quality_evidence_ref"),
        quality_receipt_id=stored.get("quality_receipt_id"),
        bridge=stored.get("bridge"),
    )


def run_factor_signal_publish_worker(
    request: FactorSignalPublishRequest,
    factor_values: pd.DataFrame,
    close_panel: pd.DataFrame,
    *,
    owner: str = _PUBLISH_WORKER_OWNER,
    ledger: Any | None = None,
    platform_run_id: str | None = None,
    runtime_context: Any | None = None,
    offline_evidence_only: bool = False,
) -> FactorSignalPublishReceipt:
    if owner != _PUBLISH_WORKER_OWNER:
        raise PermissionError("因子信号 active 提交仅允许 owner worker")
    ledger, platform_run_id = _resolve_factor_runtime_context(
        ledger, platform_run_id, runtime_context, offline_evidence_only=offline_evidence_only
    )
    quality_context = (
        _validate_factor_quality_context(runtime_context) if not offline_evidence_only else None
    )
    request_run_id = request.platform_run_id
    if request_run_id and platform_run_id and request_run_id != platform_run_id:
        raise ValueError("request platform_run_id 与 worker 上下文不一致")
    if ledger is None and request_run_id is not None:
        raise ValueError("request 中的 platform_run_id 未绑定 CoreLedger provider")
    effective_run_id = platform_run_id or request_run_id
    if ledger is not None:
        _validate_factor_platform_run(ledger, effective_run_id)
    factor_id = _default_factor_id(request.expression)
    active_pointer = Path(request.signal_root) / "active" / f"{factor_id}.json"
    receipt_id = "receipt_" + hashlib.sha256(request.request_id.encode()).hexdigest()[:24]
    path = Path(request.signal_root) / "receipts" / f"{receipt_id}.json"
    # 补偿快照必须与本次提交使用同一父提交；不在释放发布锁后追读 active。
    try:
        with factor_publication_lock(Path(request.signal_root), factor_id):
            previous_pointer = active_pointer.read_bytes() if active_pointer.exists() else None
            existing_receipt = _load_factor_signal_publish_receipt(
                path,
                request,
                receipt_id=receipt_id,
                owner=owner,
                offline_evidence_only=offline_evidence_only,
            )
            if existing_receipt is not None:
                return existing_receipt
            try:
                publication = _publish_locked(
                    request.expression,
                    factor_values,
                    close_panel,
                    factor_id=factor_id,
                    signal_root=request.signal_root,
                    thresholds=SignalThresholds(**request.thresholds),
                    top_is_long=True,
                    industry_map=None,
                    retain_dates=(),
                )
                status, error = (
                    ("published", None)
                    if publication is not None
                    else ("rejected", "因子未通过信号资格审查或零有效日期")
                )
            except Exception as exc:
                publication, status, error = None, "failed", str(exc)
    except OSError as exc:
        # 忙锁只阻止新发布；已有请求仍应幂等回放，不能再排他写失败收据。
        existing_receipt = _load_factor_signal_publish_receipt(
            path,
            request,
            receipt_id=receipt_id,
            owner=owner,
            offline_evidence_only=offline_evidence_only,
        )
        if existing_receipt is not None:
            return existing_receipt
        previous_pointer = None
        publication, status, error = None, "failed", str(exc)
    finished_at = pd.Timestamp.now(tz="UTC").isoformat()
    payload = {
        "schema": 1,
        "request_id": request.request_id,
        "idempotency_key": request.idempotency_key,
        "subject": request.subject,
        "owner": owner,
        "status": status,
        "receipt_id": receipt_id,
        "publication": _publication_payload(publication),
        "error": error,
        "finished_at": finished_at,
        "core_artifact_id": "",
        "core_ledger_status": "pending" if ledger is not None else "offline_evidence_only",
        "core_ledger_error": None,
        "quality_evidence_ref": quality_context["quality_evidence_ref"]
        if quality_context
        else None,
        "quality_receipt_id": quality_context["quality_receipt_id"] if quality_context else None,
        "bridge": quality_context["bridge"] if quality_context else None,
    }
    atomic_write_json(path, payload, durable=True, overwrite=False)
    artifact_id, ledger_status, ledger_error = ("", "offline_evidence_only", None)
    if ledger is not None:
        artifact_id, ledger_status, ledger_error = _register_factor_receipt_artifact(
            ledger=ledger,
            platform_run_id=effective_run_id or "",
            receipt_id=receipt_id,
            receipt_path=path,
            status=status,
            finished_at=finished_at,
            quality_context=quality_context or {},
        )
        if ledger_status != "registered":
            status = "blocked"
            error = ledger_error or "CORE_LEDGER_ARTIFACT_REGISTRATION_BLOCKED"
            if publication is not None:
                try:
                    _restore_active_factor_pointer(
                        request.signal_root,
                        factor_id,
                        previous_pointer,
                        expected_commit_id=publication.commit_id,
                        expected_manifest_sha256=publication.manifest_sha256,
                    )
                except Exception as rollback_error:
                    error = (
                        f"{error}; ACTIVE_POINTER_ROLLBACK_FAILED:{type(rollback_error).__name__}"
                    )
        payload.update(
            core_artifact_id=artifact_id,
            core_ledger_status=ledger_status,
            core_ledger_error=ledger_error,
        )
        payload.update(status=status, error=error)
        atomic_write_json(path, payload, durable=True)
    return FactorSignalPublishReceipt(
        request_id=request.request_id,
        idempotency_key=request.idempotency_key,
        subject=request.subject,
        owner=owner,
        status=status,
        receipt_id=receipt_id,
        publication=publication,
        error=error,
        finished_at=finished_at,
        core_artifact_id=artifact_id,
        core_ledger_status=ledger_status,
        core_ledger_error=ledger_error,
        quality_evidence_ref=quality_context["quality_evidence_ref"] if quality_context else None,
        quality_receipt_id=quality_context["quality_receipt_id"] if quality_context else None,
        bridge=quality_context["bridge"] if quality_context else None,
    )


def submit_factor_signal_publish_request(
    expression: str,
    factor_values: pd.DataFrame,
    close_panel: pd.DataFrame,
    *,
    signal_root: str | Path = DEFAULT_SIGNAL_ROOT,
    thresholds: SignalThresholds | None = None,
    scope: dict[str, str] | None = None,
    idempotency_key: str | None = None,
    ledger: Any | None = None,
    platform_run_id: str | None = None,
    runtime_context: Any | None = None,
    offline_evidence_only: bool = False,
) -> FactorSignalPublishReceipt:
    ledger, platform_run_id = _resolve_factor_runtime_context(
        ledger, platform_run_id, runtime_context, offline_evidence_only=offline_evidence_only
    )
    request = create_factor_signal_publish_request(
        expression,
        signal_root=signal_root,
        thresholds=thresholds,
        scope=scope,
        idempotency_key=idempotency_key,
        platform_run_id=platform_run_id,
        ledger=ledger,
        runtime_context=runtime_context,
    )
    return run_factor_signal_publish_worker(
        request,
        factor_values,
        close_panel,
        ledger=ledger,
        platform_run_id=platform_run_id,
        runtime_context=runtime_context,
        offline_evidence_only=offline_evidence_only,
    )


def check_signal_eligibility(
    diagnostics: FactorDiagnostics,
    thresholds: SignalThresholds | None = None,
) -> SignalCheckResult:
    if thresholds is None:
        thresholds = SignalThresholds()

    reasons: list[str] = []
    stability = diagnostics.stability
    quantile = diagnostics.quantile

    ic_ir = stability.ic_ir if stability is not None else float("nan")
    ic_ir_ok = not np.isnan(ic_ir) and ic_ir >= thresholds.ic_ir_min
    if not ic_ir_ok:
        reasons.append(f"IC_IR={ic_ir:.3f} < {thresholds.ic_ir_min}")

    spread = quantile.long_short_spread if quantile is not None else float("nan")
    spread_ok = not np.isnan(spread) and abs(spread) >= thresholds.spread_min
    if not spread_ok:
        reasons.append(f"spread={spread:.5f} < {thresholds.spread_min}")

    score = diagnostics.score
    score_ok = score >= thresholds.score_min
    if not score_ok:
        reasons.append(f"score={score:.1f} < {thresholds.score_min}")

    ic_positive_ratio = stability.ic_positive_ratio if stability is not None else float("nan")
    ic_positive_ratio_ok = (
        not np.isnan(ic_positive_ratio) and ic_positive_ratio >= thresholds.ic_positive_ratio_min
    )
    if not ic_positive_ratio_ok:
        reasons.append(f"IC>0比例={ic_positive_ratio:.2f} < {thresholds.ic_positive_ratio_min}")

    rank_autocorr = stability.rank_autocorr if stability is not None else float("nan")
    rank_autocorr_ok = (
        not np.isnan(rank_autocorr)
        and thresholds.rank_autocorr_min <= rank_autocorr <= thresholds.rank_autocorr_max
    )
    if not rank_autocorr_ok:
        reasons.append(
            f"RankAC={rank_autocorr:.3f} 不在 [{thresholds.rank_autocorr_min}, {thresholds.rank_autocorr_max}]"
        )

    passed = ic_ir_ok and spread_ok and score_ok and ic_positive_ratio_ok and rank_autocorr_ok

    return SignalCheckResult(
        passed=passed,
        ic_ir=ic_ir,
        ic_ir_ok=ic_ir_ok,
        spread=spread,
        spread_ok=spread_ok,
        score=score,
        score_ok=score_ok,
        ic_positive_ratio=ic_positive_ratio,
        ic_positive_ratio_ok=ic_positive_ratio_ok,
        rank_autocorr=rank_autocorr,
        rank_autocorr_ok=rank_autocorr_ok,
        reasons=reasons,
    )


def publish_factor_signal(
    expression: str,
    factor_values: pd.DataFrame,
    close_panel: pd.DataFrame,
    *,
    factor_id: str | None = None,
    signal_root: str | Path = DEFAULT_SIGNAL_ROOT,
    thresholds: SignalThresholds | None = None,
    top_is_long: bool = True,
    industry_map: dict[str, str] | None = None,
    retain_dates: tuple[str, ...] = (),
) -> SignalPublication | None:
    if factor_id is None:
        factor_id = _default_factor_id(expression)

    with factor_publication_lock(Path(signal_root), factor_id):
        return _publish_locked(
            expression,
            factor_values,
            close_panel,
            factor_id=factor_id,
            signal_root=signal_root,
            thresholds=thresholds,
            top_is_long=top_is_long,
            industry_map=industry_map,
            retain_dates=retain_dates,
        )


def _publish_locked(
    expression: str,
    factor_values: pd.DataFrame,
    close_panel: pd.DataFrame,
    *,
    factor_id: str,
    signal_root: str | Path,
    thresholds: SignalThresholds | None,
    top_is_long: bool,
    industry_map: dict[str, str] | None,
    retain_dates: tuple[str, ...],
) -> SignalPublication | None:
    previous = resolve_factor_commit(signal_root, factor_id)
    diagnostics = diagnose_factor(expression, factor_values, close_panel)
    check = check_signal_eligibility(diagnostics, thresholds)

    if not check.passed:
        logger.info(
            "因子 %s 未通过信号资格审查: %s",
            factor_id,
            "; ".join(check.reasons),
        )
        return None

    logger.info(
        "因子 %s 通过信号资格审查: IC_IR=%.3f spread=%.5f score=%.1f",
        factor_id,
        check.ic_ir,
        check.spread,
        check.score,
    )

    fv = factor_values.replace([np.inf, -np.inf], np.nan)
    fv.index = pd.to_datetime(fv.index).normalize()
    if fv.index.has_duplicates:
        raise ValueError("发布日期归一化后重复")
    dates = sorted(fv.index)
    retained = sorted({pd.Timestamp(d).strftime("%Y-%m-%d") for d in retain_dates})
    if set(retained) & {d.strftime("%Y-%m-%d") for d in dates}:
        raise ValueError("保留日期与本次生成日期不得重叠")
    if retained and (previous is None or not set(retained) <= set(previous.metadata["dates"])):
        raise ValueError("保留日期必须属于当前已提交版本")
    commit_id, out_dir = new_factor_candidate(Path(signal_root), factor_id)
    objects = {day: dict(previous.metadata["objects"][day]) for day in retained} if previous else {}
    generated = []

    n_instruments_total = 0
    n_dates_written = 0

    for dt in dates:
        cross = fv.loc[dt].dropna()
        if len(cross) < 10:
            continue

        raw_scores = cross.copy()
        score_values = cross.values

        # 行业中性化（可选）
        industry_vals: list[str | None] = [None] * len(cross)
        if industry_map is not None:
            ind_series = pd.Series(
                [industry_map.get(str(s), "_unknown") for s in cross.index],
                index=cross.index,
            )
            grouped = pd.DataFrame({"score": cross, "industry": ind_series})
            ind_means = grouped.groupby("industry")["score"].transform("mean")
            cross = cross - ind_means
            score_values = cross.values
            industry_vals = [None if v == "_unknown" else v for v in ind_series.values]

        # 方向对齐：多头则大值排前面
        descending = top_is_long
        df = pd.DataFrame(
            {
                "instrument_id": [from_qlib_symbol(str(s)) for s in cross.index],
                "score": score_values,
                "score_raw": raw_scores.values,
                "industry": industry_vals,
            }
        )

        df["rank"] = df["score"].rank(ascending=not descending, method="first").astype(np.int32)
        mu = df["score"].mean()
        sigma = df["score"].std(ddof=0) or 1.0
        df["score_norm"] = (df["score"] - mu) / sigma

        df = (
            df[["instrument_id", "score", "score_raw", "rank", "score_norm", "industry"]]
            .sort_values("rank")
            .reset_index(drop=True)
        )

        target = out_dir / f"{dt:%Y-%m-%d}.parquet"
        # A3: 原子写收敛到 common/atomic_io 权威（tmp+replace 只此一家）
        atomic_write_parquet(
            target, df, durable=True, writer=lambda t, p: t.to_parquet(p, index=False)
        )
        day = dt.strftime("%Y-%m-%d")
        objects[day] = describe_factor_object(target, commit_id, len(df))
        generated.append(day)

        n_instruments_total += len(df)
        n_dates_written += 1

    if n_dates_written == 0:
        logger.info("因子 %s 零有效日期，本次无更新", factor_id)
        return None
    n_instruments_avg = sum(o["n_rows"] for o in objects.values()) / len(objects)

    diag_snapshot = {
        "score": diagnostics.score,
        "verdict": diagnostics.verdict,
    }
    if diagnostics.stability:
        diag_snapshot["stability"] = {
            "ic_ir": diagnostics.stability.ic_ir,
            "ic_mean": diagnostics.stability.ic_mean,
            "ic_std": diagnostics.stability.ic_std,
            "ic_positive_ratio": diagnostics.stability.ic_positive_ratio,
            "rank_autocorr": diagnostics.stability.rank_autocorr,
        }
    if diagnostics.quantile:
        diag_snapshot["quantile"] = {
            "n_quantiles": diagnostics.quantile.n_quantiles,
            "long_short_spread": diagnostics.quantile.long_short_spread,
            "spread_monotonic": diagnostics.quantile.spread_monotonic,
            "avg_return_top": diagnostics.quantile.avg_return_top,
            "avg_return_bottom": diagnostics.quantile.avg_return_bottom,
        }
    if diagnostics.decay:
        diag_snapshot["decay"] = {
            "half_life_days": diagnostics.decay.half_life_days,
            "horizons": diagnostics.decay.horizons,
        }

    metadata = {
        "factor_id": factor_id,
        "expression": expression,
        "published_at": pd.Timestamp.now(tz="UTC").isoformat(),  # N-051: 带时区 UTC
        "n_dates": n_dates_written,
        "n_instruments_avg": n_instruments_avg,
        "diagnostics": diag_snapshot,
        "thresholds": asdict(thresholds) if thresholds else asdict(SignalThresholds()),
        "check_result": asdict(check),
        "generated_dates": generated,
        "retained_dates": retained,
        "withdrawn_dates": sorted(set(previous.metadata["dates"]) - set(objects))
        if previous
        else [],
        "parent_commit_id": previous.commit_id if previous else None,
        "requested_dates": [d.strftime("%Y-%m-%d") for d in dates],
    }
    snapshot = commit_factor_candidate(Path(signal_root), factor_id, commit_id, metadata, objects)

    logger.info(
        "publish_factor_signal → %s (%d dates, avg %.1f instruments)",
        out_dir,
        n_dates_written,
        n_instruments_avg,
    )

    return SignalPublication(
        factor_id=factor_id,
        expression=expression,
        published_at=metadata["published_at"],
        n_dates=len(objects),
        n_instruments_avg=n_instruments_avg,
        signal_root=str(signal_root),
        diagnostics_snapshot=diag_snapshot,
        thresholds=asdict(thresholds) if thresholds else asdict(SignalThresholds()),
        check_result=asdict(check),
        commit_id=commit_id,
        manifest_sha256=snapshot.manifest_sha256,
        dates=sorted(objects),
    )


from .factor_signal_queries import (
    list_active_signals as _list_active_signals,
    load_factor_signal as _load_factor_signal,
)


def load_factor_signal(
    factor_id: str,
    trade_date: str | pd.Timestamp,
    *,
    signal_root: str | Path = DEFAULT_SIGNAL_ROOT,
) -> pd.DataFrame:
    return _load_factor_signal(factor_id, trade_date, signal_root=signal_root)


def top_n_from_signal(
    factor_id: str,
    trade_date: str | pd.Timestamp,
    n: int,
    *,
    signal_root: str | Path = DEFAULT_SIGNAL_ROOT,
) -> list[str]:
    df = load_factor_signal(factor_id, trade_date, signal_root=signal_root)
    if df.empty:
        return []
    return df.nsmallest(n, "rank")["instrument_id"].tolist()


def list_active_signals(
    *,
    signal_root: str | Path = DEFAULT_SIGNAL_ROOT,
) -> list[dict[str, Any]]:
    return _list_active_signals(signal_root=signal_root)


__all__ = [
    "DEFAULT_SIGNAL_ROOT",
    "BatchPublishResult",
    "FactorSignalDeactivateReceipt",
    "FactorSignalDeactivateRequest",
    "FactorSignalPublishReceipt",
    "FactorSignalPublishRequest",
    "SignalCheckResult",
    "SignalPublication",
    "SignalThresholds",
    "check_signal_eligibility",
    "create_factor_signal_deactivate_request",
    "create_factor_signal_publish_request",
    "list_active_signals",
    "load_factor_signal",
    "publish_factor_signal",
    "publish_from_pipeline_diagnostics",
    "publish_from_pipeline_diagnostics_offline",
    "run_factor_signal_deactivate_worker",
    "run_factor_signal_publish_worker",
    "submit_factor_signal_deactivate_request",
    "submit_factor_signal_publish_request",
    "top_n_from_signal",
]


# 停用请求子模块的兼容导出：历史调用方继续从本模块导入。
from .factor_signal_deactivation import (
    FactorSignalDeactivateReceipt,
    FactorSignalDeactivateRequest,
    create_factor_signal_deactivate_request,
    run_factor_signal_deactivate_worker,
    submit_factor_signal_deactivate_request,
)
