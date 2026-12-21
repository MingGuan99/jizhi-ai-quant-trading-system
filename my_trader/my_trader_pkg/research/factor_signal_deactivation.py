"""因子信号停用请求与 owner worker。

停用请求与发布器的生成逻辑共享同一 receipt/CoreLedger 契约，单独放置以保持
``factor_signal_publisher`` 的核心发布流程短小；原模块继续重新导出本模块公开符号。
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from my_trader_pkg.common.atomic_io import atomic_write_json

_PUBLISH_WORKER_OWNER = "factor-signal-owner-worker"


def _publisher() -> Any:
    """运行时解析发布器，保持原模块 monkeypatch 接缝。"""

    from . import factor_signal_publisher as publisher

    return publisher


@dataclass(frozen=True)
class FactorSignalDeactivateRequest:
    request_id: str
    subject: str
    idempotency_key: str
    factor_id: str
    signal_root: str
    created_at: str
    platform_run_id: str | None = None


@dataclass(frozen=True)
class FactorSignalDeactivateReceipt:
    request_id: str
    idempotency_key: str
    subject: str
    owner: str
    status: str
    receipt_id: str
    factor_id: str
    signal_root: str
    error: str | None = None
    finished_at: str = ""
    core_artifact_id: str = ""
    core_ledger_status: str = "offline_evidence_only"
    core_ledger_error: str | None = None
    quality_evidence_ref: dict[str, Any] | None = None
    quality_receipt_id: str | None = None
    bridge: str | dict[str, Any] | None = None


def create_factor_signal_deactivate_request(
    factor_id: str,
    *,
    signal_root: str | Path,
    idempotency_key: str | None = None,
    platform_run_id: str | None = None,
    ledger: Any | None = None,
    runtime_context: Any | None = None,
) -> FactorSignalDeactivateRequest:
    if ledger is not None or runtime_context is not None or platform_run_id is not None:
        ledger, platform_run_id = _publisher()._resolve_factor_runtime_context(
            ledger, platform_run_id, runtime_context
        )
    if not re.fullmatch(r"[A-Za-z0-9_.-]{1,128}", factor_id):
        raise ValueError("factor_id contains invalid characters")
    root = Path(signal_root)
    identity = {
        "subject": _publisher()._DEACTIVATE_REQUEST_SUBJECT,
        "factor_id": factor_id,
        "signal_root": str(root),
        "platform_run_id": platform_run_id,
    }
    key = (idempotency_key or _publisher()._request_digest(identity)).strip()
    if not re.fullmatch(r"[A-Za-z0-9_.:-]{8,128}", key):
        raise ValueError("idempotency_key 必须是 8-128 位安全标识")
    request_id = "req_deactivate_" + hashlib.sha256(key.encode()).hexdigest()[:24]
    payload = {
        "schema": 1,
        "request_id": request_id,
        "subject": _publisher()._DEACTIVATE_REQUEST_SUBJECT,
        "idempotency_key": key,
        "factor_id": factor_id,
        "signal_root": str(root),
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
    return FactorSignalDeactivateRequest(
        request_id=str(payload["request_id"]),
        subject=str(payload["subject"]),
        idempotency_key=str(payload["idempotency_key"]),
        factor_id=str(payload["factor_id"]),
        signal_root=str(payload["signal_root"]),
        created_at=str(payload["created_at"]),
        platform_run_id=payload.get("platform_run_id"),
    )


def run_factor_signal_deactivate_worker(
    request: FactorSignalDeactivateRequest,
    *,
    owner: str = _PUBLISH_WORKER_OWNER,
    ledger: Any | None = None,
    platform_run_id: str | None = None,
    runtime_context: Any | None = None,
    offline_evidence_only: bool = False,
) -> FactorSignalDeactivateReceipt:
    if owner != _PUBLISH_WORKER_OWNER:
        raise PermissionError("因子信号 active 停用仅允许 owner worker")
    ledger, platform_run_id = _publisher()._resolve_factor_runtime_context(
        ledger, platform_run_id, runtime_context, offline_evidence_only=offline_evidence_only
    )
    quality_context = (
        _publisher()._validate_factor_quality_context(runtime_context)
        if not offline_evidence_only
        else None
    )
    request_run_id = request.platform_run_id
    if request_run_id and platform_run_id and request_run_id != platform_run_id:
        raise ValueError("request platform_run_id 与 worker 上下文不一致")
    if ledger is None and request_run_id is not None:
        raise ValueError("request 中的 platform_run_id 未绑定 CoreLedger provider")
    effective_run_id = platform_run_id or request_run_id
    if ledger is not None:
        _publisher()._validate_factor_platform_run(ledger, effective_run_id)
    receipt_id = (
        "receipt_deactivate_" + hashlib.sha256(request.request_id.encode()).hexdigest()[:24]
    )
    path = Path(request.signal_root) / "receipts" / f"{receipt_id}.json"
    active_pointer = Path(request.signal_root) / "active" / f"{request.factor_id}.json"
    previous_pointer = active_pointer.read_bytes() if active_pointer.exists() else None
    if path.exists():
        stored = json.loads(path.read_text(encoding="utf-8"))
        stored_ledger_status = str(stored.get("core_ledger_status", "offline_evidence_only"))
        if not offline_evidence_only and stored_ledger_status not in {
            "pending",
            "registered",
            "blocked",
        }:
            raise ValueError("已有 receipt 未绑定有效 CoreLedger，拒绝作为 owner 运行消费")
        return FactorSignalDeactivateReceipt(
            request_id=request.request_id,
            idempotency_key=request.idempotency_key,
            subject=request.subject,
            owner=str(stored.get("owner", owner)),
            status=str(stored.get("status", "failed")),
            receipt_id=receipt_id,
            factor_id=request.factor_id,
            signal_root=request.signal_root,
            error=stored.get("error"),
            finished_at=str(stored.get("finished_at", "")),
            core_artifact_id=str(stored.get("core_artifact_id", "")),
            core_ledger_status=str(stored.get("core_ledger_status", "offline_evidence_only")),
            core_ledger_error=stored.get("core_ledger_error"),
            quality_evidence_ref=stored.get("quality_evidence_ref"),
            quality_receipt_id=stored.get("quality_receipt_id"),
            bridge=stored.get("bridge"),
        )
    try:
        from my_trader_pkg.research.factor_signal_store import deactivate_factor_signal

        status = (
            "deactivated"
            if deactivate_factor_signal(request.signal_root, request.factor_id)
            else "not_found"
        )
        error = None if status == "deactivated" else "signal marker not found"
    except Exception as exc:
        status, error = "failed", str(exc)
    finished_at = pd.Timestamp.now(tz="UTC").isoformat()
    payload = {
        "schema": 1,
        "request_id": request.request_id,
        "idempotency_key": request.idempotency_key,
        "subject": request.subject,
        "owner": owner,
        "status": status,
        "receipt_id": receipt_id,
        "factor_id": request.factor_id,
        "signal_root": request.signal_root,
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
        artifact_id, ledger_status, ledger_error = _publisher()._register_factor_receipt_artifact(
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
            try:
                _publisher()._restore_active_factor_pointer(
                    request.signal_root, request.factor_id, previous_pointer
                )
            except Exception as rollback_error:
                error = f"{error}; ACTIVE_POINTER_ROLLBACK_FAILED:{type(rollback_error).__name__}"
        payload.update(
            core_artifact_id=artifact_id,
            core_ledger_status=ledger_status,
            core_ledger_error=ledger_error,
        )
        payload.update(status=status, error=error)
        atomic_write_json(path, payload, durable=True)
    return FactorSignalDeactivateReceipt(
        request_id=request.request_id,
        idempotency_key=request.idempotency_key,
        subject=request.subject,
        owner=owner,
        status=status,
        receipt_id=receipt_id,
        factor_id=request.factor_id,
        signal_root=request.signal_root,
        error=error,
        finished_at=finished_at,
        core_artifact_id=artifact_id,
        core_ledger_status=ledger_status,
        core_ledger_error=ledger_error,
        quality_evidence_ref=quality_context["quality_evidence_ref"] if quality_context else None,
        quality_receipt_id=quality_context["quality_receipt_id"] if quality_context else None,
        bridge=quality_context["bridge"] if quality_context else None,
    )


def submit_factor_signal_deactivate_request(
    factor_id: str,
    *,
    signal_root: str | Path,
    idempotency_key: str | None = None,
    ledger: Any | None = None,
    platform_run_id: str | None = None,
    runtime_context: Any | None = None,
    offline_evidence_only: bool = False,
) -> FactorSignalDeactivateReceipt:
    ledger, platform_run_id = _publisher()._resolve_factor_runtime_context(
        ledger, platform_run_id, runtime_context, offline_evidence_only=offline_evidence_only
    )
    request = create_factor_signal_deactivate_request(
        factor_id,
        signal_root=signal_root,
        idempotency_key=idempotency_key,
        platform_run_id=platform_run_id,
        ledger=ledger,
        runtime_context=runtime_context,
    )
    return run_factor_signal_deactivate_worker(
        request,
        ledger=ledger,
        platform_run_id=platform_run_id,
        runtime_context=runtime_context,
        offline_evidence_only=offline_evidence_only,
    )
