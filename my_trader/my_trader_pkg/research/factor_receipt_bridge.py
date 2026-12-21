"""因子 owner receipt 与 CoreLedger 的窄桥。

该模块只负责运行身份校验、receipt artifact 登记和 active 指针补偿回滚。
因子计算与信号发布仍由 ``factor_signal_publisher`` 负责，避免把 CoreLedger
细节扩散到研究计算路径。
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import asdict
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_file
from my_trader_pkg.research.factor_signal_store import factor_publication_lock
from my_trader_pkg.research.runtime_context import QUALITY_BRIDGE_NAME


def serialize_publication(pub: Any | None) -> dict[str, Any] | None:
    """将 owner publication 投影为稳定 JSON；兼容跨进程测试桩。"""

    if pub is None:
        return None
    if hasattr(pub, "__dataclass_fields__"):
        return asdict(pub)
    if isinstance(pub, Mapping):
        return dict(pub)
    try:
        return dict(vars(pub))
    except TypeError:
        return {"repr": repr(pub)}


def validate_factor_platform_run(ledger: Any, platform_run_id: str | None) -> dict[str, Any]:
    """验证 factor receipt 的运行上下文，避免用任意字符串冒充平台运行。"""

    if not isinstance(platform_run_id, str) or not platform_run_id.strip():
        raise ValueError("platform_run_id 必须显式提供")
    lookup = getattr(ledger, "run", None)
    if not callable(lookup):
        raise ValueError("CoreLedger writer 必须提供 run(run_id) 查询")
    record = lookup(platform_run_id)
    if not isinstance(record, Mapping):
        raise ValueError(f"platform_run_id 不存在: {platform_run_id}")
    if record.get("status") != "running":
        raise ValueError(
            f"platform_run_id 必须处于 running: {platform_run_id} (status={record.get('status')!r})"
        )
    return dict(record)


def validate_factor_quality_context(runtime_context: Any) -> dict[str, Any]:
    """校验 owner artifact 所需的完整质量桥身份。"""

    if isinstance(runtime_context, Mapping):
        payload = runtime_context
    else:
        quality_context = getattr(runtime_context, "quality_context", None)
        if not callable(quality_context):
            raise ValueError("runtime_context 必须提供完整 quality context")
        try:
            payload = quality_context()
        except Exception as exc:
            raise ValueError(f"runtime_context quality context 无效: {exc}") from exc
    if not isinstance(payload, Mapping):
        raise ValueError("runtime_context quality context 必须是对象")
    evidence_ref = payload.get("quality_evidence_ref")
    if not isinstance(evidence_ref, Mapping):
        raise ValueError("quality_evidence_ref 必须由上游显式提供")
    evidence_id = evidence_ref.get("quality_evidence_id") or evidence_ref.get("evidence_run_id")
    if not isinstance(evidence_id, str) or not evidence_id.strip():
        raise ValueError("quality_evidence_ref 缺少 evidence id")
    receipt_id = payload.get("quality_receipt_id")
    if not isinstance(receipt_id, str) or not receipt_id.strip():
        raise ValueError("quality_receipt_id 必须由上游显式提供")
    run_id = payload.get("platform_run_id")
    if not isinstance(run_id, str) or not run_id.strip():
        raise ValueError("platform_run_id 必须由上游显式提供")
    if receipt_id in {run_id, evidence_id}:
        raise ValueError("quality_receipt_id 不得复用运行或 evidence 身份")
    bridge = payload.get("bridge")
    bridge_name = bridge.get("bridge") if isinstance(bridge, Mapping) else bridge
    if bridge_name != QUALITY_BRIDGE_NAME:
        raise ValueError("bridge 身份必须是 record_quality_manifest_pair")
    return {
        "quality_evidence_ref": dict(evidence_ref),
        "platform_run_id": run_id,
        "quality_receipt_id": receipt_id,
        "bridge": bridge,
    }


def resolve_factor_runtime_context(
    ledger: Any | None,
    platform_run_id: str | None,
    runtime_context: Any | None,
    *,
    offline_evidence_only: bool = False,
) -> tuple[Any | None, str | None]:
    """把统一 runtime context 解析为 owner 所需的 ledger/run 对。

    真正的 owner 发布/停用必须绑定 provider 与 running run；只有调用方显式
    标记 ``offline_evidence_only`` 时才允许无 CoreLedger 的离线诊断。任意
    ``platform_run_id`` 都不能在无 provider 时被接受或持久化。
    """

    if offline_evidence_only:
        if runtime_context is not None or ledger is not None or platform_run_id is not None:
            raise ValueError("offline_evidence_only 不得绑定平台 CoreLedger artifact")
        return None, None
    if runtime_context is None:
        if ledger is not None:
            raise ValueError(
                "factor owner 平台发布必须使用完整 CoreLedgerRuntimeContext；"
                "不得直接注入 CoreLedger provider"
            )
        if platform_run_id is not None:
            raise ValueError("缺少 CoreLedger provider 时不得接受 platform_run_id")
        raise ValueError(
            "factor owner 必须显式提供 CoreLedgerRuntimeContext/provider；"
            "离线诊断请显式标记 offline_evidence_only"
        )
    validate = getattr(runtime_context, "validate_running", None)
    context_ledger = getattr(runtime_context, "ledger", None)
    context_run_id = getattr(runtime_context, "platform_run_id", None)
    if not callable(validate) or context_ledger is None:
        raise ValueError("runtime_context 必须是有效 CoreLedgerRuntimeContext")
    validate()
    validate_factor_quality_context(runtime_context)
    if ledger is not None and ledger is not context_ledger:
        raise ValueError("runtime_context ledger 与 worker ledger 不一致")
    if platform_run_id is not None and platform_run_id != context_run_id:
        raise ValueError("runtime_context platform_run_id 与 worker 上下文不一致")
    return context_ledger, context_run_id


def register_factor_receipt_artifact(
    *,
    ledger: Any,
    platform_run_id: str,
    receipt_id: str,
    receipt_path: Path,
    status: str,
    finished_at: str,
    quality_context: Mapping[str, Any],
) -> tuple[str, str, str | None]:
    """登记 owner receipt；登记异常返回 blocked，由调用方执行补偿回滚。"""

    validate_factor_platform_run(ledger, platform_run_id)
    quality = validate_factor_quality_context(quality_context)
    payload = json.loads(receipt_path.read_text(encoding="utf-8"))
    for key in ("core_artifact_id", "core_ledger_status", "core_ledger_error"):
        payload.pop(key, None)
    content_hash = hashlib.sha256(
        json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode()
    ).hexdigest()
    state = {
        "published": "valid",
        "deactivated": "valid",
        "rejected": "rejected",
        "not_found": "unknown",
        "failed": "blocked",
    }.get(status, "unknown")
    artifact_id = f"factor-receipt-{receipt_id}"
    try:
        result = ledger.record_artifact(
            run_id=platform_run_id,
            artifact_id=artifact_id,
            artifact_kind="factor_signal_owner_receipt",
            locator=str(receipt_path),
            content_hash=content_hash,
            schema_version="factor.signal.receipt.v1",
            parser_version="factor-signal-owner-worker",
            quality_state=state,
            published_at=finished_at,
            ingested_at=finished_at,
            biz_date=finished_at[:10],
            available_at=finished_at,
            metadata={
                "receipt_id": receipt_id,
                "status": status,
                "quality_evidence_ref": quality["quality_evidence_ref"],
                "quality_receipt_id": quality["quality_receipt_id"],
                "bridge": quality["bridge"],
            },
        )
    except Exception as exc:
        return "", "blocked", f"{type(exc).__name__}: {exc}"
    return str(result), "registered", None


def restore_active_factor_pointer(
    signal_root: str | Path,
    factor_id: str,
    previous_pointer: bytes | None,
    *,
    expected_commit_id: str | None = None,
    expected_manifest_sha256: str | None = None,
) -> None:
    """补偿前比较本次提交；停用补偿的预期状态为 active 缺失。"""

    root = Path(signal_root)
    pointer = root / "active" / f"{factor_id}.json"
    with factor_publication_lock(root, factor_id):
        try:
            current = json.loads(pointer.read_bytes())
        except FileNotFoundError:
            current = None
        expected = (
            {
                "schema": 1,
                "commit_id": expected_commit_id,
                "manifest_sha256": expected_manifest_sha256,
            }
            if expected_commit_id is not None
            else None
        )
        if current != expected:
            return
        if previous_pointer is None:
            pointer.unlink(missing_ok=True)
            return

        def write_pointer(tmp: Path) -> None:
            tmp.write_bytes(previous_pointer)

        atomic_write_file(pointer, write_pointer, durable=True)


__all__ = [
    "register_factor_receipt_artifact",
    "resolve_factor_runtime_context",
    "restore_active_factor_pointer",
    "serialize_publication",
    "validate_factor_platform_run",
    "validate_factor_quality_context",
]
