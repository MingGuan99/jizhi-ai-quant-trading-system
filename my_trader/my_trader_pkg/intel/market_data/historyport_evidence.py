"""BigQMT HistoryPort 能力证据验收与批次阻断状态。

HistoryPort 的 wrapper 方法存在不等于能力已在真机证明。本模块把 required
数据集/ArtifactRef 的 ``capability_evidence`` 收口为一个可复用的验收闸，并提供
机器可读的阻断状态文件。本模块只提供 BigQMT 历史能力诊断，不授予生产行情资格；
生产 MarketInputPack/required dataset 的来源闸由 pack 与泳道消费端执行。阻断只阻止本次新池发布；调用方必须保留旧池，不得写空结论。
"""

from __future__ import annotations

import datetime as dt
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json

from .errors import MarketInputError
from .pack import validate_pack
from .providers.bigqmt import CapabilityEvidenceError, load_capability_evidence
from .registry import get_batch_requirement

HISTORYPORT_PROVIDER_ID = "bigqmt_historyport"
HISTORYPORT_EVIDENCE_SCHEMA_VERSION = "historyport-evidence-check.v1"
HISTORYPORT_BLOCKED_STATE_SCHEMA_VERSION = "historyport-blocked-state.v1"
HISTORYPORT_BLOCKED_RC = 2
HISTORYPORT_DIAGNOSTIC_ONLY = True

# 数据集/ArtifactRef → HistoryPort capability 登记。能力名以 bridge 公布的
# ``DATA_CAPABILITIES``（qmt_bridge/bigqmt_stream_bridge_py36.py，对应迅投官方
# 内置 Python API 能力面）为唯一权威：
# - 标准 K 线（1m/5m/.../1d/1w/1M）走 ``history_data``，故 stock_daily/index_daily
#   登记 ``data.history_data``；``period_query`` 只认迅投研特色 period
#   （limitupperformance/stoppricedata/announcement 等），不能冒充 1d 证明。
# - 涨停池（required ArtifactRef，统一行情数据网关 SPEC §2.4）由 period_query 的
#   limitupperformance/stoppricedata 期生产，登记 ``data.period_query``。
# - bridge 尚未公布 data.financial/data.sector_members 能力且无对应 dispatch 方法，
#   因此不登记：声明为 bigqmt_historyport 时按 CAPABILITY_NOT_REGISTERED
#   fail-closed 阻断，待 bridge 方法与真机收据落地后再登记。
DATASET_CAPABILITIES = {
    "stock_daily": "data.history_data",
    "index_daily": "data.history_data",
    "limit_pool": "data.period_query",
    "longhubang": "data.longhubang",
    "north_finance": "data.north_finance",
}
_SHA256 = re.compile(r"[0-9a-f]{64}")
#: 物理存储标签：只表示 snapshot 的存放位置，不是生产者身份（SPEC §2.9）。
_ARTIFACT_STORAGE_KINDS = frozenset({"artifact_store"})


class HistoryPortEvidenceError(MarketInputError):
    """required HistoryPort 证据缺失或无效，固定映射到 rc=2。"""

    rc = HISTORYPORT_BLOCKED_RC

    def __init__(self, decision: Mapping[str, Any]) -> None:
        self.decision = dict(decision)
        blocked = ", ".join(
            str(item.get("dataset"))
            for item in decision.get("blocked", ())
            if isinstance(item, Mapping)
        )
        super().__init__(f"HistoryPort required 证据未通过: {blocked or 'unknown'} (rc={self.rc})")


@dataclass(frozen=True, slots=True)
class HistoryPortEvidenceDecision:
    """一次批次验收的不可变结果。"""

    batch: str
    business_day: str
    as_of: str
    pack_id: str
    checked: tuple[dict[str, Any], ...]
    blocked: tuple[dict[str, Any], ...]
    rc: int = 0
    status: str = "READY"
    publish_allowed: bool = True
    preserve_previous: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "schema_version": HISTORYPORT_EVIDENCE_SCHEMA_VERSION,
            "batch": self.batch,
            "business_day": self.business_day,
            "as_of": self.as_of,
            "pack_id": self.pack_id,
            "checked": [dict(item) for item in self.checked],
            "blocked": [dict(item) for item in self.blocked],
            "rc": self.rc,
            "status": self.status,
            "publish_allowed": self.publish_allowed,
            "preserve_previous": self.preserve_previous,
        }


def _rfc3339(value: Any, field_name: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{field_name} 必须是 RFC3339 字符串")
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"{field_name} 不是合法 RFC3339") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"{field_name} 必须带时区")
    return parsed.isoformat()


def _item_for(payload: Mapping[str, Any], name: str) -> Mapping[str, Any] | None:
    datasets = payload.get("datasets", {})
    artifacts = payload.get("artifacts", {})
    candidate = datasets.get(name) if isinstance(datasets, Mapping) else None
    if candidate is None and isinstance(artifacts, Mapping):
        candidate = artifacts.get(name)
    return candidate if isinstance(candidate, Mapping) else None


def _declared_sources(item: Mapping[str, Any]) -> tuple[str, ...]:
    """解析条目声明的来源身份。

    dataset 必填 ``source_kind``/``provider_id``；ArtifactRef 的最小字段只要求
    ``producer_id``（统一行情数据网关 SPEC §2.4），``source_kind`` 可缺省，故不能
    只看前两者，否则 required ArtifactRef 会被静默跳过。``producer_id`` 允许
    ``<provider>/<stage>`` 形态（如 ``bigqmt_historyport/afterclose``）。
    """

    values: list[str] = []
    for key in ("source_kind", "provider_id", "producer_id"):
        raw = item.get(key)
        if isinstance(raw, str) and raw.strip():
            values.append(raw.strip())
    return tuple(values)


def _is_historyport_source(value: str) -> bool:
    normalized = value.strip().lower()
    return normalized == HISTORYPORT_PROVIDER_ID or normalized.startswith(
        f"{HISTORYPORT_PROVIDER_ID}/"
    )


def _is_artifact_storage_kind(value: str) -> bool:
    """``artifact_store`` 只是物理存储位置，与生产者身份正交（SPEC §2.9）。"""

    return value.strip().lower() in _ARTIFACT_STORAGE_KINDS


def _check_item(name: str, item: Mapping[str, Any]) -> dict[str, Any]:
    declared = _declared_sources(item)
    historyport_sources = tuple(value for value in declared if _is_historyport_source(value))
    other_sources = tuple(
        value
        for value in declared
        if not _is_historyport_source(value) and not _is_artifact_storage_kind(value)
    )
    result: dict[str, Any] = {
        "dataset": name,
        "required": True,
        "source_kind": declared[0] if declared else None,
    }
    if historyport_sources and other_sources:
        # 同一输入同时声明 HistoryPort 与非 HistoryPort 来源 ⇒ 身份矛盾，fail-closed。
        result.update(
            {
                "status": "BLOCKED",
                "reason_code": "SOURCE_CONFLICT",
                "sources": list(declared),
            }
        )
        return result
    if not historyport_sources:
        result["status"] = "SKIPPED_NON_HISTORYPORT"
        return result
    capability = DATASET_CAPABILITIES.get(name)
    evidence = item.get("capability_evidence")
    result["capability"] = capability
    if capability is None:
        result.update({"status": "BLOCKED", "reason_code": "CAPABILITY_NOT_REGISTERED"})
        return result
    if not isinstance(evidence, Mapping):
        result.update({"status": "BLOCKED", "reason_code": "CAPABILITY_EVIDENCE_MISSING"})
        return result
    evidence_path = evidence.get("path")
    if not isinstance(evidence_path, str) or not Path(evidence_path).is_absolute():
        result.update({"status": "BLOCKED", "reason_code": "CAPABILITY_EVIDENCE_PATH_INVALID"})
        return result
    digest = evidence.get("sha256")
    if not isinstance(digest, str) or not _SHA256.fullmatch(digest.lower()):
        result.update({"status": "BLOCKED", "reason_code": "CAPABILITY_EVIDENCE_SHA_INVALID"})
        return result
    try:
        verified = load_capability_evidence(evidence, capability=capability, require_proven=True)
    except (CapabilityEvidenceError, OSError, ValueError) as exc:
        result.update(
            {
                "status": "BLOCKED",
                "reason_code": "CAPABILITY_EVIDENCE_INVALID",
                "detail": str(exc),
            }
        )
        return result
    result.update(
        {
            "status": "PROVEN",
            "path": verified.path,
            "sha256": verified.sha256,
            "evidence_status": verified.status,
        }
    )
    return result


def check_historyport_evidence(
    payload: Mapping[str, Any], batch: str
) -> HistoryPortEvidenceDecision:
    """验收批次 required 输入中的 HistoryPort 能力证据。

    函数不抛业务阻断异常，返回结果供 heartbeat/state 写入；生产调用方应再调用
    :func:`require_historyport_evidence` 执行 fail-closed。
    """

    try:
        value = validate_pack(payload, allow_legacy_sources=True)
        requirement = get_batch_requirement(batch)
        business_day = value["business_day"]
        as_of = _rfc3339(value["as_of"], "pack.as_of")
        pack_id = str(value["pack_id"])
    except (MarketInputError, KeyError, ValueError, TypeError) as exc:
        return HistoryPortEvidenceDecision(
            batch=str(batch),
            business_day=str(payload.get("business_day", ""))
            if isinstance(payload, Mapping)
            else "",
            as_of=str(payload.get("as_of", "")) if isinstance(payload, Mapping) else "",
            pack_id=str(payload.get("pack_id", "")) if isinstance(payload, Mapping) else "",
            checked=(),
            blocked=({"dataset": "__pack__", "reason_code": "PACK_INVALID", "detail": str(exc)},),
            rc=HISTORYPORT_BLOCKED_RC,
            status="BLOCKED",
            publish_allowed=False,
            preserve_previous=True,
        )

    checked: list[dict[str, Any]] = []
    blocked: list[dict[str, Any]] = []
    for name in requirement.required:
        item = _item_for(value, name)
        if item is None:
            result = {
                "dataset": name,
                "required": True,
                "status": "BLOCKED",
                "reason_code": "INPUT_MISSING",
            }
        else:
            result = _check_item(name, item)
        checked.append(result)
        if result.get("status") == "BLOCKED":
            blocked.append(result)
    is_blocked = bool(blocked)
    return HistoryPortEvidenceDecision(
        batch=batch,
        business_day=business_day,
        as_of=as_of,
        pack_id=pack_id,
        checked=tuple(checked),
        blocked=tuple(blocked),
        rc=HISTORYPORT_BLOCKED_RC if is_blocked else 0,
        status="BLOCKED" if is_blocked else "READY",
        publish_allowed=not is_blocked,
        preserve_previous=is_blocked,
    )


def write_historyport_blocked_state(
    path: str | Path, decision: HistoryPortEvidenceDecision
) -> dict[str, Any]:
    """原子写入本次验收状态（READY/BLOCKED）；状态是观测面，不改变旧池或发布指针。"""

    payload = decision.as_dict()
    payload["schema_version"] = HISTORYPORT_BLOCKED_STATE_SCHEMA_VERSION
    atomic_write_json(Path(path), payload, durable=True, overwrite=True)
    return payload


def require_historyport_evidence(
    payload: Mapping[str, Any],
    batch: str,
    *,
    state_path: str | Path | None = None,
) -> dict[str, Any]:
    """required 缺证据时写阻断状态并抛出固定 rc=2 异常。"""

    decision = check_historyport_evidence(payload, batch)
    state = decision.as_dict()
    if state_path is not None:
        state = write_historyport_blocked_state(state_path, decision)
    if not decision.publish_allowed:
        raise HistoryPortEvidenceError(state)
    return state


__all__ = [
    "DATASET_CAPABILITIES",
    "HISTORYPORT_BLOCKED_RC",
    "HISTORYPORT_DIAGNOSTIC_ONLY",
    "HISTORYPORT_BLOCKED_STATE_SCHEMA_VERSION",
    "HISTORYPORT_EVIDENCE_SCHEMA_VERSION",
    "HISTORYPORT_PROVIDER_ID",
    "HistoryPortEvidenceDecision",
    "HistoryPortEvidenceError",
    "check_historyport_evidence",
    "require_historyport_evidence",
    "write_historyport_blocked_state",
]
