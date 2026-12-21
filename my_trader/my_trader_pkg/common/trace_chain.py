"""跨域交易链证据校验器。"""

from __future__ import annotations

from typing import Any, Iterable
import re


REQUIRED_STAGES = ("research", "signal", "order", "fill", "nav")
_STAGE_INDEX = {stage: index for index, stage in enumerate(REQUIRED_STAGES)}
TRACE_SCHEMA_VERSION = "trace-chain.v2"
_GIT_SHA_RE = re.compile(r"\A[0-9a-fA-F]{40}\Z")
_CONFIG_HASH_RE = re.compile(r"\A[0-9a-fA-F]{64}\Z")


def validate_trace_chain(
    events: Iterable[dict[str, Any]],
    *,
    required_stages: Iterable[str] = REQUIRED_STAGES,
    strict: bool = False,
    schema_version: str = TRACE_SCHEMA_VERSION,
) -> dict[str, Any]:
    """校验一次运行的事件是否具备同一 trace、完整阶段和父子链接。

    ``strict=True`` 是 B3 生产验收闸：事件必须携带统一 schema、唯一 id、
    显式根节点、账户/池范围和代码/配置身份；父节点只能向前推进阶段，
    不允许循环、跨账户/池串链或未知 schema。默认宽松模式保留旧诊断调用的
    兼容性，但不应作为发布放行判据。
    """
    items = list(events)
    errors: list[str] = []
    if not items:
        errors.append("event_count_zero")
    trace_ids = {str(item.get("run_trace_id") or "") for item in items}
    trace_ids.discard("")
    if len(trace_ids) != 1 or len(trace_ids) != len({item.get("run_trace_id") for item in items}):
        errors.append("run_trace_id_missing_or_mixed")
    raw_ids = [item.get("event_id") for item in items]
    ids = {str(event_id) for event_id in raw_ids if event_id}
    if strict and (
        len(ids) != len(raw_ids) or any(not isinstance(event_id, str) for event_id in raw_ids)
    ):
        errors.append("event_id_missing_or_not_string")
    if len(ids) != len(raw_ids):
        errors.append("event_id_duplicate")
    stages = {str(item.get("stage")) for item in items}
    for stage in required_stages:
        if stage not in stages:
            errors.append(f"stage_missing:{stage}")
    if strict:
        if any(
            not isinstance(item.get("run_trace_id"), str)
            or not item.get("run_trace_id", "").strip()
            for item in items
        ):
            errors.append("run_trace_id_missing_or_not_string")
        scopes = {(item.get("account_id"), item.get("pool_id")) for item in items}
        if any(
            not isinstance(account, str)
            or not account.strip()
            or not isinstance(pool, str)
            or not pool.strip()
            for account, pool in scopes
        ):
            errors.append("scope_missing_account_or_pool")
        if len(scopes) > 1:
            errors.append("scope_mixed_account_or_pool")
        for item in items:
            if item.get("schema_version") != schema_version:
                errors.append("schema_incompatible")
            if not isinstance(item.get("code_sha"), str) or not _GIT_SHA_RE.fullmatch(
                item.get("code_sha", "")
            ):
                errors.append("code_sha_invalid")
            if not isinstance(item.get("config_hash"), str) or not _CONFIG_HASH_RE.fullmatch(
                item.get("config_hash", "")
            ):
                errors.append("config_hash_invalid")
            if not isinstance(item.get("event_id"), str) or not item["event_id"].strip():
                errors.append("event_id_missing_or_not_string")
        roots = [item for item in items if item.get("stage") == "research"]
        if not roots or any(
            "parent_event_id" not in item or item.get("parent_event_id") is not None
            for item in roots
        ):
            errors.append("research_root_parent_must_be_null")
        for item in items:
            stage = str(item.get("stage"))
            if stage not in _STAGE_INDEX:
                errors.append(f"stage_unknown:{stage}")
    for item in items:
        stage = str(item.get("stage"))
        parent = item.get("parent_event_id")
        if strict and stage != "research" and (not isinstance(parent, str) or not parent.strip()):
            code = (
                "parent_event_id_not_string"
                if parent is not None and not isinstance(parent, str)
                else "parent_required"
            )
            errors.append(f"{code}:{item.get('event_id')}")
            continue
        if parent and str(parent) not in ids:
            errors.append(f"parent_missing:{parent}")
        if strict and parent:
            if not isinstance(parent, str):
                errors.append(f"parent_event_id_not_string:{item.get('event_id')}")
                continue
            parent_item = next(
                (candidate for candidate in items if candidate.get("event_id") == parent), None
            )
            if parent_item is not None:
                parent_stage = _STAGE_INDEX.get(str(parent_item.get("stage")), -1)
                child_stage = _STAGE_INDEX.get(str(item.get("stage")), -1)
                if parent_stage < 0 or child_stage < 0 or parent_stage >= child_stage:
                    errors.append(f"stage_order_invalid:{parent}->{item.get('event_id')}")
    if strict:
        # parent links form a DAG; a cycle is a hard invalid trace even if all stages exist.
        by_id = {str(item.get("event_id")): item for item in items if item.get("event_id")}
        for event_id in by_id:
            seen: set[str] = set()
            current = event_id
            while current:
                if current in seen:
                    errors.append(f"parent_cycle:{event_id}")
                    break
                seen.add(current)
                parent = by_id.get(current, {}).get("parent_event_id")
                current = str(parent) if parent else ""
    return {
        "schema_version": schema_version,
        "event_count": len(items),
        "run_trace_id": next(iter(trace_ids), None),
        "stages": sorted(stages),
        "errors": sorted(set(errors)),
        "valid": not errors,
    }


__all__ = ["REQUIRED_STAGES", "TRACE_SCHEMA_VERSION", "validate_trace_chain"]
