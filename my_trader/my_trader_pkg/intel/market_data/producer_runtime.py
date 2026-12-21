"""盘后私有日线阶段到 ``MarketInputPack`` 的最小运行时接线。

本模块只负责编排既有的 snapshot、pack producer 和原子切换 API。它不把
``daily_market_input`` 旧 reference 当作新 pack，也不在缺少质量/manifest
收据时猜造候选包；所有前置证据不完整时都写 BLOCKED，并保留旧 pack。
"""

from __future__ import annotations

import datetime as dt
import json
import logging
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from .collection_snapshot import _paths as collection_paths
from .collection_snapshot import build_collection_snapshot, validate_collection_receipt
from .errors import MarketInputError
from .infra_errors import annotate_infrastructure_error
from .lane_resolver import LANE_BATCHES
from .pack import file_sha256, switch_market_input_pack
from .producer import build_market_input_pack
from .publication import publication_call_identity, record_publication_failure
from .registry import get_batch_requirement

logger = logging.getLogger(__name__)


def _path(value: Any, field: str) -> Path:
    if not isinstance(value, (str, Path)) or not str(value).strip():
        raise ValueError(f"{field} 必须是非空路径")
    path = Path(value)
    if not path.is_absolute():
        raise ValueError(f"{field} 必须是绝对路径")
    return path


def _ref(value: Any, field: str) -> dict[str, str]:
    if not isinstance(value, Mapping):
        raise ValueError(f"{field} 必须是引用对象")
    path = _path(value.get("path"), f"{field}.path")
    digest = value.get("sha256")
    if not isinstance(digest, str) or len(digest) != 64:
        raise ValueError(f"{field}.sha256 必须是 64 位摘要")
    if not path.is_file() or file_sha256(path) != digest.lower():
        raise ValueError(f"{field} 文件不存在或摘要不符")
    return {"path": str(path), "sha256": digest.lower()}


def _same_imported_day(stage: Mapping[str, Any], business_day: dt.date) -> None:
    status = str(stage.get("status", "")).upper()
    if status != "IMPORTED":
        raise ValueError(f"daily/private stage 状态不是同日 IMPORTED: {status or 'MISSING'}")
    declared = stage.get("biz_date") or stage.get("business_day") or stage.get("cutoff")
    if isinstance(declared, dt.date):
        day = declared
    else:
        text = str(declared or "")
        if len(text) == 8 and text.isdecimal():
            text = f"{text[:4]}-{text[4:6]}-{text[6:]}"
        try:
            day = dt.date.fromisoformat(text)
        except ValueError as exc:
            raise ValueError("daily/private stage 缺少合法业务日") from exc
    if day != business_day:
        raise ValueError(
            f"daily/private stage 业务日不一致: stage={day.isoformat()} expected={business_day.isoformat()}"
        )
    cutoff = stage.get("cutoff")
    if cutoff is not None:
        text = str(cutoff)
        if len(text) == 8 and text.isdecimal():
            text = f"{text[:4]}-{text[4:6]}-{text[6:]}"
        try:
            cutoff_day = dt.date.fromisoformat(text)
        except ValueError as exc:
            raise ValueError("daily/private stage cutoff 不是合法业务日") from exc
        if cutoff_day != business_day:
            raise ValueError(
                f"daily/private stage cutoff 不一致: cutoff={cutoff_day.isoformat()} expected={business_day.isoformat()}"
            )


def _collection_for_dataset(
    dataset: str,
    spec: Mapping[str, Any],
    *,
    options: Mapping[str, Any],
    stage: Mapping[str, Any],
    business_day: dt.date,
    as_of: str,
    provider_profile: Mapping[str, Any],
    base: Path,
) -> dict[str, Any]:
    """只重读同一次发布的完整不可变收据；碰撞不追逐 latest。"""
    payload = spec.get("payload")
    if payload is None:
        raise ValueError(f"{dataset}.payload 缺失")
    store = spec.get("quality_store", options.get("quality_store"))
    run_id = spec.get("quality_run_id")
    if store is None or not isinstance(run_id, str) or not run_id.strip():
        raise ValueError(f"{dataset}.quality_store/quality_run_id 缺失")
    root = _path(
        spec.get("collection_root", options.get("collection_root", base / "market-collection")),
        "collection_root",
    )
    # 迟到合入的补件质量收据已封存不可变：冻结窗口随 spec 落到 collection 校验，
    # 否则发布侧仍按默认 300 秒拒收已封存更久的补件（2026-11-20 现场复算）。
    window = spec.get("collection_quality_window_s", options.get("collection_quality_window_s"))
    kwargs: dict[str, Any] = {
        "artifact_type": dataset,
        "artifact_schema_version": spec.get("artifact_schema_version", 1),
        "producer_id": provider_profile.get("provider_id"),
        "producer_run_id": options.get("producer_run_id", stage.get("run_id", "")),
        "business_day": business_day,
        "as_of": as_of,
        "cutoff_id": "afterclose",
        "source_kind": provider_profile.get("source_kind"),
        "payload": payload,
        "quality_store": store,
        "quality_run_id": run_id,
        "bridge": {"daily_stage_receipt": str(stage.get("stage_receipt", ""))},
        **({"max_quality_age_seconds": float(window)} if window is not None else {}),
    }
    try:
        return build_collection_snapshot(root, **kwargs)
    except FileExistsError:
        _, receipt_path = collection_paths(
            root, dataset, business_day.isoformat(), str(kwargs["producer_run_id"])
        )
        receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
        age_kwargs: dict[str, Any] = (
            {"max_quality_age_seconds": float(window)} if window is not None else {}
        )
        checked = validate_collection_receipt(receipt, quality_store=store, **age_kwargs)
        expected = {
            "artifact_type": dataset,
            "artifact_schema_version": kwargs["artifact_schema_version"],
            "producer_id": kwargs["producer_id"],
            "producer_run_id": kwargs["producer_run_id"],
            "business_day": business_day.isoformat(),
            "as_of": dt.datetime.fromisoformat(as_of.replace("Z", "+00:00")).isoformat(),
            "cutoff_id": "afterclose",
            "source_kind": kwargs["source_kind"],
            "bridge": kwargs["bridge"],
        }
        if any(receipt.get(key) != value for key, value in expected.items()) or (
            checked["payload"] != payload or receipt["quality"]["run_id"] != run_id
        ):
            raise ValueError(f"{dataset} 同 run 不可变收据与本次输入不一致") from None
        return {
            **receipt,
            "receipt": {"path": str(receipt_path.resolve()), "sha256": file_sha256(receipt_path)},
        }


def _historical_publication_block(
    stage: Mapping[str, Any], options: Mapping[str, Any]
) -> dict[str, Any] | None:
    """生产入口只拒绝历史合同；不改生产收据，也不伪造历史封存成功。"""
    from .pack import _is_historical_contract

    if not _is_historical_contract(stage, options):
        return None
    return {
        "status": "BLOCKED",
        "rc": 2,
        "preserve_previous": True,
        "execution_blocked": True,
        "promotion_eligible": False,
        "executable_set": [],
        "error": "历史回补禁止生产发布；请使用独立 historical_backfill 封存入口",
    }


def _supplement_gap_metadata(options: Mapping[str, Any]) -> dict[str, Any]:
    """把补件缺口证据归一成发布元数据；无缺口时返回空映射（不污染正常包）。"""
    raw = options.get("supplement_gap")
    if not isinstance(raw, Mapping):
        return {}
    datasets = sorted({str(item) for item in raw.get("datasets") or () if str(item).strip()})
    return {
        "missing_required_datasets": datasets,
        "supplement_merge": {**dict(raw), "status": str(raw.get("status") or "NOT_MERGED")},
    }


def publish_market_input_pack_from_stage(
    stage: Mapping[str, Any],
    business_day: dt.date,
    *,
    config: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """把显式多数据集的真实证据编排为 snapshot → pack → 原子切换。

    config.datasets 逐项提供 payload、quality_run_id、reference、manifest_ref、
    coverage、capability_evidence；quality_store 可以共用顶层配置。provider
    profile 必须同时满足既有 switch API 的必填证据，不能凭默认值伪造。
    """
    if not isinstance(stage, Mapping):
        raise ValueError("stage 必须是 mapping")
    options = dict(config or {})
    blocked = _historical_publication_block(stage, options)
    if blocked is not None:
        return blocked
    stage_receipt = stage.get("stage_receipt")
    base = Path(stage_receipt).resolve().parent if stage_receipt else Path.cwd()
    receipt_path = _path(
        options.get("receipt_path", base / "market-input-pack-switch.json"), "receipt_path"
    )
    heartbeat_raw = options.get("heartbeat_path", base / "market-input-pack-heartbeat.json")
    heartbeat_path = _path(heartbeat_raw, "heartbeat_path") if heartbeat_raw is not None else None
    identity: dict[str, Any] = {
        **publication_call_identity(str(options.get("producer_run_id", stage.get("run_id", ""))))
    }
    if "supplemental_phase" in options:
        identity["supplemental_phase"] = options["supplemental_phase"]
    try:
        _same_imported_day(stage, business_day)
        provider_profile = options.get("provider_profile")
        if not isinstance(provider_profile, Mapping):
            raise ValueError("provider_profile 缺失")
        datasets = options.get("datasets")
        if not isinstance(datasets, Mapping) or not datasets:
            raise ValueError("datasets 必须显式配置非空多数据集 mapping")
        as_of = options.get("as_of", stage.get("source_observed_at"))
        if not isinstance(as_of, str) or not as_of.strip():
            raise ValueError("as_of 缺失")
        if options.get("cutoff_id", "afterclose") != "afterclose":
            raise ValueError("盘后 producer cutoff_id 必须是 afterclose")
        metadata = {
            **dict(options.get("pack_metadata") or {}),
            "business_day": business_day.isoformat(),
            "as_of": as_of,
            "cutoff_id": "afterclose",
        }
        collections = {}
        refs = {}
        # 构建期已判定的 optional 剔除（原件损坏等）与逐项建包拒绝合并；两者都是
        # 「已记名剔除」，不阻断其余有效泳道，也不得被静默丢失。
        excluded_inputs = dict(options.get("excluded_inputs") or {})
        consumer_inputs = {
            name
            for batch in LANE_BATCHES
            for name in (
                *get_batch_requirement(batch).required,
                *(
                    get_batch_requirement(batch).optional
                    if get_batch_requirement(batch).optional_policy == "display_only"
                    else ()
                ),
            )
        }
        common_required = {
            name
            for name in consumer_inputs
            if all(name in get_batch_requirement(batch).required for batch in LANE_BATCHES)
        }
        for name, spec in datasets.items():
            if not isinstance(name, str) or not name.strip() or not isinstance(spec, Mapping):
                raise ValueError("datasets 键/配置必须是非空字符串/mapping")
            if name not in consumer_inputs:
                raise ValueError(f"未登记的消费者输入: {name}")
            try:
                collection = _collection_for_dataset(
                    name,
                    spec,
                    options=options,
                    stage=stage,
                    business_day=business_day,
                    as_of=as_of,
                    provider_profile=provider_profile,
                    base=base,
                )
                for field in ("coverage", "capability_evidence"):
                    if not isinstance(spec.get(field), Mapping):
                        raise ValueError(f"{name}.{field} 必须是 mapping")
                reference = {
                    **(
                        {"legacy_adapter": spec["legacy_adapter"]}
                        if "legacy_adapter" in spec
                        else {}
                    ),
                    "reference": _ref(spec.get("reference"), f"{name}.reference"),
                    "manifest_ref": _ref(spec.get("manifest_ref"), f"{name}.manifest_ref"),
                    "coverage": dict(spec.get("coverage") or {}),
                    "capability_evidence": dict(spec.get("capability_evidence") or {}),
                    "latest_data_day": spec.get("latest_data_day", business_day.isoformat()),
                    "price_basis": spec.get("price_basis", provider_profile.get("price_basis")),
                    "fill_data": spec.get("fill_data", provider_profile.get("fill_data")),
                }
                if not reference["coverage"] or not reference["capability_evidence"]:
                    raise ValueError(f"{name}.coverage/capability_evidence 缺失")
                # 先逐项过同一生产建包合同。失效输入不进入最终包，
                # 不是在消费者校验时吞异常，也不改写原始身份或引用。
                build_market_input_pack(
                    pack_metadata=metadata,
                    provider_profile=provider_profile,
                    dataset_refs={name: reference},
                    collection_receipts={name: collection},
                )
            except OSError as exc:
                # 基础设施错误（I/O、权限、磁盘满、Windows MAX_PATH）不是
                # 「输入缺失/无效」：旧实现把它折成 EXCLUDED，消费侧随后只读到
                # 「batch bc_scan 缺少 required 输入: limit_pool」，把路径故障
                # 误判成夹具污染（2026-11-23 一轮 6 簇连坐）。原样上抛并补操作
                # 上下文，由外层统一落 infra 证据。
                annotate_infrastructure_error(exc, operation="collection_snapshot", dataset=name)
                raise
            except (ValueError, RuntimeError) as exc:
                if isinstance(exc, RuntimeError) and not str(exc).startswith("QUALITY_"):
                    raise
                if name in common_required:
                    raise
                # 所需消费者仍由下方 validate_for_batch 严格拒绝；
                # 不能将某一泳道的必需输入故障升级为无关泳道全局失败。
                excluded_inputs[name] = {
                    "status": "EXCLUDED",
                    "reason": str(exc),
                    "reference": spec.get("reference"),
                    "manifest_ref": spec.get("manifest_ref"),
                }
                continue
            refs[name] = reference
            collections[name] = collection
        candidate = build_market_input_pack(
            pack_metadata=metadata,
            provider_profile=provider_profile,
            dataset_refs=refs,
            collection_receipts=collections,
        )
        executable_set = []
        blocked_batches = {}
        # 补件缺口：这些 required 输入已封存在同日补件 run，却没进本包（见 daily_inputs
        # 的合入/回退）。被它们阻断的泳道必须写明「补件未合入」，不能只显示「缺少输入」
        # ——2026-11-20 现场正是因为两者无法区分，bc_scan 长期停摆却无人可追。
        gap_datasets = set(_supplement_gap_metadata(options).get("missing_required_datasets") or ())
        unmerged: set[str] = set()
        # 盘前简报是只读消费者，不参与泳道 required 交集和采集必需集。
        for batch in sorted(LANE_BATCHES | {"preopen_brief"}):
            absent = [name for name in get_batch_requirement(batch).required if name not in refs]
            try:
                candidate.validate_for_batch(
                    batch,
                    verify_references=True,
                    expected_business_day=business_day,
                    expected_cutoff_id="afterclose",
                )
            except MarketInputError as exc:
                reason = str(exc)
                blocked_by_supplement = [name for name in absent if name in gap_datasets]
                if blocked_by_supplement:
                    reason = f"{reason}；{'、'.join(blocked_by_supplement)} 补件未合入"
                    unmerged.update(blocked_by_supplement)
                    logger.warning(
                        "行情包批次 %s 因补件未合入被阻断：%s",
                        batch,
                        "、".join(blocked_by_supplement),
                    )
                blocked_batches[batch] = reason
                logger.debug("候选包不能执行批次 %s: %s", batch, exc)
                continue
            executable_set.append(batch)
        if not executable_set:
            raise ValueError("候选包没有通过 validate_for_batch 的可执行批次")
        # lagged 输入（lt/mt 的 financial）缺席不再挡住泳道，但「已封存却未合入」仍是缺口：
        # 泳道会落到显式滞后路径，必须在发布元数据与常驻心跳里可见（2026-11-24 UP-02）。
        lagged_inputs = {
            name for batch in LANE_BATCHES for name in get_batch_requirement(batch).lagged
        }
        unmerged.update(name for name in gap_datasets if name in lagged_inputs and name not in refs)
        supplement_metadata = _supplement_gap_metadata(options)
        if supplement_metadata:
            # 只有真正挡住泳道的数据集才算缺口；合入成功的数据集只留「已合入」证据。
            supplement_metadata["missing_required_datasets"] = sorted(unmerged)
            supplement_metadata["supplement_merge"]["unmerged_datasets"] = sorted(unmerged)
        target_path = _path(
            options.get(
                "target_path",
                receipt_path.parent
                / "market-input-pack-runs"
                / candidate.pack_sha256
                / "market-input-pack.json",
            ),
            "target_path",
        )
        return switch_market_input_pack(
            candidate,
            profile=options.get("switch_profile", provider_profile),
            target_path=target_path,
            receipt_path=receipt_path,
            heartbeat_path=heartbeat_path,
            expected_business_day=business_day,
            expected_cutoff_id="afterclose",
            publication_metadata={
                "executable_set": executable_set,
                "target_path": str(target_path),
                "pack_sha256": candidate.pack_sha256,
                "business_day": business_day.isoformat(),
                "cutoff_id": "afterclose",
                **identity,
                **{
                    name: options[name]
                    for name in ("parent_pack_sha256", "publication_deadline")
                    if name in options
                },
                "collection_receipts": collections,
                "degraded": bool(excluded_inputs),
                "degraded_batches": sorted(blocked_batches),
                "excluded_inputs": excluded_inputs,
                "blocked_batches": blocked_batches,
                **supplement_metadata,
            },
        )
    except Exception as exc:
        return record_publication_failure(
            receipt_path,
            heartbeat_path,
            business_day=business_day.isoformat(),
            error=str(exc),
            now=dt.datetime.now(dt.UTC),
            metadata={**identity, **_supplement_gap_metadata(options)},
            # 原始异常必须上抛到记录层：只传字符串会丢掉 errno/路径/路径长度，
            # 基础设施错误就退化回「一句自然语言」，无法与业务拒绝分流。
            exception=exc,
            operation="publication_stage",
        )


__all__ = ["publish_market_input_pack_from_stage"]
