"""行情包发布身份、降级契约及唯一授权收据的提交。"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from my_trader_pkg.common.atomic_io import atomic_write_file, atomic_write_json
from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.env_utils import env_str_raw

from .infra_errors import (
    INFRASTRUCTURE,
    UNCLASSIFIED,
    classify_error,
    infrastructure_failure,
    is_infrastructure_error,
)
from .publication_projection import publication_state

if TYPE_CHECKING:
    from .pack import MarketInputPack

logger = logging.getLogger(__name__)
_ARCHIVE_TOKEN_LENGTH = 16

#: 失败记录里的业务缩水证据面。基础设施错误不得携带它们：消费侧只认
#: blocked_batches / excluded_inputs 就会把路径故障读成「缺少 required 输入」。
_BUSINESS_REJECTION_KEYS = (
    "degraded",
    "degraded_batches",
    "blocked_batches",
    "excluded_inputs",
    "missing_required_datasets",
    "supplement_merge",
)


def _archive_token(value: str) -> str:
    return value[:_ARCHIVE_TOKEN_LENGTH]


def is_historical_contract(*sources: Mapping[str, Any]) -> bool:
    """历史身份不得因 purpose 默认值或外层转发而失去发布隔离。"""
    for source in sources:
        if not isinstance(source, Mapping):
            continue
        if (
            source.get("historical_backfill")
            or isinstance(source.get("purpose"), str)
            and source["purpose"].strip() == "backfill"
            or isinstance(source.get("run_kind"), str)
            and source["run_kind"].strip() == "backfill"
        ):
            return True
        for key in ("pack_metadata", "expected_scope"):
            nested = source.get(key)
            if isinstance(nested, Mapping) and is_historical_contract(nested):
                return True
    return False


def publication_call_identity(producer_run_id: str) -> dict[str, str]:
    identity = {"producer_run_id": producer_run_id}
    invocation = env_str_raw("MT_PROJECT_INVOCATION_ID").strip()
    if invocation:
        identity["project_invocation_id"] = invocation
    return identity


def _lock_path(receipt: Path) -> Path:
    receipt.parent.mkdir(parents=True, exist_ok=True)
    return receipt.with_suffix(".lock")


@dataclass(frozen=True)
class _ActivePublication:
    receipt: dict[str, Any]
    raw: bytes
    pack: MarketInputPack


def _read_active_publication(receipt_path: Path, now: dt.datetime) -> _ActivePublication | None:
    """只从唯一 switch 读已提交授权。封存收据只用于交叉核验。"""
    from .errors import MarketInputError
    from .pack import MarketInputPack, file_sha256

    try:
        raw = receipt_path.read_bytes()
    except FileNotFoundError:
        logger.debug("行情发布收据不存在：%s", receipt_path)
        raw = None
    if raw is None:
        return None
    try:
        receipt = json.loads(raw)
        if (
            not isinstance(receipt, dict)
            or receipt.get("status") != "PASS"
            or type(receipt.get("rc")) is not int
            or receipt["rc"] != 0
            or receipt.get("cutoff_id") != "afterclose"
        ):
            return None
        business_day = receipt["business_day"]
        target = Path(receipt["target_path"])
        digest = receipt["new_pack_sha256"]
        batches = receipt["executable_set"]
        timestamp = dt.datetime.fromisoformat(receipt["timestamp"])
        if (
            not target.is_absolute()
            or not isinstance(digest, str)
            or len(digest) != 64
            or receipt.get("pack_sha256", digest) != digest
            or not isinstance(batches, list)
            or not batches
            or len(set(batches)) != len(batches)
            or timestamp.tzinfo is None
            or timestamp.astimezone(CN_TZ).date().isoformat() != business_day
            or timestamp > now
            or not receipt.get("producer_run_id")
        ):
            return None
        reference = receipt.get("stage_reference")
        if reference is not None:
            stage_path = Path(reference["path"])
            if not stage_path.is_absolute() or file_sha256(stage_path) != reference["sha256"]:
                return None
            sealed = json.loads(stage_path.read_bytes())
            fields = (
                "target_path",
                "new_pack_sha256",
                "executable_set",
                "producer_run_id",
                "project_invocation_id",
                "business_day",
                "cutoff_id",
            )
            if sealed.get("status") != "SEALED" or any(
                sealed.get(key) != receipt.get(key) for key in fields
            ):
                return None
        pack = MarketInputPack.read(target, expected_sha256=digest, verify_references=False)
        if (
            pack.payload["purpose"] != "production"
            or pack.payload["business_day"] != business_day
            or pack.payload["cutoff_id"] != "afterclose"
        ):
            return None
    except (KeyError, TypeError, AttributeError, ValueError, OSError, MarketInputError) as exc:
        logger.warning("原行情发布收据不可核实 path=%s: %s", receipt_path, exc)
    else:
        return _ActivePublication(receipt, raw, pack)
    return None


def _current_publication(
    active: _ActivePublication | None,
    business_day: str | None,
    cutoff_id: str | None,
    now: dt.datetime,
) -> _ActivePublication | None:
    """只有当时仍满足全部泳道合同的发布可以继续使用。

    「仍然有效」按 2026-11-30 用户裁决（``pool_contract.md`` §7）的完成界限判定：
    业务日 D 的发布在 ``next_trading_day(D)`` 09:15 前都算当天产物，不按自然日
    同日比较 —— 周五/节前发布到下一交易日盘前仍可复用，越过截止点才失效。
    """
    from my_trader_pkg.market.trading_session import carry_over_deadline

    from .errors import MarketInputError
    from .lane_resolver import resolve_lane_input
    from .pack import MarketInputPack

    if (
        active is None
        or business_day is None
        or active.receipt["business_day"] != business_day
        or cutoff_id != "afterclose"
    ):
        return None
    # 业务日已与收据身份互核，格式由发布侧 ``isoformat()`` 保证；非法串按错拒绝。
    if now >= carry_over_deadline(dt.date.fromisoformat(business_day)):
        return None
    try:
        pack = MarketInputPack.from_dict(active.pack.as_dict(), verify_references=True)
        for batch in active.receipt["executable_set"]:
            resolve_lane_input(
                pack,
                batch,
                verify_references=False,
                expected_business_day=business_day,
                expected_cutoff_id=cutoff_id,
                now=now,
            )
    except (KeyError, TypeError, AttributeError, ValueError, OSError, MarketInputError) as exc:
        logger.warning("原行情发布收据不可复用 path=%s: %s", active.receipt["target_path"], exc)
    else:
        return active
    return None


def _archive_publication(receipt: Path, previous: _ActivePublication) -> dict[str, str]:
    digest = hashlib.sha256(previous.raw).hexdigest()
    path = (
        receipt.parent
        / "market-input-pack-runs"
        / _archive_token(previous.pack.pack_sha256)
        / f"publication-{_archive_token(digest)}.json"
    ).resolve()
    # 归档名含包摘要与收据摘要，深层目录下临时名会顶到 Windows 260 字符上限；
    # 临时件单独取短名，最终名仍按 caller 的归档契约独占落位。
    path.parent.mkdir(parents=True, exist_ok=True)
    staged = path.parent / f".pub-{uuid4().hex[:12]}"
    try:
        atomic_write_file(staged, lambda tmp: tmp.write_bytes(previous.raw), durable=True)
        try:
            os.link(staged, path)
        except FileExistsError:
            if path.read_bytes() != previous.raw:
                raise ValueError(f"原行情发布收据归档字节冲突: {path}") from None
    finally:
        staged.unlink(missing_ok=True)
    return {"path": str(path), "sha256": digest}


def _write_attempt(receipt: Path, *, name: str, evidence: dict[str, Any]) -> dict[str, Any]:
    output = receipt.parent / "market-input-pack-runs" / f"attempt-{uuid4().hex}" / f"{name}.json"
    record = {**evidence, "attempt_receipt": str(output)}
    atomic_write_json(output, record, durable=True, overwrite=False)
    return record


def _write_heartbeat(path: Path | None, evidence: Mapping[str, Any]) -> str | None:
    if path is not None:
        try:
            atomic_write_json(path, evidence, durable=True)
        except OSError as exc:
            logger.warning("行情发布心跳写入失败 path=%s: %s", path, exc)
            return str(exc)
    return None


def _blocked(
    receipt: Path,
    heartbeat: Path | None,
    *,
    business_day: str | None,
    cutoff_id: str | None,
    error: str,
    now: dt.datetime,
    previous: Mapping[str, Any] | None,
    metadata: Mapping[str, Any],
    keep_active: bool = False,
    infra: Mapping[str, Any] | None = None,
    error_kind: str = UNCLASSIFIED,
) -> dict[str, Any]:
    """写 BLOCKED 失败记录；业务拒绝与基础设施错误在此分流但共用落盘格式。

    status 仍为 BLOCKED：下游一律以「非 PASS = 本次发布未获授权」处理，改成新
    状态会让存量消费方把失败误读成可用。分流由 error_kind / infra_error 表达：
    业务拒绝照旧带 blocked_batches / excluded_inputs 等业务证据；基础设施错误
    则不带任何业务缩水字段，并显式给出 errno/路径/路径长度/操作/MAX_PATH 提示。
    error_kind 三态：infrastructure / rejection / unclassified，未知异常不得
    默认成 rejection。
    """
    evidence: dict[str, Any] = {**metadata}
    if infra is not None:
        evidence.update(
            {
                "error": infra["error"],
                "error_kind": INFRASTRUCTURE,
                "infra_error": infra["infra_error"],
            }
        )
        for key in _BUSINESS_REJECTION_KEYS:
            evidence.pop(key, None)
    else:
        evidence.update({"error": error, "error_kind": error_kind or UNCLASSIFIED})
    evidence.update(
        {
            "business_day": business_day,
            "cutoff_id": cutoff_id,
            "status": "BLOCKED",
            "rc": 2,
            "preserve_previous": True,
            "executable_set": [],
            "previous_publication_verified": previous is not None,
            "previous_pack_sha256": previous["new_pack_sha256"] if previous else None,
            "new_pack_sha256": None,
            "timestamp": _timestamp(now),
        }
    )
    record = _write_attempt(
        receipt,
        name="publication-failed",
        evidence=evidence,
    )
    if previous is None and not keep_active:
        atomic_write_json(receipt, record, durable=True)
    heartbeat_error = _write_heartbeat(heartbeat if heartbeat != receipt else None, record)
    if heartbeat_error is not None:
        record["heartbeat_error"] = heartbeat_error
    return record


def record_publication_failure(
    receipt: Path,
    heartbeat: Path | None,
    *,
    business_day: str,
    error: str,
    now: dt.datetime,
    metadata: Mapping[str, Any],
    exception: BaseException | None = None,
    operation: str | None = None,
) -> dict[str, Any]:
    """打包或封存失败时保留原合法授权，并记录本调用失败。

    exception 用于把基础设施错误（OSError 家族）与业务拒绝分流：传入原始异常
    才能拿到 errno / 路径 / 路径长度 / 操作名，只传 error 文本会把类型信息丢掉
    （2026-11-23 MAX_PATH 误判的直接成因）。不传 exception 时 error_kind 记为
    unclassified，不猜测成 rejection；其余字段与旧版一致。
    """
    cutoff_id = "afterclose"
    infra = (
        infrastructure_failure(
            exception,
            operation=getattr(exception, "mt_operation", None) or operation,
        )
        if is_infrastructure_error(exception)
        else None
    )
    with exclusive_file_lock(_lock_path(receipt)):
        active = _read_active_publication(receipt, now)
        current = _current_publication(active, business_day, cutoff_id, now)
        keep_active = False
        if active is not None and current is None:
            try:
                _archive_publication(receipt, active)
            except (OSError, ValueError) as exc:
                logger.warning("原行情发布收据归档失败 path=%s: %s", receipt, exc)
                keep_active = True
        return _blocked(
            receipt,
            heartbeat,
            business_day=business_day,
            cutoff_id=cutoff_id,
            error=error,
            now=now,
            previous=current.receipt if current else None,
            metadata=metadata,
            keep_active=keep_active,
            infra=infra,
            error_kind=classify_error(exception),
        )


def _timestamp(value: dt.datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def read_current_pack_publication(
    receipt: Path, *, business_day: str, now: dt.datetime
) -> Mapping[str, Any] | None:
    """核验当天仍生效的盘后授权及其固定原件。"""
    active = _read_active_publication(receipt, now)
    current = _current_publication(active, business_day, "afterclose", now)
    return current.receipt if current is not None else None


def _require_business_day(business_day: str | None, now: dt.datetime) -> None:
    if business_day is not None and business_day != now.astimezone(CN_TZ).date().isoformat():
        raise ValueError(f"行情发布提交已越过北京时间业务日 {business_day}")


def _data_versions(value: Mapping[str, Any]) -> dict[str, str]:
    return {
        name: item["reference"]["sha256"]
        for group in ("datasets", "artifacts")
        for name, item in value.get(group, {}).items()
    }


def _recorded_excluded_inputs(state: Mapping[str, Any]) -> frozenset[str]:
    """同日防缩水闸认的「记名剔除」集合；这不是降级判据。

    只有发布方逐项写清 ``status=EXCLUDED`` 且 ``reason`` 非空的输入才算缩水
    证据；``degraded`` 仍由 :func:`publication_projection.publication_state`
    唯一判定，本函数只回答「这次缩水能否归因」。
    """
    raw = state.get("excluded_inputs")
    if not isinstance(raw, Mapping):
        return frozenset()
    return frozenset(
        str(name)
        for name, item in raw.items()
        if isinstance(item, Mapping)
        and item.get("status") == "EXCLUDED"
        and str(item.get("reason") or "").strip()
    )


def _lane_loss_is_recorded(
    batch: str,
    old_data: Mapping[str, str],
    new_data: Mapping[str, str],
    recorded: frozenset[str],
) -> bool:
    """泳道丢失必须能被「本次新缺且已记名」的 required 输入完整解释。

    只凭「某个输入被剔除」不够：``sector_members`` 静默丢失却只记名
    ``index_daily`` 时，``mt_scan`` 的丢失没有证据；泳道因到期/质量等非输入
    原因丢失时 ``newly_missing`` 为空，同样 fail-closed 继续拒。
    """
    from .registry import get_batch_requirement

    required = set(get_batch_requirement(batch).required)
    newly_missing = (required & set(old_data)) - set(new_data)
    return bool(newly_missing) and newly_missing <= recorded


def _same_material(candidate: Mapping[str, Any], previous: Mapping[str, Any]) -> bool:
    return (
        _data_versions(candidate) == _data_versions(previous)
        and candidate["expected_scope"] == previous["expected_scope"]
    )


def _seal_publication_version(
    candidate: MarketInputPack, target: Path, result: Mapping[str, Any], *, verify: bool
) -> dict[str, str]:
    from .pack import MarketInputPack, file_sha256

    try:
        atomic_write_file(target, candidate.write, durable=True, overwrite=False)
    except FileExistsError:
        if not verify:
            raise
    if verify:
        MarketInputPack.read(target, expected_sha256=candidate.pack_sha256, verify_references=True)

    # 单独的封存只证明候选原件；授权由现行 switch 的原子提交确定。
    # 封存件与 64 位包摘要目录同级，Windows MAX_PATH(260) 下
    # ``<name>.tmp.<pid>.<tid>`` 的原子临时名会顶破上限（门禁深临时目录实测
    # [Errno 2]，10 枚发布用例整片 BLOCKED）；沿用归档短令牌而不是整段 uuid4，
    # 名称不对外承约（消费方只读 receipt 的 stage_reference.path + sha256）。
    path = target.with_name(f"stage-{uuid4().hex[:_ARCHIVE_TOKEN_LENGTH]}.json")
    sealed = {**result, "status": "SEALED"}
    atomic_write_json(path, sealed, durable=True, overwrite=False)
    return {"path": str(path), "sha256": file_sha256(path)}


def commit_pack_publication(
    candidate: MarketInputPack,
    *,
    target: Path,
    receipt: Path,
    heartbeat: Path | None,
    business_day: str | None,
    cutoff_id: str | None,
    profile: Mapping[str, Any],
    metadata: Mapping[str, Any],
    now: Callable[[], dt.datetime],
    error: str | None,
) -> dict[str, Any]:
    """封存版本对象，原子提交唯一授权收据；只有写者进入提交锁。"""
    destinations = [target.resolve(), receipt.resolve()]
    if heartbeat is not None:
        destinations.append(heartbeat.resolve())
    if len(set(destinations)) != len(destinations):
        raise ValueError("版本包、发布收据及心跳路径必须彼此独立")
    state = publication_state(metadata)
    with exclusive_file_lock(_lock_path(receipt)):
        active = _read_active_publication(receipt, now())
        current = _current_publication(active, business_day, cutoff_id, now())
        previous = current.receipt if current else None
        try:
            if error is not None:
                raise ValueError(error)
            _require_business_day(business_day, now())
            deadline = None
            if "publication_deadline" in metadata:
                deadline = dt.datetime.fromisoformat(metadata["publication_deadline"])
                if deadline.tzinfo is None or now() >= deadline:
                    raise ValueError("已过补件发布截止")
            parent_digest = metadata.get("parent_pack_sha256")
            if "parent_pack_sha256" in metadata and (
                current is None or parent_digest != current.pack.pack_sha256
            ):
                raise ValueError("迟补父包摘要与当前已授权版本不一致")
            if business_day is not None and target.exists():
                from .pack import MarketInputPack

                MarketInputPack.read(target, expected_sha256=candidate.pack_sha256)
            candidate_payload = getattr(candidate, "payload", None)
            if not isinstance(candidate_payload, Mapping):
                candidate_payload = candidate.as_dict()
            new_names = {
                name
                for group in ("datasets", "artifacts")
                for name in candidate_payload.get(group) or {}
            }
            recorded = _recorded_excluded_inputs(state)
            # 「写明缺了什么」必须与实际一致：记名了却仍在本包里的输入是伪造证据，
            # 不得进入回执/心跳冒充缩水。此处只比名字，不为兼容桩载荷读取引用摘要。
            mislabelled = set(state["excluded_inputs"]) & new_names
            if mislabelled:
                raise ValueError(
                    "记名剔除与本包实际存在的输入冲突: " + ",".join(sorted(mislabelled))
                )
            if current is not None:
                old_receipt, old_pack = current.receipt, current.pack
                old_data = _data_versions(old_pack.payload)
                new_data = _data_versions(candidate.payload)
                lost_data = set(old_data) - set(new_data)
                # 记名集合必须 ⊆ 本次实际丢失：伪造「未丢失的输入被剔除」不得充当
                # 缩水证据（纵深防御，供未来新增判据沿用同一证据面）。
                recorded &= lost_data
                lost_lanes = set(old_receipt["executable_set"]) - set(state["executable_set"])
                # 2026-11-23 用户裁决①：同日重发只在「缩水已被发布方逐项记名」时放行。
                # 材料名丢失必须全部命中 excluded_inputs；泳道丢失必须能被该泳道本次
                # 新缺的 required 输入完整解释。未被记名的静默丢失、观察时点前移
                # 继续按原合同拒绝。
                if (
                    (lost_data - recorded)
                    or any(
                        not _lane_loss_is_recorded(batch, old_data, new_data, recorded)
                        for batch in sorted(lost_lanes)
                    )
                    or dt.datetime.fromisoformat(candidate.payload["as_of"])
                    < dt.datetime.fromisoformat(old_pack.payload["as_of"])
                ):
                    raise ValueError("重试候选缺少原已授权材料、泳道或原观察时点")
                if candidate.pack_sha256 == old_pack.pack_sha256 or (
                    _same_material(candidate.payload, old_pack.payload)
                    and state["executable_set"] == old_receipt["executable_set"]
                    and state["excluded_inputs"] == old_receipt.get("excluded_inputs", {})
                ):
                    if parent_digest is not None:
                        raise ValueError("迟补候选未推进已授权版本")
                    verified_at = now()
                    _require_business_day(business_day, verified_at)
                    reuse = _write_attempt(
                        receipt,
                        name="publication-reused",
                        evidence={
                            "status": "REUSED",
                            "business_day": business_day,
                            "cutoff_id": cutoff_id,
                            "producer_run_id": metadata.get("producer_run_id"),
                            "project_invocation_id": metadata.get("project_invocation_id"),
                            "verified_at": _timestamp(verified_at),
                            **(
                                {"supplemental_phase": metadata["supplemental_phase"]}
                                if "supplemental_phase" in metadata
                                else {}
                            ),
                            "original_publication": {
                                key: old_receipt[key]
                                for key in (
                                    "target_path",
                                    "new_pack_sha256",
                                    "producer_run_id",
                                    "timestamp",
                                )
                            },
                        },
                    )
                    return {**old_receipt, "publication_reuse": reuse}

            result = {
                **metadata,
                **state,
                "target_path": str(target),
                "status": "PASS",
                "rc": 0,
                "preserve_previous": False,
                "previous_pack_sha256": previous["new_pack_sha256"] if previous else None,
                "new_pack_sha256": candidate.pack_sha256,
                "profile": dict(profile),
                "timestamp": _timestamp(now()),
            }
            stage = _seal_publication_version(
                candidate, target, result, verify=business_day is not None
            )
            result["stage_reference"] = stage
            if active is not None:
                result["previous_publication_reference"] = _archive_publication(receipt, active)
            published_at = now()
            _require_business_day(business_day, published_at)
            if deadline is not None and published_at >= deadline:
                raise ValueError("已过补件发布截止")
            result["timestamp"] = _timestamp(published_at)
            atomic_write_json(receipt, result, durable=True)
        except Exception as exc:
            failed_at = now()
            current = _current_publication(active, business_day, cutoff_id, failed_at)
            # 基础设施错误（I/O/权限/磁盘/MAX_PATH）不是输入缺失：不把 state 里的
            # blocked_batches / excluded_inputs 带进失败记录，改落 infra 证据。
            infra = (
                infrastructure_failure(exc, operation=getattr(exc, "mt_operation", None))
                if is_infrastructure_error(exc)
                else None
            )
            return _blocked(
                receipt,
                heartbeat,
                business_day=business_day,
                cutoff_id=cutoff_id,
                error=str(exc),
                now=failed_at,
                previous=current.receipt if current else None,
                metadata=state
                | {
                    "producer_run_id": metadata.get("producer_run_id"),
                    "project_invocation_id": metadata.get("project_invocation_id"),
                },
                keep_active=active is not None,
                infra=infra,
                error_kind=classify_error(exc),
            )
        heartbeat_error = _write_heartbeat(heartbeat, result)
        if heartbeat_error is not None:
            result["heartbeat_error"] = heartbeat_error
        return result
