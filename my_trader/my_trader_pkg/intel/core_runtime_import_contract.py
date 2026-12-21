"""正式已闭运行收据的纯值合同与校验；无文件、网络或数据库 IO。"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from datetime import date, datetime
from typing import Any

from my_trader_pkg.common.constants import CORE_RUNTIME_RESULT_STATUSES
from my_trader_pkg.common.runtime_terminal_contract import (
    UNOBSERVED,
    TerminalEvidenceError,
    validate_terminal_exit,
)


class RuntimeRunImportError(ValueError):
    """正式运行收据或封存身份不满足保真导入合同。"""


@dataclass(frozen=True)
class RuntimeRunImportIdentity:
    """profile/registry 摘要来自与运行配对的正式资料，并非收据原字段。"""

    run_id: str
    task_id: str
    code_sha: str
    release_id: str
    epoch: int
    config_revision: str
    profile_sha256: str
    registry_sha256: str
    task_config_hash: str
    group: str
    manifest_sha256: str
    biz_date: str
    biz_date_source: str
    scope: str = "business"

    def registration_identity(self) -> dict[str, Any]:
        """任务登记与导入共用封存合同，不把单次运行 ID 固化为任务身份。"""
        return {
            key: value
            for key, value in asdict(self).items()
            if key not in {"run_id", "biz_date", "biz_date_source"}
        }


@dataclass(frozen=True)
class ValidatedRuntimeRun:
    """仅供唯一账本 writer 消费的已校验值，不承担持久化或发布。"""

    receipt: dict[str, Any]
    import_contract: dict[str, Any]
    metadata: dict[str, Any]
    status: str
    batch_id: str


def _required(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise RuntimeRunImportError(f"{field} 必须是非空字符串")
    return value.strip()


def _timestamp(value: Any, field: str) -> datetime:
    text = _required(value, field)
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise RuntimeRunImportError(f"{field} 必须为带偏移的 ISO 时间") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise RuntimeRunImportError(f"{field} 必须包含时区偏移")
    return parsed


def _sha256(value: str, field: str) -> str:
    text = _required(value, field)
    if value != text or len(text) != 64 or any(char not in "0123456789abcdef" for char in text):
        raise RuntimeRunImportError(f"{field} 必须为小写完整 SHA-256")
    return text


def validate_finished_runtime_receipt(
    *,
    receipt_bytes: bytes,
    receipt_sha256: str,
    receipt_locator: str,
    identity: RuntimeRunImportIdentity,
    hash_scope: Mapping[str, Any],
    imported_at: datetime,
) -> ValidatedRuntimeRun:
    """校验当前 runs.reserve/finish schema v1；时钟由唯一 writer 显式提供。"""
    digest = _sha256(receipt_sha256, "receipt_sha256")
    locator = _required(receipt_locator, "receipt_locator")
    if not isinstance(receipt_bytes, bytes) or hashlib.sha256(receipt_bytes).hexdigest() != digest:
        raise RuntimeRunImportError("运行收据原始字节摘要不符")
    for name in ("run_id", "task_id", "code_sha", "release_id", "config_revision", "group"):
        _required(getattr(identity, name), name)
    for name in ("profile_sha256", "registry_sha256", "task_config_hash", "manifest_sha256"):
        _sha256(getattr(identity, name), name)
    if type(identity.epoch) is not int or identity.epoch < 1 or identity.scope != "business":
        raise RuntimeRunImportError("只接受明确正整数 epoch 的有限 business 运行")
    if len(identity.code_sha) != 40 or any(
        char not in "0123456789abcdef" for char in identity.code_sha
    ):
        raise RuntimeRunImportError("执行 code_sha 必须为完整小写 Git revision")
    try:
        business_date = date.fromisoformat(identity.biz_date).strftime("%Y%m%d")
    except (TypeError, ValueError) as exc:
        raise RuntimeRunImportError("biz_date 必须为明确 YYYYMMDD 业务日") from exc
    if business_date != identity.biz_date:
        raise RuntimeRunImportError("biz_date 必须为明确 YYYYMMDD 业务日")
    _required(identity.biz_date_source, "biz_date_source")
    if not isinstance(hash_scope, Mapping):
        raise RuntimeRunImportError("hash_scope 必须是外部配对摘要范围对象")
    scopes = dict(hash_scope)
    if set(scopes) != {"profile_sha256", "registry_sha256", "task_config_hash"}:
        raise RuntimeRunImportError("hash_scope 必须明确三项外部配对摘要的计算范围")
    for name, value in scopes.items():
        _required(value, f"hash_scope.{name}")
    try:
        receipt = json.loads(receipt_bytes.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise RuntimeRunImportError("运行收据必须是 UTF-8 JSON 对象") from exc
    if not isinstance(receipt, dict):
        raise RuntimeRunImportError("运行收据必须是 JSON 对象")
    required = {
        "schema_version",
        "run_id",
        "task_id",
        "invocation_key",
        "group",
        "epoch",
        "release_id",
        "code_sha",
        "config_revision",
        "scope",
        "pin_policy",
        "started_at",
        "finished_at",
        "phase",
        "result",
        "child_exit_code",
        "wrapper_exit_code",
        "outputs",
        "timeout_s",
        "grace_s",
        "process",
        "elapsed_s",
    }
    if required - receipt.keys():
        raise RuntimeRunImportError(f"运行收据缺字段: {sorted(required - receipt.keys())}")
    if type(receipt["schema_version"]) is not int or receipt["schema_version"] != 1:
        raise RuntimeRunImportError("只接受当前正式运行 schema v1")
    for name in (
        "run_id",
        "task_id",
        "code_sha",
        "release_id",
        "epoch",
        "config_revision",
        "scope",
        "group",
    ):
        expected = getattr(identity, name)
        if type(receipt[name]) is not type(expected) or receipt[name] != expected:
            raise RuntimeRunImportError(f"运行收据身份不一致: {name}")
    if receipt["phase"] != "FINISHED" or receipt.get("measurement_only", False) is not False:
        raise RuntimeRunImportError("只接受已封存 FINISHED 的正式业务运行")
    if _required(receipt["pin_policy"], "pin_policy") not in {"batch", "run"}:
        raise RuntimeRunImportError("有限运行 pin_policy 不合法")
    batch = _required(receipt["invocation_key"], "invocation_key")
    _required(receipt["group"], "group")
    result = receipt["result"]
    if not isinstance(result, str) or result not in CORE_RUNTIME_RESULT_STATUSES:
        raise RuntimeRunImportError("运行收据结果不属于正式结果或真实 TIMEOUT 事实")
    try:
        exit_kind = validate_terminal_exit(receipt)
    except TerminalEvidenceError as exc:
        raise RuntimeRunImportError(str(exc)) from exc
    if exit_kind == UNOBSERVED:
        raise RuntimeRunImportError("EXIT_STATUS_UNOBSERVED 仅维护排空证据，禁止导入 Core")
    if result == "PASS" and (receipt["child_exit_code"] != 0 or receipt["wrapper_exit_code"] != 0):
        raise RuntimeRunImportError("PASS 收据必须同时有零 child/wrapper 退出码")
    for name in ("timeout_s", "grace_s", "elapsed_s"):
        value = receipt[name]
        if name == "elapsed_s" and value is None:
            continue
        if type(value) not in {int, float} or not math.isfinite(value) or value < 0:
            raise RuntimeRunImportError(f"运行收据 {name} 必须是有限非负数")
    if not isinstance(receipt["process"], dict):
        raise RuntimeRunImportError("运行收据 process 必须是对象")
    if not isinstance(receipt["outputs"], list):
        raise RuntimeRunImportError("运行收据 outputs 必须是列表")
    started = _timestamp(receipt["started_at"], "started_at")
    finished = _timestamp(receipt["finished_at"], "finished_at")
    if finished < started or started > imported_at or finished > imported_at:
        raise RuntimeRunImportError("运行收据时间序列不合法或位于未来")
    import_contract = {
        "receipt_sha256": digest,
        "execution_origin": identity.registration_identity(),
        "task_config_hash": identity.task_config_hash,
        "hash_scope": scopes,
        "biz_date": identity.biz_date,
        "biz_date_source": identity.biz_date_source,
    }
    metadata = {
        **import_contract,
        "receipt_locator": locator,
        "imported_at": imported_at.isoformat(),
        "original_receipt": receipt,
    }
    if "daily_market_input" in receipt:
        # 原字节已由外部 receipt_sha256 验证；只投影原输入身份，不能改贴发布 manifest。
        metadata["daily_market_input"] = receipt["daily_market_input"]
    return ValidatedRuntimeRun(
        receipt, import_contract, metadata, CORE_RUNTIME_RESULT_STATUSES[result], batch
    )


def identity_from_core_fact(payload: Mapping[str, Any]) -> RuntimeRunImportIdentity:
    """从已核封存资料提取每次执行来源；业务日取原运行 CN 日，不取导入日。"""
    from my_trader_pkg.intel.source_registry import business_day
    from my_trader_pkg.common.tz_utils import _CN_TZ

    receipt, origin = payload["receipt"], payload["origin"]
    started = _timestamp(receipt["started_at"], "started_at").astimezone(_CN_TZ)
    return RuntimeRunImportIdentity(
        **{
            key: receipt[key]
            for key in (
                "run_id",
                "task_id",
                "code_sha",
                "release_id",
                "epoch",
                "config_revision",
                "group",
                "scope",
            )
        },
        **{
            key: origin[key]
            for key in ("profile_sha256", "registry_sha256", "task_config_hash", "manifest_sha256")
        },
        biz_date=business_day(now=started).strftime("%Y%m%d"),
        biz_date_source="original_receipt.started_at 经 business_day(CN) 的日历日",
    )


def validate_runtime_task_definition(
    task: Mapping[str, Any], identity: RuntimeRunImportIdentity
) -> tuple[int, dict[str, Any]]:
    """校验既有任务定义来源；epoch 不参与迁移 META 的比较。"""
    metadata = json.loads(task["metadata_json"])
    current = metadata.get("runtime_import_identity")
    if task["execution_class"] != "finite" or not isinstance(current, dict):
        raise RuntimeRunImportError("任务缺少正式运行定义身份，不能由导入猜测覆盖")
    epoch = current.get("epoch")
    if type(epoch) is not int or epoch < 1:
        raise RuntimeRunImportError("任务定义缺少明确 epoch")
    if (task["config_hash"], task["source_revision"]) != (
        current.get("task_config_hash"),
        current.get("code_sha"),
    ):
        raise RuntimeRunImportError("任务定义列与来源身份不一致")
    if identity.epoch == epoch and current != identity.registration_identity():
        raise RuntimeRunImportError("同 epoch 任务定义的外部配对身份冲突")
    return epoch, metadata


def format_core_fact_receipt(
    run_id: str, run_status: str, receipt_sha256: str, database: str, duplicate: bool
) -> str:
    """仅在唯一 writer 已成功返回后表达该事实的完整派生回执。"""
    return json.dumps(
        {
            "protocol": "core-fact-import-v1",
            "status": "DUPLICATE" if duplicate else "IMPORTED",
            "run_id": run_id,
            "run_status": run_status,
            "quality_state": "unknown",
            "receipt_sha256": receipt_sha256,
            "database": database,
        },
        ensure_ascii=False,
        allow_nan=False,
    )


__all__ = ["RuntimeRunImportIdentity"]
