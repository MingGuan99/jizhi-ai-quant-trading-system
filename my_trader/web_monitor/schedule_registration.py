"""计划任务登记的只读投影：清单、登记收据与安装版本，全任务通用。

信息采集页与计划任务页共用本模块；调用方只传入各自关心的任务名单，不在此维护
任何页面专属白名单。
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import tomllib
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from my_trader_pkg.common.project_schedule import REGISTRATION_RECEIPT
from my_trader_pkg.common.runtime_paths import assert_code_root_matches_runtime_env
from my_trader_pkg.common.tz_utils import CN_TZ
from scripts.project_scheduler import (
    RegistrationManifestMismatch,
    load_registered_tasks,
    validated_task_allowlist,
)

logger = logging.getLogger(__name__)

READ_ERRORS = (OSError, ValueError, TypeError, KeyError, AttributeError, RuntimeError)
MANIFEST_PATH = "configs/scheduled_tasks.toml"

#: 收据未通过核验时的细分原因；``None`` 表示收据可信。
RECEIPT_ABSENT = "registration_absent"
RECEIPT_STATE_UNREADABLE = "state_unreadable"
RECEIPT_UNREADABLE = "registration_unreadable"
RECEIPT_MISMATCH = "registration_mismatch"
RECEIPT_PREPARING = "registration_preparing"


def display_code(value: Any) -> str | None:
    if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}", value):
        return value
    return None


def identity(value: Any) -> str | None:
    """只展示调用协议的 UUID，避免带出账本中的任意文本。"""
    if isinstance(value, str) and re.fullmatch(r"[0-9a-fA-F]{32}", value):
        return value
    return None


def read_object(path: Path) -> dict[str, Any]:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError("invalid_object")
    return value


def section(state: str, data: Any, reason: str | None = None, ref: str | None = None) -> dict:
    return {"state": state, "reason_code": reason, "evidence_ref": ref, "data": data}


@dataclass
class Registration:
    manifest: dict[str, Any]
    receipt: dict[str, Any]
    registered: dict[str, Any]
    allowed: frozenset[str] | None
    edition: str | None
    version: str | None
    published_at: datetime | None
    reason: str | None
    #: 收据未通过核验的细分原因；与 ``reason`` 并存，后者保持采集页既有口径。
    receipt_problem: str | None = None
    #: 磁盘上读到的收据原文（即使未通过核验），只供差异与诊断投影，不得据此放行派发。
    observed_receipt: dict[str, Any] = field(default_factory=dict)
    manifest_sha256: str | None = None

    @property
    def registration_id(self) -> str | None:
        return identity(self.receipt.get("registration_id"))

    def exclusion(self, task: str, *, observed: bool = False) -> str | None:
        """任务在本机不适用的原因：策略白名单之外，或版本不装。

        ``observed=True`` 时，未通过核验的收据原文也用来判断「开发版任务没有登记」；
        只用于展示，不放宽任何派发判据。
        """
        spec = self.manifest.get(task)
        if spec is None:
            return None
        if self.allowed is not None and task not in self.allowed:
            return "policy_excluded"
        receipt = self.receipt or (self.observed_receipt if observed else {})
        if spec.get("edition") == "dev" and (
            self.edition == "standard" or (bool(receipt) and task not in receipt.get("tasks", ()))
        ):
            return "edition_excluded"
        return None

    def status(self, task: str) -> tuple[str, str | None]:
        spec = self.manifest.get(task)
        if spec is None:
            return "unknown", "task_manifest_unknown"
        if not spec.get("enabled", True):
            return "disabled", "manifest_disabled"
        if spec.get("type") == "once" or spec.get("dispatch", True) is False:
            return "excluded", "not_dispatchable"
        excluded = self.exclusion(task)
        if excluded is not None:
            return "excluded", excluded
        if not self.receipt:
            return "unknown", "registration_unverified"
        if task not in self.registered:
            return "missing", "registration_missing_task"
        if not self.registered[task].get("enabled", True):
            return "disabled", "registered_disabled"
        return "enabled", None

    def scope(self, tasks: Iterable[str]) -> dict:
        exceptions = [
            {"task_id": task, "reason_code": reason}
            for task in tasks
            if (reason := self.status(task)[1]) is not None
        ]
        enabled = self.receipt.get("dispatcher_enabled", True) if self.receipt else None
        return section(
            "ok" if self.reason is None else ("partial" if self.manifest else "unavailable"),
            {
                "registration_id": self.registration_id,
                "manifest_sha256": self.receipt.get("manifest_sha256"),
                "dispatcher_enabled": enabled,
                "edition": self.edition,
                "installed_version": self.version,
                "task_exceptions": exceptions,
            },
            self.reason,
            "registration" if self.receipt else None,
        )


_LIST_FIELDS = ("tasks", "disabled_tasks", "temporarily_disabled", "task_allowlist")
_DICT_FIELDS = (
    "temporarily_disabled_since",
    "windows_task_names",
    "actions",
    "wrapper_arguments",
    "runtime_env",
)


def sanitize_receipt(receipt: dict[str, Any]) -> tuple[dict[str, Any], bool]:
    """收据容器字段的类型净化；返回（可安全做 ``in`` / 迭代的副本, 是否发现畸形）。

    畸形收据只用于展示，绝不据此放行派发：调用方一律记 ``registration_unreadable``。
    """
    clean = dict(receipt)
    malformed = False
    for field_name in _LIST_FIELDS:
        if field_name not in clean:
            continue
        value = clean[field_name]
        if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
            malformed = True
        clean[field_name] = (
            [item for item in value if isinstance(item, str)] if isinstance(value, list) else []
        )
    for field_name in _DICT_FIELDS:
        if field_name in clean and not isinstance(clean[field_name], dict):
            malformed = True
            clean[field_name] = {}
    return clean, malformed


def _receipt_problem(receipt: dict[str, Any], digest: str) -> str | None:
    """收据结构与身份核验；返回细分原因，通过则为 ``None``。"""
    if receipt.get("registration_state") != "committed":
        return RECEIPT_PREPARING
    if receipt.get("manifest_sha256") != digest:
        return RECEIPT_MISMATCH
    if (
        identity(receipt.get("registration_id")) is None
        or type(receipt.get("dispatcher_enabled", True)) is not bool
        or not isinstance(receipt.get("tasks"), list)
        or not isinstance(receipt.get("disabled_tasks", []), list)
    ):
        return RECEIPT_UNREADABLE
    return None


def read_registration(root: Path, state: Path | None) -> Registration:
    """读清单、安装版本与登记收据；``state`` 为 ``None`` 表示状态根本身解析不出来。"""
    registration = Registration({}, {}, {}, None, None, None, None, None)
    try:
        assert_code_root_matches_runtime_env(root)
        manifest_raw = (root / MANIFEST_PATH).read_bytes()
        manifest = tomllib.loads(manifest_raw.decode("utf-8"))["tasks"]
        if not isinstance(manifest, dict):
            raise ValueError("manifest_structure_invalid")
        registration.manifest = manifest
        digest = hashlib.sha256(manifest_raw).hexdigest()
        registration.manifest_sha256 = digest
    except READ_ERRORS:
        registration.reason = "manifest_unavailable"
        # 清单读不到时收据无从核验；原文仍留给页面列出登记过的任务名。
        if state is not None:
            try:
                registration.observed_receipt = read_object(state / REGISTRATION_RECEIPT)
            except READ_ERRORS:
                logger.debug("清单与收据均不可读", exc_info=True)
        return registration
    try:
        from my_trader_pkg.common.product_version import FALLBACK_VERSION, resolve_product_version

        stamp = read_object(root / "my_trader_pkg/release_source_commit.json")
        version = resolve_product_version()
        if (
            version != FALLBACK_VERSION
            and stamp.get("app_version") == version
            and stamp.get("manifests", {}).get(MANIFEST_PATH) == digest
        ):
            registration.version = display_code(version)
            registration.edition = "standard"
    except READ_ERRORS:
        logger.debug("无法核验计划任务安装版本", exc_info=True)
    if state is None:
        registration.reason = "registration_unverified"
        registration.receipt_problem = RECEIPT_STATE_UNREADABLE
        return registration
    try:
        path = state / REGISTRATION_RECEIPT
        try:
            before = path.stat()
            receipt = read_object(path)
        except FileNotFoundError:
            registration.receipt_problem = RECEIPT_ABSENT
            raise
        except PermissionError:
            registration.receipt_problem = RECEIPT_STATE_UNREADABLE
            raise
        receipt, malformed = sanitize_receipt(receipt)
        registration.observed_receipt = receipt
        # 结构非法先于状态与摘要判断：畸形收据不能被「准备中 / 不一致」掩盖成可展示的正常口径。
        registration.receipt_problem = (
            RECEIPT_UNREADABLE if malformed else _receipt_problem(receipt, digest)
        )
        if registration.receipt_problem is not None:
            raise ValueError("registration_unverified")
        try:
            registered = load_registered_tasks(root, state, receipt)
        except RegistrationManifestMismatch:
            registration.receipt_problem = RECEIPT_MISMATCH
            raise
        allowed = validated_task_allowlist(receipt, registration.manifest)
        after = path.stat()
        if (before.st_mtime_ns, before.st_size, before.st_ino) != (
            after.st_mtime_ns,
            after.st_size,
            after.st_ino,
        ):
            raise ValueError("registration_changed")
    except READ_ERRORS:
        registration.reason = "registration_unverified"
        if registration.receipt_problem is None:
            registration.receipt_problem = RECEIPT_UNREADABLE
    else:
        registration.receipt = receipt
        registration.registered = registered
        registration.allowed = allowed
        registration.published_at = datetime.fromtimestamp(after.st_mtime, CN_TZ)
        if registration.version is None:
            registration.reason = "installation_unverified"
    return registration
