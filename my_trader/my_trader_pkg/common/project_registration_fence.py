"""注册围栏进度的身份与物理回读校验。"""

from __future__ import annotations

import hashlib
import json
import uuid
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json


WRITE_REGISTRATION_JOURNAL = r"""
function Write-RegistrationJournal([string]$path, [object]$document) {
  $tempPath = $path + '.' + [Guid]::NewGuid().ToString('N') + '.tmp'
  try {
    $bytes = [Text.UTF8Encoding]::new($false).GetBytes(($document | ConvertTo-Json -Depth 12))
    $stream = [IO.File]::Open($tempPath, [IO.FileMode]::CreateNew, [IO.FileAccess]::Write)
    try { $stream.Write($bytes, 0, $bytes.Length); $stream.Flush($true) } finally { $stream.Dispose() }
    if ([IO.File]::Exists($path)) {
      [IO.File]::Replace($tempPath, $path, [NullString]::Value)
    } else { [IO.File]::Move($tempPath, $path) }
  } finally {
    if ([IO.File]::Exists($tempPath)) { [IO.File]::Delete($tempPath) }
  }
}

function Get-LeafDefinition([xml]$xml) {
  $enabled = $xml.SelectSingleNode("/*[local-name()='Task']/*[local-name()='Settings']/*[local-name()='Enabled']")
  if ($null -ne $enabled) { $null = $enabled.ParentNode.RemoveChild($enabled) }
  return $xml.OuterXml
}
"""


_REVISION = 1
_METADATA = ("user", "logon", "sddl")


def _read_registration_journal(journal: Path) -> dict[str, Any] | None:
    """区分未生成收据、读取故障与格式错误。"""
    raw: bytes | None
    try:
        raw = journal.read_bytes()
    except FileNotFoundError:
        raw = None
    if raw is None:
        return None
    saved = json.loads(raw)
    if not isinstance(saved, dict):
        raise ValueError("注册事务收据不是对象")
    return saved


def read_leaf_fence(journal: Path) -> dict[str, Any] | None:
    """只接续未结束事务。历史收据没有物理围栏证明时沿用实际初态。"""
    saved = _read_registration_journal(journal)
    if saved is None:
        return None
    if saved.get("phase") in {"committed", "restored", "unregistered"}:
        return None
    fence = saved.get("leaf_fence")
    if fence is None:
        return None
    if (
        not isinstance(fence, dict)
        or fence.get("revision") != _REVISION
        or not isinstance(fence.get("transaction_id"), str)
        or not fence["transaction_id"]
        or not isinstance(fence.get("initial"), dict)
        or not isinstance(fence.get("affected"), dict)
        or not isinstance(fence.get("carried"), dict)
        or not isinstance(fence.get("written_receipts"), dict)
        or (fence.get("attempting") is not None and not isinstance(fence["attempting"], str))
    ):
        raise ValueError("注册围栏续办证据形态无效")
    return fence


def original_fence_failure(journal: Path) -> dict[str, Any] | None:
    """续办被拒时仍可检查首次未结案的原动作、停机证据和恢复错误。"""
    saved = _read_registration_journal(journal)
    if saved is None:
        return None
    origin = saved.get("origin_failure")
    if isinstance(origin, dict):
        return origin
    if saved.get("phase") != "partial_failed_stopped":
        return None
    return {
        key: saved[key]
        for key in ("phase", "pause_snapshot", "restore_error", "original_registration_id")
        if key in saved
    }


def validate_leaf_fence_receipt(
    fence: Mapping[str, Any] | None, receipt_sha256: str | None
) -> None:
    if fence is None or fence.get("receipt_sha256") == receipt_sha256:
        return
    if receipt_sha256 is None or receipt_sha256 not in fence["written_receipts"].values():
        raise ValueError("旧注册围栏与当前原登记收据摘要失配")


def record_leaf_fence_receipt(
    journal: Path, transaction_id: str, phase: str, serialized: str
) -> None:
    """先记本事务即将写入的字节摘要，再发布登记收据。"""
    document = json.loads(journal.read_bytes())
    fence = document["leaf_fence"]
    if fence["transaction_id"] != transaction_id:
        raise ValueError("业务围栏事务身份失配，拒绝发布登记收据")
    fence["written_receipts"][phase] = hashlib.sha256(serialized.encode("utf-8")).hexdigest()
    atomic_write_json(journal, document, durable=True)


def _physical_identity(name: str, row: Mapping[str, Any], names: Mapping[str, str]) -> dict:
    return {"physical_name": names.get(name, name), **{key: row.get(key) for key in _METADATA}}


def plan_leaf_fence(
    previous: dict[str, Any] | None,
    business: Mapping[str, Mapping[str, Any]],
    windows_names: Mapping[str, str],
    *,
    receipt_sha256: str | None,
) -> dict[str, Any]:
    """沿用有原始登记绑定、写入回读及当前物理定义三重证明的叶子。"""
    carried: dict[str, Any] = {}
    if previous is not None:
        validate_leaf_fence_receipt(previous, receipt_sha256)
        if (attempting := previous.get("attempting")) is not None:
            initial = previous["initial"].get(attempting)
            current: Mapping[str, Any] | None = business.get(attempting)
            if (
                not isinstance(initial, dict)
                or initial.get("enabled") is not True
                or current is None
                or current.get("enabled") is not True
                or _physical_identity(attempting, current, windows_names) != initial.get("identity")
            ):
                raise ValueError(f"旧注册围栏写入结果未知，须核实物理任务: {attempting}")
        for name, observed in previous["affected"].items():
            initial = previous["initial"].get(name)
            if (
                not isinstance(initial, dict)
                or initial.get("enabled") is not True
                or not isinstance(observed, dict)
                or initial.get("identity") != observed.get("identity")
            ):
                raise ValueError(f"旧注册围栏物理初态与回读不一致: {name}")
        for name, observed in {**previous["carried"], **previous["affected"]}.items():
            current = business.get(name)
            if current is None or type(current.get("enabled")) is not bool:
                raise ValueError(f"旧注册围栏目标不可读: {name}")
            if current["enabled"]:
                continue
            if (
                not isinstance(observed, dict)
                or observed.get("originally_enabled") is not True
                or not isinstance(observed.get("disabled_xml"), str)
                or current.get("xml") != observed["disabled_xml"]
                or _physical_identity(name, current, windows_names) != observed.get("identity")
            ):
                raise ValueError(f"旧注册围栏目标定义或物理身份已变化: {name}")
            carried[name] = observed
    return {
        "revision": _REVISION,
        "transaction_id": uuid.uuid4().hex,
        "receipt_sha256": receipt_sha256,
        "initial": {
            name: {
                "enabled": row.get("enabled"),
                "identity": _physical_identity(name, row, windows_names),
            }
            for name, row in business.items()
        },
        "carried": carried,
        "written_receipts": {},
        "affected": {},
        "attempting": None,
    }
