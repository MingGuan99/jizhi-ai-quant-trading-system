"""研究运行入口共享的 CoreLedger runtime context 合同。

该模块只负责把上游提供的 CoreLedger 与运行身份绑定，并验证运行仍处于
``running``。它不会生成 ``platform_run_id``，也不会把 job/control-plane ID
升级为平台运行身份。
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, cast


class RuntimeContextError(ValueError):
    """运行上下文缺失、身份不一致或 CoreLedger 状态不满足。"""


QUALITY_BRIDGE_NAME = "record_quality_manifest_pair"


@dataclass(frozen=True)
class CoreLedgerRuntimeContext:
    """可由 factor、hyperopt、walk-forward 共享的真实运行上下文。"""

    ledger: Any
    platform_run_id: str
    quality_evidence_ref: Mapping[str, Any] | None = None
    quality_receipt_id: str | None = None
    bridge: str | Mapping[str, Any] | None = None
    _owned_ledger: bool = False
    dataset_manifest_ref: Mapping[str, Any] | None = None
    provider_profile: str | None = None

    def validate_running(self) -> Mapping[str, Any]:
        if not isinstance(self.platform_run_id, str) or not self.platform_run_id.strip():
            raise RuntimeContextError("platform_run_id 必须由上游显式提供")
        lookup = getattr(self.ledger, "run", None)
        if not callable(lookup):
            raise RuntimeContextError("CoreLedger provider 必须提供 run(run_id) 查询")
        record = lookup(self.platform_run_id)
        if not isinstance(record, Mapping):
            raise RuntimeContextError(f"platform_run_id 不存在: {self.platform_run_id}")
        record_id = record.get("run_id")
        if record_id not in (None, self.platform_run_id):
            raise RuntimeContextError("CoreLedger run_id 与 platform_run_id 不一致")
        if record.get("status") != "running":
            raise RuntimeContextError(
                f"platform_run_id 必须处于 running: {self.platform_run_id} "
                f"(status={record.get('status')!r})"
            )
        return dict(record)

    def quality_context(self) -> dict[str, Any]:
        """返回研究质量 bridge 所需的完整上下文；缺字段时 fail-closed。"""

        self.validate_running()
        if not isinstance(self.quality_evidence_ref, Mapping):
            raise RuntimeContextError("quality_evidence_ref 必须由上游显式提供")
        evidence_id = self.quality_evidence_ref.get(
            "quality_evidence_id"
        ) or self.quality_evidence_ref.get("evidence_run_id")
        if not isinstance(evidence_id, str) or not evidence_id.strip():
            raise RuntimeContextError("quality_evidence_ref 缺少 evidence id")
        if not isinstance(self.quality_receipt_id, str) or not self.quality_receipt_id.strip():
            raise RuntimeContextError("quality_receipt_id 必须由上游显式提供")
        if (
            self.quality_receipt_id == self.platform_run_id
            or self.quality_receipt_id == evidence_id
        ):
            raise RuntimeContextError("quality_receipt_id 不得复用运行或 evidence 身份")
        if not isinstance(self.bridge, (str, Mapping)):
            raise RuntimeContextError("bridge 必须由上游显式提供")
        bridge_name = self.bridge.get("bridge") if isinstance(self.bridge, Mapping) else self.bridge
        if bridge_name != QUALITY_BRIDGE_NAME:
            raise RuntimeContextError("bridge 身份必须是 record_quality_manifest_pair")
        if self.dataset_manifest_ref is not None:
            if not isinstance(self.dataset_manifest_ref, Mapping):
                raise RuntimeContextError("dataset_manifest_ref 必须是对象")
            manifest_hash = self.dataset_manifest_ref.get("manifest_hash")
            if not isinstance(manifest_hash, str) or not manifest_hash.strip():
                raise RuntimeContextError("dataset_manifest_ref 缺少 manifest_hash")
        if self.provider_profile is not None and (
            not isinstance(self.provider_profile, str) or not self.provider_profile.strip()
        ):
            raise RuntimeContextError("provider_profile 不能是空字符串")
        return {
            "quality_evidence_ref": dict(self.quality_evidence_ref),
            "platform_run_id": self.platform_run_id,
            "quality_receipt_id": self.quality_receipt_id,
            "bridge": self.bridge,
            "dataset_manifest_ref": (
                dict(self.dataset_manifest_ref) if self.dataset_manifest_ref is not None else None
            ),
            "provider_profile": self.provider_profile,
        }

    def record_quality_manifest_pair(
        self,
        *,
        manifest: Mapping[str, Any],
        checks: Mapping[str, Any],
        report_ref: str,
        manifest_id: str,
        metadata: Mapping[str, Any] | None = None,
        quality_evidence_ref: Mapping[str, Any] | None = None,
    ) -> tuple[str, str]:
        """通过既有 CoreLedger bridge 登记质量收据与 manifest。"""

        context = (
            replace(self, quality_evidence_ref=quality_evidence_ref)
            if quality_evidence_ref is not None
            else self
        )
        payload = context.quality_context()
        recorder = getattr(self.ledger, "record_quality_manifest_pair", None)
        if not callable(recorder):
            raise RuntimeContextError(
                "CoreLedger provider 缺少 record_quality_manifest_pair bridge"
            )
        try:
            result = recorder(
                run_id=payload["platform_run_id"],
                manifest=manifest,
                checks=checks,
                report_ref=report_ref,
                receipt_id=payload["quality_receipt_id"],
                manifest_id=manifest_id,
                metadata=metadata,
            )
        except Exception as exc:
            raise RuntimeContextError(f"CoreLedger quality receipt bridge 失败: {exc}") from exc
        if (
            not isinstance(result, tuple)
            or len(result) != 2
            or result[0] != payload["quality_receipt_id"]
        ):
            raise RuntimeContextError("CoreLedger quality receipt bridge 返回身份不一致")
        return result

    def close(self) -> None:
        if self._owned_ledger:
            close = getattr(self.ledger, "close", None)
            if callable(close):
                close()

    def __enter__(self) -> CoreLedgerRuntimeContext:
        self.validate_running()
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    @classmethod
    def from_ledger(
        cls,
        ledger: Any,
        *,
        platform_run_id: str,
        quality_evidence_ref: Mapping[str, Any] | None = None,
        quality_receipt_id: str | None = None,
        bridge: str | Mapping[str, Any] | None = None,
        dataset_manifest_ref: Mapping[str, Any] | None = None,
        provider_profile: str | None = None,
    ) -> CoreLedgerRuntimeContext:
        context = cls(
            ledger=ledger,
            platform_run_id=platform_run_id,
            quality_evidence_ref=quality_evidence_ref,
            quality_receipt_id=quality_receipt_id,
            bridge=bridge,
            dataset_manifest_ref=dataset_manifest_ref,
            provider_profile=provider_profile,
        )
        context.validate_running()
        return context

    @classmethod
    def from_path(
        cls,
        path: str | Path,
        *,
        source_revision: str,
        target_revision: str,
        candidate_id: str,
        platform_run_id: str,
        quality_evidence_ref: Mapping[str, Any] | None = None,
        quality_receipt_id: str | None = None,
        bridge: str | Mapping[str, Any] | None = None,
        dataset_manifest_ref: Mapping[str, Any] | None = None,
        provider_profile: str | None = None,
    ) -> CoreLedgerRuntimeContext:
        from my_trader_pkg.intel.core_contract import CoreLedger, CoreMigrationSpec

        ledger = CoreLedger.open(
            Path(path),
            CoreMigrationSpec(source_revision, target_revision, candidate_id),
        )
        try:
            context = cls(
                ledger=ledger,
                platform_run_id=platform_run_id,
                quality_evidence_ref=quality_evidence_ref,
                quality_receipt_id=quality_receipt_id,
                bridge=bridge,
                _owned_ledger=True,
                dataset_manifest_ref=dataset_manifest_ref,
                provider_profile=provider_profile,
            )
            context.validate_running()
            return context
        except Exception:
            ledger.close()
            raise

    @classmethod
    def resolve_descriptor_path(
        cls,
        value: str | Path,
        *,
        allowed_roots: Iterable[str | Path] | None = None,
    ) -> Path:
        """解析 descriptor 路径，并在调用方提供边界时执行根目录校验。

        编排器可以把账本放在项目树之外，因此默认只要求绝对路径；Web 等不可信
        输入面必须传入 ``allowed_roots``。解析后再校验根目录，避免通过符号链接
        把允许目录逃逸到主机其它位置。
        """

        if not isinstance(value, (str, Path)):
            raise RuntimeContextError("core_ledger.path 必须是绝对路径")
        text = str(value).strip()
        if not text:
            raise RuntimeContextError("core_ledger.path 必须是绝对路径")
        candidate = Path(text).expanduser()
        # Path.is_absolute() follows the host platform.  The extra spellings keep
        # a Windows descriptor from being treated as a relative name on POSIX.
        windows_absolute = bool(re.match(r"^[A-Za-z]:[\\/]", text)) or text.startswith(
            ("\\\\", "//")
        )
        if not candidate.is_absolute() and not windows_absolute:
            raise RuntimeContextError("core_ledger.path 必须是绝对路径")
        if windows_absolute and not candidate.is_absolute():
            raise RuntimeContextError("core_ledger.path 必须使用当前主机的绝对路径")
        resolved = candidate.resolve(strict=False)
        if allowed_roots is None:
            return resolved
        roots = tuple(allowed_roots)
        if not roots:
            raise RuntimeContextError("core_ledger.path 不在允许的账本根目录内")
        for root in roots:
            if not isinstance(root, (str, Path)):
                raise RuntimeContextError("CoreLedger 允许根目录必须是路径")
            root_text = str(root).strip()
            root_path = Path(root_text).expanduser()
            root_windows_absolute = bool(
                re.match(r"^[A-Za-z]:[\\/]", root_text)
            ) or root_text.startswith(("\\\\", "//"))
            if not root_path.is_absolute() and not root_windows_absolute:
                raise RuntimeContextError("CoreLedger 允许根目录必须是绝对路径")
            if root_windows_absolute and not root_path.is_absolute():
                raise RuntimeContextError("CoreLedger 允许根目录必须使用当前主机的绝对路径")
            root_resolved = root_path.resolve(strict=False)
            if resolved == root_resolved or resolved.is_relative_to(root_resolved):
                return resolved
        raise RuntimeContextError("core_ledger.path 不在允许的账本根目录内")

    @classmethod
    def from_descriptor(
        cls,
        payload: Mapping[str, Any],
        *,
        allowed_roots: Iterable[str | Path] | None = None,
    ) -> CoreLedgerRuntimeContext | None:
        """从 CLI/编排器 JSON 描述构造 owned provider；普通 quality context 返回 None。"""

        if not isinstance(payload, Mapping):
            raise RuntimeContextError("runtime context descriptor 必须是对象")
        raw = payload.get("core_ledger")
        if raw is None:
            # 编排器可把 provider 字段平铺在同一对象中；没有任何 provider
            # 字段时仍按旧的 quality context mapping 处理，不升级 bridge。
            if "ledger_path" not in payload:
                return None
            raw = payload
        if not isinstance(raw, Mapping):
            raise RuntimeContextError("core_ledger descriptor 必须是对象")
        path = raw.get("path") or raw.get("ledger_path")
        source_revision = raw.get("source_revision")
        target_revision = raw.get("target_revision")
        candidate_id = raw.get("candidate_id")
        platform_run_id = payload.get("platform_run_id") or raw.get("platform_run_id")
        quality_evidence_ref = payload.get("quality_evidence_ref")
        if quality_evidence_ref is None:
            quality_evidence_ref = raw.get("quality_evidence_ref")
        quality_receipt_id = payload.get("quality_receipt_id")
        if quality_receipt_id is None:
            quality_receipt_id = raw.get("quality_receipt_id")
        bridge = payload.get("bridge")
        if bridge is None:
            bridge = raw.get("bridge")
        dataset_manifest_ref = payload.get("dataset_manifest_ref")
        if dataset_manifest_ref is None:
            dataset_manifest_ref = raw.get("dataset_manifest_ref")
        provider_profile = payload.get("provider_profile")
        if provider_profile is None:
            provider_profile = raw.get("provider_profile")
        required = {
            "core_ledger.path": path,
            "core_ledger.source_revision": source_revision,
            "core_ledger.target_revision": target_revision,
            "core_ledger.candidate_id": candidate_id,
            "platform_run_id": platform_run_id,
        }
        missing = [
            name
            for name, value in required.items()
            if not isinstance(value, str) or not value.strip()
        ]
        if missing:
            raise RuntimeContextError(f"runtime context descriptor 缺少: {', '.join(missing)}")
        resolved_path = cls.resolve_descriptor_path(cast(str, path), allowed_roots=allowed_roots)
        return cls.from_path(
            resolved_path,
            source_revision=cast(str, source_revision),
            target_revision=cast(str, target_revision),
            candidate_id=cast(str, candidate_id),
            platform_run_id=cast(str, platform_run_id),
            quality_evidence_ref=quality_evidence_ref,
            quality_receipt_id=quality_receipt_id,
            bridge=bridge,
            dataset_manifest_ref=dataset_manifest_ref,
            provider_profile=provider_profile,
        )


__all__ = ["CoreLedgerRuntimeContext", "RuntimeContextError"]
