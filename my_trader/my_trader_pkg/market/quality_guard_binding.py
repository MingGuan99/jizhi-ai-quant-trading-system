"""研究入口统一质量凭据消费适配器（R2-07）。

薄封装 ``market/data_quality.py`` 的 ``QualityRunStore.require`` /
``quality_consumption_gate``（**唯一权威**，本模块**不复制**任何判定逻辑）。
两入口（``adapters/hyperopt`` / ``run_walk_forward``）共用同一消费判定，
禁止各自实现。

入口数订正（RD-207，2026-09-26 冗余二轮实测）：本 docstring 原称「三入口」并列出
``adapters/backtest_runner``，但全仓 ``quality_guard_binding`` 的生产消费方实测只有
``adapters/hyperopt.py`` 与 ``run_walk_forward.py`` 两处 ⇒ 按实测面订正为两入口。
（失实计数会让下一轮审计把「缺第三入口」误读为已接线。）

U5 裁决：``require`` **默认 False** —— 两入口默认输出 ``status="UNKNOWN"`` +
降级标注，**不阻断**既有研究流程；``require=True`` 时才拒绝。
这样既能「统一消费」，又不会把单通道下所有通用回测一刀切拒掉。

诚实声明
--------
单通道 MiniQMT 下数据源为 xtquant 唯一候选链，**没有**现成的质量产物
（``QualityRunStore`` 当前仅 ``research/pool_backtest.py`` 产出）。因此两入口的
最小可行校验是：``require=False``（默认）时输出 ``status="UNKNOWN"`` +
降级标注；``require=True`` 时**拒绝「无有效质量检查记录」并要求调用方提供**。
**绝不伪造凭据**（不得用 0 / ``{}`` / 默认值冒充 PASS）。
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)

__all__ = [
    "QualityConsumption",
    "consume_quality",
    "attach_quality_status",
    "QUALITY_STATUS_KEY",
    "QUALITY_BRIDGE_NAME",
]

#: 结构化降级结果写入目标 dict 的键名（两入口统一口径）。
QUALITY_STATUS_KEY = "quality_status"
QUALITY_BRIDGE_NAME = "record_quality_manifest_pair"

#: 缺省语义常量。
_STATUS_PASS = "PASS"
_STATUS_WARN = "WARN"
_STATUS_BLOCKED = "BLOCKED"
_STATUS_UNKNOWN = "UNKNOWN"
_STATUS_STALE = "STALE"


@dataclass
class QualityConsumption:
    """一次质量凭据消费的结果（结构化，禁止用默认值冒充正常）。"""

    ok: bool
    status: str  # PASS | WARN | BLOCKED | UNKNOWN | STALE
    run_id: str
    dataset_hash: str
    reason: str = ""
    quality_evidence_id: str = ""
    platform_run_id: str = ""
    quality_receipt_id: str = ""
    bridge: str = ""


def _classify_failure(reason: str) -> str:
    """把权威层抛出的错误码映射为结构化降级状态。

    - 过期 / 未来时间戳 → ``STALE``
    - 无检查项 / 报告非法 / 计数矛盾 / 缺失-损坏-篡改 → ``UNKNOWN``（无法确认）
    - 其余（数据集不匹配 / 分数不足 / 变更检查失败 / 不允许告警）→ ``BLOCKED``
    """
    if reason.startswith("QUALITY_RUN_EXPIRED_OR_FUTURE"):
        return _STATUS_STALE
    if reason.startswith(
        (
            "QUALITY_NO_CHECKS",
            "QUALITY_INVALID",
            "QUALITY_INCONSISTENT",
            "QUALITY_RUN_ID_INVALID",
            "QUALITY_RUN_MISSING_OR_INVALID",
            "QUALITY_RUN_STORE_UNAVAILABLE",
            "QUALITY_DATASET_HASH",
        )
    ):
        return _STATUS_UNKNOWN
    return _STATUS_BLOCKED


def _default_store() -> Any:
    """惰性构造默认 ``QualityRunStore``（可注入替身以便测试）。"""
    from my_trader_pkg.market.data_quality import QualityRunStore

    return QualityRunStore()


def _bridge_identity(
    *,
    quality_evidence_ref: Mapping[str, Any] | None,
    platform_run_id: str | None,
    quality_receipt_id: str | None,
    bridge: str | Mapping[str, Any] | None,
    legacy_run_id: str | None,
    runtime_context: Any = None,
) -> tuple[dict[str, str] | None, str | None]:
    """校验 evidence 到 CoreLedger 的唯一研究消费 bridge。"""

    # 兼容旧 evidence 读取调用；显式迁移路径必须提供完整 bridge。
    if (
        quality_evidence_ref is None
        and platform_run_id is None
        and quality_receipt_id is None
        and bridge is None
    ):
        return None, None
    if not isinstance(quality_evidence_ref, Mapping):
        return None, "QUALITY_EVIDENCE_REF_REQUIRED"
    from my_trader_pkg.market.data_quality import quality_evidence_ref as normalize_evidence

    try:
        evidence = normalize_evidence(quality_evidence_ref)
    except (TypeError, ValueError) as exc:
        return None, str(exc) or "QUALITY_EVIDENCE_REF_INVALID"
    evidence_id = evidence["quality_evidence_id"]
    if legacy_run_id not in (None, "") and legacy_run_id != evidence_id:
        return None, "QUALITY_EVIDENCE_RUN_ID_MISMATCH"
    if not isinstance(platform_run_id, str) or not platform_run_id.strip():
        return None, "PLATFORM_RUN_ID_REQUIRED"
    if not isinstance(quality_receipt_id, str) or not quality_receipt_id.strip():
        return None, "QUALITY_RECEIPT_ID_REQUIRED"
    if platform_run_id == evidence_id:
        return None, "QUALITY_EVIDENCE_RUN_ID_MIXED_WITH_PLATFORM_RUN_ID"
    if quality_receipt_id == evidence_id:
        return None, "QUALITY_EVIDENCE_ID_CANNOT_BE_QUALITY_RECEIPT_ID"
    if isinstance(bridge, Mapping):
        if bridge.get("bridge") != QUALITY_BRIDGE_NAME:
            return None, "QUALITY_BRIDGE_REQUIRED"
        if bridge.get("quality_evidence_id") != evidence_id:
            return None, "QUALITY_BRIDGE_EVIDENCE_MISMATCH"
        if bridge.get("platform_run_id") != platform_run_id:
            return None, "QUALITY_BRIDGE_PLATFORM_RUN_MISMATCH"
        if bridge.get("quality_receipt_id") != quality_receipt_id:
            return None, "QUALITY_BRIDGE_RECEIPT_MISMATCH"
    elif bridge != QUALITY_BRIDGE_NAME:
        return None, "QUALITY_BRIDGE_REQUIRED"
    if runtime_context is not None:
        # 提供真实 provider 对象时，再用账本收据交叉确认 bridge 身份；
        # 只传 identity mapping 的旧路径保持 master 的字段级校验语义。
        try:
            context = runtime_context.quality_context()
            if (
                context["platform_run_id"] != platform_run_id
                or context["quality_receipt_id"] != quality_receipt_id
            ):
                return None, "QUALITY_BRIDGE_CONTEXT_MISMATCH"
            context_evidence = normalize_evidence(context["quality_evidence_ref"])
            if context_evidence["quality_evidence_id"] != evidence_id:
                return None, "QUALITY_BRIDGE_EVIDENCE_MISMATCH"
            receipts = getattr(runtime_context.ledger, "quality_receipts", None)
            if not callable(receipts):
                return None, "QUALITY_CORE_LEDGER_RECEIPT_READ_UNAVAILABLE"
            if not any(
                row.get("receipt_id") == quality_receipt_id for row in receipts(platform_run_id)
            ):
                return None, "QUALITY_CORE_LEDGER_RECEIPT_MISSING"
        except Exception as exc:
            return None, f"QUALITY_CORE_LEDGER_BRIDGE_INVALID:{type(exc).__name__}"
    return {
        "quality_evidence_id": evidence_id,
        "platform_run_id": platform_run_id,
        "quality_receipt_id": quality_receipt_id,
        "bridge": QUALITY_BRIDGE_NAME,
    }, None


def _bridge_rejection(
    *, reason: str, evidence_id: str, platform_run_id: str, quality_receipt_id: str, require: bool
) -> QualityConsumption:
    result = QualityConsumption(
        ok=False,
        status=_STATUS_BLOCKED,
        run_id=evidence_id,
        dataset_hash="",
        reason=reason,
        quality_evidence_id=evidence_id,
        platform_run_id=platform_run_id,
        quality_receipt_id=quality_receipt_id,
    )
    if require:
        raise RuntimeError(reason)
    return result


def consume_quality(
    *,
    store: Any,
    dataset: Any,
    run_id: str | None = None,
    quality_evidence_ref: Mapping[str, Any] | None = None,
    platform_run_id: str | None = None,
    quality_receipt_id: str | None = None,
    bridge: str | Mapping[str, Any] | None = None,
    runtime_context: Any = None,
    max_age_seconds: float = 300.0,
    min_score: float = 95.0,
    allow_warnings: bool = False,
    require: bool = False,
) -> QualityConsumption:
    """消费一次质量凭据。

    - ``dataset_hash = QualityRunStore.data_hash(dataset)`` —— **身份自算**，
      不信前端传入；数据集不可哈希 → ``UNKNOWN``。
    - ``run_id`` 缺失 → ``status="UNKNOWN", ok=False``（``require=False`` 时由
      调用方降级标注；``require=True`` 时抛 ``RuntimeError`` 拒绝）。
    - ``read``/``require`` 抛 ``RuntimeError`` → 按错误码映射
      ``QUALITY_RUN_MISSING_OR_INVALID`` / ``QUALITY_RUN_DATASET_MISMATCH`` 等。
    - ``store`` 为 ``None`` 且有 ``run_id`` → ``QUALITY_RUN_STORE_UNAVAILABLE``。

    Raises
    ------
    RuntimeError
        仅当 ``require=True`` 且本次消费未通过时（拒绝语义）。其余情况一律
        返回结构化 ``QualityConsumption``，不抛异常。
    """
    from my_trader_pkg.market.data_quality import QualityRunStore

    bridge_identity, bridge_error = _bridge_identity(
        quality_evidence_ref=quality_evidence_ref,
        platform_run_id=platform_run_id,
        quality_receipt_id=quality_receipt_id,
        bridge=bridge,
        legacy_run_id=run_id,
        runtime_context=runtime_context,
    )
    if bridge_error is not None:
        return _bridge_rejection(
            reason=bridge_error,
            evidence_id=(
                str(quality_evidence_ref.get("quality_evidence_id", ""))
                if isinstance(quality_evidence_ref, Mapping)
                else str(run_id or "")
            ),
            platform_run_id=str(platform_run_id or ""),
            quality_receipt_id=str(quality_receipt_id or ""),
            require=require,
        )
    evidence_id = bridge_identity["quality_evidence_id"] if bridge_identity else str(run_id or "")

    try:
        dataset_hash = str(QualityRunStore.data_hash(dataset))
    except Exception as exc:
        consumption = QualityConsumption(
            ok=False,
            status=_STATUS_UNKNOWN,
            run_id=evidence_id,
            dataset_hash="",
            reason=f"QUALITY_DATASET_HASH_UNAVAILABLE:{type(exc).__name__}",
        )
        if require:
            raise RuntimeError(consumption.reason) from exc
        return consumption

    if not evidence_id:
        consumption = QualityConsumption(
            ok=False,
            status=_STATUS_UNKNOWN,
            run_id=evidence_id,
            dataset_hash=dataset_hash,
            reason="QUALITY_RUN_ID_MISSING",
        )
        if require:
            raise RuntimeError(consumption.reason)
        return consumption

    if store is None:
        consumption = QualityConsumption(
            ok=False,
            status=_STATUS_UNKNOWN,
            run_id=evidence_id,
            dataset_hash=dataset_hash,
            reason="QUALITY_RUN_STORE_UNAVAILABLE",
        )
        if require:
            raise RuntimeError(consumption.reason)
        return consumption

    try:
        payload = store.require(
            evidence_id,
            dataset_hash=dataset_hash,
            max_age_seconds=max_age_seconds,
            min_score=min_score,
            allow_warnings=allow_warnings,
        )
    except RuntimeError as exc:
        reason = str(exc) or "QUALITY_RUN_MISSING_OR_INVALID"
        consumption = QualityConsumption(
            ok=False,
            status=_classify_failure(reason),
            run_id=evidence_id,
            dataset_hash=dataset_hash,
            reason=reason,
        )
        if require:
            raise RuntimeError(reason) from exc
        return consumption
    except Exception as exc:  # 权威层意外异常 → 视为无效产物（不吞根因）
        reason = f"QUALITY_RUN_MISSING_OR_INVALID:{type(exc).__name__}"
        consumption = QualityConsumption(
            ok=False,
            status=_STATUS_UNKNOWN,
            run_id=evidence_id,
            dataset_hash=dataset_hash,
            reason=reason,
        )
        if require:
            raise RuntimeError(reason) from exc
        return consumption

    status = str(payload.get("status", _STATUS_PASS)) if isinstance(payload, dict) else _STATUS_PASS
    return QualityConsumption(
        ok=True,
        status=status,
        run_id=evidence_id,
        dataset_hash=dataset_hash,
        reason="QUALITY_OK",
        quality_evidence_id=evidence_id,
        platform_run_id=bridge_identity["platform_run_id"] if bridge_identity else "",
        quality_receipt_id=bridge_identity["quality_receipt_id"] if bridge_identity else "",
        bridge=bridge_identity["bridge"] if bridge_identity else "legacy_evidence_read",
    )


def attach_quality_status(
    target: dict[str, Any],
    *,
    dataset: Any,
    run_id: str | None = None,
    quality_evidence_ref: Mapping[str, Any] | None = None,
    platform_run_id: str | None = None,
    quality_receipt_id: str | None = None,
    bridge: str | Mapping[str, Any] | None = None,
    runtime_context: Any = None,
    store: Any = None,
    max_age_seconds: float = 300.0,
    min_score: float = 95.0,
    allow_warnings: bool = False,
    require: bool = False,
    key: str = QUALITY_STATUS_KEY,
) -> QualityConsumption:
    """消费一次质量凭据并把结构化降级结果写入 ``target``。

    统一两入口标注口径：写 ``target[key]``（PASS|WARN|BLOCKED|UNKNOWN|STALE）、
    ``target[f"{key}_reason"]``、``target["quality_degraded"]``。
    单通道无产物 → ``UNKNOWN`` 且 ``degraded=True``，**不伪造** ``PASS``。

    ``store`` 缺省时惰性构造 ``QualityRunStore``（仅在确有 ``run_id`` 时才构造，
    避免无谓的日志目录解析）。``require=True`` 且不通过时向调用方抛
    ``RuntimeError``（拒绝语义），本函数**不吞**该拒绝。
    """
    if store is None and (run_id or quality_evidence_ref):
        try:
            store = _default_store()
        except Exception as exc:
            consumption = QualityConsumption(
                ok=False,
                status=_STATUS_UNKNOWN,
                run_id=str((quality_evidence_ref or {}).get("quality_evidence_id") or run_id or ""),
                dataset_hash="",
                reason=f"QUALITY_RUN_STORE_UNAVAILABLE:{type(exc).__name__}",
            )
            target[key] = consumption.status
            target[f"{key}_reason"] = consumption.reason
            target["quality_degraded"] = True
            if require:
                raise RuntimeError(consumption.reason) from exc
            return consumption

    consumption = consume_quality(
        store=store,
        dataset=dataset,
        run_id=run_id,
        quality_evidence_ref=quality_evidence_ref,
        platform_run_id=platform_run_id,
        quality_receipt_id=quality_receipt_id,
        bridge=bridge,
        runtime_context=runtime_context,
        max_age_seconds=max_age_seconds,
        min_score=min_score,
        allow_warnings=allow_warnings,
        require=require,
    )
    target[key] = consumption.status
    target[f"{key}_reason"] = consumption.reason
    target["quality_degraded"] = not consumption.ok
    return consumption
