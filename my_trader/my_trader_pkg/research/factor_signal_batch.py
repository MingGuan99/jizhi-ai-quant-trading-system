"""因子 pipeline 批量发布入口。

批量编排只依赖 owner 发布器的公开入口，单独成模块避免发布器本体继续膨胀。
发布器符号一律在调用时解析，保持既有测试对 ``factor_signal_publisher`` 的 patch 语义。
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pandas as pd

from .factor_metrics import FactorDiagnostics
from .factor_receipt_bridge import resolve_factor_runtime_context as _resolve_factor_runtime_context

logger = logging.getLogger(__name__)


def _publisher() -> Any:
    from . import factor_signal_publisher as publisher

    return publisher


def publish_from_pipeline_diagnostics(
    diagnostics: list[FactorDiagnostics],
    factor_values_map: dict[str, pd.DataFrame],
    close_panel: pd.DataFrame,
    *,
    signal_root: str | Path | None = None,
    thresholds: Any | None = None,
    ledger: Any | None = None,
    platform_run_id: str | None = None,
    runtime_context: Any | None = None,
    offline_evidence_only: bool = False,
) -> Any:
    """由 pipeline 诊断批量提交 owner 发布；上下文缺失时 fail-closed。

    纯离线诊断必须调用方显式传入 ``offline_evidence_only=True``，该路径不会
    创建 owner receipt，也不生成平台运行身份。
    """

    publisher = _publisher()
    root = publisher.DEFAULT_SIGNAL_ROOT if signal_root is None else signal_root
    ledger, platform_run_id = _resolve_factor_runtime_context(
        ledger, platform_run_id, runtime_context, offline_evidence_only=offline_evidence_only
    )
    t0 = publisher.clock.wall_sec()

    publications: list[Any] = []
    failures: list[dict[str, str]] = []

    for diag in diagnostics:
        expr = diag.expression
        fv = factor_values_map.get(expr)
        if fv is None:
            failures.append({"expression": expr, "error": "factor_values not in map"})
            continue
        try:
            if offline_evidence_only:
                # 离线 evidence-only 不创建 owner receipt，也不生成平台运行身份。
                pub = publisher.publish_factor_signal(
                    expr,
                    fv,
                    close_panel,
                    signal_root=root,
                    thresholds=thresholds,
                )
            else:
                receipt = publisher.submit_factor_signal_publish_request(
                    expr,
                    fv,
                    close_panel,
                    signal_root=root,
                    thresholds=thresholds,
                    ledger=ledger,
                    platform_run_id=platform_run_id,
                    runtime_context=runtime_context,
                )
                if receipt.status == "failed":
                    raise RuntimeError(receipt.error or "factor signal publish failed")
                pub = receipt.publication
            if pub is not None:
                publications.append(pub)
        except Exception as exc:
            logger.warning("发布失败 %s: %s", expr[:50], exc)
            failures.append({"expression": expr, "error": str(exc)[:200]})

    elapsed = publisher.clock.wall_sec() - t0
    total = len(diagnostics)
    passed = len(publications)
    rejected = total - passed - len(failures)

    logger.info(
        "批量发布完成: %d/%d 通过, %d 拒绝, %d 失败 (%.1fs)",
        passed,
        total,
        rejected,
        len(failures),
        elapsed,
    )

    return publisher.BatchPublishResult(
        total_candidates=total,
        passed=passed,
        rejected=rejected,
        publications=publications,
        failures=failures,
        elapsed_s=elapsed,
    )


def publish_from_pipeline_diagnostics_offline(
    diagnostics: list[FactorDiagnostics],
    factor_values_map: dict[str, pd.DataFrame],
    close_panel: pd.DataFrame,
    *,
    signal_root: str | Path | None = None,
    thresholds: Any | None = None,
) -> Any:
    """显式 evidence-only 批量入口；不产生平台运行身份。"""

    return publish_from_pipeline_diagnostics(
        diagnostics,
        factor_values_map,
        close_panel,
        signal_root=signal_root,
        thresholds=thresholds,
        offline_evidence_only=True,
    )
