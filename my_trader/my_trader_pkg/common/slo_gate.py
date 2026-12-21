"""R6-01：SLO 评估闸（R1 §I）——读指标快照，判阈值，不达标 → release_blocked。

背景（第六轮缺口复核 R6-01）
-------------------------------------------------
R1 SPEC §I 定义了第一版生产候选的 SLO 目标（IPC P99≤100ms、feature lookup
P99≤200ms、catalog P99≤1s、数据质量陈旧≤1交易日、信号未匹配率=0、进程崩溃恢复
≤60s、关键告警送达≤60s），并明确「指标不达标时必须进入 release_blocked」。但全仓
grep 证实**无任何 SLO 评估→release_blocked 机制**（``ml/inference_gateway.py`` 自注
「SLO 无从定义」）。本模块补齐这条闸：给定观测值 + 阈值 → 判定 violations 与
release_blocked，供发布就绪探针（readiness）与 /metrics 曝光消费。

所有 R1 §I SLO 均为「越小越好、actual > target 即违规」口径（延迟/陈旧度/恢复时间/
未匹配率），故判定统一为 ``actual > target``。缺失观测 → missing（strict 模式下
missing 也阻断，非 strict 只告警不阻断）。
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger("hx.slo_gate")

#: R1 §I SLO 目标（默认阈值，可被 config/参数覆盖）。键=SLO 名，值=上限（actual>target 违规）。
DEFAULT_SLO_THRESHOLDS: dict[str, float] = {
    "ipc_roundtrip_p99_ms": 100.0,
    "feature_lookup_p99_ms": 200.0,
    "catalog_request_p99_ms": 1000.0,
    "data_quality_staleness_days": 1.0,
    "signal_unmatched_ratio": 0.0,
    "process_recovery_seconds": 60.0,
    "alert_delivery_seconds": 60.0,
}


def evaluate_slo(
    observed: dict[str, float | None],
    thresholds: dict[str, float] | None = None,
    *,
    strict: bool = False,
) -> dict[str, Any]:
    """评估 SLO：返回 ``{ok, release_blocked, violations, missing, evaluated}``。

    Parameters
    ----------
    observed : dict
        ``{slo_name: actual_value}``；值为 None 视为未观测（missing）。
    thresholds : dict | None
        覆盖 DEFAULT_SLO_THRESHOLDS（合并，参数优先）。
    strict : bool
        True 时 missing 也计入 release_blocked（发布就绪判定用）；False 时 missing
        只列出不阻断（运行期观测用，避免未采到的指标误阻断）。

    判定：``actual > target`` → violation（R1 §I 全部 SLO 越小越好）。
    ``release_blocked = bool(violations) or (strict and bool(missing))``。
    """
    th = {**DEFAULT_SLO_THRESHOLDS, **(thresholds or {})}
    violations: list[dict[str, Any]] = []
    missing: list[str] = []
    evaluated = 0
    for name, target in th.items():
        actual = observed.get(name)
        if actual is None:
            missing.append(name)
            continue
        evaluated += 1
        if float(actual) > float(target):
            violations.append({"slo": name, "target": target, "actual": float(actual)})
    release_blocked = bool(violations) or (strict and bool(missing))
    return {
        "ok": not violations,
        "release_blocked": release_blocked,
        "violations": violations,
        "missing": sorted(missing),
        "evaluated": evaluated,
        "strict": strict,
    }


def slo_release_blocked_value(observed: dict[str, float | None], **kwargs: Any) -> float:
    """供 /metrics 曝光的 0/1 gauge：1=release_blocked，0=未阻断。"""
    return 1.0 if evaluate_slo(observed, **kwargs)["release_blocked"] else 0.0


#: R1 §I SLO 键 → platform_metrics（R1 §7）指标名与换算的映射（唯一权威）。
#: 2026-09-21 独立审计修复（PR #5880）：此前 prometheus 接线把 platform 指标快照
#: **原名直喂** evaluate_slo——两套命名零交集 ⇒ 全部 missing ⇒ release_blocked 恒 0
#: （恒绿假闸：指标全烂穿也不阻断）。本映射只声明**有真实数据源**的 SLO 项；
#: 其余见 :data:`PLANNED_SLO_EMITTERS_PENDING`（无发射点，保持 missing，
#: non-strict 不阻断），待交易热路径（metrics_server）接入后补充。
PLATFORM_METRIC_TO_SLO: dict[str, tuple[str, Any]] = {
    # SLO 键: (platform 指标名, 换算函数)
    "catalog_request_p99_ms": (
        "catalog_request_latency_ms",
        lambda v: float(v),
    ),  # 发射方语义即该指标延迟观测（取 p99 口径由发射点保证）
    "data_quality_staleness_days": (
        "source_freshness_seconds",
        lambda v: float(v) / 86400.0,
    ),
    "signal_unmatched_ratio": (
        "signal_match_ratio",
        lambda v: 1.0 - float(v),
    ),
}

#: J57-03 (2026-09-22): 已在 ``DEFAULT_SLO_THRESHOLDS`` 声明、但 platform_metrics
#: **尚无发射点**的 4 个 SLO 键。注释自认的残留语义是**有意保留**（非废弃）：
#: TODO(待交易热路径 metrics_server 接入): 为这 4 键补发射点, 并把它们从本
#: 集合迁入 ``PLATFORM_METRIC_TO_SLO``。在那之前——
#: - non-strict（运行期观测）下恒 missing、恒不参与 release_blocked（恒绿面
#:   由其余 3 键 + strict 模式兜底）;
#: - strict（发布就绪判定）下经 missing 语义阻断, 不会被静默跳过。
#: 本常量把「无发射点」从注释口径升格为机器可读口径（防恒绿闸被遗忘,
#: 测试钉死: planned 与已映射键集互斥、均为 DEFAULT_SLO_THRESHOLDS 子集）。
#: **禁止为了消 missing 而造发射点/硬编码观测值。**
PLANNED_SLO_EMITTERS_PENDING: frozenset[str] = frozenset(
    {
        "ipc_roundtrip_p99_ms",
        "feature_lookup_p99_ms",
        "process_recovery_seconds",
        "alert_delivery_seconds",
    }
)


def observed_from_platform_snapshot(snapshot: list[dict[str, Any]]) -> dict[str, float | None]:
    """把 platform_metrics 快照按 :data:`PLATFORM_METRIC_TO_SLO` 换算成 SLO 观测值。

    只产出映射表覆盖的 SLO 键（快照里未发射的指标不计入）；换算异常的条目跳过
    （保持 missing，不掀翻 /metrics 渲染）。这是 SLO 评估消费 platform 指标的
    **唯一**入口——禁止调用方自行拼 observed（会重新制造名字漂移）。

    J57-03: ``PLANNED_SLO_EMITTERS_PENDING`` 的键以显式 ``None``（missing）入
    返回值——「无发射点」是声明过的状态而非遗漏, 消费方可据此区分
    「已声明待接线」与「快照里暂时没采到」。
    """
    values_by_name: dict[str, float] = {}
    for series in snapshot:
        name = series.get("name")
        if isinstance(name, str) and isinstance(series.get("value"), (int, float)):
            values_by_name[name] = float(series["value"])
    observed: dict[str, float | None] = {name: None for name in PLANNED_SLO_EMITTERS_PENDING}
    for slo_name, (metric_name, convert) in PLATFORM_METRIC_TO_SLO.items():
        raw = values_by_name.get(metric_name)
        if raw is None:
            continue
        try:
            observed[slo_name] = float(convert(raw))
        except (TypeError, ValueError):
            logger.warning(
                "SLO 换算异常（跳过该条，保持 missing）: %s <- %s", slo_name, metric_name
            )
    return observed


__all__ = [
    "DEFAULT_SLO_THRESHOLDS",
    "PLATFORM_METRIC_TO_SLO",
    "PLANNED_SLO_EMITTERS_PENDING",
    "evaluate_slo",
    "observed_from_platform_snapshot",
    "slo_release_blocked_value",
]
