"""因子研究 API v2 —— 因子库查询 / 演化运行 / IC 排名 / 表达式求值 / Pipeline 触发 / 诊断

前端 FactorResearchView 消费此路由。
后端依赖 ``python/research/`` 纯 stdlib 模块（零实盘依赖）。
"""

from __future__ import annotations

import asyncio
import functools
import hashlib
import json
import logging
import math
import re
import threading
import uuid
from contextlib import suppress
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Callable

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

from my_trader_pkg.adapters.common.safe_parse import safe_float
from my_trader_pkg.common.num_utils import to_finite_float
from my_trader_pkg.env_utils import env_str
from my_trader_pkg.research.runtime_context import CoreLedgerRuntimeContext, RuntimeContextError
from web_monitor.schemas import FactorResearchAvailabilityOut

try:
    from ..audit_log import write_audit_log
    from ..auth import User, get_current_user, require_admin
except ImportError:
    from web_monitor.audit_log import write_audit_log
    from web_monitor.auth import User, get_current_user, require_admin

try:
    from .backtest_common import _DATE_RE
except ImportError:  # pragma: no cover - 直接以 web_monitor 包根加载时
    from web_monitor.routers.backtest_common import _DATE_RE

# B5b-05 (2026-10-24): 因子 ID 白名单（与 signal_deactivate 内联正则同口径收拢单源）。
_FACTOR_ID_RE = re.compile(r"^[A-Za-z0-9_\-]+$")

logger = logging.getLogger(__name__)

factor_router = APIRouter(tags=["factor_research"])


_RUNTIME_CONTEXT_KEYS = frozenset(
    {
        "ledger_path",
        "source_revision",
        "target_revision",
        "candidate_id",
        "platform_run_id",
        "quality_evidence_ref",
        "quality_receipt_id",
        "bridge",
    }
)


def _parse_runtime_context_descriptor(raw: Any) -> dict[str, Any] | None:
    """校验 Web 传入的 CoreLedger descriptor，不把控制面 job ID 当运行身份。"""

    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise HTTPException(status_code=400, detail="runtime_context must be an object")
    if isinstance(raw.get("core_ledger"), Mapping):
        nested = raw["core_ledger"]
        normalized = dict(raw)
        for key in ("path", "ledger_path", "source_revision", "target_revision", "candidate_id"):
            if key not in normalized and key in nested:
                normalized[key] = nested[key]
        if "ledger_path" not in normalized and "path" in normalized:
            normalized["ledger_path"] = normalized["path"]
        raw = normalized
    missing = sorted(_RUNTIME_CONTEXT_KEYS - set(raw))
    if missing:
        raise HTTPException(
            status_code=400,
            detail=f"runtime_context missing fields: {', '.join(missing)}",
        )
    for key in (
        "ledger_path",
        "source_revision",
        "target_revision",
        "candidate_id",
        "platform_run_id",
        "quality_receipt_id",
    ):
        if not isinstance(raw.get(key), str) or not str(raw[key]).strip():
            raise HTTPException(
                status_code=400,
                detail=f"runtime_context.{key} must be a non-empty string",
            )
    evidence = raw.get("quality_evidence_ref")
    if not isinstance(evidence, Mapping):
        raise HTTPException(
            status_code=400, detail="runtime_context.quality_evidence_ref must be an object"
        )
    if not any(
        isinstance(evidence.get(key), str) and str(evidence[key]).strip()
        for key in ("quality_evidence_id", "evidence_run_id")
    ):
        raise HTTPException(
            status_code=400,
            detail="runtime_context.quality_evidence_ref must contain an evidence id",
        )
    if not isinstance(raw.get("bridge"), (str, Mapping)):
        raise HTTPException(
            status_code=400, detail="runtime_context.bridge must be a string or object"
        )
    try:
        CoreLedgerRuntimeContext.resolve_descriptor_path(
            raw["ledger_path"],
            allowed_roots=_runtime_context_allowed_roots(),
        )
    except RuntimeContextError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return dict(raw)


# ── 响应模型（response_model_debt 清偿 2026-10-18 B-2 批）────────────────────
# 逐站按处理器**真实返回键集**建模，每个模型 docstring 注明来源；分支键集差异用
# 可空字段承接（**不用** response_model_exclude_none —— 原始响应本就含 null 值键，
# 剔 None 会删键 = 缩水）。
# 行结构由 FactorStore SQL 行 / 研究库 dataclass 决定者保留原始行 dict[str, Any]
# （逐字段建模会静默丢弃未知键）；本文件内静态字面量表（alpha158/360、模板）逐字段建模。
# 注：研究库 dict[int, float]（如 ic_by_horizon）按 int 键建模（JSON 落盘键为字符串）。


class FactorStatsDataOut(BaseModel):
    """来源：FactorStore.stats()（5 键）。"""

    total_factors: int
    by_status: dict[str, int]
    by_source: dict[str, int]
    total_evolution_runs: int
    total_metric_records: int


class FactorStatsOut(BaseModel):
    """来源：/api/factors/stats 两分支（成功带 data，失败带 error）。"""

    success: bool
    data: FactorStatsDataOut | None = None
    error: str | None = None


class FactorListOut(BaseModel):
    """来源：list/top/evolution_runs/search 四端点共享（data 为 FactorStore SQL 行）。"""

    success: bool
    data: list[dict[str, Any]]
    count: int


class FactorParseDataOut(BaseModel):
    """来源：factor_expression.inspect_expr/simplify 的返回投影（6 键）。"""

    expression: str
    simplified: str | None
    node_count: int
    depth: int
    variables: list[str]
    functions: list[str]


class FactorParseOut(BaseModel):
    """来源：/api/factors/parse（成功 data / 解析失败 data=None+error）。"""

    success: bool
    data: FactorParseDataOut | None = None
    error: str | None = None


class FactorStatusUpdateOut(BaseModel):
    """来源：/api/factors/{id}/status 成功分支（3 键）。"""

    success: bool
    factor_id: str
    status: str


class FactorPipelineStatusOut(BaseModel):
    """来源：/pipeline/status —— data 为进程内 _pipeline_state 动态投影（可选 params/extra）。"""

    success: bool
    data: dict[str, Any]


class FactorPipelineControlOut(BaseModel):
    """来源：pipeline/run 与 pipeline/stop（成功 message / 失败 error 两分支）。"""

    success: bool
    message: str | None = None
    error: str | None = None


class FactorDecayOut(BaseModel):
    """来源：_compute_diagnose 的 data.decay（DecayResult 投影；非有限值已消毒为 None）。"""

    horizons: list[int]
    ic_by_horizon: dict[int, float | None]
    half_life_days: int | None
    decay_curve: dict[str, list[float | None]]


class FactorQuantileOut(BaseModel):
    """来源：_compute_diagnose 的 data.quantile（QuantileResult 投影；非有限值已消毒为 None）。"""

    n_quantiles: int
    quantile_returns: dict[int, float | None]
    long_short_spread: float | None
    spread_monotonic: bool
    quantile_curve: dict[str, list[float | None]]


class FactorStabilityOut(BaseModel):
    """来源：_compute_diagnose 的 data.stability（StabilityResult 投影；非有限值已消毒为 None）。"""

    ic_ir: float | None
    ic_mean: float | None
    ic_std: float | None
    ic_positive_ratio: float | None
    rank_autocorr: float | None


class FactorDiagnoseDataOut(BaseModel):
    """来源：诊断 data（成功载荷与 _diagnose_skeleton 同键集）。"""

    expression: str
    score: float | None
    verdict: str | None
    decay: FactorDecayOut | None
    quantile: FactorQuantileOut | None
    stability: FactorStabilityOut | None


class FactorDiagnoseOut(BaseModel):
    """来源：/api/factors/diagnose 四分支（成功 / 依赖降级 / 解析失败 / 内部失败）。"""

    success: bool
    available: bool | None = None
    reason: str | None = None
    error: str | None = None
    data: FactorDiagnoseDataOut | None = None


class FactorSignalDiagnosticsOut(BaseModel):
    """来源：signal/check data.diagnostics。"""

    score: float | None
    verdict: str | None


class FactorSignalCheckDataOut(BaseModel):
    """来源：check_signal_eligibility 结果投影 ⊕ _signal_check_skeleton（同键集）。"""

    passed: bool
    ic_ir: float | None
    ic_ir_ok: bool
    spread: float | None
    spread_ok: bool
    score: float | None
    score_ok: bool
    ic_positive_ratio: float | None
    ic_positive_ratio_ok: bool
    rank_autocorr: float | None
    rank_autocorr_ok: bool
    reasons: list[str]
    diagnostics: FactorSignalDiagnosticsOut


class FactorSignalCheckOut(BaseModel):
    """来源：/api/factors/signal/check（成功 / 依赖降级 / 内部失败）。"""

    success: bool
    available: bool | None = None
    reason: str | None = None
    error: str | None = None
    data: FactorSignalCheckDataOut | None = None


class FactorSignalPublishDataOut(BaseModel):
    """来源：SignalPublication 投影 ⊕ _signal_publish_skeleton。

    后 4 键（commit_id/manifest_sha256/dates/published_at）仅成功分支存在，降级骨架
    缺键 ⇒ 声明可空；缺键分支序列化为 null（键集超集，不缩水）。
    """

    factor_id: str | None
    expression: str
    n_dates: int
    n_instruments_avg: float
    signal_root: str
    diagnostics_snapshot: dict[str, Any]
    thresholds: dict[str, Any]
    check_result: dict[str, Any]
    commit_id: str | None = None
    manifest_sha256: str | None = None
    dates: list[str] | None = None
    published_at: str | None = None


class FactorSignalPublishOut(BaseModel):
    """来源：/api/factors/signal/publish 四分支（成功 / 降级 / 未过审 / 内部失败）。"""

    success: bool
    available: bool | None = None
    reason: str | None = None
    error: str | None = None
    data: FactorSignalPublishDataOut | None = None


class FactorSignalListItemOut(BaseModel):
    """来源：list_active_signals 行（factor_id/active/commit_id/manifest_sha256/metadata）。

    metadata 为提交元数据动态行，保留原始 dict。
    """

    factor_id: str
    active: bool
    commit_id: str
    manifest_sha256: str
    metadata: dict[str, Any]


class FactorSignalListOut(BaseModel):
    """来源：/api/factors/signal/list（成功 data+count / 失败 error）。"""

    success: bool
    data: list[FactorSignalListItemOut] | None = None
    count: int | None = None
    error: str | None = None


class FactorSignalDeactivateOut(BaseModel):
    """来源：/api/factors/signal/deactivate（成功带 factor_id+active / 失败带 error）。"""

    success: bool
    factor_id: str | None = None
    active: bool | None = None
    error: str | None = None


class FactorRollingIcSeriesOut(BaseModel):
    """来源：rolling-ic data.series 逐因子（ic / rank_ic 等长序列）。"""

    ic: list[float]
    rank_ic: list[float]


class FactorRollingIcDataOut(BaseModel):
    """来源：rolling-ic data（空结果分支给同构空骨架）。"""

    dates: list[str]
    series: dict[str, FactorRollingIcSeriesOut]
    window: int


class FactorRollingIcOut(BaseModel):
    """来源：/api/factors/rolling-ic（成功 data / 失败 error）。"""

    success: bool
    data: FactorRollingIcDataOut | None = None
    error: str | None = None


class FactorHistogramOut(BaseModel):
    """来源：ic-distribution data.histogram（K1-009 钳制后分箱）。"""

    bin_centers: list[float]
    counts: list[int]


class FactorIcDistributionDataOut(BaseModel):
    """来源：ic-distribution data（11 键；曲线为 numpy 转 list）。"""

    factor_id: str
    expression: str
    n_samples: int
    mean: float
    std: float
    min: float
    max: float
    positive_ratio: float
    skew: float
    kurtosis: float
    histogram: FactorHistogramOut


class FactorIcDistributionOut(BaseModel):
    """来源：/api/factors/ic-distribution（成功 data / 失败 error）。"""

    success: bool
    data: FactorIcDistributionDataOut | None = None
    error: str | None = None


class FactorCorrelationCellOut(BaseModel):
    """来源：correlation-matrix data.matrix 单元格（非有限值已消毒为 None）。"""

    row: str
    col: str
    value: float | None
    p_value: float | None


class FactorCorrelationMatrixDataOut(BaseModel):
    """来源：correlation-matrix data（3 键）。"""

    factors: list[str]
    n_dates: int
    matrix: list[FactorCorrelationCellOut]


class FactorCorrelationMatrixOut(BaseModel):
    """来源：/api/factors/correlation-matrix（成功 data / 失败 error）。"""

    success: bool
    data: FactorCorrelationMatrixDataOut | None = None
    error: str | None = None


class FactorAlphaConfigDataOut(BaseModel):
    """来源：_alpha_config_store（4 键；ephemeral=true 见 J4-26）。"""

    factor_set: str
    selected_factors: list[str]
    include_market: bool
    decay_half_life: int


class FactorAlphaConfigOut(BaseModel):
    """来源：alpha-config GET / PUT（3 键，PUT 仅 admin）。"""

    success: bool
    ephemeral: bool
    data: FactorAlphaConfigDataOut


class FactorAlphaItemOut(BaseModel):
    """来源：_ALPHA_FACTOR_LIBRARY 行（本文件静态字面量，5 键全 str）。"""

    id: str
    name: str
    formula: str
    category: str
    description: str


class FactorAlphaFactorsDataOut(BaseModel):
    """来源：/api/factors/alpha-factors data（3 键）。"""

    set: str
    factors: list[FactorAlphaItemOut]
    total: int


class FactorAlphaFactorsOut(BaseModel):
    """来源：/api/factors/alpha-factors。"""

    success: bool
    data: FactorAlphaFactorsDataOut


class FactorTemplateOut(BaseModel):
    """来源：_EXPRESSION_TEMPLATES 行（本文件静态字面量，4 键全 str）。"""

    label: str
    expression: str
    category: str
    description: str


class FactorTemplatesOut(BaseModel):
    """来源：/api/factors/templates（3 键）。"""

    success: bool
    data: list[FactorTemplateOut]
    count: int


class FactorDateRangeOut(BaseModel):
    """来源：compute data.date_range。"""

    start: str | None
    end: str | None


class FactorComputeDataOut(BaseModel):
    """来源：_compute_factor 成功 data（8 键）。"""

    factor_id: str
    n_factors: int
    n_instruments: int
    date_range: FactorDateRangeOut
    expression: str
    variables: list[str]
    functions: list[str]
    node_count: int


class FactorComputeOut(BaseModel):
    """来源：/api/factors/compute（成功 data / 解析失败或内部失败 data=None+error）。"""

    success: bool
    data: FactorComputeDataOut | None = None
    error: str | None = None


class FactorDetailDataOut(BaseModel):
    """来源：factor_detail data（FactorStore 原始行）。"""

    factor: dict[str, Any]
    metrics: list[dict[str, Any]]
    snapshots: list[dict[str, Any]]


class FactorDetailOut(BaseModel):
    """来源：/api/factors/{factor_id}（404/500 走 HTTPException，无失败体分支）。"""

    success: bool
    data: FactorDetailDataOut


_DEFAULT_DB = "data/factor_store.db"
_PYTHON_PATH = str(Path(__file__).resolve().parent.parent.parent)

# A-10 (2026-09-15): 路径穿越校验的项目根锚 —— 旧实现用 Path.cwd() 当「项目根」,
# 服务/计划任务从其他目录启动 Web Monitor 时校验基准随进程 CWD 漂移, 整个盘符
# 都可能通过 relative_to 检查 (穿越校验形同虚设). 锚定模块自身位置: 源码布局下
# = my_trader/, 打包布局下 = app 根, 与进程 CWD 解耦.
_PROJECT_ROOT_ANCHOR = Path(__file__).resolve().parents[2]


def _runtime_context_allowed_roots() -> tuple[Path, ...]:
    """返回 Web descriptor 可引用的 CoreLedger 根/精确路径。

    开发态默认只允许项目树；发行/运行态只允许注入的状态根。单机外置账本
    通过 ``MT_CORE_LEDGER_PATH`` 显式声明，避免把 Web 请求本身当作主机路径授权。
    """

    roots: list[Path] = [_PROJECT_ROOT_ANCHOR.resolve()]
    configured = env_str("MT_CORE_LEDGER_PATH", "").strip()
    if configured:
        if not _is_absolute_path_text(configured):
            raise HTTPException(status_code=400, detail="MT_CORE_LEDGER_PATH must be absolute")
        roots.append(Path(configured).expanduser().resolve())
    return tuple(roots)


def _is_windows_absolute_text(value: str) -> bool:
    """Recognize Windows drive and UNC absolute path spellings on every host."""
    return bool(re.match(r"^[A-Za-z]:[\\/]", value) or value.startswith(("\\\\", "//")))


def _is_absolute_path_text(value: str) -> bool:
    """Recognize POSIX, Windows drive, and UNC absolute path spellings."""
    return Path(value).expanduser().is_absolute() or _is_windows_absolute_text(value)


def _configured_path(env_key: str, fallback: str) -> Path:
    """解析路径键；未注入时使用项目树绝对缺省。"""
    raw = env_str(env_key, "").strip()
    path = Path(raw).expanduser() if raw else _PROJECT_ROOT_ANCHOR / fallback
    return path.resolve()


def _factor_store_path() -> Path:
    return _configured_path("MT_FACTOR_STORE_DB", _DEFAULT_DB)


def _qlib_provider_path(fallback: str | Path = "data/qlib_cn_day") -> Path:
    return _configured_path("MT_QLIB_PROVIDER_URI", str(fallback))


def _factor_report_path() -> Path:
    data_root = env_str("MT_STRATEGY_DATA_DIR", "").strip()
    if data_root:
        path = Path(data_root).expanduser() / "reports" / "factor_report.md"
    else:
        path = _PROJECT_ROOT_ANCHOR / "data" / "reports" / "factor_report.md"
    return path.resolve()


def _pipeline_receipt_path() -> Path:
    """返回 pipeline experiment receipt 的唯一落点。"""
    configured = env_str("MT_FACTOR_PIPELINE_RECEIPT", "").strip()
    if configured:
        return Path(configured).expanduser().resolve()
    return _factor_report_path().with_name("factor_pipeline_receipt.json")


def _signal_root_path() -> Path:
    return _configured_path("MT_FACTOR_SIGNAL_ROOT", "data/signals/factors")


def _resolve_signal_root(raw: Any) -> tuple[str, Path]:
    """解析信号根并返回审计用字符串与校验后的绝对路径。"""
    if raw is None:
        path = _signal_root_path()
    elif _is_windows_absolute_text(str(raw)) and not Path(str(raw)).is_absolute():
        raise HTTPException(status_code=400, detail="signal_root must use a valid absolute path")
    else:
        path = (_PROJECT_ROOT_ANCHOR / str(raw)).resolve()
    return str(path), path.resolve()


def _validate_signal_root(signal_root: str, path: Path) -> None:
    """限制信号根位于项目树或显式配置的外置目录。"""
    allowed = [_PROJECT_ROOT_ANCHOR.resolve()]
    configured = _signal_root_path().resolve()
    if env_str("MT_FACTOR_SIGNAL_ROOT", "").strip():
        allowed.append(configured)
    if not any(path == root or path.is_relative_to(root) for root in allowed):
        raise HTTPException(
            status_code=400,
            detail="signal_root must be within project/state roots",
        )


# K1-007: 对外错误统一打码, 内部细节只进服务端日志。
_PUBLIC_INTERNAL_ERROR = "内部错误，请查看服务端日志"


def _finite_or_none(value: Any) -> float | None:
    """非有限值 fail-closed 消毒：NaN/±Inf → None（J4-08 correlation 同款口径）。

    B5a-01/B5b-02（2026-10-24）：退化样本下研究库会显式产出 NaN（如 ic_std=0 →
    ic_ir=NaN）。当前 pinned 栈的 response_model 序列化快路径恰好把非有限值渲染成
    null，但那是**隐式序列化默认**，依赖升级即失效 —— 投影层显式消毒才是确定性
    口径（#9023 部署安全 isfinite fail-closed 同款），不依赖下游兜底。
    """
    # 解析与有限值归一分别委托既有权威；保留原 float 对字符串和 bool 的接受面。
    parsed = safe_float(
        value,
        default=math.nan,
        reject_bool=False,
        reject_negative=False,
        reject_nonfinite=True,
    )
    return to_finite_float(parsed)


# ── R11-A-5 (2026-09-23) 研究面 import 容错降级 ─────────────────────────────
# 症状：本路由的重计算端点裸 import qlib，发行形态客户机上点开因子研究页直接 500 ——
# 500 把「依赖不可用」伪装成「服务端故障」。改法：路由级容错降级 —— 探测不到依赖时返回
# 200 + ``available=False`` + 人话原因，并保持**与成功载荷同构的空骨架**（渲染期取值的
# 前端才不会炸：``data.decay.ic_by_horizon`` 之类在降级分支里仍要有同名路径）。
# 2026-11-10 用户裁决：默认发行不含 Qlib，缺依赖是预期的不可用状态。
# R11 ⚖A-5①（同日裁决）：因子研究**不是付费功能** ⇒ 本判据只由依赖可得性决定，
# 禁止叠加任何付费/edition/license/配额门禁（反向断言见 scripts/check_research_no_paywall.py）。
_RESEARCH_DEPS_REASON = "因子研究不可用：重计算依赖 qlib 在当前环境未能就绪。"

#: 降级原因去重日志（避免每次点击都刷 stacktrace）。
_RESEARCH_DEPS_WARNED = False


def research_deps_available(provider: str | Path | None = None) -> tuple[bool, str]:
    """可选能力自述与重计算拒绝共用目标解释器探针。"""
    from my_trader_pkg.research.capabilities import probe

    receipt = probe(
        "qlib-provider", provider=str(provider if provider is not None else _qlib_provider_path())
    )
    return receipt["status"] == "available", str(receipt["reason_code"])


async def _research_deps_available_async(provider: str | Path | None = None) -> tuple[bool, str]:
    """导入探针移出事件循环；测试只替换此边界，不替换全局线程实现。"""
    return await asyncio.to_thread(research_deps_available, provider)


def _research_unavailable_payload(data_skeleton: dict[str, Any], reason: str) -> dict[str, Any]:
    """重计算在进入工作线程前拒绝，保留既有成功输出模型。"""
    # 错误响应不携带成功结果骨架，但保留参数以维持统一调用契约。
    _ = data_skeleton
    raise HTTPException(
        status_code=503,
        detail={
            "code": "dependency_missing"
            if reason in ("dependency_missing", "provider_missing")
            else "dependency_incompatible",
            "capability": "qlib-provider",
            "reason_code": reason,
        },
    )


def _diagnose_skeleton(expr: str) -> dict[str, Any]:
    return {
        "expression": expr,
        "score": None,
        "verdict": None,
        "decay": None,
        "quantile": None,
        "stability": None,
    }


def _signal_check_skeleton() -> dict[str, Any]:
    return {
        "passed": False,
        "ic_ir": None,
        "ic_ir_ok": False,
        "spread": None,
        "spread_ok": False,
        "score": None,
        "score_ok": False,
        "ic_positive_ratio": None,
        "ic_positive_ratio_ok": False,
        "rank_autocorr": None,
        "rank_autocorr_ok": False,
        "reasons": [],
        "diagnostics": {"score": None, "verdict": None},
    }


def _signal_publish_skeleton(expr: str, signal_root: str) -> dict[str, Any]:
    return {
        "factor_id": None,
        "expression": expr,
        "n_dates": 0,
        "n_instruments_avg": 0,
        "signal_root": signal_root,
        "diagnostics_snapshot": {},
        "thresholds": {},
        "check_result": {},
    }


# K1-001: 重计算专用线程池 —— qlib 全市场特征加载/evaluate 不得占用事件循环。
# max_workers=2 同时给出并发上限（防无频控放大面）。
_RESEARCH_EXECUTOR = ThreadPoolExecutor(max_workers=2, thread_name_prefix="factor-research")

# K1-010: signal_check 与 signal_publish 必须用同一历史窗口, 防 check 通过/publish 拒的分叉。
_SIGNAL_DATA_START = "2020-01-01"
_SIGNAL_DATA_END = "2024-12-31"

# K1-004: pipeline 数值参数边界（类型, 下限, 上限）。
_PIPELINE_PARAM_LIMITS: dict[str, tuple[type, int, int]] = {
    "pop_size": (int, 1, 1000),
    "gens": (int, 1, 200),
    "max_depth": (int, 1, 20),
    "workers": (int, 1, 32),
    "top_k": (int, 1, 100),
}

# K1-005: pipeline 运行控制 —— 检查-置位加锁; 每次 run 持独立 token + stop 事件,
# 旧线程收尾不得污染新 run 状态, stop 通过协作取消真正终止计算。
_pipeline_run_lock = threading.Lock()
_active_pipeline_run: dict[str, Any] | None = None


class _PipelineStoppedError(Exception):
    """stop 事件置位时由 progress 回调抛出, 用于协作取消 pipeline。"""


def _best_finite_sharpe(backtest_results: Any) -> float | None:
    """回测结果里的最优**有限** Sharpe; 空结果/全非有限值 → None (B5a-02)。

    旧实现 ``max(..., default=-inf)`` 用 -inf 当「无结果」哨兵 —— 该 summary
    直入 _pipeline_state 由状态面板/日志等进程内消费方读取, -inf 会被读成
    「最优 Sharpe」, 语义错误; 非有限值(含 NaN)一律不参与比较, fail-closed。
    """
    best: float | None = None
    for bt in backtest_results or []:
        v = _finite_or_none(bt.get("sharpe"))
        if v is None:
            continue
        if best is None or v > best:
            best = v
    return best


def _finish_pipeline_run(
    run_record: dict[str, Any],
    stage: str,
    summary: dict[str, Any] | None = None,
    error: str | None = None,
) -> None:
    """pipeline 线程收尾入口: 仅当自己仍是当前 run 时才写状态 (token 守卫)。"""
    global _pipeline_state
    with _pipeline_run_lock:
        if _active_pipeline_run is not run_record:
            return
        stopped = bool(run_record["stop_event"].is_set())
        _pipeline_state["running"] = False
        _pipeline_state["stage"] = "stopped" if stopped and stage != "error" else stage
        _pipeline_state["progress"] = 1.0 if stage == "done" else _pipeline_state["progress"]
        _pipeline_state["error"] = error
        if summary is not None:
            _pipeline_state["result_summary"] = summary
        _pipeline_state["execution_state"] = (
            "BLOCKED_VALIDATION" if error or stage in {"stopped", "error"} else "CODE_VERIFIED"
        )
        _pipeline_state["promotion_allowed"] = False
        _persist_pipeline_state_unlocked()


_PIPELINE_STATE_DEFAULT: dict[str, Any] = {
    "receipt_schema": "factor-pipeline-experiment.v1",
    "running": False,
    "stage": "idle",
    "progress": 0.0,
    "started_at": None,
    "error": None,
    "result_summary": None,
    "params": None,
    "extra": None,
    "run_id": None,
    "execution_state": "PENDING",
    "eligibility": "BLOCKED",
    "promotion_allowed": False,
    "blocked_by": ["manifest_ref_missing", "artifact_ref_missing"],
    "manifest_ref": None,
    "artifact_ref": None,
}


def _pipeline_state_from_receipt() -> dict[str, Any]:
    """从 experiment receipt 恢复最近一次状态；崩溃中的 run 不得假报仍在运行。"""
    state = dict(_PIPELINE_STATE_DEFAULT)
    try:
        payload = json.loads(_pipeline_receipt_path().read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return state
    if not isinstance(payload, dict):
        return state
    for key in state:
        if key in payload:
            state[key] = payload[key]
    if bool(payload.get("running")):
        state.update(
            {
                "running": False,
                "stage": "recovered",
                "execution_state": "BLOCKED_VALIDATION",
                "error": "process_restart_recovery",
            }
        )
    return state


def _persist_pipeline_state_unlocked() -> None:
    """原子写入最近一次 experiment receipt；调用方负责持有 pipeline lock。"""
    path = _pipeline_receipt_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        tmp.write_text(
            json.dumps(
                _pipeline_state,
                ensure_ascii=False,
                indent=2,
                sort_keys=True,
                default=str,
                allow_nan=False,
            )
            + "\n",
            encoding="utf-8",
        )
        tmp.replace(path)
        _pipeline_state.pop("persistence_error", None)
    except (OSError, TypeError, ValueError) as exc:
        _pipeline_state["persistence_error"] = str(exc)
        logger.warning("factor pipeline receipt 持久化失败: %s", exc)
        with suppress(OSError):
            tmp.unlink(missing_ok=True)


_pipeline_state: dict[str, Any] = _pipeline_state_from_receipt()


# K1-030: FactorStore 进程内单例 —— 事件循环串行消费, 单连接复用, 端点不再逐请求开关连接。
_store_lock = threading.Lock()
_store_singleton: Any = None


def _get_store(db_path: str | None = None) -> Any:
    global _store_singleton
    if _store_singleton is not None:
        return _store_singleton
    import sys

    if _PYTHON_PATH not in sys.path:
        sys.path.insert(0, _PYTHON_PATH)

    from my_trader_pkg.research.factor_store import FactorStore

    with _store_lock:
        if _store_singleton is None:
            _store_singleton = FactorStore(
                str(_factor_store_path()) if db_path is None else db_path
            )
        return _store_singleton


async def _json_body(req: Request) -> dict[str, Any]:
    """解析 JSON body; 非法 JSON/非对象一律 400 (K1-008)。"""
    try:
        body = await req.json()
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise HTTPException(status_code=400, detail="invalid_json_body") from exc
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="body_must_be_object")
    return body


def _run_in_research_executor(fn: Callable[..., Any], *args: Any) -> Any:
    """把重计算 offload 到专用线程池 (K1-001), 返回 awaitable。"""
    loop = asyncio.get_running_loop()
    return loop.run_in_executor(_RESEARCH_EXECUTOR, fn, *args)


def _store_method_call(
    method_name: str,
    args: tuple[Any, ...] = (),
    kwargs: dict[str, Any] | None = None,
) -> Any:
    """在线程池内取得 FactorStore 并执行同步读写，避免阻塞事件循环。"""
    store = _get_store()
    return getattr(store, method_name)(*args, **(kwargs or {}))


def _pipeline_progress_callback(
    stage: str,
    progress: float,
    extra: dict[str, Any] | None,
    *,
    stop_event: threading.Event | None = None,
) -> None:
    global _pipeline_state
    if stop_event is not None and stop_event.is_set():
        raise _PipelineStoppedError("pipeline stopped")
    with _pipeline_run_lock:
        _pipeline_state["stage"] = stage
        _pipeline_state["progress"] = progress
        if extra:
            _pipeline_state["extra"] = extra
        _persist_pipeline_state_unlocked()


# ═══════════════════════════════════════════════════════════════
# 因子库概览
# ═══════════════════════════════════════════════════════════════


@factor_router.get("/api/factors/stats", summary="因子库统计", response_model=FactorStatsOut)
async def factor_stats(user: User = Depends(get_current_user)) -> dict[str, Any]:
    try:
        s = await _run_in_research_executor(_store_method_call, "stats")
        return {"success": True, "data": s}
    except Exception as e:
        logger.warning(f"factor_stats failed: {e}")
        return {"success": False, "error": _PUBLIC_INTERNAL_ERROR}


# ═══════════════════════════════════════════════════════════════
# 因子列表 / 搜索
# ═══════════════════════════════════════════════════════════════


@factor_router.get("/api/factors/list", summary="因子列表", response_model=FactorListOut)
async def factor_list(
    status: str | None = Query(None),
    category: str | None = Query(None),
    source: str | None = Query(None),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    try:
        factors = await _run_in_research_executor(
            _store_method_call,
            "list_factors",
            (),
            {
                "status": status,
                "category": category,
                "source": source,
                "limit": limit,
                "offset": offset,
            },
        )
        return {"success": True, "data": factors, "count": len(factors)}
    except Exception as e:
        logger.warning(f"factor_list failed: {e}")
        raise HTTPException(status_code=500, detail=_PUBLIC_INTERNAL_ERROR) from e


@factor_router.get("/api/factors/top", summary="按 IC 排序", response_model=FactorListOut)
async def factor_top(
    limit: int = Query(20, ge=1, le=100),
    min_ic: float = Query(0.0, ge=-1.0, le=1.0),
    universe: str | None = Query(None),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    try:
        top = await _run_in_research_executor(
            _store_method_call,
            "top_by_ic",
            (),
            {"limit": limit, "min_ic": min_ic, "universe": universe},
        )
        return {"success": True, "data": top, "count": len(top)}
    except Exception as e:
        logger.warning(f"factor_top failed: {e}")
        raise HTTPException(status_code=500, detail=_PUBLIC_INTERNAL_ERROR) from e


@factor_router.get(
    "/api/factors/evolution_runs", summary="演化运行历史", response_model=FactorListOut
)
async def evolution_runs(
    limit: int = Query(20, ge=1, le=100),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    try:
        runs = await _run_in_research_executor(
            _store_method_call, "get_evolution_runs", (), {"limit": limit}
        )
        return {"success": True, "data": runs, "count": len(runs)}
    except Exception as e:
        logger.warning(f"evolution_runs failed: {e}")
        raise HTTPException(status_code=500, detail=_PUBLIC_INTERNAL_ERROR) from e


@factor_router.get("/api/factors/search", summary="搜索因子表达式", response_model=FactorListOut)
async def factor_search(
    q: str = Query(..., min_length=1, max_length=200),
    limit: int = Query(50, ge=1, le=200),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    try:
        results = await _run_in_research_executor(
            _store_method_call, "search_by_expression", (q,), {"limit": limit}
        )
        return {"success": True, "data": results, "count": len(results)}
    except Exception as e:
        logger.warning(f"factor_search failed: {e}")
        raise HTTPException(status_code=500, detail=_PUBLIC_INTERNAL_ERROR) from e


@factor_router.get("/api/factors/parse", summary="解析因子表达式", response_model=FactorParseOut)
async def factor_parse(
    expr: str = Query(..., min_length=1, max_length=500),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    import sys

    if _PYTHON_PATH not in sys.path:
        sys.path.insert(0, _PYTHON_PATH)

    from my_trader_pkg.research.factor_expression import (
        ExpressionParseError,
        inspect_expr,
        simplify,
    )

    try:
        info = inspect_expr(expr)
        simplified = simplify(expr)
        return {
            "success": True,
            "data": {
                "expression": info.expr_str,
                "simplified": simplified.to_expression()
                if simplified.to_expression() != expr
                else None,
                "node_count": info.node_count,
                "depth": info.depth,
                "variables": info.variables,
                "functions": info.functions,
            },
        }
    except (ExpressionParseError, SyntaxError) as e:
        return {"success": False, "error": str(e), "data": None}
    except Exception as e:
        logger.warning(f"factor_parse failed: {e}")
        raise HTTPException(status_code=500, detail=_PUBLIC_INTERNAL_ERROR) from e


@factor_router.post(
    "/api/factors/{factor_id}/status", summary="更新因子状态", response_model=FactorStatusUpdateOut
)
async def factor_update_status(
    factor_id: str,
    req: Request,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    body = await _json_body(req)
    status = body.get("status")
    if status not in ("candidate", "selected", "active", "retired", "rejected"):
        raise HTTPException(status_code=400, detail="invalid status")
    try:

        def _update() -> Any:
            store = _get_store()
            factor_value = store.get_factor(factor_id)
            if factor_value is not None:
                store.update_factor_status(factor_id, status)
            return factor_value

        factor = await _run_in_research_executor(_update)
        if factor is None:
            write_audit_log(
                "FACTOR_STATUS_UPDATE",
                {"factor_id": factor_id, "status": status, "operator": user.username},
                success=False,
                error="factor not found",
            )
            raise HTTPException(status_code=404, detail=f"factor {factor_id} not found")
        write_audit_log(
            "FACTOR_STATUS_UPDATE",
            {"factor_id": factor_id, "status": status, "operator": user.username},
        )
        return {"success": True, "factor_id": factor_id, "status": status}
    except HTTPException:
        raise
    except Exception as e:
        logger.warning(f"factor_update_status failed: {e}")
        write_audit_log(
            "FACTOR_STATUS_UPDATE",
            {"factor_id": factor_id, "status": status, "operator": user.username},
            success=False,
            error=str(e),
        )
        raise HTTPException(status_code=500, detail=_PUBLIC_INTERNAL_ERROR) from e


# ═══════════════════════════════════════════════════════════════
# Pipeline 状态 / 触发 (新增)
# ═══════════════════════════════════════════════════════════════


@factor_router.get(
    "/api/factors/pipeline/status",
    summary="Pipeline 运行状态",
    response_model=FactorPipelineStatusOut,
)
async def pipeline_status(user: User = Depends(get_current_user)) -> dict[str, Any]:
    return {"success": True, "data": dict(_pipeline_state)}


@factor_router.post(
    "/api/factors/pipeline/run", summary="启动 Pipeline", response_model=FactorPipelineControlOut
)
async def pipeline_run(
    req: Request,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    global _active_pipeline_run
    global _pipeline_state

    body = await _json_body(req)
    # K1-004: 数值参数类型+范围校验（无界 workers/gens 会制造线程爆炸/不可终止长任务）。
    for key, (typ, lo, hi) in _PIPELINE_PARAM_LIMITS.items():
        raw = body.get(key)
        if raw is None:
            continue
        if isinstance(raw, bool) or not isinstance(raw, typ):
            raise HTTPException(status_code=400, detail=f"{key} must be {typ.__name__}")
        if not lo <= raw <= hi:
            raise HTTPException(status_code=400, detail=f"{key} must be in [{lo}, {hi}]")
    # B5a-05 (2026-10-24): 日期/min_ic/seed 入口校验（fail-fast 400）—— 此前日期
    # 原样透传，线程内才报错（接口已答「已启动」再转 error）；NaN min_ic 使候选
    # 筛选比较恒 False（研究面 fail-open）。日期顺序按字典序比较（格式已校验）。
    for _key in ("train_start", "train_end", "backtest_start", "backtest_end"):
        _raw_date = body.get(_key)
        if _raw_date is None:
            continue
        if not isinstance(_raw_date, str) or not _DATE_RE.match(_raw_date):
            raise HTTPException(status_code=400, detail=f"{_key} must be YYYY-MM-DD")
    _train_start = body.get("train_start", "2020-01-01")
    _train_end = body.get("train_end", "2023-12-31")
    _bt_start = body.get("backtest_start", "2024-01-01")
    _bt_end = body.get("backtest_end", "2024-12-31")
    if _train_start > _train_end:
        raise HTTPException(status_code=400, detail="train_start must be <= train_end")
    if _bt_start > _bt_end:
        raise HTTPException(status_code=400, detail="backtest_start must be <= backtest_end")
    if _train_end > _bt_start:
        raise HTTPException(status_code=400, detail="train window must not overlap backtest window")
    _raw_min_ic = body.get("min_ic")
    if _raw_min_ic is not None:
        if isinstance(_raw_min_ic, bool) or not isinstance(_raw_min_ic, (int, float)):
            raise HTTPException(status_code=400, detail="min_ic must be a number")
        if not math.isfinite(float(_raw_min_ic)) or not -1.0 <= float(_raw_min_ic) <= 1.0:
            raise HTTPException(status_code=400, detail="min_ic must be finite within [-1, 1]")
    _raw_seed = body.get("seed")
    if _raw_seed is not None and (isinstance(_raw_seed, bool) or not isinstance(_raw_seed, int)):
        raise HTTPException(status_code=400, detail="seed must be an integer")
    # BUG-010 修复: 校验 db 和 report_out 路径在项目目录内，防止路径穿越
    # A-10 (2026-09-15): 基准从 Path.cwd() 换锚到模块位置 (CWD 漂移防失效).
    _project_root = _PROJECT_ROOT_ANCHOR
    _raw_db = body.get("db")
    _raw_report_out = body.get("report_out")

    def _request_path(raw: Any, default: Path) -> Path:
        if raw is None:
            return default.resolve()
        raw_text = str(raw)
        # ``Path`` on POSIX treats Windows drive/UNC paths as ordinary relative
        # names; reject them explicitly so a request cannot smuggle a host path
        # through the project-root join on Linux.
        if _is_windows_absolute_text(raw_text):
            raise HTTPException(
                status_code=400, detail="absolute host path is not an allowed research root"
            )
        candidate = Path(raw_text).expanduser()
        if not candidate.is_absolute():
            candidate = _project_root / candidate
        return candidate.resolve()

    _db_default = _factor_store_path()
    _report_default = _factor_report_path()
    _db_path = _request_path(_raw_db, _db_default)
    _report_path = _request_path(_raw_report_out, _report_default)
    _configured_roots = [_project_root]
    for env_key, fallback in (
        ("MT_FACTOR_STORE_DB", _DEFAULT_DB),
        ("MT_STRATEGY_DATA_DIR", "data"),
        ("MT_QLIB_PROVIDER_URI", "data/qlib_cn_day"),
    ):
        raw = env_str(env_key, "").strip()
        if raw:
            _configured_roots.append(_configured_path(env_key, fallback).resolve())

    def _within_configured_root(path: Path) -> bool:
        return any(path == root or path.is_relative_to(root) for root in _configured_roots)

    try:
        if not _within_configured_root(_db_path):
            raise ValueError
    except ValueError as e:
        raise HTTPException(
            status_code=400, detail="db path is outside configured state roots"
        ) from e
    try:
        if not _within_configured_root(_report_path):
            raise ValueError
    except ValueError as e:
        raise HTTPException(
            status_code=400, detail="report_out path is outside configured state roots"
        ) from e
    # J4-14 (2026-09-22): provider_uri 补同款项目内沙箱校验 —— db/report_out 均有,
    # 此前单独漏网, qlib 数据路径可被指到项目外任意目录。
    _raw_provider_uri = body.get("provider_uri")
    _provider_default = _qlib_provider_path()
    _provider_path = _request_path(_raw_provider_uri, _provider_default)
    try:
        if not _within_configured_root(_provider_path):
            raise ValueError
    except ValueError as e:
        raise HTTPException(
            status_code=400, detail="provider_uri is outside configured state roots"
        ) from e
    params = {
        "provider_uri": str(_provider_path),
        "train_start": body.get("train_start", "2020-01-01"),
        "train_end": body.get("train_end", "2023-12-31"),
        "backtest_start": body.get("backtest_start", "2024-01-01"),
        "backtest_end": body.get("backtest_end", "2024-12-31"),
        "pop_size": body.get("pop_size", 100),
        "gens": body.get("gens", 20),
        "max_depth": body.get("max_depth", 7),
        "workers": body.get("workers", 4),
        "top_k": body.get("top_k", 10),
        "min_ic": body.get("min_ic", 0.02),
        "diagnose": body.get("diagnose", True),
        "correlate": body.get("correlate", True),
        "industry_neutral": body.get("industry_neutral", False),
        "cost_scan": body.get("cost_scan", False),
        "rolling": body.get("rolling", False),
        "report_out": str(_report_path),
        "db": str(_db_path),
        "seed": body.get("seed", 42),
    }

    _ok, _reason = await _research_deps_available_async(params["provider_uri"])
    if not _ok:
        _research_unavailable_payload({}, _reason)

    # K1-005: 检查-置位加锁; 每次 run 持独立 token + stop 事件。
    with _pipeline_run_lock:
        if _pipeline_state["running"]:
            write_audit_log(
                "FACTOR_PIPELINE_RUN",
                {"operator": user.username},
                success=False,
                error="pipeline already running",
            )
            return {"success": False, "error": "Pipeline 已在运行中"}
        run_id = uuid.uuid4().hex
        run_record: dict[str, Any] = {
            "token": object(),
            "run_id": run_id,
            "stop_event": threading.Event(),
        }
        _active_pipeline_run = run_record
        _pipeline_state = {
            "running": True,
            "stage": "starting",
            "progress": 0.0,
            "started_at": None,
            "error": None,
            "result_summary": None,
            "params": params,
            "run_id": run_id,
            "execution_state": "IN_PROGRESS",
            "eligibility": "BLOCKED",
            "promotion_allowed": False,
            "blocked_by": ["manifest_ref_missing", "artifact_ref_missing"],
            "receipt_schema": "factor-pipeline-experiment.v1",
            "manifest_ref": None,
            "artifact_ref": None,
        }
        _persist_pipeline_state_unlocked()

    def _run(run_record: dict[str, Any] = run_record) -> None:
        import sys
        from datetime import datetime
        from my_trader_pkg.common.tz_utils import CN_TZ as _CN_TZ

        if _PYTHON_PATH not in sys.path:
            sys.path.insert(0, _PYTHON_PATH)

        try:
            from my_trader_pkg.research.factor_pipeline import (
                EvolutionConfig,
                PipelineConfig,
                run_pipeline,
            )

            # X-015 (2026-08-16): 时间戳带 +08:00 后缀, 跨时区消费端解析无歧义
            with _pipeline_run_lock:
                _pipeline_state["started_at"] = datetime.now(_CN_TZ).isoformat()
                _persist_pipeline_state_unlocked()
            config = PipelineConfig(
                provider_uri=params["provider_uri"],
                train_start=params["train_start"],
                train_end=params["train_end"],
                backtest_start=params["backtest_start"],
                backtest_end=params["backtest_end"],
                evolution=EvolutionConfig(
                    population_size=params["pop_size"],
                    generations=params["gens"],
                    max_tree_depth=params["max_depth"],
                    parallel_workers=params["workers"],
                    seed=params["seed"],
                ),
                top_k=params["top_k"],
                min_ic=params["min_ic"],
                db_path=params["db"],
                diagnose=params["diagnose"],
                correlate=params["correlate"],
                industry_neutral=params["industry_neutral"],
                cost_scan=params["cost_scan"],
                rolling=params["rolling"],
                report_out=params["report_out"],
                progress_callback=functools.partial(
                    _pipeline_progress_callback, stop_event=run_record["stop_event"]
                ),
            )
            result = run_pipeline(config)

            summary = {
                "n_candidates": len(result.candidates),
                "n_backtest": len(result.backtest_results),
                "n_registered": len(result.registered_ids),
                # B5a-02: 空结果/全非有限 sharpe → None（旧 -inf 哨兵语义错误）。
                "best_sharpe": _best_finite_sharpe(result.backtest_results),
                "total_elapsed_s": result.total_elapsed_s,
            }
            _finish_pipeline_run(run_record, "done", summary=summary)
            logger.info("Pipeline 完成: %s", summary)
        except _PipelineStoppedError:
            _finish_pipeline_run(run_record, "stopped")
            logger.info("Pipeline 已停止")
        except Exception as exc:
            _finish_pipeline_run(run_record, "error", error=str(exc))
            logger.error("Pipeline 失败: %s", exc)

    threading.Thread(target=_run, daemon=True).start()
    write_audit_log(
        "FACTOR_PIPELINE_RUN",
        {"operator": user.username, "params": params},
    )
    return {"success": True, "message": "Pipeline 已启动"}


@factor_router.post(
    "/api/factors/pipeline/stop", summary="停止 Pipeline", response_model=FactorPipelineControlOut
)
async def pipeline_stop(user: User = Depends(require_admin)) -> dict[str, Any]:
    global _pipeline_state
    with _pipeline_run_lock:
        if not _pipeline_state["running"]:
            write_audit_log(
                "FACTOR_PIPELINE_STOP",
                {"operator": user.username},
                success=False,
                error="no running pipeline",
            )
            return {"success": False, "error": "没有正在运行的 Pipeline"}
        # K1-005: 置位 stop 事件 → progress 回调抛 _PipelineStoppedError 协作取消。
        if _active_pipeline_run is not None:
            _active_pipeline_run["stop_event"].set()
        _pipeline_state["running"] = False
        _pipeline_state["stage"] = "stopped"
        _pipeline_state["execution_state"] = "BLOCKED_VALIDATION"
        _pipeline_state["promotion_allowed"] = False
        _persist_pipeline_state_unlocked()
    write_audit_log("FACTOR_PIPELINE_STOP", {"operator": user.username})
    return {"success": True, "message": "Pipeline 已请求停止"}


# ═══════════════════════════════════════════════════════════════
# 因子诊断 API (新增)
# ═══════════════════════════════════════════════════════════════


def _compute_diagnose(expr: str) -> dict[str, Any]:
    """K1-001: diagnose 重计算体 —— 在 factor-research 线程池内执行, 不占事件循环。"""
    import sys

    if _PYTHON_PATH not in sys.path:
        sys.path.insert(0, _PYTHON_PATH)

    import pandas as pd
    import qlib
    from qlib.data import D
    from my_trader_pkg.research.factor_expression import EvalContext, evaluate
    from my_trader_pkg.research.factor_metrics import diagnose_factor

    # J4-10 (2026-09-22): qlib 数据路径换锚 _PROJECT_ROOT_ANCHOR (A-10 同款) ——
    # 旧 Path("data/qlib_cn_day").resolve() 相对进程 CWD, 服务/计划任务从其他
    # 目录启动时指向漂移, 数据加载静默落空。
    qlib.init(
        provider_uri=str(_qlib_provider_path(_PROJECT_ROOT_ANCHOR / "data/qlib_cn_day")),
        region="cn",
    )
    instruments = D.instruments(market="all")
    fields = ["$close"]
    raw = D.features(
        instruments, fields, start_time="2023-01-01", end_time="2024-12-31", freq="day"
    )
    close_panel = raw["$close"].unstack(level="instrument")
    close_panel.index = pd.to_datetime(close_panel.index)
    close_panel = close_panel.astype(float)

    data: EvalContext = {}
    for f, qf in [
        ("open", "$open"),
        ("high", "$high"),
        ("low", "$low"),
        ("close", "$close"),
        ("volume", "$volume"),
        ("vwap", "$vwap"),
    ]:
        pnl = D.features(
            instruments, [qf], start_time="2023-01-01", end_time="2024-12-31", freq="day"
        )
        pnl_df = pnl[qf].unstack(level="instrument")
        pnl_df.index = pd.to_datetime(pnl_df.index)
        data[f] = pnl_df.astype(float)

    if "vwap" in data and "volume" in data:
        data["amount"] = data["volume"] * data["vwap"]

    fv = evaluate(expr, data)
    fv = fv.replace([float("inf"), float("-inf")], float("nan"))

    diag = diagnose_factor(expr, fv, close_panel)

    # B5a-01 (2026-10-24): 退化样本指标（NaN/Inf）投影时统一消毒为 None ——
    # 口径同 correlation-matrix 的 J4-08（_finite_or_none），不直出非有限值。
    return {
        "success": True,
        "data": {
            "expression": diag.expression,
            "score": _finite_or_none(diag.score),
            "verdict": diag.verdict,
            "decay": (
                {
                    "horizons": diag.decay.horizons,
                    "ic_by_horizon": {
                        k: _finite_or_none(v) for k, v in diag.decay.ic_by_horizon.items()
                    },
                    "half_life_days": diag.decay.half_life_days,
                    "decay_curve": {
                        k: [_finite_or_none(x) for x in v]
                        for k, v in diag.decay.decay_curve.items()
                    },
                }
                if diag.decay
                else None
            ),
            "quantile": (
                {
                    "n_quantiles": diag.quantile.n_quantiles,
                    "quantile_returns": {
                        k: _finite_or_none(v) for k, v in diag.quantile.quantile_returns.items()
                    },
                    "long_short_spread": _finite_or_none(diag.quantile.long_short_spread),
                    "spread_monotonic": diag.quantile.spread_monotonic,
                    "quantile_curve": {
                        k: [_finite_or_none(x) for x in v]
                        for k, v in diag.quantile.quantile_curve.items()
                    },
                }
                if diag.quantile
                else None
            ),
            "stability": (
                {
                    "ic_ir": _finite_or_none(diag.stability.ic_ir),
                    "ic_mean": _finite_or_none(diag.stability.ic_mean),
                    "ic_std": _finite_or_none(diag.stability.ic_std),
                    "ic_positive_ratio": _finite_or_none(diag.stability.ic_positive_ratio),
                    "rank_autocorr": _finite_or_none(diag.stability.rank_autocorr),
                }
                if diag.stability
                else None
            ),
        },
    }


@factor_router.get(
    "/api/factors/diagnose", summary="诊断单个因子", response_model=FactorDiagnoseOut
)
async def factor_diagnose(
    expr: str = Query(..., min_length=1, max_length=500),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    import sys

    if _PYTHON_PATH not in sys.path:
        sys.path.insert(0, _PYTHON_PATH)

    from my_trader_pkg.research.factor_expression import ExpressionParseError

    # R11-A-5：依赖未随包 ⇒ 200 降级（同构空骨架），不得 500。
    _ok, _reason = await _research_deps_available_async()
    if not _ok:
        return _research_unavailable_payload(_diagnose_skeleton(expr), _reason)

    try:
        return await _run_in_research_executor(_compute_diagnose, expr)
    except ExpressionParseError as e:
        return {"success": False, "error": str(e), "data": None}
    except Exception as e:
        logger.warning(f"factor_diagnose failed: {e}")
        return {"success": False, "error": _PUBLIC_INTERNAL_ERROR}


@factor_router.get(
    "/api/factors/availability",
    summary="因子研究可用性（发行形态自述）",
    response_model=FactorResearchAvailabilityOut,
)
async def factor_research_availability(
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """因子研究页可用性 —— 恒 200。

    R11-A-5：前端据 ``available`` 决定是否挂出「因子研究 / 因子信号」入口，并在
    不可用时用 ``reason`` 说明原因（**不把「没装依赖」渲染成「服务端坏了」**）。
    """
    available, reason = await _research_deps_available_async()
    return {"available": available, "reason": "" if available else reason}


# ═══════════════════════════════════════════════════════════════
# 信号发布 API (新增) —— 因子研究→策略信号落地闭环
# ═══════════════════════════════════════════════════════════════


def _load_eval_panel(expr: str, start: str, end: str) -> tuple[Any, Any]:
    """共享: qlib 全市场特征加载 + 表达式求值 (K1-001: 在 factor-research 线程池内调用)。"""
    import sys

    if _PYTHON_PATH not in sys.path:
        sys.path.insert(0, _PYTHON_PATH)

    import pandas as pd
    import qlib
    from qlib.data import D
    from my_trader_pkg.research.factor_expression import EvalContext, evaluate

    # J4-10 (2026-09-22): 同 _compute_diagnose —— provider_uri 换锚 _PROJECT_ROOT_ANCHOR,
    # 与进程 CWD 解耦 (A-10 同款)。
    qlib.init(
        provider_uri=str(_qlib_provider_path(_PROJECT_ROOT_ANCHOR / "data/qlib_cn_day")),
        region="cn",
    )
    instruments = D.instruments(market="all")

    data: EvalContext = {}
    for f, qf in [
        ("open", "$open"),
        ("high", "$high"),
        ("low", "$low"),
        ("close", "$close"),
        ("volume", "$volume"),
        ("vwap", "$vwap"),
    ]:
        pnl = D.features(instruments, [qf], start_time=start, end_time=end, freq="day")
        pnl_df = pnl[qf].unstack(level="instrument")
        pnl_df.index = pd.to_datetime(pnl_df.index)
        data[f] = pnl_df.astype(float)
    if "vwap" in data and "volume" in data:
        data["amount"] = data["volume"] * data["vwap"]

    close_panel = data.get("close", pd.DataFrame())
    fv = evaluate(expr, data)
    fv = fv.replace([float("inf"), float("-inf")], float("nan"))
    return fv, close_panel


def _compute_signal_check(expr: str, thresh_dict: dict[str, Any]) -> dict[str, Any]:
    from my_trader_pkg.research.factor_metrics import diagnose_factor
    from my_trader_pkg.research.factor_signal_publisher import (
        SignalThresholds,
        check_signal_eligibility,
    )

    fv, close_panel = _load_eval_panel(expr, _SIGNAL_DATA_START, _SIGNAL_DATA_END)
    diag = diagnose_factor(expr, fv, close_panel)
    thresholds = SignalThresholds(
        ic_ir_min=thresh_dict.get("ic_ir_min", 0.5),
        spread_min=thresh_dict.get("spread_min", 0.002),
        score_min=thresh_dict.get("score_min", 3.0),
    )
    check = check_signal_eligibility(diag, thresholds)
    # B5b-02 (2026-10-24): 判定本身对 NaN fail-closed（*_ok=False），但 NaN 原值
    # 仍会进入数值字段 —— 投影时按 B5a-01 同款 _finite_or_none 消毒，不直出。
    return {
        "success": True,
        "data": {
            "passed": check.passed,
            "ic_ir": _finite_or_none(check.ic_ir),
            "ic_ir_ok": check.ic_ir_ok,
            "spread": _finite_or_none(check.spread),
            "spread_ok": check.spread_ok,
            "score": _finite_or_none(check.score),
            "score_ok": check.score_ok,
            "ic_positive_ratio": _finite_or_none(check.ic_positive_ratio),
            "ic_positive_ratio_ok": check.ic_positive_ratio_ok,
            "rank_autocorr": _finite_or_none(check.rank_autocorr),
            "rank_autocorr_ok": check.rank_autocorr_ok,
            "reasons": check.reasons,
            "diagnostics": {
                "score": _finite_or_none(diag.score),
                "verdict": diag.verdict,
            },
        },
    }


@factor_router.post(
    "/api/factors/signal/check",
    summary="检查因子是否达到信号发布资格",
    response_model=FactorSignalCheckOut,
)
async def signal_check(
    req: Request,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    body = await _json_body(req)
    expr = body.get("expression", "")
    if not expr:
        raise HTTPException(status_code=400, detail="expression is required")
    thresh_dict = body.get("thresholds") or {}
    if not isinstance(thresh_dict, dict):
        raise HTTPException(status_code=400, detail="thresholds must be an object")
    # R11-A-5：依赖未随包 ⇒ 200 降级（同构空骨架），不得 500。
    _ok, _reason = await _research_deps_available_async()
    if not _ok:
        return _research_unavailable_payload(_signal_check_skeleton(), _reason)

    try:
        return await _run_in_research_executor(_compute_signal_check, expr, thresh_dict)
    except Exception as e:
        logger.warning(f"signal_check failed: {e}")
        return {"success": False, "error": _PUBLIC_INTERNAL_ERROR}


def _compute_signal_publish(
    expr: str,
    signal_root: str,
    thresh_dict: dict[str, Any],
    scope: dict[str, str] | None = None,
    idempotency_key: str | None = None,
    platform_run_id: str | None = None,
    runtime_context_descriptor: Mapping[str, Any] | None = None,
) -> Any:
    from my_trader_pkg.research.factor_signal_publisher import (
        SignalThresholds,
        submit_factor_signal_publish_request,
    )

    if runtime_context_descriptor is None:
        raise RuntimeContextError("factor publish 必须显式提供 runtime_context")
    if platform_run_id is not None and platform_run_id != runtime_context_descriptor.get(
        "platform_run_id"
    ):
        raise RuntimeContextError("platform_run_id 与 runtime_context 不一致")
    active_scope = scope or {
        "date_start": _SIGNAL_DATA_START,
        "date_end": _SIGNAL_DATA_END,
        "signal_root": signal_root,
    }
    date_start = str(active_scope.get("date_start", _SIGNAL_DATA_START))
    date_end = str(active_scope.get("date_end", _SIGNAL_DATA_END))
    if (
        not _DATE_RE.fullmatch(date_start)
        or not _DATE_RE.fullmatch(date_end)
        or date_start > date_end
    ):
        raise ValueError("scope date_start must not exceed date_end")
    active_scope = {"date_start": date_start, "date_end": date_end, "signal_root": str(signal_root)}
    fv, close_panel = _load_eval_panel(expr, date_start, date_end)
    thresholds = SignalThresholds(
        ic_ir_min=thresh_dict.get("ic_ir_min", 0.5),
        spread_min=thresh_dict.get("spread_min", 0.002),
        score_min=thresh_dict.get("score_min", 3.0),
    )
    submit_kwargs: dict[str, Any] = {
        "signal_root": signal_root,
        "thresholds": thresholds,
        "scope": active_scope,
        "idempotency_key": idempotency_key,
    }
    if platform_run_id is not None:
        submit_kwargs["platform_run_id"] = platform_run_id
    runtime_context = None
    if runtime_context_descriptor is not None:
        runtime_context = CoreLedgerRuntimeContext.from_descriptor(
            runtime_context_descriptor,
            allowed_roots=_runtime_context_allowed_roots(),
        )
        if runtime_context is None:
            raise RuntimeContextError("runtime_context descriptor 未提供 CoreLedger")
        submit_kwargs["runtime_context"] = runtime_context
    try:
        return submit_factor_signal_publish_request(expr, fv, close_panel, **submit_kwargs)
    finally:
        if runtime_context is not None:
            runtime_context.close()


def _compute_signal_deactivate(
    factor_id: str,
    signal_root: str,
    idempotency_key: str | None = None,
    platform_run_id: str | None = None,
    runtime_context_descriptor: Mapping[str, Any] | None = None,
) -> Any:
    from my_trader_pkg.research.factor_signal_publisher import (
        submit_factor_signal_deactivate_request,
    )

    if runtime_context_descriptor is None:
        raise RuntimeContextError("factor deactivate 必须显式提供 runtime_context")
    if platform_run_id is not None and platform_run_id != runtime_context_descriptor.get(
        "platform_run_id"
    ):
        raise RuntimeContextError("platform_run_id 与 runtime_context 不一致")
    kwargs: dict[str, Any] = {"signal_root": signal_root, "idempotency_key": idempotency_key}
    if platform_run_id is not None:
        kwargs["platform_run_id"] = platform_run_id
    runtime_context = None
    if runtime_context_descriptor is not None:
        runtime_context = CoreLedgerRuntimeContext.from_descriptor(
            runtime_context_descriptor,
            allowed_roots=_runtime_context_allowed_roots(),
        )
        if runtime_context is None:
            raise RuntimeContextError("runtime_context descriptor 未提供 CoreLedger")
        kwargs["runtime_context"] = runtime_context
    try:
        return submit_factor_signal_deactivate_request(factor_id, **kwargs)
    finally:
        if runtime_context is not None:
            runtime_context.close()


@factor_router.post(
    "/api/factors/signal/publish", summary="发布因子信号", response_model=FactorSignalPublishOut
)
async def signal_publish(
    req: Request,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    body = await _json_body(req)
    expr = body.get("expression", "")
    if not expr:
        raise HTTPException(status_code=400, detail="expression is required")
    thresh_dict = body.get("thresholds") or {}
    if not isinstance(thresh_dict, dict):
        raise HTTPException(status_code=400, detail="thresholds must be an object")
    raw_platform_run_id = body.get("platform_run_id")
    if raw_platform_run_id is not None and (
        not isinstance(raw_platform_run_id, str) or not raw_platform_run_id.strip()
    ):
        raise HTTPException(status_code=400, detail="platform_run_id must be a non-empty string")
    platform_run_id = raw_platform_run_id.strip() if isinstance(raw_platform_run_id, str) else None
    runtime_context_descriptor = _parse_runtime_context_descriptor(body.get("runtime_context"))
    if runtime_context_descriptor is None:
        raise HTTPException(
            status_code=400, detail="runtime_context is required for factor publish"
        )
    if platform_run_id is not None and platform_run_id != runtime_context_descriptor.get(
        "platform_run_id"
    ):
        raise HTTPException(status_code=400, detail="platform_run_id must match runtime_context")

    signal_root, _signal_path = _resolve_signal_root(body.get("signal_root"))
    # BUG-001 修复: signal_root 路径穿越校验 (fail-fast, 先于重计算)
    # A-10 (2026-09-15): 基准从 Path.cwd() 换锚到模块位置 (CWD 漂移防失效).
    _validate_signal_root(signal_root, _signal_path)

    # R11-A-5：依赖未随包 ⇒ 200 降级（同构空骨架）且**写失败审计**（发布是留痕动作，
    # 降级不能静默）；路径校验仍先于降级，保持 400 语义不退化。
    _ok, _reason = await _research_deps_available_async()
    if not _ok:
        write_audit_log(
            "FACTOR_SIGNAL_PUBLISH",
            {"expression": expr, "signal_root": signal_root, "operator": user.username},
            success=False,
            error=_reason,
        )
        return _research_unavailable_payload(_signal_publish_skeleton(expr, signal_root), _reason)

    try:
        pub = await _run_in_research_executor(
            _compute_signal_publish,
            expr,
            signal_root,
            thresh_dict,
            None,
            body.get("idempotency_key"),
            platform_run_id,
            runtime_context_descriptor,
        )
    except Exception as e:
        logger.warning(f"signal_publish failed: {e}")
        write_audit_log(
            "FACTOR_SIGNAL_PUBLISH",
            {"expression": expr, "operator": user.username},
            success=False,
            error=str(e),
        )
        return {"success": False, "error": _PUBLIC_INTERNAL_ERROR}

    receipt = pub
    publication = getattr(receipt, "publication", None)
    if (
        runtime_context_descriptor is not None
        and getattr(receipt, "core_ledger_status", "offline_evidence_only") != "registered"
    ):
        write_audit_log(
            "FACTOR_SIGNAL_PUBLISH",
            {"expression": expr, "signal_root": signal_root, "operator": user.username},
            success=False,
            error=getattr(receipt, "core_ledger_error", None)
            or "CORE_LEDGER_ARTIFACT_REGISTRATION_BLOCKED",
        )
        return {
            "success": False,
            "error": "CoreLedger receipt 登记失败，本次发布已阻断",
            "data": None,
        }
    if publication is None:
        write_audit_log(
            "FACTOR_SIGNAL_PUBLISH",
            {"expression": expr, "signal_root": signal_root, "operator": user.username},
            success=False,
            error="因子未通过信号资格审查",
        )
        return {
            "success": False,
            "error": "未通过信号资格审查或零有效日期，本次无更新",
            "data": None,
        }

    write_audit_log(
        "FACTOR_SIGNAL_PUBLISH",
        {
            "factor_id": publication.factor_id,
            "expression": publication.expression,
            "signal_root": publication.signal_root,
            "operator": user.username,
            "request_id": receipt.request_id,
            "receipt_id": receipt.receipt_id,
            "status": receipt.status,
        },
    )
    return {
        "success": True,
        "data": {
            "factor_id": publication.factor_id,
            "expression": publication.expression,
            "n_dates": publication.n_dates,
            "commit_id": publication.commit_id,
            "manifest_sha256": publication.manifest_sha256,
            "dates": publication.dates,
            "published_at": publication.published_at,
            "n_instruments_avg": publication.n_instruments_avg,
            "signal_root": publication.signal_root,
            "diagnostics_snapshot": publication.diagnostics_snapshot,
            "thresholds": publication.thresholds,
            "check_result": publication.check_result,
            "request_id": receipt.request_id,
            "receipt_id": receipt.receipt_id,
            "status": receipt.status,
        },
    }


@factor_router.get(
    "/api/factors/signal/list", summary="列出活跃的信号", response_model=FactorSignalListOut
)
async def signal_list(
    # B5b-03 (2026-10-24): list/publish/deactivate 三端点对「当前信号根」口径统一 ——
    # publish/deactivate 支持请求指定 signal_root（已沙箱校验），list 恒读配置根，
    # 发布到自定义根的信号在列表中不可见（运维误判「未发布」）。list 补同款可选
    # 参数，同沙箱校验（fail-fast 400，先于查询）。
    signal_root: str | None = Query(
        None, description="信号根目录（可选；缺省读配置根，与 publish/deactivate 口径一致）"
    ),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    import sys

    if _PYTHON_PATH not in sys.path:
        sys.path.insert(0, _PYTHON_PATH)

    if signal_root is not None:
        _resolved_root, _resolved_path = _resolve_signal_root(signal_root)
        _validate_signal_root(_resolved_root, _resolved_path)
    else:
        _resolved_root = str(_signal_root_path())

    try:
        from my_trader_pkg.research.factor_signal_publisher import list_active_signals

        signals = list_active_signals(signal_root=_resolved_root)
        return {"success": True, "data": signals, "count": len(signals)}
    except Exception as e:
        logger.warning(f"signal_list failed: {e}")
        return {"success": False, "error": _PUBLIC_INTERNAL_ERROR}


@factor_router.post(
    "/api/factors/signal/deactivate", summary="停用信号", response_model=FactorSignalDeactivateOut
)
async def signal_deactivate(
    req: Request,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    body = await _json_body(req)
    factor_id = body.get("factor_id", "")
    signal_root, _signal_path = _resolve_signal_root(body.get("signal_root"))

    if not factor_id:
        raise HTTPException(status_code=400, detail="factor_id is required")

    # BUG-001 修复: 路径穿越校验 — factor_id 仅允许字母数字下划线连字符，
    # signal_root resolve 后必须在项目允许的基目录下
    # A-10 (2026-09-15): 基准从 Path.cwd() 换锚到模块位置 (CWD 漂移防失效).
    # B5b-05 (2026-10-24): 内联正则收拢到模块级 _FACTOR_ID_RE 单源。
    if not _FACTOR_ID_RE.match(factor_id):
        raise HTTPException(status_code=400, detail="factor_id contains invalid characters")
    _signal_base = _signal_path
    _validate_signal_root(signal_root, _signal_base)

    active_marker = _signal_base / "active" / f"{factor_id}.json"
    # 二次校验：resolve 后的 marker 仍在 signal_base 下
    try:
        active_marker.resolve().relative_to(_signal_base)
    except ValueError as e:
        raise HTTPException(status_code=400, detail="resolved path escapes signal_root") from e
    from my_trader_pkg.research.factor_signal_publisher import (
        submit_factor_signal_deactivate_request,
    )

    raw_platform_run_id = body.get("platform_run_id")
    if raw_platform_run_id is not None and (
        not isinstance(raw_platform_run_id, str) or not raw_platform_run_id.strip()
    ):
        raise HTTPException(status_code=400, detail="platform_run_id must be a non-empty string")
    platform_run_id = raw_platform_run_id.strip() if isinstance(raw_platform_run_id, str) else None
    runtime_context_descriptor = _parse_runtime_context_descriptor(body.get("runtime_context"))
    if runtime_context_descriptor is None:
        raise HTTPException(
            status_code=400, detail="runtime_context is required for factor deactivate"
        )
    if platform_run_id is not None and platform_run_id != runtime_context_descriptor.get(
        "platform_run_id"
    ):
        raise HTTPException(status_code=400, detail="platform_run_id must match runtime_context")
    receipt = _compute_signal_deactivate(
        factor_id,
        str(_signal_base),
        body.get("idempotency_key"),
        platform_run_id,
        runtime_context_descriptor,
    )
    if receipt.status == "deactivated" and (
        runtime_context_descriptor is None
        or getattr(receipt, "core_ledger_status", "offline_evidence_only") == "registered"
    ):
        logger.info("信号已停用: %s", factor_id)
        write_audit_log(
            "FACTOR_SIGNAL_DEACTIVATE",
            {
                "factor_id": factor_id,
                "signal_root": signal_root,
                "operator": user.username,
                "request_id": receipt.request_id,
                "receipt_id": receipt.receipt_id,
                "status": receipt.status,
            },
        )
        return {"success": True, "factor_id": factor_id, "active": False}
    write_audit_log(
        "FACTOR_SIGNAL_DEACTIVATE",
        {
            "factor_id": factor_id,
            "signal_root": signal_root,
            "operator": user.username,
            "request_id": receipt.request_id,
            "receipt_id": receipt.receipt_id,
            "status": receipt.status,
        },
        success=False,
        error=receipt.error or "signal marker not found",
    )
    return {
        "success": False,
        "error": receipt.error
        or (
            "CoreLedger receipt 登记失败，本次停用已回滚"
            if runtime_context_descriptor is not None
            else "信号 marker 不存在"
        ),
    }


# ═══════════════════════════════════════════════════════════════
# IC 可视化 API —— 滚动IC时序 / IC分布 / 因子相关性
# ═══════════════════════════════════════════════════════════════


@factor_router.get(
    "/api/factors/rolling-ic", summary="滚动 IC 时序数据", response_model=FactorRollingIcOut
)
async def rolling_ic(
    factor_ids: str = Query(..., description="逗号分隔的因子ID列表"),
    window: int = Query(60, ge=5, le=250, description="滚动窗口天数"),
    # B5b-05 (2026-10-24): 日期格式入口校验 —— 此前原样进字符串字典序过滤,
    # 非法格式静默产生空/错误窗口且无 4xx 语义。
    start_date: str | None = Query(
        None, pattern=_DATE_RE.pattern, description="起始日期 YYYY-MM-DD"
    ),
    end_date: str | None = Query(None, pattern=_DATE_RE.pattern, description="结束日期 YYYY-MM-DD"),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    try:
        ids = [fid.strip() for fid in factor_ids.split(",") if fid.strip()][:10]
        if not ids:
            return {"success": False, "error": "至少指定一个因子"}

        def _load_snapshots() -> dict[str, list[dict[str, Any]]]:
            store = _get_store()
            return {fid: store.get_snapshots(fid) for fid in ids}

        snapshots_by_factor = await _run_in_research_executor(_load_snapshots)
        # 每个因子: date -> {ic, rank_ic} 滚动序列
        rolled_by_factor: dict[str, dict[str, tuple[float, float]]] = {}

        for fid in ids:
            snapshots = snapshots_by_factor.get(fid, [])
            if not snapshots:
                continue
            sorted_snaps = sorted(snapshots, key=lambda s: s.get("snapshot_date", ""))
            if start_date:
                sorted_snaps = [s for s in sorted_snaps if s.get("snapshot_date", "") >= start_date]
            if end_date:
                sorted_snaps = [s for s in sorted_snaps if s.get("snapshot_date", "") <= end_date]

            ic_vals: list[float] = []
            rank_ic_vals: list[float] = []
            dates: list[str] = []
            for snap in sorted_snaps:
                metrics = snap.get("metrics", {})
                if isinstance(metrics, dict):
                    ic_val = metrics.get("ic")
                    rank_ic_val = metrics.get("rank_ic")
                    if ic_val is not None and rank_ic_val is not None:
                        ic_vals.append(float(ic_val))
                        rank_ic_vals.append(float(rank_ic_val))
                        dates.append(snap.get("snapshot_date", ""))

            if len(ic_vals) < window:
                continue

            rolled: dict[str, tuple[float, float]] = {}
            for i in range(window - 1, len(ic_vals)):
                w_ic = ic_vals[i - window + 1 : i + 1]
                w_ric = rank_ic_vals[i - window + 1 : i + 1]
                rolled[dates[i]] = (
                    sum(w_ic) / len(w_ic),
                    sum(w_ric) / len(w_ric),
                )
            rolled_by_factor[fid] = rolled

        if not rolled_by_factor:
            return {"success": True, "data": {"dates": [], "series": {}, "window": window}}

        # 公共日期交集，按时间升序
        common = None
        for rolled in rolled_by_factor.values():
            keys = set(rolled.keys())
            common = keys if common is None else (common & keys)
        if not common:
            common = set()
        common_dates = sorted(common)

        series: dict[str, dict[str, list[float]]] = {}
        for fid, rolled in rolled_by_factor.items():
            ic_series: list[float] = []
            rank_ic_series: list[float] = []
            for d in common_dates:
                pair = rolled.get(d)
                if pair is not None:
                    ic_series.append(pair[0])
                    rank_ic_series.append(pair[1])
            series[fid] = {"ic": ic_series, "rank_ic": rank_ic_series}

        return {
            "success": True,
            "data": {
                "dates": common_dates,
                "series": series,
                "window": window,
            },
        }
    except Exception as e:
        logger.warning(f"rolling_ic failed: {e}")
        return {"success": False, "error": _PUBLIC_INTERNAL_ERROR}


@factor_router.get(
    "/api/factors/ic-distribution",
    summary="IC 分布直方图数据",
    response_model=FactorIcDistributionOut,
)
async def ic_distribution(
    # B5b-05 (2026-10-24): factor_id 格式入口校验（参数化 SQL 无注入,补 4xx 语义）。
    factor_id: str = Query(..., pattern=_FACTOR_ID_RE.pattern, description="因子ID"),
    bins: int = Query(30, ge=10, le=100),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    try:

        def _load_factor_data() -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
            store = _get_store()
            return store.get_snapshots(factor_id), store.get_factor(factor_id)

        snapshots, factor = await _run_in_research_executor(_load_factor_data)

        if not snapshots:
            return {"success": False, "error": f"因子 {factor_id} 无快照数据"}

        ic_values: list[float] = []
        for snap in snapshots:
            metrics = snap.get("metrics", {})
            if isinstance(metrics, dict) and metrics.get("ic") is not None:
                ic_values.append(float(metrics["ic"]))

        if not ic_values:
            return {"success": False, "error": f"因子 {factor_id} 无 IC 数据"}

        import numpy as np

        arr = np.array(ic_values)
        # K1-009: 先钳制到绘图区间再分箱 —— 否则范围外样本不进任何 bin,
        # 直方图计数之和 < n_samples 且 UI 无提示。
        hist, bin_edges = np.histogram(np.clip(arr, -0.3, 0.3), bins=bins, range=(-0.3, 0.3))
        bin_centers = ((bin_edges[:-1] + bin_edges[1:]) / 2).tolist()

        positive_count = int(np.sum(arr > 0))
        n = len(ic_values)

        return {
            "success": True,
            "data": {
                "factor_id": factor_id,
                "expression": factor.get("expression", "") if factor else "",
                "n_samples": n,
                "mean": float(np.mean(arr)),
                "std": float(np.std(arr)),
                "min": float(np.min(arr)),
                "max": float(np.max(arr)),
                "positive_ratio": positive_count / n if n > 0 else 0.0,
                "skew": float(
                    float(np.mean((arr - np.mean(arr)) ** 3)) / (np.std(arr) ** 3 + 1e-12)
                ),
                "kurtosis": float(
                    float(np.mean((arr - np.mean(arr)) ** 4)) / (np.std(arr) ** 4 + 1e-12) - 3.0
                ),
                "histogram": {
                    "bin_centers": bin_centers,
                    "counts": hist.tolist(),
                },
            },
        }
    except Exception as e:
        logger.warning(f"ic_distribution failed: {e}")
        return {"success": False, "error": _PUBLIC_INTERNAL_ERROR}


@factor_router.post(
    "/api/factors/correlation-matrix",
    summary="因子相关性矩阵",
    response_model=FactorCorrelationMatrixOut,
)
async def correlation_matrix(
    req: Request,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    try:
        body = await _json_body(req)
        factor_ids = body.get("factor_ids", [])
        if not factor_ids or len(factor_ids) < 2:
            return {"success": False, "error": "至少选择 2 个因子"}
        if len(factor_ids) > 20:
            return {"success": False, "error": "最多支持 20 个因子"}
        # B5b-05 (2026-10-24): 元素类型/格式校验 —— 此前非 str 元素在 store 调用
        # 抛错后被泛化 except 吞成「内部错误」,应 400。HTTPException 由末尾
        # 专属分支透传,不落入泛化兜底。
        for _fid in factor_ids:
            if not isinstance(_fid, str) or not _FACTOR_ID_RE.match(_fid):
                raise HTTPException(status_code=400, detail="factor_ids must be identifier strings")

        def _load_snapshots() -> dict[str, list[dict[str, Any]]]:
            store = _get_store()
            return {fid: store.get_snapshots(fid) for fid in factor_ids}

        snapshots_by_factor = await _run_in_research_executor(_load_snapshots)
        ic_by_factor: dict[str, dict[str, float]] = {}

        for fid in factor_ids:
            snapshots = snapshots_by_factor.get(fid, [])
            ic_series: dict[str, float] = {}
            for snap in snapshots:
                metrics = snap.get("metrics", {})
                if isinstance(metrics, dict) and metrics.get("ic") is not None:
                    ic_series[snap.get("snapshot_date", "")] = float(metrics["ic"])
            if ic_series:
                ic_by_factor[fid] = ic_series

        valid_ids = list(ic_by_factor.keys())
        if len(valid_ids) < 2:
            return {"success": False, "error": "有效因子数据不足"}

        common_dates = set(ic_by_factor[valid_ids[0]].keys())
        for fid in valid_ids[1:]:
            common_dates &= set(ic_by_factor[fid].keys())
        sorted_dates = sorted(common_dates)

        if len(sorted_dates) < 3:
            return {"success": False, "error": f"公共日期不足（仅 {len(sorted_dates)} 天）"}

        values_by_date: dict[str, list[float]] = {}
        for fid in valid_ids:
            values_by_date[fid] = [ic_by_factor[fid].get(d, float("nan")) for d in sorted_dates]

        import numpy as np

        values_matrix = np.array([values_by_date[fid] for fid in valid_ids])
        corr = np.corrcoef(values_matrix)

        # J4-08 (2026-09-22): 常量序列产 NaN 未消毒直出 JSON —— Starlette
        # JSONResponse (allow_nan=False) 会炸掉整份响应 (K1-011 同款, 参照
        # lakehouse._jsonable): 非有限值统一转 None, 前端按「无相关值」渲染。
        cells: list[dict[str, Any]] = []
        for i, fid_i in enumerate(valid_ids):
            for j, fid_j in enumerate(valid_ids):
                _v = float(corr[i, j])
                cells.append(
                    {
                        "row": fid_i,
                        "col": fid_j,
                        "value": _v if math.isfinite(_v) else None,
                        "p_value": None,
                    }
                )

        return {
            "success": True,
            "data": {
                "factors": valid_ids,
                "n_dates": len(sorted_dates),
                "matrix": cells,
            },
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.warning(f"correlation_matrix failed: {e}")
        return {"success": False, "error": _PUBLIC_INTERNAL_ERROR}


# ═══════════════════════════════════════════════════════════════
# Alpha158/360 因子集配置 API
# ═══════════════════════════════════════════════════════════════


_ALPHA_FACTOR_LIBRARY: dict[str, list[dict[str, str]]] = {
    "alpha158": [
        {
            "id": "RSI_5",
            "name": "RSI(5)",
            "formula": "ts_mean(close,5) / ts_std(close,5)",
            "category": "Technical",
            "description": "5日相对强弱指标",
        },
        {
            "id": "RSI_10",
            "name": "RSI(10)",
            "formula": "ts_mean(close,10) / ts_std(close,10)",
            "category": "Technical",
            "description": "10日相对强弱指标",
        },
        {
            "id": "MACD",
            "name": "MACD",
            "formula": "ts_mean(close,12) - ts_mean(close,26)",
            "category": "Technical",
            "description": "MACD 差值",
        },
        {
            "id": "MACD_SIGNAL",
            "name": "MACD Signal",
            "formula": "ts_mean(close,9) of (ts_mean(close,12) - ts_mean(close,26))",
            "category": "Technical",
            "description": "MACD 信号线",
        },
        {
            "id": "BOLLINGER_UP",
            "name": "Bollinger Upper",
            "formula": "ts_mean(close,20) + 2*ts_std(close,20)",
            "category": "Technical",
            "description": "布林带上轨",
        },
        {
            "id": "BOLLINGER_LOW",
            "name": "Bollinger Lower",
            "formula": "ts_mean(close,20) - 2*ts_std(close,20)",
            "category": "Technical",
            "description": "布林带下轨",
        },
        {
            "id": "SMA_5",
            "name": "SMA(5)",
            "formula": "ts_mean(close,5)",
            "category": "Trend",
            "description": "5日简单均线",
        },
        {
            "id": "SMA_20",
            "name": "SMA(20)",
            "formula": "ts_mean(close,20)",
            "category": "Trend",
            "description": "20日简单均线",
        },
        {
            "id": "SMA_60",
            "name": "SMA(60)",
            "formula": "ts_mean(close,60)",
            "category": "Trend",
            "description": "60日简单均线",
        },
        {
            "id": "EMA_12",
            "name": "EMA(12)",
            "formula": "ts_mean(close,12)",
            "category": "Trend",
            "description": "12日指数均线",
        },
        {
            "id": "MOM_5",
            "name": "Momentum(5)",
            "formula": "close / ts_mean(close,5) - 1",
            "category": "Momentum",
            "description": "5日动量",
        },
        {
            "id": "MOM_20",
            "name": "Momentum(20)",
            "formula": "close / ts_mean(close,20) - 1",
            "category": "Momentum",
            "description": "20日动量",
        },
        {
            "id": "ROC_5",
            "name": "ROC(5)",
            "formula": "close / (close@t-5) - 1",
            "category": "Momentum",
            "description": "5日变动率",
        },
        {
            "id": "ROC_20",
            "name": "ROC(20)",
            "formula": "close / (close@t-20) - 1",
            "category": "Momentum",
            "description": "20日变动率",
        },
        {
            "id": "MR_5",
            "name": "Mean Reversion(5)",
            "formula": "(close - ts_mean(close,5)) / ts_std(close,5)",
            "category": "Mean Reversion",
            "description": "5日均值回归",
        },
        {
            "id": "MR_20",
            "name": "Mean Reversion(20)",
            "formula": "(close - ts_mean(close,20)) / ts_std(close,20)",
            "category": "Mean Reversion",
            "description": "20日均值回归",
        },
        {
            "id": "VR_5",
            "name": "Volume Ratio(5)",
            "formula": "volume / ts_mean(volume,5)",
            "category": "Volume",
            "description": "5日量比",
        },
        {
            "id": "VR_20",
            "name": "Volume Ratio(20)",
            "formula": "volume / ts_mean(volume,20)",
            "category": "Volume",
            "description": "20日量比",
        },
        {
            "id": "VMOM_5",
            "name": "Volume Momentum(5)",
            "formula": "close*volume / ts_mean(close*volume,5) - 1",
            "category": "Volume",
            "description": "5日量价动量",
        },
        {
            "id": "VMOM_20",
            "name": "Volume Momentum(20)",
            "formula": "close*volume / ts_mean(close*volume,20) - 1",
            "category": "Volume",
            "description": "20日量价动量",
        },
        {
            "id": "VOL_5",
            "name": "Volatility(5)",
            "formula": "ts_std(close,5) / ts_mean(close,5)",
            "category": "Volatility",
            "description": "5日波动率",
        },
        {
            "id": "VOL_20",
            "name": "Volatility(20)",
            "formula": "ts_std(close,20) / ts_mean(close,20)",
            "category": "Volatility",
            "description": "20日波动率",
        },
        {
            "id": "VOL_60",
            "name": "Volatility(60)",
            "formula": "ts_std(close,60) / ts_mean(close,60)",
            "category": "Volatility",
            "description": "60日波动率",
        },
        {
            "id": "HIGH_LOW_RATIO",
            "name": "High-Low Ratio",
            "formula": "high / low",
            "category": "Technical",
            "description": "最高价最低价比",
        },
        {
            "id": "CLOSE_VWAP_RATIO",
            "name": "Close/VWAP",
            "formula": "close / vwap",
            "category": "Technical",
            "description": "收盘价/VWAP",
        },
        {
            "id": "AMOUNT_DELTA",
            "name": "Amount Delta",
            "formula": "ts_mean(amount,5) / ts_mean(amount,20) - 1",
            "category": "Volume",
            "description": "5/20日成交额比",
        },
        {
            "id": "RANK_CLOSE",
            "name": "Rank Close",
            "formula": "rank(close)",
            "category": "Cross-Section",
            "description": "收盘价截面排名",
        },
        {
            "id": "RANK_MOM",
            "name": "Rank Momentum",
            "formula": "rank(close/ts_mean(close,20)-1)",
            "category": "Cross-Section",
            "description": "动量截面排名",
        },
        {
            "id": "INDUSTRY_NEUTRAL",
            "name": "Industry Neutral",
            "formula": "close - ts_mean(close,20) by industry",
            "category": "Cross-Section",
            "description": "行业中性化收益",
        },
        {
            "id": "SIZE_NEUTRAL",
            "name": "Size Neutral",
            "formula": "close - ts_mean(close,20) by market_cap",
            "category": "Cross-Section",
            "description": "市值中性化收益",
        },
    ],
    "alpha360": [
        {
            "id": "TS_MEAN_5",
            "name": "TS Mean(5)",
            "formula": "ts_mean(close,5)",
            "category": "Price",
            "description": "5日时序均值",
        },
        {
            "id": "TS_MEAN_10",
            "name": "TS Mean(10)",
            "formula": "ts_mean(close,10)",
            "category": "Price",
            "description": "10日时序均值",
        },
        {
            "id": "TS_MEAN_20",
            "name": "TS Mean(20)",
            "formula": "ts_mean(close,20)",
            "category": "Price",
            "description": "20日时序均值",
        },
        {
            "id": "TS_MEAN_60",
            "name": "TS Mean(60)",
            "formula": "ts_mean(close,60)",
            "category": "Price",
            "description": "60日时序均值",
        },
        {
            "id": "TS_STD_5",
            "name": "TS Std(5)",
            "formula": "ts_std(close,5)",
            "category": "Volatility",
            "description": "5日时序标准差",
        },
        {
            "id": "TS_STD_20",
            "name": "TS Std(20)",
            "formula": "ts_std(close,20)",
            "category": "Volatility",
            "description": "20日时序标准差",
        },
        {
            "id": "TS_SUM_VOL_5",
            "name": "TS Sum Volume(5)",
            "formula": "ts_sum(volume,5)",
            "category": "Volume",
            "description": "5日成交量累计",
        },
        {
            "id": "TS_SUM_VOL_20",
            "name": "TS Sum Volume(20)",
            "formula": "ts_sum(volume,20)",
            "category": "Volume",
            "description": "20日成交量累计",
        },
        {
            "id": "MAX_HIGH_5",
            "name": "Max High(5)",
            "formula": "ts_max(high,5)",
            "category": "Price",
            "description": "5日最高价",
        },
        {
            "id": "MAX_HIGH_20",
            "name": "Max High(20)",
            "formula": "ts_max(high,20)",
            "category": "Price",
            "description": "20日最高价",
        },
        {
            "id": "MIN_LOW_5",
            "name": "Min Low(5)",
            "formula": "ts_min(low,5)",
            "category": "Price",
            "description": "5日最低价",
        },
        {
            "id": "MIN_LOW_20",
            "name": "Min Low(20)",
            "formula": "ts_min(low,20)",
            "category": "Price",
            "description": "20日最低价",
        },
        {
            "id": "CLOSE_MOM_5",
            "name": "Close Mom(5)",
            "formula": "close / ts_mean(close,5) - 1",
            "category": "Momentum",
            "description": "5日收盘动量",
        },
        {
            "id": "CLOSE_MOM_10",
            "name": "Close Mom(10)",
            "formula": "close / ts_mean(close,10) - 1",
            "category": "Momentum",
            "description": "10日收盘动量",
        },
        {
            "id": "CLOSE_MOM_20",
            "name": "Close Mom(20)",
            "formula": "close / ts_mean(close,20) - 1",
            "category": "Momentum",
            "description": "20日收盘动量",
        },
        {
            "id": "CLOSE_MOM_60",
            "name": "Close Mom(60)",
            "formula": "close / ts_mean(close,60) - 1",
            "category": "Momentum",
            "description": "60日收盘动量",
        },
        {
            "id": "HI_LO_RANGE_5",
            "name": "Hi-Lo Range(5)",
            "formula": "(ts_max(high,5) - ts_min(low,5)) / close",
            "category": "Price",
            "description": "5日振幅",
        },
        {
            "id": "HI_LO_RANGE_20",
            "name": "Hi-Lo Range(20)",
            "formula": "(ts_max(high,20) - ts_min(low,20)) / close",
            "category": "Price",
            "description": "20日振幅",
        },
        {
            "id": "VWAP_RATIO",
            "name": "VWAP Ratio",
            "formula": "close / vwap - 1",
            "category": "Technical",
            "description": "收盘/VWAP 偏离",
        },
        {
            "id": "VOLUME_MEAN_RATIO_5",
            "name": "Volume/Mean(5)",
            "formula": "volume / ts_mean(volume,5)",
            "category": "Volume",
            "description": "5日量比",
        },
        {
            "id": "VOLUME_MEAN_RATIO_20",
            "name": "Volume/Mean(20)",
            "formula": "volume / ts_mean(volume,20)",
            "category": "Volume",
            "description": "20日量比",
        },
        {
            "id": "AMOUNT_MEAN_RATIO_5",
            "name": "Amount/Mean(5)",
            "formula": "amount / ts_mean(amount,5)",
            "category": "Volume",
            "description": "5日成交额比",
        },
        {
            "id": "AMOUNT_MEAN_RATIO_20",
            "name": "Amount/Mean(20)",
            "formula": "amount / ts_mean(amount,20)",
            "category": "Volume",
            "description": "20日成交额比",
        },
        {
            "id": "TS_VWAP_MEAN_5",
            "name": "TS VWAP Mean(5)",
            "formula": "ts_mean(vwap,5) / close - 1",
            "category": "Technical",
            "description": "5日VWAP/收盘偏离",
        },
        {
            "id": "TS_VWAP_MEAN_20",
            "name": "TS VWAP Mean(20)",
            "formula": "ts_mean(vwap,20) / close - 1",
            "category": "Technical",
            "description": "20日VWAP/收盘偏离",
        },
        {
            "id": "RET_5",
            "name": "Return(5)",
            "formula": "close / (close@t-5) - 1",
            "category": "Momentum",
            "description": "5日收益率",
        },
        {
            "id": "RET_10",
            "name": "Return(10)",
            "formula": "close / (close@t-10) - 1",
            "category": "Momentum",
            "description": "10日收益率",
        },
        {
            "id": "RET_20",
            "name": "Return(20)",
            "formula": "close / (close@t-20) - 1",
            "category": "Momentum",
            "description": "20日收益率",
        },
        {
            "id": "RET_60",
            "name": "Return(60)",
            "formula": "close / (close@t-60) - 1",
            "category": "Momentum",
            "description": "60日收益率",
        },
        {
            "id": "ADVANCE_DECLINE_5",
            "name": "Advance/Decline(5)",
            "formula": "ts_sum(close>close@t-1,5) / 5",
            "category": "Technical",
            "description": "5日涨跌比",
        },
        {
            "id": "ADVANCE_DECLINE_20",
            "name": "Advance/Decline(20)",
            "formula": "ts_sum(close>close@t-1,20) / 20",
            "category": "Technical",
            "description": "20日涨跌比",
        },
        {
            "id": "SHARPE_PROXY_20",
            "name": "Sharpe Proxy(20)",
            "formula": "ts_mean(close/close@t-1-1,20) / ts_std(close/close@t-1-1,20)",
            "category": "Risk",
            "description": "20日Sharpe代理",
        },
        {
            "id": "SKEWNESS_20",
            "name": "Skewness(20)",
            "formula": "ts_mean((close-ts_mean(close,20))^3,20) / (ts_std(close,20)^3)",
            "category": "Risk",
            "description": "20日偏度",
        },
        {
            "id": "KURTOSIS_20",
            "name": "Kurtosis(20)",
            "formula": "ts_mean((close-ts_mean(close,20))^4,20) / (ts_std(close,20)^4)",
            "category": "Risk",
            "description": "20日峰度",
        },
        {
            "id": "CORR_VOL_PRICE_20",
            "name": "Corr(Vol,Price)(20)",
            "formula": "corr(volume, close, 20)",
            "category": "Volume",
            "description": "20日量价相关",
        },
        {
            "id": "TS_RANK_5",
            "name": "TS Rank(5)",
            "formula": "rank(close/ts_mean(close,5))",
            "category": "Cross-Section",
            "description": "5日动量截面排名",
        },
        {
            "id": "TS_RANK_20",
            "name": "TS Rank(20)",
            "formula": "rank(close/ts_mean(close,20))",
            "category": "Cross-Section",
            "description": "20日动量截面排名",
        },
        {
            "id": "DECAY_HL_5",
            "name": "Decay HL(5)",
            "formula": "ts_mean(close,5,decay=0.5)",
            "category": "Technical",
            "description": "半衰期5日加权均值",
        },
        {
            "id": "DECAY_HL_20",
            "name": "Decay HL(20)",
            "formula": "ts_mean(close,20,decay=0.5)",
            "category": "Technical",
            "description": "半衰期20日加权均值",
        },
        {
            "id": "RSI_VOL_5",
            "name": "RSI Volume(5)",
            "formula": "ts_mean(volume,5) / ts_std(volume,5)",
            "category": "Volume",
            "description": "5日成交量RSI",
        },
        {
            "id": "BAR_UP_VOL_5",
            "name": "Bar Up Volume(5)",
            "formula": "ts_sum((close>open)*volume,5) / ts_sum(volume,5)",
            "category": "Volume",
            "description": "5日阳线成交量占比",
        },
        {
            "id": "BAR_UP_VOL_20",
            "name": "Bar Up Volume(20)",
            "formula": "ts_sum((close>open)*volume,20) / ts_sum(volume,20)",
            "category": "Volume",
            "description": "20日阳线成交量占比",
        },
        {
            "id": "CLOSE_POSITION",
            "name": "Close Position",
            "formula": "(close - ts_min(low,20)) / (ts_max(high,20) - ts_min(low,20))",
            "category": "Price",
            "description": "收盘在20日区间的位置",
        },
        {
            "id": "MOM_VOL_PROD",
            "name": "Mom*Vol Product",
            "formula": "(close/ts_mean(close,20)-1) * (volume/ts_mean(volume,20)-1)",
            "category": "Volume",
            "description": "动量量比乘积",
        },
    ],
}

_EXPRESSION_TEMPLATES: list[dict[str, str]] = [
    {
        "label": "动量因子",
        "expression": "ts_mean(close,5) / ts_mean(close,20) - 1",
        "category": "Momentum",
        "description": "短期/中期均线比",
    },
    {
        "label": "均值回归",
        "expression": "(close - ts_mean(close,20)) / ts_std(close,20)",
        "category": "Mean Reversion",
        "description": "Z-Score 标准化",
    },
    {
        "label": "量价加权",
        "expression": "ts_mean(close*volume,10) / ts_mean(volume,10)",
        "category": "Volume",
        "description": "VWAP 加权均价",
    },
    {
        "label": "RSI 类",
        "expression": "rank(close) - rank(volume)",
        "category": "Technical",
        "description": "价量排名差",
    },
    {
        "label": "多周期动量",
        "expression": "ts_mean(close,5) / ts_mean(close,60) - 1",
        "category": "Momentum",
        "description": "短/长周期动量比",
    },
    {
        "label": "波动率调整",
        "expression": "ts_mean(close,5) / ts_std(close,20)",
        "category": "Risk",
        "description": "风险调整收益",
    },
    {
        "label": "截面排名",
        "expression": "rank(ts_mean(close,5))",
        "category": "Cross-Section",
        "description": "截面因子排名",
    },
    {
        "label": "趋势跟踪",
        "expression": "ts_mean(close,10) / ts_mean(close,30)",
        "category": "Trend",
        "description": "均线趋势比",
    },
    {
        "label": "量价背离",
        "expression": "corr(close, volume, 20)",
        "category": "Volume",
        "description": "量价相关系数",
    },
    {
        "label": "布林带宽度",
        "expression": "(ts_max(high,20) - ts_min(low,20)) / ts_mean(close,20)",
        "category": "Volatility",
        "description": "带宽归一化",
    },
]

_alpha_config_store: dict[str, Any] = {
    "factor_set": "alpha158",
    "selected_factors": [],
    "include_market": True,
    "decay_half_life": 10,
}


@factor_router.get(
    "/api/factors/alpha-config",
    summary="获取 Alpha 因子集配置",
    response_model=FactorAlphaConfigOut,
)
async def get_alpha_config(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """读取 Alpha 因子集配置。

    J4-26 (2026-09-22): 配置仅存进程内存 dict —— **易失存储**, PUT 保存后进程
    重启即丢。响应显式携带 ``ephemeral: true`` 标注 (消费方不得把本端点当
    持久配置源); 引入落盘持久化为后续立项, 此处只做契约显式化。
    """
    return {"success": True, "ephemeral": True, "data": dict(_alpha_config_store)}


@factor_router.put(
    "/api/factors/alpha-config",
    summary="保存 Alpha 因子集配置",
    response_model=FactorAlphaConfigOut,
)
async def put_alpha_config(
    req: Request,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    """保存 Alpha 因子集配置 (仅进程内存, 重启即丢 —— 见 GET 侧 J4-26 说明)。"""
    global _alpha_config_store
    body = await _json_body(req)
    factor_set = body.get("factor_set", "alpha158")
    if factor_set not in ("alpha158", "alpha360"):
        raise HTTPException(status_code=400, detail="factor_set must be alpha158 or alpha360")
    # B5b-04 (2026-10-24): 入参校验 —— 此前三个字段原样入库，非法值要么落库静默
    # 失效（未知因子 id），要么 PUT 成功但响应渲染 500（ResponseValidationError），
    # 均无 400 语义。
    _allowed_ids = {f["id"] for f in _ALPHA_FACTOR_LIBRARY.get(factor_set, [])}
    _selected = body.get("selected_factors", [])
    if not isinstance(_selected, list) or not all(isinstance(x, str) for x in _selected):
        raise HTTPException(status_code=400, detail="selected_factors must be a list of strings")
    _unknown = [x for x in _selected if x not in _allowed_ids]
    if _unknown:
        raise HTTPException(
            status_code=400,
            detail=f"selected_factors not in {factor_set}: {', '.join(_unknown[:5])}",
        )
    _include_market = body.get("include_market", True)
    if not isinstance(_include_market, bool):
        raise HTTPException(status_code=400, detail="include_market must be a boolean")
    _half_life = body.get("decay_half_life", 10)
    if (
        isinstance(_half_life, bool)
        or not isinstance(_half_life, int)
        or not 1 <= _half_life <= 365
    ):
        raise HTTPException(
            status_code=400, detail="decay_half_life must be an integer in [1, 365]"
        )
    _alpha_config_store = {
        "factor_set": factor_set,
        "selected_factors": body.get("selected_factors", []),
        "include_market": body.get("include_market", True),
        "decay_half_life": body.get("decay_half_life", 10),
    }
    write_audit_log(
        "ALPHA_CONFIG_UPDATE",
        {
            "factor_set": factor_set,
            "selected_count": len(_alpha_config_store["selected_factors"]),
            "operator": user.username,
        },
    )
    return {"success": True, "ephemeral": True, "data": dict(_alpha_config_store)}


@factor_router.get(
    "/api/factors/alpha-factors",
    summary="获取 Alpha 因子列表",
    response_model=FactorAlphaFactorsOut,
)
async def get_alpha_factors(
    set: str = Query("alpha158", description="因子集: alpha158 或 alpha360"),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    library = _ALPHA_FACTOR_LIBRARY.get(set, [])
    return {
        "success": True,
        "data": {
            "set": set,
            "factors": library,
            "total": len(library),
        },
    }


@factor_router.get(
    "/api/factors/templates", summary="获取表达式模板", response_model=FactorTemplatesOut
)
async def get_factor_templates(
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    return {
        "success": True,
        "data": _EXPRESSION_TEMPLATES,
        "count": len(_EXPRESSION_TEMPLATES),
    }


def _compute_factor(expression: str) -> dict[str, Any]:
    """K1-001: compute 重计算体 —— 在 factor-research 线程池内执行。"""
    import sys

    if _PYTHON_PATH not in sys.path:
        sys.path.insert(0, _PYTHON_PATH)

    from my_trader_pkg.research.factor_expression import inspect_expr

    expr_info = inspect_expr(expression)

    fv, _close_panel = _load_eval_panel(expression, _SIGNAL_DATA_START, _SIGNAL_DATA_END)
    valid_mask = ~fv.isna().all(axis=1)
    valid_result = fv[valid_mask]

    n_factors = 1
    n_instruments = int(valid_result.shape[1]) if valid_result.ndim > 1 else 0
    dates = valid_result.index.tolist() if len(valid_result) > 0 else []

    # J4-11 (2026-09-22): abs(hash(expression)) 受 PYTHONHASHSEED 盐化, 跨进程
    # 不可复现 (每次重启同表达式得到不同 factor_id)。改 sha256 截断 8 位十六进制,
    # 进程间稳定。**注意**: 与旧盐化 id 不可比 —— 旧 id 本身就无稳定性可言
    # (每次重启即变), 不存在依赖旧值的持久化可比面, 无需迁移映射。
    factor_id = f"custom_{hashlib.sha256(expression.encode('utf-8')).hexdigest()[:8]}"

    return {
        "success": True,
        "data": {
            "factor_id": factor_id,
            "n_factors": n_factors,
            "n_instruments": n_instruments,
            "date_range": {
                "start": str(dates[0]) if dates else None,
                "end": str(dates[-1]) if dates else None,
            },
            "expression": expression,
            "variables": expr_info.variables,
            "functions": expr_info.functions,
            "node_count": expr_info.node_count,
        },
    }


@factor_router.post("/api/factors/compute", summary="触发因子计算", response_model=FactorComputeOut)
async def compute_factor(
    req: Request,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    import sys

    body = await _json_body(req)
    expression = body.get("expression", "")
    # B5b-07 (2026-10-24): config 当前未实现消费 —— 静默丢弃会造成「接受但未生效」
    # 的契约漂移, 显式告警留痕（实现前不拒收, 保持前端兼容）。
    _config = body.get("config")
    if _config:
        _config_keys = sorted(_config) if isinstance(_config, dict) else type(_config).__name__
        logger.warning("compute_factor: config 参数暂未实现, 已忽略 (keys=%s)", _config_keys)

    if not expression:
        raise HTTPException(status_code=400, detail="expression is required")

    if _PYTHON_PATH not in sys.path:
        sys.path.insert(0, _PYTHON_PATH)

    from my_trader_pkg.research.factor_expression import ExpressionParseError

    try:
        return await _run_in_research_executor(_compute_factor, expression)
    except ExpressionParseError as e:
        return {"success": False, "error": f"表达式解析错误: {e}", "data": None}
    except Exception as e:
        logger.warning(f"compute_factor failed: {e}")
        return {"success": False, "error": _PUBLIC_INTERNAL_ERROR, "data": None}


# catch-all 路径参数路由必须放文件末尾注册,否则会遮蔽 rolling-ic /
# ic-distribution / search / parse 等具体子路径(api-contract 门禁)。
@factor_router.get("/api/factors/{factor_id}", summary="因子详情", response_model=FactorDetailOut)
async def factor_detail(
    factor_id: str,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    try:

        def _load_factor_detail() -> tuple[dict[str, Any] | None, Any, Any]:
            store = _get_store()
            factor_value = store.get_factor(factor_id)
            if factor_value is None:
                return None, None, None
            return factor_value, store.get_metrics(factor_id), store.get_snapshots(factor_id)

        factor, metrics, snapshots = await _run_in_research_executor(_load_factor_detail)
        if factor is None:
            raise HTTPException(status_code=404, detail=f"factor {factor_id} not found")
        return {
            "success": True,
            "data": {
                "factor": factor,
                "metrics": metrics,
                "snapshots": snapshots,
            },
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.warning(f"factor_detail failed: {e}")
        raise HTTPException(status_code=500, detail=_PUBLIC_INTERNAL_ERROR) from e
