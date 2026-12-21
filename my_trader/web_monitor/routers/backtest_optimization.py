"""回测参数优化 (Walk-forward / Grid)。"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import time
import uuid
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

try:
    from my_trader_pkg.adapters.walk_forward_core import IS_OOS_RATIO_MAX, IS_OOS_RATIO_MIN
    from my_trader_pkg.ipc import messages as ipc_msgs
    from my_trader_pkg.engine.persistence import (
        BacktestAsyncTaskStateRepo,
        BacktestJobRepo,
    )

    from ..audit_log import write_audit_log
    from ..auth import User, get_current_user, require_admin
    from ..ipc_bridge import COMMAND_TIMEOUT_SEC, get_bridge
    from .backtest_common import (
        _A_STOCK_SYMBOL_RE,
        _DATE_RE,
        _GRID_JOBS_MAX,
        _GRID_TIMEOUT_SEC,
        _STRATEGY_ID_RE,
        _SUPPORTED_ADVANCED_RUN,
        _VALID_DATA_TYPE,
        _VALID_DIRECT_METRIC_KEYS,
        _VALID_OPTUNA_PRUNERS,
        _VALID_OPTUNA_SAMPLERS,
        _WF_JOBS_MAX,
        _WF_TIMEOUT_SEC,
        _XT_PERIODS_WIRE,
        _check_job_owner_async,
        _evict_lru_keep_active,
        _expand_grid,
        _filter_jobs_by_owner,
        _grid_jobs,
        _grid_semaphore,
        _grid_tasks,
        _parse_float_field,
        _parse_int_field,
        _reject_unwired_advanced_options,
        _strip_empty_string_params,
        _validate_fill_model,
        _validate_extra_venues,
        _validate_json_body,
        _validate_latency_model,
        _validate_sizing,
        _validate_venue_config,
        validate_conditional_orders,
        _walkforward_jobs,
        _walkforward_tasks,
        _ws_manager,
        logger,
    )

except ImportError:
    from my_trader_pkg.adapters.walk_forward_core import IS_OOS_RATIO_MAX, IS_OOS_RATIO_MIN
    from my_trader_pkg.engine.persistence import (
        BacktestAsyncTaskStateRepo,
        BacktestJobRepo,
    )

    from web_monitor.audit_log import write_audit_log
    from web_monitor.auth import User, get_current_user, require_admin
    from web_monitor.routers.backtest_common import (
        _A_STOCK_SYMBOL_RE,
        _DATE_RE,
        _GRID_JOBS_MAX,
        _GRID_TIMEOUT_SEC,
        _STRATEGY_ID_RE,
        _SUPPORTED_ADVANCED_RUN,
        _VALID_DATA_TYPE,
        _VALID_DIRECT_METRIC_KEYS,
        _VALID_OPTUNA_PRUNERS,
        _VALID_OPTUNA_SAMPLERS,
        _WF_JOBS_MAX,
        _WF_TIMEOUT_SEC,
        _XT_PERIODS_WIRE,
        _check_job_owner_async,
        _evict_lru_keep_active,
        _expand_grid,
        _filter_jobs_by_owner,
        _grid_jobs,
        _grid_semaphore,
        _grid_tasks,
        _parse_float_field,
        _parse_int_field,
        _reject_unwired_advanced_options,
        _strip_empty_string_params,
        _validate_fill_model,
        _validate_extra_venues,
        _validate_json_body,
        _validate_latency_model,
        _validate_sizing,
        _validate_venue_config,
        validate_conditional_orders,
        _walkforward_jobs,
        _walkforward_tasks,
        _ws_manager,
        logger,
    )

logger = logging.getLogger(__name__)

from web_monitor.public_error import public_error_text
from my_trader_pkg.env_utils import env_str
from my_trader_pkg.research.runtime_context import CoreLedgerRuntimeContext, RuntimeContextError

backtest_optimization_router = APIRouter(tags=["backtest_optimization"])

_QUALITY_CONTEXT_KEYS = frozenset(
    {"quality_evidence_ref", "platform_run_id", "quality_receipt_id", "bridge"}
)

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

_PROJECT_ROOT_ANCHOR = Path(__file__).resolve().parents[2]


def _runtime_context_allowed_roots() -> tuple[Path, ...]:
    """返回 Web WF 可引用的 CoreLedger 根目录。"""

    roots = [_PROJECT_ROOT_ANCHOR.resolve()]
    configured = env_str("MT_CORE_LEDGER_PATH", "").strip()
    if configured:
        configured_path = Path(configured).expanduser()
        if not configured_path.is_absolute():
            raise HTTPException(status_code=400, detail="MT_CORE_LEDGER_PATH must be absolute")
        roots.append(configured_path.resolve())
    return tuple(roots)


def _parse_runtime_context_descriptor(body: Mapping[str, Any]) -> dict[str, Any] | None:
    """校验 Web WF 的真实 CoreLedger provider descriptor。"""

    raw = body.get("runtime_context")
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
        for key in ("quality_evidence_id", "evidence_run_id", "run_id")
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
            raw["ledger_path"], allowed_roots=_runtime_context_allowed_roots()
        )
    except RuntimeContextError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return dict(raw)


def _run_walkforward_with_runtime_context(descriptor: Mapping[str, Any], **kwargs: Any) -> Any:
    """在线程内打开/校验/关闭 owned CoreLedger，避免跨线程共享 SQLite 连接。"""

    from my_trader_pkg.adapters.hyperopt import walk_forward_optimize

    runtime_context = CoreLedgerRuntimeContext.from_descriptor(
        descriptor, allowed_roots=_runtime_context_allowed_roots()
    )
    if runtime_context is None:
        raise RuntimeContextError("runtime_context descriptor 未提供 CoreLedger")
    try:
        kwargs.pop("quality_context", None)
        kwargs["runtime_context"] = runtime_context
        return walk_forward_optimize(**kwargs)
    finally:
        runtime_context.close()


def _parse_quality_context(body: Mapping[str, Any]) -> dict[str, Any] | None:
    """读取 Web WF 调用方显式提供的质量 bridge 上下文。

    ``job_id``/``run_trace_id`` 是控制面身份，不能升级为平台运行身份；缺少
    上下文时让研究消费保持 evidence-only，完整上下文才进入 bridge。
    """

    raw = body.get("quality_context")
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise HTTPException(status_code=400, detail="quality_context must be an object")
    # ``platform_run_id`` 只有在同一请求携带真实 CoreLedger provider descriptor
    # 时才有平台事实语义。没有 descriptor 时拒绝该 mapping，避免质量桥把任意
    # 控制面输入（尤其是 job_id/run_trace_id）当成运行身份消费。
    if raw.get("platform_run_id") and body.get("runtime_context") is None:
        raise HTTPException(
            status_code=400,
            detail="quality_context.platform_run_id requires runtime_context CoreLedger provider",
        )
    missing = sorted(_QUALITY_CONTEXT_KEYS - set(raw))
    if missing:
        raise HTTPException(
            status_code=400,
            detail=f"quality_context missing fields: {', '.join(missing)}",
        )
    evidence = raw.get("quality_evidence_ref")
    if not isinstance(evidence, Mapping):
        raise HTTPException(
            status_code=400, detail="quality_context.quality_evidence_ref must be an object"
        )
    if not any(
        isinstance(evidence.get(key), str) and str(evidence[key]).strip()
        for key in ("quality_evidence_id", "evidence_run_id", "run_id")
    ):
        raise HTTPException(
            status_code=400, detail="quality_evidence_ref must contain an evidence id"
        )
    for key in ("quality_evidence_id", "evidence_run_id"):
        if key in evidence and not isinstance(evidence[key], str):
            raise HTTPException(
                status_code=400, detail=f"quality_evidence_ref.{key} must be a string"
            )
    if not isinstance(raw.get("platform_run_id"), str) or not str(raw["platform_run_id"]).strip():
        raise HTTPException(status_code=400, detail="quality_context.platform_run_id is required")
    if (
        not isinstance(raw.get("quality_receipt_id"), str)
        or not str(raw["quality_receipt_id"]).strip()
    ):
        raise HTTPException(
            status_code=400, detail="quality_context.quality_receipt_id is required"
        )
    bridge = raw.get("bridge")
    if not isinstance(bridge, (str, Mapping)):
        raise HTTPException(
            status_code=400, detail="quality_context.bridge must be a string or object"
        )
    return dict(raw)


# WS 广播 fire-and-forget 任务强引用集合 (soak 审计 2026-09-16, SOAK-3):
# Python 3.11+ 事件循环对 Task 只持弱引用, create_task 后仅挂 done_callback
# 不构成强引用, GC 可在广播完成前回收并取消任务 (广播静默丢失)。
# 仓内标准 = set + discard (ipc_bridge.py / engine_server.py 同款范式)。
_WS_BROADCAST_TASKS: set[asyncio.Task[Any]] = set()


def _spawn_ws_broadcast(coro: Any) -> None:
    """fire-and-forget WS 广播: 强引用 + 完成即弃 + 异常消化 (P3 展示性通道)."""
    loop = asyncio.get_running_loop()
    task = loop.create_task(coro)
    _WS_BROADCAST_TASKS.add(task)

    def _done(t: asyncio.Task[Any]) -> None:
        _WS_BROADCAST_TASKS.discard(t)
        if not t.cancelled():
            exc = t.exception()
            if exc is not None:
                logger.debug("ws 广播任务异常: %s", exc)

    task.add_done_callback(_done)


class _WalkforwardCancelled(Exception):
    """A-05 (2026-09-15): walkforward 协作式取消信号.

    ``task.cancel()`` 只能中断事件循环侧的 await, ``asyncio.to_thread`` 里的
    ``walk_forward_optimize`` 同步计算会继续烧完所有段; 段回调 ``_on_segment``
    在工作线程内执行, 在那里检查 ``BacktestAsyncTaskStateRepo.is_cancel_requested``
    并抛本异常, 才能让剩余段真正停止 (与 grid 逐 combo 检查点同型).
    """


def _wf_cancel_requested(job_id: str) -> bool:
    """A-05: 协作取消检查 (DB 读失败按未取消放行, 与 grid 检查点容错一致)."""
    try:
        return bool(BacktestAsyncTaskStateRepo.is_cancel_requested(job_id))
    except Exception:
        return False


class _WalkforwardAborted(Exception):
    """P2-40 (2026-10-20): 超时/失败终态后的协作中止信号.

    与用户取消 _WalkforwardCancelled 区分: 本信号只用于让 to_thread 内的
    同步寻优停止剩余段, 不写终态、不广播 —— 终态已由 _run_walkforward
    的超时/异常分支落盘, 回调不得再改写或复活 RUNNING。
    """


def _job_in_terminal_status(job: dict[str, Any]) -> bool:
    """P2-40: 判断 job 是否已进终态 (FAILED/CANCELLED).

    asyncio.wait_for 超时只会取消 await 侧, asyncio.to_thread 里的同步寻优
    线程仍在跑; 工作线程回调必须据此停止, 否则会继续把已 FAILED 的 job
    写回 RUNNING (任务生命周期缺陷, 与 D-01 写锁族不同根)。
    """
    return str(job.get("status") or "").upper() in ("FAILED", "CANCELLED")


# I1-077 (2026-08-17): grid objective 白名单 = metrics 规范键全集
# (_backtest_helpers.collect_results 写入方)。旧实现任意字符串放行,
# 非规范键在 trial 处 metrics.get(objective, 0.0) 恒取 0.0 —— 热力图全平、
# best 任意、参数重要性 totalSS=0「数据不足」的静默数据错误。
# I1-401 (2026-08-17 盲核): 原 7 元组「滥收派生键 + 漏收真键」——sortino_ratio 仅
# NT analyzer 路径条件性产出, grid 打分无
# 下行波动派生可用, 保留则条件性静默全零; calmar_ratio 是派生键 (annualized_return_pct
# / max_drawdown_pct), 打分处经 hyperopt._resolve_objective_value 派生; 反向
# annualized_return_pct/annualized_volatility_pct 等真实直接键此前被 400 误拒。
# 直接键集合收敛至 backtest_common._VALID_DIRECT_METRIC_KEYS (权威源唯一)。
_VALID_GRID_OBJECTIVES = _VALID_DIRECT_METRIC_KEYS | frozenset({"calmar_ratio"})

# I1-402 (2026-08-17 盲核): 越小越好目标集 —— best 选择按方向取极值
# (与前端 GridSearchResults.LOWER_IS_BETTER_OBJECTIVES 同口径)
_LOWER_IS_BETTER_GRID_OBJECTIVES = frozenset({"max_drawdown_pct", "annualized_volatility_pct"})


def _validate_grid_objective(raw: Any) -> str:
    """校验 grid objective ∈ metrics 规范键（空值回退 sharpe_ratio）。"""
    objective = str(raw or "sharpe_ratio").strip()
    if objective not in _VALID_GRID_OBJECTIVES:
        allowed = ", ".join(sorted(_VALID_GRID_OBJECTIVES))
        raise HTTPException(
            status_code=400,
            detail=f"Invalid objective: {objective} (allowed: {allowed})",
        )
    return objective


def _parse_data_period(raw: Any) -> str | None:
    """2.5 (2026-08-04): 可选 data_period 白名单校验 —
    与单回测路径同源 (_XT_PERIODS_WIRE = 1m/5m/15m/30m/60m/1d/1w/1M),
    None 时维持 legacy 行为.
    """
    if raw is None:
        return None
    val = str(raw).strip()
    if val not in _XT_PERIODS_WIRE:
        raise HTTPException(
            status_code=400,
            detail="data_period must be one of 1m/5m/15m/30m/60m/1d/1w/1M",
        )
    return val


def _parse_timeout_sec(raw: Any) -> int | None:
    """GAP-2 (2026-07-23): 执行超时上限（秒，可选）∈ [300, 86400].

    留空=使用模块默认 (_WF_TIMEOUT_SEC / _GRID_TIMEOUT_SEC).
    bool 不被接受为 int (避免 True 被当作 1).
    """
    if raw is None:
        return None
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise HTTPException(status_code=400, detail="timeout_sec must be a number")
    # I2-005 (2026-08-16): NaN/Inf 显式拦截 (旧实现 int(nan) → ValueError → 500)
    if not math.isfinite(float(raw)):
        raise HTTPException(status_code=400, detail="timeout_sec must be a finite number")
    val = int(raw)
    if val < 300 or val > 86400:
        raise HTTPException(status_code=400, detail="timeout_sec must be in [300, 86400]")
    return val


def _parse_concurrency(raw: Any) -> int | None:
    """GAP-2 (2026-07-23): grid 组合级并发数（可选）∈ [1, 16].

    留空=使用全局默认 (_GRID_CONCURRENCY=4).
    """
    if raw is None:
        return None
    if isinstance(raw, bool) or not isinstance(raw, (int, float)) or not float(raw).is_integer():
        raise HTTPException(status_code=400, detail="concurrency must be an integer")
    val = int(raw)
    if val < 1 or val > 16:
        raise HTTPException(status_code=400, detail="concurrency must be in [1, 16]")
    return val


# ── 响应模型（response_model_debt 清偿 2026-10-26 批 Q17）──────────────────
# 逐站按处理器真实返回键集建模；cancel 两分支（终态拒绝 / 受理）用可空字段
# 承接（**不用** response_model_exclude_none）；job 行由 runner/DB 权威产出，
# 保持 dict 原始行不复制 schema。


class WalkforwardSubmitOut(BaseModel):
    """POST /api/backtest/walkforward 响应（来源：端点字面量）。"""

    job_id: str = Field(description="新建 walkforward job id")


class GridSubmitOut(BaseModel):
    """POST /api/backtest/grid 响应（来源：端点字面量）。"""

    job_id: str = Field(description="新建 grid job id")
    total_combos: int = Field(description="参数组合总数")


class OptJobCancelOut(BaseModel):
    """POST walkforward/grid /{job_id}/cancel 响应（来源：端点两分支字面量并集）。

    终态拒绝分支无 cancelled_now/warning；受理分支无 reason。
    """

    job_id: str = Field(description="job id")
    cancelled: bool = Field(description="是否受理取消（终态任务为 false）")
    reason: str | None = Field(default=None, description="终态拒绝原因；受理分支为 null")
    cancelled_now: bool | None = Field(
        default=None, description="是否即时中断了运行中的 task；拒绝分支为 null"
    )
    warning: str | None = Field(
        default=None, description="取消将滞后生效的提示；即时中断或拒绝分支为 null"
    )


class OptJobsListOut(BaseModel):
    """GET /api/backtest/walkforward、/api/backtest/grid 响应（来源：端点字面量）。"""

    jobs: list[dict[str, Any]] = Field(description="任务行（owner 过滤后）")


@backtest_optimization_router.post("/api/backtest/walkforward", response_model=WalkforwardSubmitOut)
async def backtest_walkforward(req: Request, user: User = Depends(require_admin)) -> dict[str, Any]:
    # L-30 修复 (2026-07-21): 统一走 wire schema helper 做 JSON 解析 + dict 校验.
    # 字段级校验 (strategy_id 正则 / total_days 范围 / objective 枚举 ...) 仍保留在下方,
    # 因为它们包含业务语义 (如 is_oos_ratio 边界由 OOS 段统计意义决定).
    body = await _validate_json_body(req, endpoint_name="/api/backtest/walkforward")
    _reject_unwired_advanced_options(
        body, endpoint="/api/backtest/walkforward", supported=_SUPPORTED_ADVANCED_RUN
    )
    quality_context = _parse_quality_context(body)
    runtime_context_descriptor = _parse_runtime_context_descriptor(body)
    strategy_id = str(body.get("strategy_id") or "").strip()
    if not _STRATEGY_ID_RE.match(strategy_id):
        raise HTTPException(
            status_code=400,
            detail="strategy_id must match [a-zA-Z0-9_-]{1,64}",
        )
    symbol = str(body.get("symbol") or "").strip()
    if not _A_STOCK_SYMBOL_RE.match(symbol):
        raise HTTPException(
            status_code=400,
            detail=f"Invalid A-stock symbol (expect 600000.SH / 000001.SZ / 688001.BJ): {symbol!r}",
        )
    # H-09 审计修复: 透传 data_source 到 walk_forward_optimize, 否则所有段都走合成数据
    data_source = body.get("data_source")
    if data_source is not None:
        data_source = str(data_source)
        if not data_source or len(data_source) > 500:
            raise HTTPException(status_code=400, detail="data_source must be str (max 500 chars)")
    # I2-006 (2026-08-16): 裸 int()/float() 对非数字输入抛 500, 收敛到公共解析
    # helper (400 口径, 与 run/batch 一致).
    total_days = _parse_int_field(body, "total_days", 365, min_val=30, max_val=3650)
    n_segments = _parse_int_field(body, "n_segments", 6, min_val=2, max_val=24)
    # BUG-BT-606 (审计 2026-08-19): 边界对齐 hyperopt.walk_forward_optimize 硬校验
    # `0.3 <= is_oos_ratio <= 0.9` (引擎侧有统计意义约束: IS 段过小寻优无意义,
    # OOS 段过小验证无意义)。旧路由界 [0.1, 0.95] 宽于引擎, 越界值提交成功后
    # 任务必失败 (ValueError 在 _run_walkforward 内抛, 浪费一次提交且错误滞后)。
    # DQ-BT-501 (2026-08-19): 边界值物理接线权威常量 walk_forward_core
    # (消除 R8 DQ-BT-F701 登记的三层硬编码漂移面: 引擎/路由/前端)。
    is_oos_ratio = _parse_float_field(
        body, "is_oos_ratio", 0.7, min_val=IS_OOS_RATIO_MIN, max_val=IS_OOS_RATIO_MAX
    )
    n_trials = _parse_int_field(body, "n_trials_per_segment", 30, min_val=5, max_val=200)
    objective = str(body.get("objective") or "sharpe_ratio")
    if objective not in {"sharpe_ratio", "total_return_pct", "profit_factor", "calmar_ratio"}:
        raise HTTPException(status_code=400, detail=f"Invalid objective: {objective}")

    # MED-16 修复 (2026-07-16): walkforward 透传 venue_config + initial_capital 到
    # walk_forward_optimize, 与单回测路径 (backtest_run) 口径对齐. 此前 walkforward
    # 路由不读 venue_config, 所有段都走 NT 默认 venue, 与单回测口径不一致, 对比失效.
    venue_config = _validate_venue_config(body.get("venue_config"))
    # MED-16 (M-4 复核确认): initial_capital 透传, 此前 walk_forward_optimize 用默认 1e6.
    # I2-005/I2-006: 收敛到公共解析 helper (NaN/非数字 400).
    initial_capital = _parse_float_field(
        body, "initial_capital", 1_000_000.0, min_val=0.0, max_val=1e12
    )

    # 2.5 (2026-08-04): 寻优路径数据周期透传 (可选白名单, 与单回测同源);
    # 写入 job 并由 _run_walkforward 透传到 walk_forward_optimize → 每段试验.
    data_period = _parse_data_period(body.get("data_period"))

    # BS-5 (审计 2026-09-15): wf 撮合/延迟模型接线 —— 前端 useOptimizationController
    # 此前明确发送 fill_model/latency_model 两键, 本端点接收即弃 (与 BUG-BT-F702
    # 的 data_type 同型); grid 端点已有同口径接线 (MED-09), 此处对齐。经
    # _validate_fill_model/_validate_latency_model 白名单校验后入 job。
    fill_model = _validate_fill_model(body.get("fill_model"))
    latency_model = _validate_latency_model(body.get("latency_model"))
    conditional_orders = validate_conditional_orders(body, symbol=symbol)
    sizing_method, sizing_params = _validate_sizing(
        body.get("sizing_method"), body.get("sizing_params")
    )
    extra_venues = _validate_extra_venues(body.get("extra_venues"))

    # V2.10.3: Optuna 微调字段 - sampler / pruner / storage (持久化 study DB)
    sampler = body.get("sampler")
    if sampler is not None:
        sampler = str(sampler).upper()
        if sampler not in _VALID_OPTUNA_SAMPLERS:
            raise HTTPException(
                status_code=400,
                detail=f"Invalid sampler: {sampler} (allow {sorted(_VALID_OPTUNA_SAMPLERS)})",
            )
    pruner = body.get("pruner")
    if pruner is not None:
        pruner = str(pruner).upper()
        if pruner not in _VALID_OPTUNA_PRUNERS:
            raise HTTPException(
                status_code=400,
                detail=f"Invalid pruner: {pruner} (allow {sorted(_VALID_OPTUNA_PRUNERS)})",
            )
    storage = body.get("storage")
    if storage is not None:
        storage = str(storage)
        # M-22 审计修复: 白名单 + 路径穿越校验, 防 Optuna study DB 写到任意位置
        if not storage.startswith(("sqlite:///", "memory")) or len(storage) > 500:
            raise HTTPException(
                status_code=400, detail="storage must be sqlite:/// or memory (max 500 chars)"
            )
        if storage.startswith("sqlite:///"):
            _db_path = storage[len("sqlite:///") :]
            # I2-001 (2026-08-16): 拒绝绝对路径 (含 Windows 盘符/UNC — M-22 的
            # startswith("/","\\") 拦不住 `sqlite:///C:/x.db`) / 上级目录穿越.
            # 双语义 is_absolute 判据: 本机 Windows 下 PureWindowsPath 判盘符,
            # 云端 Linux 下 PurePosixPath 判 "/" 前缀.
            from pathlib import PurePosixPath, PureWindowsPath

            _abs = (
                PureWindowsPath(_db_path).is_absolute()
                or PurePosixPath(_db_path).is_absolute()
                # A-03 (2026-08-16): 补盘符判据 — C:x.db 盘符相对形态两 is_absolute 均 False
                # (Windows 上按当前盘 CWD 解析, 逃出预期 state 目录).
                or bool(PureWindowsPath(_db_path).drive)
            )
            if _abs or ".." in _db_path.replace("\\", "/").split("/"):
                raise HTTPException(
                    status_code=400,
                    detail="storage sqlite path must be relative, no '..' traversal",
                )

    # M-13 审计修复: 防重提交 — 已有同 (strategy_id, symbol, total_days, n_segments) 的
    # RUNNING/PENDING walkforward job 时拒绝, 避免重复 Optuna 寻优烧 CPU。
    # GAP-2 (2026-07-23): timeout_sec 执行超时上限 (可选)
    timeout_sec = _parse_timeout_sec(body.get("timeout_sec"))
    # I2-035 (2026-08-16): 防重指纹补齐 venue_config/data_period/is_oos_ratio —
    # 旧实现只比 4 字段, 同参数不同 venue/周期/OOS 比例的合法第二单被 409 误拦.
    # I1-404 (2026-08-17 盲核): 再补 objective/sampler/initial_capital ——
    # 换目标指标/采样器/资金的合法第二单仍被误拦（与 grid 指纹口径对齐）
    for _j in _walkforward_jobs.values():
        if (
            _j.get("status") in ("PENDING", "RUNNING")
            and _j.get("strategy_id") == strategy_id
            and _j.get("symbol") == symbol
            and _j.get("total_days") == total_days
            and _j.get("n_segments") == n_segments
            and _j.get("venue_config") == venue_config
            and _j.get("data_period") == data_period
            and _j.get("is_oos_ratio") == is_oos_ratio
            and _j.get("objective", "sharpe_ratio") == objective
            and _j.get("sampler") == sampler
            and _j.get("initial_capital") == initial_capital
            and _j.get("conditional_orders") == conditional_orders
            and _j.get("sizing_method") == sizing_method
            and _j.get("sizing_params") == sizing_params
            and _j.get("extra_venues") == extra_venues
        ):
            raise HTTPException(status_code=409, detail="已有相同参数的 walkforward job 正在运行")
    job_id = uuid.uuid4().hex
    now_ms = int(time.time() * 1000)
    job: dict[str, Any] = {
        "job_id": job_id,
        "operator": user.username,
        "engine": "nt",
        "kind": "walkforward",
        "strategy_id": strategy_id,
        "symbol": symbol,
        "data_source": data_source,
        "total_days": total_days,
        "n_segments": n_segments,
        "is_oos_ratio": is_oos_ratio,
        "n_trials_per_segment": n_trials,
        "objective": objective,
        "sampler": sampler,
        "pruner": pruner,
        "storage": storage,
        # MED-16 修复: venue_config / initial_capital 存入 job, _run_walkforward 透传到
        # walk_forward_optimize.
        "venue_config": venue_config,
        "initial_capital": initial_capital,
        # BS-5: 撮合/延迟模型入 job, _run_walkforward 透传寻优链路。
        "fill_model": fill_model,
        "latency_model": latency_model,
        "conditional_orders": conditional_orders,
        "sizing_method": sizing_method,
        "sizing_params": sizing_params,
        "extra_venues": extra_venues,
        # 2.5 (2026-08-04): 数据周期存入 job, 供 _run_walkforward 透传寻优链路.
        "data_period": data_period,
        "timeout_sec": timeout_sec,
        "status": "PENDING",
        "progress": 0.0,
        "created_at": now_ms,
        "segments": [],
        "quality_context": quality_context,
        "runtime_context": runtime_context_descriptor,
    }
    from my_trader_pkg.adapters.backtest_reproducibility import build_job_manifest

    job["job_manifest"] = build_job_manifest(
        job, engine="nt", semantic_mode="execution_fidelity", evidence_status="pending"
    )
    _walkforward_jobs[job_id] = job
    if len(_walkforward_jobs) > _WF_JOBS_MAX:
        # A-06 (2026-09-15): FIFO 无差别驱逐会逐出 RUNNING job 的控制面记录,
        # 收敛到「只驱逐非活跃条目」的公共 helper.
        _evict_lru_keep_active(_walkforward_jobs, _WF_JOBS_MAX, label="walkforward")
    # MED-13 修复 (2026-07-16): walkforward POST 写 DB (PENDING), 重启后不丢.
    # 旧实现仅写内存 _walkforward_jobs, web 进程重启后内存表清空, 历史 job 永远
    # 卡在"已提交但无记录"状态 (前端 404, 无法查询进度/结果).
    BacktestJobRepo.upsert_job(job)
    write_audit_log(
        "WALKFORWARD_START",
        {"job_id": job_id, "strategy_id": strategy_id, "operator": user.username},
    )

    # 异步执行：长任务，不阻塞 HTTP 请求
    # H-13 审计修复: 保存 Task 强引用防 GC; 超时由 _run_walkforward 内 wait_for 兜底
    task = asyncio.get_running_loop().create_task(_run_walkforward(job))
    _walkforward_tasks[job_id] = task
    task.add_done_callback(lambda t: _walkforward_tasks.pop(job_id, None))
    # L-39 修复 (2026-07-21): 同步写穿 task 元状态到 DB, 重启后可识别孤儿并标记 FAILED.
    with contextlib.suppress(Exception):
        BacktestAsyncTaskStateRepo.upsert(
            job_id,
            kind="walkforward",
            status="PENDING",
            progress=0.0,
            payload={"strategy_id": strategy_id, "symbol": symbol},
        )
    return {"job_id": job_id}


async def _run_walkforward(job: dict[str, Any]) -> None:
    job["status"] = "RUNNING"
    # MED-13 修复 (2026-07-16): RUNNING 状态同步 DB, 启动 hook 据此识别重启中断的 job.
    with contextlib.suppress(Exception):
        BacktestJobRepo.upsert_job(job)
    # L-39 修复 (2026-07-21): RUNNING 状态写穿 task 元状态.
    with contextlib.suppress(Exception):
        BacktestAsyncTaskStateRepo.update_status(
            job["job_id"],
            "RUNNING",
            progress=0.0,
        )
    # 关键：_on_segment 由 to_thread 起的工作线程调用，那里没有事件循环，
    # 旧实现 asyncio.get_event_loop() 在 Python 3.12 会抛 RuntimeError，
    # 被外层 except: pass 吞掉，前端永远看不到 walk-forward 进度。
    # 在主协程里捕获 running loop，闭包传入工作线程。
    main_loop = asyncio.get_running_loop()

    def _on_segment(seg: dict[str, Any]) -> None:
        # P2-40 (2026-10-20): 超时/失败终态后协作中止剩余段 —— wait_for 只取消
        # await 侧, 工作线程仍会回调; 若不先查终态, 会把已 FAILED 的 job
        # 继续累加进度并把 task 元状态复活成 RUNNING。终态检查必须先于
        # 用户取消标记: 用户取消的 job 由取消端点预标记 CANCELLED 并置标记,
        # 仍走下方 _WalkforwardCancelled 分支收尾。
        if str(job.get("status") or "").upper() == "FAILED":
            raise _WalkforwardAborted(str(job["job_id"]))
        # A-05 (2026-09-15): 段边界协作取消检查点 —— task.cancel() 无法中断
        # to_thread 内的同步寻优, 只有在这里抛出才能让剩余段停止. 必须先于
        # 进度累计/广播执行 (取消后不再产出新进度事件).
        if _wf_cancel_requested(str(job["job_id"])):
            raise _WalkforwardCancelled(str(job["job_id"]))
        # P2-42/C1 (2026-10-20): 上面的取消查询是跨进程 DB 读, 期间超时/失败
        # 分支可能已把 job 置 FAILED; 检查与 RUNNING 写入非原子, 故写段/进度
        # 前再复核一次终态。持久化层 update_status 另有"终态不可降级"守卫兜底。
        if str(job.get("status") or "").upper() == "FAILED":
            raise _WalkforwardAborted(str(job["job_id"]))
        # 累加段进度
        job["segments"].append(seg)
        n = int(job["n_segments"])
        job["progress"] = min(1.0, len(job["segments"]) / n)
        # L-39 修复 (2026-07-21): 进度写穿 task 元状态 (供重启识别孤儿).
        with contextlib.suppress(Exception):
            BacktestAsyncTaskStateRepo.update_status(
                job["job_id"],
                "RUNNING",
                progress=float(job["progress"]),
            )
        # P2-20260522-09 FIX: 旧实现把 call_soon_threadsafe 包在 if bridge is not None
        # 内, 但广播只走 _ws_manager, 与 IPC 桥无关. 本地模式 (get_bridge()=None,
        # 见 app.py 的 init_bridge 失败 / MT_IPC_DISABLED 分支) 下广播被静默吞掉,
        # 与姊妹功能 _run_grid_search 的广播判据 `if _ws_manager is not None` 不一致.
        # _broadcast_walkforward_progress 自身已守卫 _ws_manager, 这里直接调度即可.
        with contextlib.suppress(Exception):
            main_loop.call_soon_threadsafe(
                lambda: _broadcast_walkforward_progress(job, seg),
            )

    try:
        from my_trader_pkg.adapters.hyperopt import walk_forward_optimize

        # V2.10.3 → BUG-BT-504 (2026-08-19, BT-BE-5 增量复核): sampler/pruner
        # 改为 walk_forward_optimize 显式传参逐段下传 —— 不再依赖模块级
        # set_runtime_optuna_config 全局（并发 wf job 下 last-set-wins 互踩，
        # 且 set 后无复位会泄漏到后续非 wf 优化调用）。

        # H-13 审计修复: wait_for 超时兜底防永久 RUNNING; H-09 透传 data_source;
        # GAP-2 (2026-07-23): timeout_sec 覆盖默认超时上限.
        _wf_timeout = job.get("timeout_sec") or _WF_TIMEOUT_SEC
        optimize_fn: Any = walk_forward_optimize
        if job.get("runtime_context") is not None:
            descriptor = job["runtime_context"]

            def optimize_fn(**kwargs: Any) -> Any:
                return _run_walkforward_with_runtime_context(descriptor, **kwargs)

        result = await asyncio.wait_for(
            asyncio.to_thread(
                optimize_fn,
                run_id=job["job_id"],
                strategy_id=job["strategy_id"],
                symbol=job["symbol"],
                total_days=int(job["total_days"]),
                n_segments=int(job["n_segments"]),
                is_oos_ratio=float(job["is_oos_ratio"]),
                n_trials_per_segment=int(job["n_trials_per_segment"]),
                objective=str(job["objective"]),
                progress_cb=_on_segment,
                data_source=job.get("data_source"),
                initial_capital=float(job.get("initial_capital") or 1_000_000.0),
                venue_config=job.get("venue_config") or {},
                # BS-5: 撮合/延迟模型透传到 walk_forward_optimize (此前接收即弃)。
                fill_model=job.get("fill_model"),
                latency_model=job.get("latency_model"),
                conditional_orders=job.get("conditional_orders"),
                sizing_method=job.get("sizing_method"),
                sizing_params=job.get("sizing_params"),
                extra_venues=job.get("extra_venues"),
                # 2.5 (2026-08-04): 数据周期透传寻优链路 (None 时维持 legacy).
                data_period=job.get("data_period"),
                # Web walk-forward 固定 evidence-only：不带 provider 时不向
                # walk_forward_optimize 传裸质量 mapping，避免控制面 ID 变成平台事实。
                quality_context=None,
                # BUG-BT-504: sampler/pruner 显式下传（替代全局 set）
                sampler=job.get("sampler"),
                pruner=job.get("pruner"),
            ),
            timeout=_wf_timeout,
        )
        # W-FFIX (2026-11-03) 返回合同钉死: walk_forward_optimize 正常返回必须携带
        # job_manifest 封套 —— 真实实现经 attach_aggregate_manifest 恒定附加，存储
        # 边界 upsert_result 同样强制校验。缺封套的结果不可作为 DONE 证据落盘：
        # fail-closed 抛错走 FAILED（原文进日志），不降级为成功，也不替上游补造
        # manifest。旧实现 ``result["job_manifest"]`` 裸取 KeyError，终态同为 FAILED
        # 但错误信息不可辨识。
        result_manifest = result.get("job_manifest")
        if not isinstance(result_manifest, dict):
            raise ValueError(
                "walk_forward_optimize 返回缺少 job_manifest 封套 (违反返回合同, "
                f"job_id={job['job_id']})"
            )
        job.update(
            {
                "status": "DONE",
                "progress": 1.0,
                "result": result,
                "job_manifest": result_manifest,
                "finished_at": int(time.time() * 1000),
            }
        )
        # MED-13 修复 (2026-07-16): Task 完成/失败时同步 DB, 重启后可查最终状态与结果.
        with contextlib.suppress(Exception):
            BacktestJobRepo.upsert_job(job)
            BacktestJobRepo.upsert_result(job["job_id"], result)
        # L-39 修复 (2026-07-21): DONE 状态写穿 task 元状态 (清理非终态记录).
        with contextlib.suppress(Exception):
            BacktestAsyncTaskStateRepo.update_status(
                job["job_id"],
                "DONE",
                progress=1.0,
            )
        # 后端巡检修复 (2026-08-08): DONE 终态必须经 progress 通道广播 ——
        # 前端 websocket.ts 只处理 walkforward_progress/grid_progress 两类
        # (终态 toast 依赖 data.status), 末段回调时 job 仍是 RUNNING,
        # 不补这条前端 store 永远停在 RUNNING 直到下次 REST 轮询.
        with contextlib.suppress(Exception):
            _broadcast_walkforward_terminal(job, "DONE")
    except _WalkforwardCancelled:
        # A-05 (2026-09-15): 段边界协作取消命中 —— 剩余段已停止, 按用户取消收尾
        # (而非 FAILED), 与取消端点预标记的内存/DB 状态收敛到同一终态.
        logger.info("walkforward %s 段边界协作取消, 剩余段未执行", job["job_id"])
        job.update(
            {
                "status": "CANCELLED",
                "error": "cancelled by user",
                "finished_at": int(time.time() * 1000),
            }
        )
        with contextlib.suppress(Exception):
            BacktestJobRepo.upsert_job(job)
        with contextlib.suppress(Exception):
            BacktestAsyncTaskStateRepo.update_status(
                job["job_id"],
                "CANCELLED",
                progress=float(job.get("progress", 0.0)),
            )
        with contextlib.suppress(Exception):
            _broadcast_walkforward_terminal(job, "CANCELLED")
    except _WalkforwardAborted:
        # P2-40: 已在终态 (超时/失败) 后协作中止剩余段 —— 不写终态/进度/广播,
        # 避免与已落盘的 FAILED 打架 (回调只负责让工作线程尽快停)。
        logger.info("walkforward %s 已在终态后协作中止剩余段", job["job_id"])
    except Exception as e:
        logger.exception(f"walkforward {job['job_id']} 失败")
        _is_timeout = isinstance(e, asyncio.TimeoutError)
        job.update(
            {
                "status": "FAILED",
                # B7b-03 (J4 batch7b): job["error"] 经 GET/list 透出给 owner/admin,
                # 异常原文（路径/栈消息）按 I2-009/I2-010 口径脱敏 —— 生产收敛
                # 固定错误码, 原文只进日志（logger.exception 已落）, 开发保留原文。
                "error": "timeout"
                if _is_timeout
                else public_error_text(str(e), fallback="walkforward_failed"),
                "finished_at": int(time.time() * 1000),
            }
        )
        # P2-42/C1: 先把 FAILED 落 job/DB 终态, 再置协作取消标记 —— 旧顺序
        # (先 cancel=1 后 DB FAILED) 会让 DB 出现 cancel=1/status=RUNNING 瞬态,
        # 也让仍阻塞在取消查询里的回调读到旧状态。持久化层另有不可降级守卫。
        with contextlib.suppress(Exception):
            BacktestJobRepo.upsert_job(job)
        with contextlib.suppress(Exception):
            BacktestAsyncTaskStateRepo.update_status(job["job_id"], "FAILED")
        # P2-40: 超时只取消 await 侧, to_thread 内同步寻优仍在跑 —— 置跨进程
        # 协作取消标记, 让工作线程在下个段回调看到并停止, 不再复活 RUNNING。
        if _is_timeout:
            with contextlib.suppress(Exception):
                BacktestAsyncTaskStateRepo.set_cancel_requested(str(job["job_id"]))
        # P2-40/B7b-02: 超时/异常失败补审计 (此前只落本地日志, 不可取证).
        write_audit_log(
            "WALKFORWARD_FAILED",
            {
                "job_id": job["job_id"],
                "strategy_id": job.get("strategy_id"),
                "operator": job.get("operator"),
                "timed_out": _is_timeout,
                "error": "timeout" if _is_timeout else type(e).__name__,
                "progress": job.get("progress", 0.0),
                "n_segments": job.get("n_segments"),
            },
            success=False,
        )
        # M-15 审计修复: 失败时广播 WS, 让前端立即感知, 不再静默只落本地
        with contextlib.suppress(Exception):
            _broadcast_walkforward_failure(job)


def _broadcast_walkforward_progress(job: dict[str, Any], seg: dict[str, Any]) -> None:
    if _ws_manager is not None:
        try:
            _spawn_ws_broadcast(
                _ws_manager.broadcast_to_topic(
                    "backtest.walkforward",
                    {
                        "type": "walkforward_progress",
                        "data": {
                            "job_id": job.get("job_id", ""),
                            "segment": seg,
                            "status": job.get("status", "RUNNING"),
                            "progress": job.get("progress", 0),
                        },
                    },
                )
            )
        except RuntimeError:
            return


def _broadcast_walkforward_terminal(job: dict[str, Any], status: str) -> None:
    """终态统一经 walkforward_progress 通道广播 (前端唯一处理的 WF 消息类型).

    后端巡检修复 (2026-08-08): 此前 DONE 不广播、FAILED/CANCELLED 走
    walkforward_failed/walkforward_cancelled 类型, 前端 websocket.ts 无对应
    case (落 default 仅 devWarn), 终态 toast 与 store 更新全部失效。
    data 形状对齐前端 handler: {job_id, segment?, status?, progress?}。
    """
    if _ws_manager is None:
        return
    try:
        _spawn_ws_broadcast(
            _ws_manager.broadcast_to_topic(
                "backtest.walkforward",
                {
                    "type": "walkforward_progress",
                    "data": {
                        "job_id": job.get("job_id", ""),
                        "segment": None,
                        "status": status,
                        "progress": job.get("progress", 0),
                    },
                },
            )
        )
    except RuntimeError:
        return


def _broadcast_walkforward_failure(job: dict[str, Any]) -> None:
    """M-15 审计修复: walkforward 失败时广播 WS, 让前端立即感知 (不再静默只落本地).

    后端巡检修复 (2026-08-08): 失败事件由 walkforward_failed 改为
    walkforward_progress(status=FAILED) —— 前端只处理后者; data 带 error
    便于前端后续展示失败原因 (handler 忽略未知字段, 向后兼容)。
    """
    if _ws_manager is None:
        return
    try:
        _spawn_ws_broadcast(
            _ws_manager.broadcast_to_topic(
                "backtest.walkforward",
                {
                    "type": "walkforward_progress",
                    "data": {
                        "job_id": job.get("job_id", ""),
                        "segment": None,
                        "status": "FAILED",
                        "error": job.get("error", ""),
                        "progress": job.get("progress", 0),
                    },
                },
            )
        )
    except RuntimeError:
        return


@backtest_optimization_router.get(
    "/api/backtest/walkforward/{job_id}", response_model=dict[str, Any]
)
async def backtest_walkforward_get(
    job_id: str, user: User = Depends(get_current_user)
) -> dict[str, Any]:
    job = _walkforward_jobs.get(job_id)
    if job is None:
        # I2-002 (2026-08-16): DB fallback — 重启/LRU 淘汰后 DONE 历史仍可读
        # (旧实现内存-only, 重启后全部 walkforward 历史 404).
        try:
            _db_jobs = await asyncio.to_thread(BacktestJobRepo.load_jobs)
        except Exception as e:
            logger.warning(f"walkforward_get DB fallback 失败 ({job_id}): {e}")
            _db_jobs = {}
        job = _db_jobs.get(job_id)
        if job is None or (job.get("kind") != "walkforward" and job.get("type") != "walkforward"):
            raise HTTPException(status_code=404, detail="walkforward job not found")
    # HIGH-02 修复: 非 admin 仅能读自己提交的 walkforward job.
    await _check_job_owner_async(job_id, user)
    return job


@backtest_optimization_router.post(
    "/api/backtest/walkforward/{job_id}/cancel", response_model=OptJobCancelOut
)
async def backtest_walkforward_cancel(
    job_id: str, user: User = Depends(get_current_user)
) -> dict[str, Any]:
    """L-28 修复 (2026-07-21): walkforward job 取消端点.

    语义:
    1. 在 ``backtest_async_task_state`` 标记 cancel_requested=1 (跨进程可见).
    2. 尝试 ``task.cancel()`` 立即中断 asyncio.Task (best-effort).
    3. ``_run_walkforward`` 内 ``walk_forward_optimize`` 是同步阻塞 to_thread 调用,
       实际中断发生在当前段完成 (progress_cb 回调点) 或整体超时 (``_WF_TIMEOUT_SEC``).
       NT ``engine.run()`` 本身无法即时中断, 这里记录取消意图让前端 WS 立即感知.
    """
    job = _walkforward_jobs.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="walkforward job not found")
    # J4-13 (2026-09-22) 取消权限口径登记: wf/grid cancel 走 owner-or-admin
    # (_check_job_owner_async), 与普通回测 cancel 的 require_admin 形似双标,
    # 实际语义自洽 —— wf/grid 任务可由非 admin 提交, 取消权跟提交权走
    # (谁能建谁能撤); 普通回测创建入口本身 admin-only, 详注见
    # backtest_jobs.backtest_cancel。统一改权限属行为变更, 留待裁决。
    await _check_job_owner_async(job_id, user)
    if str(job.get("status", "")).upper() in ("DONE", "FAILED", "CANCELLED"):
        return {
            "job_id": job_id,
            "cancelled": False,
            "reason": f"job already in terminal status: {job.get('status')}",
        }
    # 1. 持久化取消意图 (跨进程可见, 重启后仍能识别)
    with contextlib.suppress(Exception):
        BacktestAsyncTaskStateRepo.set_cancel_requested(job_id)
    # 2. best-effort 立即 cancel asyncio.Task
    task = _walkforward_tasks.get(job_id)
    cancelled_now = False
    if task is not None and not task.done():
        task.cancel()
        cancelled_now = True
    # 3. 内存 job 状态预标记 (与 _run_walkforward 终态保持一致)
    job["status"] = "CANCELLED"
    job["error"] = "cancelled by user"
    job["finished_at"] = int(time.time() * 1000)
    with contextlib.suppress(Exception):
        BacktestJobRepo.upsert_job(job)
        BacktestAsyncTaskStateRepo.update_status(
            job_id, "CANCELLED", progress=job.get("progress", 0.0)
        )
    write_audit_log(
        "WALKFORWARD_CANCEL",
        {"job_id": job_id, "operator": user.username, "cancelled_now": cancelled_now},
    )
    # 4. 广播 WS 让前端立即感知 —— 后端巡检修复 (2026-08-08):
    # 由 walkforward_cancelled 改为 walkforward_progress(status=CANCELLED),
    # 前端 websocket.ts 只处理 progress 通道, 旧类型落 default 被忽略.
    if _ws_manager is not None:
        with contextlib.suppress(Exception):
            await _ws_manager.broadcast_to_topic(
                "backtest.walkforward",
                {
                    "type": "walkforward_progress",
                    "data": {
                        "job_id": job_id,
                        "segment": None,
                        "status": "CANCELLED",
                        "progress": job.get("progress", 0),
                    },
                },
            )
    return {
        "job_id": job_id,
        "cancelled": True,
        "cancelled_now": cancelled_now,
        "warning": (
            "Cancel will take effect after current segment completes" if not cancelled_now else None
        ),
    }


@backtest_optimization_router.get("/api/backtest/walkforward", response_model=OptJobsListOut)
async def backtest_walkforward_list(
    engine: str | None = None,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """列出 walkforward job.

    HIGH-02 修复: 非 admin 仅返回自己提交的 walkforward job.
    HIGH-08 修复 (2026-07-16): 可选 engine 查询参数 ('nt' / 'unknown' / 'ideal')
    过滤数据来源.
        - ``engine=nt``      : 仅返回 extras.py 走 NT BacktestEngine 的 walkforward job.
        - ``engine=unknown`` : 仅返回 manifest 缺 engine 的历史行.
        - 不传 engine: 合并内存表 + DB (DB 含历史 engine='qlib' 行的只读兼容展示).

    P0-04 (2026-11-03): ``engine=qlib`` 过滤随 qlib 回测泳道退役移除 (research_worker
    已删除, 无新增 qlib 行); DB 合并分支保留以读历史行 (含存量 engine='qlib').
    """
    # I2-002 (2026-08-16): 合并 DB 中的 walkforward job (kind/type 双字段兼容
    # NT kind=walkforward 与 qlib type=walkforward) — 重启后历史不消失。
    # P0-04 (2026-11-03): engine=qlib 过滤已随 qlib 泳道退役删除, 白名单收窄为
    # None/nt/ideal/unknown — 内存 _walkforward_jobs 仅 None/nt 合并; ideal/unknown
    # 只走 DB 历史行 (存量 engine 列值过滤), 不再产生新增 qlib 行。
    merged: dict[str, dict[str, Any]] = {}
    if engine not in (None, "nt", "ideal", "unknown"):
        raise HTTPException(status_code=400, detail="unknown engine filter")
    if engine in (None, "nt"):
        merged.update(_walkforward_jobs)
    if engine in (None, "nt", "ideal", "unknown"):
        try:
            _db_jobs = await asyncio.to_thread(BacktestJobRepo.load_jobs)
        except ValueError as exc:
            raise HTTPException(
                status_code=409, detail="backtest_manifest_invalid_or_migration_required"
            ) from exc
        except Exception:
            raise HTTPException(status_code=503, detail="backtest_job_repo_unavailable") from None
        for _jid, _j in _db_jobs.items():
            if _j.get("kind") != "walkforward" and _j.get("type") != "walkforward":
                continue
            # W-FFIX (2026-11-03): 封套缺失的存量行不再裸取 KeyError —— 引擎过滤
            # 回退到 payload 的 engine 字段（内存表快照可能含 #9960 之前的行）。
            _wf_manifest = _j.get("job_manifest")
            _eng = (
                _wf_manifest.get("engine") if isinstance(_wf_manifest, dict) else _j.get("engine")
            )
            if engine is not None and _eng != engine:
                continue
            merged.setdefault(_jid, _j)
    from .backtest_common import _validated_backtest_payload, degraded_backtest_row

    # W-FFIX (2026-11-03): 逐行校验不再让单条缺封套存量行 500 整个列表 ——
    # 校验不过的行按降级投影返回（可见但标 migration_required），不伪造封套。
    jobs: list[dict[str, Any]] = []
    for j in merged.values():
        _jid = str(j.get("job_id", ""))
        try:
            _validated_backtest_payload(j, _jid)
            jobs.append(j)
        except (ValueError, KeyError, TypeError) as exc:
            logger.warning("walkforward 列表行封套校验未过, 降级投影 (job_id=%s): %s", _jid, exc)
            jobs.append(degraded_backtest_row(j, _jid))
    return {"jobs": _filter_jobs_by_owner(jobs, user)}


@backtest_optimization_router.post("/api/backtest/grid", response_model=GridSubmitOut)
async def backtest_grid(req: Request, user: User = Depends(require_admin)) -> dict[str, Any]:
    """V2.8: 笛卡尔积参数网格搜索.

    Body 字段:
    - ``strategy_id``: 必填
    - ``symbol``: 必填
    - ``start_date`` / ``end_date``: YYYY-MM-DD
    - ``initial_capital``: 初始资金
    - ``base_parameters``: 共用基础参数 (dict, 可选)
    - ``param_grid``: {key: [v1, v2, ...]} 形式的网格 (必填, 至少 1 维)
    - ``objective``: 排序依据指标 (默认 sharpe_ratio)
    - ``venue_config`` / ``fill_model`` / ``latency_model`` / ``data_type``: 复用主回测语义

    返回 ``{job_id}``, 通过 GET /api/backtest/grid/{job_id} 拉取进度+结果.
    """
    # L-30 修复 (2026-07-21): 统一走 wire schema helper 做 JSON 解析 + dict 校验.
    body = await _validate_json_body(req, endpoint_name="/api/backtest/grid")
    _reject_unwired_advanced_options(
        body, endpoint="/api/backtest/grid", supported=_SUPPORTED_ADVANCED_RUN
    )
    strategy_id = str(body.get("strategy_id") or "").strip()
    # M-19/M-20 审计修复: strategy_id 字符集白名单 (与 walkforward 对齐)
    if not _STRATEGY_ID_RE.match(strategy_id):
        raise HTTPException(
            status_code=400,
            detail="strategy_id must match [a-zA-Z0-9_-]{1,64}",
        )
    symbol = str(body.get("symbol") or "").strip()
    # M-19 审计修复: 强制 A 股交易所后缀 (与 walkforward 对齐)
    if not _A_STOCK_SYMBOL_RE.match(symbol):
        raise HTTPException(
            status_code=400,
            detail=f"Invalid A-stock symbol (expect 600000.SH / 000001.SZ / 688001.BJ): {symbol!r}",
        )
    start_date = str(body.get("start_date") or "").strip()
    end_date = str(body.get("end_date") or "").strip()
    if start_date and not _DATE_RE.match(start_date):
        raise HTTPException(status_code=400, detail="start_date must be YYYY-MM-DD")
    if end_date and not _DATE_RE.match(end_date):
        raise HTTPException(status_code=400, detail="end_date must be YYYY-MM-DD")
    # I2-005/I2-006 (2026-08-16): 收敛到公共解析 helper (NaN/非数字 400)
    initial_capital = _parse_float_field(
        body, "initial_capital", 1_000_000.0, min_val=0.0, max_val=1e12
    )

    base_parameters = body.get("base_parameters") or {}
    if not isinstance(base_parameters, dict):
        raise HTTPException(status_code=400, detail="base_parameters must be a dict")
    # D-8 修复 (2026-08-04): 网格基础参数同样过滤向导草稿空串,
    # 与 /run 主路径口径一致 (空串绕过默认值填充会致策略校验 ValueError).
    base_parameters = _strip_empty_string_params(base_parameters)

    param_grid = body.get("param_grid")
    if not isinstance(param_grid, dict) or not param_grid:
        raise HTTPException(status_code=400, detail="param_grid must be a non-empty dict")
    for k, vs in param_grid.items():
        if not isinstance(vs, list) or not vs:
            raise HTTPException(status_code=400, detail=f"param_grid[{k}] must be a non-empty list")
        if len(vs) > 50:
            raise HTTPException(status_code=400, detail=f"param_grid[{k}] too many values (max 50)")

    # HIGH-05 修复 (2026-07-16): _expand_grid 内部已做维度数 / 总量预计算 + 抛 400,
    # 此处不再重复校验 (旧实现是先全量物化 combos 再判 len, 高维输入会 OOM).
    combos = _expand_grid(param_grid)

    objective = _validate_grid_objective(body.get("objective"))
    venue_config = _validate_venue_config(body.get("venue_config"))
    fill_model = _validate_fill_model(body.get("fill_model"))
    latency_model = _validate_latency_model(body.get("latency_model"))
    data_type = body.get("data_type")
    if data_type is not None:
        data_type = str(data_type).lower()
        if data_type not in _VALID_DATA_TYPE:
            raise HTTPException(
                status_code=400, detail=f"data_type must be one of {sorted(_VALID_DATA_TYPE)}"
            )
    # 2.5 (2026-08-04): 网格路径数据周期透传 (可选白名单, 与单回测同源);
    # 写入 job 并由 _run_one 经 BacktestConfig 透传到每个 trial.
    data_period = _parse_data_period(body.get("data_period"))
    # BUG-BT-603 (审计 2026-08-19): 网格寻优补齐 adjust_mode / fill_price_mode /
    # data_source —— MED-09 修了 venue/fill_model/latency/data_type, 2.5 修了
    # data_period, 但复权模式与成交价假设仍不透传, 寻优 trial 与单回测口径分叉
    # (主回测 front 复权 + next_open 的参数在寻优里按 none/close 选优, 结果失真)。
    adjust_mode = body.get("adjust_mode", "none")
    if adjust_mode not in {"none", "front", "back"}:
        raise HTTPException(
            status_code=400, detail="adjust_mode must be 'none', 'front', or 'back'"
        )
    fill_price_mode = body.get("fill_price_mode", "close")
    if fill_price_mode not in {"close", "next_open"}:
        raise HTTPException(
            status_code=400, detail="fill_price_mode must be 'close' or 'next_open'"
        )
    data_source = body.get("data_source")
    if data_source is not None:
        data_source = str(data_source).strip()
        if not data_source or len(data_source) > 500:
            raise HTTPException(status_code=400, detail="data_source must be str (max 500 chars)")
    conditional_orders = validate_conditional_orders(body, symbol=symbol)
    sizing_method, sizing_params = _validate_sizing(
        body.get("sizing_method"), body.get("sizing_params")
    )
    extra_venues = _validate_extra_venues(body.get("extra_venues"))

    # M-13 审计修复: 防重提交 — 已有同 (strategy_id, symbol, total_combos) 的
    # RUNNING/PENDING grid job 时拒绝, 避免重复网格扫描烧 CPU。
    # I1-404 (2026-08-17 盲核): 指纹只比 (strategy_id, symbol, total_combos) ——
    # 组合数相同但网格内容/目标/venue 不同的合法第二单被 409 误拦（WF 侧已补
    # 指纹, grid 未跟进）。纳入 param_grid 稳定序列化 + objective + venue_config。
    # GAP-2 (2026-07-23): timeout_sec / concurrency 执行控制参数 (可选)
    timeout_sec = _parse_timeout_sec(body.get("timeout_sec"))
    concurrency = _parse_concurrency(body.get("concurrency"))
    _grid_sig = json.dumps(param_grid, sort_keys=True, default=str)
    _venue_sig = json.dumps(venue_config or {}, sort_keys=True, default=str)
    for _j in _grid_jobs.values():
        if (
            _j.get("status") in ("PENDING", "RUNNING")
            and _j.get("strategy_id") == strategy_id
            and _j.get("symbol") == symbol
            and _j.get("total_combos") == len(combos)
            and _j.get("objective", "sharpe_ratio") == objective
            and json.dumps(_j.get("param_grid") or {}, sort_keys=True, default=str) == _grid_sig
            and json.dumps(_j.get("venue_config") or {}, sort_keys=True, default=str) == _venue_sig
            and _j.get("conditional_orders") == conditional_orders
            and _j.get("sizing_method") == sizing_method
            and _j.get("sizing_params") == sizing_params
            and _j.get("extra_venues") == extra_venues
        ):
            raise HTTPException(status_code=409, detail="已有相同参数的 grid job 正在运行")
    job_id = uuid.uuid4().hex
    now_ms = int(time.time() * 1000)
    job: dict[str, Any] = {
        "job_id": job_id,
        "operator": user.username,
        "engine": "nt",
        "kind": "grid",
        "strategy_id": strategy_id,
        "symbol": symbol,
        "start_date": start_date,
        "end_date": end_date,
        "initial_capital": initial_capital,
        "base_parameters": base_parameters,
        "param_grid": param_grid,
        "objective": objective,
        "venue_config": venue_config,
        "fill_model": fill_model,
        "latency_model": latency_model,
        "data_type": data_type,
        # 2.5 (2026-08-04): 数据周期存入 job, 供 _run_one 经 BacktestConfig 透传.
        "data_period": data_period,
        # BUG-BT-603: 寻优口径三字段存入 job (与单回测 /run 口径对齐).
        "adjust_mode": adjust_mode,
        "fill_price_mode": fill_price_mode,
        "data_source": data_source,
        "conditional_orders": conditional_orders,
        "sizing_method": sizing_method,
        "sizing_params": sizing_params,
        "extra_venues": extra_venues,
        "total_combos": len(combos),
        "timeout_sec": timeout_sec,
        "concurrency": concurrency,
        "completed": 0,
        "results": [],
        "best": None,
        "status": "PENDING",
        "progress": 0.0,
        "created_at": now_ms,
    }
    from my_trader_pkg.adapters.backtest_reproducibility import build_job_manifest

    job["child_run_ids"] = [uuid.uuid4().hex for _ in combos]
    job["job_manifest"] = build_job_manifest(
        job, engine="nt", semantic_mode="execution_fidelity", evidence_status="pending"
    )
    _grid_jobs[job_id] = job
    if len(_grid_jobs) > _GRID_JOBS_MAX:
        # A-06 (2026-09-15): 同 walkforward —— 只驱逐非活跃条目.
        _evict_lru_keep_active(_grid_jobs, _GRID_JOBS_MAX, label="grid")
    # MED-13 修复 (2026-07-16): grid POST 写 DB (PENDING), 重启后不丢 (与 walkforward 同理).
    BacktestJobRepo.upsert_job(job)

    write_audit_log(
        "GRID_SEARCH_START",
        {
            "job_id": job_id,
            "strategy_id": strategy_id,
            "combos": len(combos),
            "operator": user.username,
        },
    )

    # H-13 审计修复: 保存 Task 强引用防 GC; 超时由 _run_grid_search 内 wait_for 兜底
    task = asyncio.get_running_loop().create_task(_run_grid_search(job, combos))
    _grid_tasks[job_id] = task
    task.add_done_callback(lambda t: _grid_tasks.pop(job_id, None))
    # L-39 修复 (2026-07-21): 同步写穿 task 元状态到 DB, 重启后可识别孤儿并标记 FAILED.
    with contextlib.suppress(Exception):
        BacktestAsyncTaskStateRepo.upsert(
            job_id,
            kind="grid",
            status="PENDING",
            progress=0.0,
            payload={
                "strategy_id": strategy_id,
                "symbol": symbol,
                "total_combos": len(combos),
            },
        )
    return {"job_id": job_id, "total_combos": len(combos)}


def _sanitize_metrics_dict(metrics: Any) -> Any:
    """BE-15 扩展 (2026-07-17-R2): 递归把 metrics dict 中的 NaN/±inf 替换为 None.

    与 persistence._sanitize_for_json 同语义, 但独立于此处避免循环导入
    (extras.py 多处 lazy import persistence). metrics 通常是扁平 ``dict[str, float]``
    (collect_results 输出), 但允许嵌套结构 (未来扩展) — 递归处理.
    None 在前端 ComparisonView / 详情页表示"该指标无值", UI 守卫渲染为 '-'.
    """
    if isinstance(metrics, float):
        return metrics if math.isfinite(metrics) else None
    if isinstance(metrics, dict):
        return {k: _sanitize_metrics_dict(v) for k, v in metrics.items()}
    if isinstance(metrics, list):
        return [_sanitize_metrics_dict(v) for v in metrics]
    if isinstance(metrics, tuple):
        return [_sanitize_metrics_dict(v) for v in metrics]
    return metrics


# 观察项登记 (2026-08-04 回测运行时审计): grid/walkforward 目前在 Web Monitor 进程内
# 经 asyncio.to_thread 同步跑 NT BacktestEngine, 与监控面共享进程资源; 迁出到子进程
# 隔离通道 (复用 BE-01 worker) 为待评估的架构优化项, 需专项评估吞吐与进程启动开销。
async def _run_grid_search(job: dict[str, Any], combos: list[dict[str, Any]]) -> None:
    """V2.8: 网格搜索后台执行 — 串行跑每个组合, 累加进度.

    H-13 审计修复: 整体 wait_for 超时兜底防永久 RUNNING.
    M-21 审计修复: 每个组合经 Semaphore 限流, 防并发打爆 BacktestEngine/线程池.
    M-15 审计修复: 失败时广播 WS, 让前端立即感知 (与 walkforward 对齐).
    L-29 修复 (2026-07-21): asyncio.gather 并行执行, semaphore 控制并发上限.
    L-28 配合: 每个组合执行前检查 cancel_requested, 命中则提前返回 (CancelEvent).
    L-39 修复 (2026-07-21): 进度写穿 BacktestAsyncTaskStateRepo, 重启后可恢复.
    """
    job["status"] = "RUNNING"
    # MED-13 修复 (2026-07-16): RUNNING 状态同步 DB, 启动 hook 据此识别重启中断的 job.
    with contextlib.suppress(Exception):
        BacktestJobRepo.upsert_job(job)
    # L-39 修复 (2026-07-21): RUNNING 状态写穿 task 元状态.
    with contextlib.suppress(Exception):
        BacktestAsyncTaskStateRepo.update_status(
            job["job_id"],
            "RUNNING",
            progress=0.0,
        )
    objective = job["objective"]
    job_id = job["job_id"]
    # P2-40/B7b-04: 已完成 combo 结果先落此字典 (按 idx 键), 超时/异常时也能
    # 逐条回填 job["results"], 不再因 gather 整体取消而把已完成结果全部丢弃。
    results_by_idx: dict[int, dict[str, Any]] = {}

    # GAP-2 (2026-07-23): 用户可选的 per-job 并发上限 (仍受全局 _grid_semaphore 兜底)
    _job_semaphore: asyncio.Semaphore | None = None
    if job.get("concurrency"):
        _job_semaphore = asyncio.Semaphore(int(job["concurrency"]))

    def _run_one(combo: dict[str, Any], idx: int) -> dict[str, Any]:
        from my_trader_pkg.adapters.backtest_config import BacktestConfig
        from my_trader_pkg.adapters.backtest_runner import run_backtest_from_config

        params = dict(job["base_parameters"])
        params.update(combo)
        cfg = BacktestConfig(
            job_id=job["child_run_ids"][idx],
            parent_run_id=job_id,
            strategy_id=job["strategy_id"],
            symbol=job["symbol"],
            start_date=job["start_date"],
            end_date=job["end_date"],
            initial_capital=job["initial_capital"],
            parameters=params,
            # MED-09 修复 (2026-07-16): 透传 base venue_config / fill_model /
            # latency_model / data_type 到每个 trial, 与单回测路径对齐.
            # 此前 grid 路径 BacktestConfig 不带这些字段, 每个 trial 走 NT 默认
            # venue, 扫描结果与单回测口径不一致, 对比失效.
            venue_config=dict(job.get("venue_config") or {}),
            fill_model=job.get("fill_model"),
            latency_model=job.get("latency_model"),
            data_type=job.get("data_type") or "bar",
            # 2.5 (2026-08-04): 数据周期透传到每个 trial (None 时维持 legacy),
            # 与单回测路径口径对齐.
            data_period=job.get("data_period"),
            # BUG-BT-603: 复权/成交价/数据源三字段透传到每个 trial
            # (BacktestConfig 字段早已就绪, 此前寻优路径漏接)。
            adjust_mode=str(job.get("adjust_mode") or "none"),
            fill_price_mode=str(job.get("fill_price_mode") or "close"),
            data_source=job.get("data_source"),
            conditional_orders=job.get("conditional_orders"),
            sizing_method=job.get("sizing_method"),
            sizing_params=dict(job.get("sizing_params") or {}),
            extra_venues=[dict(x) for x in (job.get("extra_venues") or [])],
        )
        return run_backtest_from_config(cfg)

    def _record(idx: int, entry: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        """P2-40: 记录已完成 combo 结果 (供异常/超时收尾路径回填)。"""
        results_by_idx[idx] = entry
        return idx, entry

    async def _run_one_async(idx: int, combo: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        # P2-40: 超时/失败终态后不再启动新 combo —— wait_for 取消 gather 时,
        # 已排队 (semaphore 等待中) 的协程仍会进入本函数, 必须在入口拦截,
        # 否则会继续烧 BacktestEngine 线程并改写已 FAILED 的 job。
        if _job_in_terminal_status(job):
            return _record(
                idx,
                {
                    "params": combo,
                    "status": "CANCELLED",
                    "metrics": {},
                    "objective_value": -1e18,
                    "error": "job terminal",
                },
            )
        # L-28 配合 (2026-07-21): 进入 semaphore 前检查 cancel_requested.
        # NT BacktestEngine.run() 同步阻塞无法即时中断, 但 grid 是多 combo 顺序/并行,
        # 在 combo 之间检查取消标记即可早停 — 不必等所有 combo 跑完.
        try:
            if BacktestAsyncTaskStateRepo.is_cancel_requested(job_id):
                return _record(
                    idx,
                    {
                        "params": combo,
                        "status": "CANCELLED",
                        "metrics": {},
                        "objective_value": -1e18,
                        "error": "cancelled by user",
                    },
                )
        except Exception:
            logger.debug("取消标记查询失败，按未取消继续: job=%r", job_id, exc_info=True)
            pass  # DB 异常不应阻断 grid 主流程
        # M-21 审计修复: Semaphore 限流并发组合数, 防 200 组合并行打爆线程池
        # GAP-2 (2026-07-23): per-job semaphore 在全局 semaphore 之前获取,
        # 有效并发 = min(全局 _GRID_CONCURRENCY, 用户 concurrency)
        if _job_semaphore is not None:
            await _job_semaphore.acquire()
        try:
            # P2-40: 拿到并发槽后再查一次终态 (排队等待期间可能已超时/失败),
            # 命中则不再启动 BacktestEngine。
            if _job_in_terminal_status(job):
                return _record(
                    idx,
                    {
                        "params": combo,
                        "status": "CANCELLED",
                        "metrics": {},
                        "objective_value": -1e18,
                        "error": "job terminal before start",
                    },
                )
            # W-01: to_thread/_run_one 抛异常必须落成 FAILED entry(有限 objective),
            # 不能逃逸到外层把整个 grid job 标 FAILED(否则 results 空、WS/持久化断裂).
            try:
                async with _grid_semaphore():
                    res = await asyncio.to_thread(_run_one, combo, idx)
                metrics = res.get("metrics", {}) if isinstance(res, dict) else {}
                # AUDIT-2026-07-17-R2 BE-15 修复: 见下方原注释 (NaN/inf 守卫).
                # I1-401 (2026-08-17 盲核): calmar_ratio 是派生键, 打分复用
                # hyperopt._resolve_objective_value (annualized_return_pct/max_drawdown_pct
                # 派生 + isfinite 守卫), 与 WF 口径同源; 其余白名单键直接取.
                try:
                    from my_trader_pkg.adapters.hyperopt import _resolve_objective_value

                    _raw_obj = _resolve_objective_value(objective, metrics)
                except ImportError:
                    _raw_obj = None
                if _raw_obj is None:
                    _raw = metrics.get(objective)
                    _raw_obj = (
                        float(_raw)
                        if isinstance(_raw, (int, float)) and math.isfinite(_raw)
                        else 0.0
                    )
                _obj_value = _raw_obj if math.isfinite(_raw_obj) else 0.0
                _sanitized_metrics = _sanitize_metrics_dict(metrics)
                entry = {
                    "params": combo,
                    "status": res.get("status", "UNKNOWN") if isinstance(res, dict) else "UNKNOWN",
                    "metrics": _sanitized_metrics,
                    "objective_value": _obj_value,
                    "result": res,
                    "job_manifest": res["job_manifest"],
                }
            except Exception as e:
                logger.warning(f"grid combo failed {combo}: {e}")
                # AUDIT-2026-07-17 W-01 修复: 用 -1e18 有限 sentinel (见下方原注释).
                entry = {
                    "params": combo,
                    "status": "FAILED",
                    "metrics": {},
                    "objective_value": -1e18,
                    "error": public_error_text(str(e), fallback="combo_failed"),
                }
        finally:
            if _job_semaphore is not None:
                _job_semaphore.release()
        return _record(idx, entry)

    async def _run_all() -> None:
        # L-29 修复 (2026-07-21): 用 asyncio.gather 并行调度所有 combo,
        # semaphore 仍控并发上限 (_GRID_CONCURRENCY=4). 旧实现 for 循环串行,
        # 单 combo 1-10s × 200 combo = 3-30 分钟, 现并行后理论加速 ~4x.
        # 顺序保持: gather 返回结果按入参顺序, job["results"].append 按原 idx 顺序.
        tasks = [_run_one_async(idx, combo) for idx, combo in enumerate(combos)]
        results_pairs = await asyncio.gather(*tasks, return_exceptions=False)
        # P2-40: 追加逻辑抽到 _append_entries, 供正常 DONE 与超时/异常 partial
        # 回填两条路径复用 (按原 idx 顺序, 避免并行完成顺序乱序影响展示).
        await _append_entries(sorted(results_pairs, key=lambda p: p[0]))
        job["status"] = "DONE"
        job["finished_at"] = int(time.time() * 1000)
        from my_trader_pkg.adapters.backtest_reproducibility import attach_aggregate_manifest

        aggregate_result = {
            "job_id": job_id,
            "results": job.get("results", []),
            "best": job.get("best"),
            "child_results": [
                entry["result"] for entry in job["results"] if isinstance(entry.get("result"), dict)
            ],
        }
        attach_aggregate_manifest(
            aggregate_result,
            job,
            children=aggregate_result["child_results"],
            effective_config={"objective": objective, "param_grid": job.get("param_grid")},
        )
        job["job_manifest"] = aggregate_result["job_manifest"]
        job["result"] = aggregate_result
        # MED-13 修复 (2026-07-16): DONE 状态 + 结果同步 DB, 重启后可查.
        with contextlib.suppress(Exception):
            BacktestJobRepo.upsert_job(job)
            BacktestJobRepo.upsert_result(job_id, aggregate_result)
        # L-39 修复 (2026-07-21): DONE 状态写穿 task 元状态.
        with contextlib.suppress(Exception):
            BacktestAsyncTaskStateRepo.update_status(job_id, "DONE", progress=1.0)
        # 后端巡检修复 (2026-08-08): DONE 终态必须经 progress 通道广播 ——
        # 前端 websocket.ts 只处理 grid_progress (终态 toast 依赖 data.status),
        # 逐 combo 广播不带 status, 不补这条前端 store 永远停在 RUNNING.
        with contextlib.suppress(Exception):
            _broadcast_grid_terminal(job, "DONE")

    async def _append_entries(
        entries: list[tuple[int, dict[str, Any]]],
        *,
        write_running: bool = True,
    ) -> None:
        """P2-40: 按 idx 顺序追加 combo 结果 (DONE 与超时/异常 partial 共用).

        P2-42/C2 (2026-10-20):
        - write_running=False 供超时/异常 partial 回填使用 —— 此时 job 已是
          FAILED 终态, 不得再向 task_state 写 RUNNING (否则终态被中间态污染);
        - completed 用结果条数而非 idx+1: partial 回填的 idx 可跳号, 旧实现
          会出现 len(results)=1 而 completed=2 的失真 (前端 websocket.ts 消费
          completed); progress 与 completed 同步。
        """
        for idx, entry in entries:
            # P2-42/O3: 已追加的出字典, 防 DONE 收尾被取消后 flush 重复回填。
            results_by_idx.pop(idx, None)
            job["results"].append(entry)
            job["completed"] = len(job["results"])
            job["progress"] = job["completed"] / max(1, job["total_combos"])
            if write_running:
                # L-39 修复 (2026-07-21): 进度写穿 task 元状态.
                with contextlib.suppress(Exception):
                    BacktestAsyncTaskStateRepo.update_status(
                        job_id,
                        "RUNNING",
                        progress=float(job["progress"]),
                    )
            # 当前最优
            # I1-402 (2026-08-17 盲核): objective 为小优指标（max_drawdown_pct 等,
            # 回撤幅值为正数）时恒 max 选中的恰是最差 trial, 被持久化并展示为
            # 「最佳」—— 按方向取极值（与前端排序口径一致）
            # J4-32 (2026-09-22): FAILED/CANCELLED combo 的 -1e18 sentinel 是
            # 「无值」占位不是真实打分, 不得参与 best 选择 —— lower-is-better
            # 下 sentinel 恰为「最优」(-1e18 最小), 会把全 FAILED 的 grid 顶成
            # 最佳参数组合。无有效 combo 时 best=None。
            _best_candidates = [
                r
                for r in job["results"]
                if str(r.get("status", "")).upper() not in ("FAILED", "CANCELLED")
            ]
            if _best_candidates and objective in _LOWER_IS_BETTER_GRID_OBJECTIVES:
                best = min(
                    _best_candidates,
                    key=lambda r: r.get("objective_value", float("inf")),
                )
            elif _best_candidates:
                best = max(
                    _best_candidates,
                    key=lambda r: r.get("objective_value", float("-inf")),
                )
            else:
                best = None
            job["best"] = best
            if _ws_manager is not None:
                with contextlib.suppress(Exception):
                    await _ws_manager.broadcast_to_topic(
                        "backtest.grid",
                        {
                            "type": "grid_progress",
                            "data": {
                                "job_id": job_id,
                                "completed": job["completed"],
                                "total": job["total_combos"],
                                "progress": job["progress"],
                                "latest": entry,
                            },
                        },
                    )

    async def _flush_partial_results() -> None:
        """P2-40/B7b-04: 超时/异常收尾时回填已完成 combo 并持久化 (partial=True).

        旧实现 results 只在 gather 全部成功后追加, 超时会把已完成的组合整批
        丢弃; 现按 results_by_idx 回填, 并在收尾时把 best/结果写穿 DB。
        """
        pending = sorted(results_by_idx.items(), key=lambda p: p[0])
        if pending:
            # P2-42/C2: 终态回填不写 RUNNING (job 已是 FAILED), 只累加结果/进度。
            await _append_entries(pending, write_running=False)
        with contextlib.suppress(Exception):
            BacktestJobRepo.upsert_job(job)
            BacktestJobRepo.upsert_result(
                job_id,
                {
                    "results": job.get("results", []),
                    "best": job.get("best"),
                    "partial": True,
                },
            )

    try:
        # H-13 审计修复: wait_for 超时兜底防永久 RUNNING
        # GAP-2 (2026-07-23): timeout_sec 覆盖默认超时上限
        _grid_timeout = job.get("timeout_sec") or _GRID_TIMEOUT_SEC
        await asyncio.wait_for(_run_all(), timeout=_grid_timeout)
    except Exception as e:
        logger.exception(f"grid {job_id} 异常")
        _is_timeout = isinstance(e, asyncio.TimeoutError)
        job["status"] = "FAILED"
        # B7b-03 (J4 batch7b): 同 wf —— job 级 error 经 GET/list 透出, 原文脱敏
        # 只进日志（logger.exception 已落）, 生产收敛固定错误码。
        job["error"] = (
            "timeout" if _is_timeout else public_error_text(str(e), fallback="grid_failed")
        )
        job["finished_at"] = int(time.time() * 1000)
        # P2-42/C2: 先把 FAILED 落 job/DB 终态, 再回填 partial (回填不写
        # RUNNING); 旧顺序在 job 已 FAILED 后仍经 _append_entries 写 RUNNING,
        # 造成 task_state 终值被中间态污染。
        with contextlib.suppress(Exception):
            BacktestJobRepo.upsert_job(job)
        with contextlib.suppress(Exception):
            BacktestAsyncTaskStateRepo.update_status(job_id, "FAILED")
        # P2-40: 超时只取消 await 侧, to_thread 内的 BacktestEngine 仍在跑 ——
        # 置跨进程协作取消标记供后续 combo/回调观察; 用户取消既有语义不变。
        if _is_timeout:
            with contextlib.suppress(Exception):
                BacktestAsyncTaskStateRepo.set_cancel_requested(job_id)
        # P2-40/B7b-04: 已完成 combo 逐条回填 (部分结果保留), 并持久化 partial。
        with contextlib.suppress(Exception):
            await _flush_partial_results()
        # P2-40/B7b-02: 超时/异常失败补审计 (此前只落本地日志, 不可取证).
        write_audit_log(
            "GRID_FAILED",
            {
                "job_id": job_id,
                "strategy_id": job.get("strategy_id"),
                "operator": job.get("operator"),
                "timed_out": _is_timeout,
                "error": "timeout" if _is_timeout else type(e).__name__,
                "completed": len(job.get("results") or []),
                "total_combos": job.get("total_combos"),
            },
            success=False,
        )
        # M-15 审计修复: 失败时广播 WS, 让前端立即感知, 不再静默只落本地
        with contextlib.suppress(Exception):
            _broadcast_grid_failure(job)


def _broadcast_grid_terminal(job: dict[str, Any], status: str) -> None:
    """终态统一经 grid_progress 通道广播 (前端唯一处理的 grid 消息类型).

    后端巡检修复 (2026-08-08): 此前 DONE 不广播、FAILED/CANCELLED 走
    grid_failed/grid_cancelled 类型, 前端 websocket.ts 无对应 case
    (且 wire 白名单仅含 grid_progress, 旧类型入站即被丢弃), 终态 toast
    与 store 更新全部失效。data 形状对齐前端 handler:
    {job_id, completed?, total?, progress?, latest?, status?}; error 仅在
    失败时携带 (handler 忽略未知字段, 向后兼容)。
    """
    if _ws_manager is None:
        return
    data: dict[str, Any] = {
        "job_id": job.get("job_id", ""),
        "completed": job.get("completed", 0),
        "total": job.get("total_combos", 0),
        "progress": job.get("progress", 0),
        "latest": None,
        "status": status,
    }
    if status == "FAILED":
        data["error"] = job.get("error", "")
    try:
        _spawn_ws_broadcast(
            _ws_manager.broadcast_to_topic("backtest.grid", {"type": "grid_progress", "data": data})
        )
    except RuntimeError:
        return


def _broadcast_grid_failure(job: dict[str, Any]) -> None:
    """M-15 审计修复: grid 失败时广播 WS, 让前端立即感知 (与 walkforward 对齐).

    后端巡检修复 (2026-08-08): 失败事件由 grid_failed 改为
    grid_progress(status=FAILED) —— 前端只处理后者.
    """
    _broadcast_grid_terminal(job, "FAILED")


@backtest_optimization_router.get("/api/backtest/grid/{job_id}", response_model=dict[str, Any])
async def backtest_grid_get(job_id: str, user: User = Depends(get_current_user)) -> dict[str, Any]:
    job = _grid_jobs.get(job_id)
    if job is None:
        # I2-002 (2026-08-16): DB fallback — 重启/LRU 淘汰后 DONE 历史仍可读
        try:
            _db_jobs = await asyncio.to_thread(BacktestJobRepo.load_jobs)
        except Exception as e:
            logger.warning(f"grid_get DB fallback 失败 ({job_id}): {e}")
            _db_jobs = {}
        job = _db_jobs.get(job_id)
        # A-04 (2026-08-16): kind/type 双口径 (与 walkforward_get 对齐) — 历史任务可能
        # 仅带 type 字段, 仅认 kind 会让 DB-only 任务 404.
        if job is None or (job.get("kind") != "grid" and job.get("type") != "grid"):
            raise HTTPException(status_code=404, detail="grid job not found")
    # HIGH-02 修复: 非 admin 仅能读自己提交的 grid job.
    await _check_job_owner_async(job_id, user)
    return job


@backtest_optimization_router.post(
    "/api/backtest/grid/{job_id}/cancel", response_model=OptJobCancelOut
)
async def backtest_grid_cancel(
    job_id: str, user: User = Depends(get_current_user)
) -> dict[str, Any]:
    """L-28 修复 (2026-07-21): grid job 取消端点.

    语义:
    1. 在 ``backtest_async_task_state`` 标记 cancel_requested=1.
    2. ``_run_grid_search`` 在每个 combo 入口检查 ``is_cancel_requested``, 命中则
       该 combo 立即返回 ``status=CANCELLED`` 并跳过 BacktestEngine 执行.
       已在 ``asyncio.gather`` 中调度的 combo 不可中断, 但未启动的 combo 会跳过.
    3. 同时尝试 ``task.cancel()`` 立即中断 asyncio.Task (best-effort).
    """
    job = _grid_jobs.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="grid job not found")
    # J4-13 (2026-09-22) 取消权限口径登记: 同 backtest_walkforward_cancel ——
    # owner-or-admin (取消权跟提交权), 与普通回测 cancel 的 admin-only 并存
    # 语义自洽, 详注见 backtest_jobs.backtest_cancel。
    await _check_job_owner_async(job_id, user)
    if str(job.get("status", "")).upper() in ("DONE", "FAILED", "CANCELLED"):
        return {
            "job_id": job_id,
            "cancelled": False,
            "reason": f"job already in terminal status: {job.get('status')}",
        }
    # 1. 持久化取消意图 — _run_one_async 会读此 flag 跳过未启动的 combo
    with contextlib.suppress(Exception):
        BacktestAsyncTaskStateRepo.set_cancel_requested(job_id)
    # 2. best-effort 立即 cancel asyncio.Task (在 gather 中已 await 的 combo 不可中断)
    task = _grid_tasks.get(job_id)
    cancelled_now = False
    if task is not None and not task.done():
        task.cancel()
        cancelled_now = True
    # 3. 内存 job 状态预标记
    job["status"] = "CANCELLED"
    job["error"] = "cancelled by user"
    job["finished_at"] = int(time.time() * 1000)
    with contextlib.suppress(Exception):
        BacktestJobRepo.upsert_job(job)
        BacktestAsyncTaskStateRepo.update_status(
            job_id, "CANCELLED", progress=job.get("progress", 0.0)
        )
    write_audit_log(
        "GRID_CANCEL",
        {"job_id": job_id, "operator": user.username, "cancelled_now": cancelled_now},
    )
    # 4. 广播 WS 让前端立即感知 —— 后端巡检修复 (2026-08-08):
    # 由 grid_cancelled 改为 grid_progress(status=CANCELLED),
    # 前端 websocket.ts 只处理 progress 通道, 旧类型落白名单外被丢弃.
    if _ws_manager is not None:
        with contextlib.suppress(Exception):
            await _ws_manager.broadcast_to_topic(
                "backtest.grid",
                {
                    "type": "grid_progress",
                    "data": {
                        "job_id": job_id,
                        "completed": job.get("completed", 0),
                        "total": job.get("total_combos", 0),
                        "progress": job.get("progress", 0),
                        "latest": None,
                        "status": "CANCELLED",
                    },
                },
            )
    return {
        "job_id": job_id,
        "cancelled": True,
        "cancelled_now": cancelled_now,
        "warning": ("Cancel will take effect for pending combos" if not cancelled_now else None),
    }


@backtest_optimization_router.get("/api/backtest/grid", response_model=OptJobsListOut)
async def backtest_grid_list(user: User = Depends(get_current_user)) -> dict[str, Any]:
    # HIGH-02 修复: 非 admin 仅返回自己提交的 grid job.
    # I2-002 (2026-08-16): 合并 DB 中的 grid job (重启后历史不消失)
    merged = dict(_grid_jobs)
    try:
        _db_jobs = await asyncio.to_thread(BacktestJobRepo.load_jobs)
    except Exception:
        _db_jobs = {}
    for _jid, _j in _db_jobs.items():
        # A-04: kind/type 双口径 (与 walkforward_list 对齐, get/list 一致性).
        if _j.get("kind") == "grid" or _j.get("type") == "grid":
            merged.setdefault(_jid, _j)
    return {"jobs": _filter_jobs_by_owner(list(merged.values()), user)}


def _cleanup_stale_walkforward_grid_jobs(reason: str = "interrupted by restart") -> None:
    """MED-13 修复 (2026-07-16): web 进程启动时扫描 DB 中 walkforward/grid 的
    PENDING/RUNNING job, 标记为 failed.

    G35 修复 (2026-08-04): reason 参数化, 供 Engine 断连收割器 (ipc_bridge reaper)
    复用同一状态机并传入 "Engine 断连，任务中止"; startup 调用维持默认值
    "interrupted by restart" 不变.

    旧实现 walkforward/grid job 仅写内存表, web 进程重启后内存表清空, 但若已写 DB
    (MED-13 修复后) 则 DB 里仍保留 PENDING/RUNNING 状态 — 这些 job 不会再有 Task
    推进, 必须标记 failed, 否则前端永远显示"运行中".

    L-39 修复 (2026-07-21): 同步扫描 ``backtest_async_task_state`` 表中所有
    非终态记录 (PENDING/RUNNING/cancel_requested=0), 标记为 FAILED + 清理.
    旧实现只清理 ``backtest_jobs`` 主表, task 元状态表残留 PENDING/RUNNING 记录,
    重启后再次扫描仍命中 → 重复处理 + 内存表回写旧状态.
    """
    try:
        jobs = BacktestJobRepo.load_jobs()
    except Exception as e:
        logger.warning(f"MED-13 startup cleanup: load_jobs 失败: {e}")
        return
    _stale_kinds = {"walkforward", "grid", None}  # BE-08: None = NT 普通 backtest job
    _non_terminal = {"PENDING", "RUNNING"}
    for job_id, payload in jobs.items():
        _payload_obj: object = payload
        if not isinstance(_payload_obj, dict):
            continue
        # BE-08 修复 (2026-07-17-R2): NT 普通 backtest job 在 backtest_run 提交时
        # 无 kind 字段 (payload.get("kind") 返回 None), 旧 _stale_kinds 不含 None →
        # 被 continue 跳过 → web 进程崩溃重启后 DB 中该 job 永远卡 PENDING,
        # 前端永远显示"运行中". 加入 None 让 NT 普通 backtest 孤儿也被 startup cleanup.
        if payload.get("kind") not in _stale_kinds:
            continue
        if str(payload.get("status", "")).upper() not in _non_terminal:
            continue
        payload["status"] = "FAILED"
        payload["error"] = reason
        payload["finished_at"] = int(time.time() * 1000)
        try:
            BacktestJobRepo.upsert_job(payload)
            logger.info(
                f"MED-13 startup cleanup: 标记 {payload.get('kind')} job={job_id} "
                f"为 FAILED ({reason})"
            )
        except Exception as e:
            logger.warning(f"MED-13 startup cleanup: upsert_job 失败 ({job_id}): {e}")

    # L-39 修复 (2026-07-21): 同步清理 backtest_async_task_state 残留的非终态记录,
    # 防止重启后内存表无 task 元状态但 DB 仍标 RUNNING 导致下次 startup 重复处理.
    try:
        stale_tasks = BacktestAsyncTaskStateRepo.load_non_terminal()
    except Exception as e:
        logger.warning(f"L-39 startup cleanup: load_non_terminal 失败: {e}")
        stale_tasks = []
    for task_row in stale_tasks:
        _t_job_id = task_row.get("job_id")
        if not _t_job_id:
            continue
        try:
            BacktestAsyncTaskStateRepo.update_status(
                _t_job_id,
                "FAILED",
                progress=task_row.get("progress", 0.0) or 0.0,
            )
            logger.info(
                f"L-39 startup cleanup: 标记 async_task {task_row.get('kind')} "
                f"job={_t_job_id} 为 FAILED (interrupted by restart)"
            )
        except Exception as e:
            logger.warning(f"L-39 startup cleanup: update_status 失败 ({_t_job_id}): {e}")


@backtest_optimization_router.on_event("startup")
async def _med13_startup_cleanup() -> None:
    """MED-13 + L-39: 启动时清理重启前未完成的 walkforward/grid/backtest job
    以及对应的 async_task_state 残留记录."""
    _cleanup_stale_walkforward_grid_jobs()
