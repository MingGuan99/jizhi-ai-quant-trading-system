"""回测分析 (Baseline / Sensitivity / Monte Carlo 等)。"""

from __future__ import annotations

import asyncio
import json
import logging
import time
import uuid
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Body, Depends, HTTPException

try:
    from my_trader_pkg.ipc import messages as ipc_msgs
    from my_trader_pkg.engine.persistence import BacktestJobRepo

    from ..audit_log import write_audit_log
    from ..auth import User, get_current_user, require_admin
    from ..ipc_bridge import COMMAND_TIMEOUT_SEC, get_bridge
    from .backtest_common import (
        _BACKTEST_JOBS_MAX,
        _STRATEGY_ID_RE,
        _VALID_DIRECT_METRIC_KEYS,
        _backtest_baselines,
        _backtest_jobs,
        _backtest_results,
        _check_job_owner_async,
        compute_query_snapshot_hash,
        _ensure_job_owner_loaded_async,
        _get_job_with_db_fallback_async,
        _get_result_with_db_fallback_async,
        _owner_allowed_job_ids_async,
        _parse_int_field,
        _persist_baseline,
        snapshot_fingerprint_fields,
        _trim_lru_with_db,
        _validate_backtest_run_payload,
        logger,
    )
except ImportError:
    from my_trader_pkg.ipc import messages as ipc_msgs
    from my_trader_pkg.engine.persistence import BacktestJobRepo

    from web_monitor.auth import User, get_current_user, require_admin
    from web_monitor.ipc_bridge import COMMAND_TIMEOUT_SEC, get_bridge
    from web_monitor.routers.backtest_common import (
        _BACKTEST_JOBS_MAX,
        _STRATEGY_ID_RE,
        _VALID_DIRECT_METRIC_KEYS,
        _backtest_baselines,
        _backtest_jobs,
        _backtest_results,
        _check_job_owner_async,
        compute_query_snapshot_hash,
        _ensure_job_owner_loaded_async,
        _get_job_with_db_fallback_async,
        _get_result_with_db_fallback_async,
        _owner_allowed_job_ids_async,
        _parse_int_field,
        _persist_baseline,
        snapshot_fingerprint_fields,
        _trim_lru_with_db,
        _validate_backtest_run_payload,
        logger,
    )

logger = logging.getLogger(__name__)
from . import backtest_analysis_schemas as _m
from web_monitor.public_error import internal_http
from .backtest_common import backtest_comparison_evidence

from .backtest_analysis_csv import (
    _csv_guard_cell,
    _result_equity_csv_text,
    _result_trades_csv_text,
)
from .backtest_analysis_export import (
    _build_export_parquet_buffer,
    _build_export_pdf_bytes,
    _build_export_xlsx_buffer,
    _build_export_zip_buffer,
    build_backtest_export_response,
)

backtest_analysis_router = _r = APIRouter(tags=["backtest_analysis"])  # _r/_m 单行别名


@_r.post("/api/backtest/compare", response_model=_m.BacktestCompareOut)
async def backtest_compare(
    payload: dict[str, Any], user: User = Depends(get_current_user)
) -> dict[str, Any]:
    """对比多个回测结果。"""
    job_ids = payload.get("job_ids", [])
    if not isinstance(job_ids, list) or len(job_ids) < 2:
        raise HTTPException(status_code=400, detail="job_ids 必须包含至少 2 个任务 ID")
    if len(job_ids) > 20:
        raise HTTPException(status_code=400, detail="最多对比 20 个任务")
    comparisons: list[dict[str, Any]] = []
    result_evidence: list[dict[str, Any]] = []
    missing: list[str] = []
    for jid in job_ids:
        jid = str(jid)
        result = await _get_result_with_db_fallback_async(jid)
        if result is None:
            missing.append(jid)
            continue
        try:
            await _check_job_owner_async(jid, user)
        except HTTPException:
            missing.append(jid)
            continue
        r = result
        result_evidence.append(r)
        raw_job = r.get("job")
        job: dict[str, Any] = raw_job if isinstance(raw_job, dict) else {}
        raw_metrics = r.get("metrics")
        metrics: dict[str, Any] = raw_metrics if isinstance(raw_metrics, dict) else {}
        comparisons.append(
            {
                "job_id": jid,
                "job_manifest": r.get("job_manifest"),
                **snapshot_fingerprint_fields(r, fallback=job),
                **{
                    key: r[key]
                    for key in (
                        "engine_kind",
                        "valuation_kind",
                        "nt_engine_run",
                        "risk_engine_bypass",
                        "research_only",
                        "diagnostic_only",
                        "tradable_nav_available",
                        "promotion_allowed",
                        "promotion_requires",
                    )
                    if key in r
                },
                "summary": {
                    "symbol": job.get("symbol", "") or "",
                    "strategy_id": job.get("strategy_id", "") or "",
                    "status": job.get("status", "") or r.get("status", "") or "",
                    "trades": len(r.get("trades", []) or []),
                    "total_return_pct": metrics.get("total_return_pct"),
                    "max_drawdown_pct": metrics.get("max_drawdown_pct"),
                    "sharpe_ratio": metrics.get("sharpe_ratio"),
                    "win_rate_pct": metrics.get("win_rate_pct"),
                },
            }
        )
    evidence = await backtest_comparison_evidence(result_evidence, payload)
    return {
        "comparisons": comparisons,
        "missing": missing,
        "comparison_differences": evidence,
        "snapshot_fingerprints": {
            str(item.get("job_id")): snapshot_fingerprint_fields(item, fallback=item.get("job"))
            for item in result_evidence
            if item.get("job_id") is not None
        },
    }


@_r.post("/api/backtest/correlation", response_model=_m.BacktestCorrelationOut)
async def backtest_correlation(
    payload: dict[str, Any] = Body(...), user: User = Depends(get_current_user)
) -> dict[str, Any]:
    """G-10 P2 (2026-07-17): 多回测结果相关性矩阵.

    Body: ``{"job_ids": ["job1", "job2", ...], "method": "pearson"}``
    Response: ``{"correlation_matrix": {j1: {j2: v}}, "job_ids": [...], "method": ...}``
    """
    job_ids = payload.get("job_ids", [])
    if not isinstance(job_ids, list) or len(job_ids) < 2:
        raise HTTPException(status_code=400, detail="job_ids 必须包含至少 2 个任务 ID")
    if len(job_ids) > 20:
        raise HTTPException(status_code=400, detail="最多对比 20 个任务")
    method = str(payload.get("method", "pearson") or "pearson").lower()
    if method not in ("pearson", "spearman", "kendall"):
        raise HTTPException(status_code=400, detail="method 仅支持 pearson / spearman / kendall")

    equity_curves: dict[str, list[float]] = {}
    compared_results: list[dict[str, Any]] = []
    for jid in job_ids:
        jid = str(jid)
        result = await _get_result_with_db_fallback_async(jid)
        if result is None:
            raise HTTPException(status_code=404, detail=f"任务不存在或无结果: {jid}")
        await _ensure_job_owner_loaded_async(jid, user)
        compared_results.append(result)
        values: list[float] = []
        for p in result.get("equity_curve", []) or []:
            v = p.get("value") if isinstance(p, dict) else p
            if v is None:
                continue
            try:
                values.append(float(v))
            except (TypeError, ValueError, OverflowError):
                logger.debug("回测净值点无法转为浮点，跳过该点继续: %r", v, exc_info=True)
                continue
        equity_curves[jid] = values

    from my_trader_pkg.strategy_support._backtest_helpers import compute_backtest_correlation

    evidence = await backtest_comparison_evidence(compared_results, payload, required=True)
    matrix = compute_backtest_correlation(equity_curves, method=method)
    return {
        "correlation_matrix": matrix,
        "job_ids": list(equity_curves.keys()),
        "method": method,
        "statistical_comparison_allowed": True,
        "comparison_differences": evidence,
        "snapshot_fingerprints": {
            str(item.get("job_id")): snapshot_fingerprint_fields(item, fallback=item.get("job"))
            for item in compared_results
            if item.get("job_id") is not None
        },
    }


@_r.post("/api/backtest/baseline/set", response_model=_m.BacktestBaselineSetOut)
async def backtest_baseline_set(
    payload: dict[str, Any], user: User = Depends(require_admin)
) -> dict[str, Any]:
    """设置基线任务。"""
    strategy_id = str(payload.get("strategy_id") or "").strip()
    job_id = str(payload.get("job_id") or "").strip()
    if not strategy_id or not job_id:
        raise HTTPException(status_code=400, detail="strategy_id 和 job_id 为必填")
    # I2-020 (2026-08-16): 输入格式校验 (strategy_id 进 DB 键与磁盘文件名, job_id 进查询)
    if not _STRATEGY_ID_RE.match(strategy_id):
        raise HTTPException(status_code=400, detail="strategy_id must match [a-zA-Z0-9_-]{1,64}")
    if len(job_id) > 64 or not all(c.isalnum() or c in ".-_" for c in job_id):
        raise HTTPException(status_code=400, detail="Invalid job_id format")
    # I2-020: 存在性检查走 DB fallback (LRU 淘汰/重启后仍可设基线)
    if await _get_result_with_db_fallback_async(job_id) is None:
        raise HTTPException(status_code=404, detail="任务不存在")
    _backtest_baselines[strategy_id] = job_id
    # L-27 修复 (2026-07-21): 同步写穿 BacktestBaselineRepo, 重启后基线映射不丢.
    # I2-018 (2026-08-16): 落库失败显式 503, 不吞异常报成功.
    if not _persist_baseline(strategy_id, job_id, user.username):
        # A-01 (2026-08-16): 落库失败回滚内存写入, 与 deploy 端点口径对齐 (防内存/DB 分叉).
        _backtest_baselines.pop(strategy_id, None)
        raise HTTPException(status_code=503, detail="基线持久化失败 (详见服务端日志)")
    return {"strategy_id": strategy_id, "baseline_job_id": job_id}


@_r.get("/api/backtest/baseline/compare/{job_id}", response_model=_m.BaselineCompareOut)
async def backtest_baseline_compare(
    job_id: str, user: User = Depends(get_current_user)
) -> dict[str, Any]:
    """与基线对比.

    返回 ``compare_with_baseline`` 的完整 rich 结构:
    ``{strategy_id, overall_grade, degraded, baseline_available, comparisons,
       job_id, baseline_job_id, has_baseline}``.

    - 基线取绑定任务的原件；缺输入/风险证据时保留普通展示，不评级。
    - 退化标记 ``degraded`` 由指标 delta_pct 越过 ±15% 阈值触发.
    - 兼容字段 (``job_id``/``baseline_job_id``/``has_baseline``) 保留以避免破坏
      已有调用方.
    """
    result_dict = await _get_result_with_db_fallback_async(job_id)
    if result_dict is None:
        raise HTTPException(status_code=404, detail="任务不存在")
    await _check_job_owner_async(job_id, user)

    from my_trader_pkg.adapters.backtest_api import compare_with_baseline
    from my_trader_pkg.adapters.backtest_config import BacktestResult, StrategyBenchmark

    _nested_job = result_dict.get("job")
    _nested: dict[str, Any] = _nested_job if isinstance(_nested_job, dict) else {}
    strategy_id = result_dict.get("strategy_id") or _nested.get("strategy_id", "") or ""
    symbol = result_dict.get("symbol") or _nested.get("symbol", "") or ""
    try:
        progress = float(result_dict.get("progress", 0.0) or 0.0)
    except (TypeError, ValueError, OverflowError):
        progress = 0.0
    try:
        elapsed = float(result_dict.get("elapsed_seconds", 0.0) or 0.0)
    except (TypeError, ValueError, OverflowError):
        elapsed = 0.0

    try:
        bt_result = BacktestResult.from_dict(
            {
                "job_id": job_id,
                "strategy_id": strategy_id,
                "symbol": symbol,
                "status": result_dict.get("status", "UNKNOWN"),
                "metrics": result_dict.get("metrics", {}) or {},
                "equity_curve": result_dict.get("equity_curve", []) or [],
                "trades": result_dict.get("trades", []) or [],
                "parameters": result_dict.get("parameters", {}) or {},
                "error": result_dict.get("error"),
                "progress": progress,
                "elapsed_seconds": elapsed,
                "data_quality": result_dict.get("data_quality"),
                "job_manifest": result_dict.get("job_manifest"),
                "data_snapshot": result_dict.get("data_snapshot"),
                "engine_kind": result_dict.get("engine_kind"),
                "valuation_kind": result_dict.get("valuation_kind"),
                "nt_engine_run": result_dict.get("nt_engine_run"),
                "risk_engine_bypass": result_dict.get("risk_engine_bypass"),
                "research_only": result_dict.get("research_only"),
                "diagnostic_only": result_dict.get("diagnostic_only"),
                "tradable_nav_available": result_dict.get("tradable_nav_available"),
                "promotion_allowed": result_dict.get("promotion_allowed"),
                "promotion_requires": result_dict.get("promotion_requires"),
            }
        )
    except (TypeError, ValueError, KeyError) as exc:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "backtest_manifest_invalid_or_migration_required",
                "message": str(exc),
            },
        ) from exc

    baseline_job_id = _backtest_baselines.get(strategy_id) if strategy_id else None
    benchmark: StrategyBenchmark | None = None
    snapshot_results: dict[str, dict[str, Any]] = {job_id: result_dict}
    evidence = {
        "statistically_comparable": False,
        "reasons": ["基线缺少输入原件"],
        "pit_warning": True,
    }

    if baseline_job_id:
        bl_dict = await _get_result_with_db_fallback_async(baseline_job_id)
        if bl_dict is not None:
            snapshot_results[str(baseline_job_id)] = bl_dict
            try:
                await _check_job_owner_async(baseline_job_id, user)
            except HTTPException:
                baseline_job_id = None
            else:
                evidence = await backtest_comparison_evidence([result_dict, bl_dict], {})
                bl_metrics = bl_dict.get("metrics", {}) or {}
                if bl_metrics and evidence["statistically_comparable"]:
                    benchmark = StrategyBenchmark(
                        strategy_id=strategy_id,
                        symbol=bl_dict.get("symbol", symbol),
                        metrics=bl_metrics,
                        data_source="runtime",
                        job_manifest=bl_dict.get("job_manifest"),
                        data_snapshot=bl_dict.get("data_snapshot"),
                        risk_metadata=bl_dict.get("risk_metadata") or {},
                    )
        else:
            baseline_job_id = None

    cmp_result = (
        compare_with_baseline(bt_result, baseline=benchmark)
        if benchmark
        else {
            "strategy_id": strategy_id,
            "overall_grade": "NOT_COMPARABLE",
            "degraded": False,
            "baseline_available": False,
            "comparisons": [],
        }
    )

    return {
        **cmp_result,
        "job_id": job_id,
        "baseline_job_id": baseline_job_id,
        "has_baseline": benchmark is not None,
        "comparison_differences": evidence,
        "snapshot_fingerprints": {
            key: snapshot_fingerprint_fields(value, fallback=value.get("job"))
            for key, value in snapshot_results.items()
        },
    }


@_r.get("/api/backtest/baseline/trend/{strategy_id}", response_model=_m.BaselineTrendOut)
async def backtest_baseline_trend(
    strategy_id: str,
    symbol: str = "600519.SH",
    limit: int = 20,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """返回指定策略的基线历史趋势数据。

    返回: { strategy_id, symbol, points: [{job_id, created_at, sharpe_ratio,
           total_return_pct, max_drawdown_pct, win_rate_pct, profit_factor,
           degraded, overall_grade}] }

    仅返回当前用户拥有的 job 数据，limit 上限 100。
    """
    if not _STRATEGY_ID_RE.match(strategy_id):
        raise HTTPException(status_code=400, detail="strategy_id must match [a-zA-Z0-9_-]{1,64}")
    if limit < 0:
        limit = 20
    limit = min(limit, 100)

    from datetime import UTC

    from my_trader_pkg.adapters.backtest_config import overall_grade
    from my_trader_pkg.adapters.backtest_report import _compare_baseline
    from my_trader_pkg.adapters.backtest_runner import _RESULTS_DIR
    from my_trader_pkg.backtest_results_paths import iter_result_files
    from my_trader_pkg.common.unknown import is_unknown

    allowed_ids = await _owner_allowed_job_ids_async(user)
    if is_unknown(allowed_ids):
        return {"strategy_id": strategy_id, "symbol": symbol, "points": [], "available": False}

    try:
        json_files = iter_result_files(_RESULTS_DIR)
    except Exception as e:
        logger.warning(f"读取回测结果目录失败: {e}")
        return {"strategy_id": strategy_id, "symbol": symbol, "points": []}
    if is_unknown(json_files):
        logger.warning("回测结果目录不可读 (读值未知), 趋势不可用: %s", _RESULTS_DIR)
        return {"strategy_id": strategy_id, "symbol": symbol, "points": [], "available": False}

    baseline_id = _backtest_baselines.get(strategy_id)
    baseline_result = await _get_result_with_db_fallback_async(baseline_id) if baseline_id else None
    if baseline_id and baseline_result is not None:
        try:
            await _check_job_owner_async(baseline_id, user)
        except HTTPException:
            baseline_result = None
    baseline = (baseline_result or {}).get("metrics") or {}
    points: list[dict[str, Any]] = []

    for path in json_files:
        if limit > 0 and len(points) >= limit:
            break
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            logger.debug("忽略异常继续", exc_info=True)
            continue
        if not isinstance(data, dict):
            continue  # 跳过非 dict 结果 (如批量/优化数组)
        job_id = data.get("job_id", path.stem)
        if allowed_ids is not None and job_id not in allowed_ids:
            continue
        sid = data.get("strategy_id", "")
        sym = data.get("symbol", "")
        if sid != strategy_id or sym != symbol:
            continue
        metrics = data.get("metrics", {})
        if not metrics:
            continue
        evidence = (
            await backtest_comparison_evidence([data, baseline_result], {})
            if baseline_result
            else {
                "statistically_comparable": False,
                "reasons": ["基线缺少输入原件"],
                "pit_warning": True,
            }
        )
        comparisons = (
            _compare_baseline(metrics, baseline) if evidence["statistically_comparable"] else []
        )
        degraded = any(c.get("degraded", False) for c in comparisons)
        grade = overall_grade(comparisons) if comparisons else "NOT_COMPARABLE"
        points.append(
            {
                "job_id": job_id,
                "created_at": datetime.fromtimestamp(path.stat().st_mtime, UTC).isoformat(),
                "sharpe_ratio": metrics.get("sharpe_ratio"),
                "total_return_pct": metrics.get("total_return_pct"),
                "max_drawdown_pct": metrics.get("max_drawdown_pct"),
                "win_rate_pct": metrics.get("win_rate_pct"),
                "profit_factor": metrics.get("profit_factor"),
                "degraded": degraded,
                "overall_grade": grade,
                "job_manifest": data.get("job_manifest"),
                **snapshot_fingerprint_fields(data),
                "comparison_differences": evidence,
            }
        )

    points.sort(key=lambda p: p["created_at"])
    points = points[-limit:] if limit > 0 else points

    return {"strategy_id": strategy_id, "symbol": symbol, "points": points}


@_r.post("/api/backtest/sensitivity", response_model=_m.SensitivityOut)
async def backtest_sensitivity(
    payload: dict[str, Any], user: User = Depends(require_admin)
) -> dict[str, Any]:
    """参数敏感性分析：单参数变动对目标指标的影响.

    接收 param_name、param_values 列表、base_job_id，
    基于 base_job 配置生成参数变体任务并提交 Engine 执行，
    返回每个参数值对应的 job_id 供前端轮询结果.
    """
    param_name = str(payload.get("param_name", ""))
    param_values = payload.get("param_values", [])
    base_job_id = str(payload.get("base_job_id", ""))
    target_metric = str(payload.get("target_metric", "sharpe_ratio"))
    # I1-405 (2026-08-17 盲核): target_metric 无白名单校验 —— 拼写错误（如
    # "sharpe"）静默放行、≤50 个子任务照跑、前端按该键聚合恒空。与 grid
    # objective 同源收敛至 backtest_common 权威直接键集。
    if target_metric not in _VALID_DIRECT_METRIC_KEYS:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid target_metric: {target_metric} "
            f"(allowed: {', '.join(sorted(_VALID_DIRECT_METRIC_KEYS))})",
        )

    if not param_name or not isinstance(param_values, list) or len(param_values) == 0:
        raise HTTPException(status_code=400, detail="param_name 和 param_values 为必填且不能为空")
    if len(param_values) > 50:
        raise HTTPException(status_code=400, detail="param_values 最多 50 个")
    if not base_job_id:
        raise HTTPException(status_code=400, detail="base_job_id 为必填")
    if base_job_id not in _backtest_jobs:
        raise HTTPException(status_code=404, detail=f"base_job_id {base_job_id} 不存在")

    # 读取基础任务配置
    base_job = _backtest_jobs[base_job_id]
    base_params = dict(base_job.get("parameters") or {})
    base_result = _backtest_results.get(base_job_id)
    base_metric_value = base_result.get(target_metric) if base_result else None

    # I2-004 (2026-08-16): bridge 离线直接 502, 不再生成 ≤50 个仅存内存的
    # PENDING 孤儿 (与 backtest_run 的 502+FAILED 口径对齐).
    bridge = get_bridge()
    if bridge is None:
        raise HTTPException(status_code=502, detail="IPC bridge unavailable (Engine offline)")
    results: list[dict[str, Any]] = []

    for val in param_values:
        new_params = dict(base_params)
        new_params[param_name] = val

        new_job_id = uuid.uuid4().hex
        new_job = {
            "job_id": new_job_id,
            "operator": user.username,
            "engine": base_job.get("engine", "nt"),
            "strategy_id": base_job.get("strategy_id", ""),
            "symbol": base_job.get("symbol", ""),
            "start_date": base_job.get("start_date", ""),
            "end_date": base_job.get("end_date", ""),
            "initial_capital": base_job.get("initial_capital", 0),
            "parameters": new_params,
            "status": "PENDING",
            "progress": 0.0,
            "created_at": int(time.time() * 1000),
            "venue_config": base_job.get("venue_config"),
            "fill_model": base_job.get("fill_model"),
            "latency_model": base_job.get("latency_model"),
            "data_type": base_job.get("data_type"),
            "data_source": base_job.get("data_source"),
            "strategies": base_job.get("strategies"),
            "per_venue_configs": base_job.get("per_venue_configs"),
            "exec_algorithms": base_job.get("exec_algorithms"),
            "universe": base_job.get("universe"),
            "fill_price_mode": base_job.get("fill_price_mode", "close"),
            "adjust_mode": base_job.get("adjust_mode", "none"),
            # BUG-BT-607 (审计 2026-08-19): data_period 是 2026-08-04 datadir 改造
            # 后加入 /run 的, sensitivity 复制面漏同步 —— 子任务恒按 legacy 1 分钟
            # bar 跑, 而 base 任务可能是日线, 敏感性曲线与 base 口径分叉。
            "data_period": base_job.get("data_period"),
            "strategy_commit_sha": base_job.get("strategy_commit_sha"),
            "sensitivity_parent": base_job_id,
            "sensitivity_param": param_name,
            "sensitivity_value": val,
        }

        # 参数敏感性子任务改变了 parameters，必须按完整的新查询口径重新计算
        # 指纹；继承 base_job 的 query_snapshot_hash 会把不同参数误标为同一快照。
        new_job["query_snapshot_hash"] = compute_query_snapshot_hash(new_job)

        from my_trader_pkg.adapters.backtest_reproducibility import build_job_manifest

        new_job["engine"] = "nt"
        new_job["parent_run_id"] = base_job_id
        new_job["job_manifest"] = build_job_manifest(
            new_job, engine="nt", semantic_mode="execution_fidelity", evidence_status="pending"
        )
        _validate_backtest_run_payload(new_job)
        _backtest_jobs[new_job_id] = new_job
        # I2-004 (2026-08-16): 与 run/batch 口径一致 — job 写穿 DB, 重启后不蒸发
        # (旧实现仅存内存, 靠 Engine 事件回推间接落库, 回推缺失即丢失).
        BacktestJobRepo.upsert_job(new_job)
        _trim_lru_with_db(_backtest_jobs, _BACKTEST_JOBS_MAX)

        # 提交到 Engine (bridge 已在循环前 502 守卫, 此处必非 None)
        try:
            ack = await bridge.send_command(
                ipc_msgs.CMD_BACKTEST_RUN,
                new_job,
                timeout=COMMAND_TIMEOUT_SEC,
            )
            if ack.get("success", False):
                pass  # job 保持 PENDING, Engine 会异步更新
            else:
                _backtest_jobs[new_job_id]["status"] = "FAILED"
                _backtest_jobs[new_job_id]["error"] = ack.get("error", "Engine rejected")
        except Exception as e:
            logger.warning(f"敏感性分析 job {new_job_id} 提交失败: {e}")
            _backtest_jobs[new_job_id]["status"] = "FAILED"
            _backtest_jobs[new_job_id]["error"] = "ipc dispatch failed (详见服务端日志)"
        BacktestJobRepo.upsert_job(_backtest_jobs[new_job_id])

        results.append(
            {
                "param_value": val,
                "target_metric": target_metric,
                "job_id": new_job_id,
                "status": _backtest_jobs[new_job_id]["status"],
                "base_value": base_metric_value,
                **snapshot_fingerprint_fields(new_job),
            }
        )

    return {
        "param_name": param_name,
        "base_job_id": base_job_id,
        "target_metric": target_metric,
        "sensitivity": results,
        "total_jobs": len(results),
        "pending_jobs": sum(1 for r in results if r.get("status") == "PENDING"),
        "snapshot_fingerprints": {
            base_job_id: snapshot_fingerprint_fields(base_result or {}, fallback=base_job),
            **{
                str(row["job_id"]): {
                    key: row.get(key)
                    for key in (
                        "query_snapshot_hash",
                        "content_snapshot_hash",
                        "manifest_hash",
                    )
                }
                for row in results
            },
        },
    }


@_r.post("/api/backtest/statistical_tests/{job_id}", response_model=_m.StatisticalTestsOut)
async def backtest_statistical_tests(
    job_id: str, user: User = Depends(require_admin)
) -> dict[str, Any]:
    """统计检验：t-test + bootstrap.

    对已完成的回测任务执行统计检验，包括：
    - 单样本 t-test (H0: mean PnL=0)
    - Bootstrap 夏普比率 95% 置信区间
    """
    # L-38 修复 (2026-07-21): 内存 → DB fallback 收敛到公共 helper.
    result = await _get_result_with_db_fallback_async(job_id)
    if result is None:
        raise HTTPException(status_code=404, detail="任务不存在或无结果")
    # NT 复用收敛 (#3815 后修复): compute_statistical_tests 第一参数已改为
    # NT Position.realized_pnl 盈亏序列 (list[float]); 透传 trades 成交行
    # (dict) 会 float(dict) TypeError → 有成交任务该端点恒 500。权威序列由
    # collect_results 写入 realized_pnls; 旧持久化结果缺键时优雅降级为
    # insufficient trades。
    _pnls_raw = result.get("realized_pnls")
    pnls = _pnls_raw if isinstance(_pnls_raw, list) else []
    equity_curve = result.get("equity_curve", [])

    # 统一用顶层 `_backtest_helpers` 导入（run_server.py 已把 python/ 加入 sys.path）；
    # 旧版 try/except 双导入会让 mypy 把同一文件解析为 `_backtest_helpers` 与
    # `python._backtest_helpers` 两个模块名，触发 "Source file found twice" 冲突。
    from my_trader_pkg.strategy_support._backtest_helpers import (
        compute_statistical_tests as _compute_tests,
    )

    # P-01 修复 (2026-07-16): 透传 BacktestConfig.risk_free_rate, 避免被静默忽略.
    # 调用点无 BacktestConfig 实例, 从 job dict (BacktestConfig 等价 wire schema) 取
    # risk_free_rate; 字段缺失时 None, helper 侧回退到模块级统一源 _RISK_FREE_RATE.
    _job_cfg = _backtest_jobs.get(job_id) or result.get("job") or {}
    # A-8 (2026-09-15): t-test/bootstrap 数值计算下沉工作线程, 防冻结事件循环.
    tests = await asyncio.to_thread(
        _compute_tests, pnls, equity_curve, risk_free_rate=_job_cfg.get("risk_free_rate")
    )
    return {
        "job_id": job_id,
        "statistical_tests": tests,
        **snapshot_fingerprint_fields(result, fallback=result.get("job")),
    }


@_r.post("/api/backtest/overfitting/{job_id}", response_model=_m.OverfittingOut)
async def backtest_overfitting(job_id: str, user: User = Depends(require_admin)) -> dict[str, Any]:
    """过拟合检测.

    计算 Deflated Sharpe Ratio、概率过拟合 PBO、偏度、超额峰度等指标.
    """
    # L-38 修复 (2026-07-21): 内存 → DB fallback 收敛到公共 helper.
    result = await _get_result_with_db_fallback_async(job_id)
    if result is None:
        raise HTTPException(status_code=404, detail="任务不存在或无结果")
    equity_curve = result.get("equity_curve", [])

    # 统一用顶层 `_backtest_helpers` 导入（见上方 statistical_tests 端点注释）
    from my_trader_pkg.strategy_support._backtest_helpers import (
        compute_overfitting_score as _compute_of,
    )

    # P-01 修复 (2026-07-16): 透传 BacktestConfig.risk_free_rate, 避免被静默忽略.
    # 调用点无 BacktestConfig 实例, 从 job dict (BacktestConfig 等价 wire schema) 取
    # risk_free_rate; 字段缺失时 None, helper 侧回退到模块级统一源 _RISK_FREE_RATE.
    _job_cfg = _backtest_jobs.get(job_id) or result.get("job") or {}
    # A-8 (2026-09-15): DSR/PBO 计算下沉工作线程, 防冻结事件循环.
    scores = await asyncio.to_thread(
        _compute_of, equity_curve, risk_free_rate=_job_cfg.get("risk_free_rate")
    )
    return {
        "job_id": job_id,
        "overfitting": scores,
        **snapshot_fingerprint_fields(result, fallback=result.get("job")),
    }


@_r.post("/api/backtest/monte_carlo/{job_id}", response_model=_m.MonteCarloOut)
async def backtest_monte_carlo(
    job_id: str, payload: dict[str, Any] = Body(...), user: User = Depends(require_admin)
) -> dict[str, Any]:
    """蒙特卡洛模拟.

    从 equity curve 的日收益率中随机抽样生成 n_sims 条模拟路径，
    输出终端值的分位数分布.

    Body:
      ``{"n_sims": 1000}``
    """
    # L-38 修复 (2026-07-21): 内存 → DB fallback 收敛到公共 helper.
    result = await _get_result_with_db_fallback_async(job_id)
    if result is None:
        raise HTTPException(status_code=404, detail="任务不存在或无结果")
    equity_curve = result.get("equity_curve", [])
    # AUDIT-2026-07-17-R2 BE-12 修复: n_sims 无上限, 用户传 n_sims=1e8 →
    # compute_monte_carlo 预分配 np.zeros((1e8, T)) → web 进程 OOM kill.
    # I2-006/I2-007 (2026-08-16): 收敛到整数解析 helper — "abc" 400、负值/0 400
    # (旧 min() 只钳上不钳下, n_sims=-5 直达负维数组 500).
    n_sims = _parse_int_field(payload, "n_sims", 1000, min_val=1, max_val=100_000)

    # 统一用顶层 `_backtest_helpers` 导入（见上方 statistical_tests 端点注释）
    from my_trader_pkg.strategy_support._backtest_helpers import compute_monte_carlo as _compute_mc

    # A-8 (2026-09-15): 蒙特卡洛抽样 (最大 1e5 路 × T) 下沉工作线程, 防冻结事件循环.
    mc = await asyncio.to_thread(_compute_mc, equity_curve, n_sims=n_sims)
    return {
        "job_id": job_id,
        "monte_carlo": mc,
        **snapshot_fingerprint_fields(result, fallback=result.get("job")),
    }


@_r.post("/api/backtest/survivorship/{job_id}", response_model=_m.SurvivorshipOut)
async def backtest_survivorship(job_id: str, user: User = Depends(require_admin)) -> dict[str, Any]:
    """幸存者偏差检查.

    检查标的在回测期间是否存续，根据 symbol 格式判断（A股 .SH/.SZ/.BJ 后缀），
    检查 start_date 之前的上市日期和 end_date 时的退市状态.
    """
    if job_id not in _backtest_results and job_id not in _backtest_jobs:
        raise HTTPException(status_code=404, detail="任务不存在")
    # 优先从结果取 symbol/日期，否则从任务定义取
    result: dict[str, Any] = {}
    if job_id in _backtest_results:
        result = _backtest_results[job_id]
        job = result.get("job", {})
    else:
        job = _backtest_jobs[job_id]
    symbol = str(job.get("symbol", ""))
    start_date = str(job.get("start_date", ""))
    end_date = str(job.get("end_date", ""))

    if not symbol or not start_date or not end_date:
        raise HTTPException(status_code=400, detail="任务缺少 symbol/start_date/end_date")

    # 统一用顶层 `_backtest_helpers` 导入（见上方 statistical_tests 端点注释）
    from my_trader_pkg.strategy_support._backtest_helpers import (
        check_survivorship_bias as _check_sb,
    )

    sb = _check_sb(symbol, start_date, end_date)
    return {
        "job_id": job_id,
        "survivorship": sb,
        **snapshot_fingerprint_fields(
            result if isinstance(result, dict) else {},
            fallback=job,
        ),
    }


@_r.post("/api/backtest/statistical_significance", response_model=_m.StatisticalSignificanceOut)
async def backtest_statistical_significance(
    payload: dict[str, Any] = Body(...), user: User = Depends(get_current_user)
) -> dict[str, Any]:
    """P1-3 (2026-07-21): 多回测结果统计显著性检验 (两两 t-test).

    Body: ``{"job_ids": ["job1", "job2", ...]}``
    Response: ``{"significance_matrix": {j1: {j2: {t_statistic, p_value, significant, mean_diff}}}, "job_ids": [...]}``
    """
    job_ids = payload.get("job_ids", [])
    if not isinstance(job_ids, list) or len(job_ids) < 2:
        raise HTTPException(status_code=400, detail="job_ids 必须包含至少 2 个任务 ID")
    if len(job_ids) > 20:
        raise HTTPException(status_code=400, detail="最多对比 20 个任务")

    equity_curves: dict[str, list[dict[str, float] | float]] = {}
    compared_results: list[dict[str, Any]] = []
    for jid in job_ids:
        jid = str(jid)
        result = await _get_result_with_db_fallback_async(jid)
        if result is None:
            raise HTTPException(status_code=404, detail=f"任务不存在或无结果: {jid}")
        await _ensure_job_owner_loaded_async(jid, user)
        equity_curves[jid] = list(result.get("equity_curve", []) or [])
        compared_results.append(result)

    from my_trader_pkg.strategy_support._backtest_helpers import compute_statistical_significance

    evidence = await backtest_comparison_evidence(compared_results, payload, required=True)
    matrix = compute_statistical_significance(equity_curves)
    return {
        "significance_matrix": matrix,
        "statistical_comparison_allowed": True,
        "comparison_differences": evidence,
        "job_ids": list(equity_curves.keys()),
        "snapshot_fingerprints": {
            str(item.get("job_id")): snapshot_fingerprint_fields(item, fallback=item.get("job"))
            for item in compared_results
            if item.get("job_id") is not None
        },
    }


@_r.get("/api/backtest/export/{job_id}/{format}")
async def backtest_export(
    job_id: str,
    format: str,
    user: User = Depends(get_current_user),
) -> Any:
    """P1-5: 导出回测报告为 PDF/HTML/XLSX/CSV/JSON/ZIP/PARQUET 格式。

    Args:
        job_id: 回测任务 ID
        format: 导出格式 (pdf/html/xlsx/csv/json/zip/parquet)

    Returns:
        对应格式的文件流，Content-Disposition 头触发下载

    2026-07-22:
      - ``zip``: stdlib zipfile 打包 trades.csv + equity.csv + metrics.json
        + params.json (parameters 取自 job 记录).
      - ``parquet``: trades 表 (无 trades 时退 equity 表) 转 parquet, 依赖
        pandas+pyarrow (pyproject.toml lakehouse/e2e extras 已声明), 缺失 → 503;
        响应头 ``X-Parquet-Table: trades|equity`` 标明表内容.
    A-8 (2026-09-15): zip/parquet/xlsx/pdf 的重计算构建下沉 asyncio.to_thread,
      防冻结事件循环 (与 D-9 家族同口径)。
    """
    return await build_backtest_export_response(job_id, format, user)


# HTML/PDF 共用已有报告模板。
from web_monitor.routers.backtest_report_html import _generate_backtest_report_html
