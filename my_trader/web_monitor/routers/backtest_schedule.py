"""回测批量调度。"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field

try:
    from my_trader_pkg.ipc import messages as ipc_msgs
    from my_trader_pkg.engine.persistence import BacktestJobRepo

    from ..audit_log import write_audit_log
    from ..auth import User, get_current_user, require_admin
    from ..ipc_bridge import COMMAND_TIMEOUT_SEC, get_bridge
    from .backtest_common import (
        _A_STOCK_SYMBOL_RE,
        _BACKTEST_JOBS_MAX,
        _BATCH_DISPATCH_CONCURRENCY,
        _DATE_RE,
        _STRATEGY_ID_RE,
        _SUPPORTED_ADVANCED_RUN,
        _VALID_DATA_TYPE,
        _XT_PERIODS_WIRE,
        _backtest_jobs,
        _batch_dispatch_tasks,
        _parse_float_field,
        _reject_unwired_advanced_options,
        _strip_empty_string_params,
        _trim_lru_with_db,
        _validate_backtest_run_payload,
        _validate_exec_algorithms,
        _validate_extra_venues,
        _validate_fill_model,
        _validate_latency_model,
        _validate_per_venue_configs,
        _validate_sizing,
        _validate_strategies,
        _validate_venue_config,
        validate_conditional_orders,
        compute_query_snapshot_hash,
        compute_strategy_commit_sha,
        compute_strategy_commit_sha_async,
        logger,
    )
except ImportError:
    from my_trader_pkg.ipc import messages as ipc_msgs
    from my_trader_pkg.engine.persistence import BacktestJobRepo

    from web_monitor.audit_log import write_audit_log
    from web_monitor.auth import User, require_admin
    from web_monitor.ipc_bridge import COMMAND_TIMEOUT_SEC, get_bridge
    from web_monitor.routers.backtest_common import (
        _A_STOCK_SYMBOL_RE,
        _BACKTEST_JOBS_MAX,
        _BATCH_DISPATCH_CONCURRENCY,
        _DATE_RE,
        _STRATEGY_ID_RE,
        _SUPPORTED_ADVANCED_RUN,
        _VALID_DATA_TYPE,
        _XT_PERIODS_WIRE,
        _backtest_jobs,
        _batch_dispatch_tasks,
        _parse_float_field,
        _reject_unwired_advanced_options,
        _strip_empty_string_params,
        _trim_lru_with_db,
        _validate_backtest_run_payload,
        _validate_exec_algorithms,
        _validate_extra_venues,
        _validate_fill_model,
        _validate_latency_model,
        _validate_per_venue_configs,
        _validate_sizing,
        _validate_strategies,
        _validate_venue_config,
        validate_conditional_orders,
        compute_query_snapshot_hash,
        compute_strategy_commit_sha,
        compute_strategy_commit_sha_async,
        logger,
    )

logger = logging.getLogger(__name__)

backtest_schedule_router = APIRouter(tags=["backtest_schedule"])


# ── 响应模型（response_model_debt 清偿 2026-10-18 批）────────────────────────
# 逐站按处理器真实返回键集建模；分支差异用可空字段承接（**不用**
# response_model_exclude_none —— 原始响应本就含 null 值键，剔 None 会删键 = 缩水）。
# 行结构由用户配置决定者保留 dict[str, Any] 原始行。


class BacktestBatchOut(BaseModel):
    """POST /api/backtest/batch 响应（来源：端点字面量 {"job_ids": [...]}）。"""

    job_ids: list[str] = Field(description="已落库 PENDING 的 job id 列表（顺序同入参 configs）")


class BacktestScheduleOut(BaseModel):
    """定时回测任务 describe() 投影（来源：ScheduledBacktest.to_dict() + 运行态 2 键）。"""

    schedule_id: str = Field(description="定时任务 id（bts-<12hex>）")
    name: str = Field(description="任务名")
    cron_expression: str = Field(description="cron 表达式")
    backtest_config: dict[str, Any] = Field(description="回测配置原始行（/run schema 字段集）")
    created_at: str = Field(description="创建时间 ISO8601（Asia/Shanghai）")
    created_by: str = Field(description="创建者用户名")
    enabled: bool = Field(description="用户 enabled 偏好（持久化值，非运行态）")
    last_run_at: str | None = Field(description="上次触发时间；未跑过为 null")
    last_run_status: str | None = Field(
        description="SUCCESS/FAILED/RUNNING/CANCELLED；未跑过为 null"
    )
    last_run_job_id: str | None = Field(description="上次触发的 job id；未跑过为 null")
    last_run_trace_id: str | None = Field(description="上次触发的 run_trace_id；未跑过为 null")
    last_error: str | None = Field(description="上次失败原因；无错误为 null")
    next_run_at: str | None = Field(description="下次触发时间；web-only 模式恒 null")
    run_count: int = Field(description="累计触发次数")
    automatic_execution: bool = Field(description="本进程调度循环是否自动执行")
    automatic_execution_reason: str | None = Field(
        default=None, description="不自动执行的原因（web_only_mode）；自动执行分支为 null"
    )


class BacktestScheduleDeleteOut(BaseModel):
    """DELETE /api/backtest/schedule/{id} 响应（来源：端点字面量）。"""

    status: Literal["deleted"] = Field(description="固定字面量")
    schedule_id: str = Field(description="被删除的任务 id")


class BacktestScheduleTriggerOut(BaseModel):
    """POST /api/backtest/schedule/{id}/trigger 响应（来源：trigger_now 三分支）。

    NOT_FOUND 分支由端点转 404；余三分支键集为 {status} / {status, job_id} /
    {status, schedule_id}，故两个 id 声明可空。
    """

    status: Literal["STOPPED", "ALREADY_RUNNING", "TRIGGERED"] = Field(description="触发结果")
    job_id: str | None = Field(default=None, description="ALREADY_RUNNING 时的 job id")
    schedule_id: str | None = Field(default=None, description="TRIGGERED 时被触发的任务 id")


@backtest_schedule_router.post("/api/backtest/batch", response_model=BacktestBatchOut)
async def backtest_batch(
    payload: dict[str, Any], user: User = Depends(require_admin)
) -> dict[str, Any]:
    """批量提交回测任务.

    MED-08 修复 (2026-07-16): 旧实现 50 个 config 串行 ``await bridge.send_command``,
    最坏 150s, 30s 中间件超时产生 PENDING 孤儿. 改为两阶段:
      Phase 1: 校验 + wire schema 校验 + 批量写 DB (PENDING) + 写内存表 (LOW-06:
               _validate_backtest_run_payload 在 upsert_job 之前, 校验失败直接 400
               不留 PENDING 孤儿).
      Phase 2: HTTP 立即返回 job_ids (不等 IPC 转发完成).
      Phase 3: 后台 asyncio.gather 并发转发 (Semaphore(10) 限流), 转发失败的 job
               标记 DB status='failed' reason='ipc dispatch failed'.
    """
    configs = payload.get("configs", [])
    if not isinstance(configs, list) or len(configs) == 0:
        raise HTTPException(status_code=400, detail="configs 必须是非空数组")
    if len(configs) > 50:
        raise HTTPException(status_code=400, detail="单次批量提交最多 50 个回测")

    bridge = get_bridge()
    if bridge is None:
        raise HTTPException(status_code=502, detail="IPC bridge unavailable (Engine offline)")

    # Phase 1a: 校验所有 cfg + wire schema 校验, 构造 job dict (不写 DB).
    # 全部校验通过后再批量写 DB, 避免中途某个 cfg 校验失败时已写入的 PENDING job
    # 成为孤儿 (dispatch task 在 loop 之后才创建, 校验失败时不会 dispatch).
    # LOW-06 修复: _validate_backtest_run_payload 必须在 upsert_job 之前.
    jobs_to_dispatch: list[dict[str, Any]] = []
    job_ids: list[str] = []
    for cfg in configs:
        if not isinstance(cfg, dict):
            raise HTTPException(status_code=400, detail="configs[*] 必须是 dict")
        _reject_unwired_advanced_options(
            cfg, endpoint="/api/backtest/batch", supported=_SUPPORTED_ADVANCED_RUN
        )
        # 与 backtest_run 同样的字段校验 (内联, 避免引入循环依赖).
        strategy_id = str(cfg.get("strategy_id") or "").strip()
        if not _STRATEGY_ID_RE.match(strategy_id):
            raise HTTPException(
                status_code=400,
                detail=f"strategy_id must match [a-zA-Z0-9_-]{{1,64}}: {strategy_id!r}",
            )
        symbol = str(cfg.get("symbol") or "").strip()
        if not _A_STOCK_SYMBOL_RE.match(symbol):
            raise HTTPException(
                status_code=400,
                detail=f"Invalid A-stock symbol (expect 600000.SH / 000001.SZ / 688001.BJ): {symbol!r}",
            )
        start_date = str(cfg.get("start_date") or "").strip()
        end_date = str(cfg.get("end_date") or "").strip()
        if start_date and not _DATE_RE.match(start_date):
            raise HTTPException(status_code=400, detail="start_date must be YYYY-MM-DD")
        if end_date and not _DATE_RE.match(end_date):
            raise HTTPException(status_code=400, detail="end_date must be YYYY-MM-DD")
        # I2-005/I2-006 (2026-08-16): 与 /run 主路径同口径 — 非数字 400, NaN 400
        initial_capital = _parse_float_field(cfg, "initial_capital", 0.0, min_val=0.0, max_val=1e12)
        parameters = cfg.get("parameters") or {}
        if not isinstance(parameters, dict):
            raise HTTPException(status_code=400, detail="parameters must be a dict")
        # D-8 修复 (2026-08-04): 拆分调度路径同样过滤向导草稿空串参数,
        # 与 /run 主路径口径一致.
        parameters = _strip_empty_string_params(parameters)
        if len(parameters) > 50:
            raise HTTPException(status_code=400, detail="Too many parameters (max 50)")
        venue_config = _validate_venue_config(cfg.get("venue_config"))
        fill_model = _validate_fill_model(cfg.get("fill_model"))
        latency_model = _validate_latency_model(cfg.get("latency_model"))
        data_type = cfg.get("data_type")
        if data_type is not None:
            data_type = str(data_type).lower()
            if data_type not in _VALID_DATA_TYPE:
                raise HTTPException(
                    status_code=400, detail=f"data_type must be one of {sorted(_VALID_DATA_TYPE)}"
                )
        # I2-032 (2026-08-16): 批量路径透传 data_period (与 /run 口径一致 —
        # 旧实现 cfg 里传了也静默丢弃, Engine 走 legacy 默认周期).
        data_period = cfg.get("data_period")
        if data_period is not None:
            data_period = str(data_period).strip().lower()
            if data_period not in _XT_PERIODS_WIRE:
                raise HTTPException(
                    status_code=400,
                    detail="data_period must be one of 1m/5m/15m/30m/60m/1d/1w/1M",
                )
        # BUG-BT-602 (审计 2026-08-19): 批量路径补齐高级字段 (此前白名单缺九键,
        # 批量重跑与单任务 /run 复现口径分叉 —— adjust_mode/fill_price_mode 恒走
        # 默认 none/close, data_source/多策略/多账户/算法/universe 静默丢弃,
        # 版本绑定字段 strategy_commit_sha/query_snapshot_hash 与 run_trace_id 缺失).
        # 校验逻辑与 /run 主路径逐字对齐 (同正则/同枚举/同上限).
        data_source = cfg.get("data_source")
        if data_source is not None:
            data_source = str(data_source).strip()
            if not data_source or len(data_source) > 500:
                raise HTTPException(
                    status_code=400, detail="data_source must be str (max 500 chars)"
                )
        fill_price_mode = cfg.get("fill_price_mode", "close")
        if fill_price_mode not in {"close", "next_open"}:
            raise HTTPException(
                status_code=400, detail="fill_price_mode must be 'close' or 'next_open'"
            )
        adjust_mode = cfg.get("adjust_mode", "none")
        if adjust_mode not in {"none", "front", "back"}:
            raise HTTPException(
                status_code=400, detail="adjust_mode must be 'none', 'front', or 'back'"
            )
        strategies = _validate_strategies(cfg.get("strategies"))
        per_venue_configs = _validate_per_venue_configs(cfg.get("per_venue_configs"))
        exec_algorithms = _validate_exec_algorithms(cfg.get("exec_algorithms"))
        conditional_orders = validate_conditional_orders(cfg, symbol=symbol)
        sizing_method, sizing_params = _validate_sizing(
            cfg.get("sizing_method"), cfg.get("sizing_params")
        )
        extra_venues = _validate_extra_venues(cfg.get("extra_venues"))
        universe = cfg.get("universe")
        if universe is not None:
            if not isinstance(universe, dict):
                raise HTTPException(status_code=400, detail="universe must be a dict")
            u_type = str(universe.get("type") or "").strip()
            if u_type not in {"predefined", "industry", "concept", "custom"}:
                raise HTTPException(
                    status_code=400,
                    detail="universe.type must be one of predefined / industry / concept / custom",
                )
            u_max = universe.get("max_size")
            if u_max is not None:
                try:
                    u_max = int(u_max)
                except (TypeError, ValueError, OverflowError) as exc:
                    raise HTTPException(
                        status_code=400, detail="universe.max_size must be int"
                    ) from exc
                if u_max < 1 or u_max > 500:
                    raise HTTPException(status_code=400, detail="universe.max_size in [1, 500]")

        from my_trader_pkg.common.tracing import new_run_trace_id

        job_id = uuid.uuid4().hex
        run_trace_id = new_run_trace_id()
        job: dict[str, Any] = {
            "job_id": job_id,
            "run_trace_id": run_trace_id,
            "operator": user.username,
            "engine": "nt",
            "strategy_id": strategy_id,
            "symbol": symbol,
            "start_date": start_date,
            "end_date": end_date,
            "initial_capital": initial_capital,
            "parameters": parameters,
            "status": "PENDING",
            "progress": 0.0,
            "created_at": int(time.time() * 1000),
            "venue_config": venue_config,
            "fill_model": fill_model,
            "latency_model": latency_model,
            "data_type": data_type,
            "data_period": data_period,
            "data_source": data_source,
            "fill_price_mode": fill_price_mode,
            "adjust_mode": adjust_mode,
            "strategies": strategies,
            "per_venue_configs": per_venue_configs,
            "exec_algorithms": exec_algorithms,
            "conditional_orders": conditional_orders,
            "sizing_method": sizing_method,
            "sizing_params": sizing_params,
            "extra_venues": extra_venues,
            "universe": universe,
            # BUG-BT-602: G-02 版本绑定字段与 /run 口径对齐。
            # B7a-05: git 探针走 async 包装, 首次 spawn 不再阻塞事件循环。
            "strategy_commit_sha": await compute_strategy_commit_sha_async(),
            "query_snapshot_hash": compute_query_snapshot_hash(
                {
                    "symbol": symbol,
                    "start_date": start_date,
                    "end_date": end_date,
                    "data_type": data_type,
                    "data_source": data_source,
                    "parameters": parameters,
                    "data_period": data_period,
                    "adjust_mode": adjust_mode,
                    "fill_price_mode": fill_price_mode,
                    "universe": universe,
                    "venue_config": venue_config,
                    "fill_model": fill_model,
                    "latency_model": latency_model,
                    "per_venue_configs": per_venue_configs,
                    "exec_algorithms": exec_algorithms,
                    "conditional_orders": conditional_orders,
                    "sizing_method": sizing_method,
                    "sizing_params": sizing_params,
                    "extra_venues": extra_venues,
                }
            ),
        }
        # LOW-06 修复: wire schema 校验在 upsert_job 之前, 校验失败直接 400 不留 PENDING 孤儿
        _validate_backtest_run_payload(job)
        jobs_to_dispatch.append(job)
        job_ids.append(job_id)

    # Phase 1b: 全部校验通过, 批量写 DB (PENDING) + 内存表 + 审计日志.
    for job in jobs_to_dispatch:
        from my_trader_pkg.adapters.backtest_reproducibility import build_job_manifest

        job["job_manifest"] = build_job_manifest(
            job, engine="nt", semantic_mode="execution_fidelity", evidence_status="pending"
        )
        _backtest_jobs[job["job_id"]] = job
        BacktestJobRepo.upsert_job(job)
        _trim_lru_with_db(_backtest_jobs, _BACKTEST_JOBS_MAX, BacktestJobRepo.delete)
        write_audit_log(
            "BACKTEST_RUN",
            {
                "job_id": job["job_id"],
                "strategy_id": job["strategy_id"],
                "operator": user.username,
                "batch": True,
            },
        )

    # Phase 2: HTTP 立即返回 job_ids (不等 IPC 转发完成).
    # Phase 3: 后台并发转发, 转发失败的 job 标记 FAILED reason='ipc dispatch failed'.
    dispatch_task = asyncio.get_running_loop().create_task(
        _dispatch_batch_ipc(jobs_to_dispatch, bridge, user.username)
    )
    _batch_dispatch_tasks.add(dispatch_task)

    def _on_dispatch_done(t: asyncio.Task[None]) -> None:
        _batch_dispatch_tasks.discard(t)
        if not t.cancelled():
            t.exception()  # 取回异常标记为已检索, 防 "never retrieved" 警告

    dispatch_task.add_done_callback(_on_dispatch_done)
    return {"job_ids": job_ids}


async def _dispatch_batch_ipc(jobs: list[dict[str, Any]], bridge: Any, operator: str) -> None:
    """MED-08 修复 (2026-07-16): backtest_batch 后台并发 IPC 转发.

    用 ``asyncio.Semaphore(_BATCH_DISPATCH_CONCURRENCY)`` 限流并发数 (默认 10),
    ``asyncio.gather(..., return_exceptions=True)`` 并发转发所有 job. 转发失败
    (异常 / ack.success=False) 的 job 标记 DB status='FAILED' reason='ipc dispatch failed',
    不抛异常 (避免一个 job 失败影响其他 job 的转发).
    """
    sem = asyncio.Semaphore(_BATCH_DISPATCH_CONCURRENCY)

    async def _forward_one(job: dict[str, Any]) -> None:
        job_id = job["job_id"]
        async with sem:
            try:
                ack = await bridge.send_command(
                    ipc_msgs.CMD_BACKTEST_RUN, job, timeout=COMMAND_TIMEOUT_SEC
                )
            except Exception as e:
                logger.warning(f"batch CMD_BACKTEST_RUN 转发失败 (job={job_id}): {e}")
                _backtest_jobs[job_id]["status"] = "FAILED"
                # I2-033 (2026-08-16): error 落库/回显脱敏 (异常原文只进日志)
                _backtest_jobs[job_id]["error"] = "ipc dispatch failed (详见服务端日志)"
                BacktestJobRepo.upsert_job(_backtest_jobs[job_id])
                return
            # AUDIT-2026-07-17-R2 BE-07 site2 修复: 同 site1, ack 默认值必须 False
            # (fail-closed). 旧默认 True: 协议变更/版本不匹配时 job 永久 PENDING.
            if not ack.get("success", False):
                err = ack.get("error") or "CMD_BACKTEST_RUN rejected by Engine"
                logger.warning(f"batch CMD_BACKTEST_RUN 被 Engine 拒绝 (job={job_id}): {err}")
                _backtest_jobs[job_id]["status"] = "FAILED"
                _backtest_jobs[job_id]["error"] = f"ipc dispatch failed: {err}"
                BacktestJobRepo.upsert_job(_backtest_jobs[job_id])

    await asyncio.gather(*[_forward_one(j) for j in jobs], return_exceptions=True)


# ── 定时回测 CRUD 端点 (N-3 修复) ──────────────────────────────────────────


def _get_scheduler() -> Any:
    """获取 BacktestScheduler 单例."""
    # 单一权威导入路径 (与 web_monitor/app.py:77 对齐): python/ 恒在 sys.path,
    # 勿加 python.adapters.* fallback —— mypy 会把同一文件映射成两个模块名
    # (adapters.backtest_scheduler vs python.adapters.backtest_scheduler) 报 found twice.
    from my_trader_pkg.adapters.backtest_scheduler import get_scheduler as _gs

    return _gs()


@backtest_schedule_router.get("/api/backtest/schedule", response_model=list[BacktestScheduleOut])
async def schedule_list(user: User = Depends(require_admin)) -> list[dict[str, Any]]:
    """列出所有定时回测任务."""
    return await _get_scheduler().list_all()


@backtest_schedule_router.post("/api/backtest/schedule", response_model=BacktestScheduleOut)
async def schedule_create(
    body: dict[str, Any], user: User = Depends(require_admin)
) -> dict[str, Any]:
    """创建定时回测任务.

    Body: {"name": str, "cron_expression": str, "backtest_config": dict}
    """
    name = str(body.get("name") or "").strip()
    if not name or len(name) > 200:
        raise HTTPException(status_code=400, detail="name 必填, 最长 200 字符")
    cron_expression = str(body.get("cron_expression") or "").strip()
    if not cron_expression:
        raise HTTPException(status_code=400, detail="cron_expression 必填")
    backtest_config = body.get("backtest_config")
    if not isinstance(backtest_config, dict):
        raise HTTPException(status_code=400, detail="backtest_config 必须是 dict")
    # I2-031 (2026-08-16): backtest_config 字段级校验 — 旧实现仅验 dict, 坏配置
    # 静默入库直到触发时才失败 (scheduler._run_backtest_sync 落 FAILED 无提醒).
    cfg_sid = str(backtest_config.get("strategy_id") or "").strip()
    if not _STRATEGY_ID_RE.match(cfg_sid):
        raise HTTPException(
            status_code=400, detail="backtest_config.strategy_id must match [a-zA-Z0-9_-]{1,64}"
        )
    cfg_symbol = backtest_config.get("symbol")
    if cfg_symbol is not None:
        cfg_symbol = str(cfg_symbol).strip()
        if not _A_STOCK_SYMBOL_RE.match(cfg_symbol):
            raise HTTPException(
                status_code=400,
                detail=f"backtest_config.symbol 格式非法: {cfg_symbol!r}",
            )
    for _dk in ("start_date", "end_date"):
        _dv = backtest_config.get(_dk)
        if _dv is not None and not _DATE_RE.match(str(_dv).strip()):
            raise HTTPException(status_code=400, detail=f"backtest_config.{_dk} must be YYYY-MM-DD")
    try:
        sched = await _get_scheduler().create(
            name=name,
            cron_expression=cron_expression,
            backtest_config=backtest_config,
            created_by=user.username,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    write_audit_log(
        "BACKTEST_SCHEDULE_CREATE",
        {"schedule_id": sched.schedule_id, "name": name, "operator": user.username},
    )
    return _get_scheduler().describe(sched)


@backtest_schedule_router.get(
    "/api/backtest/schedule/{schedule_id}", response_model=BacktestScheduleOut
)
async def schedule_get(schedule_id: str, user: User = Depends(require_admin)) -> dict[str, Any]:
    """获取单个定时回测任务详情."""
    sched = await _get_scheduler().get(schedule_id)
    if sched is None:
        raise HTTPException(status_code=404, detail=f"schedule {schedule_id} not found")
    return _get_scheduler().describe(sched)


@backtest_schedule_router.put(
    "/api/backtest/schedule/{schedule_id}", response_model=BacktestScheduleOut
)
async def schedule_update(
    schedule_id: str, body: dict[str, Any], user: User = Depends(require_admin)
) -> dict[str, Any]:
    """更新定时回测任务 (当前仅支持 enabled 字段)."""
    # I2-029/I2-030 (2026-08-16): 白名单 + bool 严格校验 — 旧实现 `**body` 直透
    # scheduler.update, 未知字段 ValueError → 500, 且 "false" 字符串被 bool() 判 True
    # (静默启用定时任务).
    _unknown = set(body) - {"enabled"}
    if _unknown:
        raise HTTPException(status_code=400, detail=f"不支持的更新字段: {sorted(_unknown)}")
    _enabled = body.get("enabled")
    if _enabled is not None and not isinstance(_enabled, bool):
        raise HTTPException(status_code=400, detail="enabled 必须是布尔值")
    sched = await _get_scheduler().update(schedule_id, **body)
    if sched is None:
        raise HTTPException(status_code=404, detail=f"schedule {schedule_id} not found")
    write_audit_log(
        "BACKTEST_SCHEDULE_UPDATE",
        {"schedule_id": schedule_id, "changes": body, "operator": user.username},
    )
    return _get_scheduler().describe(sched)


@backtest_schedule_router.delete(
    "/api/backtest/schedule/{schedule_id}", response_model=BacktestScheduleDeleteOut
)
async def schedule_delete(schedule_id: str, user: User = Depends(require_admin)) -> dict[str, Any]:
    """删除定时回测任务."""
    ok = await _get_scheduler().delete(schedule_id)
    if not ok:
        raise HTTPException(status_code=404, detail=f"schedule {schedule_id} not found")
    write_audit_log(
        "BACKTEST_SCHEDULE_DELETE", {"schedule_id": schedule_id, "operator": user.username}
    )
    return {"status": "deleted", "schedule_id": schedule_id}


@backtest_schedule_router.post(
    "/api/backtest/schedule/{schedule_id}/trigger",
    response_model=BacktestScheduleTriggerOut,
)
async def schedule_trigger(schedule_id: str, user: User = Depends(require_admin)) -> dict[str, Any]:
    """立即触发一次定时回测任务 (不影响 cron 调度)."""
    result = await _get_scheduler().trigger_now(schedule_id)
    if result.get("status") == "NOT_FOUND":
        raise HTTPException(status_code=404, detail=f"schedule {schedule_id} not found")
    write_audit_log(
        "BACKTEST_SCHEDULE_TRIGGER",
        {"schedule_id": schedule_id, "operator": user.username, "result": result},
    )
    return result
