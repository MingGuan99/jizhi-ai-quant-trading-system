"""回测任务管理。"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import time
import uuid
from typing import Any, Literal

from fastapi import APIRouter, Body, Depends, Header, HTTPException, Request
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
        _DATE_RE,
        _JOB_ACTIVE_STATUSES,
        _SHARED_MAX_TOKENS,
        _SHARED_SAFE_FIELDS,
        _SHARED_TOKEN_TTL,
        _STRATEGY_ID_RE,
        _SUPPORTED_ADVANCED_RUN,
        _VALID_DATA_TYPE,
        _XT_PERIODS_WIRE,
        _append_share_access,
        _backtest_jobs,
        backtest_advanced_capability_snapshot,
        _backtest_results,
        _backtest_shared,
        _check_job_owner_async,
        _ensure_job_owner_loaded_async,
        _filter_jobs_by_owner,
        _get_result_with_db_fallback_async,
        _grid_jobs,
        _grid_tasks,
        _normalize_shared_entry,
        _parse_float_field,
        _reject_unwired_advanced_options,
        _strip_empty_string_params,
        _trim_lru_with_db,
        _validate_backtest_run_payload,
        _validate_exec_algorithms,
        _validate_fill_model,
        _validate_json_body,
        _validate_latency_model,
        _validate_per_venue_configs,
        _validate_sizing,
        _validate_extra_venues,
        _validate_strategies,
        _validate_venue_config,
        _walkforward_jobs,
        _walkforward_tasks,
        compute_query_snapshot_hash,
        compute_strategy_commit_sha,
        compute_strategy_commit_sha_async,
        get_backtest_job_with_fallback_async,
        logger,
        validate_conditional_orders,
    )
except ImportError:
    from my_trader_pkg.ipc import messages as ipc_msgs
    from my_trader_pkg.engine.persistence import BacktestJobRepo

    from web_monitor.audit_log import write_audit_log
    from web_monitor.auth import User, get_current_user, require_admin
    from web_monitor.ipc_bridge import COMMAND_TIMEOUT_SEC, get_bridge
    from web_monitor.routers.backtest_common import (
        _A_STOCK_SYMBOL_RE,
        _BACKTEST_JOBS_MAX,
        _DATE_RE,
        _JOB_ACTIVE_STATUSES,
        _SHARED_MAX_TOKENS,
        _SHARED_SAFE_FIELDS,
        _SHARED_TOKEN_TTL,
        _STRATEGY_ID_RE,
        _SUPPORTED_ADVANCED_RUN,
        _VALID_DATA_TYPE,
        _XT_PERIODS_WIRE,
        _append_share_access,
        _backtest_jobs,
        backtest_advanced_capability_snapshot,
        _backtest_results,
        _backtest_shared,
        _check_job_owner_async,
        _ensure_job_owner_loaded_async,
        _filter_jobs_by_owner,
        _get_result_with_db_fallback_async,
        _grid_jobs,
        _grid_tasks,
        _normalize_shared_entry,
        _parse_float_field,
        _reject_unwired_advanced_options,
        _strip_empty_string_params,
        _trim_lru_with_db,
        _validate_backtest_run_payload,
        _validate_exec_algorithms,
        _validate_fill_model,
        _validate_json_body,
        _validate_latency_model,
        _validate_per_venue_configs,
        _validate_sizing,
        _validate_extra_venues,
        _validate_strategies,
        _validate_venue_config,
        _walkforward_jobs,
        _walkforward_tasks,
        compute_query_snapshot_hash,
        compute_strategy_commit_sha,
        compute_strategy_commit_sha_async,
        get_backtest_job_with_fallback_async,
        logger,
        validate_conditional_orders,
    )

logger = logging.getLogger(__name__)

from web_monitor.public_error import internal_http, public_error_text

backtest_jobs_router = APIRouter(tags=["backtest_jobs"])


def _backtest_dedup_enabled() -> bool:
    """2.3 (2026-08-04): 重复提交去重开关 — MT_BACKTEST_DEDUP, 默认开; 设 0/false/no/off 关闭."""
    return os.getenv("MT_BACKTEST_DEDUP", "").strip().lower() not in {
        "0",
        "false",
        "no",
        "off",
    }


def _dedup_orphan_grace_ms() -> int:
    """评审修复③ (2026-08-04): 去重孤儿豁免窗口 = 2×MT_BACKTEST_TIMEOUT_SEC (毫秒).

    Engine/web 重启后内存 QUEUED 孤儿永不终态, 若继续计入去重活跃集会让
    同指纹提交永久 409. 超过该窗口的活跃 job 视为孤儿, 不参与去重."""
    try:
        return int(float(os.getenv("MT_BACKTEST_TIMEOUT_SEC", "3600"))) * 2 * 1000
    except (TypeError, ValueError, OverflowError):
        return 3600 * 2 * 1000


def _compute_run_fingerprint(
    strategy_id: str,
    symbol: str,
    start_date: str,
    end_date: str,
    data_period: Any,
    parameters: Any,
    *,
    strategies: Any = None,
    universe: Any = None,
    data_type: Any = None,
    data_source: Any = None,
    adjust_mode: Any = None,
    fill_price_mode: Any = None,
    conditional_orders: Any = None,
    sizing_method: Any = None,
    sizing_params: Any = None,
    extra_venues: Any = None,
) -> str:
    """2.3 (2026-08-04): 计算回测提交指纹 —
    sha1(strategy_id|symbol|start_date|end_date|data_period|json(params, sort_keys)
    |json(extra, sort_keys)).

    评审修复① (2026-08-04): extra 段纳入 strategies/universe/data_type/
    data_source/adjust_mode/fill_price_mode — 否则同 strategy_id/symbol 下
    bar/tick 或不同 strategies 数组会被误判同指纹 409.

    同指纹且存在活跃 (PENDING/QUEUED/RUNNING) job 时拒绝重复提交 (409);
    终态 job 不参与去重.
    """
    payload = "|".join(
        [
            str(strategy_id or ""),
            str(symbol or ""),
            str(start_date or ""),
            str(end_date or ""),
            str(data_period or ""),
        ]
    )
    payload += "|" + json.dumps(parameters or {}, sort_keys=True, ensure_ascii=False, default=str)
    payload += "|" + json.dumps(
        {
            "strategies": strategies,
            "universe": universe,
            "data_type": data_type,
            "data_source": data_source,
            "adjust_mode": adjust_mode,
            "fill_price_mode": fill_price_mode,
            "conditional_orders": conditional_orders,
            "sizing_method": sizing_method,
            "sizing_params": sizing_params,
            "extra_venues": extra_venues,
        },
        sort_keys=True,
        ensure_ascii=False,
        default=str,
    )
    return hashlib.sha1(payload.encode("utf-8"), usedforsecurity=False).hexdigest()


# ── 响应模型（response_model_debt 清偿 2026-10-26 批 Q17）──────────────────
# 逐站按处理器真实返回键集建模；多分支差异用可空字段承接（**不用**
# response_model_exclude_none）；回测 result 行（equity_curve/trades/metrics）
# 由 runner 权威产出，保持 dict 原始行不复制 schema。


class BacktestRunOut(BaseModel):
    """POST /api/backtest/run 响应（来源：端点字面量）。"""

    job_id: str = Field(description="新建 job id")
    run_trace_id: str = Field(description="运行链路 trace id")


class StrategiesOut(BaseModel):
    """GET /api/backtest/strategies 响应（来源：端点多分支字面量并集）。"""

    strategies: list[dict[str, Any]] = Field(description="策略目录行")
    warming_up: bool | None = Field(default=None, description="目录预热中；正常分支为 null")
    error: str | None = Field(default=None, description="strategies_unavailable；正常分支为 null")


class PrecheckOut(BaseModel):
    """POST /api/backtest/precheck 响应（来源：端点字面量，红黄绿三态）。"""

    ok: bool = Field(description="无红态检查为 true")
    level: str = Field(description="red / yellow / green")
    checks: list[dict[str, Any]] = Field(description="逐项检查行（level/code/message）")
    symbols: list[Any] = Field(description="预检标的清单")
    data_type: Any = Field(description="数据类型")
    data_source: Any = Field(description="数据来源")


class JobsListOut(BaseModel):
    """GET /api/backtest/jobs 响应（来源：端点字面量）。"""

    jobs: list[dict[str, Any]] = Field(description="任务行（owner 过滤后）")


class BacktestCancelOut(BaseModel):
    """POST /api/backtest/cancel/{job_id} 响应（来源：端点分支字面量并集）。

    kind 仅 walkforward/grid 分支携带；普通 job 分支序列化为 null。
    （P0-04 2026-11-03: research 分支随 qlib 泳道退役删除。）
    """

    job_id: str = Field(description="被取消的 job id")
    status: Literal["CANCELLED"] = Field(description="固定 CANCELLED")
    kind: str | None = Field(default=None, description="walkforward/grid；普通 job 为 null")


class BacktestReportOut(BaseModel):
    """GET /api/backtest/report/{job_id} 响应（来源：端点字面量）。"""

    job_id: str = Field(description="job id")
    report: dict[str, Any] = Field(description="回测报告（runner 权威产出）")


class BacktestShareOut(BaseModel):
    """POST /api/backtest/share/{job_id} 响应（来源：端点字面量）。"""

    token: str = Field(description="分享 token")
    url: str = Field(description="分享只读访问路径")
    expires_in_hours: float = Field(description="有效期（小时）")
    password_protected: bool = Field(description="是否设了访问密码")


class BacktestSharesListOut(BaseModel):
    """GET /api/backtest/shares 响应（来源：端点字面量；不含 password_hash/salt）。"""

    job_id: str = Field(description="job id")
    shares: list[dict[str, Any]] = Field(description="有效分享行（token/created_at/expires_at 等）")


class BacktestShareRevokeOut(BaseModel):
    """DELETE /api/backtest/share/{token} 响应（来源：端点字面量）。"""

    revoked: Literal[True] = Field(description="固定 true")
    token: str = Field(description="被撤销的 token")
    job_id: str = Field(description="关联 job id")


class BacktestShareAccessLogOut(BaseModel):
    """GET /api/backtest/share/{token}/access-log 响应（来源：端点字面量）。"""

    token: str = Field(description="分享 token")
    job_id: str = Field(description="关联 job id")
    access_log: list[Any] = Field(description="访问日志行（含失败尝试）")
    access_count: int = Field(description="访问次数")


class BacktestBatchDeleteOut(BaseModel):
    """POST /api/backtest/batch_delete 响应（来源：端点字面量）。"""

    deleted: list[str] = Field(description="成功删除的 job id")
    failed: list[dict[str, Any]] = Field(description="逐条失败行（job_id/error）")


class BacktestBatchControlOut(BaseModel):
    """POST /api/backtest/batch_control 响应（来源：端点字面量）。"""

    action: str = Field(description="pause / resume / cancel")
    ok: list[str] = Field(description="成功施加动作的 job id")
    failed: list[dict[str, Any]] = Field(description="逐条失败行（job_id/status/detail）")


class BacktestNotesOut(BaseModel):
    """GET/PUT /api/backtest/result/{job_id}/notes 响应（来源：端点字面量）。"""

    job_id: str = Field(description="job id")
    notes: str = Field(description="备注文本（未设置为空串）")


@backtest_jobs_router.post("/api/backtest/run", response_model=BacktestRunOut)
async def backtest_run(req: Request, user: User = Depends(require_admin)) -> dict[str, Any]:
    # L-30 修复 (2026-07-21): 走 wire schema helper 做 JSON 解析 + dict 校验.
    body = await _validate_json_body(req, endpoint_name="/api/backtest/run")
    # R2-08/T04 (2026-09-19): /run 已接通 conditional_orders ⇒ 从拒绝表放行该键
    # （其余高级键继续拒绝；其它端点不带 supported，保持 fail-closed）。
    _reject_unwired_advanced_options(
        body, endpoint="/api/backtest/run", supported=_SUPPORTED_ADVANCED_RUN
    )
    strategy_id = str(body.get("strategy_id") or "").strip()
    # M-20 审计修复: strategy_id 走字符集正则, 不再仅校验长度
    if not _STRATEGY_ID_RE.match(strategy_id):
        raise HTTPException(
            status_code=400,
            detail="strategy_id must match [a-zA-Z0-9_-]{1,64}",
        )
    symbol = str(body.get("symbol") or "").strip()
    # M-19 审计修复: A 股 symbol 强制交易所后缀 (600000.SH / 000001.SZ / 688001.BJ)
    if not _A_STOCK_SYMBOL_RE.match(symbol):
        raise HTTPException(
            status_code=400,
            detail=f"Invalid A-stock symbol (expect 600000.SH / 000001.SZ / 688001.BJ): {symbol!r}",
        )
    # R2-08/T04 (2026-09-19): 条件单提交期校验（fail-closed，§1.4 + §8）。
    # 必须在任何外部工作之前；拒绝码以 CONDITIONAL_ORDER_* 前缀回前端。
    # 返回 wire 原样列表供 job 透传（Engine 侧以同一纯函数再解析，IPC 边界不信任上游）。
    conditional_orders = validate_conditional_orders(body, symbol=symbol)
    # 快照哈希只在**真的带条件单**时并入该键 —— 保证既有（无条件单）job 的
    # query_snapshot_hash 字节不变，避免无关基线漂移；
    # 带条件单时口径必须随之变化（改了触发参数就是改了回测语义）。
    _cond_hash_extra: dict[str, Any] = (
        {"conditional_orders": conditional_orders} if conditional_orders else {}
    )
    start_date = str(body.get("start_date") or "").strip()
    end_date = str(body.get("end_date") or "").strip()
    if start_date and not _DATE_RE.match(start_date):
        raise HTTPException(status_code=400, detail="start_date must be YYYY-MM-DD")
    if end_date and not _DATE_RE.match(end_date):
        raise HTTPException(status_code=400, detail="end_date must be YYYY-MM-DD")
    # 2.4 (2026-08-04): 日期顺序校验 — start_date 不得晚于 end_date
    # (YYYY-MM-DD 定长格式下字符串比较与日期比较等价); 下游 resolve_time_range
    # 另有 ValueError 兜底.
    if start_date and end_date and start_date > end_date:
        raise HTTPException(
            status_code=400,
            detail=f"start_date 不能晚于 end_date: {start_date} > {end_date}",
        )
    # I2-005/I2-006 (2026-08-16): 裸 float() 对 "abc" 抛 500、对 NaN 放行; 收敛到
    # 公共解析 helper (非数字/NaN/Inf/越界一律 400).
    initial_capital = _parse_float_field(body, "initial_capital", 0.0, min_val=0.0, max_val=1e12)
    parameters = body.get("parameters") or {}
    if not isinstance(parameters, dict):
        raise HTTPException(status_code=400, detail="parameters must be a dict")
    # D-8 修复 (2026-08-04): 向导草稿空串参数必须先过滤再入库/下发 ——
    # 空串原样透传会绕过 Engine 默认值填充直达策略校验 → ValueError →
    # ENGINE_CRASH (E2E 铁证: job 35b70d56 同批). 合法参数 (数字/布尔/非空串) 不受影响.
    parameters = _strip_empty_string_params(parameters)
    if len(parameters) > 50:
        raise HTTPException(status_code=400, detail="Too many parameters (max 50)")

    # V2.8: 高级配置字段, 全部可选, 向后兼容旧表单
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
    # G2 能力暴露 (2026-07-18): 透传 data_source 进 job dict — runner
    # (backtest_runner.py job.get("data_source")) 与 load_data 早已支持
    # CSV / Parquet（replay:// 已随 HXMR .bin 链退役, 2026-08-18 显式报错）, 此前 run 路由未接收导致前端配置静默失效.
    # 校验口径与 walkforward 路由一致 (str, 非空, ≤500 chars).
    data_source = body.get("data_source")
    if data_source is not None:
        data_source = str(data_source).strip()
        if not data_source or len(data_source) > 500:
            raise HTTPException(status_code=400, detail="data_source must be str (max 500 chars)")

    # B1/B2 (2026-07-21): 成交价假设与复权模式透传
    fill_price_mode = body.get("fill_price_mode", "close")
    if fill_price_mode not in {"close", "next_open"}:
        raise HTTPException(
            status_code=400, detail="fill_price_mode must be 'close' or 'next_open'"
        )
    adjust_mode = body.get("adjust_mode", "none")
    if adjust_mode not in {"none", "front", "back"}:
        raise HTTPException(
            status_code=400, detail="adjust_mode must be 'none', 'front', or 'back'"
        )

    # 2026-08-04 datadir 改造: 数据周期透传 — 可选白名单
    # (1m/5m/15m/30m/60m/1d/1w/1M), 缺省维持 legacy 行为.
    data_period = body.get("data_period")
    if data_period is not None:
        data_period = str(data_period).strip()
        if data_period not in _XT_PERIODS_WIRE:
            raise HTTPException(
                status_code=400,
                detail="data_period must be one of 1m/5m/15m/30m/60m/1d/1w/1M",
            )

    # V2.9.1: 多策略并发 — 可选 strategies 数组, 若给定则覆盖 strategy_id/symbol/parameters
    strategies = _validate_strategies(body.get("strategies"))

    # V2.10.1 / V2.10.2: 多账户 + 执行算法
    per_venue_configs = _validate_per_venue_configs(body.get("per_venue_configs"))
    exec_algorithms = _validate_exec_algorithms(body.get("exec_algorithms"))
    sizing_method, sizing_params = _validate_sizing(
        body.get("sizing_method"), body.get("sizing_params")
    )
    extra_venues = _validate_extra_venues(body.get("extra_venues"))
    if extra_venues:
        for venue in extra_venues:
            per_venue_configs.setdefault(
                venue["name"],
                {k: v for k, v in venue.items() if k not in {"name", "instrument_ids"}},
            )

    # V2.12: Universe 标的池 - 后端展开为多个 instrument 加入策略
    universe = body.get("universe")
    if universe is not None:
        if not isinstance(universe, dict):
            raise HTTPException(status_code=400, detail="universe must be a dict")
        u_type = str(universe.get("type") or "").strip()
        if u_type not in {"predefined", "industry", "concept", "custom"}:
            raise HTTPException(
                status_code=400,
                detail="universe.type must be one of predefined / industry / concept / custom",
            )
        max_size = universe.get("max_size")
        if max_size is not None:
            try:
                max_size = int(max_size)
            except (TypeError, ValueError, OverflowError) as exc:
                raise HTTPException(
                    status_code=400, detail="universe.max_size must be int"
                ) from exc
            if max_size < 1 or max_size > 500:
                raise HTTPException(status_code=400, detail="universe.max_size in [1, 500]")

    # 2.3 (2026-08-04): 重复提交去重 — 同指纹 (策略/标的/日期区间/数据周期/参数)
    # 且存在 PENDING/QUEUED/RUNNING 活跃 job 时返回 409; 终态 job 不参与去重;
    # MT_BACKTEST_DEDUP=0 可关闭.
    if _backtest_dedup_enabled():
        _fp = _compute_run_fingerprint(
            strategy_id,
            symbol,
            start_date,
            end_date,
            data_period,
            parameters,
            strategies=strategies,
            universe=universe,
            data_type=data_type,
            data_source=data_source,
            adjust_mode=adjust_mode,
            fill_price_mode=fill_price_mode,
            conditional_orders=conditional_orders,
            sizing_method=sizing_method,
            sizing_params=sizing_params,
            extra_venues=extra_venues,
        )
        _now_ms = int(time.time() * 1000)
        _grace_ms = _dedup_orphan_grace_ms()
        for _j in _backtest_jobs.values():
            if _j.get("status") not in _JOB_ACTIVE_STATUSES:
                continue
            # 评审修复③ (2026-08-04): QUEUED 孤儿豁免 — Engine/web 重启后内存中
            # 的 QUEUED/活跃孤儿永不终态, created_at 超过 2×超时上限即不参与去重,
            # 防同指纹提交被永久 409.
            try:
                _j_created = int(_j.get("created_at") or 0)
            except (TypeError, ValueError, OverflowError):
                _j_created = 0
            if _j_created and _now_ms - _j_created > _grace_ms:
                logger.warning(
                    "去重孤儿豁免: job %s 活跃超过 %sms 不参与去重 (status=%s)",
                    _j.get("job_id"),
                    _grace_ms,
                    _j.get("status"),
                )
                continue
            try:
                _jfp = _compute_run_fingerprint(
                    str(_j.get("strategy_id") or ""),
                    str(_j.get("symbol") or ""),
                    str(_j.get("start_date") or ""),
                    str(_j.get("end_date") or ""),
                    _j.get("data_period"),
                    _j.get("parameters") or {},
                    strategies=_j.get("strategies"),
                    universe=_j.get("universe"),
                    data_type=_j.get("data_type"),
                    data_source=_j.get("data_source"),
                    adjust_mode=_j.get("adjust_mode"),
                    fill_price_mode=_j.get("fill_price_mode"),
                    conditional_orders=_j.get("conditional_orders"),
                    sizing_method=_j.get("sizing_method"),
                    sizing_params=_j.get("sizing_params"),
                    extra_venues=_j.get("extra_venues"),
                )
            except (TypeError, ValueError, OverflowError):
                logger.debug("回测任务指纹计算失败，跳过去重: %r", _j.get("job_id"), exc_info=True)
                continue
            if _jfp == _fp:
                raise HTTPException(
                    status_code=409,
                    detail=(
                        "已存在相同参数的回测任务正在执行或排队 "
                        f"(job_id={_j.get('job_id')}, 状态={_j.get('status')}), "
                        "请勿重复提交; 如需强制重复提交可设 MT_BACKTEST_DEDUP=0"
                    ),
                )

    job_id = uuid.uuid4().hex
    # 全链路关联标识 (2026-08-05): 提交入口生成稳定 run_trace_id, 随 job dict
    # 透传 Engine 侧 runner 排队执行 → worker 结果产出 → ipc_bridge 回传,
    # 让一次回测的完整生命周期可凭同一 id 在日志中重建.
    from my_trader_pkg.common.tracing import new_run_trace_id

    run_trace_id = new_run_trace_id()
    logger.info(
        "回测提交 job=%s run_trace_id=%s strategy=%s symbol=%s operator=%s",
        job_id,
        run_trace_id,
        strategy_id,
        symbol,
        user.username,
    )
    job = {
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
        "data_source": data_source,
        "strategies": strategies,
        "per_venue_configs": per_venue_configs,
        "exec_algorithms": exec_algorithms,
        "sizing_method": sizing_method,
        "sizing_params": sizing_params,
        "extra_venues": extra_venues,
        # R2-08/T04 (2026-09-19): 条件单（已提交期校验；无条件单时为 None）
        "conditional_orders": conditional_orders,
        "universe": universe,
        "fill_price_mode": fill_price_mode,
        "adjust_mode": adjust_mode,
        # 2026-08-04 datadir 改造: 数据周期（xtdata 周期串）, Engine 侧
        # backtest_runner 据此对齐 BarType 与取数周期; 缺省 legacy 行为.
        "data_period": data_period,
        # G-02 (2026-07-21): 版本绑定字段 — eval-20260719 §5.3 P2 缺口.
        # strategy_commit_sha 锁定回测时的 strategy 代码版本。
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
                **_cond_hash_extra,
            }
        ),
    }
    # LOW-06 修复 (2026-07-16): _validate_backtest_run_payload 必须在 upsert_job 之前,
    # 校验失败直接 400 不留 PENDING 孤儿 (旧顺序: upsert_job → validate, 校验失败时
    # DB 已写入 PENDING 行, Engine 侧永远收不到 cancel, 重启后变成 PENDING 孤儿).
    # M-16 审计修复: IPC 边界 wire schema 最后一道校验, 防畸形 payload 进 Engine
    from my_trader_pkg.adapters.backtest_reproducibility import build_job_manifest

    job["job_manifest"] = build_job_manifest(
        job, engine="nt", semantic_mode="execution_fidelity", evidence_status="pending"
    )
    _validate_backtest_run_payload(job)
    _backtest_jobs[job_id] = job
    BacktestJobRepo.upsert_job(job)
    _trim_lru_with_db(_backtest_jobs, _BACKTEST_JOBS_MAX, BacktestJobRepo.delete)
    _trim_lru_with_db(_backtest_results, _BACKTEST_JOBS_MAX, lambda _: None)
    # H-10 审计修复: IPC 不可达 / 转发失败时返回 502 (而非旧的 200 静默), 并落 FAILED 状态
    bridge = get_bridge()
    if bridge is None:
        _backtest_jobs[job_id]["status"] = "FAILED"
        _backtest_jobs[job_id]["error"] = "IPC bridge unavailable (Engine offline)"
        BacktestJobRepo.upsert_job(_backtest_jobs[job_id])
        # I2-008 (2026-08-16): 失败分支补审计 (与 batch 路径口径一致, 失败尝试不留痕
        # 无法取证「谁在何时提交过什么」).
        write_audit_log(
            "BACKTEST_RUN",
            {
                "job_id": job_id,
                "strategy_id": job["strategy_id"],
                "operator": user.username,
                "success": False,
                "error": "IPC bridge unavailable",
            },
        )
        raise HTTPException(status_code=502, detail="IPC bridge unavailable (Engine offline)")
    try:
        ack = await bridge.send_command(ipc_msgs.CMD_BACKTEST_RUN, job, timeout=COMMAND_TIMEOUT_SEC)
    except Exception as e:
        logger.warning(f"CMD_BACKTEST_RUN 转发失败: {e}")
        _backtest_jobs[job_id]["status"] = "FAILED"
        _backtest_jobs[job_id]["error"] = "IPC forward failed (详见服务端日志)"
        BacktestJobRepo.upsert_job(_backtest_jobs[job_id])
        write_audit_log(
            "BACKTEST_RUN",
            {
                "job_id": job_id,
                "strategy_id": job["strategy_id"],
                "operator": user.username,
                "success": False,
                "error": type(e).__name__,
            },
        )
        # I2-009 (2026-08-16): 502 detail 不得透传异常原文 (可能含 socket 路径/对象 repr)
        raise HTTPException(
            status_code=502, detail="CMD_BACKTEST_RUN forward failed (详见服务端日志)"
        ) from e
    # BLK-02 修复 (2026-07-16): send_command 对 success=False ack 不抛异常,
    # 必须显式检查 ack.success, 否则 job 永久 PENDING + HTTP 200 (v1 H-10 残留).
    # AUDIT-2026-07-17-R2 BE-07 site1 修复: ack.get("success", ...) 默认值必须 False
    # (fail-closed). 旧默认 True: Engine 返回不含 success 字段的 ack (协议变更/版本不匹配)
    # 时 .get 返回 True, not True=False, 不进 FAILED 分支, job 永久 PENDING + HTTP 200.
    if not ack.get("success", False):
        err = ack.get("error") or "CMD_BACKTEST_RUN rejected by Engine"
        logger.warning(f"CMD_BACKTEST_RUN 被 Engine 拒绝: {err}")
        _backtest_jobs[job_id]["status"] = "FAILED"
        _backtest_jobs[job_id]["error"] = err
        BacktestJobRepo.upsert_job(_backtest_jobs[job_id])
        write_audit_log(
            "BACKTEST_RUN",
            {
                "job_id": job_id,
                "strategy_id": job["strategy_id"],
                "operator": user.username,
                "success": False,
                "error": str(err)[:200],
            },
        )
        # I2-009: 502 detail 脱敏 (Engine 异常原文只进日志与审计, 不进响应)
        raise HTTPException(status_code=502, detail="CMD_BACKTEST_RUN rejected (详见服务端日志)")
    write_audit_log(
        "BACKTEST_RUN",
        {
            "job_id": job_id,
            "run_trace_id": run_trace_id,
            "strategy_id": job["strategy_id"],
            "operator": user.username,
        },
    )
    return {"job_id": job_id, "run_trace_id": run_trace_id}


@backtest_jobs_router.get("/api/backtest/strategies", response_model=StrategiesOut)
async def backtest_strategies(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """返回回测可用的策略清单（来自 backtest_runner / strategies.registry，
    与 /api/strategies 不同——后者是当前正在运行的策略实例）。

    前端 BacktestView 用这个填策略下拉，避免误用 /api/strategies 拿到的
    运行态列表（registered != running）。

    B3（2026-07-24）：附带 category / description / has_schema /
    recommended_data_type，支撑策略卡片分组与参数步形态选择。
    F-P2-2（2026-07-24）：透传 schema.fields（有则带），供 ConfigWizard 动态参数表单。

    冷启动修复（2026-09-15 延迟实测）：本端点历史上首次请求会同步拉起
    strategies 全链 import（nautilus_trader+pandas 平台级冷态 ~7-17s，
    争抢时更甚）并在事件循环内阻塞，令客户端 6s 超时「假死」。
    现改为：① app lifespan 启动后台线程预热（见 app.py）；② 此处进程内
    缓存清单；③ 预热未完成时最多等 _WARMUP_WAIT_SEC，超时返回
    warming_up 标记 + 空清单（前端可重试），不再长阻塞。

    J4-19 (2026-09-22)：缓存补 TTL（_STRATEGIES_CACHE_TTL_SEC）—— 旧实现
    预热回填后永不失效，新增策略文件在进程重启前对下拉框永不可见；TTL 到期
    后在工作线程重建（预热后的重建只是注册表枚举，无冷 import 成本）。

    J4-20 (2026-09-22)：兜底异常返回补 ``error`` 显式标记（G9/funds_balance
    同款最小修）—— 旧实现 200 + 空清单与「真无策略」不可区分，前端无从提示。
    """
    # 预热完成且未过期 → 直接回缓存（绝大多数请求走这支，~ms 级）
    _cached_items = _strategies_cache["items"]
    if _cached_items is not None:
        if (
            time.monotonic() - float(_strategies_cache.get("built_at", 0.0))
            < _STRATEGIES_CACHE_TTL_SEC
        ):
            return {"strategies": _cached_items}
        # J4-19: TTL 到期 → 工作线程重建, 失败回退旧缓存 (旧数据优于空数据)
        try:
            _refreshed = await asyncio.to_thread(_build_backtest_strategies)
            _strategies_cache["items"] = _refreshed
            _strategies_cache["built_at"] = time.monotonic()
            return {"strategies": _refreshed}
        except Exception as e:
            logger.warning(f"backtest_strategies TTL 重建失败, 回退旧缓存: {e}")
            return {"strategies": _cached_items}

    try:
        # 预热进行中：限时等待后台线程完成注册（避免重复付冷 import）
        try:
            await asyncio.wait_for(_strategies_warmup_done.wait(), timeout=_WARMUP_WAIT_SEC)
        except TimeoutError:
            logger.warning(
                "backtest_strategies: 策略注册预热超时 %.1fs, 返回 warming_up 空清单",
                _WARMUP_WAIT_SEC,
            )
            return {"strategies": [], "warming_up": True}
        if _strategies_cache["items"] is not None:
            return {"strategies": _strategies_cache["items"]}
        # 预热线程宣告完成但无缓存（异常路径）→ 兜底直接构建一次
        # (J4-19: 下沉工作线程, 冷 import 不再冻结事件循环)
        items = await asyncio.to_thread(_build_backtest_strategies)
        _strategies_cache["items"] = items
        _strategies_cache["built_at"] = time.monotonic()
        return {"strategies": items}
    except Exception as e:
        logger.warning(f"backtest_strategies 失败: {e}")
        # J4-20: 显式 error 标记 (降级不伪装成「无策略」空态)
        return {"strategies": [], "error": "strategies_unavailable"}


@backtest_jobs_router.get("/api/backtest/capabilities", response_model=dict[str, Any])
async def backtest_capabilities(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """返回高级回测请求字段能力契约。

    GAP-08 四字段在 ``/api/backtest/run`` 已有 NT ``BacktestEngine`` 装配；
    未列入快照的研究编排端点仍由 API fail-closed。前端应读取此状态，与 API
    边界保持一致，不从过期的表单草稿推断能力。
    """
    return backtest_advanced_capability_snapshot()


# ── 策略清单预热（冷启动修复 2026-09-15，配套 app.py lifespan 后台线程）──
_WARMUP_WAIT_SEC = 2.0
# J4-19 (2026-09-22): 策略清单缓存 TTL —— 过期后下次请求触发工作线程重建,
# 新增策略 5 分钟内可见 (旧实现进程重启前永不可见)。重建成本为注册表枚举
# (预热后无冷 import), 无需 D-9 六期式单飞闸门。
_STRATEGIES_CACHE_TTL_SEC = 300.0
_strategies_warmup_done: asyncio.Event = asyncio.Event()
_strategies_cache: dict[str, Any] = {"items": None, "built_at": 0.0}


def _build_backtest_strategies() -> list[dict[str, Any]]:
    """同步构建策略清单（冷 import 成本所在；只应在预热线程或兜底路径调用）。"""
    from my_trader_pkg.adapters.backtest_runner import get_available_strategies

    strategies_out: list[dict[str, Any]] = []
    for s in get_available_strategies():
        row: dict[str, Any] = {
            "strategy_id": s.get("id", ""),
            "strategy_name": s.get("name", s.get("id", "")),
            "category": s.get("category") or "自定义",
            "description": s.get("description") or s.get("name") or s.get("id", ""),
            "has_schema": bool(s.get("has_schema", False)),
            "recommended_data_type": s.get("recommended_data_type") or "bar",
        }
        schema = s.get("schema")
        if isinstance(schema, dict) and isinstance(schema.get("fields"), list):
            row["schema"] = schema
        strategies_out.append(row)
    return strategies_out


def warmup_backtest_strategies(loop: asyncio.AbstractEventLoop) -> bool:
    """后台线程预热入口（app lifespan 调用）：完成冷 import + 注册并回填缓存。

    返回是否成功（失败由调用方记日志；端点在预热失败时走兜底构建路径）。
    完成后经 loop.call_soon_threadsafe 置事件，唤醒等待中的首请求。
    """
    global _strategies_cache
    try:
        items = _build_backtest_strategies()
        _strategies_cache = {"items": items, "built_at": time.monotonic()}
        return True
    except Exception as e:
        logger.warning(f"backtest_strategies 预热失败: {e}")
        return False
    finally:
        # loop 已关（进程退出竞态）时 call_soon_threadsafe 会 RuntimeError，无需唤醒
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(_strategies_warmup_done.set)


@backtest_jobs_router.post("/api/backtest/precheck", response_model=PrecheckOut)
async def backtest_precheck(
    req: Request,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """B2：提交前数据可用性预检（红黄绿）。

    入参与 ``/api/backtest/run`` 的数据相关子集对齐：
    ``symbol`` / ``start_date`` / ``end_date`` / ``data_type`` / ``data_source`` /
    可选 ``universe``（仅抽查主标的 + universe.value 提示）。

    复用 ``historical.list_dates``（不加载全量行情）。``ok=False`` 表示存在红态检查，
    前端应拦截或强提示提交。
    """
    body = await _validate_json_body(req, endpoint_name="/api/backtest/precheck")
    _reject_unwired_advanced_options(body, endpoint="/api/backtest/precheck")
    symbol = str(body.get("symbol") or "").strip()
    start_date = str(body.get("start_date") or "").strip()
    end_date = str(body.get("end_date") or "").strip()
    data_type = str(body.get("data_type") or "bar").strip().lower() or "bar"
    data_source = body.get("data_source")
    if data_source is not None:
        data_source = str(data_source).strip() or None

    checks: list[dict[str, Any]] = []
    symbols_out: list[dict[str, Any]] = []

    if not symbol:
        checks.append(
            {
                "level": "red",
                "code": "SYMBOL_REQUIRED",
                "message": "未指定交易标的",
            }
        )
    elif not _A_STOCK_SYMBOL_RE.match(symbol):
        # P1 (2026-08-04): 非法 symbol 格式快速失败 — 否则会对每个候选名
        # 逐一跑 catalog list_dates 扫描 (实测 >9s), 向导确认步长时间转圈.
        # 与 backtest_run 的 M-19 校验同正则, 口径对齐.
        checks.append(
            {
                "level": "red",
                "code": "SYMBOL_FORMAT_INVALID",
                "message": f"标的 {symbol!r} 格式非法（需要 6 位代码.交易所后缀, 如 600000.SH / 000001.SZ / 688001.BJ）",
            }
        )
    if not start_date or not _DATE_RE.match(start_date):
        checks.append(
            {
                "level": "red",
                "code": "START_DATE_INVALID",
                "message": "开始日期非法（需要 YYYY-MM-DD）",
            }
        )
    if not end_date or not _DATE_RE.match(end_date):
        checks.append(
            {
                "level": "red",
                "code": "END_DATE_INVALID",
                "message": "结束日期非法（需要 YYYY-MM-DD）",
            }
        )
    if (
        start_date
        and end_date
        and _DATE_RE.match(start_date)
        and _DATE_RE.match(end_date)
        and start_date > end_date
    ):
        checks.append(
            {
                "level": "red",
                "code": "DATE_RANGE_INVALID",
                "message": "开始日期晚于结束日期",
            }
        )

    if data_type and data_type not in _VALID_DATA_TYPE:
        checks.append(
            {
                "level": "yellow",
                "code": "DATA_TYPE_UNKNOWN",
                "message": f"数据类型 {data_type!r} 不在已知集合，预检仅做 catalog 覆盖估计",
            }
        )

    # 输入已红则不再查 catalog
    if any(c["level"] == "red" for c in checks):
        return {
            "ok": False,
            "level": "red",
            "checks": checks,
            "symbols": symbols_out,
            "data_type": data_type,
            "data_source": data_source,
        }

    try:
        from my_trader_pkg.market.historical import list_dates
    except ImportError:
        checks.append(
            {
                "level": "yellow",
                "code": "HISTORICAL_UNAVAILABLE",
                "message": "historical 模块不可用，跳过 catalog 预检",
            }
        )
        return {
            "ok": True,
            "level": "yellow",
            "checks": checks,
            "symbols": symbols_out,
            "data_type": data_type,
            "data_source": data_source,
        }

    candidates = _precheck_symbol_candidates(symbol)
    dates: list[str] = []
    resolved_sym = symbol
    for cand in candidates:
        try:
            dates = list_dates(cand)
        except ValueError:
            logger.debug("候选代码 %r 日期列表解析失败，跳过该候选继续尝试", cand, exc_info=True)
            continue
        if dates:
            resolved_sym = cand
            break

    in_range = [d for d in dates if start_date <= d <= end_date]
    first_date = dates[0] if dates else None
    last_date = dates[-1] if dates else None
    # 粗估交易日：日历日 × 5/7
    try:
        from datetime import date as _date

        d0 = _date.fromisoformat(start_date)
        d1 = _date.fromisoformat(end_date)
        cal_days = max((d1 - d0).days + 1, 1)
    except ValueError:
        cal_days = 1
    expected = max(int(cal_days * 5 / 7), 1)
    coverage = (len(in_range) / expected) if expected else 0.0

    sym_info: dict[str, Any] = {
        "symbol": symbol,
        "resolved_symbol": resolved_sym,
        "available_dates": len(dates),
        "dates_in_range": len(in_range),
        "first_date": first_date,
        "last_date": last_date,
        "coverage_ratio": round(coverage, 4),
        "expected_trading_days": expected,
    }
    symbols_out.append(sym_info)

    # 运行期数据链路与 historical catalog（data/quotes）并不等价：
    # bar + 无 data_source → xtquant 缓存 → 合成 opt-in；tick/orderbook 无 data_source
    # 且无 catalog 时会在 load_data 处以 P0-4 失败。预检不得用 catalog 空结果硬拦 bar 主路径。
    if data_source:
        checks.append(
            {
                "level": "green",
                "code": "DATA_SOURCE_EXPLICIT",
                "message": f"已指定 data_source={data_source!r}，以运行期加载为准",
            }
        )
    elif not dates:
        if data_type == "bar":
            checks.append(
                {
                    "level": "yellow",
                    "code": "DATA_CATALOG_EMPTY",
                    "message": (
                        f"catalog（data/quotes）无标的 {symbol}；"
                        "运行期仍可能走 xtquant 缓存或合成数据，提交前请确认数据源意图"
                    ),
                }
            )
        else:
            checks.append(
                {
                    "level": "red",
                    "code": "DATA_NOT_FOUND",
                    "message": (
                        f"catalog 无标的 {symbol}，且 data_type={data_type} "
                        "在无 data_source 时运行期会拒绝静默合成（P0-4）"
                    ),
                }
            )
    elif not in_range:
        if data_type == "bar":
            checks.append(
                {
                    "level": "yellow",
                    "code": "DATA_CATALOG_GAP",
                    "message": (
                        f"catalog 有 {symbol}（{first_date}~{last_date}）但不覆盖 "
                        f"{start_date}~{end_date}；运行期可能走 xtquant/合成，请确认"
                    ),
                }
            )
        else:
            checks.append(
                {
                    "level": "red",
                    "code": "DATA_NOT_FOUND",
                    "message": (
                        f"catalog 有 {symbol}（{first_date}~{last_date}），"
                        f"但不覆盖所选区间 {start_date}~{end_date}"
                    ),
                }
            )
    elif coverage < 0.7:
        # 覆盖率用日历日×5/7 粗估，节假日会偏低——一律 yellow，避免误拦
        checks.append(
            {
                "level": "yellow",
                "code": "DATA_INSUFFICIENT",
                "message": (
                    f"区间内 catalog 覆盖率约 {coverage:.0%}（{len(in_range)}/{expected} 日），"
                    "结果可能偏差；bar 模式运行期仍可能用 xtquant/合成补齐"
                ),
            }
        )
    else:
        checks.append(
            {
                "level": "green",
                "code": "DATA_OK",
                "message": (
                    f"区间内约 {len(in_range)} 个交易日有 catalog 数据（覆盖率 {coverage:.0%}）"
                ),
            }
        )

    universe = body.get("universe")
    if isinstance(universe, dict) and universe.get("type"):
        checks.append(
            {
                "level": "yellow",
                "code": "UNIVERSE_PARTIAL",
                "message": "Universe 模式仅预检主标的；池内其余标的以运行期为准",
            }
        )

    levels = {c["level"] for c in checks}
    if "red" in levels:
        level = "red"
    elif "yellow" in levels:
        level = "yellow"
    else:
        level = "green"

    return {
        "ok": "red" not in levels,
        "level": level,
        "checks": checks,
        "symbols": symbols_out,
        "data_type": data_type,
        "data_source": data_source,
    }


def _precheck_symbol_candidates(symbol: str) -> list[str]:
    """为 catalog 查询生成候选 symbol（兼容 600000.XSHG / 600000.SH / 600000）。"""
    raw = symbol.strip()
    out: list[str] = []
    if raw:
        out.append(raw)
    # 去 venue
    if "." in raw:
        base = raw.split(".", 1)[0]
        if base and base not in out:
            out.append(base)
        # NT → 常见历史目录后缀
        upper = raw.upper()
        if upper.endswith(".XSHG"):
            out.append(f"{base}.SH")
        elif upper.endswith(".XSHE"):
            out.append(f"{base}.SZ")
        elif upper.endswith(".SH"):
            out.append(f"{base}.XSHG")
        elif upper.endswith(".SZ"):
            out.append(f"{base}.XSHE")
    # 保序去重
    seen: set[str] = set()
    uniq: list[str] = []
    for s in out:
        if s not in seen:
            seen.add(s)
            uniq.append(s)
    return uniq


@backtest_jobs_router.get("/api/backtest/jobs", response_model=JobsListOut)
async def backtest_jobs(user: User = Depends(get_current_user)) -> dict[str, Any]:
    # H-11 / HIGH-02 审计修复: 非 admin 用户仅能看自己提交的 job (operator == username)。
    # job dict 在提交时写入 operator 字段 (见 backtest_run / walkforward / grid)。
    jobs = _filter_jobs_by_owner(list(_backtest_jobs.values()), user)
    # HIGH-06 修复 (2026-07-16): 内存表为 import 期快照, 看不到跨进程 (research_worker /
    # 其他 web worker) 新写入 DB 的 job. 内存表为空或返回数量不足时 fallback 到 DB 全量
    # 加载, 防止用户提交后看不到自己的 job (MED-14 同根因).
    if not jobs:
        try:
            # D-9 四期 (2026-08-05): load_jobs 全表加载+逐行反序列化为同步重 I/O,
            # 本端点被前端高频轮询 —— 内存空窗口内每轮冻结一次事件循环.
            # 下沉工作线程; owner 过滤仍留在事件循环线程.
            db_jobs = await asyncio.to_thread(BacktestJobRepo.load_jobs)
            jobs = _filter_jobs_by_owner(list(db_jobs.values()), user)
        except ValueError as e:
            raise HTTPException(
                status_code=409, detail="backtest_manifest_invalid_or_migration_required"
            ) from e
        except Exception as e:
            logger.warning(f"backtest_jobs DB fallback 失败: {e}")
    from .backtest_common import public_backtest_list_row

    # W-FFIX (2026-11-03): 逐行投影改走降级容错 —— #9960 之前落库/驻留内存的
    # 存量行无 job_manifest, public_backtest_payload 裸调抛 ValueError 会让整个
    # 列表 500。校验不过的行降级投影（可见但标 migration_required），不伪造封套。
    return {"jobs": [public_backtest_list_row(job, str(job.get("job_id", ""))) for job in jobs]}


@backtest_jobs_router.get("/api/backtest/result/{job_id}", response_model=dict[str, Any])
async def backtest_result(job_id: str, user: User = Depends(get_current_user)) -> dict[str, Any]:
    # HIGH-06 / MED-14 修复 (2026-07-16): 内存表 (_backtest_jobs / _backtest_results) 是
    # import 期一次性快照, 看不到跨进程 (research_worker / 其他 web worker) 新写入 DB 的
    # job 与结果. 内存未命中时 fallback 到 DB, 仍无则 404. 同样防 LRU 淘汰 (HIGH-06) 后
    # 内存丢历史 job 导致查询 404.
    # D-9 修复 (2026-08-04): BacktestJobRepo.load_jobs() (全表加载+逐行反序列化) 与
    # load_result() (100KB-10MB 大 JSON json.loads) 均为同步重 I/O, async handler 内
    # 直接调用会冻结整个事件循环 (E2E 实测: 单次 result 查询冻结 Web Monitor 90s+,
    # 含 /api/health, job 35b70d56 两次复现). 所有 DB 读统一 asyncio.to_thread 下沉
    # 到工作线程执行.
    job = _backtest_jobs.get(job_id)
    if job is None:
        # fallback 到 DB 查 job 记录
        try:
            _db_jobs = await asyncio.to_thread(BacktestJobRepo.load_jobs)
            job = _db_jobs.get(job_id)
        except ValueError as e:
            raise HTTPException(
                status_code=409, detail="backtest_manifest_invalid_or_migration_required"
            ) from e
        except Exception as e:
            logger.warning(f"backtest_result DB job fallback 失败 ({job_id}): {e}")
            job = None
        if job is None:
            # 兜底: 直接查 result 表 (research_worker 双写 result 列)
            try:
                _db_result = await asyncio.to_thread(BacktestJobRepo.load_result, job_id)
            except ValueError as e:
                raise HTTPException(
                    status_code=409, detail="backtest_manifest_invalid_or_migration_required"
                ) from e
            except Exception as e:
                logger.warning(f"backtest_result DB result fallback 失败 ({job_id}): {e}")
                _db_result = None
            if _db_result is None:
                raise HTTPException(status_code=404, detail=f"未找到回测任务: {job_id}")
            # P-05 修复 (2026-07-16): DB result fallback 必须做 owner 校验, 防越权读取.
            # result JSON 不含 operator 字段, 需从 DB payload 取完整 job (含 owner) 校验;
            # job payload 也不存在时无法证明归属, fail-closed 拒绝非 admin (与
            # _check_job_owner 在 _backtest_results 命中路径的 fail-closed 语义一致).
            _owner_job = None
            try:
                _owner_jobs = await asyncio.to_thread(BacktestJobRepo.load_jobs)
                _owner_job = _owner_jobs.get(job_id)
            except ValueError as e:
                raise HTTPException(
                    status_code=409, detail="backtest_manifest_invalid_or_migration_required"
                ) from e
            except Exception as e:
                logger.warning(f"backtest_result owner 校验加载 job 失败 ({job_id}): {e}")
            if _owner_job is not None:
                if job_id not in _backtest_jobs:
                    # B6a-07 (2026-10-24): DB 回填后统一 trim LRU —— 旧实现只回填
                    # 不 trim, 长跑进程反复查历史 job 会超出 _BACKTEST_JOBS_MAX
                    # 无界增长 (本文件各回填点同修)。
                    _backtest_jobs[job_id] = _owner_job
                    _trim_lru_with_db(_backtest_jobs, _BACKTEST_JOBS_MAX, BacktestJobRepo.delete)
                await _check_job_owner_async(job_id, user)
            elif not user.is_admin:
                raise HTTPException(status_code=403, detail="无权访问该 job")
            return _db_result
    # H-11 / HIGH-02 审计修复: 非 admin 仅能读自己提交的 job 结果, 防越权读取他人 equity_curve/trades。
    # 内存命中时 job 已在 _backtest_jobs, _check_job_owner 走原逻辑; DB fallback 命中时
    # 临时塞进 _backtest_jobs 供 _check_job_owner 复用校验 (不持久化, 仅本次请求可见).
    if job_id not in _backtest_jobs:
        _backtest_jobs[job_id] = job
        _trim_lru_with_db(_backtest_jobs, _BACKTEST_JOBS_MAX, BacktestJobRepo.delete)  # B6a-07
    await _check_job_owner_async(job_id, user)
    # result 优先取内存, 内存未命中 fallback DB (MED-14: research job 写 DB 后内存表不更新)
    result = _backtest_results.get(job_id)
    if result is None:
        try:
            result = await asyncio.to_thread(BacktestJobRepo.load_result, job_id)
        except ValueError as e:
            raise HTTPException(
                status_code=409, detail="backtest_manifest_invalid_or_migration_required"
            ) from e
        except Exception as e:
            logger.warning(f"backtest_result DB result fallback 失败 ({job_id}): {e}")
            result = None
    if result is None:
        # D-6 修复 (2026-08-04): FAILED / 未完成任务不再返回 200 空壳
        # ({"equity_curve": [], "trades": []}) —— 前端会渲染无意义空页.
        # 改返回 404 + 中文 detail; 前端 backtestDataService.getResult 对
        # !res.ok 已返回 null (按 job 状态分流展示), 无兼容性问题.
        _status = str(job.get("status") or "UNKNOWN").upper()
        if _status == "FAILED":
            # I2-010 (2026-08-16): detail 不得拼接 job error 原文 (Engine 异常串可能
            # 含路径/内部信息), 完整错误只留 DB 与日志.
            _detail = f"回测任务执行失败, 无可展示的回测结果 (job_id={job_id})"
        else:
            _detail = f"回测任务尚未产出回测结果 (当前状态: {_status}, job_id={job_id})"
        raise HTTPException(status_code=404, detail=_detail)
    from .backtest_common import public_backtest_payload

    # W-FFIX (2026-11-03): 内存表命中的存量结果可能缺 job_manifest（#9960 之前
    # 落库、后经内存快照驻留），末次投影裸调 public_backtest_payload 会 500。
    # 详情路径不放降级投影（单条结果无封套即无可信证据），按本文件既有口径
    # fail-closed 409 提示离线迁移。
    try:
        return public_backtest_payload(result, job_id)
    except (ValueError, KeyError, TypeError) as e:
        raise HTTPException(
            status_code=409, detail="backtest_manifest_invalid_or_migration_required"
        ) from e


# P0-04 (2026-11-03): /api/backtest/research_jobs 与 /api/backtest/research_jobs/{job_id}
# 两端点随 qlib 回测泳道退役删除 (NT 唯一回测引擎; 存量 engine='qlib' 行只读保留在
# /api/backtest/jobs 与 /api/backtest/walkforward 的 DB fallback, 不再单独呈现).


@backtest_jobs_router.post("/api/backtest/cancel/{job_id}", response_model=BacktestCancelOut)
async def backtest_cancel(job_id: str, user: User = Depends(require_admin)) -> dict[str, Any]:
    # J4-13 (2026-09-22) 取消权限口径登记: 普通回测 cancel 走 require_admin,
    # 与 wf/grid cancel 的 owner-or-admin (_check_job_owner_async) 形似双标,
    # 实际语义自洽 —— 普通回测的创建入口 /api/backtest/run 本身 require_admin,
    # 存量 job 的 owner 只可能是 admin, admin-only ≡ owner-or-admin, 不存在
    # 「非 admin 取消不了自己提交的普通回测」的可达路径。统一方向若选
    # owner-or-admin 属行为放宽 (写操作), 留待裁决, 不在批量修复中改。
    if len(job_id) > 64 or not all(c.isalnum() or c in ".-_" for c in job_id):
        raise HTTPException(status_code=400, detail="Invalid job_id format")
    # M-14 审计修复: cancel 支持 walkforward / grid (此前仅查 _backtest_jobs,
    # 异步任务无法取消, 前端按钮对这两类 job 形同虚设).
    # MED-07 修复 (2026-07-16): cancel 走 CANCELLED 第 5 态, 区分用户主动取消与
    # 回测真实失败. 此前 cancel 后置 FAILED, 前端 UI 无法区分两种情况, 都显示
    # 红色错误; 现在前端可对 CANCELLED 显示灰色「已取消」标识.
    # LOW-07 修复 (2026-07-16): cancel 前查 DB 当前 status, 已在终态 (DONE/FAILED/
    # CANCELLED) 则返回 409, 防重复取消已完成的 job 产生歧义状态.
    _existing = (
        _backtest_jobs.get(job_id) or _walkforward_jobs.get(job_id) or _grid_jobs.get(job_id)
    )
    if _existing is None:
        # 内存未命中 fallback DB (与 backtest_result 同根因 HIGH-06)
        try:
            # D-9 四期 (2026-08-05): load_jobs 全表加载为同步重 I/O, 下沉工作线程;
            # 409/状态判定仍留在事件循环线程.
            _db_jobs = await asyncio.to_thread(BacktestJobRepo.load_jobs)
            _existing = _db_jobs.get(job_id)
        except Exception:
            _existing = None
        if (
            _existing is not None
            and job_id not in _backtest_jobs
            and job_id not in _walkforward_jobs
            and job_id not in _grid_jobs
        ):
            # D-9 四期 (2026-08-05): DB 命中的普通 job 回填内存表 (与
            # backtest_result DB fallback 回填同语义) —— 否则后续取消路径
            # 只查内存表, DB-only job 查得到却取消不了 (旧实现直接 404).
            _backtest_jobs[job_id] = _existing
            _trim_lru_with_db(_backtest_jobs, _BACKTEST_JOBS_MAX, BacktestJobRepo.delete)  # B6a-07
    if _existing is not None:
        _cur_status = str(_existing.get("status", "")).upper()
        if _cur_status in {"DONE", "FAILED", "CANCELLED"}:
            raise HTTPException(
                status_code=409,
                detail=f"Job {job_id} already in terminal status: {_cur_status}",
            )
    # P0-04 (2026-11-03): research_worker (engine='qlib') job 的 B1 文件标志取消分支
    # 随 qlib 回测泳道退役删除 —— worker 进程已不存在, 标志文件无人消费;
    # 存量 qlib job 变为只读历史, 不再可控制.
    if job_id in _backtest_jobs:
        # I2-012 (2026-08-16): 引擎拒绝取消 (ack success=False) 时不得静默报成功 —
        # 502, 防「UI 已取消、Engine 仍在跑」的状态分叉.
        # C-CNFM (2026-10-15) 语义反转: 旧实现「先把内存/DB 落成 CANCELLED, 仅在引擎
        # 明确拒绝时回滚」存在两处伪造终态 — bridge=None 时根本未发 IPC 却返回并持久化
        # CANCELLED; send_command 超时/异常时取消结果未确认也保留 CANCELLED. 改为
        # 「先引擎确认、后落终态」: 取消请求被引擎明确接受之前, 内存/DB/接口响应
        # 一律不写 CANCELLED (超时只代表结果未确认, 不代表引擎仍在运行, 也不重发).
        bridge = get_bridge()
        if bridge is None:
            # 无桥接: 取消请求无法送达引擎, 不改任何状态 (强标 CANCELLED 即伪造终态).
            write_audit_log(
                "BACKTEST_CANCEL",
                {
                    "job_id": job_id,
                    "operator": user.username,
                    "success": False,
                    "error": "bridge unavailable",
                },
            )
            raise HTTPException(status_code=502, detail="IPC bridge unavailable (Engine offline)")
        try:
            ack = await bridge.send_command(
                ipc_msgs.CMD_BACKTEST_CANCEL, {"job_id": job_id}, timeout=COMMAND_TIMEOUT_SEC
            )
        except Exception as e:
            # 通信失败/超时: 取消结果未确认, 不改任何状态 (回执迟到也不重发).
            logger.warning(f"CMD_BACKTEST_CANCEL 转发失败: {e}")
            write_audit_log(
                "BACKTEST_CANCEL",
                {
                    "job_id": job_id,
                    "operator": user.username,
                    "success": False,
                    "error": type(e).__name__,
                },
            )
            raise HTTPException(
                status_code=502, detail="CMD_BACKTEST_CANCEL forward failed (详见服务端日志)"
            ) from e
        if not ack.get("success", False):
            # 引擎明确拒绝 (如 job 已在引擎侧完成/不存在): 未写过任何状态, 无需回滚,
            # 既有 error 字段天然保留 (A-05 语义).
            logger.warning(f"CMD_BACKTEST_CANCEL 被 Engine 拒绝 (job={job_id}): {ack.get('error')}")
            write_audit_log(
                "BACKTEST_CANCEL",
                {
                    "job_id": job_id,
                    "operator": user.username,
                    "success": False,
                    "error": "engine rejected cancel",
                },
            )
            raise HTTPException(status_code=502, detail="Engine 拒绝取消该回测任务")
        # 引擎已接受取消 (ack.success=True 语义 = 引擎已收到取消并执行停止动作,
        # 终态帧随后回传 CANCELLED, 期间 _ingest_backtest 的 IP-01 终态保护防陈旧
        # 事件覆盖). 提交终态前重读当前状态: 等待回执期间作业可能已达真实终态
        # (完成/失败/已被并发取消), 迟到接受不得覆盖真实终态.
        _cur_status = str(_backtest_jobs[job_id].get("status", "")).upper()
        if _cur_status in {"DONE", "FAILED", "CANCELLED"}:
            write_audit_log(
                "BACKTEST_CANCEL",
                {
                    "job_id": job_id,
                    "operator": user.username,
                    "success": False,
                    "error": f"already terminal before commit: {_cur_status}",
                },
            )
            raise HTTPException(
                status_code=409,
                detail=f"Job {job_id} already in terminal status: {_cur_status}",
            )
        _backtest_jobs[job_id]["status"] = "CANCELLED"
        _backtest_jobs[job_id]["error"] = "Canceled by user"
        BacktestJobRepo.upsert_job(_backtest_jobs[job_id])
        write_audit_log("BACKTEST_CANCEL", {"job_id": job_id, "operator": user.username})
        return {"job_id": job_id, "status": "CANCELLED"}
    # walkforward: 取消异步 Task 并标记 CANCELLED
    if job_id in _walkforward_jobs:
        _walkforward_jobs[job_id]["status"] = "CANCELLED"
        _walkforward_jobs[job_id]["error"] = "Canceled by user"
        _walkforward_jobs[job_id]["finished_at"] = int(time.time() * 1000)
        _task = _walkforward_tasks.pop(job_id, None)
        if _task is not None and not _task.done():
            _task.cancel()
        write_audit_log(
            "BACKTEST_CANCEL", {"job_id": job_id, "kind": "walkforward", "operator": user.username}
        )
        return {"job_id": job_id, "status": "CANCELLED", "kind": "walkforward"}
    # grid: 取消异步 Task 并标记 CANCELLED
    if job_id in _grid_jobs:
        _grid_jobs[job_id]["status"] = "CANCELLED"
        _grid_jobs[job_id]["error"] = "Canceled by user"
        _grid_jobs[job_id]["finished_at"] = int(time.time() * 1000)
        _task = _grid_tasks.pop(job_id, None)
        if _task is not None and not _task.done():
            _task.cancel()
        write_audit_log(
            "BACKTEST_CANCEL", {"job_id": job_id, "kind": "grid", "operator": user.username}
        )
        return {"job_id": job_id, "status": "CANCELLED", "kind": "grid"}
    raise HTTPException(status_code=404, detail="Job not found")


@backtest_jobs_router.get("/api/backtest/report/{job_id}", response_model=BacktestReportOut)
async def backtest_report(job_id: str, user: User = Depends(get_current_user)) -> dict[str, Any]:
    """获取回测报告。

    S-P1-2 (2026-07-23): 与 export 端点对齐 —— owner 校验前 DB 补齐 job，
    result 走内存→DB fallback，避免 web 进程重启或 LRU 淘汰后间歇 404。
    """
    if await _ensure_job_owner_loaded_async(job_id, user) is None:
        raise HTTPException(status_code=404, detail="任务不存在")
    # D-9 二期 (2026-08-05): result 读取下沉到工作线程 — load_result 对
    # 100KB-10MB 大 JSON 反序列化在事件循环内直接执行会冻结全部端点
    # (E2E 03:07 分享链路复现). 404 判定仍留在事件循环线程.
    result = await _get_result_with_db_fallback_async(job_id)
    if result is None:
        raise HTTPException(status_code=404, detail="任务不存在")
    return {"job_id": job_id, "report": result}


# P0-04 (2026-11-03): /api/backtest/pause/{job_id} 与 /api/backtest/resume/{job_id}
# 两端点随 qlib 回测泳道退役删除 —— NT BacktestEngine 无断点机制 (LOW-09 恒 409),
# 唯一支持暂停语义的 research job 泳道 (engine='qlib') 已删除; 存量 qlib job 变为
# 只读历史, 不可再暂停/恢复/取消.


def _hash_share_password(password: str, salt: str) -> str:
    """分享密码哈希: sha256(salt + password) hex. salt 为 per-token 随机值, 不明文存储."""
    import hashlib

    return hashlib.sha256(f"{salt}{password}".encode()).hexdigest()


# 分享密码防暴破 (2026-08-08 安全审计): 匿名端点 GET /api/backtest/shared/{token}
# 仅靠全局 120/min IP 限速, 4 位弱口令 (如 1234) 理论 ~83min 可在线暴破.
# 连续 _SHARE_PW_FAIL_MAX 次密码错误 → 按 token 锁定 _SHARE_PW_LOCKOUT_SEC 秒
# (429 share_locked), 与来源 IP 无关; 成功验证复位计数.
_SHARE_PW_FAIL_MAX = 10
_SHARE_PW_LOCKOUT_SEC = 900.0


@backtest_jobs_router.post("/api/backtest/share/{job_id}", response_model=BacktestShareOut)
async def backtest_share(
    job_id: str,
    payload: dict[str, Any] | None = Body(None),
    user: User = Depends(get_current_user),
) -> dict:
    """生成分享 token，返回分享 URL。

    可选 JSON body (2026-07-22):
      - ``expires_in_hours``: int, 1..720, 缺省 24 (= _SHARED_TOKEN_TTL)
      - ``password``: str, 可选, 长度 4..64; 设置后 GET /shared/{token}
        需经 ``?password=`` 或 ``X-Share-Password`` 头提供密码

    存储为 per-token dict {"job_id", "created_at", "ttl_sec", "password_hash",
    "salt"}; 旧元组条目 (job_id, ts) 由 _normalize_shared_entry 按 24h 兼容.
    密码仅存 sha256(salt+password) hex, 审计日志不记录明文.
    """
    await _check_job_owner_async(job_id, user)

    # D-3 修复 (2026-08-04): 仅允许分享已完成且有可取结果的任务 — 旧实现对
    # FAILED/运行中/无结果 job 照样发 token, 匿名 GET /shared/{token} 恒
    # result_missing 404, 产生不可解析的死链. 与 3.2 同口径: 内存→DB 双源探测.
    # 评审修复② (2026-08-04): job 元数据查询改用 get_backtest_job_with_fallback
    # (内存→DB 回填) — 只查内存 LRU 时, 被驱逐的 DONE 老 job 会被误拒
    # 400 UNKNOWN, 与 3.2 DB fallback 自相矛盾.
    _job_meta = await get_backtest_job_with_fallback_async(job_id)
    _job_status = str((_job_meta or {}).get("status") or "")
    if _job_status != "DONE":
        raise HTTPException(
            status_code=400,
            detail=(
                f"仅完成的回测可分享: job {job_id} 当前状态为 "
                f"{_job_status or 'UNKNOWN'} (需要 DONE)"
            ),
        )
    # D-9 二期 (2026-08-05): result 探测下沉到工作线程 (同 report 端点),
    # 400 判定仍留在事件循环线程.
    if await _get_result_with_db_fallback_async(job_id) is None:
        raise HTTPException(
            status_code=400,
            detail=f"仅完成的回测可分享: job {job_id} 状态为 DONE 但结果已不可取",
        )

    import secrets
    import time

    # 可选 body 校验 (无 body 时按默认值)
    payload = payload or {}
    expires_in_hours = payload.get("expires_in_hours", int(_SHARED_TOKEN_TTL // 3600))
    if isinstance(expires_in_hours, bool) or not isinstance(expires_in_hours, int):
        raise HTTPException(status_code=400, detail="expires_in_hours must be int in [1, 720]")
    if not 1 <= expires_in_hours <= 720:
        raise HTTPException(status_code=400, detail="expires_in_hours must be int in [1, 720]")
    password = payload.get("password")
    if password is not None and (not isinstance(password, str) or not 4 <= len(password) <= 64):
        raise HTTPException(status_code=400, detail="password must be str, length 4..64")

    # 清理过期 token (惰性清理, per-entry TTL; 旧元组条目按 _SHARED_TOKEN_TTL)
    _now = time.time()
    _expired = [
        t
        for t, e in _backtest_shared.items()
        if _now - float(_normalize_shared_entry(e)["created_at"])
        > float(_normalize_shared_entry(e)["ttl_sec"])
    ]
    for t in _expired:
        _backtest_shared.pop(t, None)

    # 总量限制: 超过上限时清理最老的
    if len(_backtest_shared) >= _SHARED_MAX_TOKENS:
        _oldest = sorted(
            _backtest_shared.items(),
            key=lambda x: float(_normalize_shared_entry(x[1])["created_at"]),
        )[: len(_backtest_shared) - _SHARED_MAX_TOKENS + 1]
        for t, _ in _oldest:
            _backtest_shared.pop(t, None)

    token = secrets.token_urlsafe(16)
    salt: str | None = None
    password_hash: str | None = None
    if password is not None:
        salt = secrets.token_hex(16)
        password_hash = _hash_share_password(password, salt)
    _backtest_shared[token] = {
        "job_id": job_id,
        "created_at": _now,
        "ttl_sec": expires_in_hours * 3600,
        "password_hash": password_hash,
        "salt": salt,
        "operator": user.username,
        "access_log": [],
    }
    # 审计: 记录过期配置与是否设密码 (绝不记录明文密码)
    write_audit_log(
        "BACKTEST_SHARE",
        {
            "job_id": job_id,
            "operator": user.username,
            "expires_in_hours": expires_in_hours,
            "password_set": password is not None,
        },
    )
    return {
        "token": token,
        "url": f"/api/backtest/shared/{token}",
        "expires_in_hours": expires_in_hours,
        "password_protected": password is not None,
    }


@backtest_jobs_router.get("/api/backtest/shares", response_model=BacktestSharesListOut)
async def backtest_list_shares(
    job_id: str,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """列出某 job 的有效分享 token (需 owner).

    Query: ``job_id`` (必填). 不返回 password_hash/salt.
    """
    if not job_id or len(job_id) > 64:
        raise HTTPException(status_code=400, detail="invalid job_id")
    await _check_job_owner_async(job_id, user)
    import time as _time

    _now = _time.time()
    items: list[dict[str, Any]] = []
    expired: list[str] = []
    for token, entry in list(_backtest_shared.items()):
        ne = _normalize_shared_entry(entry)
        if str(ne["job_id"]) != job_id:
            continue
        if _now - float(ne["created_at"]) > float(ne["ttl_sec"]):
            expired.append(token)
            continue
        raw_log = ne.get("access_log")
        access_log: list[Any] = raw_log if isinstance(raw_log, list) else []
        items.append(
            {
                "token": token,
                "job_id": job_id,
                "created_at": float(ne["created_at"]),
                "ttl_sec": float(ne["ttl_sec"]),
                "expires_at": float(ne["created_at"]) + float(ne["ttl_sec"]),
                "password_protected": bool(ne.get("password_hash")),
                "operator": ne.get("operator"),
                "access_count": len(access_log),
            }
        )
    for t in expired:
        _backtest_shared.pop(t, None)
    items.sort(key=lambda x: float(x["created_at"]), reverse=True)
    return {"job_id": job_id, "shares": items}


async def _require_share_owner_or_404(job_id: str, user: User) -> None:
    """owner 校验失败统一 404, 避免非 owner 探测 token 存在性.

    D-9 五期 (2026-08-05): 改 async 并用 _check_job_owner_async, 与两个
    async 调用方 (revoke/access-log) 链路一致.
    """
    try:
        await _check_job_owner_async(job_id, user)
    except HTTPException as exc:
        if exc.status_code == 403:
            raise HTTPException(status_code=404, detail="分享链接不存在或已撤销") from exc
        raise


@backtest_jobs_router.delete("/api/backtest/share/{token}", response_model=BacktestShareRevokeOut)
async def backtest_revoke_share(
    token: str,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """撤销分享 token (需对应 job owner)."""
    entry = _backtest_shared.get(token)
    if not entry:
        raise HTTPException(status_code=404, detail="分享链接不存在或已撤销")
    ne = _normalize_shared_entry(entry)
    job_id = str(ne["job_id"])
    await _require_share_owner_or_404(job_id, user)
    _backtest_shared.pop(token, None)
    write_audit_log(
        "BACKTEST_SHARE_REVOKE",
        {"job_id": job_id, "operator": user.username, "token_prefix": token[:8]},
    )
    return {"revoked": True, "token": token, "job_id": job_id}


@backtest_jobs_router.get(
    "/api/backtest/share/{token}/access-log", response_model=BacktestShareAccessLogOut
)
async def backtest_share_access_log(
    token: str,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """查看分享访问日志 (需对应 job owner)."""
    entry = _backtest_shared.get(token)
    if not entry:
        raise HTTPException(status_code=404, detail="分享链接不存在或已撤销")
    ne = _normalize_shared_entry(entry)
    job_id = str(ne["job_id"])
    await _require_share_owner_or_404(job_id, user)
    import time as _time

    _now = _time.time()
    if _now - float(ne["created_at"]) > float(ne["ttl_sec"]):
        _backtest_shared.pop(token, None)
        raise HTTPException(status_code=404, detail="分享链接已过期")
    raw_log = ne.get("access_log")
    access_entries: list[Any] = list(raw_log) if isinstance(raw_log, list) else []
    return {
        "token": token,
        "job_id": job_id,
        "access_log": access_entries,
        "access_count": len(access_entries),
    }


@backtest_jobs_router.get("/api/backtest/shared/{token}", response_model=dict[str, Any])
async def backtest_shared_view(
    token: str,
    request: Request,
    password: str | None = None,
    x_share_password: str | None = Header(None),
) -> dict:
    """公开只读访问分享的回测结果（脱敏，仅返回安全字段）

    契约 (2026-07-22):
      - token 无效或已过期 → 404 (保持既有语义: 无效与过期不区分, 防 token
        枚举; 过期条目顺带惰性清理). 过期判定按 per-token ``ttl_sec``,
        旧元组条目按 ``_SHARED_TOKEN_TTL`` (24h).
      - token 设有密码时, 需经 ``?password=`` 查询参数或 ``X-Share-Password``
        请求头提供: 缺失 → 401 ``{"detail": "password_required"}``;
        错误 → 401 ``{"detail": "password_invalid"}`` (供前端区分提示).
      - 每次访问写入 per-token access_log (含失败尝试), 供 owner 查阅.
    """
    import hmac
    import time

    client_ip = ""
    if request is not None and request.client is not None:
        client_ip = request.client.host or ""

    entry = _backtest_shared.get(token)
    if not entry:
        raise HTTPException(404, "分享链接无效或已过期")
    # 旧元组升级为 dict 写回, 以便 access_log 可持久在条目上
    if isinstance(entry, tuple):
        ne = _normalize_shared_entry(entry)
        _backtest_shared[token] = ne
    else:
        ne = _normalize_shared_entry(entry)
    job_id = str(ne["job_id"])
    _now = time.time()
    if _now - float(ne["created_at"]) > float(ne["ttl_sec"]):
        _backtest_shared.pop(token, None)
        raise HTTPException(404, "分享链接已过期")
    stored_hash = ne.get("password_hash")
    if stored_hash:
        # 防暴破锁定 (2026-08-08): 连续 _SHARE_PW_FAIL_MAX 次密码错误 →
        # 按 token 锁定 _SHARE_PW_LOCKOUT_SEC 秒 (429 share_locked), 与来源 IP
        # 无关. 2026-08-08 残余风险修复: 锁定仅作用于「错误密码」——
        # 正确密码始终放行并复位锁定状态, 消除「攻击者持续输错锁定链接」的
        # DoS; 弱口令暴破防护不受影响 (错误密码仍逐步累积直至锁定).
        provided = password if password is not None else x_share_password
        if provided is None:
            _append_share_access(ne, ok=False, detail="password_required", client_ip=client_ip)
            raise HTTPException(status_code=401, detail="password_required")
        candidate = _hash_share_password(provided, str(ne.get("salt") or ""))
        if hmac.compare_digest(candidate, str(stored_hash)):
            # 密码正确: 复位失败计数与锁定, 放行 (DoS 修复: 正确密码始终解锁)
            ne.pop("pw_fails", None)
            ne.pop("pw_locked_until", None)
        else:
            # 仅错误密码受锁定约束: 避免攻击者持续输错锁定链接的 DoS
            locked_until = float(ne.get("pw_locked_until") or 0.0)
            if _now < locked_until:
                _append_share_access(ne, ok=False, detail="share_locked", client_ip=client_ip)
                raise HTTPException(status_code=429, detail="share_locked")
            fails = int(ne.get("pw_fails") or 0) + 1
            ne["pw_fails"] = fails
            if fails >= _SHARE_PW_FAIL_MAX:
                ne["pw_locked_until"] = _now + _SHARE_PW_LOCKOUT_SEC
                ne["pw_fails"] = 0
            _append_share_access(ne, ok=False, detail="password_invalid", client_ip=client_ip)
            raise HTTPException(status_code=401, detail="password_invalid")
    # 3.2 (2026-08-04): 分享端点改用内存→DB 双源 fallback — 旧实现仅查内存 LRU,
    # LRU 驱逐/进程重启后分享链接 404, 即使 DB result 列完好 (分享契约断裂).
    # D-9 二期 (2026-08-05): result 读取下沉到工作线程 — load_result 大 JSON
    # 反序列化在事件循环内直接执行冻结全部端点 (E2E 03:07 用户访问分享链路
    # 时全端点冻结). 404 判定与 access_log 写入仍留在事件循环线程.
    result = await _get_result_with_db_fallback_async(job_id)
    if not result:
        _append_share_access(ne, ok=False, detail="result_missing", client_ip=client_ip)
        raise HTTPException(404, "回测结果不存在")
    _append_share_access(ne, ok=True, detail="ok", client_ip=client_ip)
    write_audit_log(
        "BACKTEST_SHARE_VIEW",
        {"job_id": job_id, "token_prefix": token[:8], "ip": client_ip},
    )
    # 脱敏: 仅返回安全字段
    return {k: v for k, v in result.items() if k in _SHARED_SAFE_FIELDS}


@backtest_jobs_router.post("/api/backtest/batch_delete", response_model=BacktestBatchDeleteOut)
async def backtest_batch_delete(
    payload: dict[str, Any], user: User = Depends(get_current_user)
) -> dict[str, Any]:
    """批量删除回测结果。

    Body: ``{"job_ids": ["job1", "job2", ...]}``
    Response: ``{"deleted": [...], "failed": [...]}``

    非 admin 用户仅能删除自己提交的 job。
    """
    job_ids = payload.get("job_ids", [])
    if not isinstance(job_ids, list) or len(job_ids) == 0:
        raise HTTPException(status_code=400, detail="job_ids 必须是非空列表")
    if len(job_ids) > 100:
        raise HTTPException(status_code=400, detail="单次最多删除 100 个任务")

    deleted: list[str] = []
    failed: list[dict[str, Any]] = []

    # D-9 三期 (2026-08-05): 旧实现对内存未命中者在循环内逐个同步
    # BacktestJobRepo.load_jobs() 全表加载 (最坏 100×全表反序列化, 冻结
    # 事件循环). 改为首次 miss 时一次性 to_thread 全表加载后循环内查字典;
    # 加载失败按原语义处理 (job 视同查无). 403/状态判定仍留在事件循环线程.
    _db_jobs_cache: dict[str, Any] | None = None

    for jid in job_ids:
        jid = str(jid)
        if len(jid) > 64 or not all(c.isalnum() or c in ".-_" for c in jid):
            failed.append({"job_id": jid, "error": "Invalid job_id format"})
            continue

        # I2-013 (2026-08-16): 先判存在性再判归属 — 旧顺序对未知 job_id 先走
        # _check_job_owner fail-closed → 403「无权访问」, 误导排查 (应是 Job not found).
        job = _backtest_jobs.get(jid)
        if job is None:
            if _db_jobs_cache is None:
                try:
                    _db_jobs_cache = await asyncio.to_thread(BacktestJobRepo.load_jobs)
                except Exception:
                    _db_jobs_cache = {}
            job = (_db_jobs_cache or {}).get(jid)
        if job is None:
            failed.append({"job_id": jid, "error": "Job not found"})
            continue

        try:
            await _check_job_owner_async(jid, user)
        except HTTPException as e:
            failed.append({"job_id": jid, "error": e.detail})
            continue

        current_status = str(job.get("status", "")).upper()
        # 评审修复④ (2026-08-04): 保护集补 QUEUED — 排队中的 job 尚未终态,
        # 删除会导致队列消费者持有孤儿引用且去重语义断裂.
        if current_status in ("RUNNING", "PENDING", "QUEUED"):
            failed.append({"job_id": jid, "error": "Cannot delete running/pending/queued job"})
            continue

        try:
            if jid in _backtest_jobs:
                del _backtest_jobs[jid]
            if jid in _backtest_results:
                del _backtest_results[jid]
            BacktestJobRepo.delete(jid)
            deleted.append(jid)
        except Exception as e:
            failed.append({"job_id": jid, "error": public_error_text(str(e))})

    write_audit_log(
        "BACKTEST_BATCH_DELETE",
        {"operator": user.username, "deleted": deleted, "failed": [f["job_id"] for f in failed]},
    )

    return {"deleted": deleted, "failed": failed}


@backtest_jobs_router.post("/api/backtest/batch_control", response_model=BacktestBatchControlOut)
async def backtest_batch_control(
    payload: dict[str, Any], user: User = Depends(require_admin)
) -> dict[str, Any]:
    """批量 cancel.

    Body: ``{"action": "cancel", "job_ids": ["...", ...]}``
    Response: ``{"ok": [...], "failed": [{"job_id", "status", "detail"}]}``

    复用单任务端点语义 (含 NT 409 / 状态校验); 单次最多 100 个.
    P0-04 (2026-11-03): pause/resume 随 qlib 回测泳道退役移除 —— NT BacktestEngine
    无断点机制, 唯一支持暂停语义的 research job 泳道已删除, action 收窄为 cancel.
    """
    action = payload.get("action")
    if action != "cancel":
        raise HTTPException(status_code=400, detail="action 必须是 cancel")
    job_ids = payload.get("job_ids", [])
    if not isinstance(job_ids, list) or len(job_ids) == 0:
        raise HTTPException(status_code=400, detail="job_ids 必须是非空列表")
    if len(job_ids) > 100:
        raise HTTPException(status_code=400, detail="单次最多操作 100 个任务")

    # D-9 四期 (2026-08-05): 循环内 pause/resume/cancel 对内存未命中者会各自
    # 触发一次 load_jobs 全表加载 (最坏 100×全表反序列化). 存在内存 miss 时
    # 循环外一次性 to_thread 预载并回填 _backtest_jobs (与 backtest_result
    # DB fallback 回填同语义), 子端点内存命中不再触发 DB 读; 预载失败则不回填,
    # 子端点各自走 miss fallback 保留原语义.
    if any(str(jid) not in _backtest_jobs for jid in job_ids):
        try:
            _preload_jobs = await asyncio.to_thread(BacktestJobRepo.load_jobs)
        except Exception:
            _preload_jobs = None
        if _preload_jobs:
            for _raw in job_ids:
                _pid = str(_raw)
                if _pid in _backtest_jobs:
                    continue
                _pjob = _preload_jobs.get(_pid)
                if _pjob is not None and _pid not in _walkforward_jobs and _pid not in _grid_jobs:
                    _backtest_jobs[_pid] = _pjob
            # B6a-07: 批量预载回填后统一 trim LRU (最多 100 个回填点, 最易超容)
            _trim_lru_with_db(_backtest_jobs, _BACKTEST_JOBS_MAX, BacktestJobRepo.delete)

    ok_ids: list[str] = []
    failed: list[dict[str, Any]] = []
    for raw_id in job_ids:
        jid = str(raw_id)
        try:
            await backtest_cancel(jid, user)
            ok_ids.append(jid)
        except HTTPException as exc:
            failed.append(
                {
                    "job_id": jid,
                    "status": exc.status_code,
                    "detail": str(exc.detail),
                }
            )
        except Exception as exc:
            # B6a-03 (2026-10-24): 200 响应体不得回传内部异常原文（DB/IO 异常串可含
            # 路径/SQL 片段），与同文件 batch_delete 的 public_error_text 口径对齐；
            # HTTPException 业务分支（409/404 detail）不受影响。
            failed.append({"job_id": jid, "status": 500, "detail": public_error_text(str(exc))})

    write_audit_log(
        "BACKTEST_BATCH_CONTROL",
        {
            "operator": user.username,
            "action": action,
            "ok": ok_ids,
            "failed": [f["job_id"] for f in failed],
        },
    )
    return {"action": action, "ok": ok_ids, "failed": failed}


@backtest_jobs_router.get("/api/backtest/result/{job_id}/notes", response_model=BacktestNotesOut)
async def backtest_notes_get(job_id: str, user: User = Depends(get_current_user)) -> dict[str, Any]:
    # D-9 修复 (2026-08-04): 与 backtest_result 同族 —— 所有 BacktestJobRepo
    # 同步重 I/O (load_jobs 全表 / load_result 大 JSON) 下沉 asyncio.to_thread.
    job = _backtest_jobs.get(job_id)
    if job is None:
        try:
            _db_jobs = await asyncio.to_thread(BacktestJobRepo.load_jobs)
            job = _db_jobs.get(job_id)
        except Exception as e:
            logger.warning(f"backtest_notes_get DB job fallback 失败 ({job_id}): {e}")
            job = None
    if job is None:
        try:
            _db_result = await asyncio.to_thread(BacktestJobRepo.load_result, job_id)
        except Exception as e:
            logger.warning(f"backtest_notes_get DB result fallback 失败 ({job_id}): {e}")
            _db_result = None
        if _db_result is None:
            raise HTTPException(status_code=404, detail="Job not found")
        if not user.is_admin:
            raise HTTPException(status_code=403, detail="无权访问该 job")
        return {"job_id": job_id, "notes": str(_db_result.get("notes") or "")}
    if job_id not in _backtest_jobs:
        _backtest_jobs[job_id] = job
        _trim_lru_with_db(_backtest_jobs, _BACKTEST_JOBS_MAX, BacktestJobRepo.delete)  # B6a-07
    await _check_job_owner_async(job_id, user)
    notes_val = ""
    try:
        result = _backtest_results.get(job_id)
        if result is None:
            result = await asyncio.to_thread(BacktestJobRepo.load_result, job_id)
    except Exception as e:
        logger.warning(f"backtest_notes_get DB result fallback 失败 ({job_id}): {e}")
        result = None
    if result is not None:
        notes_val = str(result.get("notes") or "")
    return {"job_id": job_id, "notes": notes_val}


@backtest_jobs_router.put("/api/backtest/result/{job_id}/notes", response_model=BacktestNotesOut)
async def backtest_notes_put(
    job_id: str, req: Request, user: User = Depends(get_current_user)
) -> dict[str, Any]:
    job = _backtest_jobs.get(job_id)
    if job is None:
        try:
            # D-9 四期 (2026-08-05, Simon 评审并入): 孪生端点 notes_get 一期已
            # 下沉, PUT 侧同族残留 —— load_jobs 全表加载为同步重 I/O, 下沉
            # 工作线程; 404/403/owner 校验仍留在事件循环线程.
            _db_jobs = await asyncio.to_thread(BacktestJobRepo.load_jobs)
            job = _db_jobs.get(job_id)
        except Exception as e:
            logger.warning(f"backtest_notes_put DB job fallback 失败 ({job_id}): {e}")
            job = None
    if job is None:
        try:
            # D-9 四期 (Simon 评审并入): load_result 大 JSON 反序列化下沉工作线程.
            _db_result = await asyncio.to_thread(BacktestJobRepo.load_result, job_id)
        except Exception as e:
            logger.warning(f"backtest_notes_put DB result fallback 失败 ({job_id}): {e}")
            _db_result = None
        if _db_result is None:
            raise HTTPException(status_code=404, detail="Job not found")
        if not user.is_admin:
            raise HTTPException(status_code=403, detail="无权访问该 job")
    else:
        if job_id not in _backtest_jobs:
            _backtest_jobs[job_id] = job
            _trim_lru_with_db(_backtest_jobs, _BACKTEST_JOBS_MAX, BacktestJobRepo.delete)  # B6a-07
        await _check_job_owner_async(job_id, user)
    # B6a-04 (2026-10-24): 与同文件其余写端点对齐走 L-30 _validate_json_body ——
    # 旧实现 body 非 JSON 对象（数组/字符串/null）时 .get 抛 AttributeError → 500
    # （应 400），且解析异常原文拼进 detail（回显输入）。
    body = await _validate_json_body(req, endpoint_name="/api/backtest/result/{job_id}/notes")
    notes = body.get("notes")
    if notes is None:
        raise HTTPException(status_code=400, detail="notes field is required")
    if not isinstance(notes, str):
        raise HTTPException(status_code=400, detail="notes must be a string")
    if len(notes) > 8192:
        raise HTTPException(status_code=400, detail="notes too long (max 8192 chars)")
    try:
        result = _backtest_results.get(job_id)
        if result is None:
            # D-9 四期 (Simon 评审并入): 写入前读旧 result 大 JSON 下沉工作线程,
            # 与 notes_get 读路径口径一致.
            result = await asyncio.to_thread(BacktestJobRepo.load_result, job_id)
    except Exception as e:
        logger.warning(f"backtest_notes_put DB result fallback 失败 ({job_id}): {e}")
        result = None
    if result is None:
        # I2-014 (2026-08-16): 不得伪造 {"equity_curve": [], "trades": []} 空壳 result —
        # 旧实现会让 FAILED/未完成 job 经此路径「复活」出可读的空壳, 推翻 D-6 修复
        # (GET /result 对无结果任务 404 的契约). 无结果任务的备注无落点, 明确 409.
        raise HTTPException(
            status_code=409,
            detail="任务尚未产出回测结果, 暂不支持添加备注 (结果产出后可再次提交)",
        )
    result["notes"] = notes
    _backtest_results[job_id] = result
    try:
        BacktestJobRepo.upsert_result(job_id, result)
    except Exception as e:
        logger.warning(f"backtest_notes_put upsert_result 失败 ({job_id}): {e}")
        raise internal_http(503, "notes_persist_failed", e, logger) from e
    write_audit_log(
        "BACKTEST_NOTES_UPDATE",
        {"job_id": job_id, "operator": user.username, "notes_len": len(notes)},
    )
    return {"job_id": job_id, "notes": notes}
