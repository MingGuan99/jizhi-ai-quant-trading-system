"""扩展 API：算法订单、回测、资讯、改单、多账户

与 api.py 同样使用 _dispatch_command 走 IPC 桥转 Engine。
对前端约定的接口形状参见 web_frontend/src/components/views/{AlgoOrdersView,BacktestView,NewsView,ModifyOrderDialog}.tsx。

P2-17 大文件拆分第二批第一刀（2026-10-24）: G-12 策略部署段（原 4779-5436 行）
已外移 ``extras_deploy`` 子模块, 本壳对其全量 re-export —— ``extras.<name>`` 的
import 面与 monkeypatch 缝面保形; ``extras_router`` 对象唯一在 ``extras_router``
载体定义（壳与子模块共用同一实例, 路由注册面不变）。

第二刀（2026-10-24）: 交易端点段外移 ``extras_algo``（算法订单/改单, 原 130-170 /
259-644 行, 另 ``normalize_algo_display_qty`` 原 2638-2662 行）与
``extras_special_orders``（逆回购/打新/条件单/隔夜/盘后, 原 2166-2867 行）两子模块。
与第一刀（段在文件尾, EOF re-export 即保形）不同, 本两段原位在文件中段, 故改用
**位置化导入**: 名称在壳内原位绑定（``extras.<name>`` import / monkeypatch 缝面
保形）, 子模块端点经共用 ``extras_router`` 载体在壳内原行注册。顺序对拍唯一位移:
``/api/calendar/is_trading_now`` 原在 algo_list/presets 与 algo_create 之间, 现顺延至
modify_order 之后 —— 两段与壳内全部路径形状互不相交, 无路由遮蔽语义; OpenAPI
快照按 paths dict 比较, 与顺序无关。``_algo_orders``/``_algo_orders_lock`` 经壳
re-export 同一对象（``ipc_bridge._ingest_algo`` 跨模块写 / 审计测试读, dict/Lock
引用共享天然可见）; ``AlgoOrderRepo`` 保留壳命名空间（tests 经
``extras.AlgoOrderRepo`` 触达）; ``import uuid`` 随 algo_create 外移成为壳内死导入,
一并移除。
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import re as _re
import threading
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Annotated, Any

from my_trader_pkg.env_utils import env_str, env_truthy_strict_one
from fastapi import Depends, HTTPException, Request
from pydantic import BaseModel, Field, StrictBool, StrictInt, StrictStr
from my_trader_pkg.common.tz_utils import _CN_TZ, now_cn
from web_monitor.public_error import internal_http, public_error_text
from web_monitor.schemas import (
    ConditionalSimpleListOut,
    CorporateActionsOut,
    DeployStatusOut,
    HistoricalDatesOut,
    HistoricalSymbolsOut,
    InvariantsOut,
    PreFlightOut,
    TcaRecentOut,
    TradingCalendarOut,
)

try:
    from my_trader_pkg.ipc import messages as ipc_msgs
    from my_trader_pkg.engine.persistence import (
        AlgoOrderRepo,
        AttributionSnapshotRepo,
        BacktestJobRepo,
        DatabaseMaintenance,
        TcaRecordRepo,
    )

    from ..audit_log import write_audit_log
    from ..auth import User, get_current_user, require_admin, require_trade
    from ..ipc_bridge import COMMAND_TIMEOUT_SEC, get_bridge
    from .backtest_common import (
        _A_STOCK_SYMBOL_RE,
        _BENCHMARK_SYMBOLS,
        _DATE_RE,
        _GRID_MAX_COMBOS,
        _STRATEGY_ID_RE,
        _VALID_ACCT,
        _VALID_BOOK,
        _VALID_CCY,
        _VALID_DATA_TYPE,
        _VALID_EXEC_ALGOS,
        _VALID_OMS,
        _VALID_OPTUNA_PRUNERS,
        _VALID_OPTUNA_SAMPLERS,
        _VALID_STRATEGIES_MAX,
        _backtest_baselines,
        _backtest_experiments,
        _backtest_jobs,
        _backtest_results,
        _backtest_shared,
        # 死副本收敛 (2026-07-23): 校验/归属 helper 权威在 backtest_common;
        # 此处仅 re-export, 供历史 tests 仍从 extras 导入时不破兼容.
        _check_job_owner,
        _check_job_owner_async,
        _expand_grid,
        _filter_jobs_by_owner,
        _get_result_with_db_fallback_async,
        _grid_jobs,
        _trim_lru_with_db,
        _validate_backtest_run_payload,
        _validate_exec_algorithms,
        _validate_fill_model,
        _validate_json_body,
        _validate_latency_model,
        _validate_per_venue_configs,
        _validate_strategies,
        _validate_venue_config,
        _walkforward_jobs,
        get_backtest_result_with_fallback_async,
    )
except ImportError:
    from my_trader_pkg.ipc import messages as ipc_msgs
    from my_trader_pkg.engine.persistence import (
        AlgoOrderRepo,
        AttributionSnapshotRepo,
        DatabaseMaintenance,
        TcaRecordRepo,
    )

    from web_monitor.audit_log import write_audit_log
    from web_monitor.auth import User, get_current_user, require_admin, require_trade
    from web_monitor.ipc_bridge import COMMAND_TIMEOUT_SEC, get_bridge
    from web_monitor.routers.backtest_common import (
        _DATE_RE,
        _STRATEGY_ID_RE,
        _backtest_results,
        _check_job_owner_async,
        _get_result_with_db_fallback_async,
        _trim_lru_with_db,
        _validate_json_body,
        get_backtest_result_with_fallback_async,
    )

# P2-17 extras 拆分第一刀（2026-10-24）: ``extras_router`` 对象唯一在
# ``extras_router`` 载体定义, 壳与 ``extras_deploy`` 子模块共用同一 APIRouter 实例.
from .extras_router import extras_router

logger = logging.getLogger(__name__)


# ── 响应模型（response_model_debt 清偿 2026-10-26 Q18 批）────────────────────
# 逐站按处理器真实返回键集建模；降级分支才出现的键声明为可选并配
# response_model_exclude_none（成功分支键值本可为 null 的除外，如 parity 的
# commission/slippage、attribution 的 snapshot——那些不剔 None 防删键缩水）。


class BacktestParityOut(BaseModel):
    """来源：GET /api/backtest/parity（成功分支 6 键，commission/slippage 可空）。"""

    available: bool
    commission: dict[str, Any] | None = None
    slippage: dict[str, Any] | None = None
    position_limits: dict[str, Any]
    universe: dict[str, Any]
    source: str


class BacktestExplainStatusOut(BaseModel):
    """来源：GET /api/backtest/explain（可解读与已退役双分支合一）。"""

    available: bool
    reason: str
    job_id: str | None = None
    summary: dict[str, Any] | None = None


class HistoricalCoverageOut(BaseModel):
    """来源：GET /api/historical/coverage（coverage_summary 键并集）。"""

    symbols: list[dict[str, Any]]
    total_bytes: int
    root: str
    error: str | None = None


class KlineBarsOut(BaseModel):
    """来源：GET /api/kline/bars。"""

    bars: list[dict[str, Any]]
    count: int
    instrument_id: str
    period: str
    fq: str | None = None
    error: str | None = None


class IntradayBarsOut(BaseModel):
    """来源：GET /api/kline/intraday。"""

    bars: list[dict[str, Any]]
    count: int
    instrument_id: str
    error: str | None = None


class ScannerRunOut(BaseModel):
    """来源：POST /api/scanner/run（成功与三支降级分支键并集）。"""

    results: list[dict[str, Any]]
    count: int
    trade_date: str | None = None
    note: str | None = None
    error: str | None = None


class AttributionCurrentOut(BaseModel):
    """来源：GET /api/attribution/current（snapshot 键恒在、值可 null）。"""

    snapshot: dict[str, Any] | None


class AttributionHistoryOut(BaseModel):
    """来源：GET /api/attribution/history。"""

    snapshots: list[dict[str, Any]]
    stale_window: bool


class NewsFeedOut(BaseModel):
    """来源：GET /api/news（成功与缓存/降级分支键并集）。"""

    items: list[dict[str, Any]]
    source_count: int
    cached: bool | None = None
    note: str | None = None
    error: str | None = None


class DeepResearchListOut(BaseModel):
    """来源：GET /api/deep-research/{reports,dragon-tiger,institutional}（键并集）。"""

    items: list[dict[str, Any]]
    source: str
    cached: bool | None = None
    error: str | None = None


class LayoutListOut(BaseModel):
    """来源：GET /layouts（list_layouts 行 + _filename 注入键）。"""

    layouts: list[dict[str, Any]]


class WorkspaceListOut(BaseModel):
    """来源：GET /workspaces（3 内置 + 自定义）。"""

    workspaces: list[dict[str, Any]]


class AccountListOut(BaseModel):
    """来源：GET /accounts（attach_engine_account_truth 条件键可空）。"""

    accounts: list[dict[str, str]]
    active: str
    engine_active_account: Any | None = None
    account_diverged: bool | None = None


class AccountActivateOut(BaseModel):
    """来源：POST /accounts/{id}/activate（/api 前缀别名同 schema）。"""

    success: bool
    active: str
    engine_routed: bool


class SimpleSuccessOut(BaseModel):
    """来源：POST/DELETE /workspaces/{name}、POST/DELETE /layouts/{name}。"""

    success: bool


# GET /layouts/{name}（load_layout_api）返回用户自定义 JSON 布局，键动态，
# 以 ``dict[str, Any]`` 声明（不建空模型防滤键缩水）。


class RiskDashboardOut(BaseModel):
    """来源：GET /risk/dashboard（circuit_breaker/daily_loss 当前恒 null）。"""

    circuit_breaker: dict[str, Any] | None
    daily_loss: dict[str, Any] | None
    position_guard: dict[str, Any] | None
    order_submit_stats: dict[str, Any] | None


class JournalTradesOut(BaseModel):
    """来源：GET /journal/trades、GET /api/trades。"""

    trades: list[dict[str, Any]]
    summary: dict[str, Any]
    count: int


class JournalFillsOut(BaseModel):
    """来源：GET /api/fills。"""

    fills: list[dict[str, Any]]
    count: int


class JournalFillsTodayOut(BaseModel):
    """来源：GET /api/fills/today。"""

    fills: list[dict[str, Any]]
    count: int
    window: dict[str, int]


class JournalOrdersOut(BaseModel):
    """来源：GET /journal/orders。"""

    orders: list[dict[str, Any]]
    count: int


class ComplianceReportListOut(BaseModel):
    """来源：GET /compliance/list。"""

    reports: list[dict[str, Any]]


class ReplayFileListOut(BaseModel):
    """来源：GET /replay/files。"""

    files: list[dict[str, Any]]


class DataQualityReportOut(BaseModel):
    """来源：GET /api/data_quality/report（DataQualityReport 字段 + gate）。"""

    success: StrictBool
    report_at: StrictStr
    total_validations: StrictInt
    total_passed: StrictInt
    total_failed: StrictInt
    total_warned: StrictInt
    average_score: Annotated[float, Field(strict=True, ge=0.0, le=100.0)]
    details: list[dict[str, Any]]
    alerts: list[str]
    consumption_gate: dict[str, Any]


class DataQualityValidateOut(BaseModel):
    """来源：POST /api/data_quality/validate_quotes（evidence-only 质量投影）。"""

    success: StrictBool
    passed: StrictBool
    total_checks: StrictInt
    passed_checks: StrictInt
    failed_checks: StrictInt
    errors: list[str]
    warnings: list[str]
    quality_score: Annotated[float, Field(strict=True, ge=0.0, le=100.0)]
    consumption_gate: dict[str, Any]
    quality_run: dict[str, Any]
    evidence_only: StrictBool = False
    authority: StrictStr = ""
    operation_kind: StrictStr = ""
    dataset_manifest: dict[str, Any] = Field(default_factory=dict)
    quality_receipt: dict[str, Any] = Field(default_factory=dict)


class DataQualityRunOut(BaseModel):
    """来源：GET /api/data_quality/runs/{run_id}（只读质量产物/evidence 投影）。"""

    schema_version: StrictStr
    run_id: StrictStr
    dataset_hash: StrictStr
    created_at: Annotated[float, Field(strict=True)]
    report: dict[str, Any]
    status: StrictStr
    consumption_gate: dict[str, Any]
    evidence_only: StrictBool = False
    authority: StrictStr = ""
    operation_kind: StrictStr = ""
    dataset_manifest: dict[str, Any] = Field(default_factory=dict)
    quality_receipt: dict[str, Any] = Field(default_factory=dict)


class InstrumentsListOut(BaseModel):
    """来源：GET /api/instruments/list（InstrumentCache.to_dict 键集）。"""

    instruments: list[dict[str, Any]]
    total: int
    source: str
    cached_at: float | None = Field(default=None, description="缓存写入时间戳（仅缓存命中分支）")
    expires_at: float | None = Field(default=None, description="缓存过期时间戳（仅缓存命中分支）")


class InstrumentsSearchOut(BaseModel):
    """来源：GET /api/instruments/search。"""

    results: list[dict[str, Any]]
    count: int
    query: str


class QuotesSnapshotOut(BaseModel):
    """来源：POST /api/quotes/snapshot（snapshots 键恒在、空降级时为 {}）。"""

    snapshots: dict[str, Any]
    count: int
    source: str


class InstrumentsEnrichOut(BaseModel):
    """来源：POST /api/instruments/enrich（details 键恒在、空降级时为 {}）。"""

    details: dict[str, Any]
    count: int
    source: str


# P2-17 extras 拆分第二刀（2026-10-24）: 算法订单/改单段外移 ``extras_algo`` 子模块.
# 位置化导入: 名称在壳内原位绑定（等价第一刀 EOF re-export 的兼容面）, 其端点经共用
# ``extras_router`` 载体在本行注册 —— 路由注册顺序与拆分前逐位保形（唯一位移:
# /api/calendar/is_trading_now 原在 algo_list/presets 与 algo_create 之间, 现顺延至
# modify_order 之后; 全部路径形状互不相交, 无遮蔽语义, OpenAPI 快照按 paths dict
# 比较与顺序无关）.
from .extras_algo import (
    _ALGO_ORDERS_MAX,
    _INSTRUMENT_ID_RE,
    _algo_orders,
    _algo_orders_lock,
    algo_create,
    modify_order,
    normalize_algo_display_qty,
)

# _DATE_RE / _STRATEGY_ID_RE / _A_STOCK_SYMBOL_RE / _trim_lru_with_db
# 已迁移至 backtest_common.py, 从该模块导入 (见 above import); 现存壳内消费方为
# ipc_bridge._ingest_algo 经 ``_extras._trim_lru_with_db`` 属性调用, 导入行保留作 re-export.


def _validate_exchange(exchange: str) -> None:
    """P2-14 收敛（2026-05-10）：exchange 校验委托到 ExchangeResolver 权威源."""
    try:
        from my_trader_pkg.adapters.common.exchange_resolver import ExchangeResolver

        ExchangeResolver.from_suffix(exchange)  # 成功即合法，非法抛 ValueError
    except (ValueError, ImportError) as e:
        raise HTTPException(status_code=400, detail="exchange 仅支持 SH/SZ/BJ") from e


# ═══════════════════════════════════════════════════════════════
# 交易日历 (假日兜底)
# ═══════════════════════════════════════════════════════════════

# 进程内日缓存: 法定假日表一天内不会变, 前端可能高频拉; 跨日自动失效 (date 变即 miss)
_CALENDAR_CACHE: dict[str, Any] = {"date": "", "is_trading_day": False}


def _resolve_is_trading_day(now: datetime) -> bool:
    """走 AfterHoursTradingManager.is_trading_day(); 失败兜底走交易日历单源.

    I-P2-01 收敛 (2026-08-29): 原 ImportError/异常兜底为 ``weekday() < 5``
    周末自判 (债-09 同款语义残留, 假日误标交易日), 改委托
    ``market.trading_session.is_trading_day`` (fail-open 单源, 展示用途非下单).
    """
    try:
        from my_trader_pkg.execution.after_hours_trading import AfterHoursTradingManager
    except ImportError:
        from my_trader_pkg.market.trading_session import is_trading_day

        return is_trading_day(now)
    try:
        return bool(AfterHoursTradingManager.is_trading_day())
    except Exception as e:
        logger.warning(f"is_trading_day 失败, 回退交易日历单源: {e}")
        from my_trader_pkg.market.trading_session import is_trading_day

        return is_trading_day(now)


def _compute_session(now: datetime, is_trading_day: bool) -> tuple[str, bool]:
    """根据 is_trading_day 和时间计算 session label.

    session ∈ {'closed', 'pre_open', 'morning', 'lunch', 'afternoon', 'after_close'}.
    """
    if not is_trading_day:
        return "closed", False
    minutes = now.hour * 60 + now.minute
    if minutes < 9 * 60 + 30:
        return "pre_open", False
    if minutes <= 11 * 60 + 30:
        return "morning", True
    if minutes < 13 * 60:
        return "lunch", False
    if minutes <= 15 * 60:
        return "afternoon", True
    return "after_close", False


@extras_router.get("/api/calendar/is_trading_now", response_model=TradingCalendarOut)
async def calendar_is_trading_now(
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """A 股交易日历查询: 当前是否交易日 / 交易时段.

    前端 ConnectionBanner / useTradingSession hook 用这个端点判断是否要在
    节假日抑制 "Engine 未推送行情" 橙色 banner. 不需要 auth (无敏感数据).

    后端 ``AfterHoursTradingManager.is_trading_day()`` 自带 exchange_calendars +
    配置文件 + 内置硬编码三级回退, 与盘后交易 / 策略调度同源, 避免前后端节假日表
    分裂导致显示不一致.

    Response:
        {"date": "YYYY-MM-DD", "is_trading_day": bool, "is_trading_now": bool,
         "session": "closed|pre_open|morning|lunch|afternoon|after_close"}
    """
    now = now_cn()
    today = now.strftime("%Y-%m-%d")

    if _CALENDAR_CACHE.get("date") == today:
        is_trading_day = bool(_CALENDAR_CACHE["is_trading_day"])
    else:
        is_trading_day = _resolve_is_trading_day(now)
        _CALENDAR_CACHE["date"] = today
        _CALENDAR_CACHE["is_trading_day"] = is_trading_day

    session, is_trading_now = _compute_session(now, is_trading_day)
    return {
        "date": today,
        "is_trading_day": is_trading_day,
        "is_trading_now": is_trading_now,
        "session": session,
    }


# ═══════════════════════════════════════════════════════════════
# 回测共享状态 / 校验 helper: 权威源 backtest_common (本文件仅 re-export)
# ═══════════════════════════════════════════════════════════════

# SED-BT-601 (审计 2026-08-19): 此处曾有一份 _load_research_jobs +
# _RESEARCH_JOB_TYPES 死副本 (2026-07-23 死副本收敛时漏删) —— 与
# backtest_common 权威版双实现且行为漂移 (本版只认 type 键 + engine='qlib'
# 过滤; 权威版 I2-002 修复后认 kind 双字段)。全仓零调用方 (research_jobs
# 端点走 backtest_common 版), 删除收敛; 活实现见 backtest_common。


@extras_router.get("/api/tca/recent", response_model=TcaRecentOut)
async def tca_recent(
    limit: int = 200,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """最近 N 条 TCA 记录，按 finished_at_ms 降序。"""
    try:
        records = TcaRecordRepo.recent(limit=limit)
        summary = TcaRecordRepo.summary_today()
    except Exception as e:
        logger.warning(f"TCA 查询失败: {e}")
        return {"records": [], "summary": {"count": 0}}
    return {"records": records, "summary": summary}


# ═══════════════════════════════════════════════════════════════
# 回测分析只读：口径一致性(parity) / 结果解读(explain)
# 落此处而非 backtest_analysis.py —— 后者已在 1000 行棘轮线边缘(999 行),
# 任何实质增量都会越过 python_large_files 阈值(门禁回填要求);
# 本模块 docstring 已含「回测」面, 且 backtest_common helper 已在此导入。
# ═══════════════════════════════════════════════════════════════


@extras_router.get("/api/backtest/parity", response_model=BacktestParityOut)
async def backtest_parity(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """回测↔实盘口径一致性 (parity) 只读探查.

    费率/滑点权威源纯读现成 (ConfigManager + CommissionManager + ExecutionConfig);
    持仓限制 / 标的池 / 时间范围需引擎或已跑回测 result 对拍, 无则诚实降级为
    ``{available:false, reason:"engine_unavailable"}``. 本端点只回传「口径参数」,
    **不伪造「一致」结论** —— 是否一致由调用方对拍.
    """
    commission: dict[str, Any] | None = None
    slippage: dict[str, Any] | None = None

    # 费率: commission.py 的 CommissionManager + execution_config 访问器 (纯读).
    try:
        from my_trader_pkg.configs.commission import get_commission_manager
        from my_trader_pkg.configs.execution_config import execution_config

        mgr = get_commission_manager()
        commission = {
            "rate": execution_config.commission_rate(),
            "min": execution_config.commission_min(),
            # 印花税税率: 卖出单边, 由 CommissionManager.estimate_stamp_tax 在
            # 参考 turnover 上反推 (取 1e6 避免 round(..., 2) 把税率吞为 0).
            "stamp_tax": mgr.estimate_stamp_tax(1_000_000.0, "SELL", "SSE_STOCK") / 1_000_000.0,
        }
    except Exception as e:  # 配置模块缺失/读取失败 → 字段降级为 null, 不 5xx
        logger.warning(f"parity 费率读取失败: {e}")

    # 滑点: ConfigManager schema 键 execution.max_slippage_bps / execution.slippage_buffer.
    try:
        from my_trader_pkg.configs import get_config

        cfg = get_config()
        slippage = {
            "max_slippage_bps": cfg.get_float("execution.max_slippage_bps", 50.0),
            "slippage_buffer": cfg.get_float("execution.slippage_buffer", 0.001),
        }
    except Exception as e:  # 配置缺失 → 字段降级为 null, 不 5xx
        logger.warning(f"parity 滑点读取失败: {e}")

    return {
        "available": commission is not None or slippage is not None,
        "commission": commission,
        "slippage": slippage,
        "position_limits": {"available": False, "reason": "engine_unavailable"},
        "universe": {"available": False, "reason": "engine_unavailable"},
        "source": "config",
    }


@extras_router.get(
    "/api/backtest/explain",
    response_model=BacktestExplainStatusOut,
    response_model_exclude_none=True,
)
async def backtest_explain_status(
    job_id: str | None = None,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """AI 解读回测结果 (explain) —— LLM 后端已随 DSH 迁移退役, 诚实降级.

    原 ``POST /api/backtest/explain/{job_id}`` (LLMGateway 生成 markdown) 已删除,
    自然语言解读无数据源. 裸 GET (无 ``job_id``) 恒返回
    ``{available:false, reason:"explain_backend_retired"}``; 传 ``job_id`` 时复用
    backtest_common 的 result 读取, 返回**非 LLM 结构化指标摘要** (不伪造文案).
    """
    if not job_id:
        return {
            "available": False,
            "reason": "explain_backend_retired",
            "job_id": None,
        }

    job_id = str(job_id).strip()
    # 与 backtest_analysis 的 export 端点口径一致: job_id 格式守卫 + DB fallback + owner 校验.
    if len(job_id) > 64 or not all(c.isalnum() or c in ".-_" for c in job_id):
        raise HTTPException(status_code=400, detail="Invalid job_id format")
    result = await _get_result_with_db_fallback_async(job_id)
    if result is None:
        raise HTTPException(status_code=404, detail="任务不存在或无结果")
    await _check_job_owner_async(job_id, user)

    raw_job = result.get("job")
    job: dict[str, Any] = raw_job if isinstance(raw_job, dict) else {}
    raw_metrics = result.get("metrics")
    metrics: dict[str, Any] = raw_metrics if isinstance(raw_metrics, dict) else {}

    return {
        "available": True,
        "reason": "non_llm_metrics_summary",
        "job_id": job_id,
        "summary": {
            "symbol": job.get("symbol", "") or "",
            "strategy_id": job.get("strategy_id", "") or "",
            "status": job.get("status", "") or result.get("status", "") or "",
            "trades": len(result.get("trades", []) or []),
            "total_return_pct": metrics.get("total_return_pct"),
            "max_drawdown_pct": metrics.get("max_drawdown_pct"),
            "sharpe_ratio": metrics.get("sharpe_ratio"),
            "win_rate_pct": metrics.get("win_rate_pct"),
        },
    }


# ═══════════════════════════════════════════════════════════════
# 历史数据池 — DuckDB / pyarrow 查询录制的 Parquet 分区
# ═══════════════════════════════════════════════════════════════


# ═══════════════════════════════════════════════════════════════
# V2.12 Universe (标的池) 选型 — 预定义 / 行业 / 概念 / 自定义
# ═══════════════════════════════════════════════════════════════


# ═══════════════════════════════════════════════════════════════
# V2.9.3 Parquet Catalog Browser — 全局统计 + 单 symbol 文件浏览
# 复用 python/historical.py 模块, 加深 data_type 推断与 instrument 元数据
# ═══════════════════════════════════════════════════════════════


@extras_router.get(
    "/api/historical/coverage",
    response_model=HistoricalCoverageOut,
    response_model_exclude_none=True,
)
async def historical_coverage(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """已录制的历史数据覆盖（symbol × 天数 × 文件大小）。"""
    try:
        from my_trader_pkg.market.historical import coverage_summary
    except ImportError:
        return {"symbols": [], "total_bytes": 0, "root": ""}
    try:
        # E-05 (J4 batch4a 2026-10-20): coverage_summary 扫全 catalog 文件/大小,
        # 同步跑在事件循环文件量大时冻结 API; 对齐同文件 kline_bars 的 to_thread。
        return await asyncio.to_thread(coverage_summary)
    except Exception as e:
        logger.warning(f"historical coverage 查询失败: {e}")

        return {"symbols": [], "total_bytes": 0, "error": public_error_text(str(e))}


@extras_router.get("/api/historical/symbols", response_model=HistoricalSymbolsOut)
async def historical_symbols(user: User = Depends(get_current_user)) -> dict[str, Any]:
    try:
        from my_trader_pkg.market.historical import list_symbols

        # E-05: 同 coverage —— 目录扫描类读下沉线程池。
        return {"symbols": await asyncio.to_thread(list_symbols)}
    except Exception:
        return {"symbols": []}


@extras_router.get("/api/historical/dates", response_model=HistoricalDatesOut)
async def historical_dates(symbol: str, user: User = Depends(get_current_user)) -> dict[str, Any]:
    try:
        from my_trader_pkg.market.historical import list_dates

        # E-05: 同 coverage —— 目录扫描类读下沉线程池 (ValueError 400 语义经
        # to_thread 原样透传)。
        return {"symbol": symbol, "dates": await asyncio.to_thread(list_dates, symbol)}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    except Exception:
        return {"symbol": symbol, "dates": []}


# ═══════════════════════════════════════════════════════════════
# K 线 OHLCV 查询 — 从 Parquet 分时数据聚合分钟/日级别柱线
# ═══════════════════════════════════════════════════════════════


def _resolve_kline_end_date(before_ts: int | None, existing_end_date: str | None) -> str | None:
    """把 ``before_ts`` (ms epoch) 折算成 CST 日期, 决定真正下发给 aggregator 的 ``end_date``.

    历史向左懒加载: 前端 ``before_ts = 当前已加载最早柱.ms``, 后端必须让 xtdata
    真正翻页拉更早 N 根 (而不是返回最近 N 根再后过滤, 会死循环空返).

    Returns:
        实际 ``end_date`` 字符串 (YYYY-MM-DD); ``None`` 表示不限. 若调用方已传
        ``existing_end_date``, 取较早的那个 (更严格的过滤).
    """
    if before_ts is None or before_ts <= 0:
        return existing_end_date
    # 债-06: CST 固定偏移收敛到 tz_utils 权威常量 (Asia/Shanghai 自 1991 起
    # 无夏令时, 与固定 +08:00 语义等价).
    cst = _CN_TZ
    # before_ts - 1ms 取 CST 日期: 让 end_date 当天 (含) 的 bar 全保留,
    # 最终 ms 精度后过滤 (``t < before_ts``) 兜底剔掉 >= before_ts 那些.
    proposed_end = datetime.fromtimestamp(max(0, (before_ts - 1) / 1000.0), tz=cst).strftime(
        "%Y-%m-%d"
    )
    if existing_end_date is None or proposed_end < existing_end_date:
        return proposed_end
    return existing_end_date


@extras_router.get(
    "/api/kline/bars",
    response_model=KlineBarsOut,
    response_model_exclude_none=True,
)
async def kline_bars(
    instrument_id: str,
    period: str = "1m",
    start_date: str | None = None,
    end_date: str | None = None,
    limit: int = 480,
    before_ts: int | None = None,
    fq: str = "none",
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """获取指定标的的 OHLCV K 线柱线。

    Query params:
      - ``instrument_id``: 标的代码，如 ``600000.SH``
      - ``period``: 周期，``1m`` / ``5m`` / ``15m`` / ``30m`` / ``60m`` / ``1d`` /
        ``1w`` / ``1M`` / ``1y``，默认 ``1m``
      - ``start_date``: 起始日期 ``YYYY-MM-DD``（可选）
      - ``end_date``: 截止日期 ``YYYY-MM-DD``（可选）
      - ``limit``: 最大返回条数，默认 480，上限 5000
      - ``before_ts``: 历史向左懒加载时传入当前已加载最早柱的 ms 时间戳，
        后端只返回严格早于该时间戳的柱。前端 KLineChart 在用户滚动到左边界时自动传入。
      - ``fq``: 复权类型 ``none`` (不复权 / 除权显示) / ``front`` (前复权) /
        ``back`` (后复权)，默认 ``none``. 非 ``none`` 强制走 xtdata 旁路.

    Returns:
      ``{"bars": [{"t": ms_epoch, "o": open, "h": high, "l": low, "c": close, "v": volume, "synthetic"?: bool}, ...], "count": N}``
      ``t`` 为毫秒级 UNIX 时间戳；``synthetic: true`` 表示合成兜底数据。
      bars 按时间升序排列。
    """
    if not _INSTRUMENT_ID_RE.match(instrument_id):
        raise HTTPException(
            status_code=400, detail=f"Invalid instrument_id format: {instrument_id!r}"
        )
    if not _re.match(r"^(?:(?:1|5|15|30|60)m|1d|1w|1M|1y)$", str(period)):
        raise HTTPException(status_code=400, detail=f"Invalid period: {period!r}")
    if fq not in ("none", "front", "back"):
        raise HTTPException(
            status_code=400,
            detail=f"Invalid fq: {fq!r}, expected one of none/front/back",
        )

    # 前端打开这只 K 线 → Engine 把它加进 watch-list, 后续 quote_update
    # 不再被 _QUOTE_FILTERED_EVENT_TYPES 滤掉. 见 api.py:_opportunistic_subscribe.
    # 失败静默, 不阻断历史 bar 读取.
    _bridge = get_bridge()
    if _bridge is not None:
        try:
            await _bridge.send_command(
                "subscribe_instruments",
                {"instruments": [instrument_id], "data_types": ["quote_snapshot"]},
                timeout=2.0,
            )
        except Exception as _e:
            logger.debug(f"K线 opportunistic subscribe 失败 (非致命): {_e}")

    try:
        from my_trader_pkg.market.kline_aggregator import get_kline_bars

        # before_ts 懒加载: 旧实现只做后过滤, xtdata 永远返回"最近 N 根"导致
        # 向左翻页死循环空返. 现在 before_ts → end_date, 让 xtdata 真正翻页.
        # (2026-05-16 fix) 详见 _resolve_kline_end_date docstring.
        effective_end_date = _resolve_kline_end_date(before_ts, end_date)

        bars = await asyncio.to_thread(
            get_kline_bars,
            instrument_id=instrument_id,
            period=period,
            start_date=start_date,
            end_date=effective_end_date,
            limit=min(limit, 5000),
            fq=fq,
        )
        if before_ts is not None and before_ts > 0:
            bars = [b for b in bars if isinstance(b.get("t"), (int, float)) and b["t"] < before_ts]
        return {
            "bars": bars,
            "count": len(bars),
            "instrument_id": instrument_id,
            "period": period,
            "fq": fq,
        }
    except ImportError as e:
        logger.warning(f"kline_aggregator 导入失败: {e}")
        return {
            "bars": [],
            "count": 0,
            "instrument_id": instrument_id,
            "period": period,
            "error": "kline module unavailable",
        }
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    except Exception as e:
        logger.warning(f"K线查询失败 ({instrument_id}/{period}): {e}")
        # P3 修复 (2026-08-16): 内部异常原文不外泄, 详情仅在服务端日志。
        return {
            "bars": [],
            "count": 0,
            "instrument_id": instrument_id,
            "period": period,
            "error": "K线查询失败, 详见服务端日志",
        }


@extras_router.get(
    "/api/intraday/bars",
    response_model=IntradayBarsOut,
    response_model_exclude_none=True,
)
async def intraday_bars(
    instrument_id: str,
    date: str | None = None,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """获取指定标的的日内分时数据（1 分钟粒度）。

    Query params:
      - ``instrument_id``: 标的代码，如 ``600000.SH``
      - ``date``: 日期 ``YYYY-MM-DD``，默认今天

    Returns:
      ``{"bars": [{"t": offset_min, "price": float, "avgPrice": float, "volume": float, "isUp": bool}, ...], "count": N}``
    """
    if not _INSTRUMENT_ID_RE.match(instrument_id):
        raise HTTPException(
            status_code=400, detail=f"Invalid instrument_id format: {instrument_id!r}"
        )
    try:
        from my_trader_pkg.market.kline_aggregator import get_intraday_bars

        # E-05 (J4 batch4a 2026-10-20): 同族 kline_bars 已 to_thread,
        # 日内分时读同步跑在事件循环属同文件不对称, 一并下沉线程池。
        bars = await asyncio.to_thread(get_intraday_bars, instrument_id=instrument_id, date=date)
        return {"bars": bars, "count": len(bars), "instrument_id": instrument_id}
    except ImportError as e:
        logger.warning(f"kline_aggregator 导入失败: {e}")
        return {
            "bars": [],
            "count": 0,
            "instrument_id": instrument_id,
            "error": "kline module unavailable",
        }
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    except Exception as e:
        logger.warning(f"日内分时查询失败 ({instrument_id}): {e}")

        return {
            "bars": [],
            "count": 0,
            "instrument_id": instrument_id,
            "error": public_error_text(str(e)),
        }


# ═══════════════════════════════════════════════════════════════
# Scanner 后端化（R-10）：DuckDB 跑筛选，避免前端 N 千标的 setInterval
# ═══════════════════════════════════════════════════════════════


_SCANNER_FIELD_MAP = {
    "changePct": "(last_price - pre_close) / NULLIF(pre_close, 0) * 100",
    "last": "last_price",
    "vol": "volume",
    "turnover": "turnover",
    "amplitude": "(high - low) / NULLIF(pre_close, 0) * 100",
    "spread": "(ask_price - bid_price) / NULLIF((ask_price + bid_price) / 2, 0) * 100",
}
_SCANNER_OPS = frozenset({">", ">=", "<", "<=", "="})


@extras_router.post(
    "/api/scanner/run",
    response_model=ScannerRunOut,
    response_model_exclude_none=True,
)
async def scanner_run(req: Request, user: User = Depends(get_current_user)) -> dict[str, Any]:
    """对录制 Parquet 执行扫描器筛选（R-10）。

    Body 形如：
      ``{"rules": [{"field":"changePct","op":">","value":3}], "trade_date":"YYYY-MM-DD",
         "exchange":"SH"|"SZ"|"BJ", "sort_key":"changePct", "sort_dir":"desc", "limit":200}``

    无录制数据 / DuckDB 未装 → 返回 ``{"results": [], "error": ...}``，前端 fallback
    到 in-memory store filter（旧行为）。
    """
    # P3 修复 (2026-08-16): req.json() 解析失败此前冒泡 500, 输入错误应 400。
    try:
        body = await req.json()
    except ValueError as e:
        raise HTTPException(status_code=400, detail=f"Invalid JSON body: {e}") from e
    rules = body.get("rules") or []
    if not isinstance(rules, list) or len(rules) > 16:
        raise HTTPException(status_code=400, detail="rules 必须是 list 且 ≤16 项")

    where_clauses: list[str] = []
    params: list[Any] = []
    for r in rules:
        if not isinstance(r, dict):
            raise HTTPException(status_code=400, detail=f"rule 必须是对象: {r!r}")
        field = str(r.get("field", ""))
        op = str(r.get("op", ""))
        if field not in _SCANNER_FIELD_MAP or op not in _SCANNER_OPS:
            raise HTTPException(status_code=400, detail=f"非法 rule: {r!r}")
        try:
            value = float(r.get("value", 0))
        except (TypeError, ValueError, OverflowError) as e:
            raise HTTPException(status_code=400, detail=f"value 非数字: {r!r}") from e
        # P3 修复 (2026-08-16): NaN/Inf 会作为 SQL 参数进入 DuckDB 查询。
        if not math.isfinite(value):
            raise HTTPException(status_code=400, detail=f"value 必须为有限数值: {r!r}")
        # 参数化绑定，防 SQL 注入
        where_clauses.append(f"{_SCANNER_FIELD_MAP[field]} {op} ?")
        params.append(value)

    trade_date = body.get("trade_date")
    if trade_date is not None and not _DATE_RE.match(str(trade_date)):
        raise HTTPException(status_code=400, detail="trade_date 必须 YYYY-MM-DD")

    exchange = body.get("exchange")
    if exchange:
        _validate_exchange(exchange)

    sort_key = str(body.get("sort_key") or "changePct")
    sort_dir = "DESC" if str(body.get("sort_dir") or "desc").lower() == "desc" else "ASC"
    if sort_key not in _SCANNER_FIELD_MAP and sort_key != "id":
        raise HTTPException(status_code=400, detail=f"非法 sort_key: {sort_key}")
    sort_expr = "instrument_id" if sort_key == "id" else _SCANNER_FIELD_MAP[sort_key]

    # 裸 int() 对 str/list/bool 抛异常会冒泡 500 (2026-08-08 巡检) → 输入错误应 400。
    try:
        limit_raw = int(body.get("limit") or 200)
    except (TypeError, ValueError, OverflowError) as e:
        raise HTTPException(status_code=400, detail=f"非法 limit: {body.get('limit')!r}") from e
    limit = max(1, min(limit_raw, 1000))

    try:
        from my_trader_pkg.market.historical import _get_duckdb, _root_dir
    except ImportError:
        return {"results": [], "count": 0, "error": "historical layer unavailable"}

    duck = _get_duckdb()
    if duck is None:
        return {"results": [], "count": 0, "error": "duckdb not installed (pip install duckdb)"}

    root = _root_dir()
    if not root.exists():
        return {"results": [], "count": 0, "trade_date": trade_date, "note": "no recorded data"}

    pattern = str(root / "symbol=*" / "date=*" / "*.parquet")

    sub_clauses: list[str] = []
    sub_params: list[Any] = []
    if trade_date:
        sub_clauses.append("date = ?")
        sub_params.append(trade_date)
    if exchange:
        sub_clauses.append("instrument_id LIKE ?")
        sub_params.append(f"%.{exchange}")
    sub_where = ("WHERE " + " AND ".join(sub_clauses)) if sub_clauses else ""

    main_where = ("WHERE " + " AND ".join(where_clauses)) if where_clauses else ""

    sql = f"""
        WITH latest AS (
            SELECT instrument_id, date,
                   ARG_MAX(last_price, timestamp_ns)  AS last_price,
                   ARG_MAX(pre_close,  timestamp_ns)  AS pre_close,
                   ARG_MAX(bid_price,  timestamp_ns)  AS bid_price,
                   ARG_MAX(ask_price,  timestamp_ns)  AS ask_price,
                   ARG_MAX(high,       timestamp_ns)  AS high,
                   ARG_MAX(low,        timestamp_ns)  AS low,
                   ARG_MAX(volume,     timestamp_ns)  AS volume,
                   ARG_MAX(turnover,   timestamp_ns)  AS turnover,
                   MAX(timestamp_ns)                  AS timestamp_ns
            FROM read_parquet(?, hive_partitioning=true)
            {sub_where}
            GROUP BY instrument_id, date
        )
        SELECT instrument_id, last_price, pre_close, bid_price, ask_price,
               high, low, volume, turnover, timestamp_ns,
               date AS trade_date
        FROM latest
        {main_where}
        ORDER BY {sort_expr} {sort_dir} NULLS LAST
        LIMIT {limit}
    """
    try:
        # J4 切片5 E-04 (2026-10-24): read_parquet 全 catalog 扫描 + ARG_MAX 聚合
        # 同步跑在事件循环，文件量大时冻结 API 数秒（viewer 可触发）；对齐同文件
        # kline/journal 的 to_thread 范式，查询整体移入线程池。
        df = await asyncio.to_thread(
            lambda: duck.execute(sql, [pattern, *sub_params, *params]).fetch_df()
        )
    except Exception as e:
        logger.warning(f"scanner DuckDB 查询失败: {e}")

        return {"results": [], "count": 0, "error": public_error_text(str(e))}

    results = df.to_dict(orient="records") if hasattr(df, "to_dict") else []
    return {"results": results, "count": len(results), "trade_date": trade_date}


# ═══════════════════════════════════════════════════════════════
# 业绩归因 — 由 Engine AttributionEngine 周期性写 SQLite
# ═══════════════════════════════════════════════════════════════


@extras_router.get("/api/attribution/current", response_model=AttributionCurrentOut)
async def attribution_current(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """最新一条归因快照。前端 AttributionView 优先消费此数据。"""
    try:
        snap = AttributionSnapshotRepo.latest()
    except Exception as e:
        logger.warning(f"Attribution latest 查询失败: {e}")
        return {"snapshot": None}
    return {"snapshot": snap}


@extras_router.get("/api/attribution/history", response_model=AttributionHistoryOut)
async def attribution_history(
    trade_date: str | None = None,
    limit: int = 500,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """指定交易日的所有快照（按时间升序），用于绘制 PnL 演化曲线。"""
    if trade_date is None:
        # D-01 FIX: 使用 CN_TZ 日期而非系统本地时区 (债-06: 常量统一走 tz_utils)
        trade_date = datetime.now(_CN_TZ).date().isoformat()
    if not _DATE_RE.match(trade_date):
        raise HTTPException(status_code=400, detail="trade_date must be YYYY-MM-DD")
    # E-IA-O2: 热库只保留 DEFAULT_KEEP_DAYS 天(冷数据走 Parquet 归档, history 不读
    # 冷)。出窗日期热库必空——不标记时前端无从区分「当日无数据」与「数据已出热窗」。
    window_start = (
        datetime.now(_CN_TZ).date() - timedelta(days=DatabaseMaintenance.DEFAULT_KEEP_DAYS)
    ).isoformat()
    stale_window = trade_date < window_start
    try:
        snaps = AttributionSnapshotRepo.history(trade_date, limit=limit)
    except Exception as e:
        logger.warning(f"Attribution history 查询失败: {e}")
        return {"snapshots": [], "stale_window": stale_window}
    return {"snapshots": snaps, "stale_window": stale_window}


# ═══════════════════════════════════════════════════════════════
# Walk-forward 优化（参数寻优 + OOS 验证）
# 异步任务：调用 hyperopt.walk_forward_optimize；进度通过 EVT_BACKTEST_UPDATE
# 复用现有通道（status=WALKFORWARD/RUNNING/DONE）。
# ═══════════════════════════════════════════════════════════════


# H-13 审计修复: 保存 walkforward 异步 Task 强引用, 防 GC 回收导致任务静默丢失
# H-13 审计修复: walkforward 单 job 超时上限 (秒), 防永久 RUNNING

# MED-08 修复 (2026-07-16): backtest_batch 后台并发 IPC 转发任务的强引用容器 +
# 并发限流 Semaphore. 旧实现 50 个 config 串行 await bridge.send_command, 最坏
# 150s, 30s 中间件超时产生 PENDING 孤儿. 改为先批量写 DB (PENDING) → HTTP 立即
# 返回 job_ids → 后台 asyncio.gather 并发转发 (Semaphore(10) 限流) → 失败标 FAILED.


# ═══════════════════════════════════════════════════════════════
# V2.8 网格搜索 — 笛卡尔积参数扫描, 异步执行, WS 推送进度
# 与 walkforward 区别: grid 是穷举所有组合 (适合 2~3 维小规模), walkforward
# 是滚动 IS/OOS + 贝叶斯优化 (适合维度高/计算昂贵).
# ═══════════════════════════════════════════════════════════════

# H-13 审计修复: 保存 grid 异步 Task 强引用, 防 GC 回收导致任务静默丢失
# H-13 审计修复: grid 单 job 超时上限 (秒), 防永久 RUNNING
# M-21 审计修复: grid 单 job 并发组合限流, 防 200 组合并行打爆 BacktestEngine/线程池


@extras_router.on_event("startup")
async def _l31_startup_load_deploy_thresholds() -> None:
    """L-31 修复 (2026-07-21): 启动期从 DB 加载每策略部署阈值."""
    _load_deploy_thresholds_from_db()


# P0-04 (2026-11-03): research_worker 协作标志文件三函数
# (_write_research_cancel_flag / _write_research_pause_flag / _clear_research_pause_flag
# 及 _research_pause_flag_path) 随 qlib 回测泳道退役删除 —— worker 进程已不存在,
# 标志文件无人消费; 存量 qlib job 变为只读历史, 不可再控制.


# 回测扩展：对比 / 基线 / 批量 / 实验 / 报告
# ═══════════════════════════════════════════════════════════════


# ═══════════════════════════════════════════════════════════════
# 资讯（占位 / 可接入 RSS）
# ═══════════════════════════════════════════════════════════════


_NEWS_CACHE: dict[str, Any] = {"ts": 0.0, "items": []}
_NEWS_CACHE_TTL_SEC = 60.0
# 关键：缓存过期瞬间的并发请求会同时发起 fetch_all 形成"惊群"，对外
# RSS 源做出 N 倍流量放大；同时也是无 token 端点下的对外放大攻击向量。
# 用 asyncio.Lock 串行化 miss 路径：第一个请求 fetch + 写缓存，其余等
# 锁释放后从新缓存读取。
_NEWS_CACHE_LOCK = asyncio.Lock()


@extras_router.get(
    "/api/news",
    response_model=NewsFeedOut,
    response_model_exclude_none=True,
)
async def news_feed(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """从 config.news_rss_feeds 配置的 RSS 源拉取并合并。

    - 60 秒进程内缓存，避免对源站打雷
    - 任一源失败不影响其他源
    - feeds 列表为空时返回 ``{"items": []}``
    """
    try:
        from ..config import config
        from ..news_feed import fetch_all
    except ImportError:
        from web_monitor.config import config
        from web_monitor.news_feed import fetch_all

    feeds = list(getattr(config, "news_rss_feeds", []))
    if not feeds:
        return {
            "items": [],
            "source_count": 0,
            "note": "未配置 RSS 源；设置 MT_WEB_NEWS_RSS_FEEDS=url1,url2 启用",
        }

    now = time.time()
    if now - _NEWS_CACHE["ts"] < _NEWS_CACHE_TTL_SEC and _NEWS_CACHE["items"]:
        return {"items": _NEWS_CACHE["items"], "source_count": len(feeds), "cached": True}

    async with _NEWS_CACHE_LOCK:
        # 二次检查：可能在等锁期间另一请求已刷新了缓存。
        now2 = time.time()
        if now2 - _NEWS_CACHE["ts"] < _NEWS_CACHE_TTL_SEC and _NEWS_CACHE["items"]:
            return {"items": _NEWS_CACHE["items"], "source_count": len(feeds), "cached": True}

        try:
            items = await fetch_all(
                feeds,
                max_items=int(getattr(config, "news_max_items", 100)),
                timeout=int(getattr(config, "news_fetch_timeout", 5)),
            )
        except Exception as e:
            logger.warning(f"news_feed.fetch_all 全失败，返回上一份缓存: {e}")
            return {
                "items": _NEWS_CACHE["items"],
                "source_count": len(feeds),
                "cached": True,
                "error": public_error_text(str(e)),
            }

        _NEWS_CACHE["ts"] = now2
        _NEWS_CACHE["items"] = items
        return {"items": items, "source_count": len(feeds)}


# ═══════════════════════════════════════════════════════════════
# 深度资讯 — 研报 / 龙虎榜 / 机构调研（东方财富免费 API MVP）
# ═══════════════════════════════════════════════════════════════

_DEEP_CACHE: dict[str, Any] = {
    "reports_ts": 0.0,
    "reports": [],
    "dt_ts": 0.0,
    "dt": [],
    "survey_ts": 0.0,
    "survey": [],
}
_DEEP_CACHE_TTL_SEC = 120.0
_DEEP_CACHE_LOCK = asyncio.Lock()


@extras_router.get(
    "/api/deep_research/reports",
    response_model=DeepResearchListOut,
    response_model_exclude_none=True,
)
async def deep_research_reports(
    page_size: int = 20,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """研报列表 — 东方财富 RPT_LITERATURE_RESEARCHREPORT。"""
    try:
        from ..deep_research_api import fetch_research_reports
    except ImportError:
        from web_monitor.deep_research_api import fetch_research_reports

    now = time.time()
    async with _DEEP_CACHE_LOCK:
        if now - _DEEP_CACHE["reports_ts"] < _DEEP_CACHE_TTL_SEC and _DEEP_CACHE["reports"]:
            return {"items": _DEEP_CACHE["reports"], "cached": True, "source": "东方财富研报"}

        try:
            items = await fetch_research_reports(page_size=max(1, min(page_size, 50)))
        except Exception as e:
            logger.warning(f"研报拉取失败: {e}")
            return {
                "items": _DEEP_CACHE["reports"],
                "cached": True,
                "error": public_error_text(str(e)),
                "source": "东方财富研报",
            }

        _DEEP_CACHE["reports_ts"] = now
        _DEEP_CACHE["reports"] = items
        return {"items": items, "source": "东方财富研报"}


@extras_router.get(
    "/api/deep_research/dragon_tiger",
    response_model=DeepResearchListOut,
    response_model_exclude_none=True,
)
async def deep_research_dragon_tiger(
    page_size: int = 30,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """龙虎榜列表 — 东方财富 push2 接口。"""
    try:
        from ..deep_research_api import fetch_dragon_tiger
    except ImportError:
        from web_monitor.deep_research_api import fetch_dragon_tiger

    now = time.time()
    async with _DEEP_CACHE_LOCK:
        if now - _DEEP_CACHE["dt_ts"] < _DEEP_CACHE_TTL_SEC and _DEEP_CACHE["dt"]:
            return {"items": _DEEP_CACHE["dt"], "cached": True, "source": "东方财富龙虎榜"}

        try:
            items = await fetch_dragon_tiger(page_size=max(1, min(page_size, 50)))
        except Exception as e:
            logger.warning(f"龙虎榜拉取失败: {e}")
            return {
                "items": _DEEP_CACHE["dt"],
                "cached": True,
                "error": public_error_text(str(e)),
                "source": "东方财富龙虎榜",
            }

        _DEEP_CACHE["dt_ts"] = now
        _DEEP_CACHE["dt"] = items
        return {"items": items, "source": "东方财富龙虎榜"}


@extras_router.get(
    "/api/deep_research/institutional",
    response_model=DeepResearchListOut,
    response_model_exclude_none=True,
)
async def deep_research_institutional(
    page_size: int = 20,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """机构调研列表 — 东方财富 RPT_ORG_SURVEY。"""
    try:
        from ..deep_research_api import fetch_institutional_survey
    except ImportError:
        from web_monitor.deep_research_api import fetch_institutional_survey

    now = time.time()
    async with _DEEP_CACHE_LOCK:
        if now - _DEEP_CACHE["survey_ts"] < _DEEP_CACHE_TTL_SEC and _DEEP_CACHE["survey"]:
            return {"items": _DEEP_CACHE["survey"], "cached": True, "source": "东方财富机构调研"}

        try:
            items = await fetch_institutional_survey(page_size=max(1, min(page_size, 50)))
        except Exception as e:
            logger.warning(f"机构调研拉取失败: {e}")
            return {
                "items": _DEEP_CACHE["survey"],
                "cached": True,
                "error": public_error_text(str(e)),
                "source": "东方财富机构调研",
            }

        _DEEP_CACHE["survey_ts"] = now
        _DEEP_CACHE["survey"] = items
        return {"items": items, "source": "东方财富机构调研"}


# ═══════════════════════════════════════════════════════════════
# 多账户（占位）
# ═══════════════════════════════════════════════════════════════


# A-10 收敛 (2026-05-09): /api/accounts 详细版本已搬至 api.py 的 get_accounts;
# 删除 extras.py 重复定义 (api_router 先注册时该路由是死代码).


# ── 布局管理 ──────────────────────────────────────────────────


@extras_router.get("/layouts", summary="列出所有已保存布局", response_model=LayoutListOut)
async def list_layouts_api(user: User = Depends(get_current_user)) -> Any:
    try:
        from my_trader_pkg.common.window_layout import list_layouts

        return {"layouts": list_layouts()}
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


@extras_router.get(
    "/workspaces",
    summary="列出所有工作区（内置 + 自定义）",
    response_model=WorkspaceListOut,
)
async def list_workspaces_api(user: User = Depends(get_current_user)) -> Any:
    try:
        from my_trader_pkg.common.window_layout import list_layouts

        custom_layouts = list_layouts()
        builtin = [
            {
                "id": "intraday",
                "name": "日内交易",
                "description": "主屏看 K 线 / 订单簿，副屏看持仓和订单",
            },
            {"id": "research", "name": "研究", "description": "回测 + 多标的对比 + 新闻聚合"},
            {"id": "risk", "name": "风控", "description": "风险敞口 + 持仓 + 审计日志 + 告警"},
        ]
        custom = [
            {"id": f["name"], "name": f["name"], "description": "自定义工作区"}
            for f in custom_layouts
        ]
        return {"workspaces": builtin + custom}
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


async def attach_engine_account_truth(
    response: dict[str, Any], local_active: str
) -> dict[str, Any]:
    """W-2c (2026-09-15 交易动作审计): 账户 engine 对账唯一权威实现(F3 镜像) ——
    Web/Engine 各持进程内存态(_ACTIVE_ACCOUNT 非共享), engine 重启会回退第一可用
    账户而 Web 无感知。bridge 在线时短超时查 engine 真值, 分歧时附加字段 + WARNING;
    离线/未装配/查询异常一律降级不附加, 读路径永不 5xx。
    F2 (独立审计 2026-09-15): api.py ``GET /api/accounts``(前端实际消费路径) 与本文件
    ``/accounts`` 共用本 helper, 禁止同语义双实现。
    """
    bridge = get_bridge()
    if bridge is None:
        return response
    try:
        ack = await bridge.send_command(ipc_msgs.CMD_ACCOUNT_LIST, {}, timeout=1.5)
    except Exception as e:
        logger.debug("accounts engine 对账查询失败, 降级跳过: %s", e)
        return response
    if isinstance(ack, dict) and ack.get("success", False):
        engine_active = ack.get("active")
        if engine_active and engine_active != local_active:
            logger.warning(
                "accounts 对账分歧: Web 持久化 active=%r, engine 实际=%r "
                "(engine 重启回退 / 状态漂移, 请以 engine 为准排查)",
                local_active,
                engine_active,
            )
            response["engine_active_account"] = engine_active
            response["account_diverged"] = True
        else:
            response["engine_active_account"] = engine_active
    return response


@extras_router.get(
    "/accounts",
    summary="列出所有账户",
    response_model=AccountListOut,
    response_model_exclude_none=True,
)
async def list_accounts_api(user: User = Depends(get_current_user)) -> Any:
    try:
        from my_trader_pkg.execution.accounts import get_active_account, parse_accounts

        accounts = parse_accounts()
        active = get_active_account()
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e
    response = {"accounts": accounts, "active": active}
    return await attach_engine_account_truth(response, active)


@extras_router.post(
    "/accounts/{account_id}/activate",
    summary="切换活跃账户",
    response_model=AccountActivateOut,
)
async def activate_account_api(account_id: str, user: User = Depends(require_trade)) -> Any:
    return await _do_activate_account(account_id, user)


@extras_router.post(
    "/api/accounts/{account_id}/activate",
    summary="切换活跃账户 (API)",
    response_model=AccountActivateOut,
)
async def activate_account_api_prefixed(
    account_id: str, user: User = Depends(require_trade)
) -> Any:
    return await _do_activate_account(account_id, user)


async def _do_activate_account(account_id: str, user: User | None = None) -> dict[str, Any]:
    # R-08 收敛 (2026-05-09): 账户切换属于敏感操作 (变更资金/持仓视图绑定),
    # 必须留下审计痕迹以满足合规要求.
    #
    # W-2 (2026-09-15 交易动作审计): 改 engine-first, 对齐 trade_channel L-15 模式。
    # 旧序「先 Web 本地 set_active_account 再尽力 IPC」有两个洞:
    #   1) Web 进程内的连接性闸 (audit/#275 06 M-3) 在 Web 进程恒 False ——
    #      `set_account_connected` 全仓零生产调用方, 柜台回调只发生在 Engine 进程,
    #      显式 MT_ACCOUNTS 模式下 Web 端恒 400 且文案误导("无效的账户 ID")。
    #   2) IPC 失败仅 logger.warning 仍返 success=True —— Web/Engine 各持进程内存态
    #      (_ACTIVE_ACCOUNT 非共享持久化), 失败即静默分叉。
    # 新序: bridge 在线时先让 Engine(权威侧, 连接真相所在地)切换, ack 成功才同步
    # Web 本地态; 拒绝/超时/断链诚实报错, Web 态不变。bridge None(单进程 Web 模式)
    # 保留本地 degrade 语义(无 Engine 可通知, 仅 UI 偏好)。
    operator = getattr(user, "username", "unknown") if user is not None else "unknown"
    try:
        bridge = get_bridge()
        if bridge is None:
            from my_trader_pkg.execution.accounts import set_active_account

            ok = set_active_account(account_id)
            if not ok:
                write_audit_log(
                    "ACCOUNT_SWITCH",
                    {"account_id": account_id, "operator": operator},
                    success=False,
                    error="invalid account id (single-process mode)",
                )
                raise HTTPException(status_code=400, detail="无效的账户 ID")
            write_audit_log(
                "ACCOUNT_SWITCH",
                {"account_id": account_id, "operator": operator, "engine_routed": False},
            )
            return {"success": True, "active": account_id, "engine_routed": False}

        # Engine-first: 账户连接性校验只在有柜台回调的进程里有意义。
        # F-3426-01 契约超时沿用: 引擎 3~10s 完成切换, 假超时会造成静默不同步。
        try:
            ack = await bridge.send_command(
                ipc_msgs.CMD_ACCOUNT_SWITCH,
                {"account_id": account_id},
                timeout=COMMAND_TIMEOUT_SEC,
            )
        except ConnectionError as e:
            write_audit_log(
                "ACCOUNT_SWITCH",
                {"account_id": account_id, "operator": operator},
                success=False,
                error=f"engine offline: {e}",
            )
            raise internal_http(503, "engine_unavailable", e, logger) from e
        except TimeoutError as e:
            write_audit_log(
                "ACCOUNT_SWITCH",
                {"account_id": account_id, "operator": operator},
                success=False,
                error="engine ack timeout",
            )
            raise HTTPException(
                status_code=504,
                detail="Engine 账户切换 ack 超时, 切换未确认, Web 状态未变",
            ) from e
        except Exception as e:
            write_audit_log(
                "ACCOUNT_SWITCH",
                {"account_id": account_id, "operator": operator},
                success=False,
                error=f"ipc error: {e}",
            )
            raise internal_http(502, "engine_ipc_error", e, logger) from e
        if not isinstance(ack, dict) or not ack.get("success", False):
            err = str(ack.get("error") or "engine rejected") if isinstance(ack, dict) else "bad ack"
            write_audit_log(
                "ACCOUNT_SWITCH",
                {"account_id": account_id, "operator": operator},
                success=False,
                error=err,
            )
            raise HTTPException(status_code=400, detail=err)

        # Engine 已切换 → 同步 Web 本地态; 极端失败(engine 成功而本地拒绝,
        # 如进程间配置漂移)不得再返 success, 如实 502 披露 engine_routed=True
        from my_trader_pkg.execution.accounts import set_active_account

        web_ok = set_active_account(account_id)
        if not web_ok:
            write_audit_log(
                "ACCOUNT_SWITCH",
                {"account_id": account_id, "operator": operator},
                success=False,
                error="engine switched but web-local set_active_account rejected",
            )
            raise HTTPException(
                status_code=502,
                detail=(
                    f"Engine 已切换到 {account_id} 但 Web 本地同步被拒 "
                    "(进程间账户配置漂移?), 请核对 Engine 侧实际活跃账户"
                ),
            )
        write_audit_log(
            "ACCOUNT_SWITCH",
            {"account_id": account_id, "operator": operator, "engine_routed": True},
        )
        return {"success": True, "active": account_id, "engine_routed": True}
    except HTTPException:
        raise
    except Exception as e:
        write_audit_log(
            "ACCOUNT_SWITCH",
            {"account_id": account_id, "operator": operator},
            success=False,
            error=str(e),
        )
        raise internal_http(500, "internal_error", e, logger) from e


@extras_router.post(
    "/workspaces/{name}", summary="保存自定义工作区", response_model=SimpleSuccessOut
)
async def save_workspace_api(
    name: str, request: Request, user: User = Depends(require_admin)
) -> Any:
    try:
        from my_trader_pkg.common.window_layout import save_layout

        body = await request.json()
        # J4 切片5 E-08 (2026-10-24): 非 dict body 旧实现透传 save_layout,
        # 在 layout["name"] 赋值处 TypeError → 500 带堆栈且审计缺失;
        # 端点层 400 语义化前置拒绝, 不触达落盘层。
        if not isinstance(body, dict):
            raise HTTPException(status_code=400, detail="body_must_be_json_object")
        ok = save_layout(f"ws_{name}", body)
        # P3 修复 (2026-08-16): save_layout/delete_layout 均有审计, 唯独 save_workspace 缺失。
        write_audit_log(
            "WORKSPACE_SAVE",
            {"name": name, "operator": user.username, "success": ok},
            success=ok,
        )
        return {"success": ok}
    except HTTPException:
        raise
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


@extras_router.delete(
    "/workspaces/{name}", summary="删除自定义工作区", response_model=SimpleSuccessOut
)
async def delete_workspace_api(name: str, user: User = Depends(require_admin)) -> Any:
    try:
        from my_trader_pkg.common.window_layout import delete_layout

        ok = delete_layout(f"ws_{name}")
        if not ok:
            raise HTTPException(status_code=404, detail="工作区不存在")
        return {"success": True}
    except HTTPException:
        raise
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


@extras_router.get("/layouts/{name}", summary="加载指定布局", response_model=dict[str, Any])
async def load_layout_api(name: str, user: User = Depends(get_current_user)) -> Any:
    try:
        from my_trader_pkg.common.window_layout import load_layout

        layout = load_layout(name)
        if layout is None:
            raise HTTPException(status_code=404, detail=f"布局 '{name}' 不存在")
        return layout
    except HTTPException:
        raise
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


@extras_router.post("/layouts/{name}", summary="保存布局", response_model=SimpleSuccessOut)
async def save_layout_api(name: str, request: Request, user: User = Depends(require_admin)) -> Any:
    try:
        body = await request.json()
        # J4 切片5 E-08 (2026-10-24): 同 save_workspace_api, 非 dict body → 400。
        if not isinstance(body, dict):
            raise HTTPException(status_code=400, detail="body_must_be_json_object")
        from my_trader_pkg.common.window_layout import save_layout

        ok = save_layout(name, body)
        if not ok:
            raise HTTPException(status_code=500, detail="保存失败")
        write_audit_log("LAYOUT_SAVE", {"name": name, "operator": user.username})
        return {"success": True}
    except HTTPException:
        raise
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


@extras_router.delete("/layouts/{name}", summary="删除布局", response_model=SimpleSuccessOut)
async def delete_layout_api(name: str, user: User = Depends(require_admin)) -> Any:
    try:
        from my_trader_pkg.common.window_layout import delete_layout

        ok = delete_layout(name)
        if not ok:
            raise HTTPException(status_code=400, detail="删除失败（不能删除默认布局）")
        write_audit_log("LAYOUT_DELETE", {"name": name, "operator": user.username})
        return {"success": True}
    except HTTPException:
        raise
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


# ── 实时风控仪表盘 ──────────────────────────────────────────────


@extras_router.get("/risk/dashboard", summary="实时风控仪表盘数据", response_model=RiskDashboardOut)
async def risk_dashboard_api(user: User = Depends(get_current_user)) -> Any:
    try:
        result: dict[str, Any] = {
            "circuit_breaker": None,
            "daily_loss": None,
            "position_guard": None,
            "order_submit_stats": None,
        }

        # BUG-DG-301/SED-DG-102（D 组三轮审计，2026-08-18 IPC 透传批）：EPG 实例
        # 由 Engine 持有（per-account，wire 注入）——Web 进程直读 getter 构造的
        # 是本地空实例（DB 恢复首帧快照后不再更新）。改经 CMD_RISK_GUARDS_STATUS
        # 透传 Engine 真实实例；Engine 离线返回 available=False（不再给假空数据）。
        bridge = get_bridge()
        if bridge is None:
            result["position_guard"] = {
                "available": False,
                "reason": "Engine IPC 未连接（web 进程直读 EPG 为空实例，已改透传）",
            }
        else:
            try:
                ack = await bridge.send_command(
                    ipc_msgs.CMD_RISK_GUARDS_STATUS, {}, timeout=COMMAND_TIMEOUT_SEC
                )
                epg_state = ack.get("engine_position") if isinstance(ack, dict) else None
                if isinstance(epg_state, dict) and "error" not in epg_state:
                    result["position_guard"] = {"available": True, **epg_state}
                else:
                    result["position_guard"] = {
                        "available": False,
                        "reason": (epg_state or {}).get("error", "Engine 无已注册 EPG 实例"),
                    }
            except Exception as e:
                logger.debug(f"risk_dashboard EPG 透传失败: {e}")
                # E-09 (J4 batch4a 2026-10-20, X-003 续): 异常原文（路径/socket
                # 细节）不得进 200 响应体；生产收敛固定文案，原文只进日志，
                # 与同 thermo gate 的 public_error_text 口径对齐。
                result["position_guard"] = {
                    "available": False,
                    "reason": public_error_text(
                        f"Engine 查询失败: {e}", fallback="Engine 查询失败，详见服务端日志"
                    ),
                }

        # B-03 收敛 (2026-05-09): Web 进程不再直读 metric_helper.get_registry(),
        # 因 Web 与 Engine 是独立进程, 直读得到的是 Web 进程内空 registry,
        # 实测显示总数永远 0, 让运维误判系统状态. 改为通过 HTTP 拉取 Engine
        # 进程暴露的 metrics 端点 (Prometheus exposition), 解析
        # ``order_submit_total{...}`` 行计数, 与 ``hx-prometheus-rules.yml``
        # 抓取同一份真实指标. 端口走 ConfigManager (metrics.bind / metrics.port).
        # P0 修复 (2026-08, hang_postmortem 同根因家族): async 路由内同步
        # urllib.urlopen 会阻塞事件循环 → 移到线程池 (urlopen 自带 2s 超时).
        result["order_submit_stats"] = await asyncio.to_thread(_fetch_order_submit_stats)

        return result
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


def _fetch_order_submit_stats() -> dict[str, Any] | None:
    """同步拉 Engine Prometheus metrics 并解析 order_submit_total 行计数.

    Engine 离线 / metrics 端口未启 / 网络不通时静默返回 None (不暴露
    stack trace), 由 risk_dashboard_api 经 asyncio.to_thread 调用.
    """
    try:
        import urllib.request as _urlreq

        from my_trader_pkg.configs import get_config as _gc

        _bind = _gc().get_str("metrics.bind", "127.0.0.1") or "127.0.0.1"
        _port = _gc().get_int("metrics.port", 9100)
        _url = f"http://{_bind}:{_port}/metrics"
        with _urlreq.urlopen(_url, timeout=2.0) as _resp:
            _text = _resp.read().decode("utf-8", errors="replace")
        _total = sum(
            1
            for line in _text.splitlines()
            if line.startswith("order_submit_total") and not line.startswith("#") and line.strip()
        )
        return {"total_submits": _total}
    except Exception:
        return None


@extras_router.get("/journal/trades", summary="查询成交日志", response_model=JournalTradesOut)
async def query_trades_api(
    instrument_id: str | None = None,
    side: str | None = None,
    start_ts: int | None = None,
    end_ts: int | None = None,
    limit: int = 100,
    offset: int = 0,
    user: User = Depends(get_current_user),
) -> Any:
    # P0 修复 (2026-08, hang_postmortem.md): 同步 sqlite 查询 + threading.Lock
    # 直接在 async 路由里跑会挂死 uvicorn 事件循环 (busy_timeout 10s + 锁无超时).
    # 改为 asyncio.to_thread 化, 对齐同文件 L797/L3119/L3167 范式.
    _validate_journal_page(limit, offset)
    try:
        trades, summary = await asyncio.to_thread(
            _query_trades_sync,
            instrument_id,
            side,
            start_ts,
            end_ts,
            min(limit, 1000),
            offset,
        )
        return {"trades": trades, "summary": summary, "count": len(trades)}
    except TimeoutError as e:
        raise internal_http(504, "journal_busy", e, logger) from e
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


def _query_trades_sync(
    instrument_id: str | None,
    side: str | None,
    start_ts: int | None,
    end_ts: int | None,
    limit: int,
    offset: int,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """线程池内执行的同步 sqlite 查询 (供 asyncio.to_thread)."""
    from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

    journal = get_daily_journal()
    trades = journal.query_trades(
        instrument_id=instrument_id,
        side=side,
        start_ts=start_ts,
        end_ts=end_ts,
        limit=limit,
        offset=offset,
    )
    summary = journal.get_summary()
    return trades, summary


@extras_router.get(
    "/api/trades",
    summary="查询成交列表（/journal/trades 的 /api 别名）",
    response_model=JournalTradesOut,
)
async def api_trades(
    instrument_id: str | None = None,
    side: str | None = None,
    start_ts: int | None = None,
    end_ts: int | None = None,
    limit: int = 100,
    offset: int = 0,
    user: User = Depends(get_current_user),
) -> Any:
    # 复用 /journal/trades 同源数据源（get_daily_journal().query_trades）与
    # to_thread 范式，仅补 /api 前缀别名，不另写数据源。
    _validate_journal_page(limit, offset)
    try:
        trades, summary = await asyncio.to_thread(
            _query_trades_sync,
            instrument_id,
            side,
            start_ts,
            end_ts,
            min(limit, 1000),
            offset,
        )
        return {"trades": trades, "summary": summary, "count": len(trades)}
    except TimeoutError as e:
        raise internal_http(504, "journal_busy", e, logger) from e
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


@extras_router.get(
    "/api/fills", summary="查询成交（fills = trades 同源）", response_model=JournalFillsOut
)
async def api_fills(
    instrument_id: str | None = None,
    side: str | None = None,
    start_ts: int | None = None,
    end_ts: int | None = None,
    limit: int = 100,
    offset: int = 0,
    user: User = Depends(get_current_user),
) -> Any:
    # 成交（fills）语义同源 = query_trades，无独立 fills 存储；薄封装同源查询。
    try:
        trades, _summary = await asyncio.to_thread(
            _query_trades_sync,
            instrument_id,
            side,
            start_ts,
            end_ts,
            min(limit, 1000),
            offset,
        )
        return {"fills": trades, "count": len(trades)}
    except TimeoutError as e:
        raise internal_http(504, "journal_busy", e, logger) from e
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


@extras_router.get(
    "/api/fills/today",
    summary="今日成交（今日 0 点至现在）",
    response_model=JournalFillsTodayOut,
)
async def api_fills_today(
    instrument_id: str | None = None,
    side: str | None = None,
    limit: int = 1000,
    offset: int = 0,
    user: User = Depends(get_current_user),
) -> Any:
    # 今日窗口用 CN 时区（now_cn）对齐交易日口径；trades.ts_event 为纳秒
    # （xttrader_callback 传 payload["timestamp_ns"]），故窗口也取纳秒。
    now = now_cn()
    start_ts = int(
        now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp() * 1_000_000_000
    )
    end_ts = int(now.timestamp() * 1_000_000_000)
    try:
        trades, _summary = await asyncio.to_thread(
            _query_trades_sync,
            instrument_id,
            side,
            start_ts,
            end_ts,
            min(limit, 1000),
            offset,
        )
        return {
            "fills": trades,
            "count": len(trades),
            "window": {"start_ts": start_ts, "end_ts": end_ts},
        }
    except TimeoutError as e:
        raise internal_http(504, "journal_busy", e, logger) from e
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


@extras_router.get("/journal/orders", summary="查询订单状态日志", response_model=JournalOrdersOut)
async def query_order_status_api(
    instrument_id: str | None = None,
    status: str | None = None,
    limit: int = 100,
    user: User = Depends(get_current_user),
) -> Any:
    # P0 修复 (2026-08): 同 /journal/trades — to_thread 化防事件循环挂死.
    _validate_journal_page(limit)
    try:
        orders = await asyncio.to_thread(
            _query_order_status_sync, instrument_id, status, min(limit, 1000)
        )
        return {"orders": orders, "count": len(orders)}
    except TimeoutError as e:
        raise internal_http(504, "journal_busy", e, logger) from e
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


def _query_order_status_sync(
    instrument_id: str | None,
    status: str | None,
    limit: int,
) -> list[dict[str, Any]]:
    """线程池内执行的同步 sqlite 查询 (供 asyncio.to_thread)."""
    from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

    journal = get_daily_journal()
    return journal.query_order_status(
        instrument_id=instrument_id,
        status=status,
        limit=limit,
    )


def _validate_journal_page(limit: int, offset: int = 0) -> None:
    """拒绝负分页参数，避免 SQLite 以隐式截断语义返回错误页。"""
    if limit < 1 or offset < 0:
        raise HTTPException(status_code=422, detail="limit must be >= 1 and offset must be >= 0")


@extras_router.post("/compliance/generate", summary="生成合规报告", response_model=dict[str, Any])
async def generate_compliance_report_api(
    trade_date: str | None = None,
    user: User = Depends(get_current_user),
) -> Any:
    # F-055 修复 (2026-08-16): trade_date 此前无任何校验直接进文件名
    # (compliance_report._persist 拼 f"compliance_{trade_date}.json")。
    # 与同文件 /compliance/export 的 R4-04-WEB 口径对齐, 严格日期格式;
    # _persist 侧另有 resolve 沙箱兜底 (防御纵深)。
    if trade_date is not None and not _re.fullmatch(r"\d{4}-\d{2}-\d{2}", trade_date):
        raise HTTPException(status_code=400, detail="invalid_trade_date_format")
    try:
        from my_trader_pkg.risk.compliance_report import get_compliance_report

        reporter = get_compliance_report()
        report = reporter.generate(trade_date=trade_date)
        return report
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


@extras_router.get(
    "/compliance/list", summary="列出合规报告", response_model=ComplianceReportListOut
)
async def list_compliance_reports_api(user: User = Depends(get_current_user)) -> Any:
    try:
        from my_trader_pkg.risk.compliance_report import get_compliance_report

        reporter = get_compliance_report()
        return {"reports": reporter.list_reports()}
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


@extras_router.get("/compliance/export", summary="导出合规报告", response_model=dict[str, Any])
async def export_compliance_report_api(
    trade_date: str,
    format: str = "json",
    user: User = Depends(get_current_user),
) -> Any:
    try:
        # R4-04-WEB 修复(2026-06-12): trade_date 之前直接拼到
        # `Path("logs/reports") / f"compliance_{trade_date}.json"`, 任何
        # 已登录用户(含非 admin)即可访问, 且 `trade_date=../../config.json`
        # 可越权读. 加严格日期格式校验 + 路径沙箱.
        if not _re.fullmatch(r"\d{4}-\d{2}-\d{2}", trade_date):
            raise HTTPException(status_code=400, detail="invalid_trade_date_format")
        if format not in {"json", "csv", "html"}:
            raise HTTPException(status_code=400, detail="invalid_export_format")
        from my_trader_pkg.risk.compliance_report import get_compliance_report

        reporter = get_compliance_report()
        # 与生成、列表共用该实例的实际目录，避免 CWD 与运行态配置分叉。
        reports_dir = reporter._report_dir.resolve()
        report_path = (reports_dir / f"compliance_{trade_date}.json").resolve()
        try:
            report_path.relative_to(reports_dir)
        except ValueError as exc:
            raise HTTPException(
                status_code=400, detail=f"path_outside_reports_dir: {trade_date!r}"
            ) from exc
        if not report_path.exists():
            report = reporter.generate(trade_date=trade_date)
        else:
            report = json.loads(report_path.read_text(encoding="utf-8"))
        if format == "csv":
            from fastapi.responses import PlainTextResponse

            return PlainTextResponse(reporter.export_csv(report), media_type="text/csv")
        elif format == "html":
            from fastapi.responses import HTMLResponse

            return HTMLResponse(reporter.export_html(report))
        return report
    except HTTPException:
        raise
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


@extras_router.get(
    "/replay/files",
    summary="列出可回放的行情录制文件",
    response_model=ReplayFileListOut,
)
async def list_replay_files_api(user: User = Depends(get_current_user)) -> Any:
    try:
        data_dir = Path(env_str("MT_WEB_QUOTE_DATA_DIR", "data/quotes"))
        if not data_dir.exists():
            return {"files": []}
        files = []
        for f in sorted(data_dir.glob("*.bin"), reverse=True):
            files.append(
                {
                    "name": f.name,
                    "size": f.stat().st_size,
                    "modified": f.stat().st_mtime,
                }
            )
        return {"files": files}
    except Exception as e:
        raise internal_http(500, "internal_error", e, logger) from e


# HXMR .bin 录制/回放链已于 2026-08-18 整体退役（无存量文件, 生产录制走 Parquet 链）,
# /replay/scan 路由随之删除（QuoteReplayer 不复存在）。


# P2-17 extras 拆分第二刀（2026-10-24）: 特殊委托段（逆回购/打新/条件单/隔夜/盘后）
# 外移 ``extras_special_orders`` 子模块, 位置化导入在本行原位注册, 顺序保形同上.
from .extras_special_orders import (
    _PCT_TRIGGER_TYPES,
    _SIMPLE_CONDITIONAL_TRIGGER_TYPES,
    _validate_after_hours_order,
    after_hours_batch,
    after_hours_place,
    ipo_subscribe,
    overnight_cancel,
    overnight_place,
    parse_body_positive_int_quantity,
    reverse_repo_auto,
)


# P2-17 extras 拆分第三刀（2026-10-25）: 流动性风险监控段外移 ``extras_liquidity`` 子模块.
# 位置化导入: 名称在壳内原位绑定（同第二刀配方）, 其端点经共用 ``extras_router`` 载体在
# 本行注册 —— 路由注册顺序与拆分前逐位保形; get_bridge 属缝符号, 子模块内调用点经壳
# 函数级现值引用.
# ⚠ 本 import 语句是 extras_liquidity 的唯一导入触发器(壳外零导入方, 见
# routers/__init__ 与 extras_router 载体): 删整条语句会静默摘除流动性三端点.
# 三个名字零消费者属死绑定, 但整条语句不可删 ⇒ 收敛点 = vulture_whitelist(同
# 第一刀 extras_deploy 配方), 见白名单 2026-10-24/25 段.
from .extras_liquidity import (
    liquidity_check,
    liquidity_metrics,
    liquidity_stress_test,
)


# ═══════════════════════════════════════════════════════════════
# 数据质量监控
# ═══════════════════════════════════════════════════════════════


@extras_router.get(
    "/api/data_quality/report", summary="数据质量报告", response_model=DataQualityReportOut
)
async def data_quality_report(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """获取当前数据质量监控器的快照报告。

    与 hx_data_quality_score / hx_data_quality_failed_total 指标对应；
    同进程持有 DataQualityMonitor 单例的历史明细。
    """
    try:
        from my_trader_pkg.market.data_quality import get_data_quality_monitor

        monitor = get_data_quality_monitor()
        report = monitor.get_report()
        from my_trader_pkg.market.data_quality import quality_consumption_gate

        gate_ok, gate_reason = quality_consumption_gate(report)
        return {
            "success": True,
            "report_at": report.report_at,
            "total_validations": report.total_validations,
            "total_passed": report.total_passed,
            "total_failed": report.total_failed,
            "total_warned": report.total_warned,
            "average_score": report.average_score,
            "details": report.details,
            "alerts": report.alerts,
            "consumption_gate": {"allowed": gate_ok, "reason": gate_reason},
        }
    except Exception as e:
        logger.warning(f"data_quality_report failed: {e}")
        raise internal_http(500, "internal_error", e, logger) from e


@extras_router.post(
    "/api/data_quality/validate_quotes",
    summary="批量校验行情数据",
    response_model=DataQualityValidateOut,
)
async def data_quality_validate_quotes(
    req: Request, user: User = Depends(require_admin)
) -> dict[str, Any]:
    """对调用方上传的行情数据做批量质量校验。

    Body 字段：
      - ``rows``: list[dict]，每条至少含 instrument_id / last_price，可选 bid_price / ask_price / volume
    """
    body = await req.json()
    rows = body.get("rows")
    if not isinstance(rows, list) or not rows:
        raise HTTPException(status_code=400, detail="rows (non-empty list) required")
    if len(rows) > 100000:
        raise HTTPException(status_code=400, detail="rows too many (max 100000)")
    if any(not isinstance(row, dict) for row in rows):
        raise HTTPException(status_code=400, detail="rows must contain JSON objects")
    # 上传批次没有平台运行上下文；拒绝调用方注入 runtime/CoreLedger 身份，
    # 防止把 evidence-only 结果冒充正式运行质量收据。
    if any(
        body.get(key) not in (None, "")
        for key in ("platform_run_id", "runtime_run_id", "quality_receipt_id", "core_ledger_bridge")
    ):
        raise HTTPException(
            status_code=400,
            detail="validate_quotes is evidence-only; runtime/CoreLedger identity is not accepted",
        )

    try:
        import pandas as _pd
        from my_trader_pkg.market.data_quality import get_data_quality_monitor
        from web_monitor.services.quality_evidence import evidence_metadata, publish_quote_evidence

        df = _pd.DataFrame(rows)
        result = get_data_quality_monitor().validate_quotes(df)
        try:
            evidence = publish_quote_evidence(rows, result)
        except (TypeError, ValueError) as exc:
            raise HTTPException(
                status_code=400, detail="rows must contain finite JSON values"
            ) from exc
        persisted = evidence["persisted"]
        metadata = evidence_metadata()
        return {
            "success": True,
            "passed": result.passed,
            "total_checks": result.total_checks,
            "passed_checks": result.passed_checks,
            "failed_checks": result.failed_checks,
            "errors": result.errors,
            "warnings": result.warnings,
            "quality_score": result.quality_score,
            "consumption_gate": persisted["consumption_gate"],
            **metadata,
            "dataset_manifest": evidence["dataset_manifest"],
            "quality_receipt": evidence["quality_receipt"],
            "quality_run": {
                "run_id": persisted["run_id"],
                "dataset_hash": persisted["dataset_hash"],
                "status": persisted["status"],
                "quality_evidence_id": evidence["quality_receipt"]["quality_evidence_id"],
                "receipt_id": evidence["quality_receipt"]["receipt_id"],
                "authority": metadata["authority"],
                "operation_kind": metadata["operation_kind"],
                "evidence_only": metadata["evidence_only"],
            },
        }
    except Exception as e:
        logger.warning(f"data_quality_validate_quotes failed: {e}")
        raise internal_http(500, "internal_error", e, logger) from e


@extras_router.get(
    "/api/data_quality/runs/{run_id}",
    summary="读取指定数据批次的质量产物",
    response_model=DataQualityRunOut,
)
async def data_quality_run(
    run_id: str,
    dataset_hash: str,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    try:
        from web_monitor.services.quality_evidence import read_quality_evidence

        # 读取仍复用 QualityRunStore 这一唯一质量权威；显式标注为
        # evidence-only，避免消费者把 Web 上传结果当作 CoreLedger 运行收据。
        return read_quality_evidence(run_id, dataset_hash=dataset_hash)
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


# P2-17 extras 拆分第三刀（2026-10-25）: 风险分析段（估值快照解析 + /api/risk/* 指标、
# 报告、情景压测、守卫/规则/禁限名单只读聚合）外移 ``extras_risk`` 子模块. 位置化导入:
# 名称在壳内原位绑定, 其端点经共用 ``extras_router`` 载体在本行注册 —— 路由注册顺序
# 与拆分前逐位保形; get_bridge / write_audit_log 属缝符号, 子模块内调用点经壳函数级现值引用.
from .extras_risk import (
    _RISK_GUARDS_CMD_TIMEOUT_SEC,
    _positions_from_engine_valuation,
    risk_report,
    stress_test_run,
    stress_test_scenarios,
)


@extras_router.get("/api/infra/health", summary="基础设施健康聚合", response_model=dict[str, Any])
async def infra_health(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """聚合 DR 演练 / VPN 重连 / 时钟偏移 / 行情降级状态。

    每个子系统独立 try/except——某一项不可用时其他仍能返回；前端按 ``available``
    字段判断是否显示。
    """
    result: dict[str, Any] = {
        "clock_skew": {
            "available": False,
            "source": "engine",
            "status": "unknown",
            "reason": "engine_clock_unavailable",
        },
        # R2-06 (2026-09-16): 统一依赖健康快照段。缺省 available=False +
        # status="unknown"（**绝不伪造 healthy**）；只有 Engine 经 IPC 透传给
        # 出真实快照时才覆盖（与 clock_skew 同模式）。
        "dependencies": {
            "available": False,
            "source": "engine",
            "status": "unknown",
            "reason": "engine_dependency_snapshot_unavailable",
        },
        "quote_degradation": {"available": False},
        "xtdata_channel": {"available": False},
        "ctp_connection": {"available": False},
        "vpn": {"available": False},
        # E-3（RD-304 改判）：Engine 风控管线段（G5「T+1 检查不可用」fail-closed
        # 拒单累计）。缺省 available=False —— 只有 Engine 经 IPC 透传时才覆盖，
        # 绝不伪造读数。注意本路由是**逐段显式映射**，新段必须同时在下方 ack
        # 分支接线，否则数据会在 web 层被静默丢弃（同 CTP 段的历史事故形态）。
        "risk_pipeline": {"available": False},
        "dr": {"available": False},
        "qmt": {"available": False},
        "ts": int(time.time()),
    }

    # DR 演练：dr_orchestrator 模块导出 orchestrator 单例
    try:
        from my_trader_pkg.audit.dr_orchestrator import orchestrator as _dr_orch

        active = _dr_orch.get_active_drill()
        recent = _dr_orch.list_reports(limit=5)
        result["dr"] = {
            "available": True,
            "active_drill": active.to_dict() if active is not None else None,
            "recent_drills": recent,
        }
    except Exception as e:
        logger.debug(f"infra_health dr unavailable: {e}")

    # 行情降级 / VPN 重连：实例由 Engine 持有，web 进程拿不到。
    # 经 IPC 桥透传是后续工作，目前 ``available: false`` 即可。
    bridge = get_bridge()
    if bridge is not None:
        try:
            ack = await bridge.send_command(
                ipc_msgs.CMD_INFRA_HEALTH
                if hasattr(ipc_msgs, "CMD_INFRA_HEALTH")
                else "cmd_infra_health",
                {},
                timeout=2.0,
            )
            if isinstance(ack, dict):
                clock_snapshot = ack.get("clock_skew")
                if isinstance(clock_snapshot, dict):
                    result["clock_skew"] = {"available": True, **clock_snapshot, "source": "engine"}
                if "quote_degradation" in ack:
                    result["quote_degradation"] = {"available": True, **ack["quote_degradation"]}
                if "vpn" in ack:
                    result["vpn"] = {"available": True, **ack["vpn"]}
                # O-2 (audit 2026-09-17): xtquant 行情通道健康段透传。
                if "xtdata_channel" in ack:
                    result["xtdata_channel"] = {"available": True, **ack["xtdata_channel"]}
                # 相邻缺口（同批修）：CTP 连接健康（INT-9）在 provider 与 handler
                # 两侧都已就绪，但此前 **router 未映射** → 数据在本层被静默丢弃，
                # web 端从未看到过（孤儿可观测的第二次）。
                if "ctp_connection" in ack:
                    result["ctp_connection"] = {"available": True, **ack["ctp_connection"]}
                # R2-06 (2026-09-16): 统一依赖健康快照透传 —— 与 clock_skew 同模式：
                # 缺省 available=False + status="unknown"；只有 Engine 快照存在时才
                # 覆盖为真实值，**不伪造 healthy**。
                dep_snapshot = ack.get("dependencies")
                if isinstance(dep_snapshot, dict) and dep_snapshot:
                    result["dependencies"] = {
                        "available": True,
                        **dep_snapshot,
                        "source": "engine",
                    }
                # E-3（RD-304 改判）：风控管线计数段透传。**整段 spread**（非逐字段
                # 白名单）—— 逐字段摘取会在新增字段时静默丢数据（同款教训见
                # tests/audit_regression/test_audit_20260929_whole_quote_health_exposure.py）。
                # Engine 段自带 available（采集失败时为 False），故放在 spread 之前。
                if "risk_pipeline" in ack:
                    result["risk_pipeline"] = {"available": True, **ack["risk_pipeline"]}
        except Exception as e:
            logger.debug(f"infra_health bridge query failed: {e}")

    try:
        from my_trader_pkg.common.security_hardening import security_posture_snapshot

        result["security"] = {"available": True, **security_posture_snapshot()}
    except Exception as exc:
        logger.debug("infra_health security unavailable: %s", exc)

    # MiniQMT/xtquant 只读健康探针；探针明确不会调用交易 API。
    # 必须 to_thread 化（2026-09-16 增量审计 F5）：qmt_snapshot 内部是**同步**
    # subprocess.run（tasklist 5s 超时；found 为空时再回退 powershell.exe 5s，即
    # 「QMT 未启动」这一正常态），在 async 路由体内直接调用会独占事件循环最长约 10s，
    # 期间 WS 推送 / SSE / 其它 API 全部排队。本文件其余阻塞调用（L791 / L1696 /
    # L1743 / L1792）均已 to_thread 化并注释「防事件循环挂死」，此处对齐同范式。
    try:
        from scripts.qmt_runtime_probe_v1_2 import snapshot as qmt_snapshot

        result["qmt"] = {"available": True, **await asyncio.to_thread(qmt_snapshot)}
    except Exception as exc:
        logger.debug("infra_health qmt unavailable: %s", exc)

    return result


# ═══════════════════════════════════════════════════════════════
# 账户净值 / 持仓盈亏聚合 + 系统自检（只读，B 档）
# ═══════════════════════════════════════════════════════════════
# P2-17 extras 拆分第四刀（2026-10-25）: 净值/持仓盈亏聚合段（/api/nav、
# /api/positions/pnl）外移 ``extras_nav`` 子模块. 位置化导入: 名称在壳内原位
# 绑定, 其端点经共用 ``extras_router`` 载体在本行注册 —— 路由注册顺序与拆分前
# 逐位保形; _get_data_store / _to_float 段内自用无壳缝. 下方系统自检两端点留壳.
from .extras_nav import (
    _get_data_store,
    _to_float,
)


# response_model_exclude_none=True：失败分支 ``{available, reason}`` 与成功分支
# ``{passed, checks, summary, ts}`` 键集互斥 —— 可空 + 剔除 None 后两条分支各自
# 原样对齐（同 ``/api/corporate-actions`` 先例）。
@extras_router.get(
    "/api/system/pre_flight",
    summary="实盘前环境自检",
    response_model=PreFlightOut,
    response_model_exclude_none=True,
)
async def system_pre_flight(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """跑 PreFlightChecker.run_all() 返回逐项自检结果。

    同步 + 含阻塞 IO（磁盘 / SQLite / TCP 探针），必须 to_thread 化防事件循环挂死
    （对齐 infra_health 的 qmt 探针范式）。import 失败 / 无结果 → available:false，
    不 5xx。pre_flight 生产语义为「只留痕不阻断启动」，逐项 FAIL/WARN/SKIP 属预期。
    """
    try:
        from my_trader_pkg.engine.pre_flight_check import PreFlightChecker
    except Exception as e:
        logger.warning(f"pre_flight_check 导入失败: {e}")
        return {"available": False, "reason": "pre_flight_module_unavailable"}

    try:
        results = await asyncio.to_thread(PreFlightChecker().run_all)
    except Exception as e:
        logger.warning(f"pre_flight run_all 失败: {e}")
        return {"available": False, "reason": "pre_flight_run_failed"}

    if not results:
        return {"available": False, "reason": "pre_flight_no_results"}

    checks = [
        {
            "name": r.name,
            "status": r.status,
            "message": r.message,
            "detail": r.detail,
            "duration_ms": r.duration_ms,
            "critical": r.critical,
        }
        for r in results
    ]
    summary = {
        "pass": sum(1 for r in results if r.status == "PASS"),
        "fail": sum(1 for r in results if r.status == "FAIL"),
        "warn": sum(1 for r in results if r.status == "WARN"),
        "skip": sum(1 for r in results if r.status == "SKIP"),
    }
    return {
        "passed": summary["fail"] == 0,
        "checks": checks,
        "summary": summary,
        "ts": int(time.time()),
    }


@extras_router.get(
    "/api/system/invariants", summary="运行期不变式快照", response_model=InvariantsOut
)
async def system_invariants(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """诚实降级：当前无 invariant 专用 IPC 命令。

    禁止 import Engine 侧 RuntimeInvariantChecker 直读 web 本地空实例
    （BUG-DG-301 教训）；无 IPC 就返回 degraded，不伪造读数。
    """
    return {
        "available": False,
        "reason": "engine_invariant_snapshot_unavailable",
        "violation_count": None,
        "check_count": None,
        "source": "engine",
    }


# P2-17 extras 拆分第四刀（2026-10-25）: 资金调拨段（F-062 幂等去重 + transfer/
# balance/history/settlement-export）外移 ``extras_funds`` 子模块. 位置化导入:
# 名称在壳内原位绑定, 其端点经共用 ``extras_router`` 载体在本行注册 —— 路由注册
# 顺序与拆分前逐位保形; get_bridge / write_audit_log 属缝符号, 子模块内调用点经
# 壳函数级现值引用; _norm_yyyymmdd_web 经壳 re-export 供驻留的 corporate_actions
# 共用同一函数对象.
from .extras_funds import (
    _FUNDS_TRANSFER_DEDUP,
    _FUNDS_TRANSFER_DEDUP_LOCK,
    _FUNDS_TRANSFER_REQ_ID_TTL_SEC,
    _FUNDS_TRANSFER_SIGNATURE_WINDOW_SEC,
    _funds_transfer_check_dedup,
    _funds_transfer_release_dedup,
    _norm_yyyymmdd_web,
    funds_transfer,
)


# ═══════════════════════════════════════════════════════════════
# R11-B-4（2026-09-23）：公司行为（分红送转/配股/转股）客户可见化
# ═══════════════════════════════════════════════════════════════


def _query_corporate_actions_sync(
    since: str | None, instrument_id: str | None
) -> list[dict[str, Any]]:
    """线程池内执行的同步查询（sqlite 查询不进事件循环线程）.

    ``get_corporate_actions(event_date)`` 是**精确日**过滤，而本端点要的是「近 N 日」
    —— 传 ``None`` 取全量后在 Python 侧按归一化日期做 ``>=`` 比较（归一函数与
    对账侧 ``_norm_event_date`` 同口径：``2026-09-15`` 与 ``20260915`` 同日）。
    """
    from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

    events = get_daily_journal().get_corporate_actions(None)
    if since:
        events = [
            e
            for e in events
            if "".join(ch for ch in str(e.get("event_date") or "") if ch.isdigit()) >= since
        ]
    if instrument_id:
        events = [e for e in events if str(e.get("instrument_id") or "") == instrument_id]
    return events


# response_model_exclude_none=True：``error`` 仅在 success=False 分支出现 —— 成功响应
# 的键集 **无** error，失败响应有。声明可空 + 剔除 None 才能逐分支对齐（否则成功
# 分支会多出一个 ``error: null``）。
@extras_router.get(
    "/api/corporate-actions",
    summary="查询公司行为事件（分红送转等）",
    response_model=CorporateActionsOut,
    response_model_exclude_none=True,
)
async def corporate_actions(
    since: str | None = None,
    days: int = 30,
    instrument_id: str | None = None,
    limit: int = 200,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """R11-B-4（2026-09-23）：分红送转 / 配股 / 转股等公司行为事件（只读）。

    引擎侧记录链（``xttrader_lifecycle._reconcile_corporate_actions`` →
    ``DailyTradeJournal.record_corporate_action``）此前只写内部 SQLite 表，
    web / 前端零消费 —— 除权当日持仓数量突变、成本价被改写，客户无从得知原因。

    Query params:
      - ``since``: 起始归一日（``YYYYMMDD`` / ``YYYY-MM-DD``）；缺省取近 ``days`` 日
      - ``days``: ``since`` 缺省时的回看天数（默认 30，上限 365）
      - ``instrument_id``: 单标的过滤（可选）
      - ``limit``: 返回条数上限（按事件日倒序，默认 200）

    返回 ``{"success", "events", "since", "count"}``；事件字段含
    ``instrument_id`` / ``action_type`` / ``event_date`` / ``quantity_before`` /
    ``quantity_after`` / ``quantity_delta`` / ``cash_impact`` / ``applied``。

    注意：``success=False`` 表示**查询不可用**（与「窗口内确无事件」不同），前端
    必须区分渲染，不得把故障显示成「无事件」。
    """
    if since:
        since_norm = _norm_yyyymmdd_web(since)
        if since_norm is None:
            raise HTTPException(status_code=422, detail="since 须为 8 位日期（YYYYMMDD）")
    else:
        window_days = max(1, min(int(days), 365))
        since_norm = (now_cn() - timedelta(days=window_days)).strftime("%Y%m%d")

    try:
        events = await asyncio.to_thread(_query_corporate_actions_sync, since_norm, instrument_id)
    except TimeoutError as e:
        raise internal_http(504, "journal_busy", e, logger) from e
    except Exception as e:
        logger.warning("公司行为查询失败: %s", e, exc_info=True)
        # 明确区分「查不到」与「没事件」：前端据此显示降级文案而不是空列表。
        return {
            "success": False,
            "events": [],
            "since": since_norm,
            "count": 0,
            "error": "公司行为台账不可用（引擎对账库未就绪）",
        }

    cap = max(1, min(int(limit), 1000))
    events.sort(
        key=lambda e: (
            "".join(ch for ch in str(e.get("event_date") or "") if ch.isdigit()),
            float(e.get("recorded_at") or 0.0),
        ),
        reverse=True,
    )
    events = events[:cap]
    return {"success": True, "events": events, "since": since_norm, "count": len(events)}


# ═══════════════════════════════════════════════════════════════
# 全市场股票列表（同花顺式行情页面）
# ═══════════════════════════════════════════════════════════════


@extras_router.get(
    "/api/instruments/list",
    summary="获取全市场股票列表",
    response_model=InstrumentsListOut,
    response_model_exclude_none=True,
)
async def instruments_list(
    force_refresh: bool = False,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """获取沪深 A 股全市场股票列表。

    优先级：
      1. xtdata.get_stock_list_in_sector("沪深A股") → 真实全 A 股（~5000+）
      2. 内置 POPULAR_STOCKS fallback → 热门 ~200 只（xtquant 不可用时）
      3. 极端情况返回 MINIMAL_LIST → 最小可用集（~10 只）

    Query params:
      - ``force_refresh``: 是否强制刷新缓存

    Returns:
      - ``instruments``: [{id, name, market}, ...]
      - ``total``: 股票总数
      - ``source``: 数据来源 ("xtdata" | "fallback" | "minimal")
      - ``cached_at``: 缓存时间戳
      - ``expires_at``: 过期时间戳
    """
    try:
        from my_trader_pkg.market.instrument_provider import get_instrument_provider

        provider = get_instrument_provider()
        return provider.get_instruments(force_refresh=force_refresh)
    except Exception as e:
        logger.warning(f"instruments_list failed: {e}")
        raise internal_http(500, "internal_error", e, logger) from e


@extras_router.get(
    "/api/instruments/search", summary="搜索股票", response_model=InstrumentsSearchOut
)
async def instruments_search(
    q: str,
    limit: int = 20,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """搜索股票（支持代码和名称模糊匹配）。

    Query params:
      - ``q``: 搜索关键词（代码或名称）
      - ``limit``: 最大返回数量，默认 20

    Returns:
      - ``results``: 匹配的股票列表 [{id, name, market}, ...]
    """
    if not q or len(q.strip()) < 1:
        raise HTTPException(status_code=400, detail="搜索关键词不能为空")

    try:
        from my_trader_pkg.market.instrument_provider import get_instrument_provider

        provider = get_instrument_provider()
        results = provider.search(q.strip(), limit=min(limit, 100))
        return {"results": results, "count": len(results), "query": q.strip()}
    except Exception as e:
        logger.warning(f"instruments_search failed: {e}")
        raise internal_http(500, "internal_error", e, logger) from e


# ═══════════════════════════════════════════════════════════════
# 回测扩展：敏感性分析 / 统计检验 / 过拟合 / 蒙特卡洛 / 幸存者偏差 / 暂停恢复
# ═══════════════════════════════════════════════════════════════


# ═══════════════════════════════════════════════════════════════
# 行情快照 (xtdata.get_full_tick 旁路) + 合约详情批量补全
# ═══════════════════════════════════════════════════════════════
#
# 用于 QuotesView 同花顺式全市场行情列表:
#   - /api/quotes/snapshot: 一次性拉 N 只标的实时快照 (无需 watch-list 订阅).
#     交易时段返回盘中实时数据, 非交易时段返回当日最后一帧 (即"最新收盘").
#   - /api/instruments/enrich: 批量补 total_share/float_share/name 等静态字段,
#     让前端"总市值/流通市值"列不再永远显示 "—".
#
# 与 WS 实时推送的关系: WS 仍是低延迟主通道 (~10Hz); 这两个端点是"全市场冷启动
# 一次性拉满 + 交易时段长轮询兜底". 不订阅 Engine watch-list, 不占用 IPC 通道.
# 实现旁路在 ``my_trader_pkg/adapters/xtquant/xtdata_snapshot.py``.

_MAX_SNAPSHOT_BATCH = 500
_MAX_ENRICH_BATCH = 300


def _parse_instrument_list(payload: Any) -> list[str]:
    """从请求 body 提取并校验 instrument 列表.

    L-33 (2026-07-21): 函数在路由 split (PR #2317) 之前定义在 extras.py 末尾,
    split 后定义丢失, 但 /api/quotes/snapshot 和 /api/instruments/enrich 仍引用,
    导致 POST 这两个端点抛 NameError → HTTP 500. 这里恢复定义.

    Args:
        payload: 解析后的 JSON body dict, 形如 ``{"instruments": ["600000.SH", ...]}``.

    Returns:
        保序去重后的 instrument_id 列表 (大写).
    """
    if not isinstance(payload, dict):
        raise HTTPException(status_code=400, detail="请求体必须是 JSON 对象")
    raw = payload.get("instruments")
    if not isinstance(raw, list):
        raise HTTPException(status_code=400, detail="instruments 必须是字符串数组")
    out: list[str] = []
    for item in raw:
        if not isinstance(item, str):
            raise HTTPException(status_code=400, detail="instruments 元素必须是字符串")
        item = item.strip().upper()
        if not _INSTRUMENT_ID_RE.match(item):
            raise HTTPException(status_code=400, detail=f"instrument_id 格式非法: {item}")
        out.append(item)
    # 保序去重
    return list(dict.fromkeys(out))


def read_quote_snapshots(instruments: list[str]) -> dict[str, dict[str, Any]] | None:
    """Web 进程行情快照旁路（``xtdata.get_full_tick``）的读取入口；同步，供线程池调用。

    返回 ``None`` 表示旁路不可用（未装 xtquant / MiniQMT 未就绪），空字典表示可用但无数据。
    ``web_monitor`` 的其它模块不得直接导入通道适配器（import-linter 分层合同只放行本模块
    这一条边），需要快照时一律经此读取。
    """
    try:
        from my_trader_pkg.adapters.xtquant import xtdata_available
        from my_trader_pkg.adapters.xtquant.xtdata_snapshot import get_quote_snapshots
    except ImportError:
        reader = None
    else:
        reader = get_quote_snapshots if xtdata_available() else None
    if reader is None:
        return None
    return reader(instruments)


@extras_router.post(
    "/api/quotes/snapshot",
    summary="批量行情快照 (xtdata get_full_tick)",
    response_model=QuotesSnapshotOut,
)
async def quotes_snapshot(
    request: Request,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """一次性获取 N 只标的的最新行情快照。

    设计要点:
      - 走 ``xtdata.get_full_tick``, 无需向 Engine watch-list 注册订阅;
      - 交易时段返回盘中实时帧, 非交易时段返回当日最后一帧 (= 收盘行情);
      - xtquant 不可用 (Linux / MiniQMT 未启动) 时返回空 dict, 不抛 500.

    Body:
      ``{"instruments": ["600000.SH", "000001.SZ", ...]}``

    Returns:
      ``{"snapshots": {id: QuoteData}, "count": N, "source": "xtdata"|"unavailable"}``
    """
    try:
        body = await request.json()
    except Exception as e:
        raise HTTPException(status_code=400, detail="Invalid JSON body") from e
    instruments = _parse_instrument_list(body)
    if len(instruments) > _MAX_SNAPSHOT_BATCH:
        raise HTTPException(
            status_code=400,
            detail=f"单次最多 {_MAX_SNAPSHOT_BATCH} 只 (请求 {len(instruments)})",
        )
    if not instruments:
        return {"snapshots": {}, "count": 0, "source": "empty"}

    snapshots = await asyncio.to_thread(read_quote_snapshots, instruments)
    if snapshots is None:
        return {"snapshots": {}, "count": 0, "source": "unavailable"}
    return {
        "snapshots": snapshots,
        "count": len(snapshots),
        "source": "xtdata" if snapshots else "empty",
    }


@extras_router.post(
    "/api/instruments/enrich",
    summary="批量补合约详情 (股本/名称)",
    response_model=InstrumentsEnrichOut,
)
async def instruments_enrich(
    request: Request,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """给 ``InstrumentBasic`` 补 ``total_share/float_share/name`` 等静态字段。

    设计要点:
      - 走 ``xtdata.get_instrument_detail``, 逐个调用 (xtdata 无批量 API);
      - 单次上限 ``_MAX_ENRICH_BATCH=300`` 防止阻塞 (约 1-2 秒);
      - 调用方应缓存结果, 不要每次进 QuotesView 都打.

    Body:
      ``{"instruments": ["600000.SH", ...]}``

    Returns:
      ``{"details": {id: {total_share, float_share, name, ...}}, "count": N}``
    """
    try:
        body = await request.json()
    except Exception as e:
        raise HTTPException(status_code=400, detail="Invalid JSON body") from e
    instruments = _parse_instrument_list(body)
    if len(instruments) > _MAX_ENRICH_BATCH:
        raise HTTPException(
            status_code=400,
            detail=f"单次最多 {_MAX_ENRICH_BATCH} 只 (请求 {len(instruments)})",
        )
    if not instruments:
        return {"details": {}, "count": 0, "source": "empty"}

    try:
        from my_trader_pkg.adapters.xtquant import xtdata_available
        from my_trader_pkg.adapters.xtquant.xtdata_snapshot import get_instrument_details
    except ImportError:
        return {"details": {}, "count": 0, "source": "unavailable"}

    if not xtdata_available():
        return {"details": {}, "count": 0, "source": "unavailable"}

    details = await asyncio.to_thread(get_instrument_details, instruments)
    return {
        "details": details,
        "count": len(details),
        "source": "xtdata" if details else "empty",
    }


# ═══════════════════════════════════════════════════════════════
# 回测结果分享
# ═══════════════════════════════════════════════════════════════


# ═══════════════════════════════════════════════════════════════
# P0-2 基准数据接入 — 真实基准权益曲线（沪深300 等）
# ═══════════════════════════════════════════════════════════════

# N-03 (2026-07-21): _BENCHMARK_SYMBOLS 已移入 backtest_common.py (单一来源),
# 经上方 import 引入, 本模块不再重复定义.
# R11-A-2 (2026-09-23): 目录常量 _BENCHMARK_DATA_DIR 亦已迁出, 改为
# backtest_common.benchmark_data_dir() 惰性函数 (env MT_BENCHMARK_DATA_DIR
# → 缺省 state_root/data/benchmarks); 本模块零消费点, 故连带撤销 re-export.

# P2-17 extras 拆分第一刀（2026-10-24）: G-12 策略部署段外移 ``extras_deploy`` 子模块,
# 本壳对其全量 re-export —— import 面与 ``extras.<name>`` monkeypatch 缝面保形.
# 置于文件末尾: 子模块端点在壳自有端点全部注册后导入, extras_router 路由注册顺序
# 与拆分前（原 G-12 段位于文件尾部）逐位一致.
from .extras_deploy import (
    _DEPLOY_MAX_DRAWDOWN,
    _DEPLOY_MIN_SHARPE,
    _DEPLOY_MIN_WIN_RATE,
    _DEPLOY_THRESHOLD_SPECS,
    _DEPLOY_THRESHOLDS_BY_STRATEGY,
    _MAX_DEPLOYMENT_RECORDS,
    _backtest_deployments,
    _check_deploy_safety,
    _deploy_metric_value,
    _load_deploy_thresholds_from_db,
    _record_deployment,
    _resolve_deploy_thresholds,
    _validate_deploy_threshold_value,
    set_strategy_deploy_thresholds,
    strategy_deploy,
    strategy_deploy_status,
    strategy_deploy_thresholds_get,
    strategy_deploy_thresholds_set,
    strategy_deployments,
)


# P2-17 extras 拆分第二刀（2026-10-24）: 算法订单/改单（``extras_algo``）与特殊委托
# （逆回购/打新/条件单/隔夜/盘后, ``extras_special_orders``）已外移; 两子模块名称经
# 壳内上方两处「位置化导入」原位绑定 —— ``extras.<name>`` import 面与 monkeypatch 缝面
# 保形, 路由经共用 ``extras_router`` 载体按原注册位置挂载（顺序对拍唯一位移:
# /api/calendar/is_trading_now 顺延 3 位; 路径形状互不相交, 快照比对不受影响）.
# ``_algo_orders``/``_algo_orders_lock``（含 ``ipc_bridge._ingest_algo`` 跨模块写路径）
# 与 ``AlgoOrderRepo``（tests 经 ``extras.AlgoOrderRepo`` 触达）均为同一对象 re-export.
