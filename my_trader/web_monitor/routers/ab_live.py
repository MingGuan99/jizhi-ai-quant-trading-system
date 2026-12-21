"""A/B Live REST 路由 (Phase 4 S4.2, 2026-05-15).

提供 ``/api/ab/*`` 端点给运维 / 前端管理灰度实验.

端点
====
- ``GET    /api/ab/experiments``           —— 列表 (read-only)
- ``GET    /api/ab/experiments/{id}``      —— 单条详情
- ``POST   /api/ab/experiments``           —— 创建 (require_admin)
- ``PATCH  /api/ab/experiments/{id}``      —— 局部更新 (require_admin)
- ``POST   /api/ab/experiments/{id}/archive`` —— 软删除 (require_admin)
- ``GET    /api/ab/report``                —— 全实验聚合 (?since=...&until=...)
- ``GET    /api/ab/report/{id}``           —— 单实验聚合
- ``GET    /api/ab/slo``                   —— Sprint 2-C followup: N 日 SLO 仪表盘 (?days=7)
- ``GET    /api/ab/slo/{id}``              —— 单实验 N 日 SLO (含 by_day)
- ``POST   /api/ab/route``                 —— 触发一次 route() (主要给前端调试用)

设计
====
- 写操作走 ``require_admin``; 读操作 ``get_current_user``.
- 路由模块只调 ``ab_live`` 公开 API, 不直接读写 registry 文件 — 跨进程一致性
  保证只在 registry 层.
- POST /route 是给 UI 调试 / Trader Agent 单测用, 真实生产路径调
  ``ABRouter.route`` 应在 Python 代码内联.

红线对应
========
- **R1**: 路由模块不调下单 / 风控, 只读 registry / journal. UI 触发 ``POST /route``
  也只是分配 variant + 写 decision, 不真发单.
- **R3**: registry 文件路径优先于 ``MT_ABLIVE_REGISTRY_PATH``, 默认
  ``data/ab_experiments.json``; 部署期可以 mount 到只读卷以防误改.
"""

from __future__ import annotations

import glob
import logging
import os
import threading
import time
from pathlib import Path
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel, Field

# R8 B 线 F-06: status/final_variant 与 types.py 权威 Literal 同源, 路由层拦截非法值 (422 而非 500)
from my_trader_pkg.ab_live.types import ABExperimentStatus, ABVariant

try:
    from ..auth import User, get_current_user, require_admin
except ImportError:  # 兼容 pytest 直接导入
    from web_monitor.auth import User, get_current_user, require_admin

logger = logging.getLogger(__name__)

from web_monitor.public_error import internal_http

ab_live_router = APIRouter(prefix="/api/ab", tags=["ai-ab"])


# ──────────────────────────────────────────────────────────────────
# Lazy import — 与其它路由同模式
# ──────────────────────────────────────────────────────────────────


def _import_ab() -> Any:
    try:
        from my_trader_pkg.ab_live import (
            ABExperiment,
            ABReportBuilder,
            format_slo_summary,
            get_default_registry,
            get_default_router,
        )
        from my_trader_pkg.ab_live.journal import _resolve_log_dir
    except ImportError:
        try:
            import sys
            from pathlib import Path as _P

            python_dir = _P(__file__).resolve().parent.parent.parent
            if str(python_dir) not in sys.path:
                sys.path.insert(0, str(python_dir))
            from my_trader_pkg.ab_live import (
                ABExperiment,
                ABReportBuilder,
                format_slo_summary,
                get_default_registry,
                get_default_router,
            )
            from my_trader_pkg.ab_live.journal import _resolve_log_dir
        except Exception as e:
            raise HTTPException(status_code=503, detail="ab_live_module_unavailable") from e
    return {
        "ABExperiment": ABExperiment,
        "ABReportBuilder": ABReportBuilder,
        "format_slo_summary": format_slo_summary,
        "get_default_registry": get_default_registry,
        "get_default_router": get_default_router,
        "_resolve_log_dir": _resolve_log_dir,
    }


def _default_journal_paths() -> list[str]:
    api = _import_ab()
    log_dir = api["_resolve_log_dir"]()
    name = os.environ.get("MT_ABLIVE_LOG_NAME", "ab_decisions.jsonl")
    base = Path(log_dir) / name
    cands = [str(base)] + sorted(glob.glob(f"{base}.*"))
    return [p for p in cands if Path(p).exists()]


# ──────────────────────────────────────────────────────────────────
# Pydantic schemas
# ──────────────────────────────────────────────────────────────────


class ExperimentCreate(BaseModel):
    experiment_id: str
    description: str = ""
    traffic_pct: int = Field(0, ge=0, le=100)
    status: ABExperimentStatus = "draft"
    sticky: bool = True
    final_variant: ABVariant = "champion"
    metadata: dict[str, Any] = Field(default_factory=dict)


class ExperimentPatch(BaseModel):
    description: str | None = None
    traffic_pct: int | None = Field(None, ge=0, le=100)
    status: ABExperimentStatus | None = None
    sticky: bool | None = None
    final_variant: ABVariant | None = None
    metadata_patch: dict[str, Any] | None = None


class RouteRequest(BaseModel):
    # K1-022: key/tag 原无长度上限（写 journal 落盘字段）。
    experiment_id: str = Field(..., max_length=200)
    key: str = Field("", max_length=200)
    tag: str = Field("", max_length=200)


# ── 响应模型（response_model_debt 清偿 2026-10-18 批）──────────────────────
# 逐站按处理器真实返回键集建模：
#   ABExperimentOut / ABExperimentsListOut / ABExperimentEnvelopeOut
#       ← ABExperiment.to_dict()（9 键）+ 端点字面量
#   ABVariantStatsOut / ABDayBucketOut / ABReportOut / ABReportsListOut /
#   ABReportEnvelopeOut                          ← ABReport.to_dict() / ABDayBucket.to_dict()
#   ABSlo*                                        ← format_slo_summary()（11 键）+ 路由补 3 键
#   ABDecisionOut / ABRouteOut                    ← ABDecision.to_dict()（10 键）
# 分支差异（无 journal 时 report/slo=None、warning/total 仅在降级分支出现）用可空
# 字段承接；**不用** response_model_exclude_none —— 原始响应本就带 null 值键
# （win_rate / latency / report …），剔 None 会删掉真实存在的键 = 缩水。


class ABExperimentOut(BaseModel):
    """ABExperiment.to_dict() 投影（experiment CRUD 四端点共用）。"""

    experiment_id: str = Field(description="实验 id")
    description: str = Field(description="实验描述")
    traffic_pct: int = Field(description="候选流量百分比 0-100")
    status: ABExperimentStatus = Field(description="draft/active/paused/completed/archived")
    sticky: bool = Field(description="True=按 key 哈希稳定分流；False=每次掷骰")
    final_variant: ABVariant = Field(description="completed 时强制返回的 variant")
    metadata: dict[str, Any] = Field(description="调用方自定义元数据（原始行）")
    created_at: float = Field(description="创建时间 epoch 秒")
    updated_at: float = Field(description="最后更新时间 epoch 秒")


class ABExperimentsListOut(BaseModel):
    """GET /api/ab/experiments 响应（来源：端点字面量）。"""

    success: bool = Field(description="恒 True（异常路径由 HTTP 状态码表达）")
    total: int = Field(description="实验条数")
    experiments: list[ABExperimentOut] = Field(description="实验列表")


class ABExperimentEnvelopeOut(BaseModel):
    """创建 / 详情 / 局部更新 / archive 四端点的共同响应体（来源：端点字面量）。"""

    success: bool = Field(description="恒 True")
    experiment: ABExperimentOut = Field(description="实验当前状态")


class ABVariantStatsOut(BaseModel):
    """ABVariantStats（来源：ABReport.to_dict()["variants"] 逐项 asdict，13 键）。"""

    variant: ABVariant = Field(description="champion/candidate")
    n_decisions: int = Field(description="该臂决策数")
    n_outcomes: int = Field(description="该臂回报数")
    n_success: int = Field(description="成功回报数")
    n_errors: int = Field(description="失败回报数")
    win_rate: float | None = Field(description="胜率；无回报为 null")
    avg_pnl: float | None = Field(description="平均 pnl；无数据为 null")
    sum_pnl: float | None = Field(description="pnl 合计；无数据为 null")
    latency_ms_p50: float | None = Field(description="延迟 p50；无数据为 null")
    latency_ms_p99: float | None = Field(description="延迟 p99；无数据为 null")
    latency_ms_max: float | None = Field(description="延迟最大值；无数据为 null")
    pnl_bases: list[str] = Field(description="pnl 计价基准标签集合（空=口径未登记）")
    sample_error_msgs: list[str] = Field(description="错误样本（已截断）")


class ABDayBucketOut(BaseModel):
    """ABDayBucket.to_dict()（来源：同方法，15 键含 property 派生 win_rate/share）。"""

    day_iso: str = Field(description="UTC 日期 YYYY-MM-DD")
    champion_decisions: int = Field(description="当臂决策数")
    champion_outcomes: int = Field(description="当臂回报数")
    champion_wins: int = Field(description="当臂成功数")
    champion_sum_pnl: float = Field(description="当臂 pnl 合计")
    champion_latency_p99: float | None = Field(description="当臂延迟 p99；无数据为 null")
    champion_win_rate: float | None = Field(description="当臂胜率；无回报为 null")
    candidate_decisions: int = Field(description="候选臂决策数")
    candidate_outcomes: int = Field(description="候选臂回报数")
    candidate_wins: int = Field(description="候选臂成功数")
    candidate_sum_pnl: float = Field(description="候选臂 pnl 合计")
    candidate_latency_p99: float | None = Field(description="候选臂延迟 p99；无数据为 null")
    candidate_win_rate: float | None = Field(description="候选臂胜率；无回报为 null")
    total_decisions: int = Field(description="两臂决策数合计")
    candidate_share: float | None = Field(description="候选臂决策占比；0 决策为 null")


class ABReportOut(BaseModel):
    """ABReport.to_dict()（来源：同方法，11 键；/report 列表与单实验共用）。"""

    experiment_id: str = Field(description="实验 id")
    generated_at: str = Field(description="报告生成时间 ISO8601")
    period_start: float = Field(description="窗口左界 epoch 秒（含）")
    period_end: float = Field(description="窗口右界 epoch 秒（含）")
    total_decisions: int = Field(description="窗口内决策数")
    total_outcomes: int = Field(description="窗口内回报数")
    variants: list[ABVariantStatsOut] = Field(description="逐臂聚合")
    forced_reasons: dict[str, int] = Field(description="强制 champion 的原因计数")
    by_day: list[ABDayBucketOut] = Field(description="日级切片（旧路径为空列表）")
    days: int | None = Field(description="窗口天数；旧路径为 null")
    malformed_decisions: int = Field(description="缺/畸 variant 而丢弃的决策数")


class ABReportsListOut(BaseModel):
    """GET /api/ab/report 响应；无 journal 文件分支额外带 warning。"""

    success: bool = Field(description="恒 True")
    reports: list[ABReportOut] = Field(description="各实验报告（无 journal 时为空列表）")
    warning: str | None = Field(default=None, description="no_ab_journal_files；正常分支为 null")


class ABReportEnvelopeOut(BaseModel):
    """GET /api/ab/report/{id} 响应；无 journal 文件时 report=null。"""

    success: bool = Field(description="恒 True")
    report: ABReportOut | None = Field(description="单实验报告；无 journal 时为 null")
    warning: str | None = Field(default=None, description="no_ab_journal_files；正常分支为 null")


class ABSloVariantViewOut(BaseModel):
    """format_slo_summary 的 champion/candidate 窄视图（来源：同函数，7 键）。"""

    n_decisions: int = Field(description="决策数")
    n_outcomes: int = Field(description="回报数")
    win_rate: float | None = Field(description="胜率；无回报为 null")
    avg_pnl: float | None = Field(description="平均 pnl；无数据为 null")
    sum_pnl: float | None = Field(description="pnl 合计；无数据为 null")
    latency_ms_p99: float | None = Field(description="延迟 p99；无数据为 null")
    n_errors: int = Field(description="失败回报数")


class ABSloWindowOut(BaseModel):
    """SLO 窗口边界（来源：format_slo_summary 的 window 子对象）。"""

    period_start: float = Field(description="窗口左界 epoch 秒（含）")
    period_end: float = Field(description="窗口右界 epoch 秒（含）")


class ABSloDecisionShareOut(BaseModel):
    """两臂决策占比（来源：format_slo_summary 的 decision_share；无决策为 null）。"""

    champion: float | None = Field(description="champion 决策占比")
    candidate: float | None = Field(description="candidate 决策占比")


class ABSloDeltasOut(BaseModel):
    """candidate − champion 差值（来源：format_slo_summary 的 deltas）。"""

    win_rate: float | None = Field(description="胜率差")
    avg_pnl: float | None = Field(description="平均 pnl 差")
    latency_ms_p99: float | None = Field(description="延迟 p99 差")


class ABSloSummaryOut(BaseModel):
    """单实验 SLO 摘要（来源：format_slo_summary 11 键 + 路由补 3 个实验元字段）。"""

    experiment_id: str = Field(description="实验 id")
    generated_at: str = Field(description="报告生成时间 ISO8601")
    days: int | None = Field(description="窗口天数")
    window: ABSloWindowOut = Field(description="窗口边界")
    total_decisions: int = Field(description="窗口内决策数")
    total_outcomes: int = Field(description="窗口内回报数")
    champion: ABSloVariantViewOut = Field(description="champion 窄视图")
    candidate: ABSloVariantViewOut = Field(description="candidate 窄视图")
    decision_share: ABSloDecisionShareOut = Field(description="两臂决策占比")
    deltas: ABSloDeltasOut = Field(description="candidate − champion 差值")
    forced_reasons: dict[str, int] = Field(description="强制 champion 的原因计数")
    status: ABExperimentStatus = Field(description="实验状态（路由补）")
    traffic_pct: int = Field(description="候选流量百分比（路由补）")
    description: str = Field(description="实验描述（路由补）")


class ABSloDetailOut(ABSloSummaryOut):
    """GET /api/ab/slo/{id} 的单实验 SLO：摘要 + by_day 日级下钻。"""

    by_day: list[ABDayBucketOut] = Field(description="窗口内日级切片（含 0 决策日）")


class ABSloListOut(BaseModel):
    """GET /api/ab/slo 响应；无 journal 文件分支无 total 且有 warning。"""

    success: bool = Field(description="恒 True")
    days: int = Field(description="窗口天数（回显入参）")
    experiments: list[ABSloSummaryOut] = Field(description="逐实验 SLO 摘要")
    total: int | None = Field(default=None, description="聚合实验数；无 journal 分支为 null")
    warning: str | None = Field(default=None, description="no_ab_journal_files；正常分支为 null")


class ABSloDetailEnvelopeOut(BaseModel):
    """GET /api/ab/slo/{id} 响应；无 journal 文件时 slo=null。"""

    success: bool = Field(description="恒 True")
    days: int = Field(description="窗口天数（回显入参）")
    experiment_id: str = Field(description="实验 id（回显入参）")
    slo: ABSloDetailOut | None = Field(description="单实验 SLO；无 journal 时为 null")
    warning: str | None = Field(default=None, description="no_ab_journal_files；正常分支为 null")


class ABDecisionOut(BaseModel):
    """ABDecision.to_dict()（来源：同方法，10 键；POST /api/ab/route 内嵌）。"""

    kind: Literal["decision"] = Field(description="固定字面量")
    decision_id: str = Field(description="决策 id（record_outcome 关联用）")
    experiment_id: str = Field(description="实验 id")
    variant: ABVariant = Field(description="命中臂")
    key: str = Field(description="sticky 输入 key（空串=非 sticky 调用）")
    ts: float = Field(description="决策时间 epoch 秒")
    traffic_pct_at_decision: int = Field(description="决策时 traffic_pct 快照")
    status_at_decision: ABExperimentStatus = Field(description="决策时实验状态快照")
    forced_reason: str = Field(description="强制 champion 的原因；正常分流为空串")
    tag: str = Field(description="调用方自定义 tag")


class ABRouteOut(BaseModel):
    """POST /api/ab/route 响应（来源：端点字面量）。"""

    success: bool = Field(description="恒 True")
    decision: ABDecisionOut = Field(description="本次 route 决策（已写 journal）")


# ──────────────────────────────────────────────────────────────────
# CRUD
# ──────────────────────────────────────────────────────────────────


@ab_live_router.get("/experiments", response_model=ABExperimentsListOut)
async def list_experiments(user: User = Depends(get_current_user)) -> dict[str, Any]:
    api = _import_ab()
    reg = api["get_default_registry"]()
    items = [exp.to_dict() for exp in reg.list()]
    return {"success": True, "total": len(items), "experiments": items}


@ab_live_router.get("/experiments/{experiment_id}", response_model=ABExperimentEnvelopeOut)
async def get_experiment(
    experiment_id: str,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    api = _import_ab()
    reg = api["get_default_registry"]()
    exp = reg.get(experiment_id)
    if exp is None:
        raise HTTPException(status_code=404, detail="experiment_not_found")
    return {"success": True, "experiment": exp.to_dict()}


@ab_live_router.post("/experiments", response_model=ABExperimentEnvelopeOut)
async def create_experiment(
    body: ExperimentCreate,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    api = _import_ab()
    reg = api["get_default_registry"]()
    if reg.get(body.experiment_id) is not None:
        raise HTTPException(status_code=409, detail="experiment_already_exists")
    try:
        exp = api["ABExperiment"](
            experiment_id=body.experiment_id,
            description=body.description,
            traffic_pct=body.traffic_pct,
            status=body.status,
            sticky=body.sticky,
            final_variant=body.final_variant,
            metadata=body.metadata,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    reg.upsert(exp)
    return {"success": True, "experiment": exp.to_dict()}


@ab_live_router.patch("/experiments/{experiment_id}", response_model=ABExperimentEnvelopeOut)
async def patch_experiment(
    experiment_id: str,
    body: ExperimentPatch,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    api = _import_ab()
    reg = api["get_default_registry"]()
    try:
        exp = reg.update(
            experiment_id,
            traffic_pct=body.traffic_pct,
            status=body.status,
            description=body.description,
            sticky=body.sticky,
            final_variant=body.final_variant,
            metadata_patch=body.metadata_patch,
        )
    except KeyError as e:
        raise HTTPException(status_code=404, detail="experiment_not_found") from e
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"success": True, "experiment": exp.to_dict()}


@ab_live_router.post("/experiments/{experiment_id}/archive", response_model=ABExperimentEnvelopeOut)
async def archive_experiment(
    experiment_id: str,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    api = _import_ab()
    reg = api["get_default_registry"]()
    try:
        exp = reg.archive(experiment_id)
    except KeyError as e:
        raise HTTPException(status_code=404, detail="experiment_not_found") from e
    return {"success": True, "experiment": exp.to_dict()}


# ──────────────────────────────────────────────────────────────────
# Reports
# ──────────────────────────────────────────────────────────────────


@ab_live_router.get("/report", response_model=ABReportsListOut)
async def list_reports(
    since: float | None = Query(None, description="epoch 秒, 含"),
    until: float | None = Query(None, description="epoch 秒, 不含"),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    api = _import_ab()
    paths = _default_journal_paths()
    if not paths:
        return {"success": True, "reports": [], "warning": "no_ab_journal_files"}

    def _build() -> list[dict[str, Any]]:
        # J4-07 (2026-09-22): journal JSONL 全量解析为同步重活, 挪线程池
        # (counterfactual O-003 同款)。
        reports = api["ABReportBuilder"].from_paths(paths, since_ts=since, until_ts=until)
        return [r.to_dict() for r in reports]

    items = await run_in_threadpool(_build)
    return {"success": True, "reports": items}


@ab_live_router.get("/report/{experiment_id}", response_model=ABReportEnvelopeOut)
async def get_experiment_report(
    experiment_id: str,
    since: float | None = Query(None),
    until: float | None = Query(None),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    api = _import_ab()
    paths = _default_journal_paths()
    if not paths:
        return {"success": True, "report": None, "warning": "no_ab_journal_files"}

    def _build() -> dict[str, Any]:
        # J4-07 (2026-09-22): 同 list_reports —— journal 全量解析挪线程池。
        report = api["ABReportBuilder"].from_paths(
            paths,
            experiment_id=experiment_id,
            since_ts=since,
            until_ts=until,
        )
        return report.to_dict()

    payload = await run_in_threadpool(_build)
    return {"success": True, "report": payload}


# ──────────────────────────────────────────────────────────────────
# SLO (Sprint 2-C followup, 2026-05-19): 7 日窗口 SLO 仪表盘
# ──────────────────────────────────────────────────────────────────


# K1-021: /slo 聚合缓存 —— 每实验全量重解析 journal 的 N 倍放大, 短 TTL 缓存;
# key 含 journal 文件 mtime, route 新写 decision 后立即可见新数据。
_SLO_CACHE_TTL_SEC = 30.0
_SLO_CACHE_LOCK = threading.Lock()
_SLO_CACHE: dict[str, Any] = {"ts": 0.0, "key": None, "payload": None}


def _slo_cache_key(days: int, include_archived: bool, paths: list[str]) -> tuple[Any, ...]:
    stamps = tuple((p, _safe_mtime(p)) for p in paths)
    return (days, include_archived, stamps)


def _safe_mtime(path: str) -> float:
    try:
        return os.path.getmtime(path)
    except OSError:
        return -1.0


def _invalidate_slo_cache() -> None:
    """测试辅助: 清空 /slo 聚合缓存。"""
    global _SLO_CACHE
    with _SLO_CACHE_LOCK:
        _SLO_CACHE = {"ts": 0.0, "key": None, "payload": None}


@ab_live_router.get("/slo", response_model=ABSloListOut)
async def list_slo(
    days: int = Query(7, ge=1, le=30, description="窗口天数 (1-30, 默认 7)"),
    include_archived: bool = Query(False, description="包含 archived 实验"),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """聚合**全部 active/draft/paused** 实验的 N 日 SLO 仪表盘.

    与 ``/api/ab/report`` 区别:
    - 强制按 ``--days`` 窗口聚合 (含 by_day daily 切片可下钻)
    - 输出字段对前端 SLO 卡友好 (champion/candidate slim view + deltas + decision_share)
    - read-only, 不写 registry / journal

    archived 实验默认排除 (历史已结束); 显式 ``include_archived=true`` 可包含.
    """
    api = _import_ab()
    paths = _default_journal_paths()
    if not paths:
        return {
            "success": True,
            "days": days,
            "experiments": [],
            "warning": "no_ab_journal_files",
        }

    # K1-021: 短 TTL 缓存 (journal mtime 变化即失效)。
    cache_key = _slo_cache_key(days, include_archived, paths)
    now = time.monotonic()
    with _SLO_CACHE_LOCK:
        if _SLO_CACHE["key"] == cache_key and now - _SLO_CACHE["ts"] < _SLO_CACHE_TTL_SEC:
            return _SLO_CACHE["payload"]

    reg = api["get_default_registry"]()

    def _aggregate() -> list[dict[str, Any]]:
        # J4-18 (2026-09-22): 旧实现循环内逐实验 from_paths_days —— 每个实验
        # 都全量重解析 journal (N 实验 = N×全文件)。feed 与实验无关、只有
        # build_with_days 是按实验投影, 改为**一次 feed 循环外共享**,
        # 每实验只做内存投影; 同时整段下沉线程池 (J4-07, O-003 同款),
        # 不再冻结事件循环。
        summaries: list[dict[str, Any]] = []
        builder = api["ABReportBuilder"]()
        builder.feed_paths(paths)
        for exp in reg.list():
            # 默认跳过 archived (节省解析开销)
            if exp.status == "archived" and not include_archived:
                continue
            try:
                report = builder.build_with_days(
                    exp.experiment_id,
                    days=days,
                )
                slo = api["format_slo_summary"](report)
            except Exception as exc:
                logger.warning("ablive slo 聚合失败 %s: %s", exp.experiment_id, exc)
                continue
            slo["status"] = exp.status
            slo["traffic_pct"] = exp.traffic_pct
            slo["description"] = exp.description
            summaries.append(slo)
        return summaries

    summaries = await run_in_threadpool(_aggregate)
    payload: dict[str, Any] = {
        "success": True,
        "days": days,
        "experiments": summaries,
        "total": len(summaries),
    }
    with _SLO_CACHE_LOCK:
        _SLO_CACHE["ts"] = now
        _SLO_CACHE["key"] = cache_key
        _SLO_CACHE["payload"] = payload
    return payload


@ab_live_router.get("/slo/{experiment_id}", response_model=ABSloDetailEnvelopeOut)
async def get_slo(
    experiment_id: str,
    days: int = Query(7, ge=1, le=30),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """单实验 N 日 SLO 仪表盘 (含 by_day)."""
    api = _import_ab()
    paths = _default_journal_paths()
    if not paths:
        return {
            "success": True,
            "days": days,
            "experiment_id": experiment_id,
            "slo": None,
            "warning": "no_ab_journal_files",
        }
    reg = api["get_default_registry"]()
    exp = reg.get(experiment_id)
    if exp is None:
        raise HTTPException(status_code=404, detail="experiment_not_found")

    def _build() -> dict[str, Any]:
        # J4-07 (2026-09-22): journal 全量解析挪线程池 (O-003 同款)。
        report = api["ABReportBuilder"].from_paths_days(
            paths,
            experiment_id=experiment_id,
            days=days,
        )
        slo = api["format_slo_summary"](report)
        slo["status"] = exp.status
        slo["traffic_pct"] = exp.traffic_pct
        slo["description"] = exp.description
        slo["by_day"] = [b.to_dict() for b in report.by_day]
        return slo

    try:
        slo = await run_in_threadpool(_build)
    except Exception as exc:
        raise internal_http(500, "slo_aggregate_failed", exc, logger) from exc
    return {
        "success": True,
        "days": days,
        "experiment_id": experiment_id,
        "slo": slo,
    }


# ──────────────────────────────────────────────────────────────────
# Manual route trigger (调试用)
# ──────────────────────────────────────────────────────────────────


@ab_live_router.post("/route", response_model=ABRouteOut)
async def manual_route(
    body: RouteRequest,
    # K1-022: route 写 decision journal, 按本文件「写操作走 require_admin」设计收紧。
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    """手动触发一次 route(); decision 会写 journal, 但不会发单.

    主要用途: 前端调试灰度规则 / 验证 sticky 行为. **不要** 在生产代码里靠
    这个端点决定下单 — 走 Python 内联 ``ABRouter.route``.
    """
    api = _import_ab()
    router = api["get_default_router"]()
    decision = router.route(
        body.experiment_id,
        key=body.key or "",
        tag=body.tag or "",
    )
    return {"success": True, "decision": decision.to_dict()}


__all__ = ["ab_live_router"]
