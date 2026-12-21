"""Counterfactual REST 路由 (Phase 4 S4.3, 2026-05-15;
Sprint 3-C 扩展 preset 端点 2026-05-19).

端点
====
- ``GET    /api/cf/presets``                     —— Sprint 3-C: 列快捷模板
- ``POST   /api/cf/scenarios/from_preset``       —— Sprint 3-C: 一键由 preset 建场景
- ``GET    /api/cf/scenarios``                   —— 列表
- ``GET    /api/cf/scenarios/{id}``              —— 详情
- ``POST   /api/cf/scenarios``                   —— 创建 (admin)
- ``PATCH  /api/cf/scenarios/{id}``              —— 局部更新 (admin)
- ``POST   /api/cf/scenarios/{id}/archive``      —— 软删除 (admin)
- ``POST   /api/cf/scenarios/{id}/run``          —— 跑一次 cf, 写 journal
- ``GET    /api/cf/runs?scenario_id=...``        —— in-memory journal 中的 runs
- ``GET    /api/cf/report``                      —— 全 scenario 报告 (?since=&until=)
- ``GET    /api/cf/report/{scenario_id}``        —— 单 scenario 报告

设计
====
- 写操作走 ``require_admin``; 读操作 ``get_current_user``
- run 仅接受 **已注册** 的 predictor_id (避免 REST 端注入任意 Python callable)
- 默认情况下 ``CFSimulator`` 没有任何 predictor 注册, run 会返
  ``error="predictor_not_found"`` — 这是预期 (调用方需在 Python 侧注册)
- preset 端点不耦合 baseline 数据 — 前端可传, 也可留空待后续 PATCH;
  ``from_preset`` 把 mutation 元数据写进 ``scenario.metadata.preset`` 供 run
  端点回取, 避免改 ``CFScenario`` schema.
"""

from __future__ import annotations

import glob
import json
import logging
import math
import os
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel, Field, field_validator

# R8 B 线 F-07: status 与 types.py 权威 Literal 同源, 路由层拦截非法值 (422 而非 500)
from my_trader_pkg.counterfactual.types import CFScenarioStatus

try:
    from ..auth import User, get_current_user, require_admin
except ImportError:
    from web_monitor.auth import User, get_current_user, require_admin

logger = logging.getLogger(__name__)

cf_router = APIRouter(prefix="/api/cf", tags=["ai-counterfactual"])

# O-004: baseline 载荷上限 (1MB), 防场景库文件与事件循环内 deepcopy 无界膨胀
_MAX_BASELINE_BYTES = 1_000_000
# O-004: run 端点 mutations 数量上限 (每个 mutator 一次 deepcopy)
_MAX_MUTATIONS = 32


def _check_baseline_size(v: dict[str, Any]) -> dict[str, Any]:
    # OF-006: 按 UTF-8 字节数计 (原 len(str) 数 Unicode 字符, 中文 3 字节/字符
    # → 实际放宽 ~3 倍), 与落盘/deepcopy 的真实成本同口径
    if len(json.dumps(v, ensure_ascii=False).encode("utf-8")) > _MAX_BASELINE_BYTES:
        raise ValueError("baseline payload 超过 1MB 上限")
    return v


def _find_non_finite(v: Any, path: str = "$") -> str | None:
    """CF-N1 (2026-09-30): 递归找树内第一个非有限 float, 返回其路径; 无则 None.

    Python json.loads 默认接受 ``NaN``/``Infinity`` 字面量, FastAPI body 解析
    拦不住 —— 毒值一旦入 registry 内存态, GET 序列化侧的防御只能靠改写/兜底.
    入口处拒绝 (400) 才能让场景库保持可序列化.
    """
    if isinstance(v, float) and not math.isfinite(v):
        return path
    if isinstance(v, dict):
        for k, x in v.items():
            bad = _find_non_finite(x, f"{path}.{k}")
            if bad:
                return bad
    elif isinstance(v, list):
        for i, x in enumerate(v):
            bad = _find_non_finite(x, f"{path}[{i}]")
            if bad:
                return bad
    return None


def _check_baseline_finite(v: dict[str, Any]) -> dict[str, Any]:
    """CF-N1: baseline/metadata 载荷非有限值 → HTTPException 400 (明确错误信息)."""
    bad = _find_non_finite(v)
    if bad is not None:
        raise HTTPException(
            status_code=400,
            detail=f"baseline payload 含非有限数值 (NaN/Infinity): {bad}",
        )
    return v


def _import_cf() -> dict[str, Any]:
    try:
        from my_trader_pkg.counterfactual import (
            CFReportBuilder,
            CFScenario,
            get_default_cf_registry,
            get_default_simulator,
        )
        from my_trader_pkg.counterfactual.journal import (
            CF_LOG_NAME_DEFAULT,
            _finite_tree,
            _resolve_log_dir,
            tail_jsonl_records,
        )
        from my_trader_pkg.counterfactual.presets import get_preset, list_presets
        from my_trader_pkg.counterfactual.types import new_scenario_id
    except ImportError:
        try:
            import sys
            from pathlib import Path as _P

            python_dir = _P(__file__).resolve().parent.parent.parent
            if str(python_dir) not in sys.path:
                sys.path.insert(0, str(python_dir))
            from my_trader_pkg.counterfactual import (
                CFReportBuilder,
                CFScenario,
                get_default_cf_registry,
                get_default_simulator,
            )
            from my_trader_pkg.counterfactual.journal import (
                CF_LOG_NAME_DEFAULT,
                _finite_tree,
                _resolve_log_dir,
                tail_jsonl_records,
            )
            from my_trader_pkg.counterfactual.presets import get_preset, list_presets
            from my_trader_pkg.counterfactual.types import new_scenario_id
        except Exception as e:
            raise HTTPException(status_code=503, detail="counterfactual_module_unavailable") from e
    return {
        "CFScenario": CFScenario,
        "CFReportBuilder": CFReportBuilder,
        "get_default_cf_registry": get_default_cf_registry,
        "get_default_simulator": get_default_simulator,
        "_resolve_log_dir": _resolve_log_dir,
        "_finite_tree": _finite_tree,
        "CF_LOG_NAME_DEFAULT": CF_LOG_NAME_DEFAULT,
        "tail_jsonl_records": tail_jsonl_records,
        "get_preset": get_preset,
        "list_presets": list_presets,
        "new_scenario_id": new_scenario_id,
    }


def _default_journal_paths() -> list[str]:
    api = _import_cf()
    log_dir = api["_resolve_log_dir"]()
    # CF-N5 (2026-09-30): 文件名默认值单源于 journal.CF_LOG_NAME_DEFAULT,
    # 不再与 journal writer 双写字面量 (R8 B 线同型清偿)
    name = os.environ.get("MT_CF_LOG_NAME", api["CF_LOG_NAME_DEFAULT"])
    base = Path(log_dir) / name
    cands = [str(base)] + sorted(glob.glob(f"{base}.*"))
    return [p for p in cands if Path(p).exists()]


def _run_ts_sort_key(rec: dict[str, Any]) -> float:
    """/runs 磁盘兜底排序的安全 ts 键（24h 审计 2026-10-01）.

    写入侧 (CFRunResult.to_dict) 的 ``ts`` 恒为 float epoch, 但兜底读的是磁盘
    JSONL —— 手改/外部写入的记录可能带非数值 ts (ISO 字符串等)。旧实现
    ``float(r.get("ts") or 0.0)`` 遇之抛 ValueError ⇒ 一条坏记录让整端点 500。
    与同函数上游的防御口径 (tail_jsonl_records 跳坏行 / _finite_tree 过滤毒树)
    对齐: 非数值 (含 bool) 记 0.0 当最老, 数值原样参与排序。
    """
    ts = rec.get("ts")
    if isinstance(ts, bool) or not isinstance(ts, (int, float)):
        return 0.0
    return float(ts)


# ──────────────────────────────────────────────────────────────────
# Schemas
# ──────────────────────────────────────────────────────────────────


class ScenarioCreate(BaseModel):
    scenario_id: str | None = None
    title: str = ""
    description: str = ""
    baseline_state: dict[str, Any] = Field(default_factory=dict)
    baseline_outcome: dict[str, Any] = Field(default_factory=dict)
    status: CFScenarioStatus = "draft"
    metadata: dict[str, Any] = Field(default_factory=dict)

    # OF-003: metadata 与 baseline 同入整表快照落盘, 不设上限则 POST 侧绕过
    # CF-N1: 非有限值 (NaN/Infinity) 入口拒绝, 场景库保持可序列化
    @field_validator("baseline_state", "baseline_outcome", "metadata")
    @classmethod
    def _cap_baseline(cls, v: dict[str, Any]) -> dict[str, Any]:
        return _check_baseline_size(_check_baseline_finite(v))


class ScenarioPatch(BaseModel):
    title: str | None = None
    description: str | None = None
    status: CFScenarioStatus | None = None
    baseline_state: dict[str, Any] | None = None
    baseline_outcome: dict[str, Any] | None = None
    metadata_patch: dict[str, Any] | None = None

    # OF-003: PATCH 侧补同款 1MB 上限, 堵「先建小场景再 PATCH 灌大载荷」绕过
    # CF-N1: PATCH 同样拒绝非有限值
    @field_validator("baseline_state", "baseline_outcome", "metadata_patch")
    @classmethod
    def _cap_baseline(cls, v: dict[str, Any] | None) -> dict[str, Any] | None:
        if v is None:
            return v
        return _check_baseline_size(_check_baseline_finite(v))


class RunRequest(BaseModel):
    # K1-017: mutations 原无界, 客户端可一次灌任意数量/大小的变异体。
    # 上限采用 O 组 #3465 的 _MAX_MUTATIONS=32 严值（每 mutator 一次 deepcopy 的内存依据）。
    predictor_id: str = Field(..., min_length=1, max_length=200)
    mutations: list[dict[str, Any]] = Field(default_factory=list, max_length=_MAX_MUTATIONS)
    """每个 mutation 形如 ``{"type": "price_shift", "params": {"delta_pct": -0.5}}``."""
    tag: str = Field("", max_length=200)


class PresetScenarioCreate(BaseModel):
    """Sprint 3-C: 由 preset 一键建 scenario.

    ``baseline_state`` / ``baseline_outcome`` 留空时, scenario 仍可创建但 run
    时缺数据, 前端应在 Chip 点击后弹个简单表单, 或后续 PATCH 补.
    """

    preset_id: str
    scenario_id: str | None = None
    title: str | None = None
    description: str | None = None
    baseline_state: dict[str, Any] = Field(default_factory=dict)
    baseline_outcome: dict[str, Any] = Field(default_factory=dict)

    # CF-N1: from_preset 入口同样拒绝非有限值 (与 POST /scenarios 同口径)
    @field_validator("baseline_state", "baseline_outcome")
    @classmethod
    def _cap_baseline(cls, v: dict[str, Any]) -> dict[str, Any]:
        return _check_baseline_size(_check_baseline_finite(v))


# ── 响应模型（response_model_debt 清偿 2026-10-26 Q18 批）────────────────────
# envelope 键固定；scenario / run / report 体分别为 CFScenario.to_dict() /
# CFRunResult.to_dict() / CFReport.to_dict() 动态键，以 dict[str, Any] 容纳。


class CFPresetListOut(BaseModel):
    """来源：GET /api/cf/presets。"""

    success: bool
    total: int
    presets: list[dict[str, Any]]


class CFPresetCreateOut(BaseModel):
    """来源：POST /api/cf/scenarios/from_preset。"""

    success: bool
    scenario: dict[str, Any]
    preset_mutation: dict[str, Any]


class CFScenarioListOut(BaseModel):
    """来源：GET /api/cf/scenarios。"""

    success: bool
    total: int
    scenarios: list[dict[str, Any]]


class CFScenarioOut(BaseModel):
    """来源：GET/POST/PATCH /api/cf/scenarios*、POST archive（单场景 envelope）。"""

    success: bool
    scenario: dict[str, Any]


class CFRunOut(BaseModel):
    """来源：POST /api/cf/scenarios/{id}/run（成功与 CF-N2 拦截双形态合一）。"""

    success: bool
    result: dict[str, Any] | None = None
    error: str | None = None
    detail: str | None = None
    run_id: Any | None = None
    scenario_id: str | None = None


class CFRunListOut(BaseModel):
    """来源：GET /api/cf/runs。"""

    success: bool
    total: int
    runs: list[dict[str, Any]]


class CFReportListOut(BaseModel):
    """来源：GET /api/cf/report（含空 journal warning 形态）。"""

    success: bool
    reports: list[dict[str, Any]]
    warning: str | None = None


class CFReportOut(BaseModel):
    """来源：GET /api/cf/report/{scenario_id}（含空 journal warning 形态）。"""

    success: bool
    report: dict[str, Any] | None = None
    warning: str | None = None


# ──────────────────────────────────────────────────────────────────
# Sprint 3-C: Presets
# ──────────────────────────────────────────────────────────────────


@cf_router.get("/presets", response_model=CFPresetListOut)
async def list_cf_presets(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """列出反事实快捷场景模板 (Sprint 3-C).

    前端 ``CounterfactualView`` 顶部 Chip 行渲染源.
    """
    api = _import_cf()
    presets = [p.to_dict() for p in api["list_presets"]()]
    return {"success": True, "total": len(presets), "presets": presets}


@cf_router.post("/scenarios/from_preset", response_model=CFPresetCreateOut)
async def create_scenario_from_preset(
    body: PresetScenarioCreate,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    """根据 preset_id 一键创建 scenario (Sprint 3-C).

    返回 scenario + preset_mutation; 前端拿到后可直接调
    ``POST /api/cf/scenarios/{id}/run`` 时把 ``mutations=[preset_mutation]`` 灌进去.
    """
    api = _import_cf()
    preset = api["get_preset"](body.preset_id)
    if preset is None:
        raise HTTPException(status_code=404, detail="preset_not_found")

    reg = api["get_default_cf_registry"]()
    sid = body.scenario_id or api["new_scenario_id"](prefix="cf-preset")
    if reg.get(sid) is not None:
        raise HTTPException(status_code=409, detail="scenario_already_exists")

    preset_mutation = {
        "type": preset.mutation_type,
        "params": dict(preset.mutation_params),
    }
    metadata = {
        "preset_id": preset.preset_id,
        "preset_mutation": preset_mutation,
    }
    try:
        sc = api["CFScenario"](
            scenario_id=sid,
            title=body.title or preset.label,
            description=body.description or preset.description,
            baseline_state=dict(body.baseline_state),
            baseline_outcome=dict(body.baseline_outcome),
            status="active",
            metadata=metadata,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    reg.upsert(sc)
    return {
        "success": True,
        "scenario": sc.to_dict(),
        "preset_mutation": preset_mutation,
    }


# ──────────────────────────────────────────────────────────────────
# Scenario CRUD
# ──────────────────────────────────────────────────────────────────


@cf_router.get("/scenarios", response_model=CFScenarioListOut)
async def list_scenarios(user: User = Depends(get_current_user)) -> dict[str, Any]:
    api = _import_cf()
    reg = api["get_default_cf_registry"]()
    items = [sc.to_dict() for sc in reg.list()]
    return {"success": True, "total": len(items), "scenarios": items}


@cf_router.get("/scenarios/{scenario_id}", response_model=CFScenarioOut)
async def get_scenario(
    scenario_id: str,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    api = _import_cf()
    reg = api["get_default_cf_registry"]()
    sc = reg.get(scenario_id)
    if sc is None:
        raise HTTPException(status_code=404, detail="scenario_not_found")
    return {"success": True, "scenario": sc.to_dict()}


@cf_router.post("/scenarios", response_model=CFScenarioOut)
async def create_scenario(
    body: ScenarioCreate,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    api = _import_cf()
    reg = api["get_default_cf_registry"]()
    sid = body.scenario_id or api["new_scenario_id"]()
    if reg.get(sid) is not None:
        raise HTTPException(status_code=409, detail="scenario_already_exists")
    try:
        sc = api["CFScenario"](
            scenario_id=sid,
            title=body.title,
            description=body.description,
            baseline_state=body.baseline_state,
            baseline_outcome=body.baseline_outcome,
            status=body.status,
            metadata=body.metadata,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    reg.upsert(sc)
    return {"success": True, "scenario": sc.to_dict()}


@cf_router.patch("/scenarios/{scenario_id}", response_model=CFScenarioOut)
async def patch_scenario(
    scenario_id: str,
    body: ScenarioPatch,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    api = _import_cf()
    reg = api["get_default_cf_registry"]()
    try:
        sc = reg.update(
            scenario_id,
            title=body.title,
            description=body.description,
            status=body.status,
            baseline_state=body.baseline_state,
            baseline_outcome=body.baseline_outcome,
            metadata_patch=body.metadata_patch,
        )
    except KeyError as e:
        raise HTTPException(status_code=404, detail="scenario_not_found") from e
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"success": True, "scenario": sc.to_dict()}


@cf_router.post("/scenarios/{scenario_id}/archive", response_model=CFScenarioOut)
async def archive_scenario(
    scenario_id: str,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    api = _import_cf()
    reg = api["get_default_cf_registry"]()
    try:
        sc = reg.archive(scenario_id)
    except KeyError as e:
        raise HTTPException(status_code=404, detail="scenario_not_found") from e
    return {"success": True, "scenario": sc.to_dict()}


# ──────────────────────────────────────────────────────────────────
# Run
# ──────────────────────────────────────────────────────────────────


@cf_router.post(
    "/scenarios/{scenario_id}/run",
    response_model=CFRunOut,
    response_model_exclude_none=True,
)
async def run_scenario(
    scenario_id: str,
    body: RunRequest,
    # K1-017: run 会写 journal, 按本文件「写操作走 require_admin」设计收紧为 admin。
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    api = _import_cf()
    sim = api["get_default_simulator"]()

    def _run() -> Any:
        # O-010: 参数错误 / 场景不存在 → 4xx, 不裸抛 500
        try:
            return sim.run(
                scenario_id=scenario_id,
                mutations=body.mutations,
                predictor_id=body.predictor_id,
                tag=body.tag,
            )
        except KeyError as e:
            raise HTTPException(status_code=404, detail="scenario_not_found") from e
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e)) from e

    # O-003: champion 解析 + 模型推理 + journal 落盘是同步重活, 挪线程池
    result = await run_in_threadpool(_run)
    # CF-N2 (2026-09-30): 序列化前过 _finite_tree —— mutated_state/outcome 含
    # NaN/Inf 时降级为明确错误响应, 不依赖序列化层把毒值静默改写 null
    payload = result.to_dict()
    if not api["_finite_tree"](payload):
        return {
            "success": False,
            "error": "non_finite_run_payload",
            "detail": "run 结果含 NaN/Infinity, 已拦截序列化 (检查 baseline_state 与 predictor 输出)",
            "run_id": payload.get("run_id"),
            "scenario_id": payload.get("scenario_id"),
        }
    return {"success": True, "result": payload}


@cf_router.get("/runs", response_model=CFRunListOut)
async def list_runs(
    scenario_id: str | None = Query(None),
    n: int = Query(50, ge=1, le=500),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    api = _import_cf()
    sim = api["get_default_simulator"]()

    def _load() -> list[dict[str, Any]]:
        finite_tree = api["_finite_tree"]
        runs = sim.journal.runs()
        if scenario_id:
            runs = [r for r in runs if r.scenario_id == scenario_id]
        # CF-N2 (2026-09-30): 内存分支序列化前过 _finite_tree, 与磁盘兜底
        # (tail_jsonl_records) 的毒记录整条跳过口径一致, 不依赖序列化层改写
        dicts = [d for r in runs if finite_tree(d := r.to_dict())]
        # O-008: 内存为空 (AUTOWRITE 关 / 进程重启) 时回读活动 JSONL 兜底
        if not dicts:
            # CF-N6 (2026-09-30): 兜底窗口对齐 _default_journal_paths (含轮转
            # 副本 glob), 不再只看活动文件 —— 轮转后「最近运行」不消失
            recs: list[dict[str, Any]] = []
            for p in _default_journal_paths():
                recs.extend(api["tail_jsonl_records"](p, n))
            if scenario_id:
                recs = [r for r in recs if r.get("scenario_id") == scenario_id]
            if recs:
                recs.sort(key=_run_ts_sort_key)
                return recs[-n:]
            return []
        return dicts[-n:]

    items = await run_in_threadpool(_load)
    return {"success": True, "total": len(items), "runs": items}


# ──────────────────────────────────────────────────────────────────
# Reports
# ──────────────────────────────────────────────────────────────────


@cf_router.get(
    "/report",
    response_model=CFReportListOut,
    response_model_exclude_none=True,
)
async def list_reports(
    since: float | None = Query(None),
    until: float | None = Query(None),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    api = _import_cf()
    paths = _default_journal_paths()
    if not paths:
        return {"success": True, "reports": [], "warning": "no_cf_journal_files"}

    def _build() -> list[dict[str, Any]]:
        reports = api["CFReportBuilder"].from_paths(paths, since_ts=since, until_ts=until)
        return [r.to_dict() for r in reports]

    # O-003: journal 全量解析是同步重活, 挪线程池
    items = await run_in_threadpool(_build)
    return {"success": True, "reports": items}


@cf_router.get(
    "/report/{scenario_id}",
    response_model=CFReportOut,
    response_model_exclude_none=True,
)
async def get_scenario_report(
    scenario_id: str,
    since: float | None = Query(None),
    until: float | None = Query(None),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    api = _import_cf()
    paths = _default_journal_paths()
    if not paths:
        return {"success": True, "report": None, "warning": "no_cf_journal_files"}

    def _build() -> dict[str, Any]:
        report = api["CFReportBuilder"].from_paths(
            paths,
            scenario_id=scenario_id,
            since_ts=since,
            until_ts=until,
        )
        return report.to_dict()

    # O-003: 同 list_reports
    payload = await run_in_threadpool(_build)
    return {"success": True, "report": payload}


__all__ = ["cf_router"]
