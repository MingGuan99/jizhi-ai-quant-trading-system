"""Shadow Model REST 路由 (Phase 4 S4.1, 2026-05-15).

提供 ``/api/shadow/*`` 端点给前端 / 运维查看影子模型的每日报告.

端点
====
- ``GET  /api/shadow/report``       —— 当日报告 (聚合 logs/shadow_predictions.jsonl)
- ``GET  /api/shadow/report/range`` —— 自定义时间窗 (ISO 字符串)
- ``GET  /api/shadow/journal/tail`` —— 内存 journal 尾部 N 条 (实时调试用)
- ``GET  /api/shadow/status``       —— 当前 enabled + source (Sprint 1-C, 2026-05-19)
- ``POST /api/shadow/toggle``       —— 进程级 runtime_override 启停 (Sprint 1-C)

设计
====
- 所有端点 **只读**, 与 ``ApprovalsView`` 不同, 不涉及任何下单 / 改单.
- 报告聚合走 ``shadow.ShadowReportBuilder.from_paths``, 与 ``shadow.cli`` 同一路径.
- 端点读取要求 ``get_current_user`` (审计可见性), 不需要管理员.

红线对应
========
- **R1**: 不在 HFT 进程; web_monitor 进程内, 与 AI Service 同侧.
- **R3**: 报告与 ``shadow_predictions.jsonl`` 文件同源, 客户端可与 WORM 归档
  交叉核验, 不另存查询副本.
"""

from __future__ import annotations

import glob
import logging
import os
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Body, Depends, HTTPException, Query
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel

try:
    from ..auth import User, get_current_user, require_admin
except ImportError:  # 兼容 pytest 直接导入
    from web_monitor.auth import User, get_current_user, require_admin

try:
    from ..audit_log import write_audit_log
except ImportError:  # 兼容 pytest 直接导入
    from web_monitor.audit_log import write_audit_log

logger = logging.getLogger(__name__)

shadow_router = APIRouter(prefix="/api/shadow", tags=["ai-shadow"])


# ── 响应模型（response_model_debt 清偿 2026-10-26 Q18 批）────────────────────
# 逐站按处理器真实返回键集建模；报告体为 ShadowReportBuilder.to_dict() 动态键，
# 以 dict[str, Any] 容纳，envelope 键（success/report/warning/warnings）固定。


class ShadowReportEnvelopeOut(BaseModel):
    """来源：GET /api/shadow/report、GET /api/shadow/report/range。"""

    success: bool
    report: dict[str, Any] | None = None
    warning: str | None = None
    warnings: list[Any] | None = None


class ShadowJournalTailOut(BaseModel):
    """来源：GET /api/shadow/journal/tail。"""

    success: bool
    total: int
    items: list[dict[str, Any]]


class ShadowStatusOut(BaseModel):
    """来源：GET /api/shadow/status、POST /api/shadow/toggle（同 schema）。"""

    success: bool
    enabled: bool
    source: str
    runtime_override: bool | None
    env_value: str | None
    default: bool
    scope: str
    runner_in_process: bool
    note: str


# ──────────────────────────────────────────────────────────────────
# Lazy import — 与 approvals 同模式, 防止 web_monitor 启动期硬依赖
# ──────────────────────────────────────────────────────────────────


def _import_shadow() -> Any:
    try:
        from my_trader_pkg.shadow.journal import _resolve_log_dir, resolve_log_name
        from my_trader_pkg.shadow.report import ShadowReportBuilder
    except ImportError as e:
        # B8-07 (2026-10-25): 移除 sys.path 裸注入兜底 —— 唯一包根
        # ``my_trader_pkg`` 由包结构保证, 兜底只是可被环境触发的第二导入
        # 路径且污染进程 sys.path; 缺包一律 503 fail-closed。
        raise HTTPException(status_code=503, detail="shadow_module_unavailable") from e
    return ShadowReportBuilder, _resolve_log_dir, resolve_log_name


def _default_paths() -> list[str]:
    _, _resolve_log_dir, resolve_log_name = _import_shadow()
    log_dir = _resolve_log_dir()
    # SHD-N4 (2026-09-30): 文件名第三副本字面量移除 —— 与 journal/cli 同源
    # ``resolve_log_name()`` (MT_SHADOW_LOG_NAME 空白串归一回落默认)。
    base = Path(log_dir) / resolve_log_name()
    cands = [str(base)] + sorted(glob.glob(f"{base}.*"))
    return [p for p in cands if Path(p).exists()]


# ──────────────────────────────────────────────────────────────────
# GET /api/shadow/report
# ──────────────────────────────────────────────────────────────────


# 不剔 None：report 键恒在（无 journal 分支值为 null），剔除即缩水；
# warnings/warning 条件键在缺席分支会序列化为 null 键，属良性加宽（消费方按
# ``body?.warning`` 容 null 读取）。
@shadow_router.get("/report", response_model=ShadowReportEnvelopeOut)
async def get_today_report(
    model_id: str | None = Query(None, description="过滤 model_id (留空跨模型聚合)"),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """生成"今日"影子报告.

    范围由 ``MT_SHADOW_LOG_NAME`` 文件本身决定 (即"自从最新一次轮转以来").
    若需要严格按日期窗口, 走 ``/report/range``.
    """
    Builder, _, _ = _import_shadow()
    paths = _default_paths()
    if not paths:
        return {
            "success": True,
            "report": None,
            "warning": "no_shadow_journal_files",
        }

    def _build() -> dict[str, Any]:
        # J4-07 (2026-09-22): journal JSONL 全量解析为同步重活, 挪线程池
        # (counterfactual O-003 同款)。
        report = Builder.from_paths(paths, model_id=model_id)
        return report.to_dict()

    payload = await run_in_threadpool(_build)
    return _report_response(payload)


def _report_response(payload: dict[str, Any]) -> dict[str, Any]:
    """报告 envelope 组装 —— C4-F5 (2026-09-30): 报告级 ``warnings`` 透传到
    envelope (零记录告警等), ``success`` 语义不变。

    同时补**单数** ``warning`` 键 (取首条) —— 独立审计 2026-09-30 (#6799 复核):
    本 router 既有的告警面是单数 ``warning`` (``no_shadow_journal_files`` 两处),
    前端 ``ShadowView.tsx`` 也只读 ``body?.warning`` 并渲染; 只发复数 ⇒ C4-F5 的
    零记录告警到了 API 却到不了 UI (组件都对、组装漏接)。复数键保留完整列表。
    """
    resp: dict[str, Any] = {"success": True, "report": payload}
    warnings = payload.get("warnings")
    if warnings:
        resp["warnings"] = warnings
        resp["warning"] = warnings[0]
    return resp


_SHADOW_SCOPE_NOTE = (
    "runtime_override 仅影响当前 web_monitor 进程内的 ShadowRunner；"
    "生产影子推理运行在 AI Service 进程，其启停由 AI Service 侧"
    " MT_SHADOW_ENABLED 或进程配置决定，本开关不跨进程生效"
)


def _validate_iso_boundary(value: str, name: str) -> None:
    """K1-020: 校验 ISO 时间边界格式, 非法值 400 而非透传进 Builder 抛 500。"""
    from datetime import datetime

    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"invalid_{name}_timestamp") from exc


@shadow_router.get("/report/range", response_model=ShadowReportEnvelopeOut)
async def get_range_report(
    since: str = Query(..., description="ISO 起始时间戳 (含)"),
    until: str = Query(..., description="ISO 结束时间戳 (不含)"),
    model_id: str | None = Query(None),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """按时间窗聚合（ISO 字符串；C8-14 起双侧可解析时按**时刻**比较，非字典序）."""
    _validate_iso_boundary(since, "since")
    _validate_iso_boundary(until, "until")
    Builder, _, _ = _import_shadow()
    paths = _default_paths()
    if not paths:
        return {
            "success": True,
            "report": None,
            "warning": "no_shadow_journal_files",
        }

    def _build() -> dict[str, Any]:
        # J4-07 (2026-09-22): 同 get_today_report —— journal 全量解析挪线程池。
        report = Builder.from_paths(paths, model_id=model_id, since_ts=since, until_ts=until)
        return report.to_dict()

    payload = await run_in_threadpool(_build)
    return _report_response(payload)


# ──────────────────────────────────────────────────────────────────
# GET /api/shadow/journal/tail — 内存 journal (供运行时调试)
# ──────────────────────────────────────────────────────────────────


@shadow_router.get("/journal/tail", response_model=ShadowJournalTailOut)
async def journal_tail(
    n: int = Query(20, ge=1, le=500),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """返回内存 journal 末尾 ``n`` 条 (仅当 ShadowRunner 持久注册到本进程时有数据).

    生产场景中影子推理跑在 AI Service 进程, web_monitor 进程内的内存 journal
    多半是空的; 端点保留以便调试 / 单元测试.
    """
    journal = _shared_journal()
    if journal is None:
        return {"success": True, "total": 0, "items": []}
    entries = journal.entries()[-n:]
    return {
        "success": True,
        "total": len(entries),
        "items": [e.to_dict() for e in entries],
    }


# ──────────────────────────────────────────────────────────────────
# 进程内 journal hook (web_monitor 内嵌 runner 时可注入)
# ──────────────────────────────────────────────────────────────────


_shared: Any = None


def set_shared_journal(journal: Any) -> None:
    """注入一个与本进程 ``ShadowRunner`` 共享的 :class:`ShadowJournal` 实例.

    单测 / 同进程 runner 场景调用; 跨进程一律走文件读取.
    """
    global _shared
    _shared = journal


def _shared_journal() -> Any:
    return _shared


# ──────────────────────────────────────────────────────────────────
# Sprint 1-C (2026-05-19): /status + /toggle 启停开关
# ──────────────────────────────────────────────────────────────────


def _import_shadow_runtime() -> Any:
    """Lazy import shadow.runner runtime override API.

    与 ``_import_shadow`` 同模式 — web_monitor 启动期不硬依赖 shadow 包,
    缺包时 503 返回, 不阻断其他端点. B8-07 (2026-10-25): sys.path 裸注入
    兜底移除, 理由同 ``_import_shadow``.
    """
    try:
        from my_trader_pkg.shadow.runner import (
            get_default_runner,
            get_runtime_override,
            set_runtime_override,
            shadow_enabled_source,
        )
    except ImportError as e:
        raise HTTPException(status_code=503, detail="shadow_module_unavailable") from e
    return get_runtime_override, set_runtime_override, shadow_enabled_source, get_default_runner


@shadow_router.get("/status", response_model=ShadowStatusOut)
async def get_shadow_status(
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """返回当前影子开关三态状态.

    response = {
      "enabled": bool,                # 当前是否启用 (instance_override 不反映)
      "source":  str,                 # runtime_override | env | default
      "runtime_override": bool | None,# 当前进程 runtime 覆盖值 (None=未覆盖)
      "env_value": str | None,        # MT_SHADOW_ENABLED 环境变量原值
      "default":  bool,               # Sprint 1-C 默认值 (True)
      # K1-002: 进程级作用域显式声明 — 生产 ShadowRunner 装配在 AI Service 进程,
      # 本开关不跨进程生效, 响应必须让调用方（前端/运维）无歧义地知道这一点.
      "scope": "process-local",
      "runner_in_process": bool,      # 本进程是否真注册了 ShadowRunner
      "note": str,
    }
    """
    get_rt, _set_rt, enabled_source, get_runner = _import_shadow_runtime()
    enabled, source = enabled_source()
    env_raw = os.environ.get("MT_SHADOW_ENABLED")
    return {
        "success": True,
        "enabled": bool(enabled),
        "source": source,
        "runtime_override": get_rt(),
        "env_value": env_raw,
        "default": True,
        "scope": "process-local",
        "runner_in_process": get_runner() is not None,
        "note": _SHADOW_SCOPE_NOTE,
    }


@shadow_router.post("/toggle", response_model=ShadowStatusOut)
async def post_shadow_toggle(
    payload: dict[str, Any] = Body(default_factory=dict),
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    """设置 / 清除进程级 runtime_override.

    Body:
      - ``{"enabled": true}``  → 强制启用
      - ``{"enabled": false}`` → 强制关闭
      - ``{"reset": true}`` 或 ``{"enabled": null}`` → 清除 override,
        回退到 env / default

    返回设置后的 ``/status`` 同样 schema, 方便前端立即刷新状态.
    """
    _get_rt, set_rt, enabled_source, get_runner = _import_shadow_runtime()

    reset = bool(payload.get("reset"))
    raw = payload.get("enabled", "__missing__")

    if reset or raw is None:
        set_rt(None)
        new_value: bool | None = None
    elif raw == "__missing__":
        # 既没 reset, 也没传 enabled, 视为非法
        raise HTTPException(
            status_code=400,
            detail="payload requires 'enabled' (bool|null) or 'reset' (true)",
        )
    elif isinstance(raw, bool):
        set_rt(raw)
        new_value = raw
    else:
        raise HTTPException(
            status_code=400,
            detail=f"'enabled' must be bool or null, got {type(raw).__name__}",
        )

    enabled, source = enabled_source()
    env_raw = os.environ.get("MT_SHADOW_ENABLED")
    # B8-06 (2026-10-25): 启停属人工干预（项目规则 7.2），状态实际变更
    # 必落 commands 审计；此前只有 logger.info，事后无法追溯谁在何时切过
    # 影子开关。参数 400 分支无状态变更，不写。
    write_audit_log(
        "shadow_toggle",
        {
            "operator": getattr(user, "username", "?"),
            "runtime_override": new_value,
            "effective": bool(enabled),
            "source": source,
        },
    )
    logger.info(
        "shadow.toggle user=%s runtime_override=%s effective=%s source=%s",
        getattr(user, "username", "?"),
        new_value,
        enabled,
        source,
    )
    return {
        "success": True,
        "enabled": bool(enabled),
        "source": source,
        "runtime_override": new_value,
        "env_value": env_raw,
        "default": True,
        "scope": "process-local",
        "runner_in_process": get_runner() is not None,
        "note": _SHADOW_SCOPE_NOTE,
    }


__all__ = ["set_shared_journal", "shadow_router"]
