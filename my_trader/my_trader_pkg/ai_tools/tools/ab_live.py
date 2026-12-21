"""A/B Live 灰度发单 AI 工具集 (Sprint 2-C, 2026-05-19).

将 ``python/ab_live/`` 的实验注册中心 + 路由 + 报告聚合器暴露为 LLM 可调工具.

工具清单 (5)
============
1. ``ab_list_experiments``    —— 列出全部灰度实验 (read-only)
2. ``ab_get_report``          —— 单实验或全部实验的 win_rate / avg_pnl 聚合 (read-only)
3. ``ab_pause_experiment``    —— 临时停灰 (destructive, WORM)
4. ``ab_resume_experiment``   —— 恢复灰度 (destructive, WORM)
5. ``ab_archive_experiment``  —— 软删除 (destructive, WORM)

为何不暴露 create/update
========================
``create``/``update`` 是运营动作 (定义新策略变体、改流量百分比), 走 REST + 前端
``ABLiveView`` 更安全. LLM 触发 create 容易绕过审批; 仅暴露 **运维三连**
(pause/resume/archive) 让 Agent 在异常时能快速降级.

红线对应
========
- **R1**: 工具实现位于 ``python/ai_tools/tools/ab_live.py``, 仅依赖 ``ab_live``
  公开 API (本身 R1 纯净). 不 import HFT 域.
- **destructive**: 三个 mutation 工具 ``audit_level="worm"`` + ``require_confirmation``
  + ``rbac_scope=["admin"]``, 与 ``ops.failover_channel`` 同标准.
- **rate_limit**: pause/resume 设 ``5/min``; archive 设 ``2/min`` (更严, 因为是终态).
"""

from __future__ import annotations

import logging
from typing import Any

from ._common import err as _err, ok as _ok

from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p

logger = logging.getLogger("hx.ai_tools.ab_live")


# ──────────────────────────────────────────────────────────────────
# 内部辅助
# ──────────────────────────────────────────────────────────────────


def _import_ab_live() -> dict[str, Any] | None:
    """Lazy import; ab_live 不可用时返回 None (R1: 不强依赖)."""
    try:
        from my_trader_pkg.ab_live import (
            ABReportBuilder,
            get_default_registry,
        )
        from my_trader_pkg.ab_live.journal import _resolve_log_dir
    except Exception:
        logger.debug("ab_live 模块不可用", exc_info=True)
        return None
    return {
        "ABReportBuilder": ABReportBuilder,
        "get_default_registry": get_default_registry,
        "_resolve_log_dir": _resolve_log_dir,
    }


def _default_journal_paths() -> list[str]:
    """搜索 ab_decisions.jsonl + 轮转副本; 与 cli / router 同源."""
    import glob
    import os
    from pathlib import Path

    api = _import_ab_live()
    if api is None:
        return []
    log_dir = api["_resolve_log_dir"]()
    name = os.environ.get("MT_ABLIVE_LOG_NAME", "ab_decisions.jsonl")
    base = Path(log_dir) / name
    cands = [str(base)] + sorted(glob.glob(f"{base}.*"))
    return [p_ for p_ in cands if Path(p_).exists()]


# ──────────────────────────────────────────────────────────────────
# 工具实现
# ──────────────────────────────────────────────────────────────────


async def _ab_list_experiments(*, status: str | None = None, **_: Any) -> dict[str, Any]:
    """列出全部灰度实验 (可按状态过滤). 默认返回所有.

    Parameters
    ----------
    status : str, optional
        过滤 status (draft/active/paused/completed/archived); 缺省返回全部.
    """
    api = _import_ab_live()
    if api is None:
        return _err("ab_live_unavailable")
    try:
        reg = api["get_default_registry"]()
        items = [exp.to_dict() for exp in reg.list()]
        if status:
            items = [it for it in items if it.get("status") == status]
        return _ok(total=len(items), experiments=items)
    except Exception as exc:
        logger.exception("ab_list_experiments 异常")
        return _err(str(exc))


async def _ab_get_report(
    *,
    experiment_id: str | None = None,
    since: float | None = None,
    until: float | None = None,
    **_: Any,
) -> dict[str, Any]:
    """聚合 ab_decisions.jsonl → champion vs candidate 对比报告.

    Parameters
    ----------
    experiment_id : str, optional
        指定单个实验; 缺省返回全部实验列表.
    since : float, optional
        epoch 秒, 含; 缺省读全量 (受 MT_ABLIVE_LOG_RETENTION_DAYS=365 限制).
    until : float, optional
        epoch 秒, 不含.
    """
    api = _import_ab_live()
    if api is None:
        return _err("ab_live_unavailable")
    paths = _default_journal_paths()
    if not paths:
        return _ok(reports=[], warning="no_ab_journal_files")
    try:
        if experiment_id:
            report = api["ABReportBuilder"].from_paths(
                paths,
                experiment_id=experiment_id,
                since_ts=since,
                until_ts=until,
            )
            return _ok(report=report.to_dict())
        reports = api["ABReportBuilder"].from_paths(paths, since_ts=since, until_ts=until)
        return _ok(reports=[r.to_dict() for r in reports])
    except Exception as exc:
        logger.exception("ab_get_report 异常")
        return _err(str(exc))


def _mutate_status(
    *,
    experiment_id: str,
    target_status: str,
    reason: str,
    allowed_from: set[str] | None = None,
) -> dict[str, Any]:
    """三连共享: pause/resume/archive 都是 status 切换 + 写入审计.

    ``allowed_from`` (XA-032): 限定允许的源状态集合; None = 不限定 (pause 等).
    """
    api = _import_ab_live()
    if api is None:
        return _err("ab_live_unavailable")
    if not experiment_id:
        return _err("experiment_id_required")
    if not reason or len(reason) > 500:
        return _err("reason_required_or_too_long", max_len=500)
    try:
        reg = api["get_default_registry"]()
        prev = reg.get(experiment_id)
        if prev is None:
            return _err("experiment_not_found", experiment_id=experiment_id)
        prev_status = prev.status
        # XA-032: draft 是 REST 侧创建的未上线状态 —— resume 把它转 active 等于
        # 把「上线审批」决定权经一次 AI 触发转移, 故源状态白名单外一律拒绝.
        if allowed_from is not None and prev_status not in allowed_from:
            return _err(
                "status_transition_not_allowed",
                experiment_id=experiment_id,
                prev_status=prev_status,
                allowed_from=sorted(allowed_from),
            )
        if prev_status == target_status:
            return _ok(
                experiment_id=experiment_id,
                noop=True,
                status=target_status,
                message=f"已是 {target_status}, 无需切换",
            )
        # archived 是终态: pause/resume 不允许从 archived 回退
        if prev_status == "archived" and target_status != "archived":
            return _err(
                "cannot_revive_archived",
                experiment_id=experiment_id,
                prev_status=prev_status,
            )
        updated = reg.update(experiment_id, status=target_status)
        return _ok(
            experiment_id=experiment_id,
            prev_status=prev_status,
            status=updated.status,
            reason=reason,
            traffic_pct=updated.traffic_pct,
        )
    except Exception as exc:
        logger.exception("ab mutate_status 异常 (target=%s)", target_status)
        return _err(str(exc))


async def _ab_pause_experiment(
    *,
    experiment_id: str,
    reason: str = "",
    **_: Any,
) -> dict[str, Any]:
    """临时停灰 (status: active → paused). 历史 decision 保留, 后续 route() 强制 champion.

    Parameters
    ----------
    experiment_id : str
    reason : str
        停灰原因 (≤500 字, 必填). 用于事后复盘 + WORM 审计.
    """
    return _mutate_status(
        experiment_id=experiment_id,
        target_status="paused",
        reason=reason,
    )


async def _ab_resume_experiment(
    *,
    experiment_id: str,
    reason: str = "",
    **_: Any,
) -> dict[str, Any]:
    """恢复灰度 (仅 paused → active; draft 拒绝, 见 XA-032).

    XA-038 (2026-08-16): 本工具无 AI 层 live 门控 —— 语义为实验状态翻转
    (candidate 流量经策略通道下单, 该通道自有 dry-run 闸), 与 conditional
    口径对齐在此注释登记设计决策; resume 已收窄源状态白名单, 不暴露「上线」动作.
    """
    return _mutate_status(
        experiment_id=experiment_id,
        target_status="active",
        reason=reason,
        allowed_from={"paused"},
    )


async def _ab_archive_experiment(
    *,
    experiment_id: str,
    reason: str = "",
    **_: Any,
) -> dict[str, Any]:
    """软删除 (status=archived, 终态). route() 强制 champion + warning; 历史决策仍可查."""
    return _mutate_status(
        experiment_id=experiment_id,
        target_status="archived",
        reason=reason,
    )


# ──────────────────────────────────────────────────────────────────
# 注册入口
# ──────────────────────────────────────────────────────────────────


def register_all(dispatcher: Any | None = None) -> None:
    """注册 A/B Live 工具到全局 ToolRegistry."""
    del dispatcher  # 未使用 (ab_live 直接调 registry, 不走 IPC)
    registry = get_tool_registry()

    # ── 1. ab_list_experiments (read) ────────────────────────────────
    registry.register(
        ToolSchema(
            name="ab_list_experiments",
            description=(
                "列出全部 A/B Live 灰度实验. 可按 status 过滤 "
                "(draft / active / paused / completed / archived). 只读, 不修改 registry."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "status": p(
                        "string",
                        "过滤 status",
                        enum=["draft", "active", "paused", "completed", "archived"],
                    ),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "total": p("integer"),
                    "experiments": p("array"),
                },
            },
            # RULING-5 (2026-09-28 用户裁决实施): 账户/资金/交易意图类读面收紧到
            # [trader,pm,admin] —— research 最小权出口 (DSH) 只服务研究数据,
            # 实盘账户明细不在其用途内; 单用户 admin/trader 登录不受影响。
            rbac_scope=["trader", "pm", "admin"],
            category="ab_live",
            latency_class="read_snapshot",
            side_effect="read",
            tags=["A/B Live", "灰度", "只读"],
            rate_limit="60/min",
        ),
        handler=_ab_list_experiments,
    )

    # ── 2. ab_get_report (read) ──────────────────────────────────────
    registry.register(
        ToolSchema(
            name="ab_get_report",
            description=(
                "聚合 ab_decisions.jsonl, 输出 champion vs candidate 的 win_rate / avg_pnl / "
                "n_decisions / latency 对比. experiment_id 留空则返回所有实验. "
                "since/until 用 epoch 秒过滤时间窗口 (例如 7 日 dry-run 取 now-7*86400)."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "experiment_id": p("string", "单个实验 id; 缺省返回全部"),
                    "since": p("number", "起始 epoch 秒 (含)"),
                    "until": p("number", "终止 epoch 秒 (不含)"),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "report": p("object"),
                    "reports": p("array"),
                    "warning": p("string"),
                },
            },
            # RULING-5 (2026-09-28 用户裁决实施): 账户/资金/交易意图类读面收紧到
            # [trader,pm,admin] —— research 最小权出口 (DSH) 只服务研究数据,
            # 实盘账户明细不在其用途内; 单用户 admin/trader 登录不受影响。
            rbac_scope=["trader", "pm", "admin"],
            category="ab_live",
            latency_class="ai_decision",
            side_effect="read",
            tags=["A/B Live", "灰度", "报告", "只读"],
            rate_limit="20/min",
        ),
        handler=_ab_get_report,
    )

    # ── 3. ab_pause_experiment (destructive, WORM) ───────────────────
    registry.register(
        ToolSchema(
            name="ab_pause_experiment",
            description=(
                "临时停灰 (status: active → paused). 路由器后续 route() 强制返回 champion + "
                "forced_reason='status_paused'; 历史 decision 保留, 可 resume. "
                "⚠️ destructive: admin 权限 + 二次审批 + WORM. reason 必填用于复盘."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "experiment_id": p("string", "实验 id"),
                    "reason": p("string", "停灰原因 (≤500 字, 必填)"),
                },
                "required": ["experiment_id", "reason"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "experiment_id": p("string"),
                    "prev_status": p("string"),
                    "status": p("string"),
                    "noop": p("boolean"),
                    "error": p("string"),
                },
            },
            category="ab_live",
            latency_class="ai_decision",
            side_effect="destructive",
            require_confirmation=True,
            audit_level="worm",
            rbac_scope=["admin"],
            rollback_tool="ab_resume_experiment",
            tags=["A/B Live", "灰度", "destructive", "需审批"],
            rate_limit="5/min",
        ),
        handler=_ab_pause_experiment,
    )

    # ── 4. ab_resume_experiment (destructive, WORM) ──────────────────
    registry.register(
        ToolSchema(
            name="ab_resume_experiment",
            description=(
                "恢复灰度 (status: paused/draft → active). traffic_pct 不变, 路由立即按桶分配. "
                "⚠️ destructive: admin 权限 + 二次审批 + WORM. reason 必填用于事后复盘."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "experiment_id": p("string", "实验 id"),
                    "reason": p("string", "恢复原因 (≤500 字, 必填)"),
                },
                "required": ["experiment_id", "reason"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "experiment_id": p("string"),
                    "prev_status": p("string"),
                    "status": p("string"),
                    "noop": p("boolean"),
                    "error": p("string"),
                },
            },
            category="ab_live",
            latency_class="ai_decision",
            side_effect="destructive",
            require_confirmation=True,
            audit_level="worm",
            rbac_scope=["admin"],
            rollback_tool="ab_pause_experiment",
            tags=["A/B Live", "灰度", "destructive", "需审批"],
            rate_limit="5/min",
        ),
        handler=_ab_resume_experiment,
    )

    # ── 5. ab_archive_experiment (destructive, WORM, 终态) ────────────
    registry.register(
        ToolSchema(
            name="ab_archive_experiment",
            description=(
                "软删除 (status=archived, 终态; 不可 resume). route() 强制 champion + warning; "
                "历史决策仍可读. 仅在确认实验已完成/失败时使用. "
                "⚠️ destructive: admin 权限 + 二次审批 + WORM. rate_limit 严格至 2/min."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "experiment_id": p("string", "实验 id"),
                    "reason": p("string", "归档原因 (≤500 字, 必填)"),
                },
                "required": ["experiment_id", "reason"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "experiment_id": p("string"),
                    "prev_status": p("string"),
                    "status": p("string"),
                    "noop": p("boolean"),
                    "error": p("string"),
                },
            },
            category="ab_live",
            latency_class="ai_decision",
            side_effect="destructive",
            require_confirmation=True,
            audit_level="worm",
            rbac_scope=["admin"],
            tags=["A/B Live", "灰度", "destructive", "需审批", "终态"],
            rate_limit="2/min",
        ),
        handler=_ab_archive_experiment,
    )

    logger.info("AI A/B Live 工具已注册 (5 个: 2 read + 3 destructive)")


__all__ = ["register_all"]
