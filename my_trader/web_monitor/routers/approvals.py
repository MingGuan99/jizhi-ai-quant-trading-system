"""AI 工具审批工作流 REST 路由 (Phase 1 S1.6, 2026-05-15;
Sprint 3-C rating → 审计日志, RLHF FeedbackStore 已随 DSH 迁移退役 2026-08-17).

提供 ``/api/ai/approvals/*`` 端点供前端 ``ApprovalsView`` 使用.

端点
====
- ``GET  /api/ai/approvals``                  —— 列表 (按状态过滤)
- ``GET  /api/ai/approvals/stats``            —— 待审批数量等统计
- ``GET  /api/ai/approvals/{id}``             —— 单条详情
- ``POST /api/ai/approvals/{id}/approve``     —— 批准 + 立即执行 + (可选) rating 入审计
- ``POST /api/ai/approvals/{id}/execute``     —— 补偿重试 (approved / execution_pending)
- ``POST /api/ai/approvals/{id}/reject``      —— 拒绝 + (可选) rating 入审计
- ``GET/POST/DELETE /api/ai/approvals/pre-auth`` —— 批量预授权规则 (需 MT_BATCH_PRE_AUTH)

设计
====
- 审批操作走 ``require_admin`` (auth.py 已有). Phase 2 可改 RBAC 细化.
- 批准成功后调用 ``ApprovalGate.execute_approved`` 走真实工具执行,
  与人工命令同一 ``ToolRegistry.invoke`` 路径 (架构 §3.3 铁律 1).
- 写审计日志, 与 commands.log 风格一致.
- Sprint 3-C: approve/reject body 可带 ``rating: int|null`` (1-5);
  rating=null/0/越界 → 跳过 (避免噪音), 合法值随审批事件写审计日志
  (RLHF FeedbackStore 已随 DSH 迁移退役, 2026-08-17).

红线对应
========
- **R1**: 路由仅做 HTTP → ToolRegistry.invoke 转发, 不绕过任何风控.
- **R2**: 路由在 Web Monitor 进程内; ApprovalQueue 单例和 ToolRegistry
  共享 Engine 进程; 跨进程访问通过 ipc_bridge 或共享内存.

跨进程队列共享 (2026-06-14, Phase 2)
====================================
``ApprovalQueue`` 已落 SQLite(``ai_tools.approvals`` Phase 2) —— 本进程的
``_get_queue()`` 与 HFT Engine 进程经同一 ``hx_state.db`` 共享队列状态, 故
``list`` / ``get`` / ``approve`` / ``reject`` 跨进程互见. 这修复了 PR #663 遗留的
"web_monitor 看不到 HFT 入队 pending" 断裂.

执行闭环 (2026-07-13)
====================
批准仍在本进程 JWT ``require_admin`` + 共享 SQLite ``queue.approve``.
**执行**经 ``MT_AI_SOCKET`` 短连接转发 ``execute_approved`` 到 HFT
``AIIPCServer`` (真 ToolRegistry); 本进程空注册表不再直调.
``MT_APPROVAL_EXECUTE_LOCAL=1`` 仅供单测旁路 IPC (生产勿开).
"""

from __future__ import annotations

import logging
import math
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field

try:
    from ..audit_log import write_audit_log
    from ..auth import User, get_current_user, require_admin
    from ..public_error import public_error_text
except ImportError:
    from web_monitor.audit_log import write_audit_log
    from web_monitor.auth import User, get_current_user, require_admin
    from web_monitor.public_error import public_error_text

logger = logging.getLogger(__name__)

approvals_router = APIRouter(prefix="/api/ai/approvals", tags=["ai-approvals"])


def _get_queue() -> Any:
    """延迟 import 避免 web_monitor 在没有 ai_tools 时启动失败."""
    try:
        from my_trader_pkg.ai_tools.approvals import get_approval_queue
    except ImportError:
        try:
            import sys
            from pathlib import Path

            python_dir = Path(__file__).resolve().parent.parent.parent
            if str(python_dir) not in sys.path:
                sys.path.insert(0, str(python_dir))
            from my_trader_pkg.ai_tools.approvals import get_approval_queue
        except Exception as e:
            raise HTTPException(status_code=503, detail="approval_queue_unavailable") from e
    return get_approval_queue()


def _get_gate() -> Any:
    """获取本进程 ApprovalGate (仅 ``MT_APPROVAL_EXECUTE_LOCAL=1`` / 单测)."""
    try:
        from my_trader_pkg.ai_tools.approvals import ApprovalGate, get_approval_queue
        from my_trader_pkg.ai_tools.registry import get_tool_registry
    except ImportError:
        try:
            import sys
            from pathlib import Path

            python_dir = Path(__file__).resolve().parent.parent.parent
            if str(python_dir) not in sys.path:
                sys.path.insert(0, str(python_dir))
            from my_trader_pkg.ai_tools.approvals import ApprovalGate, get_approval_queue
            from my_trader_pkg.ai_tools.registry import get_tool_registry
        except Exception as e:
            raise HTTPException(status_code=503, detail="approval_gate_unavailable") from e
    return ApprovalGate(get_tool_registry(), get_approval_queue())


def _import_ai_bridge() -> Any:
    """延迟导入 ipc.ai_bridge (与 agent_run 同款 sys.path 兜底)."""
    try:
        from my_trader_pkg.ipc.ai_bridge import AIIPCClient, default_ai_socket_path

        return AIIPCClient, default_ai_socket_path
    except ImportError:
        import sys
        from pathlib import Path

        python_dir = Path(__file__).resolve().parent.parent.parent
        if str(python_dir) not in sys.path:
            sys.path.insert(0, str(python_dir))
        from my_trader_pkg.ipc.ai_bridge import AIIPCClient, default_ai_socket_path

        return AIIPCClient, default_ai_socket_path


async def _execute_approved_via_hft(
    approval_id: str,
    *,
    timeout: float = 30.0,
    caller_role: str = "admin",
) -> dict[str, Any]:
    """经 MT_AI_SOCKET 让 HFT 执行已批准记录; 失败不抛, 返回 success=False.

    ``MT_APPROVAL_EXECUTE_LOCAL=1`` 时回退本进程 gate (单测用; 生产空 registry).
    """
    try:
        from my_trader_pkg.env_utils import env_bool
    except ImportError:
        import os

        def env_bool(key: str, default: bool = False) -> bool:  # type: ignore[misc]
            raw = os.environ.get(key)
            if raw is None:
                return default
            return raw.strip().lower() in ("1", "true", "yes", "on")

    if env_bool("MT_APPROVAL_EXECUTE_LOCAL", False):
        gate = _get_gate()
        return await gate.execute_approved(approval_id)

    try:
        AIIPCClient, default_ai_socket_path = _import_ai_bridge()
    except Exception as e:
        logger.exception("approvals: ipc.ai_bridge 不可用")
        # D-04 (J4 切片6, 2026-10-25): 200 响应 error 字段不得回传异常原文
        # (X-003 族); 固定文案保留业务前缀, 原文只进日志。
        return {
            "success": False,
            "error": public_error_text(f"ai_bridge_unavailable: {e}", "ai_bridge_unavailable"),
        }

    client = AIIPCClient(
        socket_path=default_ai_socket_path(),
        caller_role=caller_role or "admin",
        source="human",
    )
    try:
        await client.connect(timeout=min(timeout, 10.0))
    except Exception as e:
        logger.warning("approvals: 连 HFT AI socket 失败 (%s)", e)
        return {
            "success": False,
            "error": public_error_text(f"hft_unavailable: {e}", "hft_unavailable"),
        }

    try:
        return await client.execute_approved(approval_id, timeout=timeout)
    finally:
        try:
            await client.close()
        except Exception:
            logger.debug("approvals: 关闭 IPC client 异常 (忽略)", exc_info=True)


# ──────────────────────────────────────────────────────────────────
# Sprint 3-C: RLHF feedback bridge
# ──────────────────────────────────────────────────────────────────


def _extract_rating(payload: dict[str, Any] | None) -> int | None:
    """从 payload 抓 rating ∈ [1,5]; 越界 / 非整数 / 缺失 → None (skip)."""
    if not payload:
        return None
    val = payload.get("rating")
    if val is None:
        return None
    try:
        rating = int(val)
    except (TypeError, ValueError, OverflowError):
        return None
    if rating < 1 or rating > 5:
        return None
    return rating


# ──────────────────────────────────────────────────────────────────
# GET 列表 / 统计 / 详情
# ──────────────────────────────────────────────────────────────────


# ── 响应模型（response_model_debt 清偿 2026-10-26 批 Q17）──────────────────
# 逐站按处理器真实返回键集建模；approve/execute/reject 多分支差异用可空字段
# 承接（**不用** response_model_exclude_none）；审批记录行来自 ApprovalQueue
# to_dict()，保留原始行。


class ApprovalsListOut(BaseModel):
    """GET /api/ai/approvals 响应（来源：端点字面量）。"""

    success: bool = Field(description="固定 true")
    total: int = Field(description="本页条数（受 limit 过滤）")
    limit: int = Field(description="本页请求上限")
    approvals: list[dict[str, Any]] = Field(description="审批记录行（倒序）")


class ApprovalsStatsOut(BaseModel):
    """GET /api/ai/approvals/stats 响应（来源：端点字面量，store 侧全量 GROUP BY）。"""

    success: bool = Field(description="固定 true")
    pending: int = Field(description="待审批数")
    approved: int = Field(description="已批准未执行数")
    execution_pending: int = Field(description="执行中补偿态数（通道故障暂存）")
    executing: int = Field(description="执行中数")
    rejected: int = Field(description="已拒绝数")
    executed: int = Field(description="已执行数")
    failed: int = Field(description="执行失败数")
    expired: int = Field(description="已过期数")
    total: int = Field(description="全状态总数")


class ApprovalEnvelopeOut(BaseModel):
    """GET /api/ai/approvals/{approval_id} 响应（来源：端点字面量）。"""

    success: bool = Field(description="固定 true（404 分支走 HTTPException）")
    approval: dict[str, Any] = Field(description="审批记录行")


class ApprovalActionOut(BaseModel):
    """POST approve/execute/reject 响应（来源：各端点多分支字面量并集）。

    success 分支无 error/needs_retry；business-reject 分支 needs_retry=False；
    channel-failed 分支 needs_retry 按终态上报（F-067）。
    """

    success: bool = Field(description="动作是否成功")
    error: str | None = Field(default=None, description="脱敏错误文案；成功为 null")
    approval: dict[str, Any] | None = Field(default=None, description="动作后的审批记录行")
    result: dict[str, Any] | None = Field(
        default=None, description="HFT 执行回显；reject 等分支缺省"
    )
    rating_recorded: int | None = Field(
        default=None, description="已记录的 rating（1-5）；未给为 null"
    )
    needs_retry: bool | None = Field(default=None, description="可重试标记（仅 approve/execute）")


class PreAuthRulesListOut(BaseModel):
    """GET /api/ai/approvals/pre-auth/rules 响应（来源：端点字面量）。"""

    success: bool = Field(description="固定 true")
    rules: list[dict[str, Any]] = Field(description="预授权规则行（含过期）")


class PreAuthRuleEnvelopeOut(BaseModel):
    """POST /api/ai/approvals/pre-auth/rules 响应（来源：端点字面量）。"""

    success: bool = Field(description="固定 true（校验失败走 400）")
    rule: dict[str, Any] = Field(description="落库后的规则行")


class PreAuthDeleteOut(BaseModel):
    """DELETE /api/ai/approvals/pre-auth/rules/{rule_id} 响应（来源：端点字面量）。"""

    success: bool = Field(description="是否实际删除")


@approvals_router.get("", response_model=ApprovalsListOut)
async def list_approvals(
    status: str | None = Query(
        None, description="pending/approved/rejected/executed/failed/expired"
    ),
    tool_name: str | None = Query(None),
    limit: int = Query(100, ge=1, le=500),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """列出审批记录 (默认所有状态, 倒序)."""
    queue = _get_queue()
    items = queue.list(status=status, tool_name=tool_name, limit=limit)
    return {
        "success": True,
        "total": len(items),
        "limit": limit,
        "approvals": [r.to_dict() for r in items],
    }


@approvals_router.get("/stats", response_model=ApprovalsStatsOut)
async def approvals_stats(user: User = Depends(get_current_user)) -> dict[str, Any]:
    queue = _get_queue()
    # R-011: 不再用 queue.list(limit=500) 计数 (超 500 条截断, 角标/通知失真);
    # 走 store 侧全量 GROUP BY.
    counts = queue.count_by_status()
    return {
        "success": True,
        "pending": counts.get("pending", 0),
        "approved": counts.get("approved", 0),
        "execution_pending": counts.get("execution_pending", 0),
        "executing": counts.get("executing", 0),
        "rejected": counts.get("rejected", 0),
        "executed": counts.get("executed", 0),
        "failed": counts.get("failed", 0),
        "expired": counts.get("expired", 0),
        "total": sum(counts.values()),
    }


@approvals_router.get("/{approval_id}", response_model=ApprovalEnvelopeOut)
async def get_approval(
    approval_id: str,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    queue = _get_queue()
    rec = queue.get(approval_id)
    if rec is None:
        raise HTTPException(status_code=404, detail="approval_not_found")
    return {"success": True, "approval": rec.to_dict()}


# ──────────────────────────────────────────────────────────────────
# POST 批准 / 拒绝
# ──────────────────────────────────────────────────────────────────


@approvals_router.post("/{approval_id}/approve", response_model=ApprovalActionOut)
async def approve_approval(
    approval_id: str,
    payload: dict[str, Any] | None = None,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    """批准 + 立即执行真实工具.

    Notes
    -----
    走 ``require_admin``: 仅管理员可审批; trader 看不到这个按钮.
    Phase 2 可拆细 RBAC (例如 fund manager 也可批准本基金的限额变更).
    """
    queue = _get_queue()
    note = (payload or {}).get("note")
    rating = _extract_rating(payload)
    # R-001: 用 CAS 结果区分「本次完成 pending→approved 迁移」与「幂等重入」;
    # 重入(已被并发请求决策)不得再次走执行通道、不得再写 ai_approval_approve 审计.
    rec, changed = queue.approve_cas(approval_id, approver=user.username, note=note)
    if rec is None:
        raise HTTPException(status_code=404, detail="approval_not_found")
    if not changed:
        return {
            "success": False,
            "error": f"unexpected_status: {rec.status}",
            "approval": rec.to_dict(),
        }
    # 批准已落库; 执行转发 HFT (本进程空 registry 不可直调)
    try:
        result = await _execute_approved_via_hft(
            approval_id,
            caller_role=getattr(user, "role", None) or "admin",
        )
    except Exception as e:
        logger.exception("approve_approval: execute_approved 异常 (id=%s)", approval_id)
        # D-04: 收敛原文; fallback 保留 "execution_failed: " 前缀以不破坏
        # XA-014 的 startswith 通道故障分类。
        result = {
            "success": False,
            "error": public_error_text(
                f"execution_failed: {e}", "execution_failed: internal error"
            ),
        }

    exec_ok = bool(result.get("success", False))
    write_audit_log(
        "ai_approval_approve",
        {
            "approval_id": approval_id,
            "tool_name": rec.tool_name,
            "approver": user.username,
            "result_success": exec_ok,
            "rating": rating,
        },
    )
    approval_now = queue.get(approval_id)
    if not exec_ok:
        err = str(result.get("error", "unknown"))
        # XA-014 (2026-08-16): 区分「工具层业务拒单」与「执行通道故障」——
        # 业务拒单 (dry-run 未接线 / rbac_denied / 业务校验失败) 时记录已由
        # gate mark_executed 落 failed, 误标 execution_pending 会引导重试
        # (重试必撞 unexpected_status 死环) 且污染通道故障审计。
        channel_failed = err.startswith("invoke_error:") or err.startswith("execution_failed:")
        if not channel_failed:
            return {
                "success": False,
                # D-04: err 可能含 HFT/通道原文, 生产收敛 (分类已在其上完成)。
                "error": public_error_text(
                    f"execution_failed: {err}", "execution_failed: internal error"
                ),
                "approval": (approval_now or rec).to_dict() if (approval_now or rec) else None,
                "result": result,
                "rating_recorded": rating,
                "needs_retry": False,
            }
        # 补偿态: 勿裸滞留 approved —— 迁到 execution_pending 并打 critical 审计
        stuck = queue.mark_execution_channel_failed(approval_id, error=err)
        final_rec = stuck or approval_now
        # F-067 (2026-08-16): needs_retry 只对可重试状态成立。
        # HFT invoke_error 会把记录落到 failed 终态 (mark_executed(fail)),
        # 此时 mark_execution_channel_failed 的 approved→execution_pending CAS
        # 必然失败, 记录保持 failed; 而 /execute 只接受 approved/execution_pending
        # → 旧实现恒返 needs_retry=True 是死路误导。按终态如实上报。
        retryable = final_rec is not None and final_rec.status == "execution_pending"
        write_audit_log(
            "ai_approval_execution_channel_failed",
            {
                "approval_id": approval_id,
                "tool_name": rec.tool_name,
                "approver": user.username,
                "error": err,
                "status": final_rec.status if final_rec else "unknown",
            },
        )
        return {
            "success": False,
            # D-04: 同上, 生产收敛; 分类与补偿已在上方按原文完成。
            "error": public_error_text(
                f"execution_failed: {err}", "execution_failed: internal error"
            ),
            "approval": final_rec.to_dict() if final_rec else None,
            "result": result,
            "rating_recorded": rating,
            "needs_retry": retryable,
        }
    return {
        "success": True,
        "approval": approval_now.to_dict() if approval_now else None,
        "result": result,
        "rating_recorded": rating,
    }


@approvals_router.post("/{approval_id}/execute", response_model=ApprovalActionOut)
async def retry_execute_approval(
    approval_id: str,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    """补偿重试: 仅 ``approved`` / ``execution_pending`` 可再走 HFT execute_approved."""
    queue = _get_queue()
    rec = queue.get(approval_id)
    if rec is None:
        raise HTTPException(status_code=404, detail="approval_not_found")
    if rec.status not in ("approved", "execution_pending"):
        return {
            "success": False,
            "error": f"unexpected_status: {rec.status}",
            "approval": rec.to_dict(),
        }
    try:
        result = await _execute_approved_via_hft(
            approval_id,
            caller_role=getattr(user, "role", None) or "admin",
        )
    except Exception as e:
        logger.exception("retry_execute_approval: 异常 id=%s", approval_id)
        # D-04: result 回显也收敛; fallback 保留前缀不破坏上方分类语义。
        result = {
            "success": False,
            "error": public_error_text(
                f"execution_failed: {e}", "execution_failed: internal error"
            ),
        }
    exec_ok = bool(result.get("success", False))
    write_audit_log(
        "ai_approval_retry_execute",
        {
            "approval_id": approval_id,
            "tool_name": rec.tool_name,
            "actor": user.username,
            "result_success": exec_ok,
            "error": None if exec_ok else result.get("error"),
        },
    )
    if not exec_ok and (queue.get(approval_id) or rec).status == "approved":
        queue.mark_execution_channel_failed(approval_id, error=str(result.get("error", "unknown")))
    approval_now = queue.get(approval_id)
    # D-03 (J4 切片6, 2026-10-25): needs_retry 复用 approve 端点的 F-067 终态判定
    # (见上方 :324-329 注释) —— 只对 execution_pending 成立。HFT invoke_error 把
    # 记录落 failed 终态时旧实现 ``not exec_ok`` 恒回 True，前端按提示重试必撞
    # unexpected_status 死路。执行成功 (status=executed) 与 failed 终态均如实
    # 上报 False。
    retryable = approval_now is not None and approval_now.status == "execution_pending"
    return {
        "success": exec_ok,
        # D-04: 生产收敛 result 内异常原文 (HFT 业务 result 原样透传不在本条范围)。
        "error": (
            None
            if exec_ok
            else public_error_text(
                f"execution_failed: {result.get('error', 'unknown')}",
                "execution_failed: internal error",
            )
        ),
        "approval": approval_now.to_dict() if approval_now else None,
        "result": result,
        "needs_retry": retryable,
    }


@approvals_router.post("/{approval_id}/reject", response_model=ApprovalActionOut)
async def reject_approval(
    approval_id: str,
    payload: dict[str, Any] | None = None,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    queue = _get_queue()
    note = (payload or {}).get("note")
    rating = _extract_rating(payload)
    rec = queue.reject(approval_id, approver=user.username, note=note)
    if rec is None:
        raise HTTPException(status_code=404, detail="approval_not_found")
    if rec.status != "rejected":
        return {
            "success": False,
            "error": f"unexpected_status: {rec.status}",
            "approval": rec.to_dict(),
        }
    write_audit_log(
        "ai_approval_reject",
        {
            "approval_id": approval_id,
            "tool_name": rec.tool_name,
            "approver": user.username,
            "note": note,
            "rating": rating,
        },
    )
    return {
        "success": True,
        "approval": rec.to_dict(),
        "rating_recorded": rating,
    }


@approvals_router.get("/pre-auth/rules", response_model=PreAuthRulesListOut)
async def list_pre_auth_rules(user: User = Depends(require_admin)) -> dict[str, Any]:
    from my_trader_pkg.ai_tools.batch_pre_auth import get_batch_pre_auth_store

    rules = get_batch_pre_auth_store().list(include_expired=True)
    return {"success": True, "rules": [r.to_dict() for r in rules]}


@approvals_router.post("/pre-auth/rules", response_model=PreAuthRuleEnvelopeOut)
async def create_pre_auth_rule(
    payload: dict[str, Any],
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    import time

    from my_trader_pkg.ai_tools.batch_pre_auth import (
        BatchPreAuthorizationRule,
        get_batch_pre_auth_store,
    )

    # F-058 修复 (2026-08-16): 预授权规则是「跳过人工审批」的放行通道,
    # 创建前必须强校验 —— 修复前 max_notional 缺省 0, 而 match 语义中
    # max_notional<=0 恒匹配 = 无限额放行; ttl 无上限可造长期规则;
    # side/tool_name 无白名单, typo 静默造死规则或错误放行。
    # (XA-041 让位: 本组发现的 ttl 钳制已由 F-058 的强校验覆盖且更严)
    _PREAUTH_MAX_TTL_MINUTES = 1440
    _PREAUTH_MAX_NOTE_LEN = 1000
    _PREAUTH_SIDE_WHITELIST = {"BUY", "SELL", "*"}

    ttl_raw = payload.get("ttl_minutes")
    if ttl_raw is None:
        ttl_min = 30.0
    elif isinstance(ttl_raw, bool):
        raise HTTPException(status_code=400, detail="ttl_minutes must be a number, got bool")
    else:
        try:
            ttl_min = float(ttl_raw)
        except (TypeError, ValueError, OverflowError):
            raise HTTPException(
                status_code=400, detail=f"ttl_minutes must be a number, got {ttl_raw!r}"
            ) from None
    if not math.isfinite(ttl_min) or not (0 < ttl_min <= _PREAUTH_MAX_TTL_MINUTES):
        raise HTTPException(
            status_code=400,
            detail=f"ttl_minutes must be in (0, {_PREAUTH_MAX_TTL_MINUTES}], got {ttl_min!r}",
        )

    max_raw = payload.get("max_notional")
    if max_raw is None:
        raise HTTPException(
            status_code=400,
            detail=(
                "max_notional is required and must be positive finite "
                "(缺省 0 在 match 语义中等价于无限额放行, 已禁止)"
            ),
        )
    if isinstance(max_raw, bool):
        raise HTTPException(status_code=400, detail="max_notional must be a number, got bool")
    try:
        max_notional = float(max_raw)
    except (TypeError, ValueError, OverflowError):
        raise HTTPException(
            status_code=400, detail=f"max_notional must be a number, got {max_raw!r}"
        ) from None
    if not math.isfinite(max_notional) or max_notional <= 0:
        raise HTTPException(
            status_code=400,
            detail=f"max_notional must be positive finite, got {max_notional!r}",
        )

    side = str(payload.get("side") or "*").strip().upper()
    if side not in _PREAUTH_SIDE_WHITELIST:
        raise HTTPException(
            status_code=400,
            detail=f"side must be one of {sorted(_PREAUTH_SIDE_WHITELIST)}, got {side!r}",
        )

    tool_name = str(payload.get("tool_name") or "").strip()
    if not tool_name or len(tool_name) > 64:
        raise HTTPException(status_code=400, detail="tool_name must be non-empty and <= 64 chars")

    instrument_id = str(payload.get("instrument_id") or "").strip()
    if len(instrument_id) > 32:
        raise HTTPException(status_code=400, detail="instrument_id too long (max 32)")

    # RULING-3 (2026-09-28 用户裁决实施): 可选账户维度 —— 空 = 全部账户
    # (单账户行为不变); 绑定具体账户后名义额只授权该账户。
    account_id = str(payload.get("account_id") or "").strip()
    if len(account_id) > 32:
        raise HTTPException(status_code=400, detail="account_id too long (max 32)")

    note = str(payload.get("note") or "")
    if len(note) > _PREAUTH_MAX_NOTE_LEN:
        raise HTTPException(status_code=400, detail=f"note too long (max {_PREAUTH_MAX_NOTE_LEN})")

    ttl_min = float(ttl_min)
    rule = BatchPreAuthorizationRule(
        id=str(payload.get("id") or ""),
        tool_name=tool_name,
        instrument_id=instrument_id,
        side=side,
        max_notional=max_notional,
        ttl_until_ns=time.time_ns() + int(ttl_min * 60 * 1_000_000_000),
        created_by=user.username,
        note=note,
        account_id=account_id,
    )
    stored = get_batch_pre_auth_store().add(rule)
    write_audit_log(
        "ai_batch_pre_auth_create",
        {"rule_id": stored.id, "actor": user.username, "tool": stored.tool_name},
    )
    return {"success": True, "rule": stored.to_dict()}


@approvals_router.delete("/pre-auth/rules/{rule_id}", response_model=PreAuthDeleteOut)
async def delete_pre_auth_rule(
    rule_id: str,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    from my_trader_pkg.ai_tools.batch_pre_auth import get_batch_pre_auth_store

    ok = get_batch_pre_auth_store().remove(rule_id)
    write_audit_log(
        "ai_batch_pre_auth_delete",
        {"rule_id": rule_id, "actor": user.username, "removed": ok},
    )
    return {"success": ok}


__all__ = ["approvals_router"]
