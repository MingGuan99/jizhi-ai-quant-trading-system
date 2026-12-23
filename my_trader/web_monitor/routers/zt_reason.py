"""股票池「涨停原因」列：批量读取 + 人工补充写入（2026-12-11）.

端点:
- ``GET    /api/intel/zt_reason``          → 批量按代码取 ``date`` 及之前最近一次涨停原因（登录即可）
- ``GET    /api/intel/zt_reason/history``  → 单只股票两源原始记录（编辑弹窗对照用，登录即可）
- ``PUT    /api/intel/zt_reason/manual``   → 写入/覆盖一条人工补充（admin）
- ``DELETE /api/intel/zt_reason/manual``   → 删除一条人工补充（admin）

读取口径唯一实现 = ``my_trader_pkg.intel.zt_reason_lookup``（池成分接口 ``/api/pools/members``
也复用它）；本 router 不写 SQL。

鉴权口径同 ``intel_st``：读 ``get_current_user``；写 ``require_admin``。非生产关鉴权匿名会话
按 admin 同权（``.trae/rules/web_auth_posture.md``），生产关鉴权匿名 = viewer → 403。
写入人取调用者身份（``user.username``），禁请求体自报；字段校验先于开库，非法请求不触库。
"""

from __future__ import annotations

import asyncio
import logging
from datetime import date
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel

from web_monitor.audit_log import write_audit_log
from web_monitor.auth import User, get_current_user, require_admin

logger = logging.getLogger(__name__)

zt_reason_router = APIRouter(tags=["intel"])

_PUBLIC_INTERNAL_ERROR = "internal error"
_CODES_MAX = 500


def attach_pool_zt_reasons(rows: list[dict[str, Any]], as_of: Any) -> str:
    """给池成分本页加「涨停原因」列（所有池共用 ``/api/pools/members``，口径唯一见
    ``intel.zt_reason_lookup``）；视图日 ``as_of`` 及之前最近一次涨停，PIT 不看之后。

    读失败只降级本列（行上 ``zt_reason`` 置 None、日志告警，返回 ``unavailable``），
    不影响池成分本身；响应体形状不变（只在成分行上加字段）。
    """
    from my_trader_pkg.intel.zt_reason_lookup import attach_zt_reasons
    from web_monitor.intel_state import guarded_intel_db_path

    try:
        attach_zt_reasons(rows, as_of, guarded_intel_db_path())
        return "ok"
    except Exception:
        logger.warning("pools/members: 涨停原因读取失败，本列降级", exc_info=True)
        for row in rows:
            row["zt_reason"] = None
        return "unavailable"


def _parse_day(raw: str) -> date:
    from my_trader_pkg.common.tz_utils import now_cn

    text = (raw or "").strip()
    if not text:
        return now_cn().date()
    try:
        return date.fromisoformat(text)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"日期格式应为 YYYY-MM-DD: {text!r}") from exc


def _db_path() -> Any:
    from web_monitor.intel_state import guarded_intel_db_path

    return guarded_intel_db_path()


class ZtReasonOut(BaseModel):
    date: str
    reason: str
    source: str
    high_days: str | None
    ths_reason: str | None
    note: str | None


class ZtReasonBatchOut(BaseModel):
    as_of: str
    reasons: dict[str, ZtReasonOut]


class ZtReasonHistoryOut(BaseModel):
    code: str
    as_of: str
    resolved: ZtReasonOut | None
    ths: list[dict[str, Any]]
    manual: list[dict[str, Any]]


class ManualBody(BaseModel):
    code: str
    biz_date: str
    reason: str
    note: str = ""
    #: 写入后按哪一天的视图回读（缺省 = 涨停日本身），供前端就地刷新该行。
    as_of: str = ""


class ManualWriteOut(BaseModel):
    success: bool
    code: str
    biz_date: str
    changed: bool
    resolved: ZtReasonOut | None


@zt_reason_router.get("/api/intel/zt_reason", response_model=ZtReasonBatchOut)
async def zt_reason_batch(
    codes: str = Query(default=""),
    date: str = Query(default=""),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """批量取涨停原因；``codes`` 逗号分隔（6 位或带交易所后缀），上限 500 只."""
    from my_trader_pkg.intel.zt_reason_lookup import lookup_zt_reasons

    as_of = _parse_day(date)
    wanted = [c.strip() for c in (codes or "").split(",") if c.strip()]
    if len(wanted) > _CODES_MAX:
        raise HTTPException(status_code=400, detail=f"codes 超过 {_CODES_MAX} 只")
    try:
        found = await asyncio.to_thread(lookup_zt_reasons, _db_path(), wanted, as_of)
    except Exception as exc:  # 库存在但读失败: 不伪装成「无涨停」
        logger.warning("涨停原因批量读取失败 (返回 500)", exc_info=True)
        raise HTTPException(status_code=500, detail=_PUBLIC_INTERNAL_ERROR) from exc
    return {"as_of": as_of.isoformat(), "reasons": found}


@zt_reason_router.get("/api/intel/zt_reason/history", response_model=ZtReasonHistoryOut)
async def zt_reason_history_view(
    code: str = Query(default=""),
    date: str = Query(default=""),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    from my_trader_pkg.intel.zt_reason_lookup import (
        lookup_zt_reasons,
        normalize_code6,
        zt_reason_history,
    )

    as_of = _parse_day(date)
    try:
        code6 = normalize_code6(code)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    db_path = _db_path()

    def _work() -> dict[str, Any]:
        hist = zt_reason_history(db_path, code6, as_of)
        resolved = lookup_zt_reasons(db_path, [code6], as_of).get(code6)
        return {"code": code6, "as_of": as_of.isoformat(), "resolved": resolved, **hist}

    try:
        return await asyncio.to_thread(_work)
    except Exception as exc:
        logger.warning("涨停原因历史读取失败 (返回 500)", exc_info=True)
        raise HTTPException(status_code=500, detail=_PUBLIC_INTERNAL_ERROR) from exc


def _write_worker(action: str, fields: dict[str, str], as_of: date) -> tuple[bool, Any]:
    """worker 线程内完成「开库→写→关库→回读」，不占事件循环（同 intel_st P2-41 口径）."""
    from my_trader_pkg.intel.store import IntelStore
    from my_trader_pkg.intel.zt_reason_lookup import (
        delete_manual,
        lookup_zt_reasons,
        upsert_manual,
    )
    from web_monitor.intel_state import guarded_intel_config

    cfg = guarded_intel_config()
    cfg.ensure_dirs()
    st = IntelStore(cfg.db_path)
    try:
        if action == "upsert":
            upsert_manual(st._conn, **fields)
            changed = True
        else:
            changed = delete_manual(st._conn, biz_date=fields["biz_date"], code=fields["code"])
    finally:
        st.close()
    resolved = lookup_zt_reasons(cfg.db_path, [fields["code"]], as_of).get(fields["code"])
    return changed, resolved


@zt_reason_router.put("/api/intel/zt_reason/manual", response_model=ManualWriteOut)
async def zt_reason_manual_upsert(
    body: ManualBody, user: User = Depends(require_admin)
) -> dict[str, Any]:
    """写入/覆盖一条人工补充（同一 ``(biz_date, code)`` 幂等覆盖），admin only."""
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.zt_reason_lookup import validate_manual

    try:
        day, code6, reason, note = validate_manual(body.biz_date, body.code, body.reason, body.note)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    as_of = _parse_day(body.as_of) if body.as_of.strip() else date.fromisoformat(day)
    fields = {
        "biz_date": day,
        "code": code6,
        "reason": reason,
        "note": note,
        "author": user.username,
        "updated_at": now_cn().isoformat(timespec="seconds"),
    }
    audit_args = {"code": code6, "biz_date": day, "reason": reason, "operator": user.username}
    try:
        changed, resolved = await asyncio.to_thread(_write_worker, "upsert", fields, as_of)
    except Exception as exc:
        logger.warning("涨停原因人工补充写入失败: %r", exc)
        write_audit_log("ZT_REASON_MANUAL_UPSERT", audit_args, success=False, error="write failed")
        raise HTTPException(status_code=500, detail=_PUBLIC_INTERNAL_ERROR) from exc
    write_audit_log("ZT_REASON_MANUAL_UPSERT", audit_args)
    return {
        "success": True,
        "code": code6,
        "biz_date": day,
        "changed": changed,
        "resolved": resolved,
    }


@zt_reason_router.delete("/api/intel/zt_reason/manual", response_model=ManualWriteOut)
async def zt_reason_manual_delete(
    code: str = Query(default=""),
    biz_date: str = Query(default=""),
    as_of: str = Query(default=""),
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    """删除一条人工补充（回落同花顺原始记录），admin only；不存在 → ``changed=false``."""
    from my_trader_pkg.intel.zt_reason_lookup import normalize_code6

    try:
        code6 = normalize_code6(code)
        day = date.fromisoformat(biz_date.strip()).isoformat()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"参数非法: {exc}") from exc
    view_day = _parse_day(as_of) if as_of.strip() else date.fromisoformat(day)
    audit_args = {"code": code6, "biz_date": day, "operator": user.username}
    try:
        changed, resolved = await asyncio.to_thread(
            _write_worker, "delete", {"code": code6, "biz_date": day}, view_day
        )
    except Exception as exc:
        logger.warning("涨停原因人工补充删除失败: %r", exc)
        write_audit_log("ZT_REASON_MANUAL_DELETE", audit_args, success=False, error="delete failed")
        raise HTTPException(status_code=500, detail=_PUBLIC_INTERNAL_ERROR) from exc
    write_audit_log("ZT_REASON_MANUAL_DELETE", audit_args)
    return {
        "success": True,
        "code": code6,
        "biz_date": day,
        "changed": changed,
        "resolved": resolved,
    }
