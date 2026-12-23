"""股票池成员人工复核写路由（2026-12-15）。

单独成模块（不把写端点塞进已达行数阈的 pools.py），路由仍挂在既有
``pools_router`` 上；由 ``web_monitor.routers`` 包导入完成注册。
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from fastapi import Depends, HTTPException, Request

from web_monitor.audit_log import write_audit_log
from web_monitor.auth import User, require_admin
from web_monitor.routers.pools import pools_router

logger = logging.getLogger("web_monitor.routers.pools")


@pools_router.post("/api/pools/member/review", response_model=dict[str, Any])
async def pools_member_review(
    req: Request,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    """记录一条股票池成员人工复核（研究治理留痕，admin）。

    只结清该成员在研究视图上的「待复核」提示，**不改** 准入/部署/执行资格，
    也不回写任何池产物或既有二签记录。``scope`` 是成员当前复核版本指纹：
    与服务端重读成员的指纹不一致（池已更新）时返回 409，要求刷新后重评。
    """
    from my_trader_pkg.intel.pools_ui import PoolUiError, load_current_members
    from my_trader_pkg.intel.pools_ui_review import (
        PoolReviewError,
        record_review,
        validate_review,
    )
    from web_monitor.routers.backtest_common import _validate_json_body

    body = await _validate_json_body(
        req,
        {
            "pool": (str, True, None),
            "code": (str, True, None),
            "decision": (str, True, None),
            "reason": (str, True, None),
            "scope": (str, True, None),
        },
        endpoint_name="/api/pools/member/review",
    )
    try:
        fields = validate_review(
            pool_id=body["pool"],
            code=body["code"],
            decision=body["decision"],
            reason=body["reason"],
            scope=body["scope"],
            author=user.username,
        )
    except PoolReviewError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    pool_id = fields["pool_id"]
    code = fields["code"]
    scope = fields["scope"]
    audit_args = {
        "pool": pool_id,
        "code": code,
        "decision": fields["decision"],
        "scope": scope,
        "reason": fields["reason"],
        "operator": user.username,
    }

    try:
        loaded = await asyncio.to_thread(load_current_members, pool_id)
    except PoolUiError as exc:
        from web_monitor.routers.pools import _http

        raise _http(exc) from exc
    members = loaded.get("members") or []
    member = next((row for row in members if str(row.get("code") or "") == code), None)
    if member is None:
        raise HTTPException(status_code=404, detail="当前池未找到该成员，请刷新后重试")
    pending = (
        bool(member.get("manual_review"))
        or bool(member.get("needs_review"))
        or bool((member.get("final") or {}).get("needs_review"))
    )
    if not pending:
        raise HTTPException(status_code=409, detail="该成员当前不在待复核状态")
    if str(member.get("review_scope") or "") != scope:
        raise HTTPException(status_code=409, detail="该成员数据已更新，请刷新后重新复核")

    def _write() -> dict[str, Any]:
        from my_trader_pkg.common.tz_utils import now_cn
        from my_trader_pkg.intel.store import IntelStore
        from web_monitor.intel_state import guarded_intel_config

        cfg = guarded_intel_config()
        cfg.ensure_dirs()
        store = IntelStore(cfg.db_path)
        try:
            return record_review(
                store._conn,
                pool_id=pool_id,
                biz_date=str(loaded.get("node", {}).get("biz_date") or ""),
                code=code,
                scope=scope,
                decision=fields["decision"],
                reason=fields["reason"],
                author=user.username,
                reviewed_at=now_cn().isoformat(timespec="seconds"),
            )
        finally:
            store.close()

    try:
        saved = await asyncio.to_thread(_write)
    except PoolReviewError as exc:
        write_audit_log("POOL_MEMBER_REVIEW", audit_args, success=False, error=str(exc))
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        logger.warning("股票池成员人工复核写入失败: %r", exc)
        write_audit_log(
            "POOL_MEMBER_REVIEW", audit_args, success=False, error=f"{type(exc).__name__}"
        )
        raise HTTPException(status_code=500, detail="人工复核写入失败，请稍后重试") from exc
    write_audit_log("POOL_MEMBER_REVIEW", audit_args)
    return {"ok": True, "changed": bool(saved.get("changed")), "review": saved}
