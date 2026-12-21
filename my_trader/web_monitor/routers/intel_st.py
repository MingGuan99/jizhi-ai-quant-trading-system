"""intel 短线 st 池假设状态机 API (2026-09-13, ADR 决议 B).

端点:
- ``GET  /api/intel/st/hypotheses``                          → 假设列表 (status 可过滤)
- ``GET  /api/intel/st/hypotheses/{hypothesis_id}/status-log`` → 人工判定台账 (审计面)
- ``POST /api/intel/st/hypotheses/{hypothesis_id}/status``    → 人工判定状态流转 (admin)

背景: st 假设状态机四态 ``active/falsified/realized/expired`` 的唯一写入口是
``IntelStore.st_hypothesis_set_status``, 但此前只有**机械调用方** (watch lapse →
``expired``、四闸 ``regulatory`` → ``falsified``)。已采纳的裁决建议 (D-2 · 建议 B)
把 ``logic_broken`` (题材证伪) 定为**人工/DSH 判定权**, 却无人工作落点 ——
本 router 即该落点。状态写入复用 store 唯一出口 (禁 router 内裸 SQL);
台账落 ``st_hypothesis_status_log`` (专用表, **不**混入 ``pool_admission_log`` ——
后者是准出登记语义)。

鉴权口径 (ADR 决议, 2026-09-13):
- 读 = ``Depends(get_current_user)`` (登录即可);
- 写 = ``Depends(require_admin)`` —— 与 ``ab_live`` / ``backtest_deploy`` 同款。
  非生产关鉴权 (``MT_WEB_REQUIRE_AUTH=false``) 匿名会话按 admin 同权
  (2026-08-24 用户裁决, 见 ``.trae/rules/web_auth_posture.md``), 故 DSH 本机可用;
  生产关鉴权匿名 = viewer 只读 → 403 (写操作不随开发便利放开)。
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel

from web_monitor.audit_log import write_audit_log

if TYPE_CHECKING:
    from my_trader_pkg.intel.store import IntelStore
from web_monitor.auth import User, get_current_user, require_admin

logger = logging.getLogger(__name__)

intel_st_router = APIRouter(tags=["intel"])

# 内部错误对外脱敏 (原文含路径/库结构; 细节靠服务端日志) —— 同 pools.py 口径
_PUBLIC_INTERNAL_ERROR = "internal error"


def _open_store() -> IntelStore:
    """打开 intel 库短命连接（**仅 POST 写路径**；GET 已改只读入口，P2-38；口径同 ``intel_themes._open_store``: 缺目录先建).

    落点经 ``web_monitor.intel_state`` 共享守卫解析：runtime 模式下缺键/错根
    fail-closed，避免 ``ensure_dirs()`` 把代码树第二份 ``data/intel`` 建出来
    （2026-10-15 双写事故：读侧此前会变成写侧）。
    """
    from my_trader_pkg.intel.store import IntelStore
    from web_monitor.intel_state import guarded_intel_config

    cfg = guarded_intel_config()
    cfg.ensure_dirs()  # 数据目录缺失时建目录 (干净环境/测试环境首请求)
    return IntelStore(cfg.db_path)


def _set_st_hypothesis_status_worker(
    hypothesis_id: str, status: str, operator: str, reason: str
) -> dict[str, Any] | None:
    """worker 线程内完成「打开连接→写状态+台账→关闭」（P2-41 / B8-01）.

    旧实现在 async handler 内同步构造 IntelStore：构造期 WAL + ensure_schema +
    多个 _migrate_* 会拿 BEGIN IMMEDIATE 写锁（busy_timeout=30s），锁等待/慢构造
    直接阻塞 Web 事件循环（D-01 同型实测 1,298ms，最坏等满 30s）。这里把连接生命周期
    整体留在 to_thread 内，事件循环只 await 结果；失败时连接仍在 finally 关闭。
    """
    st = _open_store()
    try:
        return st.st_hypothesis_set_status_and_log(
            hypothesis_id, status, operator=operator, reason=reason
        )
    finally:
        st.close()


class HypothesisStatusBody(BaseModel):
    """人工判定请求体 (字段缺失/非对象由 FastAPI 返 422)."""

    status: str
    reason: str


# 响应模型 (2026-09-13 L3 轮): 三条端点此前零形状契约 (``dict[str, Any]``),
# 字段可静默增删改 —— 前端消费方无 schema 可依。形状对齐 ``intel_themes`` 兄弟
# router 口径 (精确 pydantic 模型, 非宽松 dict): 字段名/可空性 = 表 DDL 直译
# (``st_hypotheses`` / ``st_hypothesis_status_log``), catalysts/falsify 是
# store 读面已解析的 JSON 列表。
class HypothesisRow(BaseModel):
    hypothesis_id: str
    code: str
    thesis: str
    catalysts: list
    falsify: list
    play_type: str
    t2_mid: float | None
    t1_premium: float | None
    stop_ref: float | None
    created_at: str
    status: str


class HypothesesOut(BaseModel):
    hypotheses: list[HypothesisRow]


class StatusLogRow(BaseModel):
    id: int
    hypothesis_id: str
    from_status: str
    to_status: str
    operator: str
    reason: str
    decided_at: str


class StatusLogOut(BaseModel):
    """台账读面。``status_log`` 恒为列表 (库**不存在** → 空列表, 非 404;
    库存在但读取失败 → 500 脱敏, 见 ``intel_st_hypothesis_status_log``)。"""

    status_log: list[StatusLogRow]


class StatusUpdateOut(BaseModel):
    """流转结果。幂等 (同态重复提交) 时 ``log_id``/``decided_at`` 为 null。"""

    success: bool
    hypothesis_id: str
    from_status: str
    status: str
    changed: bool
    log_id: int | None
    decided_at: str | None


@intel_st_router.get("/api/intel/st/hypotheses", response_model=HypothesesOut)
async def intel_st_hypotheses(
    status: str = "", user: User = Depends(get_current_user)
) -> dict[str, Any]:
    """st 逻辑假设列表 (唯一 list 读面 ``st_hypotheses_rows`` 直出).

    ``status`` 非空时按四态过滤; 非受控枚举值 → 400 (防「拼错静默空列表」).
    库**不存在** → 空列表不炸 (同 intel themes 只读端点惯例); 但库存在而读取
    抛错 (IO/损坏/SQL) 时不再吞成 200 空列表 → 500 脱敏, 由前端区分
    「确无台账」与「读取失败」, 细节只进 server 端 warning 日志 (审计 S-3)。
    """
    from my_trader_pkg.intel.store import ST_HYPOTHESIS_STATUSES, read_st_hypotheses_rows
    from web_monitor.intel_state import guarded_intel_db_path

    if status and status not in ST_HYPOTHESIS_STATUSES:
        raise HTTPException(
            status_code=400,
            detail=f"invalid status: {status!r} (allowed {list(ST_HYPOTHESIS_STATUSES)})",
        )
    db_path = guarded_intel_db_path()
    if not db_path.is_file():
        return {"hypotheses": []}
    try:
        rows = await asyncio.to_thread(read_st_hypotheses_rows, db_path, status=status or None)
    except Exception as exc:  # 库存在但读取失败: fail-closed, 不再伪装成空台账
        logger.warning("st 假设列表读取失败 (返回 500)", exc_info=True)
        raise HTTPException(status_code=500, detail=_PUBLIC_INTERNAL_ERROR) from exc
    return {"hypotheses": rows}


@intel_st_router.get(
    "/api/intel/st/hypotheses/{hypothesis_id}/status-log", response_model=StatusLogOut
)
async def intel_st_hypothesis_status_log(
    hypothesis_id: str, user: User = Depends(get_current_user)
) -> dict[str, Any]:
    """假设状态变更台账 (审计面; 按假设回放流转链, 只增不改).

    库**不存在** → 空列表 (同列表端点惯例); 库存在但读取抛错 (IO/损坏/SQL)
    → 500 脱敏, 不把「读取失败」伪装成「无台账」(审计 S-3)。
    """
    from my_trader_pkg.intel.store import read_st_hypothesis_status_log_rows
    from web_monitor.intel_state import guarded_intel_db_path

    db_path = guarded_intel_db_path()
    if not db_path.is_file():
        return {"status_log": []}
    try:
        rows = await asyncio.to_thread(read_st_hypothesis_status_log_rows, db_path, hypothesis_id)
    except Exception as exc:  # 库存在但读取失败: fail-closed, 不再伪装成空台账
        logger.warning("st 假设台账读取失败 (返回 500)", exc_info=True)
        raise HTTPException(status_code=500, detail=_PUBLIC_INTERNAL_ERROR) from exc
    return {"status_log": rows}


@intel_st_router.post(
    "/api/intel/st/hypotheses/{hypothesis_id}/status", response_model=StatusUpdateOut
)
async def intel_st_hypothesis_set_status(
    hypothesis_id: str,
    body: HypothesisStatusBody,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    """人工判定状态流转 (D-2 人工判定权) + 台账留痕, admin only.

    边界:
    - 400: ``status`` 非四态受控枚举 / ``reason`` 空 (判定理由是审计要件);
    - 404: 目标假设不存在 —— 状态与台账**均未写**;
    - 200: ``changed=true`` 已流转 (台账 +1 行) / ``changed=false`` 幂等 (同状态
      重复提交不报错、不写重复台账, 防空转灌水);
    - operator 取**调用者身份** (``user.username``), 禁请求体自报。
    """
    from my_trader_pkg.intel.store import ST_HYPOTHESIS_STATUSES

    status = body.status
    reason = str(body.reason or "").strip()
    if status not in ST_HYPOTHESIS_STATUSES:
        raise HTTPException(
            status_code=400,
            detail=f"invalid status: {status!r} (allowed {list(ST_HYPOTHESIS_STATUSES)})",
        )
    if not reason:
        raise HTTPException(status_code=400, detail="reason is required (判定理由必填)")
    operator = user.username
    audit_args = {
        "hypothesis_id": hypothesis_id,
        "status": status,
        "reason": reason,
        "operator": operator,
    }
    try:
        # P2-41 (B8-01): open+写+close 整体卸载到工作线程，写锁等待不再占事件循环。
        result = await asyncio.to_thread(
            _set_st_hypothesis_status_worker,
            hypothesis_id,
            status,
            operator,
            reason,
        )
        if result is None:
            write_audit_log(
                "ST_HYPOTHESIS_STATUS_UPDATE",
                audit_args,
                success=False,
                error="hypothesis not found",
            )
            raise HTTPException(status_code=404, detail=f"假设不存在: {hypothesis_id}")
        write_audit_log("ST_HYPOTHESIS_STATUS_UPDATE", audit_args)
        return {
            "success": True,
            "hypothesis_id": hypothesis_id,
            "from_status": result["from_status"],
            "status": result["to_status"],
            "changed": result["changed"],
            "log_id": result["log_id"],
            "decided_at": result["decided_at"],
        }
    except HTTPException:
        raise
    except Exception as exc:
        logger.warning("st 假设状态流转失败: %r", exc)
        write_audit_log("ST_HYPOTHESIS_STATUS_UPDATE", audit_args, success=False, error=str(exc))
        raise HTTPException(status_code=500, detail=_PUBLIC_INTERNAL_ERROR) from exc


__all__ = ["intel_st_router"]
