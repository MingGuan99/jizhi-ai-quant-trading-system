"""特殊委托类型 —— 国债逆回购 / 新股申购 / 简单条件单 / 隔夜预埋单 / 盘后固定价格交易.

自 ``extras.py`` 第二刀拆出（P2-17 大文件拆分第二批, 2026-10-24; 原段位于
``extras.py`` 2166-2867 行）; 除本文件头与已登记的函数级缝导入行外逐字平移.
唯一消费入口是 ``web_monitor.routers.extras`` 薄壳的位置化 re-export（名称在壳内
原位绑定, 路由经共用 ``extras_router`` 载体按原注册位置挂载）, 外部禁止直连本模块.

缝约定: 同 ``extras_algo`` —— ``get_bridge`` / ``write_audit_log`` /
``_validate_json_body`` 一律函数级从壳导入, 禁止模块级导入壳（回环）.
``_INSTRUMENT_ID_RE`` 权威定义在 ``extras_algo``（原 ``extras.py`` L130）, 本模块
模块级自其导入（单向依赖, 无回环）; ``normalize_algo_display_qty`` 原位于本段
（原 2638-2662 行）, 因 ``algo_create`` 为其主要消费方已随算法订单域迁入
``extras_algo``, 经壳 re-export 兼容导入面不变.
"""

from __future__ import annotations

import logging
import math
import re as _re
from datetime import datetime
from typing import Any

from fastapi import Depends, HTTPException, Request
from my_trader_pkg.ipc import messages as ipc_msgs
from web_monitor.public_error import internal_http
from web_monitor.schemas import ConditionalSimpleListOut

try:
    from ..auth import User, get_current_user, require_admin
    from ..ipc_bridge import COMMAND_TIMEOUT_SEC
    from .extras_algo import _INSTRUMENT_ID_RE
    from .extras_router import extras_router
except ImportError:
    from web_monitor.auth import User, get_current_user, require_admin
    from web_monitor.ipc_bridge import COMMAND_TIMEOUT_SEC
    from web_monitor.routers.extras_algo import _INSTRUMENT_ID_RE
    from web_monitor.routers.extras_router import extras_router

logger = logging.getLogger(__name__)


@extras_router.post(
    "/api/reverse-repo/auto",
    summary="国债逆回购自动投资",
    response_model=dict[str, Any],
)
async def reverse_repo_auto(req: Request, user: User = Depends(require_admin)) -> dict[str, Any]:
    """自动将账户闲置资金投入国债逆回购，选择当前最优利率品种。

    Body 可选字段：
      - ``reserve_amount``: 保留金额（不参与逆回购的资金量），默认 0
    """
    from web_monitor.routers.extras import _validate_json_body, get_bridge, write_audit_log

    # W-3 (2026-09-15): 裸 req.json() 坏 JSON/非 dict → 500; 统一走 L-30 helper → 400
    body = await _validate_json_body(req, endpoint_name="/api/reverse-repo/auto")
    reserve_amount = body.get("reserve_amount")
    payload: dict[str, Any] = {}
    if reserve_amount is not None:
        try:
            payload["reserve_amount"] = float(reserve_amount)
        except (ValueError, TypeError, OverflowError) as e:
            raise HTTPException(status_code=400, detail=f"Invalid reserve_amount: {e}") from e
        if payload["reserve_amount"] < 0 or not math.isfinite(payload["reserve_amount"]):
            raise HTTPException(status_code=400, detail="reserve_amount must be >= 0 and finite")

    bridge = get_bridge()
    if bridge is None:
        # E-01 (J4 batch4a 2026-10-20): 真金写路径失败分支补审计（同 after_hours
        # 切片5 B4b-02 口径），事后可追溯尝试行为。
        write_audit_log(
            "REVERSE_REPO_AUTO",
            {"operator": user.username, "reserve_amount": reserve_amount},
            success=False,
            error="IPC bridge not initialized",
        )
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")
    try:
        ack = await bridge.send_command(
            ipc_msgs.CMD_REVERSE_REPO_AUTO, payload, timeout=COMMAND_TIMEOUT_SEC
        )
    except Exception as e:
        write_audit_log(
            "REVERSE_REPO_AUTO",
            {"operator": user.username, "reserve_amount": reserve_amount},
            success=False,
            error=f"engine_unavailable: {e}",
        )
        raise internal_http(503, "engine_unavailable", e, logger) from e
    if not ack.get("success"):
        _err = str(ack.get("error") or "reverse repo auto failed")
        write_audit_log(
            "REVERSE_REPO_AUTO",
            {"operator": user.username, "reserve_amount": reserve_amount},
            success=False,
            error=_err,
        )
        raise HTTPException(status_code=400, detail=_err)
    write_audit_log(
        "REVERSE_REPO_AUTO", {"operator": user.username, "reserve_amount": reserve_amount}
    )
    return ack


@extras_router.get(
    "/api/reverse-repo/best-rate",
    summary="查询国债逆回购最优利率",
    response_model=dict[str, Any],
)
async def reverse_repo_best_rate(
    term: int | None = None,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """查询当前国债逆回购市场最优利率。

    Query params:
      - ``term``: 期限天数（1/2/3/4/7/14/28/91/182），默认查 1 天期
    """
    from web_monitor.routers.extras import get_bridge

    payload: dict[str, Any] = {}
    if term is not None:
        if term not in (1, 2, 3, 4, 7, 14, 28, 91, 182):
            raise HTTPException(
                status_code=400,
                detail=f"Invalid term: {term}, must be one of 1/2/3/4/7/14/28/91/182",
            )
        payload["term"] = term

    bridge = get_bridge()
    if bridge is None:
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")
    try:
        ack = await bridge.send_command(
            ipc_msgs.CMD_REVERSE_REPO_BEST_RATE, payload, timeout=COMMAND_TIMEOUT_SEC
        )
    except Exception as e:
        raise internal_http(503, "engine_unavailable", e, logger) from e
    if not ack.get("success"):
        raise HTTPException(status_code=400, detail=ack.get("error") or "best rate query failed")
    return ack


# ═══════════════════════════════════════════════════════════════
# 新股申购
# ═══════════════════════════════════════════════════════════════


@extras_router.post("/api/ipo/subscribe", summary="新股申购", response_model=dict[str, Any])
async def ipo_subscribe(req: Request, user: User = Depends(require_admin)) -> dict[str, Any]:
    """申购指定新股。

    Body 必填字段：
      - ``instrument_id``: 新股代码，如 "787001.SH"
    Body 可选字段：
      - ``quantity``: 申购数量（股），不填则使用默认额度
    """
    from web_monitor.routers.extras import _validate_json_body, get_bridge, write_audit_log

    # W-3 (2026-09-15): 裸 req.json() 坏 JSON/非 dict → 500; 统一走 L-30 helper → 400
    body = await _validate_json_body(req, endpoint_name="/api/ipo/subscribe")
    instrument_id = str(body.get("instrument_id") or "").strip()
    if not instrument_id:
        raise HTTPException(status_code=400, detail="instrument_id required")
    if len(instrument_id) > 40 or not all(c.isalnum() or c in ".-_" for c in instrument_id):
        raise HTTPException(
            status_code=400, detail=f"Invalid instrument_id format: {instrument_id!r}"
        )
    payload: dict[str, Any] = {"instrument_id": instrument_id}
    if body.get("quantity") is not None:
        # P3 修复 (2026-08-16): bool 是 int 子类, int(True)=1 静默逃逸;
        # 另加超上限护栏 (A 股新股申购顶格远低于此值).
        raw_qty = body["quantity"]
        if isinstance(raw_qty, bool):
            raise HTTPException(status_code=400, detail="quantity must be an integer, got bool")
        try:
            quantity = int(raw_qty)
        except (ValueError, TypeError, OverflowError) as e:
            raise HTTPException(status_code=400, detail=f"Invalid quantity: {e}") from e
        if quantity <= 0:
            raise HTTPException(status_code=400, detail="quantity must be > 0")
        if quantity > 10_000_000:
            raise HTTPException(status_code=400, detail="quantity too large (max 10,000,000)")
        payload["quantity"] = quantity

    bridge = get_bridge()
    if bridge is None:
        # E-01 (J4 batch4a 2026-10-20): 同逆回购 —— 失败分支补审计。
        write_audit_log(
            "IPO_SUBSCRIBE",
            {"instrument_id": instrument_id, "operator": user.username},
            success=False,
            error="IPC bridge not initialized",
        )
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")
    try:
        ack = await bridge.send_command(
            ipc_msgs.CMD_IPO_SUBSCRIBE, payload, timeout=COMMAND_TIMEOUT_SEC
        )
    except Exception as e:
        write_audit_log(
            "IPO_SUBSCRIBE",
            {"instrument_id": instrument_id, "operator": user.username},
            success=False,
            error=f"engine_unavailable: {e}",
        )
        raise internal_http(503, "engine_unavailable", e, logger) from e
    if not ack.get("success"):
        _err = str(ack.get("error") or "IPO subscribe failed")
        write_audit_log(
            "IPO_SUBSCRIBE",
            {"instrument_id": instrument_id, "operator": user.username},
            success=False,
            error=_err,
        )
        raise HTTPException(status_code=400, detail=_err)
    write_audit_log("IPO_SUBSCRIBE", {"instrument_id": instrument_id, "operator": user.username})
    return ack


@extras_router.get(
    "/api/ipo/available",
    summary="查询可申购新股列表",
    response_model=dict[str, Any],
)
async def ipo_available(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """查询当前可申购的新股列表。"""
    from web_monitor.routers.extras import get_bridge

    bridge = get_bridge()
    if bridge is None:
        # E-02 (J4 batch4a 2026-10-20): 引擎离线/查询异常与「确实没有可申购
        # 新股」同形伪空表, 运维申购核对前会误判; 改 success=False + 固定文案
        # (原文只进日志), 前端 IpoView 已显式按 success===false 不写入列表。
        return {"success": False, "error": "引擎未连接或查询失败，可申购新股列表暂不可用"}
    try:
        ack = await bridge.send_command(ipc_msgs.CMD_IPO_LIST, {}, timeout=COMMAND_TIMEOUT_SEC)
        return ack
    except Exception as e:
        logger.warning(f"CMD_IPO_LIST: {e}")
        return {"success": False, "error": "引擎未连接或查询失败，可申购新股列表暂不可用"}


# 条件单（简单条件单 · R11 ⚖B-5/B-8 恢复精简 UI 的 web 薄桥）
#
# 背景：简/高级条件单的 web 路由曾随「AI 原生」改造移除，前端 UI 一并撤下。
# R11 裁决 ⚖B-5/B-8=b ⇒ 恢复**精简 UI**（条件单价量/时间/涨跌幅触发）；本条即该 UI 的
# **薄桥**：只做参数收口后转发既有 IPC 命令 CMD_SIMPLE_CONDITIONAL_*，引擎侧
# ConditionalService 与触发求值链路**完全复用**，不新增第二条条件单路径。
#
# ⚖B-5b：trigger_type 支持 PCT_ABOVE / PCT_BELOW（「较昨收涨/跌 X% 触发」）——
# 百分比 → 绝对价的换算在**引擎侧**（conditional_order_handler）创建时一次完成，
# 昨收缓存缺失/陈旧由引擎 fail-closed 拒建；本层只透传 trigger_pct。
# ═══════════════════════════════════════════════════════════════

_SIMPLE_CONDITIONAL_TRIGGER_TYPES = frozenset(
    {"PRICE_ABOVE", "PRICE_BELOW", "TIME_AT", "PCT_ABOVE", "PCT_BELOW"}
)
_PCT_TRIGGER_TYPES = frozenset({"PCT_ABOVE", "PCT_BELOW"})
# E-07（J4 batch4a 2026-10-20）: 价格触发与 PCT 同族的必填闸 —— 旧实现只在
# 提供 trigger_price 时校验、缺失时静默透传引擎，与 docstring「价格触发必填」
# 自相矛盾（PCT_*/TIME_AT 均有显式检查，唯独 PRICE_ABOVE/PRICE_BELOW 缺）。
_PRICE_TRIGGER_TYPES = frozenset({"PRICE_ABOVE", "PRICE_BELOW"})


# response_model 用宽松 dict：本端点直接透出引擎 ack（``svc.create`` 的 ``_ok``），
# 其键集**动态** —— 恒有 ``success``/``id``/``data``，并按分支附加 ``shadow`` /
# ``replayed``（幂等重放命中）等备注键。用固定字段模型会把这些备注键静默丢弃，
# 改变既有响应形状。声明 ``dict[str, Any]`` 仍把该端点纳入 OpenAPI 契约面。
@extras_router.post(
    "/api/conditional/simple", summary="创建简单条件单", response_model=dict[str, Any]
)
async def conditional_create_simple(
    req: Request, user: User = Depends(require_admin)
) -> dict[str, Any]:
    """创建简单条件单（价格 / 时间 / 涨跌幅 % 触发）。

    Body:
      - ``instrument_id``（必填，如 ``600000.SH``）
      - ``trigger_type``：``PRICE_ABOVE`` / ``PRICE_BELOW`` / ``TIME_AT`` /
        ``PCT_ABOVE`` / ``PCT_BELOW``
      - ``trigger_price``：价格触发必填（正有限数）
      - ``trigger_pct``：涨跌幅触发必填（正有限数，单位 %，基准=昨收）
      - ``trigger_time``：``TIME_AT`` 必填（ISO 8601）
      - ``side``：``BUY`` / ``SELL``；``quantity``：正整数
      - ``action``：``LIMIT_ORDER`` / ``MARKET_ORDER``；``price``：限价单必填
      -     ``expire_at``（可选，ISO 8601）、``strategy_id`` / ``notes``（可选）
    """
    from web_monitor.routers.extras import _validate_json_body, get_bridge, write_audit_log

    # 校验文案一律用中文：web_monitor 出口有 DetailLocalizationMiddleware，纯英文
    # detail 会被兜底成通用「操作失败…」并丢到 detail_raw —— 校验类报错必须让客户
    # 一眼看懂「哪个字段不对」，故此处直写中文（含中文的 detail 原样透传）。
    body = await _validate_json_body(req, endpoint_name="/api/conditional/simple")
    instrument_id = str(body.get("instrument_id") or "").strip()
    if not instrument_id or not _INSTRUMENT_ID_RE.match(instrument_id):
        raise HTTPException(
            status_code=400,
            detail=f"证券代码格式不正确：{instrument_id!r}（应形如 600000.SH）",
        )
    trigger_type = str(body.get("trigger_type") or "").upper()
    if trigger_type not in _SIMPLE_CONDITIONAL_TRIGGER_TYPES:
        raise HTTPException(
            status_code=400,
            detail=(
                "触发类型须为 PRICE_ABOVE / PRICE_BELOW / TIME_AT / PCT_ABOVE / PCT_BELOW 之一"
            ),
        )
    side = str(body.get("side") or "BUY").upper()
    if side not in ("BUY", "SELL"):
        raise HTTPException(status_code=400, detail="买卖方向须为 BUY 或 SELL")
    # D6（申报数量契约差集审计 2026-09-28）：拒 bool/小数 —— 旧 int() 把
    # 3.9 静默截断为 3 继续创建条件单（意图漂移）。
    try:
        quantity = parse_body_positive_int_quantity(body.get("quantity") or 0)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=f"数量不合法：{e}") from e
    action = str(body.get("action") or "LIMIT_ORDER").upper()
    if action not in ("LIMIT_ORDER", "MARKET_ORDER"):
        raise HTTPException(status_code=400, detail="委托类型须为 LIMIT_ORDER 或 MARKET_ORDER")

    payload: dict[str, Any] = {
        "instrument_id": instrument_id,
        "trigger_type": trigger_type,
        "side": side,
        "quantity": quantity,
        "action": action,
    }
    if body.get("trigger_price") is not None:
        try:
            payload["trigger_price"] = float(body["trigger_price"])
        except (ValueError, TypeError) as e:
            raise HTTPException(status_code=400, detail=f"触发价不合法：{e}") from e
        if payload["trigger_price"] <= 0 or not math.isfinite(payload["trigger_price"]):
            raise HTTPException(status_code=400, detail="触发价须为正的有限数")
    if body.get("trigger_pct") is not None:
        try:
            payload["trigger_pct"] = float(body["trigger_pct"])
        except (ValueError, TypeError) as e:
            raise HTTPException(status_code=400, detail=f"涨跌幅不合法：{e}") from e
        if payload["trigger_pct"] <= 0 or not math.isfinite(payload["trigger_pct"]):
            raise HTTPException(status_code=400, detail="涨跌幅须为正的有限数（单位 %）")
    if trigger_type in _PCT_TRIGGER_TYPES and "trigger_pct" not in payload:
        raise HTTPException(
            status_code=400,
            detail="涨跌幅触发（PCT_ABOVE / PCT_BELOW）必须提供 trigger_pct（基准为昨收）",
        )
    if trigger_type in _PRICE_TRIGGER_TYPES and "trigger_price" not in payload:
        raise HTTPException(
            status_code=400,
            detail="价格触发（PRICE_ABOVE / PRICE_BELOW）必须提供 trigger_price",
        )
    if trigger_type == "TIME_AT" and not body.get("trigger_time"):
        raise HTTPException(status_code=400, detail="时间触发（TIME_AT）必须提供 trigger_time")
    if body.get("trigger_time"):
        try:
            datetime.fromisoformat(str(body["trigger_time"]))
        except (ValueError, TypeError) as e:
            raise HTTPException(
                status_code=400, detail="触发时间格式不正确（须为 ISO 8601）"
            ) from e
        payload["trigger_time"] = str(body["trigger_time"])
    if body.get("price") is not None:
        try:
            payload["price"] = float(body["price"])
        except (ValueError, TypeError) as e:
            raise HTTPException(status_code=400, detail=f"限价不合法：{e}") from e
        if payload["price"] <= 0 or not math.isfinite(payload["price"]):
            raise HTTPException(status_code=400, detail="限价须为正的有限数")
    if body.get("strategy_id"):
        payload["strategy_id"] = str(body["strategy_id"])
    if body.get("expire_at"):
        try:
            datetime.fromisoformat(str(body["expire_at"]))
        except (ValueError, TypeError) as e:
            raise HTTPException(
                status_code=400, detail="失效时间格式不正确（须为 ISO 8601）"
            ) from e
        payload["expire_at"] = str(body["expire_at"])
    if body.get("notes"):
        payload["notes"] = str(body["notes"])

    bridge = get_bridge()
    if bridge is None:
        # E-01 (J4 batch4a 2026-10-20): 条件单建/撤同族 —— 失败分支补审计。
        write_audit_log(
            "COND_SIMPLE_CREATE",
            {
                "instrument_id": instrument_id,
                "trigger_type": trigger_type,
                "operator": user.username,
            },
            success=False,
            error="IPC bridge not initialized",
        )
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")
    try:
        ack = await bridge.send_command(
            ipc_msgs.CMD_SIMPLE_CONDITIONAL_CREATE, payload, timeout=COMMAND_TIMEOUT_SEC
        )
    except Exception as e:
        write_audit_log(
            "COND_SIMPLE_CREATE",
            {
                "instrument_id": instrument_id,
                "trigger_type": trigger_type,
                "operator": user.username,
            },
            success=False,
            error=f"engine_unavailable: {e}",
        )
        raise internal_http(503, "engine_unavailable", e, logger) from e
    if not ack.get("success"):
        # 引擎侧拒建（含 ⚖B-5b 昨收缓存陈旧 fail-closed 文案）原样透出为 400 detail。
        _err = str(ack.get("error") or "create failed")
        write_audit_log(
            "COND_SIMPLE_CREATE",
            {
                "instrument_id": instrument_id,
                "trigger_type": trigger_type,
                "operator": user.username,
            },
            success=False,
            error=_err,
        )
        raise HTTPException(status_code=400, detail=_err)
    write_audit_log(
        "COND_SIMPLE_CREATE",
        {"instrument_id": instrument_id, "trigger_type": trigger_type, "operator": user.username},
    )
    return ack


# response_model 用宽松 dict：与 create 同族 —— 本端点是引擎 ack 的**薄桥**，ack 形状
# 由 IPC handler（``on_simple_conditional_cancel``）决定。成功时它构造
# ``{success, cancelled}``，但测试替身证明上游可能回**最小 ack**（仅 ``{"success": True}``）；
# 用严格字段模型会在这种 ack 上抛 ResponseValidationError（500），反而扩大了契约面。
# 声明 ``dict[str, Any]`` 仍把该端点纳入 OpenAPI 契约面。
@extras_router.post(
    "/api/conditional/simple/cancel", summary="取消简单条件单", response_model=dict[str, Any]
)
async def conditional_simple_cancel(
    req: Request, user: User = Depends(require_admin)
) -> dict[str, Any]:
    """按 id 取消简单条件单。"""
    from web_monitor.routers.extras import _validate_json_body, get_bridge, write_audit_log

    body = await _validate_json_body(req, endpoint_name="/api/conditional/simple/cancel")
    order_id = str(body.get("order_id") or "").strip()
    if not order_id:
        raise HTTPException(status_code=400, detail="order_id required")
    if len(order_id) > 64 or not all(c.isalnum() or c in ".-_" for c in order_id):
        raise HTTPException(status_code=400, detail=f"Invalid order_id format: {order_id!r}")
    bridge = get_bridge()
    if bridge is None:
        # E-01 (J4 batch4a 2026-10-20): 取消失败同样留痕。
        write_audit_log(
            "COND_SIMPLE_CANCEL",
            {"order_id": order_id, "operator": user.username},
            success=False,
            error="IPC bridge not initialized",
        )
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")
    try:
        ack = await bridge.send_command(
            ipc_msgs.CMD_SIMPLE_CONDITIONAL_CANCEL,
            {"order_id": order_id},
            timeout=COMMAND_TIMEOUT_SEC,
        )
    except Exception as e:
        write_audit_log(
            "COND_SIMPLE_CANCEL",
            {"order_id": order_id, "operator": user.username},
            success=False,
            error=f"engine_unavailable: {e}",
        )
        raise internal_http(503, "engine_unavailable", e, logger) from e
    if not ack.get("success"):
        _err = str(ack.get("error") or "cancel failed")
        write_audit_log(
            "COND_SIMPLE_CANCEL",
            {"order_id": order_id, "operator": user.username},
            success=False,
            error=_err,
        )
        raise HTTPException(status_code=400, detail=_err)
    write_audit_log("COND_SIMPLE_CANCEL", {"order_id": order_id, "operator": user.username})
    return ack


@extras_router.get(
    "/api/conditional/simple",
    summary="查询简单条件单列表",
    response_model=ConditionalSimpleListOut,
)
async def conditional_simple_list(
    instrument_id: str | None = None,
    status: str | None = None,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """查询简单条件单列表（可选按标的 / 状态过滤）。引擎未达时 ``success=False``
    + 固定文案（E-02：不与「确实没有条件单」的空表同形）。"""
    from web_monitor.routers.extras import get_bridge

    payload: dict[str, Any] = {}
    if instrument_id:
        payload["instrument_id"] = instrument_id
    if status:
        payload["status"] = status
    bridge = get_bridge()
    if bridge is not None:
        try:
            ack = await bridge.send_command(
                ipc_msgs.CMD_SIMPLE_CONDITIONAL_LIST, payload, timeout=COMMAND_TIMEOUT_SEC
            )
            return ack
        except Exception as e:
            logger.warning(f"CMD_SIMPLE_CONDITIONAL_LIST: {e}")
    # E-02 (J4 batch4a 2026-10-20): 引擎离线/查询异常与「确实没有条件单」同形
    # 伪空表, 运维撤单核对前会误判为空; 改 success=False + 固定文案 (原文只进
    # 日志), 对齐既有 ConditionalSimpleListErr 判别联合分支与 R11-B-4「查不到
    # ≠无事件」口径。
    return {"success": False, "error": "引擎未连接或查询失败，条件单列表暂不可用"}


# ═══════════════════════════════════════════════════════════════
# 隔夜预埋单
# ═══════════════════════════════════════════════════════════════


@extras_router.get(
    "/api/overnight/orders",
    summary="查询隔夜预埋单列表",
    response_model=dict[str, Any],
)
async def overnight_list(
    status: str | None = None,
    trade_date: str | None = None,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    from web_monitor.routers.extras import get_bridge

    payload: dict[str, Any] = {}
    if status:
        payload["status"] = status
    if trade_date:
        payload["trade_date"] = trade_date
    bridge = get_bridge()
    if bridge is not None:
        try:
            ack = await bridge.send_command(
                ipc_msgs.CMD_OVERNIGHT_LIST, payload, timeout=COMMAND_TIMEOUT_SEC
            )
            return ack
        except Exception as e:
            logger.warning(f"CMD_OVERNIGHT_LIST: {e}")
    # E-02 (J4 batch4a 2026-10-20): 同条件单列表 —— 离线不伪空表。
    return {"success": False, "error": "引擎未连接或查询失败，隔夜预埋单列表暂不可用"}


@extras_router.post("/api/overnight/place", summary="创建隔夜预埋单", response_model=dict[str, Any])
async def overnight_place(req: Request, user: User = Depends(require_admin)) -> dict[str, Any]:
    from web_monitor.routers.extras import _validate_json_body, get_bridge, write_audit_log

    # W-3 (2026-09-15): 裸 req.json() 坏 JSON/非 dict → 500; 统一走 L-30 helper → 400
    body = await _validate_json_body(req, endpoint_name="/api/overnight/place")
    instrument_id = str(body.get("instrument_id") or "").strip()
    side = str(body.get("side") or "").upper()
    if not instrument_id or side not in ("BUY", "SELL"):
        raise HTTPException(status_code=400, detail="instrument_id and side(BUY/SELL) required")
    if not _INSTRUMENT_ID_RE.match(instrument_id):
        raise HTTPException(
            status_code=400, detail=f"Invalid instrument_id format: {instrument_id!r}"
        )
    # 与 algo/modify_order 同款防御 (2026-08-08 巡检收尾): int() 对分数 float
    # (3.9) 静默截断为 3 悄悄改小委托数量; bool 是 int 子类 True→1 静默逃逸。
    raw_qty = body.get("quantity")
    if isinstance(raw_qty, bool):
        raise HTTPException(status_code=400, detail="quantity must be an integer, got bool")
    try:
        qty_f = float(raw_qty or 0)
    except (ValueError, TypeError, OverflowError) as e:
        raise HTTPException(
            status_code=400, detail=f"quantity must be an integer, got {raw_qty!r}"
        ) from e
    if not qty_f.is_integer():
        raise HTTPException(status_code=400, detail=f"quantity must be an integer, got {raw_qty!r}")
    quantity = int(qty_f)
    if quantity <= 0:
        raise HTTPException(status_code=400, detail="quantity must be > 0")
    payload: dict[str, Any] = {
        "instrument_id": instrument_id,
        "side": side,
        "quantity": quantity,
    }
    order_type = str(body.get("order_type") or "LIMIT").upper()
    if order_type not in ("LIMIT", "MARKET"):
        raise HTTPException(status_code=400, detail="order_type must be LIMIT or MARKET")
    payload["order_type"] = order_type
    if body.get("price") is not None:
        try:
            payload["price"] = float(body["price"])
        except (ValueError, TypeError, OverflowError) as e:
            raise HTTPException(status_code=400, detail=f"Invalid price: {e}") from e
        if payload["price"] <= 0 or not math.isfinite(payload["price"]):
            raise HTTPException(status_code=400, detail="price must be positive and finite")
    bridge = get_bridge()
    if bridge is None:
        # E-01 (J4 batch4a 2026-10-20): 隔夜预埋单建/撤同族 —— 失败分支补审计。
        write_audit_log(
            "OVERNIGHT_PLACE",
            {
                "instrument_id": instrument_id,
                "side": side,
                "quantity": quantity,
                "operator": user.username,
            },
            success=False,
            error="IPC bridge not initialized",
        )
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")
    try:
        ack = await bridge.send_command(
            ipc_msgs.CMD_OVERNIGHT_PLACE, payload, timeout=COMMAND_TIMEOUT_SEC
        )
    except Exception as e:
        write_audit_log(
            "OVERNIGHT_PLACE",
            {
                "instrument_id": instrument_id,
                "side": side,
                "quantity": quantity,
                "operator": user.username,
            },
            success=False,
            error=f"engine_unavailable: {e}",
        )
        raise internal_http(503, "engine_unavailable", e, logger) from e
    if not ack.get("success"):
        _err = str(ack.get("error") or "overnight place failed")
        write_audit_log(
            "OVERNIGHT_PLACE",
            {
                "instrument_id": instrument_id,
                "side": side,
                "quantity": quantity,
                "operator": user.username,
            },
            success=False,
            error=_err,
        )
        raise HTTPException(status_code=400, detail=_err)
    write_audit_log(
        "OVERNIGHT_PLACE",
        {
            "instrument_id": instrument_id,
            "side": side,
            "quantity": quantity,
            "operator": user.username,
        },
    )
    return ack


@extras_router.post(
    "/api/overnight/cancel", summary="取消隔夜预埋单", response_model=dict[str, Any]
)
async def overnight_cancel(req: Request, user: User = Depends(require_admin)) -> dict[str, Any]:
    from web_monitor.routers.extras import _validate_json_body, get_bridge, write_audit_log

    # W-3 (2026-09-15): 裸 req.json() 坏 JSON/非 dict → 500; 统一走 L-30 helper → 400
    body = await _validate_json_body(req, endpoint_name="/api/overnight/cancel")
    order_id = str(body.get("order_id") or "").strip()
    if not order_id:
        raise HTTPException(status_code=400, detail="order_id required")
    if len(order_id) > 64 or not all(c.isalnum() or c in ".-_" for c in order_id):
        raise HTTPException(status_code=400, detail=f"Invalid order_id format: {order_id!r}")
    bridge = get_bridge()
    if bridge is None:
        # E-01 (J4 batch4a 2026-10-20): 撤单失败留痕（同 place）。
        write_audit_log(
            "OVERNIGHT_CANCEL",
            {"order_id": order_id, "operator": user.username},
            success=False,
            error="IPC bridge not initialized",
        )
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")
    try:
        ack = await bridge.send_command(
            ipc_msgs.CMD_OVERNIGHT_CANCEL, {"order_id": order_id}, timeout=COMMAND_TIMEOUT_SEC
        )
    except Exception as e:
        write_audit_log(
            "OVERNIGHT_CANCEL",
            {"order_id": order_id, "operator": user.username},
            success=False,
            error=f"engine_unavailable: {e}",
        )
        raise internal_http(503, "engine_unavailable", e, logger) from e
    if not ack.get("success"):
        _err = str(ack.get("error") or "overnight cancel failed")
        write_audit_log(
            "OVERNIGHT_CANCEL",
            {"order_id": order_id, "operator": user.username},
            success=False,
            error=_err,
        )
        raise HTTPException(status_code=400, detail=_err)
    write_audit_log("OVERNIGHT_CANCEL", {"order_id": order_id, "operator": user.username})
    return ack


# ═══════════════════════════════════════════════════════════════
# 盘后固定价格交易（科创板/创业板 15:05-15:30）
# ═══════════════════════════════════════════════════════════════


# P2-17 第二刀注: normalize_algo_display_qty（原 2638-2662 行）已随算法订单域迁入
# extras_algo（algo_create 为其主要消费方）; 兼容导入面经壳 re-export 不变.


def parse_body_positive_int_quantity(value: Any, field: str = "quantity") -> int:
    """JSON body 数量字段解析（D6，申报数量契约差集审计 2026-09-28）.

    拒 bool / 带小数 float / 非法字符串 / 非正数 —— 旧 ``int(body.get(...))``
    会把 3.9 静默截断为 3。接受整值 float 与数字字符串（与便捷链
    ``_coerce_int_quantity`` 同口径）。
    """
    if isinstance(value, bool):
        raise ValueError(f"{field} must be an integer, got bool")
    try:
        qty_f = float(value)
    except (TypeError, ValueError, OverflowError) as e:
        raise ValueError(f"{field} must be an integer, got {value!r}") from e
    if not math.isfinite(qty_f):
        raise ValueError(f"{field} must be finite, got {value!r}")
    if qty_f <= 0:
        raise ValueError(f"{field} must > 0, got {value!r}")
    if not qty_f.is_integer():
        raise ValueError(f"{field} must be an integer, got {value!r}")
    return int(qty_f)


def _validate_after_hours_order(order: dict[str, Any]) -> dict[str, Any]:
    """盘后固定价格单笔校验 —— place/batch 共用的唯一权威校验 (F-061, 2026-08-16).

    修复前 batch 端点对 orders 零逐单校验、原样透传引擎, 与 place 端点的
    校验强度完全不对称; 抽公共函数后两端同口径。返回规范化 payload。
    """
    if not isinstance(order, dict):
        raise HTTPException(status_code=400, detail="each order must be an object")
    instrument_id = str(order.get("instrument_id") or "").strip()
    side = str(order.get("side") or "").upper()
    if not instrument_id or side not in ("BUY", "SELL"):
        raise HTTPException(status_code=400, detail="instrument_id and side(BUY/SELL) required")
    if not _INSTRUMENT_ID_RE.match(instrument_id):
        raise HTTPException(
            status_code=400, detail=f"Invalid instrument_id format: {instrument_id!r}"
        )
    # 与 overnight_place 同款防御 (2026-08-08 巡检收尾): 拒绝 bool / 分数静默截断。
    raw_qty = order.get("quantity")
    if isinstance(raw_qty, bool):
        raise HTTPException(status_code=400, detail="quantity must be an integer, got bool")
    try:
        qty_f = float(raw_qty or 0)
    except (ValueError, TypeError, OverflowError) as e:
        raise HTTPException(
            status_code=400, detail=f"quantity must be an integer, got {raw_qty!r}"
        ) from e
    if not qty_f.is_integer():
        raise HTTPException(status_code=400, detail=f"quantity must be an integer, got {raw_qty!r}")
    quantity = int(qty_f)
    if quantity <= 0:
        raise HTTPException(status_code=400, detail="quantity must be a positive integer")
    # BUG-J2-6R 入口口径同步 (J 组审计 2026-08-17): 科创板盘后单不低于 200 股、
    # 超过部分可 1 股递增（250 股合法）；创业板为 100 股整数倍。
    # D5（申报数量契约差集审计 2026-09-28）：科创资格委托唯一权威
    # is_sse_star_instrument（688+689 同口径）—— 旧手写 "688" 前缀把 689 存托
    # 凭证误落 %100 分支（250 被拒 / 100 被放行）。
    # D4（2026-09-28）：盘后收盘定价单笔申报上限 ≤1,000,000。
    # 口径权威 = after_hours_trading.AfterHoursTradingManager.submit_order，
    # 此处为入口快拒，Engine 侧 Manager 兜底终审。
    from my_trader_pkg.adapters.common.a_share_market_rules import (
        is_sse_star_instrument,
        max_submit_qty,
    )

    if is_sse_star_instrument(instrument_id):
        if quantity < 200:
            raise HTTPException(
                status_code=400,
                detail=f"quantity {quantity} below KCB after-hours minimum 200 shares ({instrument_id})",
            )
        _after_hours_cap = max_submit_qty(instrument_id, "after_hours")
        if _after_hours_cap is not None and quantity > _after_hours_cap:
            raise HTTPException(
                status_code=400,
                detail=(
                    f"quantity {quantity} above KCB after-hours maximum "
                    f"{_after_hours_cap} shares ({instrument_id})"
                ),
            )
    elif quantity % 100 != 0:
        raise HTTPException(status_code=400, detail="quantity must be positive and multiple of 100")
    payload: dict[str, Any] = {
        "instrument_id": instrument_id,
        "side": side,
        "quantity": quantity,
    }
    price = order.get("price")
    if price is not None:
        try:
            payload["price"] = float(price)
        except (ValueError, TypeError, OverflowError) as e:
            raise HTTPException(status_code=400, detail=f"Invalid price: {e}") from e
        if payload["price"] <= 0 or not math.isfinite(payload["price"]):
            raise HTTPException(
                status_code=400, detail=f"price must be positive and finite, got {payload['price']}"
            )
    return payload


@extras_router.post(
    "/api/after_hours/place", summary="盘后固定价格下单", response_model=dict[str, Any]
)
async def after_hours_place(req: Request, user: User = Depends(require_admin)) -> dict[str, Any]:
    """提交科创板/创业板盘后固定价格委托（15:05-15:30）。

    Body 必填字段：
      - ``instrument_id``: 标的代码（仅 688xxx.SH / 30xxxx.SZ 支持）
      - ``side``: BUY / SELL
      - ``quantity``: 数量（科创板 ≥200 股、超过部分可 1 股递增；创业板 100 整数倍）
    Body 可选字段：
      - ``price``: 委托价（不填默认收盘价）
    """
    from web_monitor.routers.extras import _validate_json_body, get_bridge, write_audit_log

    # W-3 (2026-09-15): 裸 req.json() 坏 JSON/非 dict → 500; 统一走 L-30 helper → 400
    body = await _validate_json_body(req, endpoint_name="/api/after_hours/place")
    payload = _validate_after_hours_order(body)
    # AHT-01 (24h 审计): 多账户路由 —— body account_id 优先, 缺省回退
    # X-Account-Id 头 (前端 authHeaders() 每请求携带), 格式校验与
    # CMD_SUBMIT_ORDER 同款; Engine 侧按账户精确路由, 未知账户 fail-closed.
    account_id = str(body.get("account_id") or "").strip()
    if not account_id:
        header_account = (req.headers.get("X-Account-Id") or "").strip()
        if header_account:
            if not _re.match(r"^[A-Za-z0-9_\-.]{1,64}$", header_account):
                raise HTTPException(status_code=400, detail="X-Account-Id header format invalid")
            account_id = header_account
    if account_id:
        payload["account_id"] = account_id

    bridge = get_bridge()
    if bridge is None:
        # J4 切片5 B4b-02 (2026-10-24): 盘后委托是真金下单路径, 桥缺失/超时/
        # 引擎拒绝三个失败分支旧实现静默返回, 事后无法追溯尝试下单行为; 补
        # success=False 审计后再抛 HTTPException。
        write_audit_log(
            "AFTER_HOURS_PLACE",
            {"instrument_id": payload["instrument_id"], "operator": user.username},
            success=False,
            error="IPC bridge not initialized",
        )
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")
    try:
        ack = await bridge.send_command(
            ipc_msgs.CMD_AFTER_HOURS_PLACE, payload, timeout=COMMAND_TIMEOUT_SEC
        )
    except Exception as e:
        write_audit_log(
            "AFTER_HOURS_PLACE",
            {"instrument_id": payload["instrument_id"], "operator": user.username},
            success=False,
            error=f"engine_unavailable: {e}",
        )
        raise internal_http(503, "engine_unavailable", e, logger) from e
    if not ack.get("success"):
        _err = str(ack.get("error") or "after_hours place failed")
        write_audit_log(
            "AFTER_HOURS_PLACE",
            {"instrument_id": payload["instrument_id"], "operator": user.username},
            success=False,
            error=_err,
        )
        raise HTTPException(status_code=400, detail=_err)
    write_audit_log(
        "AFTER_HOURS_PLACE",
        {
            "instrument_id": payload["instrument_id"],
            "side": payload["side"],
            "quantity": payload["quantity"],
            "operator": user.username,
        },
    )
    return ack


@extras_router.post(
    "/api/after_hours/batch",
    summary="盘后固定价格批量下单",
    response_model=dict[str, Any],
)
async def after_hours_batch(req: Request, user: User = Depends(require_admin)) -> dict[str, Any]:
    """批量提交盘后固定价格委托。

    Body 字段：
      - ``orders``: list[{instrument_id, side, quantity, price?}]
    """
    from web_monitor.routers.extras import _validate_json_body, get_bridge, write_audit_log

    # W-3 (2026-09-15): 裸 req.json() 坏 JSON/非 dict → 500; 统一走 L-30 helper → 400
    body = await _validate_json_body(req, endpoint_name="/api/after_hours/batch")
    orders = body.get("orders")
    if not isinstance(orders, list) or not orders:
        raise HTTPException(status_code=400, detail="orders (non-empty list) required")
    if len(orders) > 200:
        raise HTTPException(status_code=400, detail="orders too many (max 200)")

    # F-061 修复 (2026-08-16): 逐单走 place 同款校验, 修复前整批原样透传引擎.
    normalized_orders = [_validate_after_hours_order(o) for o in orders]
    # AHT-01 (24h 审计): 批量同款多账户路由 (body account_id 优先, 缺省回退
    # X-Account-Id 头, 格式校验与 CMD_SUBMIT_ORDER 同款).
    account_id = str(body.get("account_id") or "").strip()
    if not account_id:
        header_account = (req.headers.get("X-Account-Id") or "").strip()
        if header_account:
            if not _re.match(r"^[A-Za-z0-9_\-.]{1,64}$", header_account):
                raise HTTPException(status_code=400, detail="X-Account-Id header format invalid")
            account_id = header_account
    batch_payload: dict[str, Any] = {"orders": normalized_orders}
    if account_id:
        batch_payload["account_id"] = account_id

    bridge = get_bridge()
    if bridge is None:
        # J4 切片5 B4b-02 (2026-10-24): batch 同 place, 失败分支补审计。
        write_audit_log(
            "AFTER_HOURS_BATCH",
            {"count": len(normalized_orders), "operator": user.username},
            success=False,
            error="IPC bridge not initialized",
        )
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")
    try:
        ack = await bridge.send_command(
            ipc_msgs.CMD_AFTER_HOURS_BATCH,
            batch_payload,
            timeout=COMMAND_TIMEOUT_SEC,
        )
    except Exception as e:
        write_audit_log(
            "AFTER_HOURS_BATCH",
            {"count": len(normalized_orders), "operator": user.username},
            success=False,
            error=f"engine_unavailable: {e}",
        )
        raise internal_http(503, "engine_unavailable", e, logger) from e
    if not ack.get("success"):
        _err = str(ack.get("error") or "after_hours batch failed")
        write_audit_log(
            "AFTER_HOURS_BATCH",
            {"count": len(normalized_orders), "operator": user.username},
            success=False,
            error=_err,
        )
        raise HTTPException(status_code=400, detail=_err)
    write_audit_log(
        "AFTER_HOURS_BATCH",
        {
            "count": len(normalized_orders),
            "operator": user.username,
            "instruments": [o["instrument_id"] for o in normalized_orders],
        },
    )
    return ack
