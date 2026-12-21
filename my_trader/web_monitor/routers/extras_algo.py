"""算法订单与改单 —— 列表 / 模板 / 创建 / 暂停恢复停止 + Modify-in-place 改单端点.

自 ``extras.py`` 第二刀拆出（P2-17 大文件拆分第二批, 2026-10-24; 原算法订单段位于
``extras.py`` 130-170 / 259-644 行, ``normalize_algo_display_qty`` 原 2638-2662 行）;
除本文件头与已登记的函数级缝导入行外逐字平移. 唯一消费入口是
``web_monitor.routers.extras`` 薄壳的位置化 re-export（名称在壳内原位绑定, 路由经共用
``extras_router`` 载体按原注册位置挂载）, 外部禁止直连本模块.

缝约定: 测试面大量经 ``extras.<name>`` 做 monkeypatch（``get_bridge`` /
``write_audit_log`` / ``_validate_json_body``）。凡属缝符号, 本模块内调用点一律写成
函数级 ``from web_monitor.routers.extras import <缝>`` —— 调用时取壳属性现值, 补丁可见,
禁止裸名调用（补丁不可见）, 禁止模块级导入壳（回环）. ``_algo_orders`` /
``_algo_orders_lock`` 经壳 re-export 持有同一对象: ``ipc_bridge._ingest_algo`` 跨模块
经 ``_extras._algo_orders`` 写入、审计测试经 ``extras_mod._algo_orders`` 读取,
dict / Lock 引用共享天然可见, 无需缝化.
"""

from __future__ import annotations

import asyncio
import logging
import math
import re as _re
import time
import uuid
from typing import Any

from fastapi import Depends, HTTPException, Request
from pydantic import BaseModel
from my_trader_pkg.engine.persistence import AlgoOrderRepo
from my_trader_pkg.ipc import messages as ipc_msgs
from web_monitor.public_error import internal_http

try:
    from ..auth import User, get_current_user, require_admin
    from ..ipc_bridge import COMMAND_TIMEOUT_SEC
    from .backtest_common import _trim_lru_with_db
    from .extras_router import extras_router
except ImportError:
    from web_monitor.auth import User, get_current_user, require_admin
    from web_monitor.ipc_bridge import COMMAND_TIMEOUT_SEC
    from web_monitor.routers.backtest_common import _trim_lru_with_db
    from web_monitor.routers.extras_router import extras_router

logger = logging.getLogger(__name__)
_INSTRUMENT_ID_RE = _re.compile(
    r"^[A-Za-z0-9_\-]{1,32}\.(SH|SZ|BJ|SSE|SZSE|BJE|CFFEX|DCE|SHFE|CZCE|GFEX)$"
)
# ═══════════════════════════════════════════════════════════════
# 算法订单（写穿到 SQLite ~/my_trader/data/hx_state.db；重启不丢）
# ═══════════════════════════════════════════════════════════════

_ALGO_ORDERS_MAX = 1000

# ── 响应模型（response_model_debt 清偿 2026-10-26 Q18 批）────────────────────


class AlgoOrderListOut(BaseModel):
    """来源：GET /api/algo/orders。"""

    orders: list[dict[str, Any]]


class AlgoPresetListOut(BaseModel):
    """来源：GET /api/algo/presets。"""

    presets: list[dict[str, Any]]


class AlgoCreateOut(BaseModel):
    """来源：POST /api/algo/orders。"""

    id: str


class AlgoActionOut(BaseModel):
    """来源：POST /api/algo/orders/{algo_id}/{action}。"""

    id: str
    status: str


# POST /api/commands/modify_order 返回 engine ack 原文（success/error/result 动态键），
# 以 ``dict[str, Any]`` 声明，不做键过滤。

# 进程内存视图（启动时从 SQLite 重建）。每次 mutate 后必须 AlgoOrderRepo.upsert。
_algo_orders: dict[str, dict[str, Any]] = AlgoOrderRepo.load_all()
_algo_orders_lock = asyncio.Lock()


@extras_router.get("/api/algo/orders", response_model=AlgoOrderListOut)
async def algo_list(user: User = Depends(get_current_user)) -> dict[str, Any]:
    async with _algo_orders_lock:
        return {"orders": [dict(o) for o in _algo_orders.values()]}


@extras_router.get("/api/algo/presets", response_model=AlgoPresetListOut)
async def algo_presets_list(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """返回算法订单内置模板列表 (供前端"执行方式"下拉 / AI 工具发现)."""
    from my_trader_pkg.execution.algo_presets import list_presets

    return {"presets": [p.to_dict() for p in list_presets()]}


@extras_router.post("/api/algo/orders", response_model=AlgoCreateOut)
async def algo_create(req: Request, user: User = Depends(require_admin)) -> dict[str, Any]:
    from web_monitor.routers.extras import _validate_json_body, get_bridge, write_audit_log

    # L-30 修复 (2026-07-21): 走 wire schema helper.
    body = await _validate_json_body(req, endpoint_name="/api/algo/orders")
    symbol = str(body.get("symbol") or "").strip().upper()
    if not symbol or len(symbol) > 40 or not all(c.isalnum() or c in ".-_" for c in symbol):
        raise HTTPException(status_code=400, detail=f"Invalid symbol format: {symbol!r}")
    side = str(body.get("side") or "BUY").upper()
    if side not in {"BUY", "SELL"}:
        raise HTTPException(status_code=400, detail=f"Invalid side: {side}")
    # 与 modify_order 同款防御 (2026-08-08 巡检): 裸 int() 对 str/list/bool 抛
    # ValueError/TypeError 冒泡成 500; 非整数 float (3.9) 静默截断会悄悄改小
    # 委托总量。显式拒绝 bool, 分数, 不可转换类型。
    raw_total = body.get("total_qty")
    if isinstance(raw_total, bool):
        raise HTTPException(status_code=400, detail="total_qty must be an integer, got bool")
    try:
        total_qty_f = float(raw_total or 0)
    except (ValueError, TypeError, OverflowError) as e:
        raise HTTPException(
            status_code=400, detail=f"total_qty must be an integer, got {raw_total!r}"
        ) from e
    if not total_qty_f.is_integer():
        raise HTTPException(
            status_code=400, detail=f"total_qty must be an integer, got {raw_total!r}"
        )
    total_qty = int(total_qty_f)
    if total_qty <= 0:
        raise HTTPException(status_code=400, detail="total_qty must > 0")
    if total_qty > 1_000_000:
        raise HTTPException(status_code=400, detail="total_qty must <= 1,000,000")
    price_limit = body.get("price_limit")
    if price_limit is not None:
        try:
            price_limit = float(price_limit)
        except (ValueError, TypeError, OverflowError) as e:
            raise HTTPException(status_code=400, detail=f"Invalid price_limit: {e}") from e
        if price_limit <= 0 or not math.isfinite(price_limit):
            raise HTTPException(
                status_code=400,
                detail=f"price_limit must be positive and finite, got {price_limit}",
            )
    notes_raw = str(body.get("notes") or "")[:200]

    # 分两条路径: preset_id (语义模板) vs 显式 type
    preset_id = body.get("preset_id")
    if preset_id:
        from my_trader_pkg.execution.algo_presets import apply_preset, get_preset

        if get_preset(str(preset_id)) is None:
            raise HTTPException(status_code=400, detail=f"Unknown preset: {preset_id!r}")
        overrides: dict[str, Any] = {}
        for key in ("slices", "duration_sec", "display_qty"):
            if body.get(key) is None:
                continue
            if key == "display_qty":
                # D9 补全（2026-09-28 合并后独立审计）：preset 覆盖值此前走裸 int()
                # 且由 ``apply_preset`` 内 ``max(100, ...)`` 静默钳位 —— 显式传 10
                # 仍被抬到 100（与「显式 type」分支同型同端点缺陷），小数 1500.7
                # 也被静默截断。与显式 type 分支同走一个 helper，越界显式 400。
                try:
                    overrides[key] = normalize_algo_display_qty(body[key])
                except ValueError as exc:
                    raise HTTPException(status_code=400, detail=str(exc)) from exc
                continue
            try:
                overrides[key] = int(body[key])
            except (ValueError, TypeError, OverflowError) as exc:
                raise HTTPException(
                    status_code=400, detail=f"Invalid {key}: {body[key]!r}"
                ) from exc
        try:
            algo_dict = apply_preset(
                str(preset_id),
                symbol=symbol,
                side=side,
                total_qty=total_qty,
                price_limit=price_limit,
                notes=notes_raw,
                overrides=overrides,
            )
        except (KeyError, ValueError) as e:
            raise HTTPException(status_code=400, detail=str(e)) from e
        algo_type = algo_dict["type"]
        slices = max(2, min(1000, int(algo_dict["slices"])))
        duration_sec = max(60, min(86400, int(algo_dict["duration_sec"])))
        try:
            display_qty = normalize_algo_display_qty(algo_dict["display_qty"])
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e)) from e
        notes = algo_dict["notes"]
    else:
        algo_type = str(body.get("type", "TWAP")).upper()
        if algo_type not in ("TWAP", "VWAP", "ICEBERG", "POV"):
            raise HTTPException(status_code=400, detail=f"Invalid algo type: {algo_type}")
        # 裸 int() 对 "abc"/list/bool 冒泡 500 (2026-08-08 巡检) → 输入错误应 400。
        try:
            slices = max(2, min(1000, int(body.get("slices") or 10)))
            duration_sec = max(60, min(86400, int(body.get("duration_sec") or 1800)))
            try:
                # 缺省 display 按标的整手口径（科创 688/689 → 200，其余 100），
                # 与算法桥 lot 感知缺省同源 —— 修前缺省 100 会让科创 ICEBERG/POV
                # 在桥层 display 校验被拒（缺省体验断裂，盲审 CONCERN-1）。
                from my_trader_pkg.execution.xtquant_algo_bridge import xt_a_share_lot_size

                _display_default = max(100, xt_a_share_lot_size(symbol))
                # F6（第四批独立审计 2026-09-29）：旧写法
                # ``body.get("display_qty") or _display_default`` 对显式 falsy 值
                # （0 / False / ""）短路成默认值 —— 越界值本应 400 却被静默放行，
                # 抵消 D9/QC-C4 的收严；与同端点 preset 分支的 ``is None`` 守卫分叉。
                _raw_display = body.get("display_qty")
                display_qty = normalize_algo_display_qty(
                    _display_default if _raw_display is None else _raw_display
                )
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e)) from e
        except (ValueError, TypeError, OverflowError) as e:
            raise HTTPException(status_code=400, detail=f"Invalid algo param: {e}") from e
        notes = notes_raw

    algo_id = f"{algo_type}-{uuid.uuid4().hex[:10]}"
    now = time.time()
    record = {
        "id": algo_id,
        "type": algo_type,
        "symbol": symbol,
        "side": side,
        "total_qty": total_qty,
        "filled_qty": 0,
        "child_count": 0,
        "slices": slices,
        "duration_sec": duration_sec,
        "display_qty": display_qty,
        "price_limit": price_limit,
        "status": "RUNNING",
        "started_at": int(now * 1000),
        "ends_at": int((now + duration_sec) * 1000),
        "notes": notes,
    }
    if preset_id:
        record["preset_id"] = str(preset_id)

    # 让 Engine 接管：发命令到 IPC 桥
    bridge = get_bridge()
    # 生产环境必须由已连接的 Engine 确认算法执行能力；仅写本地内存/SQLite
    # 会让 UI 显示 RUNNING 而实际没有执行器，属于 capability 假绿。
    # 2026-09-24 口径收敛：原为「MT_ENV 直读 + 只认 prod/production 两名」，与
    # config.is_production（PRODUCTION_ENV_NAMES 五名）不一致 ⇒ MT_ENV=live/trading/real 的
    # 生产部署下「无 Engine ack 即建算法单」这条 capability 假绿防线会被绕过。
    # 缺省语义不变：二者在 MT_ENV 未设时均为「非生产」。
    from web_monitor.config import config as _cfg

    if bridge is None and _cfg.is_production:
        write_audit_log(
            "ALGO_CREATE",
            {
                "symbol": symbol,
                "type": algo_type,
                "operator": user.username,
                "error": "algorithm_capability_unavailable",
            },
            success=False,
        )
        raise HTTPException(status_code=503, detail="Algorithm execution capability unavailable")
    engine_ack = False
    if bridge is not None:
        try:
            ack = await bridge.send_command(
                ipc_msgs.CMD_ALGO_START,
                {"algo": record},
                timeout=COMMAND_TIMEOUT_SEC,
            )
            # F-060 修复 (2026-08-16): 修复前 send_command 不抛异常即置
            # engine_ack=True, 引擎业务拒绝 (ack.success=False, 如未装配算法
            # 执行器/风控拒绝) 时 Web 照样落库 RUNNING → 本地与引擎分叉。
            engine_ack = bool(isinstance(ack, dict) and ack.get("success", False))
        except Exception as e:
            logger.warning(f"CMD_ALGO_START 转发失败（Engine 可能未实现该命令）: {e}")
    else:
        logger.warning("CMD_ALGO_START: IPC bridge not available")

    if engine_ack or bridge is None:
        async with _algo_orders_lock:
            _algo_orders[algo_id] = record
            _trim_lru_with_db(_algo_orders, _ALGO_ORDERS_MAX, AlgoOrderRepo.delete)
        AlgoOrderRepo.upsert(record)
        write_audit_log(
            "ALGO_CREATE",
            {"id": algo_id, "type": algo_type, "symbol": symbol, "operator": user.username},
        )
    else:
        write_audit_log(
            "ALGO_CREATE",
            {
                "id": algo_id,
                "type": algo_type,
                "symbol": symbol,
                "operator": user.username,
                "error": "Engine unreachable or rejected",
            },
            # P3 修复 (2026-08-16): 机器可读 success 字段与 args 内容对齐
            success=False,
        )
        raise HTTPException(status_code=503, detail="Engine unreachable, algo order not created")
    return {"id": algo_id}


@extras_router.post("/api/algo/orders/{algo_id}/{action}", response_model=AlgoActionOut)
async def algo_action(
    algo_id: str, action: str, user: User = Depends(require_admin)
) -> dict[str, Any]:
    from web_monitor.routers.extras import get_bridge, write_audit_log

    if action not in {"pause", "resume", "stop"}:
        raise HTTPException(status_code=400, detail=f"Invalid action: {action}")
    if len(algo_id) > 64 or not all(c.isalnum() or c in ".-_" for c in algo_id):
        raise HTTPException(status_code=400, detail=f"Invalid algo_id format: {algo_id!r}")
    async with _algo_orders_lock:
        record = _algo_orders.get(algo_id)
        if record is None:
            raise HTTPException(status_code=404, detail="Algo order not found")
        new_status = {"pause": "PAUSED", "resume": "RUNNING", "stop": "STOPPED"}[action]
        prev_status = record["status"]
        record["status"] = new_status
    AlgoOrderRepo.upsert(record)

    cmd_map = {
        "pause": ipc_msgs.CMD_ALGO_PAUSE,
        "resume": ipc_msgs.CMD_ALGO_RESUME,
        "stop": ipc_msgs.CMD_ALGO_STOP,
    }
    bridge = get_bridge()
    if bridge is not None:
        # F-060 修复 (2026-08-16): 修复前引擎命令失败(异常或 ack.success=False)
        # 仅 logger.warning, 端点仍返回 200 新状态 → 界面显示 PAUSED 实际仍在跑。
        # 现改为: 引擎未确认成功 → 回滚本地状态 + 502 明示。
        engine_ok = False
        err_detail = ""
        try:
            ack = await bridge.send_command(
                cmd_map[action], {"id": algo_id}, timeout=COMMAND_TIMEOUT_SEC
            )
            engine_ok = bool(isinstance(ack, dict) and ack.get("success", False))
            if not engine_ok:
                err_detail = (
                    str(ack.get("error") or "engine rejected")
                    if isinstance(ack, dict)
                    else "bad ack"
                )
        except Exception as e:
            err_detail = str(e)
            logger.warning(f"{cmd_map[action]} 转发失败: {e}")
        if not engine_ok:
            logger.warning("%s 引擎未确认: %s", cmd_map[action], err_detail)
            rolled_back = False
            async with _algo_orders_lock:
                cur = _algo_orders.get(algo_id)
                # F-A04 修复 (2026-08-16): 回滚必须 CAS —— 仅当本地仍为本次设置的
                # new_status 才回写 prev_status, 防止覆盖并发管理操作(如 B 的 stop)
                # 已成功落库的终态, 避免制造反向的本地/引擎分叉。
                if cur is not None and cur.get("status") == new_status:
                    cur["status"] = prev_status
                    AlgoOrderRepo.upsert(cur)
                    rolled_back = True
            # 二轮修复 (F-A04 补): 失败路径此前零审计留痕, 回滚是否发生
            # 仅存在于日志 —— 引擎未确认的管理动作必须可事后取证。
            write_audit_log(
                "ALGO_ACTION",
                {
                    "id": algo_id,
                    "action": action,
                    "operator": user.username,
                    "error": f"engine_unconfirmed: {err_detail}",
                    "rolled_back": rolled_back,
                },
                success=False,
            )
            # F-A07 修复 (2026-08-16): 引擎/IPC 异常原文不外泄, 详情仅在服务端日志。
            raise HTTPException(
                status_code=502,
                detail=f"引擎未确认 {cmd_map[action]}, 详见服务端日志",
            )

    write_audit_log("ALGO_ACTION", {"id": algo_id, "action": action, "operator": user.username})
    return {"id": algo_id, "status": new_status}


# ═══════════════════════════════════════════════════════════════
# 改单（Modify-in-place）
# ═══════════════════════════════════════════════════════════════


@extras_router.post("/api/commands/modify_order", response_model=dict[str, Any])
async def modify_order(req: Request, user: User = Depends(require_admin)) -> dict[str, Any]:
    """改单。华鑫 TORA 柜台不支持直接改单，Engine 端用"撤后追"语义实现：
    先 cancel 原订单 → 等待 CANCELED 回报 → 用新参数下新单（部分成交时新单数量
    自动减去已成交部分）。详见 ``python/modify_via_cancel_replace.py``。
    """
    from web_monitor.routers.extras import _validate_json_body, get_bridge, write_audit_log

    # L-30 修复 (2026-07-21): 走 wire schema helper.
    body = await _validate_json_body(req, endpoint_name="/api/commands/modify_order")
    order_id = str(body.get("order_id") or "").strip()
    if not order_id:
        raise HTTPException(status_code=400, detail="order_id required")
    if len(order_id) > 64 or not all(c.isalnum() or c in ".-_" for c in order_id):
        raise HTTPException(status_code=400, detail=f"Invalid order_id format: {order_id!r}")
    payload: dict[str, Any] = {"order_id": order_id}
    # 多账户路由 (2026-08-07): 可选 account_id 透传给 Engine, 非空时精确路由到
    # dispatcher._account_execs; 缺省/空串走全局兜底。写法对齐 api.py
    # cancel_order / batch_cancel 的透传约定, 带值时必须过账户 ID 格式防注入。
    raw_account_id = body.get("account_id")
    if raw_account_id is not None:
        if not isinstance(raw_account_id, str):
            raise HTTPException(status_code=400, detail="account_id must be a string if provided")
        account_id = raw_account_id.strip()
        if account_id:
            if not _re.match(r"^[A-Za-z0-9_\-.]{1,64}$", account_id):
                raise HTTPException(status_code=400, detail="account_id format invalid")
            payload["account_id"] = account_id
    # 非法类型防御: float()/int() 对 str/list/dict/bool 会抛 ValueError/TypeError,
    # 不捕获则冒泡成 500; 输入错误应 400。bool 是 int 子类需显式拒绝
    # (True→1.0/1 静默转义), 非整数 float (3.9) 对数量显式拒绝而非静默截断。
    if body.get("new_price") is not None:
        raw_price = body["new_price"]
        if isinstance(raw_price, bool) or not isinstance(raw_price, (int, float, str)):
            raise HTTPException(
                status_code=400,
                detail=f"new_price must be a number, got {type(raw_price).__name__}",
            )
        try:
            new_price = float(raw_price)
        except (TypeError, ValueError, OverflowError):
            raise HTTPException(
                status_code=400, detail=f"new_price must be a number, got {raw_price!r}"
            ) from None
        if new_price <= 0 or not math.isfinite(new_price):
            raise HTTPException(
                status_code=400, detail=f"new_price must be positive and finite, got {new_price}"
            )
        payload["new_price"] = new_price
    if body.get("new_quantity") is not None:
        raw_qty = body["new_quantity"]
        if isinstance(raw_qty, bool) or not isinstance(raw_qty, (int, float, str)):
            raise HTTPException(
                status_code=400,
                detail=f"new_quantity must be an integer, got {type(raw_qty).__name__}",
            )
        try:
            qty_float = float(raw_qty)
        except (TypeError, ValueError, OverflowError):
            raise HTTPException(
                status_code=400, detail=f"new_quantity must be an integer, got {raw_qty!r}"
            ) from None
        if not qty_float.is_integer():
            raise HTTPException(
                status_code=400, detail=f"new_quantity must be an integer, got {raw_qty!r}"
            )
        new_quantity = int(qty_float)
        if new_quantity <= 0:
            raise HTTPException(
                status_code=400, detail=f"new_quantity must be positive, got {new_quantity}"
            )
        if new_quantity > 1_000_000:
            raise HTTPException(
                status_code=400, detail=f"new_quantity must <= 1,000,000, got {new_quantity}"
            )
        payload["new_quantity"] = new_quantity
    if "new_price" not in payload and "new_quantity" not in payload:
        raise HTTPException(status_code=400, detail="至少需要 new_price 或 new_quantity 之一")

    trace_id = getattr(req.state, "trace_id", "") or ""
    bridge = get_bridge()
    if bridge is None:
        # E-01 (J4 batch4a 2026-10-20): 改单（撤后追）是真金写路径, 桥缺失/
        # 转发异常/引擎拒绝三个失败分支旧实现不写审计, 事后无法追溯尝试改单
        # 行为; 对齐 api.py 同类命令与 after_hours（切片5 B4b-02）口径。
        write_audit_log(
            "CMD_MODIFY_ORDER",
            {**payload, "operator": user.username},
            success=False,
            error="IPC bridge not initialized",
            trace_id=trace_id,
        )
        raise HTTPException(status_code=503, detail="IPC bridge not initialized")
    payload_with_trace = {**payload, "trace_id": trace_id} if trace_id else payload
    try:
        # 撤后追全流程最长 = CANCEL_TIMEOUT_SEC(5s) + 提交新单(<1s)，给 8s 余量
        ack = await bridge.send_command(
            ipc_msgs.CMD_MODIFY_ORDER, payload_with_trace, timeout=max(COMMAND_TIMEOUT_SEC, 8.0)
        )
    except Exception as e:
        write_audit_log(
            "CMD_MODIFY_ORDER",
            {**payload, "operator": user.username},
            success=False,
            error=f"engine_forward_failed: {e}",
            trace_id=trace_id,
        )
        raise internal_http(503, "engine_forward_failed", e, logger) from e
    if not ack.get("success"):
        _err = str(ack.get("error") or "modify failed")
        write_audit_log(
            "CMD_MODIFY_ORDER",
            {**payload, "operator": user.username},
            success=False,
            error=_err,
            trace_id=trace_id,
        )
        raise HTTPException(status_code=400, detail=_err)
    write_audit_log(
        "CMD_MODIFY_ORDER",
        {**payload, "operator": user.username, "result": ack},
        trace_id=trace_id,
    )
    return ack


# P2-17 第二刀注: normalize_algo_display_qty 原位于 extras.py 2638-2662（盘后段）,
# 因 algo_create（本模块）三处调用而随算法订单域迁入本模块 —— 与
# extras_special_orders（反向依赖本模块 _INSTRUMENT_ID_RE）保持单向依赖, 无回环.
def normalize_algo_display_qty(value: Any) -> int:
    """算法单 display_qty 规范化（D9，申报数量契约差集审计 2026-09-28）.

    旧实现 ``max(100, min(1_000_000, int(...)))`` 把用户显式传的 10 静默抬到
    100 —— 意图漂移（requested ≠ 实际子单量）。改为显式拒绝越界值
    （[100, 1,000,000]），缺省值语义不变（调用方 ``or 100`` 已兜）。

    2026-09-28 合并后独立审计 P2 补：首版仍走裸 ``int(value)`` —— ``1500.7``
    被静默截断为 1500、``"1500.7"`` 同病，与本函数「must be an integer」的
    报错文案及 D6/D9 的 fail-closed 口径自相矛盾。现与
    :func:`parse_body_positive_int_quantity` 同口径：拒 bool / 非有限 / 带小数，
    收整值 float（1500.0）与数字字符串（"1500"）。
    """
    if isinstance(value, bool):
        raise ValueError(f"display_qty must be an integer, got {value!r}")
    try:
        display_f = float(value)
    except (TypeError, ValueError, OverflowError) as e:
        raise ValueError(f"display_qty must be an integer, got {value!r}") from e
    if not math.isfinite(display_f) or not display_f.is_integer():
        raise ValueError(f"display_qty must be an integer, got {value!r}")
    display = int(display_f)
    if display < 100 or display > 1_000_000:
        raise ValueError(f"display_qty out of range [100, 1000000], got {display}")
    return display
