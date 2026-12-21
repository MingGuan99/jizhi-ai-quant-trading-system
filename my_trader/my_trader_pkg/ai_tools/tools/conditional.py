"""条件单 AI 工具集.

薄适配：sanitize / 门控 / 调 ``ConditionalService``。
建设权威：``docs/条件单彻底收敛_完整建设SPEC_20260825.md``。
禁止再直连两套 Manager 或合并投影。
"""

from __future__ import annotations

import logging
from typing import Any

from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p
# R1 AI↔HFT 隔离: ai_tools 层禁止 import nautilus_trader —— 枚举/标识符一律
# 以字符串形态透传, 由 HFT 侧 nt_conditional_factory._attach_contingency_kwargs
# 统一转换（_coerce_contingency_type / _coerce_client_order_ids）。

logger = logging.getLogger("hx.ai_tools.conditional")


# AI-P0-01 门控收敛到 ai_tools._live_gate 单一实现(真值口径对齐权威源)
from my_trader_pkg.ai_tools._live_gate import gate_check as _gate_check
from my_trader_pkg.ai_tools._validation import finite_float, int_shares

_manager_resolver: Any = None
# Phase 5: NT 侧 NTConditionalManager resolver（OCO/Bracket/价格简单条件单）.
_nt_manager_resolver: Any = None
_service_resolver: Any = None

# 未接线错误文案（含"未初始化"/"未接线"关键词以兼容既有断言）.
_NT_MANAGER_MISSING_ERROR = (
    "条件单管理器未初始化/未接线：ConditionalService 未注入"
    "（setup_ipc_and_bridge 完成后可用），条件单创建暂不可用"
)

# 简单条件单 TIME_AT 触发类型（维持旧引擎路径, 口径对齐 conditional_shared）
_SIMPLE_TRIGGER_TIME_AT = "TIME_AT"


def _conditional_feature_gate() -> tuple[bool, str]:
    """与 ConditionalService / IPC 同源硬开关."""
    svc = _get_service()
    if svc is not None and not bool(getattr(svc, "enabled", True)):
        return False, "条件单创建功能当前已禁用"
    try:
        from my_trader_pkg.ipc_handlers import conditional_order_handler as coh

        if not bool(getattr(coh, "_CONDITIONAL_ORDERS_ENABLED", False)):
            reason = str(
                getattr(
                    coh,
                    "_CONDITIONAL_DISABLED_REASON",
                    "条件单功能当前已禁用",
                )
            )
            return False, reason
    except Exception as e:
        return False, f"条件单功能未启用 (无法校验 IPC 同源开关: {e})"
    return True, ""


def _get_manager() -> Any:
    """兼容测试桩。生产创建/撤/列表禁止走此路径，只认 ``ConditionalService``."""
    global _manager_resolver
    if _manager_resolver is None:
        return None
    if callable(_manager_resolver):
        return _manager_resolver()
    return _manager_resolver


def _require_manager() -> Any:
    mgr = _get_manager()
    if mgr is None:
        return None
    return mgr


def _get_nt_manager() -> Any:
    """兼容测试桩。生产创建/撤/列表禁止走此路径，只认 ``ConditionalService``."""
    global _nt_manager_resolver
    if _nt_manager_resolver is None:
        return None
    if callable(_nt_manager_resolver):
        return _nt_manager_resolver()
    return _nt_manager_resolver


def _require_nt_manager() -> Any:
    return _get_nt_manager()


def _get_service() -> Any:
    global _service_resolver
    if _service_resolver is None:
        return None
    if callable(_service_resolver):
        return _service_resolver()
    return _service_resolver


def _require_service() -> Any:
    return _get_service()


def _resolve_oq(order_spec: dict[str, Any]) -> dict[str, Any]:
    """将 AI 传入的订单规格标准化为工厂期望的 dict 格式.

    A-009 (2026-08-16): 不再静默把缺价 LIMIT 改写为 MARKET —— 缺价 LIMIT 在
    ``validate_order_spec`` 层被拒绝 (审批人看到的语义 ≠ 执行语义是资金路径活雷);
    显式 MARKET 无价直接放行, 语义由调用方显式声明.
    """
    from copy import deepcopy

    oq = deepcopy(order_spec)
    oq.setdefault("order_type", "LIMIT")
    return oq


def _ok(data: Any = None, **extra: Any) -> dict[str, Any]:
    result: dict[str, Any] = {"success": True}
    if data is not None:
        if hasattr(data, "to_wire"):
            result["data"] = data.to_wire()
        elif isinstance(data, dict):
            result["data"] = data
    result.update(extra)
    return result


def _err(msg: str) -> dict[str, Any]:
    return {"success": False, "error": msg}


def _quote_health() -> dict[str, Any]:
    """条件单行情健康快照（R10-C-2 / F-4-3 AI 工具面）.

    条件单是**纯行情驱动**的：行情断流期间没有任何 tick 到达，触发逻辑静默不发生，
    但账本里条件单仍是 ARMED —— 客户（与 AI）看到「条件单还在」，实际保护已进入
    盲区。批次 2 已在 ``ConditionalService.get_quote_health()`` 暴露快照并接入
    AlertNotifier；本函数把它接到 AI 工具返回值上，让**代理侧**也能读到同一份
    单一事实源（不再只靠告警被动感知）。

    快照字段（``QuoteHealthMonitor.state()``）：
    ``armed`` / ``stale`` / ``age_sec`` / ``threshold_sec`` / ``instrument_count`` /
    ``stale_events`` / ``recovered_events``。

    ``stale=True`` ⇒ 盲区中：**不要**据此判断条件单已触发或已失效，须提示用户
    核对持仓（盲区内可能已穿越触发价）。

    未知不冒充：管理器未接线 / 快照不可用时返回 ``{}``，由调用方判断缺省。
    """
    svc = _get_service()
    if svc is None:
        return {}
    getter = getattr(svc, "get_quote_health", None)
    if not callable(getter):
        return {}
    try:
        snap = getter()
    except Exception:
        logger.debug("条件单行情健康快照读取失败", exc_info=True)
        return {}
    return snap if isinstance(snap, dict) else {}


def _with_quote_health(result: dict[str, Any]) -> dict[str, Any]:
    """把行情健康快照并入工具返回值（缺省不写键，避免冒充「正常」）.

    R10-C-2 只对**查询/写成功**的回执附加快照；失败回执保持最小形态，免得把
    「调用失败」与「行情盲区」两件事混在一个响应里让代理误读因果。
    """
    if not isinstance(result, dict) or not result.get("success"):
        return result
    snap = _quote_health()
    if snap:
        result["quote_health"] = snap
        if snap.get("stale"):
            result["quote_health_warning"] = (
                "条件单行情已断流（进入盲区）：断流期间触发逻辑不会发生，"
                "账本里的条件单状态不代表保护仍然有效；恢复后首个 tick 可能以缺口价"
                "集中触发 —— 请核对持仓，不要仅凭条件单列表判断保护状态。"
            )
    return result


async def _create_oco(**kw: Any) -> dict[str, Any]:
    ok, reason = _gate_check()
    if not ok:
        return {"success": False, "error": reason}
    feat_ok, feat_reason = _conditional_feature_gate()
    if not feat_ok:
        return {"success": False, "error": feat_reason}
    svc = _require_service()
    if svc is None:
        return _err(_NT_MANAGER_MISSING_ERROR)
    primary = kw.get("primary_order", {})
    secondary = kw.get("secondary_order", {})
    if not isinstance(primary, dict) or not isinstance(secondary, dict):
        return _err("primary_order 和 secondary_order 必须为对象")
    notes = str(kw.get("notes", ""))
    v1 = validate_order_spec(primary)
    if v1:
        return _err(f"primary_order: {v1}")
    v2 = validate_order_spec(secondary)
    if v2:
        return _err(f"secondary_order: {v2}")
    primary = _resolve_oq(primary)
    secondary = _resolve_oq(secondary)
    try:
        return _with_quote_health(
            svc.create(
                {
                    "type": "OCO",
                    "primary_order": primary,
                    "secondary_order": secondary,
                    "notes": notes,
                }
            )
        )
    except Exception as e:
        logger.exception("AI create_oco 执行异常")
        return _err(str(e))


async def _create_bracket(**kw: Any) -> dict[str, Any]:
    ok, reason = _gate_check()
    if not ok:
        return {"success": False, "error": reason}
    feat_ok, feat_reason = _conditional_feature_gate()
    if not feat_ok:
        return {"success": False, "error": feat_reason}
    svc = _require_service()
    if svc is None:
        return _err(_NT_MANAGER_MISSING_ERROR)
    entry = kw.get("entry_order", {})
    tp = kw.get("take_profit_order", {})
    sl = kw.get("stop_loss_order", {})
    if not isinstance(entry, dict) or not isinstance(tp, dict) or not isinstance(sl, dict):
        return _err("entry_order / take_profit_order / stop_loss_order 必须为对象")
    notes = str(kw.get("notes", ""))
    v1 = validate_order_spec(entry)
    if v1:
        return _err(f"entry_order: {v1}")
    v2 = validate_order_spec(tp)
    if v2:
        return _err(f"take_profit_order: {v2}")
    v3 = validate_order_spec(sl)
    if v3:
        return _err(f"stop_loss_order: {v3}")
    entry = _resolve_oq(entry)
    tp = _resolve_oq(tp)
    sl = _resolve_oq(sl)
    try:
        return _with_quote_health(
            svc.create(
                {
                    "type": "BRACKET",
                    "entry_order": entry,
                    "take_profit_order": tp,
                    "stop_loss_order": sl,
                    "notes": notes,
                }
            )
        )
    except Exception as e:
        logger.exception("AI create_bracket 执行异常")
        return _err(str(e))


def validate_order_spec(spec: dict[str, Any]) -> str | None:
    """校验订单规格字典."""
    if not spec.get("instrument_id"):
        return "instrument_id 必填"
    side = str(spec.get("side", "")).upper()
    if side not in ("BUY", "SELL"):
        return "side 必须为 BUY 或 SELL"
    # J7-AUTH-F02 (2026-09-28): 裸 int() 截断 (100.5→100 股) 与 bool (True→1 股)
    # 是 J57-10/A-014 未覆盖窗口 —— 统一经 int_shares 拒非整数/bool/NaN/Inf,
    # 审批面板展示值与执行值不再漂移。
    qty, qty_err = int_shares(spec.get("quantity"), name="quantity")
    if qty_err is not None or qty is None or qty <= 0:
        return qty_err or "quantity 必须为正整数"
    ot = str(spec.get("order_type", "LIMIT")).upper()
    if ot == "LIMIT" and spec.get("price") is None:
        # A-009: LIMIT 必须给 price (缺价 LIMIT 曾被静默转 MARKET, 审批语义漂移)
        return "LIMIT 订单必须给 price (市价请显式 order_type=MARKET)"
    if ot == "LIMIT":
        # J7-AUTH-C4 (2026-09-28): LIMIT price 此前连有限性都不校验, NaN/Inf
        # 透传下游 —— 补 finite_float 快拒 (与 trading.py price 同口径)。
        _, px_err = finite_float(spec.get("price"), name="price", allow_none=False)
        if px_err is not None:
            return px_err
    if ot not in ("LIMIT", "MARKET"):
        return "order_type 必须为 LIMIT 或 MARKET"
    return None


async def _create_trailing(**kw: Any) -> dict[str, Any]:
    ok, reason = _gate_check()
    if not ok:
        return {"success": False, "error": reason}
    feat_ok, feat_reason = _conditional_feature_gate()
    if not feat_ok:
        return {"success": False, "error": feat_reason}
    svc = _require_service()
    if svc is None:
        return _err("条件单管理器未初始化")
    instrument_id = str(kw.get("instrument_id", "")).strip()
    side = str(kw.get("side", "LONG")).upper()
    # J7-AUTH-F02 (2026-09-28): 裸 int() → int_shares (拒浮点截断/bool/NaN/Inf)
    quantity, qty_err = int_shares(kw.get("quantity"), name="quantity")
    if qty_err is not None or quantity is None:
        return _err(qty_err or "quantity 必填")
    trail_distance, trail_err = finite_float(
        kw.get("trail_distance", 0), name="trail_distance", allow_none=False
    )
    if trail_err or trail_distance is None:
        return _err(trail_err or "trail_distance 必填")
    if not instrument_id or side not in ("LONG", "SHORT") or quantity <= 0 or trail_distance <= 0:
        return _err(
            f"参数无效: inst={instrument_id!r}, side={side!r}, qty={quantity}, dist={trail_distance}"
        )
    trail_pct = kw.get("trail_pct")
    if trail_pct is not None:
        trail_pct, tp_err = finite_float(trail_pct, name="trail_pct")
        if tp_err:
            return _err(tp_err)
    activation_price = kw.get("activation_price")
    if activation_price is not None:
        activation_price, ap_err = finite_float(activation_price, name="activation_price")
        if ap_err:
            return _err(ap_err)
    strategy_id = str(kw.get("strategy_id", ""))
    notes = str(kw.get("notes", ""))
    try:
        return _with_quote_health(
            svc.create(
                {
                    "type": "TRAILING_STOP",
                    "instrument_id": instrument_id,
                    "side": side,
                    "quantity": quantity,
                    "trail_distance": trail_distance,
                    "trail_pct": trail_pct,
                    "activation_price": activation_price,
                    "strategy_id": strategy_id,
                    "notes": notes,
                    "source": "AI",
                }
            )
        )
    except Exception as e:
        logger.exception("AI create_trailing 执行异常")
        return _err(str(e))


async def _cancel(**kw: Any) -> dict[str, Any]:
    # 软急停期间仍须能撤已挂条件单。只查账本，不兜底第二经理。
    svc = _require_service()
    if svc is None:
        return _err("条件单管理器未初始化")
    cond_id = str(kw.get("cond_id") or kw.get("id") or kw.get("cond_order_id") or "").strip()
    if not cond_id:
        return _err("cond_id 参数必填")
    try:
        return svc.cancel(cond_id)
    except Exception as e:
        logger.exception("AI conditional_cancel 执行异常")
        return _err(str(e))


async def _list_all(**kw: Any) -> dict[str, Any]:
    svc = _require_service()
    if svc is None:
        return {"success": True, "orders": []}
    try:
        return _with_quote_health(
            {"success": True, "orders": svc.list(kw if isinstance(kw, dict) else {})}
        )
    except Exception as e:
        logger.exception("AI conditional_list 执行异常")
        return {"success": False, "error": str(e)}


async def _create_simple(**kw: Any) -> dict[str, Any]:
    ok, reason = _gate_check()
    if not ok:
        return {"success": False, "error": reason}
    feat_ok, feat_reason = _conditional_feature_gate()
    if not feat_ok:
        return {"success": False, "error": feat_reason}
    instrument_id = str(kw.get("instrument_id", "")).strip()
    trigger_type = str(kw.get("trigger_type", "")).upper()
    side = str(kw.get("side", "BUY")).upper()
    action = str(kw.get("action", "LIMIT_ORDER")).upper()
    if not instrument_id:
        return _err("instrument_id 必填")
    if trigger_type not in ("PRICE_ABOVE", "PRICE_BELOW", "TIME_AT"):
        return _err("trigger_type 必须为 PRICE_ABOVE / PRICE_BELOW / TIME_AT")
    if side not in ("BUY", "SELL"):
        return _err("side 必须为 BUY 或 SELL")
    # J7-AUTH-F02 (2026-09-28): 裸 int() → int_shares (拒浮点截断/bool/NaN/Inf);
    # 置于 instrument_id/trigger_type/side 既有校验之后, 保持错误优先序不变。
    quantity, qty_err = int_shares(kw.get("quantity"), name="quantity")
    if qty_err is not None or quantity is None:
        return _err(qty_err or "quantity 必填")
    if quantity <= 0:
        return _err("quantity 必须 > 0")
    if action not in ("LIMIT_ORDER", "MARKET_ORDER"):
        return _err("action 必须为 LIMIT_ORDER 或 MARKET_ORDER")
    trigger_price = kw.get("trigger_price")
    if trigger_price is not None:
        trigger_price, tperr = finite_float(trigger_price, name="trigger_price")
        if tperr:
            return _err(tperr)
    trigger_time = kw.get("trigger_time")
    price = kw.get("price")
    if price is not None:
        price, perr = finite_float(price, name="price")
        if perr:
            return _err(perr)
    expire_at = kw.get("expire_at")
    strategy_id = str(kw.get("strategy_id", ""))
    notes = str(kw.get("notes", ""))
    svc = _require_service()
    if svc is None:
        return _err(
            "条件单管理器未初始化"
            if trigger_type == _SIMPLE_TRIGGER_TIME_AT
            else _NT_MANAGER_MISSING_ERROR
        )
    try:
        return _with_quote_health(
            svc.create(
                {
                    "type": "TIME_AT"
                    if trigger_type == _SIMPLE_TRIGGER_TIME_AT
                    else "SIMPLE_PRICE",
                    "instrument_id": instrument_id,
                    "trigger_type": trigger_type,
                    "side": side,
                    "quantity": quantity,
                    "action": action,
                    "trigger_price": trigger_price,
                    "trigger_time": trigger_time,
                    "price": price,
                    "expire_at": expire_at,
                    "strategy_id": strategy_id,
                    "notes": notes,
                    "source": "AI",
                }
            )
        )
    except Exception as e:
        logger.exception("AI create_simple_order 执行异常")
        return _err(str(e))


async def _list_simple(**kw: Any) -> dict[str, Any]:
    svc = _require_service()
    if svc is None:
        return {"success": True, "orders": []}
    instrument_id = kw.get("instrument_id")
    status = kw.get("status")
    try:
        result = []
        for o in svc.list(kw if isinstance(kw, dict) else {}):
            if o.get("type") not in {"SIMPLE", "SIMPLE_PRICE", "TIME_AT"}:
                continue
            if instrument_id and o.get("instrument_id") != instrument_id:
                continue
            if status and o.get("status") != status:
                continue
            result.append(o)
        return _with_quote_health({"success": True, "orders": result})
    except Exception as e:
        logger.exception("AI simple_conditional_list 执行异常")
        return {"success": False, "error": str(e)}


def register_all(dispatcher: Any) -> None:
    """在 Engine 启动时注册所有条件单 AI 工具.

    Parameters
    ----------
    dispatcher : CommandDispatcher
        命令分发器；只解析 ``conditional_service``（唯一产品门面）。
    """
    global _manager_resolver, _nt_manager_resolver, _service_resolver

    def _resolve() -> Any:
        return dispatcher._cond_order_manager if dispatcher else None

    def _resolve_nt() -> Any:
        svc = getattr(dispatcher, "conditional_service", None) if dispatcher else None
        if svc is not None:
            return svc.nt_manager
        return None

    def _resolve_svc() -> Any:
        if not dispatcher:
            return None
        svc = getattr(dispatcher, "conditional_service", None)
        if svc is not None:
            return svc
        return None

    _manager_resolver = _resolve
    _nt_manager_resolver = _resolve_nt
    _service_resolver = _resolve_svc

    registry = get_tool_registry()

    # ---- OCO 条件单 ----
    registry.register(
        ToolSchema(
            name="conditional_create_oco",
            description=(
                "创建 OCO（One Cancels Other）条件单。"
                "包含两个订单：当其中一个订单成交时自动取消另一个。"
                "适用于同时设置止盈止损价格的场景。"
                "⚠️ 华鑫柜台不支持原生OCO，由系统在客户端侧合成管理。"
            ),
            parameters={
                "type": "object",
                "properties": {
                    "primary_order": {
                        "type": "object",
                        "description": "主订单规格",
                        "properties": {
                            "instrument_id": p("string", "证券代码，如 600000.SH"),
                            "side": p("string", "买卖方向：BUY / SELL"),
                            "quantity": p("integer", "委托数量（股）", minimum=1),
                            "price": p("number", "委托价格", minimum=0),
                            "order_type": p(
                                "string", "订单类型：LIMIT / MARKET", enum=["LIMIT", "MARKET"]
                            ),
                        },
                        "required": ["instrument_id", "side", "quantity"],
                    },
                    "secondary_order": {
                        "type": "object",
                        "description": "副订单规格",
                        "properties": {
                            "instrument_id": p("string", "证券代码"),
                            "side": p("string", "买卖方向：BUY / SELL"),
                            "quantity": p("integer", "委托数量（股）", minimum=1),
                            "price": p("number", "委托价格", minimum=0),
                            "order_type": p(
                                "string", "订单类型：LIMIT / MARKET", enum=["LIMIT", "MARKET"]
                            ),
                        },
                        "required": ["instrument_id", "side", "quantity"],
                    },
                    "notes": p("string", "备注信息"),
                },
                "required": ["primary_order", "secondary_order"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "id": p("string", "OCO条件单ID"),
                    "data": p("string", "条件单详情"),
                    "error": p("string", "错误信息"),
                },
            },
            category="conditional",
            require_confirmation=True,
            tags=["条件单", "OCO", "止盈止损", "需确认"],
            # AI-P1-01 修复:写工具补全 v2 安全元数据
            side_effect="write",
            latency_class="hft_path",
            rate_limit="30/min",
            audit_level="worm",
            rbac_scope=["trader"],
        ),
        handler=_create_oco,
    )

    # ---- Bracket 条件单 ----
    registry.register(
        ToolSchema(
            name="conditional_create_bracket",
            description=(
                "创建 Bracket（括号）条件单。"
                "先提交入场订单，入场成交后自动下止盈和止损单。"
                "适用于突破入场+自动保护退出的场景。"
                "⚠️ 华鑫柜台不支持原生Bracket，由系统在客户端侧合成管理。"
            ),
            parameters={
                "type": "object",
                "properties": {
                    "entry_order": {
                        "type": "object",
                        "description": "入场订单规格",
                        "properties": {
                            "instrument_id": p("string", "证券代码"),
                            "side": p("string", "买卖方向：BUY / SELL"),
                            "quantity": p("integer", "委托数量（股）", minimum=1),
                            "price": p("number", "委托价格", minimum=0),
                            "order_type": p(
                                "string", "订单类型：LIMIT / MARKET", enum=["LIMIT", "MARKET"]
                            ),
                        },
                        "required": ["instrument_id", "side", "quantity"],
                    },
                    "take_profit_order": {
                        "type": "object",
                        "description": "止盈订单规格（方向需与入场相反）",
                        "properties": {
                            "instrument_id": p("string", "证券代码"),
                            "side": p("string", "买卖方向：BUY / SELL"),
                            "quantity": p("integer", "委托数量（股）", minimum=1),
                            "price": p("number", "委托价格", minimum=0),
                            "order_type": p(
                                "string", "订单类型：LIMIT / MARKET", enum=["LIMIT", "MARKET"]
                            ),
                        },
                        "required": ["instrument_id", "side", "quantity", "price"],
                    },
                    "stop_loss_order": {
                        "type": "object",
                        "description": "止损订单规格（方向需与入场相反）",
                        "properties": {
                            "instrument_id": p("string", "证券代码"),
                            "side": p("string", "买卖方向：BUY / SELL"),
                            "quantity": p("integer", "委托数量（股）", minimum=1),
                            "price": p("number", "委托价格", minimum=0),
                            "order_type": p(
                                "string", "订单类型：LIMIT / MARKET", enum=["LIMIT", "MARKET"]
                            ),
                        },
                        "required": ["instrument_id", "side", "quantity", "price"],
                    },
                    "notes": p("string", "备注信息"),
                },
                "required": ["entry_order", "take_profit_order", "stop_loss_order"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "id": p("string", "Bracket条件单ID"),
                    "data": p("string", "条件单详情"),
                    "error": p("string", "错误信息"),
                },
            },
            category="conditional",
            require_confirmation=True,
            tags=["条件单", "Bracket", "括号单", "需确认"],
            # AI-P1-01 修复:写工具补全 v2 安全元数据
            side_effect="write",
            latency_class="hft_path",
            rate_limit="30/min",
            audit_level="worm",
            rbac_scope=["trader"],
        ),
        handler=_create_bracket,
    )

    # ---- Trailing Stop 条件单 ----
    registry.register(
        ToolSchema(
            name="conditional_create_trailing",
            description=(
                "创建移动止损（Trailing Stop）条件单。"
                "止损价格随市场价格有利变动而自动移动，但不会反向移动。"
                "当价格回撤超过跟踪距离时触发止损。适用于保护浮动利润。"
                "⚠️ 华鑫柜台不支持原生TrailingStop，由系统在客户端侧合成管理。"
            ),
            parameters={
                "type": "object",
                "properties": {
                    "instrument_id": p("string", "证券代码"),
                    "side": p("string", "方向：LONG / SHORT", enum=["LONG", "SHORT"]),
                    "quantity": p("integer", "委托数量", minimum=1),
                    "trail_distance": p("number", "跟踪距离（价格单位）", minimum=0),
                    "trail_pct": p(
                        "number", "跟踪距离（百分比，如 2 表示 2%）", minimum=0, maximum=100
                    ),
                    "activation_price": p("number", "激活价格（达到此价格后开始跟踪）", minimum=0),
                    "notes": p("string", "备注信息"),
                },
                "required": ["instrument_id", "side", "quantity", "trail_distance"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "id": p("string", "移动止损ID"),
                    "data": p("string", "条件单详情"),
                    "error": p("string", "错误信息"),
                },
            },
            category="conditional",
            require_confirmation=True,
            tags=["条件单", "TrailingStop", "移动止损", "需确认"],
            # AI-P1-01 修复:写工具补全 v2 安全元数据
            side_effect="write",
            latency_class="hft_path",
            rate_limit="30/min",
            audit_level="worm",
            rbac_scope=["trader"],
        ),
        handler=_create_trailing,
    )

    # ---- 取消条件单 ----
    registry.register(
        ToolSchema(
            name="conditional_cancel",
            description=(
                "取消指定的条件单（OCO/Bracket/TrailingStop/Simple 全部支持）。"
                "取消后条件单的未成交子订单也会被自动撤销。"
            ),
            parameters={
                "type": "object",
                "properties": {
                    "cond_id": p("string", "条件单ID"),
                },
                "required": ["cond_id"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "error": p("string", "错误信息"),
                },
            },
            category="conditional",
            require_confirmation=True,
            tags=["条件单", "取消", "需确认"],
            # AI-P1-01 修复:写工具补全 v2 安全元数据
            side_effect="write",
            # XA-027 (2026-08-16): 撤销是纯本地状态收缩 (mgr.cancel 不触柜台),
            # 不经过 PreTradeRiskPipeline —— latency_class 如实降为 ai_decision,
            # 不再冒用 hft_path 语义 (MCP 转发面见 mcp_server prefer_ipc 补丁).
            latency_class="ai_decision",
            rate_limit="30/min",
            audit_level="worm",
            rbac_scope=["trader"],
        ),
        handler=_cancel,
    )

    # ---- 查询条件单列表 ----
    registry.register(
        ToolSchema(
            name="conditional_list",
            description=(
                "查询所有当前活跃的条件单列表（OCO/Bracket/TrailingStop/Simple）。"
                "返回每种条件单的状态、参数和子订单信息。"
                "同时附带 quote_health 行情健康快照：stale=true 表示行情已断流进入盲区，"
                "此时条件单不会触发（列表里的状态不代表保护仍有效），须提示用户核对持仓。"
            ),
            parameters={
                "type": "object",
                "properties": {},
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "orders": p("string", "条件单列表"),
                    "quote_health": p(
                        "object",
                        "条件单行情健康快照（armed/stale/age_sec/threshold_sec/"
                        "instrument_count/stale_events/recovered_events）；"
                        "stale=true 即盲区，条件单触发逻辑暂停",
                    ),
                    "quote_health_warning": p(
                        "string", "盲区中的人类可读警示（仅 stale=true 时出现）"
                    ),
                },
            },
            # RULING-5 (2026-09-28 用户裁决实施): 账户/资金/交易意图类读面收紧到
            # [trader,pm,admin] —— research 最小权出口 (DSH) 只服务研究数据,
            # 实盘账户明细不在其用途内; 单用户 admin/trader 登录不受影响。
            rbac_scope=["trader", "pm", "admin"],
            category="conditional",
            tags=["条件单", "查询", "列表"],
        ),
        handler=_list_all,
    )

    # ---- 简单条件单：创建 ----
    registry.register(
        ToolSchema(
            name="simple_conditional_create",
            description=(
                "创建简单条件单。支持三种触发类型："
                "PRICE_ABOVE（价格上穿触发）、PRICE_BELOW（价格下穿触发）、"
                "TIME_AT（指定时间触发）。"
                "触发后自动提交预设的买卖订单。比OCO/Bracket更轻量。"
            ),
            parameters={
                "type": "object",
                "properties": {
                    "instrument_id": p("string", "证券代码"),
                    "trigger_type": p(
                        "string",
                        "触发类型",
                        enum=["PRICE_ABOVE", "PRICE_BELOW", "TIME_AT"],
                    ),
                    "side": p("string", "买卖方向：BUY / SELL"),
                    "quantity": p("integer", "委托数量", minimum=1),
                    "action": p(
                        "string",
                        "订单类型：LIMIT_ORDER / MARKET_ORDER",
                        enum=["LIMIT_ORDER", "MARKET_ORDER"],
                    ),
                    "trigger_price": p(
                        "number", "触发价格（PRICE_ABOVE/PRICE_BELOW 时必填）", minimum=0
                    ),
                    "trigger_time": p("string", "触发时间 ISO 8601 格式（TIME_AT 时必填）"),
                    "price": p("number", "委托价格（限价单必填）", minimum=0),
                    "expire_at": p("number", "过期时间（Unix 时间戳）"),
                    "notes": p("string", "备注信息"),
                },
                "required": ["instrument_id", "trigger_type", "side", "quantity"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "id": p("string", "条件单ID"),
                    "data": p("string", "条件单详情"),
                    "error": p("string", "错误信息"),
                },
            },
            category="conditional",
            require_confirmation=True,
            tags=["条件单", "简单条件单", "价格触发", "时间触发", "需确认"],
            # AI-P1-01 修复:写工具补全 v2 安全元数据
            side_effect="write",
            latency_class="hft_path",
            rate_limit="30/min",
            audit_level="worm",
            rbac_scope=["trader"],
        ),
        handler=_create_simple,
    )

    # ---- 简单条件单：取消 ----
    registry.register(
        ToolSchema(
            name="simple_conditional_cancel",
            description=(
                "取消指定的简单条件单。如果条件单已触发且订单已发出，"
                "取消操作会尝试撤销已发出的关联订单。"
                "（与 conditional_cancel 功能相同，支持所有条件单类型。）"
            ),
            parameters={
                "type": "object",
                "properties": {
                    "cond_id": p("string", "条件单ID"),
                },
                "required": ["cond_id"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "error": p("string", "错误信息"),
                },
            },
            category="conditional",
            require_confirmation=True,
            tags=["条件单", "简单条件单", "取消", "需确认"],
            # AI-P1-01 修复:写工具补全 v2 安全元数据
            side_effect="write",
            # XA-027: 纯本地状态收缩, 不触 HFT 风控管道 → 如实降级 (同 conditional_cancel)
            latency_class="ai_decision",
            rate_limit="30/min",
            audit_level="worm",
            rbac_scope=["trader"],
        ),
        handler=_cancel,
    )

    # ---- 简单条件单：列表 ----
    registry.register(
        ToolSchema(
            name="simple_conditional_list",
            description=(
                "查询所有当前活跃的简单条件单列表。返回每只条件单的触发条件、状态和关联订单信息。"
                "同时附带 quote_health 行情健康快照：stale=true 表示行情已断流进入盲区，"
                "此时条件单不会触发（列表里的状态不代表保护仍有效），须提示用户核对持仓。"
            ),
            parameters={
                "type": "object",
                "properties": {
                    "instrument_id": p("string", "按证券代码过滤"),
                    "status": p("string", "按状态过滤"),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "orders": p("string", "条件单列表"),
                    "quote_health": p(
                        "object",
                        "条件单行情健康快照（armed/stale/age_sec/threshold_sec/"
                        "instrument_count/stale_events/recovered_events）；"
                        "stale=true 即盲区，条件单触发逻辑暂停",
                    ),
                    "quote_health_warning": p(
                        "string", "盲区中的人类可读警示（仅 stale=true 时出现）"
                    ),
                },
            },
            # RULING-5 (2026-09-28 用户裁决实施): 账户/资金/交易意图类读面收紧到
            # [trader,pm,admin] —— research 最小权出口 (DSH) 只服务研究数据,
            # 实盘账户明细不在其用途内; 单用户 admin/trader 登录不受影响。
            rbac_scope=["trader", "pm", "admin"],
            category="conditional",
            tags=["条件单", "简单条件单", "查询"],
        ),
        handler=_list_simple,
    )

    logger.info(
        "条件单 AI 工具注册完成: %d tools",
        len(registry.list_tools(category="conditional")),
    )
