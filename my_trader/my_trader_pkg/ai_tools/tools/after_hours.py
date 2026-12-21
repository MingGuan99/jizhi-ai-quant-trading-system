"""盘后固定价格交易 AI 工具集.

将 A 股科创板/创业板盘后固定价格交易（15:05-15:30）下沉为 AI 可调用的
原子操作。前端独立入口下线，由 LLM 通过 ChatView 或审批面板触发执行。
内核 ``after_hours_trading.AfterHoursTradingManager`` 不变，本模块仅做
schema 暴露 + 薄包装。

设计要点
========
- 单笔/批量下单走 ``special_handler.on_after_hours_*`` → 审计链与
  人工 IPC 命令完全一致。
- 只读工具（市场状态、品种合规检查、当日 session 摘要）直接调用
  ``AfterHoursTradingManager`` 的静态方法或 ``get_session()``，
  不跨 IPC，最低延迟。

红线对应 (AI_NATIVE_PLATFORM_ARCHITECTURE.md)
============================================
- R1: 写工具 ``latency_class="hft_path"``，强制 require_confirmation=True；
  执行段进 PreTradeRiskPipeline 与人工命令同路径。
- R2: 工具实现位于 AI Service 域，运行时通过 dispatcher 桥接到 HFT。
- R3: 工具不感知双通道，``InstrumentId`` 透传由 venue_router 路由。
"""

from __future__ import annotations

import logging
from typing import Any

from ._common import err as _err, ok as _ok

from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p

logger = logging.getLogger(__name__)


# AI-P0-01 门控收敛到 ai_tools._live_gate 单一实现(真值口径对齐权威源)
from my_trader_pkg.ai_tools._live_gate import gate_check as _gate_check
from my_trader_pkg.ai_tools._validation import finite_float, int_shares
from my_trader_pkg.adapters.common.a_share_market_rules import (
    is_sse_star_instrument,
    max_submit_qty,
)

_dispatcher_resolver: Any = None


def _resolve() -> Any | None:
    if _dispatcher_resolver is None:
        return None
    try:
        return _dispatcher_resolver()
    except Exception:
        return None


def _special() -> Any | None:
    d = _resolve()
    if d is None:
        return None
    return getattr(d, "_special_handler", None)


def _manager() -> Any | None:
    d = _resolve()
    if d is None:
        return None
    return getattr(d, "_after_hours_manager", None)


# ---------------------------------------------------------------------------
# 工具实现（read 类直接调 manager，write 类走 special_handler）
# ---------------------------------------------------------------------------


async def _check_eligible(**kw: Any) -> dict[str, Any]:
    """判断标的是否支持盘后固定价格交易."""
    instrument_id = str(kw.get("instrument_id") or "").strip()
    if not instrument_id:
        return _err("instrument_id 必填")
    try:
        from my_trader_pkg.execution.after_hours_trading import AfterHoursTradingManager

        eligible = AfterHoursTradingManager.is_eligible(instrument_id)
        board = ""
        if eligible:
            # R4-4（2026-09-29 第四批）：板块标签同样走板块权威 classify_board ——
            # 修前手写 `suffix == "SH" and code.startswith("688")`，689 存托凭证
            # eligible=True 但 board 恒空串（R2 只改了数量分支，本条是第三条漏点）。
            from my_trader_pkg.adapters.common.a_share_market_rules import classify_board

            board = {
                "STAR": "科创板",
                "CHINEXT": "创业板",
            }.get(classify_board(instrument_id), "")
        return _ok(instrument_id=instrument_id, eligible=eligible, board=board)
    except Exception as e:
        logger.exception("after_hours_check_eligible 异常")
        return _err(str(e))


async def _market_status(**_: Any) -> dict[str, Any]:
    """查询当前是否在盘后固定价格交易窗口（15:05-15:30 且为交易日）."""
    try:
        from my_trader_pkg.execution.after_hours_trading import AfterHoursTradingManager

        is_day = AfterHoursTradingManager.is_trading_day()
        in_window = AfterHoursTradingManager.is_trading_hours()
        return _ok(
            is_trading_day=is_day,
            in_after_hours_window=in_window,
            window_start="15:05",
            window_end="15:30",
        )
    except Exception as e:
        logger.exception("after_hours_market_status 异常")
        return _err(str(e))


async def _session_status(**_: Any) -> dict[str, Any]:
    """查询当日盘后委托会话摘要（已提交/成交/拒绝数量与最近委托）."""
    mgr = _manager()
    if mgr is None:
        return _ok(
            wired=False,
            total_submitted=0,
            total_filled=0,
            total_rejected=0,
            orders=[],
        )
    try:
        session = mgr.get_session()
        orders = []
        for o in session.orders[-50:]:
            orders.append(
                {
                    "instrument_id": o.instrument_id,
                    "side": o.side,
                    "quantity": o.quantity,
                    "price": o.price,
                    "status": o.status,
                    "order_id": o.order_id,
                    "filled_quantity": o.filled_quantity,
                    "error": o.error,
                }
            )
        return _ok(
            wired=True,
            trade_date=session.trade_date,
            total_submitted=session.total_submitted,
            total_filled=session.total_filled,
            total_rejected=session.total_rejected,
            orders=orders,
        )
    except Exception as e:
        logger.exception("after_hours_session_status 异常")
        return _err(str(e))


async def _place_order(**kw: Any) -> dict[str, Any]:
    """单笔盘后固定价格委托（薄包装 special_handler.on_after_hours_place）."""
    allowed, reason = _gate_check()
    if not allowed:
        return _err(reason)
    special = _special()
    if special is None:
        return _err("dispatcher_not_wired")
    instrument_id = str(kw.get("instrument_id") or "").strip()
    side = str(kw.get("side") or "").upper()
    quantity = kw.get("quantity")
    price = kw.get("price")
    # BUG-J2-A01 (J 组二轮审计 2026-08-17): account_id 透传 —— AHT-01 的
    # per-account manager 表要求 payload 带 account_id 才精确路由；此前工具端
    # 恒落兜底槽（第一账户），多账户部署下对账户 B 的盘后委托落到账户 A 通道。
    account_id = str(kw.get("account_id") or "").strip() or None
    if not instrument_id:
        return _err("instrument_id 必填")
    if side not in ("BUY", "SELL"):
        return _err("side 必须为 BUY 或 SELL")
    if quantity is not None:
        # AR-06: 浮点/bool/NaN 股数拒绝 (旧 int(10000.5)→10000 截断可过整手校验)
        qty, q_err = int_shares(quantity, name="quantity")
        if q_err or qty is None:
            return _err(q_err or "quantity 必填")
    else:
        qty = 0
    if qty <= 0:
        return _err("quantity 必须为正整数")
    # BUG-J2-6R 入口口径同步 (J 组审计 2026-08-17): 科创板盘后单不低于 200 股、
    # 超过部分可 1 股递增（250 股合法）；创业板为 100 股整数倍。
    # D5/R2（申报数量契约差集审计盲审 2026-09-28）：科创资格委托唯一权威
    # is_sse_star_instrument（688 股票 + 689 存托凭证同口径）—— 修前手写
    # "688" 前缀把 689 合法盘后单误落 %100 分支错拒。
    # 口径权威 = after_hours_trading.AfterHoursTradingManager.submit_order，
    # 此处为入口快拒，Manager 兜底终审。
    if is_sse_star_instrument(instrument_id):
        if qty < 200:
            return _err(f"quantity={qty} 低于科创板盘后申报下限 200 股/份（{instrument_id}）")
        # D4/R4-4（2026-09-29）：盘后单笔申报上限 ≤1,000,000 —— 与 REST
        # `_validate_after_hours_order` 同口径；修前本入口无上限快拒（Manager 兜底）。
        _cap = max_submit_qty(instrument_id, "after_hours")
        if _cap is not None and qty > _cap:
            return _err(f"quantity={qty} 超盘后定价单笔申报上限 {_cap} 股/份（{instrument_id}）")
    elif qty % 100 != 0:
        return _err("quantity 必须为正数且为 100 的整数倍")
    payload: dict[str, Any] = {
        "instrument_id": instrument_id,
        "side": side,
        "quantity": qty,
        "source": "AI",
    }
    if account_id:
        payload["account_id"] = account_id
    if price is not None:
        px, px_err = finite_float(price, name="price", allow_none=False)
        if px_err:
            return _err(px_err)
        payload["price"] = px
    try:
        return await special.on_after_hours_place(payload)
    except Exception as e:
        logger.exception("after_hours_place_order 异常")
        return _err(str(e))


async def _batch_place(**kw: Any) -> dict[str, Any]:
    """批量盘后固定价格委托（薄包装 special_handler.on_after_hours_batch）."""
    allowed, reason = _gate_check()
    if not allowed:
        return _err(reason)
    special = _special()
    if special is None:
        return _err("dispatcher_not_wired")
    raw_orders = kw.get("orders")
    # BUG-J2-A01: 批量路径同样透传 account_id（语义同单笔）。
    account_id = str(kw.get("account_id") or "").strip() or None
    if not isinstance(raw_orders, list) or not raw_orders:
        return _err("orders 必须为非空列表")
    if len(raw_orders) > 100:
        return _err("单次批量委托不能超过 100 笔")
    cleaned: list[dict[str, Any]] = []
    for idx, item in enumerate(raw_orders):
        if not isinstance(item, dict):
            return _err(f"orders[{idx}] 必须为对象")
        instrument_id = str(item.get("instrument_id") or "").strip()
        side = str(item.get("side") or "").upper()
        if not instrument_id:
            return _err(f"orders[{idx}].instrument_id 必填")
        if side not in ("BUY", "SELL"):
            return _err(f"orders[{idx}].side 必须为 BUY 或 SELL")
        bqty, bq_err = int_shares(item.get("quantity"), name=f"orders[{idx}].quantity")
        if bq_err or bqty is None:
            # AR-06: 批量路径浮点/bool/NaN 股数同样拒绝
            return _err(bq_err or f"orders[{idx}].quantity 必填")
        qty = bqty
        if qty <= 0:
            return _err(f"orders[{idx}].quantity 必须为正整数")
        # BUG-J2-6R 入口口径同步（同单笔 _place_order）: 科创板 ≥200 股/份可
        # 1 股递增（D5/R2：is_sse_star_instrument 含 689）；创业板 100 股整数倍。
        if is_sse_star_instrument(instrument_id):
            if qty < 200:
                return _err(
                    f"orders[{idx}].quantity={qty} 低于科创板盘后申报下限 200 股/份（{instrument_id}）"
                )
        elif qty % 100 != 0:
            return _err(f"orders[{idx}].quantity 必须为正数且为 100 的整数倍")
        # D4/R4-4（2026-09-29）：盘后单笔申报上限 ≤1,000,000 —— 与 REST
        # `_validate_after_hours_order` 同口径的入口快拒（修前 AI 批量路径
        # 100 万以上一路透传，靠 Engine Manager 兜底，入口不对称）。
        _batch_cap = max_submit_qty(instrument_id, "after_hours")
        if _batch_cap is not None and qty > _batch_cap:
            return _err(
                f"orders[{idx}].quantity={qty} 超盘后定价单笔申报上限 {_batch_cap} 股/份"
                f"（{instrument_id}）"
            )
        entry: dict[str, Any] = {
            "instrument_id": instrument_id,
            "side": side,
            "quantity": qty,
        }
        if item.get("price") is not None:
            px, px_err = finite_float(item["price"], name=f"orders[{idx}].price", allow_none=False)
            if px_err:
                return _err(px_err)
            entry["price"] = px
        cleaned.append(entry)
    payload: dict[str, Any] = {"orders": cleaned, "source": "AI"}
    if account_id:
        payload["account_id"] = account_id
    try:
        return await special.on_after_hours_batch(payload)
    except Exception as e:
        logger.exception("after_hours_batch_place 异常")
        return _err(str(e))


# ---------------------------------------------------------------------------
# 注册入口
# ---------------------------------------------------------------------------


def register_all(dispatcher: Any) -> None:
    """注册盘后固定价格交易 AI 工具.

    dispatcher 需提供 ``_special_handler`` (写) 与 ``_after_hours_manager``
    (会话查询) 句柄，与 ``cash_management.register_all`` 同构。
    """
    global _dispatcher_resolver

    def _resolve_dispatcher() -> Any:
        return dispatcher

    _dispatcher_resolver = _resolve_dispatcher

    registry = get_tool_registry()

    # ---- 工具 1: 检查标的是否支持盘后 ----
    registry.register(
        ToolSchema(
            name="after_hours_check_eligible",
            description=(
                "判断指定标的是否支持 A 股盘后固定价格交易。"
                "仅科创板（688 股票 + 689 存托凭证，单位「份」）和创业板（30xxxx）支持，"
                "其余板块返回 eligible=false。"
                "纯本地静态判断，零延迟。"
            ),
            parameters={
                "type": "object",
                "properties": {
                    "instrument_id": p("string", "标的代码，如 688981.SH"),
                },
                "required": ["instrument_id"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "instrument_id": p("string", "回显标的代码"),
                    "eligible": p("boolean", "是否支持盘后固定价格交易"),
                    "board": p("string", "所属板块（科创板 / 创业板 / 空）"),
                    "error": p("string", "错误信息"),
                },
            },
            category="after_hours",
            latency_class="read_snapshot",
            side_effect="read",
            tags=["盘后", "科创板", "创业板", "查询"],
        ),
        handler=_check_eligible,
    )

    # ---- 工具 2: 盘后市场状态 ----
    registry.register(
        ToolSchema(
            name="after_hours_market_status",
            description=(
                "查询当前是否处于 A 股盘后固定价格交易窗口（交易日 15:05-15:30）。"
                "返回是否交易日、是否在窗口期、窗口起止时间。"
                "AI 编排在调用下单工具前应先调此工具确认窗口开放。"
            ),
            parameters={"type": "object", "properties": {}, "required": []},
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "is_trading_day": p("boolean", "今日是否 A 股交易日"),
                    "in_after_hours_window": p("boolean", "当前是否在盘后窗口内"),
                    "window_start": p("string", "窗口起始时间 HH:MM"),
                    "window_end": p("string", "窗口结束时间 HH:MM"),
                    "error": p("string", "错误信息"),
                },
            },
            category="after_hours",
            latency_class="ai_decision",
            side_effect="read",
            tags=["盘后", "市场状态", "查询"],
        ),
        handler=_market_status,
    )

    # ---- 工具 3: 当日 session 摘要 ----
    registry.register(
        ToolSchema(
            name="after_hours_session_status",
            description=(
                "查询当日盘后固定价格委托会话摘要：累计提交、成交、拒绝数量及最近 50 笔委托明细。"
                "用于 AI 在多笔下单后回查执行结果，或生成日终盘后交易报告。"
                "若 manager 未注入（非交易模式），返回 wired=false 但仍 success=true。"
            ),
            parameters={"type": "object", "properties": {}, "required": []},
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "wired": p("boolean", "盘后管理器是否已就绪"),
                    "trade_date": p("string", "交易日"),
                    "total_submitted": p("integer", "累计提交笔数"),
                    "total_filled": p("integer", "累计成交笔数"),
                    "total_rejected": p("integer", "累计拒单笔数"),
                    "orders": {
                        "type": "array",
                        "description": "最近 50 笔盘后委托",
                        "items": {
                            "type": "object",
                            "properties": {
                                "instrument_id": p("string", "标的代码"),
                                "side": p("string", "BUY / SELL"),
                                "quantity": p("integer", "委托数量"),
                                "price": p("number", "委托价格"),
                                "status": p("string", "状态"),
                                "order_id": p("string", "订单号"),
                                "filled_quantity": p("integer", "成交数量"),
                                "error": p("string", "错误信息"),
                            },
                        },
                    },
                    "error": p("string", "错误信息"),
                },
            },
            # RULING-5 (2026-09-28 用户裁决实施): 账户/资金/交易意图类读面收紧到
            # [trader,pm,admin] —— research 最小权出口 (DSH) 只服务研究数据,
            # 实盘账户明细不在其用途内; 单用户 admin/trader 登录不受影响。
            rbac_scope=["trader", "pm", "admin"],
            category="after_hours",
            latency_class="ai_decision",
            side_effect="read",
            tags=["盘后", "会话", "查询"],
        ),
        handler=_session_status,
    )

    # ---- 工具 4: 单笔盘后下单 ----
    registry.register(
        ToolSchema(
            name="after_hours_place_order",
            description=(
                "提交一笔 A 股盘后固定价格委托（科创板 688 股票 / 689 存托凭证，或创业板 30xxxx）。"
                "仅在交易日 15:05-15:30 窗口内有效。限价申报、成交价统一为当日收盘价："
                "买入限价不得低于收盘价，卖出限价不得高于收盘价；省略 price 时自动取收盘价。"
                "科创板单笔 200~1,000,000 股/份（超过 200 部分可按 1 股/份递增），"
                "创业板为 100 的整数倍。"
                "执行段经 special_handler.on_after_hours_place → AfterHoursTradingManager，"
                "与人工 IPC 命令同审计链。⚠️ 实盘操作，必经审批工作流。"
            ),
            parameters={
                "type": "object",
                "properties": {
                    "instrument_id": p("string", "标的代码，如 688981.SH 或 300750.SZ"),
                    "side": p("string", "买卖方向", enum=["BUY", "SELL"]),
                    "quantity": p(
                        "integer",
                        "委托数量（股）：科创板不低于 200 股、超过部分可 1 股递增；"
                        "创业板为 100 的整数倍",
                        minimum=100,
                    ),
                    "price": p(
                        "number",
                        "委托限价（元）；省略则取当日收盘价。买入限价须≥收盘价，"
                        "卖出限价须≤收盘价（违反则申报无效）。",
                        minimum=0,
                    ),
                    "account_id": p("string", "账户 ID，留空走默认账户"),
                },
                "required": ["instrument_id", "side", "quantity"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "instrument_id": p("string", "标的代码"),
                    "side": p("string", "方向"),
                    "quantity": p("integer", "委托数量"),
                    "price": p("number", "实际下单价"),
                    "close_price": p("number", "当日收盘价"),
                    "order_id": p("string", "订单号"),
                    "status": p("string", "状态：SUBMITTED / REJECTED"),
                    "error": p("string", "错误信息"),
                },
            },
            category="after_hours",
            latency_class="hft_path",
            side_effect="write",
            require_confirmation=True,
            # J7-AUTH-F01 (2026-09-28): 盘后实盘下单工具补 rbac_scope —— J57-11
            # 只覆盖 trading 全系, 本域漏网导致匿名/非 trader 角色三道 RBAC 全放行,
            # 叠加批预授权规则时免人工审批直接执行; 对齐 trading.py:710 同口径。
            rbac_scope=["trader"],
            rollback_tool="cancel_order",
            tags=["盘后", "下单", "科创板", "创业板", "需审批"],
            rate_limit="30/min",
            cost_estimate={"latency_ms": 80},
        ),
        handler=_place_order,
    )

    # ---- 工具 5: 批量盘后下单 ----
    registry.register(
        ToolSchema(
            name="after_hours_batch_place",
            description=(
                "批量提交 A 股盘后固定价格委托（最多 100 笔/次）。"
                "适用于策略日终统一调仓、AI 跨标的盘后建/平仓编排。"
                "每笔单独走 ``after_hours_place_order`` 同等校验与风控；"
                "返回每笔结果与 success_count 汇总。⚠️ 实盘操作，必经审批工作流。"
            ),
            parameters={
                "type": "object",
                "properties": {
                    "orders": {
                        "type": "array",
                        "description": "盘后委托列表",
                        "minItems": 1,
                        "maxItems": 100,
                        "items": {
                            "type": "object",
                            "properties": {
                                "instrument_id": p("string", "标的代码"),
                                "side": p("string", "BUY / SELL", enum=["BUY", "SELL"]),
                                "quantity": p(
                                    "integer",
                                    "委托数量：科创板 ≥200 股可 1 股递增；创业板 100 整数倍",
                                    minimum=100,
                                ),
                                "price": p("number", "委托限价（可选）", minimum=0),
                            },
                            "required": ["instrument_id", "side", "quantity"],
                        },
                    },
                    "account_id": p("string", "账户 ID，留空走默认账户"),
                },
                "required": ["orders"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "results": {
                        "type": "array",
                        "items": {"type": "object"},
                        "description": "每笔委托结果",
                    },
                    "success_count": p("integer", "成功笔数"),
                    "error": p("string", "错误信息"),
                },
            },
            category="after_hours",
            latency_class="hft_path",
            side_effect="write",
            require_confirmation=True,
            # J7-AUTH-F01 (2026-09-28): 同 after_hours_place_order, 批量盘后
            # 实盘下单补 rbac_scope (J57-11 未覆盖窗口)。
            rbac_scope=["trader"],
            rollback_tool="cancel_order",
            tags=["盘后", "批量下单", "需审批"],
            rate_limit="10/min",
            cost_estimate={"latency_ms": 500},
        ),
        handler=_batch_place,
    )

    logger.info(
        "盘后固定价格 AI 工具注册完成: %d tools",
        len(registry.list_tools(category="after_hours")),
    )


__all__ = ["register_all"]
