"""交易 AI 工具集 (Phase 1 S1.3, 2026-05-15).

将平台已有的下单 / 撤单 / 改单 / 平仓 / 算法单 / 篮子单接口暴露为 LLM 可调用的工具.
**所有写工具必经 PreTradeRiskPipeline**, 与人工命令完全同一条路径
(架构 §3.5 红线 R1).

工具清单 (8)
============
1. ``submit_order``                 —— 限价/市价单 (LIMIT / MARKET)
2. ``cancel_order``                 —— 按 order_id 撤单
3. ``modify_order``                 —— 改价/改数量 (撤后重下)
4. ``close_position``               —— 按方向平仓 (LONG / SHORT)
5. ``place_algo_order``             —— TWAP / VWAP / ICEBERG / POV 算法切片 (显式参数)
6. ``place_algo_order_by_preset``   —— 用命名模板启动算法切片 (LLM 友好版)
7. ``control_algo_order``           —— pause / resume / stop 已启动的算法单
8. ``submit_basket_order``          —— 一篮子标的批量下单 (legs 数组, 等额/等权/自定义)

红线对应
========
- **R1 HFT 延迟**: 工具调用 → IPC → ``CommandDispatcher`` → ``PreTradeRiskPipeline``
  → 当前激活通道, 与人工命令同路径, **执行段不退化**.
- **R1 latency_class=hft_path**: schema.validate() 强制要求 require_confirmation=True
- **R2 进程隔离**: 工具实现仍在 HFT Engine 进程内 (绑定 dispatcher); AI Service
  跨进程通过 ai_bridge IPC 路由
- **R3 双通道无感**: 工具不接受 channel 参数, 路由由 venue_router 决定

审批工作流 (Phase 1 S1.6)
=========================
所有写工具 ``require_confirmation=True``. 真实下单前必须经过审批工作流
(``approvals_pending`` 队列). Phase 1 S1.3 阶段先把工具接出来,
审批 UI 由 S1.6 配套实现.
"""

from __future__ import annotations

import logging
import math
from typing import Any

from ._common import err as _err, ok as _ok

from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p

# AI-P0-01 门控收敛到 ai_tools._live_gate 单一实现(真值口径对齐权威源)
from my_trader_pkg.ai_tools._live_gate import gate_check as _gate_check
from my_trader_pkg.ai_tools._validation import finite_float, int_shares

logger = logging.getLogger("hx.ai_tools.trading")


async def _gate_check_and_call(fn: Any, kw: dict[str, Any]) -> dict[str, Any]:
    """写工具门控包装 (A-004): 先过 live 门控, 通过后再调用实际处理函数.

    与 conditional / after_hours / cash_management 同层口径一致 —— dry-run
    (两开关均未严格置 1) 下 AI 写工具在第一道闸即被阻断, 不触达 dispatcher.
    """
    ok, reason = _gate_check()
    if not ok:
        return {"success": False, "error": reason}
    return await fn(**kw)


# ──────────────────────────────────────────────────────────────────
# 内部辅助 + dispatcher resolver
# ──────────────────────────────────────────────────────────────────


_dispatcher_resolver: Any = None
"""模块级 dispatcher 解析器, 由 ``register_all(dispatcher)`` 延迟绑定."""


def _resolve() -> Any | None:
    if _dispatcher_resolver is None:
        return None
    try:
        return _dispatcher_resolver()
    except Exception:
        return None


def _order_handler() -> Any | None:
    d = _resolve()
    if d is None:
        return None
    return getattr(d, "_order_handler", None)


def _int_param(
    value: Any,
    *,
    name: str,
    default: int,
    minimum: int,
) -> tuple[int | None, str | None]:
    """把可选整数参数解析为「falsy 回退缺省、有值必须精确整数」(J7-AUTH-F04).

    保持既有 falsy 回退契约 (``slices=0 → 10``, 见
    test_falsy_args_use_or_fallback killer); 收紧的是 J57-10 同根因面:
    拒 bool、拒浮点截断 (``slices=2.5`` 静默变 2 是审批展示值≠执行值)、
    拒 NaN/Inf 与不可解析值; 合法值钳 ``minimum`` 下限。
    """
    if value is None or value == "" or value == 0:
        return max(minimum, default), None
    if isinstance(value, bool):
        return None, f"{name} 必须为整数, got {value!r}"
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None, f"{name} 必须为数字, got {value!r}"
    if not math.isfinite(f) or not f.is_integer():
        return None, f"{name} 必须为整数, got {value!r}"
    return max(minimum, int(f)), None


# ──────────────────────────────────────────────────────────────────
# 工具实现
# ──────────────────────────────────────────────────────────────────


async def _submit_order(
    *,
    instrument_id: str,
    side: str,
    # 运行时 LLM/JSON 可传浮点 (schema 无强转) — 注解放宽, A-014 守卫在体内拒绝非整数
    quantity: int | float,
    price: float | None = None,
    order_type: str = "LIMIT",
    account_id: str | None = None,
    strategy_id: str | None = None,
    fat_finger_confirmed: bool = False,
    fat_finger_confirm_token: str | None = None,
    **_: Any,
) -> dict[str, Any]:
    """提交单笔订单. 走 ``on_submit_order`` 完整事前风控.

    - LIMIT 必须给 price; MARKET 可省略.
    - 触发 fat-finger 拦截时, 返回 ``fat_finger_requires_confirmation=True``
      与一次性 ``fat_finger_confirm_token``; 重试必须同时带
      ``fat_finger_confirmed=True`` 与该令牌 (24H-001, 令牌与订单上下文绑定,
      用后即焚, 仅凭自报布尔不再被引擎采信), 并经过审批 (Phase 1 S1.6).
    """
    handler = _order_handler()
    if handler is None:
        return _err("dispatcher_not_wired")
    instrument_id = str(instrument_id or "").strip().upper()  # A-022 归一化
    if not instrument_id:
        return _err("instrument_id is required")
    side_u = str(side or "").upper()
    if side_u not in ("BUY", "SELL"):
        return _err(f"side must be BUY or SELL, got {side!r}")
    qty, qty_err = int_shares(quantity, name="quantity")
    if qty_err or qty is None:
        # A-014: 浮点股数静默截断 (int(100.5)→100) 是资金路径活雷 → 显式拒绝;
        # AR-02: bool (int 子类) 同拒, int(True)=1 会把布尔开关变成 1 股委托
        return _err(qty_err or "quantity 必填")
    if qty <= 0:
        return _err("quantity must be > 0")
    ot = str(order_type or "LIMIT").upper()
    if ot not in ("LIMIT", "MARKET"):
        return _err(f"order_type must be LIMIT or MARKET, got {order_type!r}")
    if ot == "LIMIT" and price is None:
        return _err("LIMIT order requires price")

    payload: dict[str, Any] = {
        "instrument_id": instrument_id,
        "side": side_u,
        "quantity": qty,
        "order_type": ot,
        "fat_finger_confirmed": bool(fat_finger_confirmed),
        "source": "AI",
    }
    if price is not None:
        px, px_err = finite_float(price, name="price", allow_none=False)
        if px_err:
            return _err(px_err)
        payload["price"] = px
    if account_id:
        payload["account_id"] = account_id
    if strategy_id:
        payload["strategy_id"] = strategy_id
    # 24H-001 (2026-08-17): 引擎下发的一次性确认令牌透传 (仅凭自报布尔不再被采信)
    if fat_finger_confirm_token:
        payload["fat_finger_confirm_token"] = fat_finger_confirm_token

    try:
        return await handler.on_submit_order(payload)
    except Exception as e:
        logger.exception("AI submit_order 异常")
        return _err(str(e))


async def _cancel_order(
    *,
    order_id: str,
    account_id: str | None = None,
    **_: Any,
) -> dict[str, Any]:
    """按 order_id 撤单 (柜台单 id 或客户端单 id 均可, 由执行端解析).

    XA-037 (2026-08-16): 撤单**刻意不过** AI 层 live 门控 —— 降险通道优先
    (同 conditional_cancel: 软急停期间 AI 必须仍能撤掉在途单, 否则恢复 live
    时残留订单可能在无人预期下继续成交); 真实下单防线由下游 order_handler
    风控链 + 执行层 live guard 兜底 (A-004 同款双保险).
    """
    handler = _order_handler()
    if handler is None:
        return _err("dispatcher_not_wired")
    if not order_id:
        return _err("order_id is required")
    payload: dict[str, Any] = {"order_id": str(order_id), "source": "AI"}
    if account_id:
        payload["account_id"] = account_id
    try:
        return await handler.on_cancel_order(payload)
    except Exception as e:
        logger.exception("AI cancel_order 异常")
        return _err(str(e))


async def _modify_order(
    *,
    order_id: str,
    new_price: float | None = None,
    # 运行时可传浮点 — 注解放宽, A-014 守卫在体内拒绝非整数
    new_quantity: int | float | None = None,
    account_id: str | None = None,
    **_: Any,
) -> dict[str, Any]:
    """改价 / 改数量 (底层为撤后重下, 由执行端实现).

    至少需要给 new_price / new_quantity 其中之一.
    """
    handler = _order_handler()
    if handler is None:
        return _err("dispatcher_not_wired")
    if not order_id:
        return _err("order_id is required")
    if new_price is None and new_quantity is None:
        return _err("new_price 或 new_quantity 至少给一个")
    payload: dict[str, Any] = {"order_id": str(order_id), "source": "AI"}
    if new_price is not None:
        np_val, np_err = finite_float(new_price, name="new_price", allow_none=False)
        if np_err:
            return _err(np_err)
        payload["new_price"] = np_val
    if new_quantity is not None:
        nq, nq_err = int_shares(new_quantity, name="new_quantity")
        if nq_err or nq is None:
            # A-014 + AR-02: 浮点截断/bool 同拒 (统一经 int_shares 单一实现)
            return _err(nq_err or "new_quantity 必填")
        if nq <= 0:
            # A-014: 0/负数改单量必须拒绝 (旧实现直接透传下游)
            return _err("new_quantity must be > 0")
        payload["new_quantity"] = nq
    if account_id:
        payload["account_id"] = account_id
    try:
        return await handler.on_modify_order(payload)
    except Exception as e:
        logger.exception("AI modify_order 异常")
        return _err(str(e))


async def _close_position(
    *,
    instrument_id: str,
    side: str,
    quantity: int | None = None,
    account_id: str | None = None,
    **_: Any,
) -> dict[str, Any]:
    """按 (instrument_id, side) 平仓; quantity 不传 = 全平."""
    handler = _order_handler()
    if handler is None:
        return _err("dispatcher_not_wired")
    if not instrument_id:
        return _err("instrument_id is required")
    side_u = str(side or "").upper()
    if side_u not in ("LONG", "SHORT"):
        return _err(f"side must be LONG or SHORT, got {side!r}")
    payload: dict[str, Any] = {
        "symbol": instrument_id,
        "side": side_u,
        "source": "AI",
    }
    if quantity is not None:
        # AR-06: 平仓股数与下单同口径 —— 浮点/bool/NaN 拒绝 (旧 int() 静默截断)
        cq, cq_err = int_shares(quantity, name="quantity")
        if cq_err or cq is None:
            return _err(cq_err or "quantity 必填")
        payload["quantity"] = cq
    if account_id:
        payload["account_id"] = account_id
    try:
        return await handler.on_close_position(payload)
    except Exception as e:
        logger.exception("AI close_position 异常")
        return _err(str(e))


async def _place_algo_order(
    *,
    instrument_id: str,
    side: str,
    # 运行时可传浮点 — 注解放宽, J57-10 守卫在体内拒绝非整数 (与 A-014 同口径)
    total_qty: int | float,
    algo_type: str,
    slices: int = 10,
    duration_sec: int = 1800,
    display_qty: int = 100,
    price_limit: float | None = None,
    notes: str | None = None,
    **_: Any,
) -> dict[str, Any]:
    """启动算法单 (TWAP / VWAP / ICEBERG / POV).

    - slices: 切片数 (≥ 2)
    - duration_sec: 总持续秒数 (≥ 60)
    - display_qty: ICEBERG 显示数量
    - price_limit: 限价上限 (BUY 不超过) / 下限 (SELL 不低于); 可空
    """
    handler = _order_handler()
    if handler is None:
        return _err("dispatcher_not_wired")
    if not instrument_id:
        return _err("instrument_id is required")
    side_u = str(side or "").upper()
    if side_u not in ("BUY", "SELL"):
        return _err(f"side must be BUY or SELL, got {side!r}")
    at = str(algo_type or "").upper()
    if at not in ("TWAP", "VWAP", "ICEBERG", "POV"):
        return _err(f"algo_type must be TWAP/VWAP/ICEBERG/POV, got {algo_type!r}")
    # J57-10 (2026-09-22): total_qty 裸 int() 静默截断 (int(100.5)→100) 是资金
    # 路径活雷 —— 统一经 int_shares (A-014 + AR-02 口径, 与 submit/modify/
    # close/basket 的 quantity 同实现): 浮点截断/bool/NaN/Inf 全拒。
    total, total_err = int_shares(total_qty, name="total_qty")
    if total_err or total is None:
        return _err(total_err or "total_qty 必填")
    if total <= 0:
        return _err("total_qty must be > 0")

    # J7-AUTH-F04 (2026-09-28): 切片/时长/显示量此前裸 int() —— 2.5→2 截断、
    # True→max 下限、0 语义被 ``or`` 吞 —— 统一走 _int_param (int_shares 同口径)。
    slices_v, slices_err = _int_param(slices, name="slices", default=10, minimum=2)
    if slices_err or slices_v is None:
        return _err(slices_err or "slices 必填")
    duration_v, duration_err = _int_param(
        duration_sec, name="duration_sec", default=1800, minimum=60
    )
    if duration_err or duration_v is None:
        return _err(duration_err or "duration_sec 必填")
    display_v, display_err = _int_param(display_qty, name="display_qty", default=100, minimum=100)
    if display_err or display_v is None:
        return _err(display_err or "display_qty 必填")

    algo: dict[str, Any] = {
        "type": at,
        "symbol": instrument_id,
        "side": side_u,
        "total_qty": total,
        "slices": slices_v,
        "duration_sec": duration_v,
        "display_qty": display_v,
    }
    if price_limit is not None:
        pl, pl_err = finite_float(price_limit, name="price_limit", allow_none=False)
        if pl_err:
            return _err(pl_err)
        algo["price_limit"] = pl
    if notes:
        algo["notes"] = str(notes)[:200]
    payload = {"algo": algo, "source": "AI"}

    try:
        return await handler.on_algo_start(payload)
    except Exception as e:
        logger.exception("AI place_algo_order 异常")
        return _err(str(e))


# XA-031 (2026-08-16): preset 模板枚举模块级单例 —— register_all 注册时填充,
# _place_algo_order_by_preset 执行时读取 (空 = 模板不可用 → 非空 preset fail-closed).
_PRESET_ENUM: list[str] = []


async def _place_algo_order_by_preset(
    *,
    instrument_id: str,
    side: str,
    # 运行时可传浮点 — 注解放宽, J57-10 守卫在体内拒绝非整数 (与 A-014 同口径)
    total_qty: int | float,
    preset: str,
    price_limit: float | None = None,
    notes: str | None = None,
    duration_sec_override: int | None = None,
    **_: Any,
) -> dict[str, Any]:
    """根据命名模板启动算法切片单 (LLM 友好版).

    比 ``place_algo_order`` 更人话: 只需选 preset + 必填三项
    (instrument_id / side / total_qty), 其余参数由模板提供.
    可选 ``duration_sec_override`` 覆盖模板默认时长.

    模板列表见 ``algo_presets.list_presets()`` (GET /api/algo/presets).
    """
    handler = _order_handler()
    if handler is None:
        return _err("dispatcher_not_wired")
    if not instrument_id:
        return _err("instrument_id is required")
    side_u = str(side or "").upper()
    if side_u not in ("BUY", "SELL"):
        return _err(f"side must be BUY or SELL, got {side!r}")
    # J57-10 (2026-09-22): 与 _place_algo_order 同口径 —— int_shares 统一拒绝
    # 浮点截断/bool/NaN/Inf, 不再裸 int() 静默截断。
    total, total_err = int_shares(total_qty, name="total_qty")
    if total_err or total is None:
        return _err(total_err or "total_qty 必填")
    if total <= 0:
        return _err("total_qty must be > 0")

    if price_limit is not None:
        pl, pl_err = finite_float(price_limit, name="price_limit", allow_none=False)
        if pl_err:
            return _err(pl_err)

    # XA-031 (2026-08-16): preset 模板枚举不可用 (algo_presets 导入失败 →
    # _PRESET_ENUM=[]) 时, 明确拒绝任意非空 preset —— 不依赖 apply_preset 的
    # KeyError 兜底 (fail-closed 语义清晰化, 与「模板白名单」声明一致).
    if not _PRESET_ENUM and preset:
        return _err("preset templates unavailable (algo_presets 导入失败), 拒绝执行")

    try:
        from my_trader_pkg.execution.algo_presets import apply_preset

        overrides: dict[str, Any] = {}
        if duration_sec_override is not None:
            # J7-AUTH-F04: preset 路径同口径 —— 裸 int() 截断收口
            dur_v, dur_err = _int_param(
                duration_sec_override, name="duration_sec_override", default=1800, minimum=60
            )
            if dur_err or dur_v is None:
                return _err(dur_err or "duration_sec_override 必填")
            overrides["duration_sec"] = dur_v
        algo = apply_preset(
            str(preset),
            symbol=instrument_id,
            side=side_u,
            total_qty=total,
            price_limit=pl if price_limit is not None else None,
            notes=notes or "",
            overrides=overrides,
        )
    except KeyError:
        return _err(f"unknown preset: {preset!r}")
    except (ValueError, TypeError) as e:
        return _err(str(e))

    payload = {"algo": algo, "source": "AI"}
    try:
        return await handler.on_algo_start(payload)
    except Exception as e:
        logger.exception("AI place_algo_order_by_preset 异常")
        return _err(str(e))


async def _submit_basket_order(
    *,
    legs: list[dict[str, Any]],
    allocation_mode: str = "custom",
    total_amount: float | None = None,
    account_id: str | None = None,
    strategy_id: str | None = None,
    notes: str = "",
    **_: Any,
) -> dict[str, Any]:
    """一篮子标的批量下单 (BasketView 的 AI 版).

    Parameters
    ----------
    legs : list[dict]
        每条 leg 至少含 ``instrument_id`` / ``side`` / ``quantity``,
        可选 ``price`` (限价兜底, 缺省走市价) / ``weight`` (用于 equal_weight).
    allocation_mode : str
        ``equal_amount`` / ``equal_weight`` / ``custom``. 后两者要求 ``total_amount``.
    total_amount : float | None
        等额/等权模式下用来按 leg 数量平摊或按 weight 派生 quantity.
        custom 模式下忽略, 用 legs 自带 quantity.
    notes : str
        篮子级备注; 单笔订单备注自动追加 ``[basket:i/n]`` 序号.

    Returns
    -------
    dict
        ``{success, submitted: [{instrument_id, order_id|error}], failed_count}``.
        部分成功也返回 success=True, 调用方按 submitted 内单条状态汇报.

    红线
    ----
    - 每条 leg 仍走 ``handler.on_submit_order`` 完整 PreTradeRiskPipeline,
      没有任何快路径; 篮子层只是循环封装.
    - 篮子总金额校验只是 hint, 真正的合规限额由 PreTradeRiskPipeline 兜底.
    """
    handler = _order_handler()
    if handler is None:
        return _err("dispatcher_not_wired")
    if not isinstance(legs, list) or not legs:
        return _err("legs must be a non-empty list")
    if len(legs) > 100:
        # A-015: 单次审批的腿数上限 (与 after_hours 批量 100 笔同口径),
        # 防止一条预授权/审批覆盖任意多标的的放大面
        return _err("legs 数量不能超过 100")
    mode = str(allocation_mode or "custom").lower()
    if mode not in ("equal_amount", "equal_weight", "custom"):
        return _err(
            f"allocation_mode must be equal_amount/equal_weight/custom, got {allocation_mode!r}"
        )
    total_amount_v: float | None = None
    if mode in ("equal_amount", "equal_weight"):
        ta, ta_err = finite_float(total_amount, name="total_amount", allow_none=False)
        if ta_err:
            return _err(ta_err)
        if ta is None or ta <= 0:
            return _err(f"{mode} 模式必须传 total_amount > 0")
        total_amount_v = ta

    submitted: list[dict[str, Any]] = []
    failed_count = 0
    n = len(legs)
    base_amount = float(total_amount_v or 0)

    for idx, leg in enumerate(legs):
        leg_any: Any = leg  # 运行时载荷可能违约
        if not isinstance(leg_any, dict):
            submitted.append({"index": idx, "error": "leg must be a dict"})
            failed_count += 1
            continue
        iid = str(leg.get("instrument_id") or leg.get("symbol") or "").strip().upper()
        side_u = str(leg.get("side") or "").upper()
        if not iid or side_u not in ("BUY", "SELL"):
            submitted.append(
                {"index": idx, "instrument_id": iid, "error": "invalid instrument_id/side"}
            )
            failed_count += 1
            continue

        price = leg.get("price")
        if price is not None:
            # AR-03: allow_none=False —— 空串不得经"缺省"语义转 None → MARKET
            # (旧实现 float('') 抛 ValueError 该 leg 失败, 语义必须保持拒绝)
            price, price_err = finite_float(price, name="price", allow_none=False)
            if price_err:
                submitted.append({"index": idx, "instrument_id": iid, "error": price_err})
                failed_count += 1
                continue

        if mode == "custom":
            # AR-06: 浮点/bool 股数拒绝 (旧 int() 静默截断), 错误入 submitted
            lq, lq_err = int_shares(leg.get("quantity"), name=f"legs[{idx}].quantity")
            qty = lq if lq is not None else 0
            if lq_err:
                submitted.append({"index": idx, "instrument_id": iid, "error": lq_err})
                failed_count += 1
                continue
        elif mode == "equal_amount":
            per_amount = base_amount / n
            if price and price > 0:
                qty = int(per_amount / price // 100) * 100
            else:
                submitted.append(
                    {
                        "index": idx,
                        "instrument_id": iid,
                        "error": "equal_amount 模式 leg 必须给 price",
                    }
                )
                failed_count += 1
                continue
        else:  # equal_weight
            try:
                weight = float(leg.get("weight") or (1.0 / n))
            except Exception:
                weight = 1.0 / n
            per_amount = base_amount * weight
            if price and price > 0:
                qty = int(per_amount / price // 100) * 100
            else:
                submitted.append(
                    {
                        "index": idx,
                        "instrument_id": iid,
                        "error": "equal_weight 模式 leg 必须给 price",
                    }
                )
                failed_count += 1
                continue

        if qty <= 0:
            submitted.append({"index": idx, "instrument_id": iid, "error": "quantity <= 0"})
            failed_count += 1
            continue

        order_type = "LIMIT" if price is not None and price > 0 else "MARKET"
        leg_notes = f"[basket:{idx + 1}/{n}] {notes}".strip()
        payload: dict[str, Any] = {
            "instrument_id": iid,
            "side": side_u,
            "quantity": qty,
            "order_type": order_type,
            "source": "AI",
            "notes": leg_notes[:200],
        }
        if order_type == "LIMIT":
            payload["price"] = price
        if account_id:
            payload["account_id"] = account_id
        if strategy_id:
            payload["strategy_id"] = strategy_id

        try:
            res = await handler.on_submit_order(payload)
        except Exception as e:
            logger.exception("AI submit_basket_order leg %d 异常", idx)
            res = _err(str(e))

        entry: dict[str, Any] = {"index": idx, "instrument_id": iid, "quantity": qty}
        if isinstance(res, dict) and res.get("success"):
            entry["order_id"] = res.get("order_id") or res.get("client_order_id") or ""
        else:
            failed_count += 1
            entry["error"] = (
                (res or {}).get("error", "unknown") if isinstance(res, dict) else "submit_failed"
            )
        submitted.append(entry)

    return _ok(submitted=submitted, failed_count=failed_count, total=n)


async def _control_algo_order(
    *,
    algo_id: str,
    action: str,
    **_: Any,
) -> dict[str, Any]:
    """控制已启动的算法单 (pause / resume / stop)."""
    handler = _order_handler()
    if handler is None:
        return _err("dispatcher_not_wired")
    if not algo_id:
        return _err("algo_id is required")
    a = str(action or "").lower()
    if a not in ("pause", "resume", "stop"):
        return _err(f"action must be pause/resume/stop, got {action!r}")
    payload = {"id": algo_id, "source": "AI"}
    try:
        if a == "pause":
            return await handler.on_algo_pause(payload)
        if a == "resume":
            return await handler.on_algo_resume(payload)
        return await handler.on_algo_stop(payload)
    except Exception as e:
        logger.exception("AI control_algo_order 异常")
        return _err(str(e))


# ──────────────────────────────────────────────────────────────────
# 注册入口
# ──────────────────────────────────────────────────────────────────


def register_all(dispatcher: Any) -> None:
    """注册交易写工具 (Phase 1 S1.3).

    dispatcher 必传 (区别于只读工具); 通过其 ``_order_handler`` 进入 IPC 路径.
    """
    global _dispatcher_resolver

    def _resolve_dispatcher() -> None:
        return dispatcher

    _dispatcher_resolver = _resolve_dispatcher

    registry = get_tool_registry()

    # ── 1. submit_order ──────────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="submit_order",
            description=(
                "提交单笔订单 (LIMIT / MARKET). 触发完整事前风控: 限制名单 + "
                "fat-finger + 投资限制 + 合规限额. 命中 fat-finger 时返回 "
                "fat_finger_requires_confirmation=true, 调用方需经审批后带 "
                "fat_finger_confirmed=true 重试. 24H-001 (2026-08-17): 重试"
                "必须同时原样带回首次拒绝 ack 下发的一次性确认令牌 "
                "fat_finger_confirm_token (与账户/标的/数量绑定, 用后即焚), "
                "仅凭自报布尔不再被引擎采信. 路由由 venue_router 决定, "
                "调用方不感知双通道."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "instrument_id": p("string", "标的代码 XXXXXX.SH/SZ/BJ"),
                    "side": p("string", "买卖方向 BUY / SELL", enum=["BUY", "SELL"]),
                    "quantity": p(
                        "integer",
                        "委托数量 (股, 整数; 整手/板块递增规则由执行端风控校验)",
                        minimum=1,
                    ),
                    "price": p("number", "限价 (LIMIT 必填)", minimum=0),
                    "order_type": p(
                        "string",
                        "订单类型, 默认 LIMIT",
                        enum=["LIMIT", "MARKET"],
                        default="LIMIT",
                    ),
                    "account_id": p("string", "账户 ID, 留空走默认账户"),
                    "strategy_id": p("string", "归属策略 ID, 用于审计"),
                    "fat_finger_confirmed": p(
                        "boolean",
                        "fat-finger 二次确认; 审批通过即视为人工二次确认 (A-021 口径)",
                        default=False,
                    ),
                    # 24H-001 (2026-08-17): 引擎不再裸信任自报布尔 —— 重提必须
                    # 携带首次拒绝 ack 下发的一次性确认令牌 (与订单上下文绑定).
                    "fat_finger_confirm_token": p(
                        "string",
                        "胖手指二次确认一次性令牌; 首次提交被拒时引擎返回, "
                        "重提时与 fat_finger_confirmed=true 一起原样带回 (用后即焚)",
                    ),
                },
                "required": ["instrument_id", "side", "quantity"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "order_id": p("string"),
                    "client_order_id": p("string"),
                    "error": p("string"),
                    "fat_finger_triggered": p("boolean"),
                    "fat_finger_reason": p("string"),
                    "fat_finger_requires_confirmation": p("boolean"),
                    # 24H-001: 拒绝 ack 下发的一次性确认令牌, 重提时须原样带回
                    "fat_finger_confirm_token": p("string"),
                    "compliance_blocked": p("boolean"),
                },
            },
            category="trading",
            latency_class="hft_path",
            side_effect="write",
            audit_level="worm",
            require_confirmation=True,
            # J57-11 (2026-09-22): 交易全系写工具补 rbac_scope, 对齐兄弟写域
            # (cash_management / conditional 均限 ["trader"])。行为变化: 此前
            # rbac_scope 空 = 任意角色过 RBAC; 现匿名 (caller_role=None) 与
            # 非 trader 角色在 registry 提交期/批准期均被拒 (审批闸不再是唯一防线)。
            rbac_scope=["trader"],
            rollback_tool="cancel_order",
            tags=["下单", "submit_order", "需审批"],
            rate_limit="30/min",
            cost_estimate={"latency_ms": 50},
        ),
        handler=lambda **kw: _gate_check_and_call(_submit_order, kw),
    )

    # ── 2. cancel_order ──────────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="cancel_order",
            description=(
                "按 order_id 撤销订单. 柜台单 id 或客户端单 id 均可. 已成交订单撤单会返回错误."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "order_id": p("string", "订单 ID"),
                    "account_id": p("string", "账户 ID"),
                },
                "required": ["order_id"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "error": p("string"),
                },
            },
            category="trading",
            latency_class="hft_path",
            side_effect="write",
            audit_level="worm",
            require_confirmation=True,
            rbac_scope=["trader"],
            tags=["撤单", "cancel_order", "需审批"],
            rate_limit="60/min",
            cost_estimate={"latency_ms": 30},
        ),
        handler=_cancel_order,
    )

    # A-004 豁免说明: cancel_order 刻意不过 live 门控 —— 撤单是风险收缩动作,
    # 软急停 (撤掉实盘开关) 期间 AI 必须仍能撤单, 否则残留挂单可能在不被预期
    # 时成交 (降险通道优先, 与 conditional_cancel 同口径理由).

    # ── 3. modify_order ──────────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="modify_order",
            description=(
                "改价/改数量 (底层撤后重下). 至少给 new_price 或 new_quantity 其一. "
                "原订单会被撤销, 新订单以原 order_id 关联到审计链."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "order_id": p("string", "原订单 ID"),
                    "new_price": p("number", "新限价", minimum=0),
                    "new_quantity": p("integer", "新数量", minimum=1),
                    "account_id": p("string", "账户 ID"),
                },
                "required": ["order_id"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "new_order_id": p("string"),
                    "error": p("string"),
                },
            },
            category="trading",
            latency_class="hft_path",
            side_effect="write",
            audit_level="worm",
            require_confirmation=True,
            rbac_scope=["trader"],
            rollback_tool="cancel_order",
            tags=["改单", "modify_order", "需审批"],
            rate_limit="30/min",
            cost_estimate={"latency_ms": 60},
        ),
        handler=lambda **kw: _gate_check_and_call(_modify_order, kw),
    )

    # ── 4. close_position ────────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="close_position",
            description=(
                "按 (instrument_id, side) 平仓. quantity 不传表示全平. "
                "实际成交价由市场决定, 平仓单默认走市价 (执行端可配限价兜底)."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "instrument_id": p("string", "标的代码 XXXXXX.SH/SZ/BJ"),
                    "side": p("string", "当前持仓方向", enum=["LONG", "SHORT"]),
                    "quantity": p("integer", "平仓数量; 不传则全平", minimum=1),
                    "account_id": p("string", "账户 ID"),
                },
                "required": ["instrument_id", "side"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "order_id": p("string"),
                    "error": p("string"),
                },
            },
            category="trading",
            latency_class="hft_path",
            side_effect="write",
            audit_level="worm",
            require_confirmation=True,
            rbac_scope=["trader"],
            tags=["平仓", "close_position", "需审批"],
            rate_limit="30/min",
        ),
        handler=lambda **kw: _gate_check_and_call(_close_position, kw),
    )

    # ── 5. place_algo_order ──────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="place_algo_order",
            description=(
                "启动算法切片单 (TWAP / VWAP / ICEBERG / POV). "
                "duration_sec ≥ 60, slices ≥ 2. 返回 algo id 供后续 control_algo_order 操作. "
                "切片执行过程中每片都走 PreTradeRiskPipeline."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "instrument_id": p("string", "标的代码"),
                    "side": p("string", "BUY / SELL", enum=["BUY", "SELL"]),
                    "total_qty": p("integer", "总数量", minimum=1),
                    "algo_type": p(
                        "string",
                        "算法类型",
                        enum=["TWAP", "VWAP", "ICEBERG", "POV"],
                    ),
                    "slices": p("integer", "切片数 ≥ 2", minimum=2, default=10),
                    "duration_sec": p("integer", "总持续秒数 ≥ 60", minimum=60, default=1800),
                    "display_qty": p("integer", "ICEBERG 显示数量", minimum=100, default=100),
                    "price_limit": p("number", "限价兜底 (BUY 上限 / SELL 下限)"),
                    "notes": p("string", "备注 (≤200 字)"),
                },
                "required": ["instrument_id", "side", "total_qty", "algo_type"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "id": p("string", "算法单 id"),
                    "error": p("string"),
                },
            },
            category="trading",
            latency_class="hft_path",
            side_effect="write",
            audit_level="worm",
            require_confirmation=True,
            rbac_scope=["trader"],
            rollback_tool="control_algo_order",
            tags=["算法单", "TWAP", "VWAP", "ICEBERG", "POV", "需审批"],
            rate_limit="10/min",
            cost_estimate={"latency_ms": 100},
        ),
        handler=lambda **kw: _gate_check_and_call(_place_algo_order, kw),
    )

    # ── 5b. place_algo_order_by_preset ──────────────────────────────
    # XA-031 (2026-08-16): 枚举进模块级单例 —— handler 与 schema 共用同一事实
    # (局部变量使 handler 无法在「模板不可用」时 fail-closed 拒绝).
    global _PRESET_ENUM
    try:
        from my_trader_pkg.execution.algo_presets import preset_ids as _preset_ids

        _PRESET_ENUM = _preset_ids()
    except Exception:
        _PRESET_ENUM = []
    registry.register(
        ToolSchema(
            name="place_algo_order_by_preset",
            description=(
                "用命名模板启动算法切片单 (TWAP / VWAP / ICEBERG / POV 的语义化别名). "
                "比 place_algo_order 更人话: 只需选 preset + 必填 instrument_id/side/total_qty. "
                "preset 可选: gentle_buy_30m (温和建仓 30 分钟 TWAP), "
                "urgent_unwind_5m (紧急清仓 5 分钟 ICEBERG), "
                "dark_pool_hide_60m (盘口隐藏 60 分钟 ICEBERG), "
                "midday_twap_60m (午盘 TWAP 60 分钟), "
                "vwap_market_30m (VWAP 跟市 30 分钟), "
                "pov_chase_15m (POV 跟量 15 分钟), "
                "quick_buy_3m (快速建仓 3 分钟 TWAP 5 片), "
                "slow_unwind_2h (慢速清仓 2 小时 TWAP 40 片), "
                "closing_vwap_20m (收盘 VWAP 20 分钟), "
                "iceberg_lunch_45m (午盘冰山 45 分钟). "
                "可选 duration_sec_override 覆盖默认时长."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "instrument_id": p("string", "标的代码"),
                    "side": p("string", "BUY / SELL", enum=["BUY", "SELL"]),
                    "total_qty": p("integer", "总数量", minimum=1),
                    "preset": p(
                        "string",
                        "算法模板 id",
                        enum=_PRESET_ENUM or None,
                    ),
                    "price_limit": p("number", "限价兜底 (BUY 上限 / SELL 下限)"),
                    "notes": p("string", "备注 (≤200 字)"),
                    "duration_sec_override": p(
                        "integer",
                        "覆盖模板默认 duration_sec, 不传则用模板默认",
                        minimum=60,
                    ),
                },
                "required": ["instrument_id", "side", "total_qty", "preset"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "id": p("string", "算法单 id"),
                    "error": p("string"),
                },
            },
            category="trading",
            latency_class="hft_path",
            side_effect="write",
            audit_level="worm",
            require_confirmation=True,
            rbac_scope=["trader"],
            rollback_tool="control_algo_order",
            tags=["算法单", "preset", "模板", "需审批"],
            rate_limit="10/min",
            cost_estimate={"latency_ms": 100},
        ),
        handler=lambda **kw: _gate_check_and_call(_place_algo_order_by_preset, kw),
    )

    # ── 6. control_algo_order ────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="control_algo_order",
            description=(
                "控制已启动的算法单: pause (暂停切片) / resume (恢复) / stop (终止剩余切片). "
                "stop 是不可逆的, 已完成的成交不撤销."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "algo_id": p("string", "算法单 id"),
                    "action": p(
                        "string",
                        "操作",
                        enum=["pause", "resume", "stop"],
                    ),
                },
                "required": ["algo_id", "action"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "id": p("string"),
                    "status": p("string"),
                    "error": p("string"),
                },
            },
            category="trading",
            latency_class="hft_path",
            side_effect="write",
            audit_level="worm",
            require_confirmation=True,
            rbac_scope=["trader"],
            tags=["算法单", "控制", "pause", "resume", "stop", "需审批"],
            rate_limit="30/min",
        ),
        handler=lambda **kw: _gate_check_and_call(_control_algo_order, kw),
    )

    # ── 7. submit_basket_order ───────────────────────────────────────
    registry.register(
        ToolSchema(
            name="submit_basket_order",
            description=(
                "一篮子标的批量下单 (BasketView 的 AI 版). 每条 leg 仍走完整 "
                "PreTradeRiskPipeline, 没有快路径; 篮子层只是循环封装. "
                "allocation_mode: equal_amount (等额, 每只 total_amount/n), "
                "equal_weight (等权, 按 leg.weight 派生 quantity), custom (用 leg 自带 quantity). "
                "等额/等权模式下 leg 必须给 price 用于派生 quantity. "
                "部分成功也返回 success=true, 调用方按 submitted 内单条状态汇报."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "legs": {
                        "type": "array",
                        "description": "篮子标的列表 (≥1 条)",
                        "minItems": 1,
                        "items": {
                            "type": "object",
                            "properties": {
                                "instrument_id": p("string", "标的代码"),
                                "side": p("string", "BUY / SELL", enum=["BUY", "SELL"]),
                                "quantity": p("integer", "数量 (custom 模式必填)", minimum=1),
                                "price": p("number", "限价 (等额/等权模式必填)", minimum=0),
                                "weight": p(
                                    "number", "权重 0~1 (equal_weight 模式用)", minimum=0, maximum=1
                                ),
                            },
                            "required": ["instrument_id", "side"],
                        },
                    },
                    "allocation_mode": p(
                        "string",
                        "分配模式",
                        enum=["equal_amount", "equal_weight", "custom"],
                        default="custom",
                    ),
                    "total_amount": p("number", "篮子总金额 (等额/等权模式必填)", minimum=0),
                    "account_id": p("string", "账户 ID"),
                    "strategy_id": p("string", "归属策略 ID"),
                    "notes": p("string", "篮子级备注 (≤200 字)"),
                },
                "required": ["legs"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "submitted": p("array", "每 leg 的下单结果"),
                    "failed_count": p("integer", "失败 leg 数"),
                    "total": p("integer", "总 leg 数"),
                    "error": p("string"),
                },
            },
            category="trading",
            latency_class="hft_path",
            side_effect="write",
            audit_level="worm",
            require_confirmation=True,
            rbac_scope=["trader"],
            tags=["篮子单", "basket", "批量下单", "需审批"],
            rate_limit="5/min",
            cost_estimate={"latency_ms": 500},
        ),
        handler=lambda **kw: _gate_check_and_call(_submit_basket_order, kw),
    )

    logger.info("AI 交易写工具已注册 (8 个)")


__all__ = ["register_all"]
