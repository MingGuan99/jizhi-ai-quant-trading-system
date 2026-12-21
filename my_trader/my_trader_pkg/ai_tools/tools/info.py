"""账户 / 持仓 / 策略 / 订单 信息查询 AI 工具集 (Phase 1 S1.2, 2026-05-15).

将平台已有的账户、持仓、策略与隔夜订单查询能力包装为 LLM 可调用的工具.
所有工具均为**只读**, ``side_effect="read"``, ``latency_class="read_snapshot"``.

工具清单 (5)
============
1. ``query_account``           —— 资金状态 (可用/总资产/市值/未实现 PnL)
2. ``query_position``          —— 单标的或全量持仓快照
3. ``query_strategies``        —— 运行中的策略实例列表
4. ``query_strategy_stats``    —— 策略聚合统计 (总数/分状态/累计 PnL)
5. ``query_overnight_orders``  —— 隔夜订单队列 (代替"实时活跃订单";
   实时订单 Phase 1 暂未提供 ToolRegistry 入口, 走原 IPC 命令)

红线对应
========
- R1: 仅读 PositionStore / PortfolioAccess / strategy_marketplace 单例, 不进 HFT 热路径
- R2: 工具的源数据从 HFT/Worker 域共享单例读, 跨进程通过 ai_bridge IPC 路由
- R3: 工具不区分通道; PortfolioAccess.get_all_positions 是双通道合并视图
"""

from __future__ import annotations

import logging
from typing import Any

from ._common import err as _err, ok as _ok

from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p

logger = logging.getLogger("hx.ai_tools.info")


# ──────────────────────────────────────────────────────────────────
# 内部辅助
# ──────────────────────────────────────────────────────────────────


def _to_float(v: Any) -> float | None:
    if v is None:
        return None
    try:
        return float(v)
    except Exception:
        return None


def _snapshot_to_dict(snap: Any) -> dict[str, Any]:
    """将 PositionSnapshot 转换为 LLM 友好的 dict."""
    return {
        "instrument_id": getattr(snap, "instrument_id", ""),
        "net_quantity": _to_float(getattr(snap, "net_quantity", 0)),
        "long_quantity": _to_float(getattr(snap, "long_quantity", 0)),
        "short_quantity": _to_float(getattr(snap, "short_quantity", 0)),
        "avg_price": _to_float(getattr(snap, "avg_price", 0)),
        "cost": _to_float(getattr(snap, "cost", 0)),
        "realized_pnl": _to_float(getattr(snap, "realized_pnl", 0)),
        "unrealized_pnl": _to_float(getattr(snap, "unrealized_pnl", 0)),
        "last_update_ns": int(getattr(snap, "last_update_ns", 0)),
        "source": str(getattr(snap, "source", "")),
        "version": int(getattr(snap, "version", 0)),
    }


# ──────────────────────────────────────────────────────────────────
# 工具实现
# ──────────────────────────────────────────────────────────────────


async def _query_account(*, account_id: str = "", **_: Any) -> dict[str, Any]:
    """返回当前账户的资金概览.

    数据源: ``PortfolioAccess`` 单例; 资金余额由 NAVActor 定时推送 (TTL ~1s).
    资金未就绪时返回 ``fund_ready=false`` 但 ``success=true``.
    """
    try:
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        pa = PortfolioAccess.get_instance()
    except Exception as e:
        # G-016: 数据源持续不可用时须 warning 留痕, 不得 debug 静默.
        logger.warning("PortfolioAccess 不可用", exc_info=True)
        return _err(f"portfolio_access_unavailable: {e}")

    fund_ready = pa.is_fund_ready
    cash = pa.get_cash_balance(account_id or "")
    balance_obj = pa.get_fund_balance(account_id or "")

    fields: dict[str, Any] = {
        "fund_ready": bool(fund_ready),
        "account_id": account_id or "default",
        "cash_balance": _to_float(cash),
        # G-020: 资金数字必须带单位与时间标注 —— 防 LLM 元/千元误读、陈旧值当现价.
        # PortfolioAccess 未暴露余额推送时间戳, as_of 先诚实标 None (消费方按
        # fund_ready 判断新鲜度), 接口补充时间戳后回填.
        "unit": "CNY",
        "as_of": None,
    }
    # BUG-XTA-105 (XTA round1 审计 2026-08-19): fund 未就绪时 cash_balance=0.0 是
    # get_cash_balance 的 None 兜底占位而非真值 —— 对 LLM 显式标注，防 0 被当
    # 真实余额参与计算。
    if not fund_ready:
        fields["warning"] = (
            "fund_ready=false: cash_balance=0.0 为占位值（资金数据未就绪），非真实余额"
        )
    if balance_obj is not None:
        for key in (
            "available_fund",
            "total_asset",
            "frozen_fund",
            "market_value",
            "total_pnl",
        ):
            if hasattr(balance_obj, key):
                fields[key] = _to_float(getattr(balance_obj, key))
    return _ok(**fields)


async def _query_position(
    *,
    instrument_id: str | None = None,
    only_active: bool = True,
    limit: int = 200,
    **_: Any,
) -> dict[str, Any]:
    """查询持仓.

    - ``instrument_id`` 给定 → 单标的快照 (找不到返回 found=false)
    - 不给定 → 全量持仓 (按 |net_quantity| 倒序)
    - ``only_active=True`` 时过滤 net_quantity 接近 0 的"已平仓"快照
    """
    try:
        from my_trader_pkg.position.position_source_of_truth import get_position_store

        store = get_position_store()
    except Exception as e:
        logger.warning(
            "PositionStore 不可用", exc_info=True
        )  # G-016: 数据源持续不可用时须 warning 留痕
        return _err(f"position_store_unavailable: {e}")

    if instrument_id:
        snap = store.get(instrument_id)
        if snap is None:
            return _ok(found=False, instrument_id=instrument_id)
        return _ok(found=True, position=_snapshot_to_dict(snap))

    all_pos = store.get_all() or {}
    items = list(all_pos.values())
    if only_active:
        items = [s for s in items if abs(_to_float(getattr(s, "net_quantity", 0)) or 0.0) > 1e-9]
    items.sort(key=lambda s: abs(_to_float(getattr(s, "net_quantity", 0)) or 0.0), reverse=True)
    limit = max(1, min(int(limit or 200), 2000))
    items = items[:limit]
    return _ok(
        total=len(items),
        positions=[_snapshot_to_dict(s) for s in items],
        only_active=bool(only_active),
    )


async def _query_strategies(
    *,
    status: str | None = None,
    limit: int = 200,
    **_: Any,
) -> dict[str, Any]:
    """查询策略市场内运行中的策略实例.

    可选按 status (running / paused / stopped / error) 过滤.
    """
    try:
        from my_trader_pkg.strategy_support.strategy_marketplace import marketplace
    except Exception as e:
        logger.warning(
            "strategy_marketplace 不可用", exc_info=True
        )  # G-016: 数据源持续不可用时须 warning 留痕
        return _err(f"strategy_marketplace_unavailable: {e}")

    try:
        instances = marketplace.list_instances()
    except Exception as e:
        logger.exception("strategy_marketplace.list_instances 异常")
        return _err(str(e))

    if status:
        target = status.lower()
        instances = [i for i in instances if str(i.get("status", "")).lower() == target]
    limit = max(1, min(int(limit or 200), 1000))
    return _ok(
        total=len(instances),
        returned=min(len(instances), limit),
        instances=instances[:limit],
        filter_status=status,
    )


async def _query_strategy_stats(**_: Any) -> dict[str, Any]:
    """返回策略市场聚合统计."""
    try:
        from my_trader_pkg.strategy_support.strategy_marketplace import marketplace
    except Exception as e:
        logger.warning(
            "strategy_marketplace 不可用", exc_info=True
        )  # G-016: 数据源持续不可用时须 warning 留痕
        return _err(f"strategy_marketplace_unavailable: {e}")

    try:
        stats = marketplace.get_strategy_stats()
    except Exception as e:
        logger.exception("strategy_marketplace.get_strategy_stats 异常")
        return _err(str(e))
    return _ok(stats=stats)


async def _query_overnight_orders(
    *,
    status: str | None = None,
    trade_date: str | None = None,
    limit: int = 100,
    **_: Any,
) -> dict[str, Any]:
    """返回隔夜订单队列 (PENDING / SUBMITTING / SUBMITTED / CANCELLED / ERROR).

    Phase 1 仅暴露隔夜订单视图; 实时活跃订单列表待 S1.3 (交易工具) 配套实现.
    底层走 OvernightOrderRepo (SQLite); 失败回退到内存待提交队列.

    SUBMITTING 是资金安全中间态: 订单已发柜台但「已提交」终态落库失败时停留于此,
    需人工对账 —— 可用 ``status=SUBMITTING`` 专项捞出。
    """
    try:
        from my_trader_pkg.execution.overnight_orders import (
            OvernightOrderRepo,
            OvernightOrderStatus,
        )
    except Exception as e:
        logger.warning(
            "overnight_orders 不可用", exc_info=True
        )  # G-016: 数据源持续不可用时须 warning 留痕
        return _err(f"overnight_orders_unavailable: {e}")

    # status 合法性校验放在 DB 访问之前: 非法 status 是调用方(LLM)的输入错误,
    # 应在碰库前就被拒, 不依赖 DB 是否可用.
    target = None
    if status:
        try:
            target = OvernightOrderStatus(status.upper())
        except ValueError:
            return _err(f"invalid_status: {status!r}")

    try:
        if trade_date:
            orders = OvernightOrderRepo.load_by_trade_date(trade_date)
        else:
            orders = OvernightOrderRepo.load_all()
    except Exception as e:
        logger.exception("query_overnight_orders 异常")
        return _err(str(e))

    if target is not None:
        orders = [o for o in orders if o.status == target]

    limit = max(1, min(int(limit or 100), 1000))
    serialized = [o.to_dict() for o in orders[:limit]]
    return _ok(
        total=len(orders),
        returned=len(serialized),
        orders=serialized,
        filter_status=status,
        filter_trade_date=trade_date,
    )


# ──────────────────────────────────────────────────────────────────
# 注册入口
# ──────────────────────────────────────────────────────────────────


def register_all(dispatcher: Any | None = None) -> None:
    """注册账户/持仓/策略/订单信息查询工具."""
    del dispatcher  # 未使用
    registry = get_tool_registry()

    # ── 1. query_account ────────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="query_account",
            description=(
                "查询账户资金概览 —— 可用资金、总资产、冻结资金、市值、累计 PnL. "
                "数据源为 NAVActor 推送的 HuaxinFundBalance, TTL 约 1s. "
                "未推送时返回 fund_ready=false, LLM 应等待或回退到隔日数据."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "account_id": p(
                        "string",
                        "账户 ID, 留空查默认账户",
                    ),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "fund_ready": p("boolean"),
                    "account_id": p("string"),
                    # BUG-XTA-211: cash_balance=available+frozen（含冻结），
                    # 真可用是 available_fund —— 双「可用」标注曾致 LLM 混淆。
                    "cash_balance": p("number", "现金总额（含冻结）"),
                    "available_fund": p("number"),
                    "total_asset": p("number"),
                    "frozen_fund": p("number"),
                    "market_value": p("number"),
                    "total_pnl": p("number"),
                    "unit": p("string", "金额单位, 恒为 CNY"),
                    "as_of": p("string", "余额推送时间戳; 未暴露时 None"),
                },
            },
            # RULING-5 (2026-09-28 用户裁决实施): 账户/资金/交易意图类读面收紧到
            # [trader,pm,admin] —— research 最小权出口 (DSH) 只服务研究数据,
            # 实盘账户明细不在其用途内; 单用户 admin/trader 登录不受影响。
            rbac_scope=["trader", "pm", "admin"],
            category="info",
            latency_class="read_snapshot",
            tags=["账户", "资金", "总资产"],
            rate_limit="60/min",
            cost_estimate={"latency_ms": 5},
        ),
        handler=_query_account,
    )

    # ── 2. query_position ───────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="query_position",
            description=(
                "查询持仓快照 —— 给 instrument_id 时返回单标的; 否则返回所有标的 "
                "(按 |net_quantity| 倒序, 默认过滤已平仓的 0 持仓). "
                "数据源为 PositionStore (双通道合并视图), 是 NT Portfolio 的权威镜像."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "instrument_id": p("string", "标的代码; 不传则返回全部"),
                    "only_active": p(
                        "boolean",
                        "是否仅含未平仓 (default true)",
                        default=True,
                    ),
                    "limit": p("integer", "返回上限", minimum=1, maximum=2000, default=200),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "found": p("boolean", "单标的查询专用"),
                    "position": p("object"),
                    "total": p("integer"),
                    "positions": p("array"),
                    "only_active": p("boolean"),
                },
            },
            # RULING-5 (2026-09-28 用户裁决实施): 账户/资金/交易意图类读面收紧到
            # [trader,pm,admin] —— research 最小权出口 (DSH) 只服务研究数据,
            # 实盘账户明细不在其用途内; 单用户 admin/trader 登录不受影响。
            rbac_scope=["trader", "pm", "admin"],
            category="info",
            latency_class="read_snapshot",
            tags=["持仓", "Position"],
            rate_limit="60/min",
            cost_estimate={"latency_ms": 10},
        ),
        handler=_query_position,
    )

    # ── 3. query_strategies ──────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="query_strategies",
            description=(
                "查询策略市场已部署的策略实例 (template / status / symbols / 当日和累计 PnL). "
                "可按 status 过滤 (running / paused / stopped / error)."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "status": p(
                        "string",
                        "状态过滤",
                        enum=["running", "paused", "stopped", "error"],
                    ),
                    "limit": p("integer", "返回上限", minimum=1, maximum=1000, default=200),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "total": p("integer"),
                    "returned": p("integer"),
                    "instances": p("array"),
                    "filter_status": p("string"),
                },
            },
            # RULING-5 / G5 复核轮第二轮 (2026-09-29 独立审计补漏): 返回**实盘已部署
            # 策略实例**（template_id / status / symbols / 当日与累计 PnL）—— 与同文件
            # 已收口的 query_account / query_position / query_overnight_orders 同属
            # 「资金 / 交易意图类读面」；research 最小权出口只服务研究数据，
            # 实盘部署明细不在其用途内（单用户 admin/trader 登录不受影响）。
            rbac_scope=["trader", "pm", "admin"],
            category="info",
            latency_class="read_snapshot",
            tags=["策略", "marketplace"],
            rate_limit="60/min",
        ),
        handler=_query_strategies,
    )

    # ── 4. query_strategy_stats ─────────────────────────────────────
    registry.register(
        ToolSchema(
            name="query_strategy_stats",
            description=(
                "策略市场聚合统计 —— 总实例数 + 各状态分布 + 全策略累计当日和累计 PnL. "
                "适合 LLM 对'整体策略运转状态'做一句话总结."
            ),
            parameters={"type": "object", "properties": {}, "required": []},
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "stats": p("object"),
                },
            },
            # RULING-5 / G5 复核轮第二轮 (2026-09-29 独立审计补漏): 全策略聚合的
            # `total_daily_pnl` / `total_pnl` 与各状态实例计数 —— 同 query_strategies
            # 的信息类（实盘部署派生），统一 [trader,pm,admin]。
            rbac_scope=["trader", "pm", "admin"],
            category="info",
            latency_class="read_snapshot",
            tags=["策略", "统计", "汇总"],
            rate_limit="30/min",
        ),
        handler=_query_strategy_stats,
    )

    # ── 5. query_overnight_orders ───────────────────────────────────
    registry.register(
        ToolSchema(
            name="query_overnight_orders",
            description=(
                "查询隔夜订单队列 (隔夜挂单, 次日开盘批量发送). "
                "按 status 过滤: PENDING / SUBMITTING / SUBMITTED / CANCELLED / ERROR "
                "(SUBMITTING=已发柜台但终态未落库的资金安全中间态, 需人工对账). "
                "Phase 1 仅暴露隔夜订单; 实时活跃订单查询待 S1.3 配套提供."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "status": p(
                        "string",
                        "状态过滤",
                        enum=["PENDING", "SUBMITTING", "SUBMITTED", "CANCELLED", "ERROR"],
                    ),
                    "trade_date": p("string", "交易日筛选 YYYY-MM-DD"),
                    "limit": p("integer", "返回上限", minimum=1, maximum=1000, default=100),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "total": p("integer"),
                    "returned": p("integer"),
                    "orders": p("array"),
                    "filter_status": p("string"),
                    "filter_trade_date": p("string"),
                },
            },
            # RULING-5 (2026-09-28 用户裁决实施): 账户/资金/交易意图类读面收紧到
            # [trader,pm,admin] —— research 最小权出口 (DSH) 只服务研究数据,
            # 实盘账户明细不在其用途内; 单用户 admin/trader 登录不受影响。
            rbac_scope=["trader", "pm", "admin"],
            category="info",
            latency_class="read_snapshot",
            tags=["订单", "隔夜单"],
            rate_limit="30/min",
        ),
        handler=_query_overnight_orders,
    )

    logger.info("AI 信息查询工具已注册 (5 个)")


__all__ = ["register_all"]
