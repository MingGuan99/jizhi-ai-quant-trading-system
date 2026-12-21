"""策略域只读工具面 (Agent 体系建设 SPEC §8.2, A2) — R3 策略研究员的"手".

五个工具全部 side_effect=read (research 角色经 _filter_research_readonly
可见), 数据访问统一走 my_trader_pkg.intel.strategy_research (工具面零业务
逻辑); 回测执行不进工具面 (走 runner, SPEC §7.3 执行边界)。
"""

from __future__ import annotations

from typing import Any

from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p

_STRATEGY_TOOLS_RETURN = {
    "type": "object",
    "properties": {
        "success": p("boolean"),
        "count": p("integer"),
        "items": p("array", "策略/因子/结果条目"),
        "error": p("string"),
    },
}


def register_all(dispatcher: Any | None = None) -> None:
    del dispatcher  # 只读工具不需要带 handler 的 dispatcher
    registry = get_tool_registry()

    registry.register(
        ToolSchema(
            name="strategy_list",
            description=(
                "列出注册表全部策略 (strategy_id/data_type/category/default_params). "
                "轻量读 backtest_entries 元数据, 不触发重型依赖导入。"
            ),
            parameters={
                "type": "object",
                "properties": {"category": p("string", "按 category 过滤 (可选)")},
            },
            returns=_STRATEGY_TOOLS_RETURN,
            category="strategy_research",
            latency_class="read_snapshot",
            tags=["策略库", "研究"],
            rbac_scope=["admin", "agent", "research"],
        ),
        handler=_handle_strategy_list,
    )
    registry.register(
        ToolSchema(
            name="strategy_get",
            description="查询单个策略详情 (default_params 等); 未注册返回 not_found。",
            parameters={
                "type": "object",
                "properties": {"strategy_id": p("string", "策略 ID")},
                "required": ["strategy_id"],
            },
            returns=_STRATEGY_TOOLS_RETURN,
            category="strategy_research",
            latency_class="read_snapshot",
            tags=["策略库", "研究"],
            rbac_scope=["admin", "agent", "research"],
        ),
        handler=_handle_strategy_get,
    )
    registry.register(
        ToolSchema(
            name="factor_list",
            description="列出因子库因子元信息 (FactorStore.list_factors 只读)。",
            parameters={
                "type": "object",
                "properties": {
                    "status": p("string", "按状态过滤 (candidate/active/retired, 可选)"),
                    "limit": p("integer", "返回上限", default=50, maximum=200),
                },
            },
            returns=_STRATEGY_TOOLS_RETURN,
            category="strategy_research",
            latency_class="read_snapshot",
            tags=["因子库", "研究"],
            rbac_scope=["admin", "agent", "research"],
        ),
        handler=_handle_factor_list,
    )
    registry.register(
        ToolSchema(
            name="factor_get",
            description="查询单因子详情 + 指标 (FactorStore.get_factor/get_metrics 只读)。",
            parameters={
                "type": "object",
                "properties": {"factor_id": p("string", "因子 ID")},
                "required": ["factor_id"],
            },
            returns=_STRATEGY_TOOLS_RETURN,
            category="strategy_research",
            latency_class="read_snapshot",
            tags=["因子库", "研究"],
            rbac_scope=["admin", "agent", "research"],
        ),
        handler=_handle_factor_get,
    )
    registry.register(
        ToolSchema(
            name="backtest_result_read",
            description=(
                "读回测结果 JSON (job_id 空 = 目录最新一份); 只返回白名单投影 "
                "(strategy_id/status/metrics/data_period), trades 明细不进 LLM 面。"
            ),
            parameters={
                "type": "object",
                "properties": {"job_id": p("string", "回测 job ID (可选, 默认最新)")},
            },
            returns=_STRATEGY_TOOLS_RETURN,
            category="strategy_research",
            latency_class="read_snapshot",
            tags=["回测", "研究"],
            rbac_scope=["admin", "agent", "research"],
        ),
        handler=_handle_backtest_result_read,
    )


async def _handle_strategy_list(**kwargs: Any) -> dict[str, Any]:
    from my_trader_pkg.intel import strategy_research as sr

    items = sr.list_strategies()
    cat = str(kwargs.get("category") or "").strip()
    if cat:
        items = [s for s in items if s.get("category") == cat]
    return {"success": True, "count": len(items), "items": items}


async def _handle_strategy_get(**kwargs: Any) -> dict[str, Any]:
    from my_trader_pkg.intel import strategy_research as sr

    sid = str(kwargs.get("strategy_id") or "").strip()
    item = sr.get_strategy(sid) if sid else None
    if item is None:
        return {"success": False, "error": f"not_found: {sid!r}", "count": 0, "items": []}
    return {"success": True, "count": 1, "items": [item]}


async def _handle_factor_list(**kwargs: Any) -> dict[str, Any]:
    from my_trader_pkg.intel import strategy_research as sr

    try:
        items = sr.list_factors(
            None, status=str(kwargs.get("status") or ""), limit=int(kwargs.get("limit") or 50)
        )
    except Exception as e:  # 因子库缺失/损坏 → 诚实返回, 不炸 MCP
        return {"success": False, "error": f"factor_store 不可用: {e}", "count": 0, "items": []}
    return {"success": True, "count": len(items), "items": items}


async def _handle_factor_get(**kwargs: Any) -> dict[str, Any]:
    from my_trader_pkg.intel import strategy_research as sr

    fid = str(kwargs.get("factor_id") or "").strip()
    item = sr.get_factor(None, fid) if fid else {}
    if not item:
        return {"success": False, "error": f"not_found: {fid!r}", "count": 0, "items": []}
    return {"success": True, "count": 1, "items": [item]}


async def _handle_backtest_result_read(**kwargs: Any) -> dict[str, Any]:
    from my_trader_pkg.intel import strategy_research as sr

    out = sr.read_backtest_result(None, job_id=str(kwargs.get("job_id") or ""))
    if not out.get("success"):
        return {"success": False, "error": out.get("error", ""), "count": 0, "items": []}
    return {"success": True, "count": 1, "items": [out]}


__all__ = ["register_all"]
