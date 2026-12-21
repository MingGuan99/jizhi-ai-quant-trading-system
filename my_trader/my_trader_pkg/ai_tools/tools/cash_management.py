"""现金管理 AI 工具集.

将国债逆回购、新股申购、资金查询等"券商标配功能"下沉为
AI 可组合调用的原子操作。用户在自然语言界面一句话即可完成
跨工具编排（如"帮我把闲钱都做逆回购，利率>2%，留足新股缴款资金"）。

每个 tool 是现有 IPC handler 的无状态薄 wrapper，
内核逻辑（reverse_repo.py / ipo_subscription.py）不做任何改动。

从 python/ai_tools/tools/ 新建（AI 原生平台架构：下沉同质化功能为 AI 工具）.
"""

from __future__ import annotations

import logging
from typing import Any

from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p

logger = logging.getLogger("hx.ai_tools.cash_mgmt")


# AI-P0-01 门控收敛到 ai_tools._live_gate 单一实现(真值口径对齐权威源)
from my_trader_pkg.ai_tools._live_gate import gate_check as _gate_check
from my_trader_pkg.ai_tools._validation import finite_float


async def _gate_check_and_call(fn: Any, kw: dict[str, Any]) -> dict[str, Any]:
    """写工具门控包装:先检查门控,通过后再调用实际函数。"""
    ok, reason = _gate_check()
    if not ok:
        return {"success": False, "error": reason}
    return await fn(kw)


# ---------------------------------------------------------------------------
# 工具注册入口（遵循 register_all(dispatcher) 模式）
# ---------------------------------------------------------------------------


def register_all(dispatcher: Any) -> None:
    """在 Engine 启动时注册所有现金管理 AI 工具.

    dispatcher 是 CommandDispatcher 实例，
    需要已挂载 special_handler（包含 on_reverse_repo_* / on_ipo_* / on_funds_* 等）。
    """
    registry = get_tool_registry()
    special = dispatcher._special_handler

    # ---- 工具 1: 查询最优逆回购利率 ----
    registry.register(
        ToolSchema(
            name="reverse_repo_best_rate",
            description=(
                "扫描沪深两市所有期限（1/2/3/4/7/14/28/91/182天）的国债逆回购品种，"
                "返回当前年化收益率最高的品种代码、利率和期限。"
                "用于盘尾自动理财前的利率比较，不执行下单。"
                "沪市最小单位1000手（10万元），深市最小单位100手（1万元）。"
                "仅在交易时间 09:30-14:50 内有效。"
            ),
            parameters={
                "type": "object",
                "properties": {
                    "term": p(
                        "integer",
                        "指定期限天数，不传则扫描全部期限（1/2/3/4/7/14/28/91/182）",
                        enum=[1, 2, 3, 4, 7, 14, 28, 91, 182],
                    ),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "instrument_id": p("string", "最优品种代码，如 204001.SH"),
                    "rate": p("number", "年化收益率(%)"),
                    "term_days": p("integer", "期限天数"),
                    "error": p("string", "错误信息（失败时）"),
                },
            },
            category="cash_mgmt",
            tags=["逆回购", "利率", "现金管理", "查询"],
        ),
        handler=lambda **kw: special.on_reverse_repo_best_rate(kw),
    )

    # ---- 工具 2: 执行自动逆回购 ----
    registry.register(
        ToolSchema(
            name="reverse_repo_auto",
            description=(
                "自动扫描全品种逆回购利率，选择最优品种，扣除保留金额后一键下单。"
                "融出方向为SELL（把钱借出去获取利息）。"
                "下单自动取整到最小委托单位（沪市1000手=10万，深市100手=1万）。"
                "仅在交易时间09:30-14:50内有效。"
                "返回预期收益 = 年化收益率 / 100 × 金额 × 天数 / 365。"
                "⚠️ 此操作会锁定资金到逆回购到期日，调用前需确认无其他资金需求。"
            ),
            parameters={
                "type": "object",
                "properties": {
                    "reserve_amount": p(
                        "number",
                        "保留金额（元），从可用资金中扣除后剩余全部做逆回购。默认10000元",
                        minimum=0,
                    ),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "instrument_id": p("string", "成交品种代码"),
                    "rate": p("number", "成交年化收益率(%)"),
                    "amount": p("integer", "委托数量（手）"),
                    "term_days": p("integer", "期限天数"),
                    "expected_yield": p("number", "预期收益（元）"),
                    "error": p("string", "错误信息（失败时）"),
                },
            },
            category="cash_mgmt",
            require_confirmation=True,
            tags=["逆回购", "下单", "现金管理", "需确认"],
            # AI-P1-01 修复:写工具补全 v2 安全元数据
            side_effect="write",
            latency_class="hft_path",
            rate_limit="10/min",
            audit_level="worm",
            rbac_scope=["trader"],
        ),
        handler=lambda **kw: _gate_check_and_call(special.on_reverse_repo_auto, kw),
    )

    # ---- 工具 3: 查询可用资金 ----
    registry.register(
        ToolSchema(
            name="funds_balance",
            description=(
                "查询账户当前可用资金、冻结资金、总资产等。"
                "用于现金管理决策前了解可操作资金规模。"
                "数据来源：柜台实时查询，有缓存（默认1秒TTL）。"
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
                    "available": p("number", "可用资金（元）"),
                    "frozen": p("number", "冻结资金（元）"),
                    "total_asset": p("number", "总资产（元）"),
                    "error": p("string", "错误信息"),
                },
            },
            # RULING-5 (2026-09-28 用户裁决实施): 账户/资金/交易意图类读面收紧到
            # [trader,pm,admin] —— research 最小权出口 (DSH) 只服务研究数据,
            # 实盘账户明细不在其用途内; 单用户 admin/trader 登录不受影响。
            rbac_scope=["trader", "pm", "admin"],
            category="cash_mgmt",
            tags=["资金", "余额", "查询"],
        ),
        handler=lambda **kw: special.on_funds_balance(kw),
    )

    # ---- 工具 4: 查询资金调拨历史 ----
    registry.register(
        ToolSchema(
            name="funds_history",
            description=(
                "查询资金调拨（出入金/银证转账）历史记录。可用于对账或了解近期资金流动情况。"
            ),
            parameters={
                "type": "object",
                "properties": {
                    "limit": p("integer", "返回条数上限，默认50", minimum=1, maximum=500),
                    "direction": p("string", "调拨方向过滤：in(入金) / out(出金)，不传则全部"),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "records": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "amount": p("number", "金额"),
                                "direction": p("string", "方向"),
                                "timestamp": p("string", "时间"),
                            },
                        },
                    },
                },
            },
            # RULING-5 (2026-09-28 用户裁决实施): 账户/资金/交易意图类读面收紧到
            # [trader,pm,admin] —— research 最小权出口 (DSH) 只服务研究数据,
            # 实盘账户明细不在其用途内; 单用户 admin/trader 登录不受影响。
            rbac_scope=["trader", "pm", "admin"],
            category="cash_mgmt",
            tags=["资金", "历史", "查询"],
        ),
        handler=lambda **kw: special.on_funds_history(kw),
    )

    # ---- 工具 5: 新股申购列表 ----
    registry.register(
        ToolSchema(
            name="ipo_list",
            description=(
                "获取当前可申购的新股/新债列表，含发行价、申购上限、申购日期。"
                "用于智能现金管理中计算中签缴款预留资金。"
                "数据源: HFT SpecialHandler._ipo_manager / set_ipo_list;"
                "未注入 IPO 管理器时返回 success=true 且 ipos=[] (非假数据),"
                "调用方应检查列表是否为空再做缴款预留。"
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
                    "ipos": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "instrument_id": p("string", "证券代码，如 600000.SH"),
                                "name": p("string", "证券名称"),
                                "issue_price": p("number", "发行价（元）"),
                                "market": p("string", "市场 SH/SZ"),
                                "is_kcb": p("boolean", "是否科创板"),
                                "max_subscribe_qty": p("integer", "申购上限（股）"),
                                "subscribe_date": p("string", "申购日期 YYYY-MM-DD"),
                            },
                        },
                    },
                },
            },
            category="cash_mgmt",
            tags=["新股", "IPO", "申购", "查询"],
        ),
        handler=lambda **kw: special.on_ipo_list(kw),
    )

    # ---- 工具 6: 申购指定新股 ----
    registry.register(
        ToolSchema(
            name="ipo_subscribe",
            description=(
                "申购指定新股。自动计算顶格申购数量（基于持仓市值和申购规则）。"
                "沪市：每1万元市值=1000股申购额度。"
                "深市/科创板：每5000元市值=500股申购额度。"
                "申购价格=发行价，申购方向=BUY。"
                "⚠️ 申购新股有中签后需缴款的风险，请确认账户有足够资金。"
            ),
            parameters={
                "type": "object",
                "properties": {
                    "instrument_id": p("string", "新股代码，如 600000.SH"),
                    "quantity": p(
                        "integer",
                        "申购数量（股），不传则自动计算顶格申购数量",
                        minimum=0,
                    ),
                },
                "required": ["instrument_id"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "是否成功"),
                    "instrument_id": p("string", "申购代码"),
                    "name": p("string", "新股名称"),
                    "quantity": p("integer", "申购数量（股）"),
                    "issue_price": p("number", "发行价"),
                    "order_result": p("string", "订单结果"),
                    "error": p("string", "错误信息"),
                },
            },
            category="cash_mgmt",
            require_confirmation=True,
            tags=["新股", "IPO", "申购", "下单", "需确认"],
            # AI-P1-01 修复:写工具补全 v2 安全元数据
            side_effect="write",
            latency_class="hft_path",
            rate_limit="10/min",
            audit_level="worm",
            rbac_scope=["trader"],
        ),
        handler=lambda **kw: _gate_check_and_call(special.on_ipo_subscribe, kw),
    )

    # ---- 工具 7: 一键申购所有新股 ----
    registry.register(
        ToolSchema(
            name="ipo_subscribe_all",
            description=(
                "一键顶格申购所有当前可申购的新股/新债。"
                "自动对每只新股计算顶格申购数量并逐一提交订单。"
                "返回每只新股的申购结果汇总。"
                "⚠️ 多只新股同时申购可能需要大量资金用于中签缴款。"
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
                    "results": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "success": p("boolean", "该只申购是否成功"),
                                "instrument_id": p("string", "申购代码"),
                                "name": p("string", "新股名称"),
                                "quantity": p("integer", "申购数量"),
                                "error": p("string", "错误信息"),
                            },
                        },
                    },
                    "success_count": p("integer", "成功数量"),
                },
            },
            category="cash_mgmt",
            require_confirmation=True,
            tags=["新股", "IPO", "一键申购", "需确认"],
            # AI-P1-01 修复:写工具补全 v2 安全元数据
            side_effect="write",
            latency_class="hft_path",
            rate_limit="10/min",
            audit_level="worm",
            rbac_scope=["trader"],
        ),
        handler=lambda **kw: _gate_check_and_call(special.on_ipo_subscribe_all, kw),
    )

    # ---- 工具 8: 智能现金管理（编排层）----
    registry.register(
        ToolSchema(
            name="smart_cash_management",
            description=(
                "智能现金管理：一句话完成逆回购+新股申购+资金编排。"
                "自动执行以下步骤："
                "1) 查询可用资金；"
                "2) 查询近期新股申购列表，计算中签缴款所需最大预留资金；"
                "3) 查询最优逆回购利率；"
                "4) 如果利率 ≥ min_rate，自动下单逆回购（扣除IPO预留+日常保留）；"
                "5) 如果利率 < min_rate，保留现金等待更好机会。"
                "这是AI原生能力的核心演示：跨IPO日历+逆回购期限+资金流的动态决策，"
                "任何券商App固定功能都做不到。"
            ),
            parameters={
                "type": "object",
                "properties": {
                    "reserve_amount": p(
                        "number",
                        "日常保留金额（元），默认10000",
                        minimum=0,
                    ),
                    "min_rate": p(
                        "number",
                        "最低可接受年化收益率(%)，低于此值跳过逆回购保留现金。默认2.0",
                        minimum=0,
                    ),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean", "整体是否成功"),
                    "action": p(
                        "string",
                        "执行的动作：reverse_repo(已下单逆回购) / hold_cash(保留现金)",
                    ),
                    "available_before": p("number", "操作前可用资金"),
                    "ipo_reserve": p("number", "IPO缴款预留资金"),
                    "daily_reserve": p("number", "日常保留资金"),
                    "instrument_id": p("string", "逆回购品种（如有）"),
                    "rate": p("number", "成交利率（如有）"),
                    "amount": p("integer", "逆回购数量（如有）"),
                    "expected_yield": p("number", "预期收益（如有）"),
                    "reason": p("string", "决策原因"),
                    "error": p("string", "错误信息"),
                },
            },
            category="orchestration",
            require_confirmation=True,
            tags=["智能现金管理", "编排", "AI原生", "逆回购", "IPO", "需确认"],
            # AI-P1-01 修复:写工具补全 v2 安全元数据
            side_effect="write",
            latency_class="hft_path",
            rate_limit="5/min",
            audit_level="worm",
            rbac_scope=["trader"],
        ),
        handler=lambda **kw: _smart_cash_management(dispatcher, **kw),
    )

    logger.info(
        "现金管理 AI 工具注册完成: %d tools",
        len(registry.list_tools(category="cash_mgmt"))
        + len(registry.list_tools(category="orchestration")),
    )


# ---------------------------------------------------------------------------
# 智能编排层
# ---------------------------------------------------------------------------


async def _smart_cash_management(
    dispatcher: Any,
    reserve_amount: float = 10000.0,
    min_rate: float = 2.0,
) -> dict[str, Any]:
    """智能现金管理编排逻辑.

    这是AI原生能力的核心演示：跨IPO日历+逆回购期限+资金流的动态计算。
    任何券商App固定功能都做不到这种跨工具编排。
    """
    ok, reason = _gate_check()
    if not ok:
        return {"success": False, "error": reason}
    reserve_val, ra_err = finite_float(reserve_amount, name="reserve_amount", allow_none=False)
    if ra_err or reserve_val is None:
        return {"success": False, "error": ra_err or "reserve_amount 必填"}
    min_val, mr_err = finite_float(min_rate, name="min_rate", allow_none=False)
    if mr_err or min_val is None:
        return {"success": False, "error": mr_err or "min_rate 必填"}
    special = dispatcher._special_handler

    # Step 1: 查询可用资金
    balance = await special.on_funds_balance({})
    if not balance.get("success"):
        return {
            "success": False,
            "error": f"查询可用资金失败: {balance.get('error', '未知错误')}",
        }
    available = float(balance.get("available", 0))
    logger.info(
        "智能现金管理: 可用资金=%.2f, 保留=%.2f, 最低利率=%.1f%%",
        available,
        reserve_val,
        min_val,
    )

    # Step 2: 查询IPO列表，计算缴款预留
    ipos_result = await special.on_ipo_list({})
    upcoming_ipos = ipos_result.get("ipos", []) if ipos_result.get("success") else []
    ipo_reserve = 0.0
    for ipo in upcoming_ipos:
        max_qty = int(ipo.get("max_subscribe_qty", 0))
        issue_price = float(ipo.get("issue_price", 0))
        ipo_reserve += max_qty * issue_price

    if ipo_reserve > 0:
        logger.info("智能现金管理: IPO缴款预留=%.2f (%d只新股)", ipo_reserve, len(upcoming_ipos))

    total_reserve = reserve_val + ipo_reserve

    if available <= total_reserve:
        return {
            "success": True,
            "action": "hold_cash",
            "reason": (
                f"可用资金 {available:.2f} 不足以同时覆盖"
                f"日常保留 {reserve_val:.2f} + IPO缴款预留 {ipo_reserve:.2f}，"
                f"保留现金等待"
            ),
            "available_before": available,
            "ipo_reserve": ipo_reserve,
            "daily_reserve": reserve_val,
        }

    # Step 3: 查询最优逆回购利率
    rate_result = await special.on_reverse_repo_best_rate({})
    if not rate_result.get("success"):
        return {
            "success": True,
            "action": "hold_cash",
            "reason": f"扫描逆回购利率失败: {rate_result.get('error', '')}，保留现金",
            "available_before": available,
            "ipo_reserve": ipo_reserve,
            "daily_reserve": reserve_val,
        }

    best_rate = float(rate_result.get("rate", 0))
    best_instrument = rate_result.get("instrument_id", "")
    best_term = int(rate_result.get("term_days", 0))

    if best_rate < min_val:
        return {
            "success": True,
            "action": "hold_cash",
            "reason": (
                f"最优逆回购利率 {best_rate:.2f}% < 最低要求 {min_val:.1f}%"
                f"（{best_instrument}，{best_term}天），保留现金等待更好机会"
            ),
            "available_before": available,
            "ipo_reserve": ipo_reserve,
            "daily_reserve": reserve_val,
            "best_rate": best_rate,
            "best_instrument": best_instrument,
            "best_term": best_term,
        }

    # Step 4: 执行逆回购
    repo_result = await special.on_reverse_repo_auto(
        {"reserve_amount": total_reserve},
    )

    if repo_result.get("success"):
        return {
            "success": True,
            "action": "reverse_repo",
            "reason": (
                f"最优品种 {best_instrument} 利率 {best_rate:.2f}% ≥ "
                f"最低要求 {min_val:.1f}%，已自动下单 {repo_result.get('amount', 0)}手，"
                f"预期收益 {repo_result.get('expected_yield', 0):.2f}元"
            ),
            "available_before": available,
            "ipo_reserve": ipo_reserve,
            "daily_reserve": reserve_val,
            "instrument_id": repo_result.get("instrument_id"),
            "rate": repo_result.get("rate"),
            "amount": repo_result.get("amount"),
            "term_days": repo_result.get("term_days"),
            "expected_yield": repo_result.get("expected_yield"),
        }
    else:
        return {
            "success": False,
            "action": "reverse_repo_failed",
            "reason": f"逆回购下单失败: {repo_result.get('error', '未知错误')}",
            "available_before": available,
            "ipo_reserve": ipo_reserve,
            "daily_reserve": reserve_val,
            "error": repo_result.get("error"),
        }
