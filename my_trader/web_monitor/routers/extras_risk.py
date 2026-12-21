"""风险分析 —— 组合风险指标 / 风险报告 / 情景压力测试 / 守卫与规则只读聚合端点.

自 ``extras.py`` 第三刀拆出（P2-17 大文件拆分第三批, 2026-10-25; 原风险分析段位于
``extras.py`` 2046-2673 行）; 除本文件头与已登记的函数级缝导入行外逐字平移. 唯一
消费入口是 ``web_monitor.routers.extras`` 薄壳的位置化 re-export（名称在壳内原位
绑定, 路由经共用 ``extras_router`` 载体按原注册位置挂载）, 外部禁止直连本模块.

缝约定: 测试面经 ``extras.<name>`` 对 ``get_bridge`` / ``write_audit_log`` 做
monkeypatch（``test_r2_01_daily_return_writer`` / ``test_risk_rules_funds_route_gaps``
/ ``test_audit_20260816_F_preaudit_p3`` 等）。凡属缝符号, 本模块内调用点一律在函数体
首行写成函数级 ``from web_monitor.routers.extras import <缝>`` —— 调用时取壳属性
现值, 补丁可见, 禁止裸名调用（补丁不可见）, 禁止模块级导入壳（回环）.
缝导入行登记: ``risk_analytics_compute`` / ``risk_report`` / ``stress_test_run`` /
``risk_guards_status`` / ``risk_rules`` / ``risk_restricted_list`` 六处.
``_RISK_GUARDS_CMD_TIMEOUT_SEC`` 经壳 re-export 持有同一常量值（只读浮点, 无跨模块
写方, 无需缝化）.
"""

from __future__ import annotations

import logging
import math
import time
from typing import Any

from fastapi import Depends, HTTPException, Request
from my_trader_pkg.ipc import messages as ipc_msgs

try:
    from ..auth import User, get_current_user
    from ..ipc_bridge import COMMAND_TIMEOUT_SEC
    from .extras_router import extras_router
except ImportError:
    from web_monitor.auth import User, get_current_user
    from web_monitor.ipc_bridge import COMMAND_TIMEOUT_SEC
    from web_monitor.routers.extras_router import extras_router

logger = logging.getLogger(__name__)

# ═══════════════════════════════════════════════════════════════
# 风险分析
# ═══════════════════════════════════════════════════════════════


def _positions_from_engine_valuation(
    valuation: Any,
    *,
    portfolio_position_type: Any,
) -> tuple[list[Any], dict[str, Any]]:
    """消费 Engine 已验证的估值快照；未知/过期价格绝不降级为 0。"""
    positions: list[Any] = []
    valuation = valuation if isinstance(valuation, dict) else {}
    status = str(valuation.get("status") or "DATA_UNAVAILABLE")
    items = valuation.get("items") if isinstance(valuation.get("items"), list) else []
    unavailable: list[str] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        iid = str(item.get("instrument_id") or "")
        try:
            quantity = float(item["quantity"])
            market_value = float(item["market_value"])
            if not iid or not math.isfinite(quantity) or not math.isfinite(market_value):
                raise ValueError("non-finite valuation")
        except (KeyError, TypeError, ValueError, OverflowError):
            if iid:
                unavailable.append(iid)
            continue
        if str(item.get("status") or "") != "OK":
            unavailable.append(iid)
            continue
        positions.append(
            portfolio_position_type(
                instrument_id=iid,
                quantity=quantity,
                market_value=market_value,
                side=str(item.get("side") or "LONG"),
            )
        )
    # 聚合状态是 Engine 对整份快照的权威结论。只要有任一标的缺价、过期或
    # 其他未知状态，禁止把仍然可解析的子集送入组合风险计算，避免低估敞口。
    # 细项仍保留在 details 中供诊断和补数使用。
    if status != "OK":
        positions = []
    missing = valuation.get("missing_instruments")
    stale = valuation.get("stale_instruments")
    details = {
        "status": status,
        "account_id": valuation.get("account_id"),
        "pool_id": valuation.get("pool_id"),
        "as_of": valuation.get("as_of"),
        "currency": valuation.get("currency", "CNY"),
        "price_source": "Engine.MarketDataView",
        "missing_instruments": sorted(
            set(unavailable) | {str(x) for x in (missing or []) if isinstance(x, (str, int, float))}
        ),
        "stale_instruments": sorted(
            {str(x) for x in (stale or []) if isinstance(x, (str, int, float))}
        ),
    }
    return positions, details


@extras_router.post(
    "/api/risk/analytics",
    summary="计算风险指标",
    # 本地计算结构化报告: 最小对象契约（同文件 /api/risk/rules 先例）
    response_model=dict[str, Any],
)
async def risk_analytics_compute(
    req: Request, user: User = Depends(get_current_user)
) -> dict[str, Any]:
    """计算投资组合风险指标（VaR/CVaR/夏普比率/最大回撤等）。

    Body 可选字段：
      - ``returns``: 日收益率序列 (list[float])
      - ``market_returns``: 基准市场收益率序列 (list[float])
      - ``equity_curve``: 权益曲线 (list[float])
      - ``positions``: 持仓列表 (list[dict])，每项含 instrument_id/quantity/market_value
      - ``confidence``: VaR 置信水平，默认 0.95
      - ``method``: VaR 计算方法，默认 "historical"
    """
    from web_monitor.routers.extras import write_audit_log

    body = await req.json()
    try:
        from my_trader_pkg.risk.risk_analytics import PortfolioPosition, RiskAnalytics
    except ImportError as exc:
        raise HTTPException(status_code=503, detail="risk_analytics module not available") from exc

    analytics = RiskAnalytics()
    result: dict[str, Any] = {}

    # VaR / CVaR
    returns = body.get("returns")
    if returns and isinstance(returns, list):
        # 裸 float() 对 str/list/bool 抛异常会冒泡 500 (2026-08-08 巡检) → 输入错误应 400。
        try:
            confidence = float(body.get("confidence") or 0.95)
        except (TypeError, ValueError, OverflowError) as e:
            raise HTTPException(
                status_code=400, detail=f"confidence 非数字: {body.get('confidence')!r}"
            ) from e
        # P3 修复 (2026-08-16): 置信水平必须在 (0,1), NaN/越界此前直进 compute_var。
        if not math.isfinite(confidence) or not (0 < confidence < 1):
            raise HTTPException(
                status_code=400, detail=f"confidence 必须在 (0,1) 开区间: {confidence!r}"
            )
        method = str(body.get("method") or "historical")
        try:
            result["var"] = analytics.compute_var(returns, confidence, method)
            result["cvar"] = analytics.compute_cvar(returns, confidence)
            result["sharpe_ratio"] = analytics.compute_sharpe_ratio(returns)
            result["sortino_ratio"] = analytics.compute_sortino_ratio(returns)
            result["annualized_volatility"] = analytics.compute_annualized_volatility(returns)
        except Exception as e:
            logger.warning(f"risk analytics compute failed: {e}")
            result["error"] = str(e)

    # Beta
    market_returns = body.get("market_returns")
    if returns and market_returns and isinstance(market_returns, list):
        try:
            result["beta"] = analytics.compute_beta(returns, market_returns)
        except Exception as e:
            logger.warning(f"beta compute failed: {e}")

    # 最大回撤
    equity_curve = body.get("equity_curve")
    if equity_curve and isinstance(equity_curve, list):
        try:
            dd, peak_idx, trough_idx = analytics.compute_max_drawdown(equity_curve)
            result["max_drawdown"] = dd
            result["max_drawdown_peak_idx"] = peak_idx
            result["max_drawdown_trough_idx"] = trough_idx
        except Exception as e:
            logger.warning(f"max drawdown compute failed: {e}")

    # 组合风险
    positions_data = body.get("positions")
    if positions_data and isinstance(positions_data, list):
        try:
            positions = [
                PortfolioPosition(
                    instrument_id=str(p.get("instrument_id", "")),
                    quantity=float(p.get("quantity", 0)),
                    market_value=float(p.get("market_value", 0)),
                )
                for p in positions_data
                if isinstance(p, dict)
            ]
            port_risk = analytics.compute_portfolio_risk(positions)
            result["portfolio"] = port_risk
        except Exception as e:
            logger.warning(f"portfolio risk compute failed: {e}")

    write_audit_log("RISK_ANALYTICS", {"operator": user.username})
    return {"success": True, "analytics": result}


@extras_router.get(
    "/api/risk/report",
    summary="生成完整风险报告",
    # 本地计算结构化报告: 最小对象契约
    response_model=dict[str, Any],
)
async def risk_report(
    confidence: float = 0.95,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """生成完整风险报告（基于当前持仓和历史数据）。

    Query params:
      - ``confidence``: VaR/CVaR 置信水平，默认 0.95
    """
    from web_monitor.routers.extras import get_bridge

    try:
        from my_trader_pkg.risk.risk_analytics import PortfolioPosition, RiskAnalytics
    except ImportError as e:
        raise HTTPException(status_code=503, detail="risk_analytics module not available") from e

    analytics = RiskAnalytics()

    # BUG-DG-301/SED-DG-102（IPC 透传批）：EPG/DLG 实例由 Engine 持有——Web 进程
    # 直读构造的是本地空实例（恒空数据）。改经 CMD_RISK_GUARDS_STATUS 一次查询
    # 取 Engine 真实实例状态；Engine 离线/超时按无数据继续（本端点输入可为空，
    # 用户也可经 body 自行提供 returns/positions）。
    positions: list[PortfolioPosition] = []
    returns: list[float] = []
    valuation_details: dict[str, Any] = {
        "status": "DATA_UNAVAILABLE",
        "price_source": "Engine.MarketDataView",
        "missing_instruments": [],
        "stale_instruments": [],
    }
    # R2-01：收益序列供给状态，默认 UNAVAILABLE —— Engine 离线/超时/未日结时
    # 如实标不可用，**不从空列表推断可用**（对齐 SPEC §7.1：缺数据不冒充）。
    returns_status: str = "UNAVAILABLE"
    observed_position_count = 0
    bridge = get_bridge()
    if bridge is not None:
        try:
            ack = await bridge.send_command(
                ipc_msgs.CMD_RISK_GUARDS_STATUS,
                {"schema_version": "risk_guards.v3"},
                timeout=COMMAND_TIMEOUT_SEC,
            )
            if isinstance(ack, dict):
                epg_state = ack.get("engine_position")
                if isinstance(epg_state, dict):
                    raw_positions = epg_state.get("positions")
                    if isinstance(raw_positions, dict):
                        observed_position_count = len(raw_positions)
                    positions, valuation_details = _positions_from_engine_valuation(
                        epg_state.get("valuation"),
                        portfolio_position_type=PortfolioPosition,
                    )
                dlg_state = ack.get("daily_loss")
                if isinstance(dlg_state, dict):
                    # v3：``returns_history_status`` 是结构化降级字段，
                    # ``or "UNAVAILABLE"`` 兜底覆盖旧回包/异常回包（U7 裁决）。
                    returns_status = str(dlg_state.get("returns_history_status") or "UNAVAILABLE")
                    hist = dlg_state.get("returns_history")
                    if isinstance(hist, list) and hist:
                        returns = [float(x) for x in hist]
                        # Engine 标 OK 但实际取到空序列的防御：状态与样本必须自洽，
                        # 否则下游会把「空序列」当「0 收益」消费。
                        if returns_status != "OK":
                            returns_status = "INSUFFICIENT_HISTORY"
                    elif returns_status == "OK":
                        returns_status = "INSUFFICIENT_HISTORY"
        except Exception as e:
            logger.debug(f"risk/analytics guard 状态透传失败: {e}")

    valuation_status = str(valuation_details.get("status") or "DATA_UNAVAILABLE")
    valuation_ok = valuation_status == "OK"
    report = analytics.generate_risk_report(
        positions=positions if valuation_ok and positions else None,
        returns=returns if returns else None,
        confidence=confidence,
    )
    if not valuation_ok:
        status = valuation_status
        missing = valuation_details.get("missing_instruments") or []
        stale = valuation_details.get("stale_instruments") or []
        report.warnings.append(
            f"{status}: Engine 估值快照不可用于组合风险"
            f" (missing={len(missing)}, stale={len(stale)})"
        )
    if not returns:
        # R2-01：收益序列缺失时**数学指标保持不可用**（generate_risk_report 收到
        # returns=None 后 var_historical/sharpe/sortino/beta 等本就为 None），
        # 这里只补一条显式警告，**不把 0 当正常值**。
        report.warnings.append(
            f"INSUFFICIENT_RETURNS_HISTORY: 组合日收益序列不可用"
            f" (returns_status={returns_status}, sample_size=0)；"
            f"VaR/Sharpe/相关性等依赖历史收益的指标不可采信"
        )

    return {
        # 估值不是完整快照时，报告只可作诊断，不能被调用方当作可用组合风险。
        "success": valuation_ok,
        "status": valuation_status,
        # R2-01：与 valuation 同风格的收益供给状态（OK | INSUFFICIENT_HISTORY |
        # UNAVAILABLE）+ 样本量，供调用方判定指标可信度。
        "returns_status": returns_status,
        "returns_sample_size": len(returns),
        "report": {
            "var_historical": report.var_historical,
            "var_parametric": report.var_parametric,
            "var_monte_carlo": report.var_monte_carlo,
            "cvar": report.cvar,
            "max_drawdown": report.max_drawdown,
            "max_drawdown_duration": report.max_drawdown_duration,
            "sharpe_ratio": report.sharpe_ratio,
            "sortino_ratio": report.sortino_ratio,
            "beta": report.beta,
            "annualized_volatility": report.annualized_volatility,
            "portfolio_var": report.portfolio_var,
            "portfolio_cvar": report.portfolio_cvar,
            "position_count": report.position_count,
            "observed_position_count": observed_position_count,
            "total_exposure": report.total_exposure,
            "concentration_top1": report.concentration_top1,
            "concentration_top5": report.concentration_top5,
            "warnings": report.warnings,
            "valuation": valuation_details,
        },
    }


@extras_router.get(
    "/api/risk/stress-test/scenarios",
    summary="列出内置历史情景库",
    # 静态情景库结构: 最小对象契约
    response_model=dict[str, Any],
)
async def stress_test_scenarios(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """返回 scenario_stress 内置的历史情景元数据（不含个股 shock 明细）。"""
    try:
        from my_trader_pkg.risk.scenario_stress import HISTORICAL_SCENARIOS
    except ImportError as e:
        raise HTTPException(status_code=503, detail="scenario_stress module not available") from e

    scenarios = [
        {
            "name": shock.name,
            "description": shock.description,
            "scenario_type": shock.scenario_type.value,
            "index_shock_pct": shock.index_shock_pct,
            "volatility_multiplier": shock.volatility_multiplier,
            "correlation_uplift": shock.correlation_uplift,
            "liquidity_spread_multiplier": shock.liquidity_spread_multiplier,
            "has_sector_shocks": bool(shock.sector_shocks),
        }
        for shock in HISTORICAL_SCENARIOS.values()
    ]
    return {"success": True, "scenarios": scenarios}


@extras_router.post(
    "/api/risk/stress-test",
    summary="执行情景压力测试",
    # 本地计算结构化报告: 最小对象契约
    response_model=dict[str, Any],
)
async def stress_test_run(req: Request, user: User = Depends(get_current_user)) -> dict[str, Any]:
    """对投资组合应用情景 shock，返回压测报告。

    Body 字段：
      - ``positions``: 持仓列表（必填）—— [{instrument_id, quantity, market_value, side}]
        ``side`` 可选，LONG/BUY_LONG 为多头（默认），SHORT/SELL_SHORT 为空头；
        空头持仓 PnL 会反转 shock 方向（市场跌时空头盈利）。
      - ``metadata``: 个股元数据（可选）—— [{instrument_id, beta, sector, is_small_cap, avg_spread_bps}]
      - ``historical_names``: 要运行的历史情景名列表（可选，留空=不运行历史情景）
      - ``custom_shocks``: 用户自定义 shock 列表（可选）—— MarketShock 字段
      - ``run_all_historical``: 布尔，true 则运行全部内置历史情景（覆盖 historical_names）
      - ``breach_threshold``: 击穿阈值，默认 -0.10
    """
    from web_monitor.routers.extras import write_audit_log

    body = await req.json()
    try:
        from my_trader_pkg.risk.risk_analytics import PortfolioPosition
        from my_trader_pkg.risk.scenario_stress import (
            HISTORICAL_SCENARIOS,
            InstrumentMetadata,
            MarketShock,
            ScenarioStressTester,
            ScenarioType,
        )
    except ImportError as exc:
        raise HTTPException(status_code=503, detail="scenario_stress module not available") from exc

    # 解析持仓
    positions_data = body.get("positions") or []
    if not isinstance(positions_data, list) or not positions_data:
        raise HTTPException(status_code=400, detail="positions 字段必填且不能为空列表")
    try:
        positions = [
            PortfolioPosition(
                instrument_id=str(p.get("instrument_id", "")),
                quantity=float(p.get("quantity", 0)),
                market_value=float(p.get("market_value", 0)),
                side=str(p.get("side", "LONG")).upper(),
            )
            for p in positions_data
            if isinstance(p, dict) and p.get("instrument_id")
        ]
    except (TypeError, ValueError, OverflowError) as e:
        raise HTTPException(status_code=400, detail=f"positions 解析失败: {e}") from e

    # 解析元数据
    # J4 切片5 B4b-05 (2026-10-24): 裸 float() 对坏值("abc")抛异常冒泡 500,
    # NaN/Inf 静默入算污染压测报告, 负 beta/负 spread 产出反常结果; 对齐
    # 同端点 breach_threshold 的 try + isfinite + 非负闸, 坏值一律 400。
    metadata: dict[str, InstrumentMetadata] = {}
    for m in body.get("metadata") or []:
        if not isinstance(m, dict):
            continue
        inst_id = str(m.get("instrument_id", ""))
        if not inst_id:
            continue
        try:
            beta = float(m.get("beta", 1.0))
            spread = float(m.get("avg_spread_bps", 10.0))
        except (TypeError, ValueError, OverflowError) as e:
            raise HTTPException(
                status_code=400, detail=f"metadata[{inst_id}] 数值字段解析失败: {e}"
            ) from e
        if not (math.isfinite(beta) and math.isfinite(spread)):
            raise HTTPException(
                status_code=400,
                detail=f"metadata[{inst_id}] beta/avg_spread_bps 须为有限数",
            )
        if beta < 0 or spread < 0:
            raise HTTPException(
                status_code=400,
                detail=f"metadata[{inst_id}] beta/avg_spread_bps 须为非负数",
            )
        metadata[inst_id] = InstrumentMetadata(
            instrument_id=inst_id,
            beta=beta,
            sector=str(m.get("sector", "")),
            is_small_cap=bool(m.get("is_small_cap", False)),
            avg_spread_bps=spread,
        )

    # 收集要运行的 shock 列表
    shocks: list[MarketShock] = []

    if body.get("run_all_historical"):
        shocks.extend(HISTORICAL_SCENARIOS.values())
    else:
        for name in body.get("historical_names") or []:
            shock = HISTORICAL_SCENARIOS.get(str(name))
            if shock is not None:
                shocks.append(shock)

    for c in body.get("custom_shocks") or []:
        if not isinstance(c, dict):
            continue
        try:
            shocks.append(
                MarketShock(
                    name=str(c.get("name", "custom")),
                    description=str(c.get("description", "")),
                    scenario_type=ScenarioType.CUSTOM,
                    index_shock_pct=float(c.get("index_shock_pct", 0.0)),
                    volatility_multiplier=float(c.get("volatility_multiplier", 1.0)),
                    correlation_uplift=float(c.get("correlation_uplift", 0.0)),
                    liquidity_spread_multiplier=float(c.get("liquidity_spread_multiplier", 1.0)),
                    sector_shocks={
                        str(k): float(v) for k, v in (c.get("sector_shocks") or {}).items()
                    },
                    instrument_shocks={
                        str(k): float(v) for k, v in (c.get("instrument_shocks") or {}).items()
                    },
                )
            )
        except (TypeError, ValueError, OverflowError) as e:
            logger.warning(f"custom_shock 解析失败: {e}")

    if not shocks:
        raise HTTPException(
            status_code=400,
            detail="至少需要 historical_names / run_all_historical / custom_shocks 之一",
        )

    breach_threshold = body.get("breach_threshold")
    if breach_threshold is not None:
        # P3 修复 (2026-08-16): 裸 float() 对 str/bool 抛异常冒泡 500; NaN 逃逸。
        if isinstance(breach_threshold, bool):
            raise HTTPException(status_code=400, detail="breach_threshold must be a number")
        try:
            breach_threshold = float(breach_threshold)
        except (TypeError, ValueError, OverflowError) as e:
            raise HTTPException(
                status_code=400, detail=f"Invalid breach_threshold: {breach_threshold!r}"
            ) from e
        if not math.isfinite(breach_threshold):
            raise HTTPException(status_code=400, detail="breach_threshold must be finite")

    tester = ScenarioStressTester()
    report = tester.run_scenarios(positions, shocks, metadata, breach_threshold)

    def _serialize_position_result(r: Any) -> dict[str, Any] | None:
        if r is None:
            return None
        return {
            "instrument_id": r.instrument_id,
            "market_value_before": r.market_value_before,
            "market_value_after": r.market_value_after,
            "pnl": r.pnl,
            "pnl_pct": r.pnl_pct,
            "shock_applied_pct": r.shock_applied_pct,
        }

    def _serialize_scenario(s: Any) -> dict[str, Any]:
        return {
            "scenario_name": s.scenario_name,
            "scenario_description": s.scenario_description,
            "total_exposure_before": s.total_exposure_before,
            "total_exposure_after": s.total_exposure_after,
            "total_pnl": s.total_pnl,
            "total_pnl_pct": s.total_pnl_pct,
            "worst_position": _serialize_position_result(s.worst_position),
            "best_position": _serialize_position_result(s.best_position),
            "breach_threshold": s.breach_threshold,
            "position_results": [_serialize_position_result(p) for p in s.position_results],
        }

    write_audit_log(
        "RISK_STRESS_TEST",
        {
            "operator": user.username,
            "scenario_count": len(shocks),
            "position_count": len(positions),
            "breach_count": report.breach_count,
        },
    )

    return {
        "success": True,
        "report": {
            "scenario_results": [_serialize_scenario(r) for r in report.scenario_results],
            "worst_scenario": (
                _serialize_scenario(report.worst_scenario) if report.worst_scenario else None
            ),
            "best_scenario": (
                _serialize_scenario(report.best_scenario) if report.best_scenario else None
            ),
            "avg_pnl_pct": report.avg_pnl_pct,
            "breach_count": report.breach_count,
            "warnings": report.warnings,
        },
    }


# F-5 (ED-F17, 2026-09-22): /api/risk/guards 只读透传超时 —— 快速降级 (≤1s),
# 不走 COMMAND_TIMEOUT_SEC (默认 12s); 引擎离线/挂起时保证前端 ≤1s 拿到
# degraded 结果 (available=False), 不再卡 12s IPC 超时。
_RISK_GUARDS_CMD_TIMEOUT_SEC: float = 1.0


@extras_router.get(
    "/api/risk/guards",
    summary="Pre-Trade 守卫状态聚合",
    # Engine ack 透传聚合: 最小对象契约
    response_model=dict[str, Any],
)
async def risk_guards_status(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """聚合下单热路径上的所有 pre-trade 守卫状态。

    每个 guard 独立 try/except——某一项不可用时其他仍能返回；前端按
    ``available`` 字段判断是否显示详情。
    """
    from web_monitor.routers.extras import get_bridge

    result: dict[str, Any] = {
        "ts": int(time.time()),
        # BS-F03 复核轮（第三次独立复核 20260929）: 急停态是引擎 ack 的**顶层**
        # 字段（不在 guards 段名白名单内）。旧实现只按段名 cherry-pick ⇒ 本端点
        # 恒不返回它 ⇒ 在线恢复端点在 docstring 里写的前置条件（先经本端点读
        # trading_halt_reason，再逐字确认解除）在 Web/API 面**无法执行**：操作员
        # 拿不到要确认的原因，只能靠日志或先验常量。离线（engine 不可达）保持
        # None = 未知（不返回假 False，见 web_monitor/AGENTS.md 降级口径）。
        "trading_halted": None,
        "trading_halt_reason": None,
        "guards": {
            "fat_finger": {
                "available": False,
                "name": "Fat-finger 风控",
                "description": "下单数量异常拦截（中位数 × 倍数 / 绝对上限）",
            },
            "daily_loss": {
                "available": False,
                "name": "日内亏损硬限制",
                "description": "realized + unrealized 合并；触发后自动紧急停止",
            },
            "net_exposure": {
                "available": False,
                "name": "净敞口守卫",
                "description": "净/总敞口、回撤、行业权重四道阈值",
            },
            "sector_exposure": {
                "available": False,
                "name": "行业暴露守卫",
                "description": "按 akshare 行业映射限制单行业最大权重",
            },
            "restricted_list": {
                "available": False,
                "name": "限制名单",
                "description": "买/卖/双向禁交易，含观察名单",
            },
            "price_limit_tracker": {
                "available": False,
                "name": "涨跌停跟踪",
                "description": "封板时跳过同向开仓，避免空头追涨",
            },
        },
    }

    # BUG-DG-301/SED-DG-102（D 组三轮审计，2026-08-18 IPC 透传批）：FFG / NEG /
    # RL / PLT 原直读 Web 进程本地空单例（四进程架构下恒空/陈旧数据）——改为
    # 一次 CMD_RISK_GUARDS_STATUS 查询 Engine 真实实例并分拆（含既有 DLG/EPG/
    # SEG/sizer 段同源）。Engine 离线/超时 → 各项保持 available=False（degraded）。
    # F-5 (ED-F17, 2026-09-22): 只读状态聚合端点改用 1s 快速失败超时 —— 旧用
    # COMMAND_TIMEOUT_SEC(默认 12s), Engine 离线/挂起时前端 RiskView 卡 12s
    # (盘中复核升级为确定问题)。降级语义不变: 超时/不可达 → available=False。
    # 与同文件 /api/infra/health 的 2.0s 只读透传超时同模式 (send_command 本身
    # 已取消 engine_online 硬门控, 通道真不可达时 ConnectionError 秒回)。
    bridge = get_bridge()
    ack: dict[str, Any] | None = None
    if bridge is not None:
        try:
            ack = await bridge.send_command(
                ipc_msgs.CMD_RISK_GUARDS_STATUS, {}, timeout=_RISK_GUARDS_CMD_TIMEOUT_SEC
            )
        except Exception as e:
            logger.debug(f"risk_guards IPC 透传失败: {e}")
    if isinstance(ack, dict):
        # 审计追修 2026-08-18（#3590 复审）：分拆按本端点声明的 guard 段遍历
        # ——engine_position 等未声明段不进本端点（前端 RiskView 固定 7 段卡片，
        # EPG 数据走 /risk/dashboard 与 /api/risk/report 专链）；按声明外段名
        # update 会 KeyError 500。DLG/SEG/sizer 段同源并入此处，不再单独二查。
        for _sec in result["guards"]:
            state = ack.get(_sec)
            if isinstance(state, dict) and state:
                merged = {k: v for k, v in state.items() if k != "available"}
                if "error" in state:
                    merged["error"] = str(state["error"])
                else:
                    merged["available"] = True
                result["guards"][_sec].update(merged)
        # BS-F03 复核轮: 顶层急停态透传（只读、fail-soft；缺键时不伪装成 False）。
        if "trading_halted" in ack:
            result["trading_halted"] = bool(ack.get("trading_halted"))
            result["trading_halt_reason"] = str(ack.get("trading_halt_reason") or "")

    return result


@extras_router.get("/api/risk/rules", summary="风控规则定义只读查询", response_model=dict[str, Any])
async def risk_rules(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """规则引擎的规则定义（规则权威态在 Engine，经 CMD_RISK_RULES 透传）.

    风控守卫域**禁 web 直读**：web 进程直读 ``configs/risk_rules.json`` 会与
    Engine 已加载 + ``enabled`` 开关的真实态漂移。Engine 离线/超时 →
    ``{"available": false, "reason": ...}``，**不返假空 rules**（空缺与「读不到」
    必须可区分）；超时口径与 ``/api/risk/guards`` 一致（1s 快速失败，离线不卡前端）。
    """
    from web_monitor.routers.extras import get_bridge

    bridge = get_bridge()
    if bridge is None:
        return {"available": False, "reason": "bridge_unavailable"}
    try:
        ack: Any = await bridge.send_command(
            ipc_msgs.CMD_RISK_RULES, {}, timeout=_RISK_GUARDS_CMD_TIMEOUT_SEC
        )
    except Exception as e:
        logger.debug(f"risk_rules IPC 透传失败: {e}")
        return {"available": False, "reason": "engine_unavailable"}
    if isinstance(ack, dict) and ack.get("available"):
        rules = ack.get("rules")
        rule_list = rules if isinstance(rules, list) else []
        count = ack.get("count")
        return {
            "available": True,
            "count": int(count) if isinstance(count, int) else len(rule_list),
            "rules": rule_list,
        }
    if isinstance(ack, dict) and ack.get("error"):
        return {"available": False, "reason": "engine_error", "error": str(ack["error"])}
    return {"available": False, "reason": "engine_unavailable"}


@extras_router.get(
    "/api/risk/restricted-list", summary="禁限名单快照（只读）", response_model=dict[str, Any]
)
async def risk_restricted_list(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """禁限名单快照（数据源 = CMD_RISK_GUARDS_STATUS 的 ``restricted_list`` 段）.

    薄封装：与 ``/api/risk/guards`` 同一次 IPC 透传口径、同 1s 快速失败超时；
    Engine 离线/超时/该段读取失败 → ``available=false`` 降级，不返假空名单。
    """
    from web_monitor.routers.extras import get_bridge

    bridge = get_bridge()
    if bridge is None:
        return {"available": False, "reason": "bridge_unavailable"}
    try:
        ack: Any = await bridge.send_command(
            ipc_msgs.CMD_RISK_GUARDS_STATUS, {}, timeout=_RISK_GUARDS_CMD_TIMEOUT_SEC
        )
    except Exception as e:
        logger.debug(f"restricted_list IPC 透传失败: {e}")
        return {"available": False, "reason": "engine_unavailable"}
    section = ack.get("restricted_list") if isinstance(ack, dict) else None
    if isinstance(section, dict) and section:
        return {"restricted_list": section}
    return {"available": False, "reason": "engine_unavailable"}
