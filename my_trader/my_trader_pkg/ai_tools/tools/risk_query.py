"""风控 / 合规 状态查询 AI 工具集 (Phase 1 S1.2 + Sprint 4-A 扩展).

将平台已有的事前风控状态 (daily_loss / compliance_limits) 暴露为 LLM 可查工具.
**全部只读**, 不修改任何风控配置. 调整限额属于 ``destructive`` 操作, 在 S1.4
``compliance`` 工具集中提供 (强制审批 + WORM 审计).

工具清单 (8 = 原 4 + Sprint 4-A 新 4)
=====================================
1. ``query_daily_loss``          —— 日内累计盈亏与硬限熔断状态
2. ``query_compliance_state``    —— 合规限额快照 (违规/告警数 + 明细)
3. ``query_compliance_audit``    —— 合规审计最近 N 条
4. ``query_risk_snapshot``       —— 综合风险状态汇总 (LLM 一次性拉全景)
5. ``query_var`` (Sprint 4-A)    —— 历史模拟 VaR / CVaR (1d / 5d, 95% / 99%)
6. ``stress_test`` (Sprint 4-A)  —— 单一情景应力测试 (暴跌 / 利率上行 / 流动性收紧)
7. ``query_correlation`` (Sprint 4-A) —— 持仓对相关性矩阵 (基于近 N 日收益)
8. ``query_drawdown_path`` (Sprint 4-A) —— 近 N 日权益曲线最大回撤轨迹

红线对应
========
- R1: 仅读 guard 状态, 不触发 ``check()`` 或修改 max_daily_loss
- R2: 工具实现位于 ``python/ai_tools/tools/``, 通过 ``ai_bridge`` IPC 路由
- R3: 风控/合规层与双通道无关, 数据本身就是跨通道合并视图
- Sprint 4-A 新工具基于 ``PositionStore`` + 历史 PnL 序列 (可注入), 不接外部数据
"""

from __future__ import annotations

import logging
import math
from typing import Any

from ._common import err as _err, ok as _ok

from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p

logger = logging.getLogger("hx.ai_tools.risk_query")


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


# ──────────────────────────────────────────────────────────────────
# 工具实现
# ──────────────────────────────────────────────────────────────────


async def _query_daily_loss(**_: Any) -> dict[str, Any]:
    """返回 ``DailyLossGuard`` 当前状态.

    字段
    ----
    - account_id: 账户标识
    - realized_pnl: 当日累计已实现盈亏 (元)
    - max_daily_loss: 配置的硬亏损上限 (元, 正值)
    - breached: 是否已触发熔断
    - breach_time: 熔断 Unix 秒时间戳 (未触发 = 0)
    - utilization: |realized_pnl| / max_daily_loss (亏损时)
    """
    try:
        from my_trader_pkg.risk.daily_loss_guard import get_daily_loss_guard

        guard = get_daily_loss_guard()
    except Exception as e:
        logger.debug("DailyLossGuard 不可用", exc_info=True)
        return _err(f"daily_loss_guard_unavailable: {e}")

    try:
        realized = _to_float(guard.realized_pnl)
        max_loss = _to_float(guard.max_daily_loss)
        breached = bool(guard.breached)
        breach_time = _to_float(guard.breach_time)
        account_id = str(guard.account_id)
        # utilization 只衡量亏损方向 (realized_pnl < 0 时)
        utilization = None
        if realized is not None and max_loss is not None and max_loss > 0:
            loss = -realized if realized < 0 else 0.0
            utilization = min(1.0, loss / max_loss) if max_loss > 0 else 0.0
        return _ok(
            account_id=account_id,
            realized_pnl=realized,
            max_daily_loss=max_loss,
            breached=breached,
            breach_time=breach_time,
            loss_utilization=utilization,
        )
    except Exception as e:
        logger.exception("query_daily_loss 异常")
        return _err(str(e))


async def _query_compliance_state(**_: Any) -> dict[str, Any]:
    """返回 ``ComplianceLimitManager.snapshot()`` (限额数 / 违规数 / 告警数 / 明细)."""
    try:
        from my_trader_pkg.risk.compliance_limits import get_compliance_limit_manager

        mgr = get_compliance_limit_manager()
    except Exception as e:
        logger.debug("ComplianceLimitManager 不可用", exc_info=True)
        return _err(f"compliance_manager_unavailable: {e}")

    try:
        snap = mgr.snapshot()
        if getattr(snap, "available", True) is False:
            raise ValueError(f"合规限额诊断不可用: {snap.reason}")
        details = getattr(snap, "details", {}) or {}
        return _ok(
            snapshot_at=str(getattr(snap, "snapshot_at", "")),
            total_limits=int(getattr(snap, "total_limits", 0)),
            violations=int(getattr(snap, "violations", 0)),
            warnings=int(getattr(snap, "warnings", 0)),
            details=details,
        )
    except Exception as e:
        logger.exception("query_compliance_state 异常")
        return _err(str(e))


async def _query_compliance_audit(*, limit: int = 50, **_: Any) -> dict[str, Any]:
    """返回 ``ComplianceLimitManager`` 内存审计日志最近 N 条."""
    try:
        from my_trader_pkg.risk.compliance_limits import get_compliance_limit_manager

        mgr = get_compliance_limit_manager()
    except Exception as e:
        return _err(f"compliance_manager_unavailable: {e}")

    try:
        limit = max(1, min(int(limit or 50), 1000))
        entries = mgr.get_audit_log(limit=limit)
        return _ok(count=len(entries), entries=entries, limit=limit)
    except Exception as e:
        logger.exception("query_compliance_audit 异常")
        return _err(str(e))


async def _query_risk_snapshot(**_: Any) -> dict[str, Any]:
    """一次性拉取风险全景: 日内亏损 + 合规快照 + 持仓数 + Cache 就绪.

    任一子项失败用 ``error`` 字段就地记录, 不阻断其他子项返回; 同时顶层
    ``degraded=true`` + ``errors`` 汇总 (G-019: 部分失败不得静默 success=true
    全绿, LLM 快速扫 success 会误读「风险正常」).
    LLM 用这个工具做"开盘前/盘中"一句话风险体检.
    """
    payload: dict[str, Any] = {}
    degraded_errors: list[str] = []

    # 日内亏损
    try:
        from my_trader_pkg.risk.daily_loss_guard import get_daily_loss_guard

        guard = get_daily_loss_guard()
        payload["daily_loss"] = {
            "account_id": str(guard.account_id),
            "realized_pnl": _to_float(guard.realized_pnl),
            "max_daily_loss": _to_float(guard.max_daily_loss),
            "breached": bool(guard.breached),
        }
    except Exception as e:
        payload["daily_loss"] = {"error": str(e)}
        degraded_errors.append(f"daily_loss: {e}")

    # 合规快照
    try:
        from my_trader_pkg.risk.compliance_limits import get_compliance_limit_manager

        mgr = get_compliance_limit_manager()
        snap = mgr.snapshot()
        if getattr(snap, "available", True) is False:
            raise ValueError(f"合规限额诊断不可用: {snap.reason}")
        payload["compliance"] = {
            "snapshot_at": str(getattr(snap, "snapshot_at", "")),
            "total_limits": int(getattr(snap, "total_limits", 0)),
            "violations": int(getattr(snap, "violations", 0)),
            "warnings": int(getattr(snap, "warnings", 0)),
        }
    except Exception as e:
        payload["compliance"] = {"error": str(e)}
        degraded_errors.append(f"compliance: {e}")

    # 持仓数 + Cache 就绪
    try:
        from my_trader_pkg.position.position_source_of_truth import get_position_store

        store = get_position_store()
        all_pos = store.get_all() or {}
        active = sum(1 for s in all_pos.values() if abs(getattr(s, "net_quantity", 0)) > 1e-9)
        payload["positions"] = {"total": len(all_pos), "active": active}
    except Exception as e:
        payload["positions"] = {"error": str(e)}
        degraded_errors.append(f"positions: {e}")

    try:
        from my_trader_pkg.market.market_data_view import get_market_data_view

        payload["market_data_view_ready"] = bool(get_market_data_view().ready)
    except Exception as e:
        payload["market_data_view_ready"] = False
        payload.setdefault("warnings", []).append(f"mdv: {e}")
        degraded_errors.append(f"mdv: {e}")

    return _ok(**payload, degraded=bool(degraded_errors), errors=degraded_errors)


# ──────────────────────────────────────────────────────────────────
# Sprint 4-A 新工具实现 (历史模拟法, 不接外部数据)
# ──────────────────────────────────────────────────────────────────


def _load_pnl_series(window: int = 60) -> list[float]:
    """加载最近 N 日组合级日度已实现 PnL 序列 (单位: 元, 升序时间轴)。

    数据源 (2026-07-12 接线, 替代此前恒返回空的占位实现)
    ---------------------------------------------------
    ``persistence.DailyPnlRepo.load_recent_series`` —— ``daily_pnl`` 表,
    由 ``DailyLossGuard.record_fill`` 在每笔成交时 upsert、按 (trade_date,
    account_id) 主键持久化。这里取跨账户求和的组合口径。

    语义与限制
    ----------
    - 只含**已实现** PnL (guard 口径), 不含浮动盈亏 —— 与 query_daily_loss
      的 realized_pnl 同源, 历史模拟 VaR 因此偏保守。
    - 引擎未实盘跑满 N 日前样本自然不足, 调用方 (query_var 等) 在 <5 样本时
      就地报 ``insufficient_pnl_history``, 不会用空数据算假 VaR。
    - 任何读取异常按"无数据"处理 (返回 []) 并 debug 留痕 —— 只读工具不把
      持久化故障升级为工具崩溃。
    """
    try:
        from my_trader_pkg.engine.persistence import DailyPnlRepo

        return [pnl for _, pnl in DailyPnlRepo.load_recent_series(window=window)]
    except Exception:
        # Opus 审计建议 (#1897): warning 而非 debug —— DB 损坏/schema 漂移等真实
        # 故障不该被静默成"无历史", 运维需要在日志里看得见
        logger.warning("_load_pnl_series: daily_pnl 读取失败, 按无历史处理", exc_info=True)
        return []


def _percentile(values: list[float], q: float) -> float:
    """分数制（q∈0..1）线性插值百分位副本.

    ED-C14 第 4 拷贝（2026-10-20 用户裁决）：**登记豁免**，不接
    ``common.num_utils.percentile_linear``（后者 q∈0..100）。两式代数等价，但
    ``q*100`` 的舍入路径不同，无法证明零行为变化，故保留单源于本模块；
    等价性由 ``tests/test_ed_c14_mechanical_20261020.py`` 的整数网格对拍钉覆盖
    （含 q=0/0.5/1、空集→0.0、单元素）。**不要**在无新裁决时改接或改实现。
    """
    if not values:
        return 0.0
    s = sorted(values)
    idx = (len(s) - 1) * q
    lo, hi = math.floor(idx), math.ceil(idx)
    if lo == hi:
        return s[lo]
    frac = idx - lo
    return s[lo] * (1 - frac) + s[hi] * frac


async def _query_var(
    *,
    confidence: float = 0.95,
    horizon_days: int = 1,
    window: int = 60,
    **_: Any,
) -> dict[str, Any]:
    """历史模拟 VaR / CVaR (单位: 元).

    - ``confidence``: 置信度, 0.95 / 0.99 常用.
    - ``horizon_days``: 持有期 (天). 用 √h 缩放 1d VaR.
    - ``window``: 历史回溯天数, 默认 60.

    返回
    ----
    - ``var_value``: VaR 估计 (正值 = 最大可能亏损)
    - ``cvar_value``: 条件 VaR (Expected Shortfall)
    - ``sample_size``: 实际可用样本数
    - ``method``: ``historical_simulation``
    """
    try:
        conf = float(confidence)
        h = max(1, int(horizon_days))
        w = max(5, min(int(window or 60), 500))
    except (TypeError, ValueError, OverflowError) as e:
        return _err(f"invalid_param: {e}")

    if not (0.5 <= conf < 1.0):
        return _err("confidence must be in [0.5, 1.0)")

    series = _load_pnl_series(w)
    if len(series) < 5:
        return _err(
            "insufficient_pnl_history",
            sample_size=len(series),
            min_required=5,
            note="需先累积至少 5 个交易日的 PnL 历史",
        )

    # 历史模拟: VaR = -percentile(returns, 1-conf), 损失为正
    q = 1.0 - conf
    var_1d = -_percentile(series, q)
    # G-008: 窗口内无亏损时 var_1d 为负, 违反「正值=最大可能亏损」约定, 且
    # 此时 tail 条件 ``x <= -var_1d``(正值) 会把几乎所有样本收进尾部,
    # CVaR 退化为全样本均值相反数 —— 语义完全错乱. clamp 到 0 并显式 note.
    var_clamped = max(0.0, var_1d)
    tail = [x for x in series if x <= -var_clamped]
    cvar_1d = -(sum(tail) / len(tail)) if var_clamped > 0 and tail else 0.0
    scale = math.sqrt(h)

    return _ok(
        var_value=round(var_clamped * scale, 2),
        cvar_value=round(cvar_1d * scale, 2),
        confidence=conf,
        horizon_days=h,
        sample_size=len(series),
        window=w,
        method="historical_simulation",
        note=(
            "var_value=0: 该置信度下历史窗口内无亏损样本 (分位落在盈利区), "
            "勿解读为「亏损 0 元」的保证"
        )
        if var_1d <= 0
        else None,
    )


async def _stress_test(
    *,
    scenario: str = "market_crash",
    shock_pct: float | None = None,
    **_: Any,
) -> dict[str, Any]:
    """单情景应力测试 (按当前持仓估算冲击亏损).

    内置情景 (可通过 ``shock_pct`` 覆盖)
    -----------------------------------
    - ``market_crash``      —— 全市场下跌 (默认 -10%)
    - ``rate_hike``         —— 利率上行 (按 duration 简化 -3%)
    - ``liquidity_drought`` —— 流动性枯竭 (按 vol_adj -7%)
    - ``custom``            —— 必须传 ``shock_pct``

    冲击口径: ``loss = position_value * shock_pct`` (考虑多空方向),
    ``portfolio_impact = sum(loss) = net_exposure * shock_pct``.
    """
    presets = {
        "market_crash": -0.10,
        "rate_hike": -0.03,
        "liquidity_drought": -0.07,
    }
    if scenario == "custom":
        if shock_pct is None:
            return _err("custom 场景需传 shock_pct (例: -0.05)")
        try:
            shock = float(shock_pct)
        except (TypeError, ValueError, OverflowError):
            return _err("shock_pct 必须可解析为 float")
    elif scenario in presets:
        shock = float(shock_pct) if shock_pct is not None else presets[scenario]
    else:
        return _err(
            f"unknown scenario: {scenario!r}",
            available=list(presets.keys()) + ["custom"],
        )

    if not (-0.99 <= shock <= 0.99):
        return _err("shock_pct 应在 [-0.99, 0.99] 内")

    try:
        from my_trader_pkg.position.position_source_of_truth import get_position_store

        store = get_position_store()
    except Exception as e:
        return _err(f"position_store_unavailable: {e}")

    # G-003: PositionSnapshot 无 last_price/avg_cost 字段 —— 旧写法
    # ``getattr(snap, "last_price", 0) or getattr(snap, "avg_cost", 0)`` 恒取
    # 默认值 0, 全部持仓被静默跳过 (敞口/冲击亏损恒 0). 价格口径改为:
    # MarketDataView 现价 → avg_price 成本价兜底; 两者皆无才跳过并计数标注.
    try:
        from my_trader_pkg.market.market_data_view import get_market_data_view

        mdv = get_market_data_view()
    except Exception:
        mdv = None

    gross_exposure = 0.0
    net_exposure = 0.0
    contributions: dict[str, float] = {}
    unpriced = 0
    priced_by_cost = 0
    try:
        all_pos = store.get_all() or {}
        for sym, snap in all_pos.items():
            qty = float(getattr(snap, "net_quantity", 0))
            avg = float(getattr(snap, "avg_price", 0))
            px: float | None = None
            if mdv is not None:
                mdv_px = mdv.get_price_or_none(sym)
                if mdv_px is not None:
                    px = float(mdv_px)
            if px is None and avg > 0:
                px = avg
                priced_by_cost += 1
            if px is None or px <= 0 or qty == 0:
                unpriced += 1
                continue
            value = qty * px
            gross_exposure += abs(value)
            net_exposure += value
            # R-P1-3 修复: 空头(qty<0)在暴跌(shock>0)中盈利, loss 应为 value*shock
            # 原实现 abs(value)*shock 对多空一视同仁, 空头在暴跌中被误计为亏损
            loss = value * shock
            contributions[str(sym)] = round(loss, 2)
    except Exception as e:
        logger.exception("stress_test 持仓遍历异常")
        return _err(str(e))

    # R-P1-3 二次审计修正: portfolio_impact 改为与 loss 一致的口径 (net_exposure * shock),
    # 避免空头持仓时 gross_exposure * shock 高估组合损失且与 top_contributors 加总矛盾
    impact = round(net_exposure * shock, 2)
    # 按贡献排序取 top-10
    top = sorted(contributions.items(), key=lambda kv: kv[1])[:10]

    return _ok(
        scenario=scenario,
        shock_pct=shock,
        gross_exposure=round(gross_exposure, 2),
        net_exposure=round(net_exposure, 2),
        portfolio_impact=impact,
        top_contributors=[{"symbol": s, "impact": v} for s, v in top],
        position_count=len(contributions),
        unpriced=unpriced,
        priced_by_cost=priced_by_cost,
        note="按 position_value × shock 估算 (考虑多空方向), 不计 beta / 波动率交互; "
        "unpriced=无现价且无成本价被跳过的持仓数, priced_by_cost=以成本价估值的持仓数",
    )


async def _query_correlation(
    *,
    symbols: list[str] | None = None,
    window: int = 60,
    **_: Any,
) -> dict[str, Any]:
    """持仓对相关性矩阵 (Pearson, 基于 ``window`` 日日收益).

    - ``symbols``: 显式指定时只算这些; ``None`` = 当前持仓 (active != 0).
    - ``window``: 历史回溯天数, 默认 60.

    R1: 仅 ``PositionStore`` 提供的历史 quote, 不调外部 API.
    """
    try:
        w = max(5, min(int(window or 60), 500))
    except (TypeError, ValueError, OverflowError):
        return _err("window 必须可解析为 int")

    targets: list[str]
    try:
        from my_trader_pkg.position.position_source_of_truth import get_position_store

        store = get_position_store()
        all_pos = store.get_all() or {}
        if symbols is not None:
            targets = [str(s) for s in symbols if s]
        else:
            targets = [
                str(sym)
                for sym, snap in all_pos.items()
                if abs(float(getattr(snap, "net_quantity", 0))) > 1e-9
            ]
    except Exception as e:
        return _err(f"position_store_unavailable: {e}")

    if len(targets) < 2:
        return _err("至少需要 2 个标的, 当前 active 持仓不足", available_symbols=targets)

    # 拉收益序列 (注入接口: returns_provider; 默认走 store.get_returns_series)
    requested = len(targets)
    series_map: dict[str, list[float]] = {}
    for sym in targets[:30]:  # 上限 30, 防爆内存 (G-032: 截断显式标注)
        try:
            get_ret = getattr(store, "get_returns_series", None)
            ret = list(get_ret(sym, w)) if callable(get_ret) else []
            if len(ret) >= 5:
                series_map[sym] = ret
        except Exception:
            logger.debug("get_returns_series %s 失败", sym, exc_info=True)

    if len(series_map) < 2:
        return _err(
            "insufficient_returns_history",
            requested=len(targets),
            available=len(series_map),
            min_required=2,
            note="PositionStore.get_returns_series 未实现或历史不足, 接 Sprint 5 实盘后累积",
        )

    # Pearson r
    def _pearson(a: list[float], b: list[float]) -> float:
        n = min(len(a), len(b))
        if n < 3:
            return 0.0
        ax, bx = a[-n:], b[-n:]
        mean_a = sum(ax) / n
        mean_b = sum(bx) / n
        num = sum((ax[i] - mean_a) * (bx[i] - mean_b) for i in range(n))
        sa = math.sqrt(sum((x - mean_a) ** 2 for x in ax))
        sb = math.sqrt(sum((x - mean_b) ** 2 for x in bx))
        if sa < 1e-12 or sb < 1e-12:
            return 0.0
        return max(-1.0, min(1.0, num / (sa * sb)))

    syms = sorted(series_map.keys())
    matrix: dict[str, dict[str, float]] = {}
    for s1 in syms:
        row: dict[str, float] = {}
        for s2 in syms:
            row[s2] = 1.0 if s1 == s2 else round(_pearson(series_map[s1], series_map[s2]), 4)
        matrix[s1] = row

    return _ok(
        symbols=syms,
        window=w,
        matrix=matrix,
        method="pearson",
        requested=requested,
        computed=len(series_map),
        truncated=requested > len(series_map),
        note="对角恒为 1; 仅持仓内, 不含全市场对照; "
        "相关性按各自序列尾部对齐, 历史起点/缺失日不同时存在错位失真",
    )


async def _query_drawdown_path(
    *,
    window: int = 252,
    base_capital: float | None = None,
    **_: Any,
) -> dict[str, Any]:
    """近 N 日权益曲线最大回撤轨迹.

    - ``base_capital``: 归一基数 (真实本金/权益, 元, >0). 传则按真实本金归一,
      回撤量级与真实口径一致; 不传按累计 PnL 推导基数 (失真, 见 note).

    返回
    ----
    - ``equity_curve``: 权益序列 (起点归一为 1.0)
    - ``drawdown_curve``: 回撤序列 (负值, 0 表示创新高)
    - ``max_drawdown``: 最大回撤 (负小数, -0.05 = -5%)
    - ``max_drawdown_at``: 最大回撤发生在序列哪一天 (索引)
    - ``recovery_days``: 从谷底回到前高经过的交易日 (未恢复 = None)
    - ``base_source``: 归一基数来源 (base_capital / pnl_derived)
    """
    try:
        w = max(5, min(int(window or 252), 1000))
    except (TypeError, ValueError, OverflowError):
        return _err("window 必须可解析为 int")

    # G-009: 归一基数必须可注入真实本金. 无真实本金时旧口径用「累计绝对盈亏和」
    # 做基数, 回撤量级随路径漂移 (先盈后亏 vs 先亏后盈同数据不同 base), 与任何
    # 真实权益口径对不上 —— 保留但显式标注 base_source, 不让 LLM 当真实回撤读.
    base_cap: float | None = None
    if base_capital is not None:
        try:
            base_cap = float(base_capital)
        except (TypeError, ValueError, OverflowError):
            return _err("base_capital 必须可解析为 float")
        if base_cap <= 0:
            return _err("base_capital 必须 > 0")

    series = _load_pnl_series(w)
    if len(series) < 5:
        return _err(
            "insufficient_pnl_history",
            sample_size=len(series),
            min_required=5,
        )

    if base_cap is not None:
        base = base_cap
        base_source = "base_capital"
    else:
        base = max(abs(sum(series)) * 1.5, sum(abs(x) for x in series), 1.0)
        base_source = "pnl_derived"
    cum = 0.0
    equity = []
    for x in series:
        cum += x
        equity.append(round(1.0 + cum / base, 6))

    peak = equity[0]
    dd: list[float] = []
    max_dd = 0.0
    max_dd_at = 0
    for i, e in enumerate(equity):
        peak = max(peak, e)
        d = (e - peak) / peak if peak > 0 else 0.0
        dd.append(round(d, 6))
        if d < max_dd:
            max_dd = d
            max_dd_at = i

    # 恢复天数: 从 max_dd_at 之后第一次 equity ≥ peak
    recovery: int | None = None
    peak_at_dd = equity[max_dd_at] / (1.0 + max_dd) if max_dd < 0 else equity[max_dd_at]
    for j in range(max_dd_at + 1, len(equity)):
        if equity[j] >= peak_at_dd:
            recovery = j - max_dd_at
            break

    return _ok(
        equity_curve=equity,
        drawdown_curve=dd,
        max_drawdown=round(max_dd, 6),
        max_drawdown_at=max_dd_at,
        recovery_days=recovery,
        sample_size=len(series),
        window=w,
        method="pnl_cumulative_normalized",
        base_source=base_source,
        note=(
            "pnl_derived 基数与真实权益无关, 回撤量级失真, 仅作相对比较; "
            "需真实口径时传 base_capital (如 query_account.total_asset)"
        )
        if base_source == "pnl_derived"
        else None,
    )


# ──────────────────────────────────────────────────────────────────
# 注册入口
# ──────────────────────────────────────────────────────────────────


def register_all(dispatcher: Any | None = None) -> None:
    """注册风控 / 合规状态查询工具."""
    del dispatcher  # 未使用
    registry = get_tool_registry()

    # ── 1. query_daily_loss ──────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="query_daily_loss",
            description=(
                "查询当日累计盈亏与日内亏损硬限熔断状态. "
                "字段含 realized_pnl, max_daily_loss, breached, breach_time, loss_utilization. "
                "loss_utilization = |亏损| / 上限, 1.0 表示已触顶."
            ),
            parameters={"type": "object", "properties": {}, "required": []},
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "account_id": p("string"),
                    "realized_pnl": p("number"),
                    "max_daily_loss": p("number"),
                    "breached": p("boolean"),
                    "breach_time": p("number"),
                    "loss_utilization": p("number"),
                    "error": p("string"),
                },
            },
            category="risk_query",
            # RULING-5 (G5 独立审计 2026-09-28 补漏): 实盘账户派生数据读
            # (P&L/敞口/持仓) 与 query_account/funds_balance 同信息类 ——
            # research 最小权出口只服务研究数据, 统一 [trader,pm,admin]。
            rbac_scope=["trader", "pm", "admin"],
            latency_class="read_snapshot",
            tags=["风控", "日内亏损", "熔断"],
            rate_limit="60/min",
        ),
        handler=_query_daily_loss,
    )

    # ── 2. query_compliance_state ────────────────────────────────────
    registry.register(
        ToolSchema(
            name="query_compliance_state",
            description=(
                "查询合规限额快照 —— 配置的限额条数, 违规和告警数, 以及每条限额明细 "
                "(类型/上限/告警阈值/scope). 不修改限额配置; 调整需走 S1.4 compliance 工具集."
            ),
            parameters={"type": "object", "properties": {}, "required": []},
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "snapshot_at": p("string"),
                    "total_limits": p("integer"),
                    "violations": p("integer"),
                    "warnings": p("integer"),
                    "details": p("object"),
                    "error": p("string"),
                },
            },
            category="risk_query",
            # RULING-5 (G5 独立审计 2026-09-28 补漏): 实盘账户派生数据读
            # (P&L/敞口/持仓) 与 query_account/funds_balance 同信息类 ——
            # research 最小权出口只服务研究数据, 统一 [trader,pm,admin]。
            rbac_scope=["trader", "pm", "admin"],
            latency_class="read_snapshot",
            tags=["合规", "限额", "snapshot"],
            rate_limit="60/min",
        ),
        handler=_query_compliance_state,
    )

    # ── 3. query_compliance_audit ────────────────────────────────────
    registry.register(
        ToolSchema(
            name="query_compliance_audit",
            description=(
                "查询合规审计日志最近 N 条 (内存审计, 同时也写入 compliance_audit.log). "
                "供 LLM 做'今天哪些操作触发了合规告警'之类的复盘."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "limit": p(
                        "integer",
                        "返回上限 1-1000",
                        minimum=1,
                        maximum=1000,
                        default=50,
                    ),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "count": p("integer"),
                    "entries": p("array"),
                    "limit": p("integer"),
                    "error": p("string"),
                },
            },
            category="risk_query",
            # RULING-5 (G5 独立审计 2026-09-28 补漏): 实盘账户派生数据读
            # (P&L/敞口/持仓) 与 query_account/funds_balance 同信息类 ——
            # research 最小权出口只服务研究数据, 统一 [trader,pm,admin]。
            rbac_scope=["trader", "pm", "admin"],
            latency_class="read_snapshot",
            tags=["合规", "审计", "回放"],
            rate_limit="30/min",
        ),
        handler=_query_compliance_audit,
    )

    # ── 4. query_risk_snapshot ───────────────────────────────────────
    registry.register(
        ToolSchema(
            name="query_risk_snapshot",
            description=(
                "一次性获取风险全景: 日内亏损 + 合规快照 + 持仓数 + 行情 Cache 就绪. "
                "适合 LLM 一句话回答'当前账户风险状态怎么样'. 任一子项失败用 error "
                "字段就地记录, 不阻断其他子项返回."
            ),
            parameters={"type": "object", "properties": {}, "required": []},
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "daily_loss": p("object"),
                    "compliance": p("object"),
                    "positions": p("object"),
                    "market_data_view_ready": p("boolean"),
                    "warnings": p("array"),
                },
            },
            category="risk_query",
            # RULING-5 (G5 独立审计 2026-09-28 补漏): 实盘账户派生数据读
            # (P&L/敞口/持仓) 与 query_account/funds_balance 同信息类 ——
            # research 最小权出口只服务研究数据, 统一 [trader,pm,admin]。
            rbac_scope=["trader", "pm", "admin"],
            latency_class="read_snapshot",
            tags=["风控", "汇总", "全景"],
            rate_limit="30/min",
        ),
        handler=_query_risk_snapshot,
    )

    # ── 5. query_var (Sprint 4-A) ────────────────────────────────────
    registry.register(
        ToolSchema(
            name="query_var",
            description=(
                "历史模拟法计算组合 VaR / CVaR (单位: 元). 默认 95% 置信度 / 1d 持有期 / 60 日窗. "
                "horizon_days 用 √h 缩放. 样本不足 5 时拒绝, 提示需累积历史. "
                "数据源: daily_pnl 持久化表 (DailyLossGuard 逐笔成交累积的日度已实现 PnL, "
                "跨账户组合口径, 不含浮动盈亏), 不接外部数据."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "confidence": p("number", "置信度 [0.5, 1.0)", default=0.95),
                    "horizon_days": p("integer", "持有期天数", minimum=1, maximum=30, default=1),
                    "window": p("integer", "历史窗 5-500", minimum=5, maximum=500, default=60),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "var_value": p("number"),
                    "cvar_value": p("number"),
                    "confidence": p("number"),
                    "horizon_days": p("integer"),
                    "sample_size": p("integer"),
                    "method": p("string"),
                    "error": p("string"),
                },
            },
            category="risk_query",
            # RULING-5 (G5 独立审计 2026-09-28 补漏): 实盘账户派生数据读
            # (P&L/敞口/持仓) 与 query_account/funds_balance 同信息类 ——
            # research 最小权出口只服务研究数据, 统一 [trader,pm,admin]。
            rbac_scope=["trader", "pm", "admin"],
            latency_class="read_snapshot",
            tags=["VaR", "CVaR", "历史模拟", "风险度量"],
            rate_limit="20/min",
        ),
        handler=_query_var,
    )

    # ── 6. stress_test (Sprint 4-A) ──────────────────────────────────
    registry.register(
        ToolSchema(
            name="stress_test",
            description=(
                "单情景应力测试. 内置 market_crash (-10%) / rate_hike (-3%) / "
                "liquidity_drought (-7%); 也可 scenario=custom + shock_pct=数值 自定义. "
                "口径: portfolio_impact = net_exposure × shock_pct (多空对冲按净敞口, "
                "G-013 与实现对齐); top_contributors 列前 10. "
                "价格口径: 行情现价 → 持仓成本价兜底, 两者皆无的持仓计入 unpriced 跳过. "
                "全只读, 仅遍历当前持仓快照, 不模拟下单."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "scenario": p(
                        "string",
                        "情景名",
                        enum=["market_crash", "rate_hike", "liquidity_drought", "custom"],
                        default="market_crash",
                    ),
                    "shock_pct": p("number", "shock 比例, custom 必填, 其它可覆盖默认"),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "scenario": p("string"),
                    "shock_pct": p("number"),
                    "gross_exposure": p("number"),
                    "net_exposure": p("number"),
                    "portfolio_impact": p("number"),
                    "top_contributors": p("array"),
                    "position_count": p("integer"),
                    "unpriced": p("integer"),
                    "priced_by_cost": p("integer"),
                    "note": p("string"),
                    "error": p("string"),
                },
            },
            category="risk_query",
            # RULING-5 (G5 独立审计 2026-09-28 补漏): 实盘账户派生数据读
            # (P&L/敞口/持仓) 与 query_account/funds_balance 同信息类 ——
            # research 最小权出口只服务研究数据, 统一 [trader,pm,admin]。
            rbac_scope=["trader", "pm", "admin"],
            latency_class="read_snapshot",
            tags=["应力测试", "情景", "敞口"],
            rate_limit="15/min",
        ),
        handler=_stress_test,
    )

    # ── 7. query_correlation (Sprint 4-A) ────────────────────────────
    registry.register(
        ToolSchema(
            name="query_correlation",
            description=(
                "持仓对相关性矩阵 (Pearson r ∈ [-1, 1], 对角恒为 1). "
                "symbols 不传则取当前 active 持仓 (上限 30 个). "
                "依赖 PositionStore.get_returns_series; 该接口缺失时返回 insufficient_returns_history."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "symbols": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "标的列表, 留空 = 当前持仓",
                    },
                    "window": p("integer", "历史窗 5-500", minimum=5, maximum=500, default=60),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "symbols": p("array"),
                    "window": p("integer"),
                    "matrix": p("object"),
                    "method": p("string"),
                    "requested": p("integer"),
                    "computed": p("integer"),
                    "truncated": p("boolean"),
                    "note": p("string"),
                    "error": p("string"),
                },
            },
            category="risk_query",
            # RULING-5 (G5 独立审计 2026-09-28 补漏): 实盘账户派生数据读
            # (P&L/敞口/持仓) 与 query_account/funds_balance 同信息类 ——
            # research 最小权出口只服务研究数据, 统一 [trader,pm,admin]。
            rbac_scope=["trader", "pm", "admin"],
            latency_class="read_snapshot",
            tags=["相关性", "Pearson", "组合"],
            rate_limit="15/min",
        ),
        handler=_query_correlation,
    )

    # ── 8. query_drawdown_path (Sprint 4-A) ──────────────────────────
    registry.register(
        ToolSchema(
            name="query_drawdown_path",
            description=(
                "近 N 日权益曲线最大回撤轨迹. 归一权益 + 回撤序列 + 最大回撤值/位置 + 恢复天数. "
                "数据源同 query_var: daily_pnl 表的日度已实现 PnL (组合口径)."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "window": p(
                        "integer",
                        "历史窗 5-1000",
                        minimum=5,
                        maximum=1000,
                        default=252,
                    ),
                    "base_capital": p(
                        "number",
                        "归一基数 (真实本金/权益, 元, >0); 留空按累计 PnL 推导 (失真, 仅相对比较)",
                    ),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "equity_curve": p("array"),
                    "drawdown_curve": p("array"),
                    "max_drawdown": p("number"),
                    "max_drawdown_at": p("integer"),
                    "recovery_days": p("integer"),
                    "sample_size": p("integer"),
                    "method": p("string"),
                    "base_source": p("string"),
                    "note": p("string"),
                    "error": p("string"),
                },
            },
            category="risk_query",
            # RULING-5 (G5 独立审计 2026-09-28 补漏): 实盘账户派生数据读
            # (P&L/敞口/持仓) 与 query_account/funds_balance 同信息类 ——
            # research 最小权出口只服务研究数据, 统一 [trader,pm,admin]。
            rbac_scope=["trader", "pm", "admin"],
            latency_class="read_snapshot",
            tags=["回撤", "权益曲线", "max_drawdown"],
            rate_limit="15/min",
        ),
        handler=_query_drawdown_path,
    )

    logger.info("AI 风控查询工具已注册 (8 个: 4 原始 + 4 Sprint 4-A)")


__all__ = ["register_all"]
