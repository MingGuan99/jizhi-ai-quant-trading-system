"""池回放组合策略的主回测链装配（AUD-20261218-pool-replay-backtest-audit K-02c）.

worker 遇到 ``universe.type == "pool"`` 时不走「每标的一个策略实例」的静态展开，改由本模块：

1. 经 K-02a ``resolve_pool_replay`` 把池来源解析为逐日成员表；
2. 为成员并集装配标的与日线 BarType，构造**一个** ``PoolReplayStrategy``（K-02b）；
3. 行情取数起点前移到首个可用日 T 的前一交易日 D（T 日开盘成交要用 D 根平移后的 K 线）；
4. 回测结束后把成员时间线、换手、来源等级分布、缺口日、回补标记与结果哈希写进结果。

装配约束：成交价假设必须是次日开盘、只支持日线 K 线、不接条件单。
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from typing import Any

from my_trader_pkg.adapters.backtest_pool_source import (
    MEMBER_SERIES_JOB_KEY,
    NOT_TRADE_GRADE_WARNING,
    POOL_REPLAY_STRATEGY_ID,
    VOLUME_APPROX_BLOCKER,
    PoolReplayPlan,
    PoolSourceRejected,
    is_pool_universe,
    resolve_pool_replay,
)

__all__ = ["PoolSourceRejected", "pool_replay_result", "prepare_if_pool", "unique_strategies"]

#: 来源等级 → 结果展示标签（D-2/D-3 裁决：回补与规则重算均不可晋级）。
GRADE_LABELS = {
    "live_snapshot": "当日快照",
    "backfill": NOT_TRADE_GRADE_WARNING,
    "rule_recompute": "规则重算（近似），不可晋级",
}
MISSING_BARS_WARNING_PREFIX = "股票池成员真实日线不可用、全程不可交易"


class _NoActor:
    """池回放标的不挂信号 actor（worker 装配循环读取该属性）。"""

    uses_actor = False


@dataclass
class PoolReplayAssembly:
    plan: PoolReplayPlan
    specs: list[dict[str, Any]]
    built: list[dict[str, Any]]
    strategy: Any
    #: 行情取数起点（首个可用日 T 的前一交易日 D，ISO）。
    data_start: str
    #: 取不到真实日线的成员（全程不可交易，不回退合成行情），由 worker 取数时登记。
    missing_bars: list[str] = field(default_factory=list)

    @property
    def instruments(self) -> list[Any]:
        return [entry["instrument"] for entry in self.built]


def prepare_if_pool(
    job: dict[str, Any], data_period: str | None, fill_price_mode: str
) -> PoolReplayAssembly | None:
    """worker 入口：非池来源返回 None（走原静态路径），池来源装配池回放。"""
    if not is_pool_universe(job.get("universe")):
        return None
    return prepare_pool_replay(job, data_period=data_period, fill_price_mode=fill_price_mode)


def unique_strategies(built: list[dict[str, Any]]) -> list[Any]:
    """按对象去重的策略列表：池回放全部标的共用一个组合策略实例，只注册一次。"""
    return list({id(row["strategy_instance"]): row["strategy_instance"] for row in built}.values())


def prepare_pool_replay(
    job: dict[str, Any],
    *,
    data_period: str | None,
    fill_price_mode: str,
    loader: Any = None,
) -> PoolReplayAssembly:
    """解析池来源并装配标的与池回放组合策略；不合法即抛 ``PoolSourceRejected``。"""
    from my_trader_pkg.market.trading_session import previous_trading_day
    from my_trader_pkg.strategy_support._backtest_helpers import make_bar_type, make_instrument
    from my_trader_pkg.strategy_support.pool_replay_strategy import (
        PoolReplayConfig,
        PoolReplayStrategy,
    )

    if fill_price_mode != "next_open":
        raise PoolSourceRejected("股票池回放固定为 T 日开盘成交，fill_price_mode 必须为 next_open")
    if (data_period or "1d") != "1d":
        raise PoolSourceRejected("股票池回放当前只支持日线（data_period=1d）")
    if str(job.get("data_type") or "bar").lower() != "bar":
        raise PoolSourceRejected("股票池回放只支持 K 线数据（data_type=bar）")
    if job.get("conditional_orders") not in (None, "", [], {}):
        raise PoolSourceRejected("股票池回放不支持条件单")
    if job.get("data_source"):
        raise PoolSourceRejected("股票池回放只走本地真实行情，不接受 data_source 文件")
    plan = resolve_pool_replay(
        job.get("universe"), job.get("start_date"), job.get("end_date"), loader=loader
    )
    instruments = [make_instrument(code) for code in plan.union]
    bar_types = tuple(make_bar_type(inst.id, "1d") for inst in instruments)
    strategy = PoolReplayStrategy(
        PoolReplayConfig(
            bar_types=bar_types,
            schedule=dict(plan.schedule),
            gap_days=tuple(gap["use_day"] for gap in plan.gaps),
            max_weight=float(plan.rebalance["max_weight"]),
            cash_buffer=float(plan.rebalance["cash_buffer"]),
        )
    )
    spec = {
        "strategy_id": POOL_REPLAY_STRATEGY_ID,
        "instrument_id": plan.union[0],
        "parameters": dict(plan.rebalance),
    }
    built = [
        {
            "spec": spec,
            "entry": _NoActor(),
            "instrument": inst,
            "data_type": "bar",
            "bar_type": bar_type,
            "strategy_instance": strategy,
        }
        for inst, bar_type in zip(instruments, bar_types, strict=True)
    ]
    # 首个可用日 T=start 要在前一交易日 D 那根（平移后即 T 开盘价）上成交，取数起点前移到 D。
    data_start = previous_trading_day(plan.start).isoformat()
    # 数据快照与可复现清单读取的成员序列段（下划线前缀：不进 job schema 校验面）。
    job[MEMBER_SERIES_JOB_KEY] = plan.snapshot_block()
    return PoolReplayAssembly(plan, [spec], built, strategy, data_start)


def missing_bars_warning(codes: list[str]) -> str:
    return f"{MISSING_BARS_WARNING_PREFIX}（{len(codes)} 只）：{'、'.join(sorted(codes))}"


def _tradability(
    assembly: PoolReplayAssembly, stats: dict[str, Any], warnings: list[str]
) -> dict[str, Any]:
    """买不进 / 卖不出成员日统计（K-03）：守卫拒单与无 K 线来自策略，缺真实日线成员按成员日计。"""
    missing = set(assembly.missing_bars)
    no_data = sum(len(missing & set(m)) for m in assembly.plan.schedule.values())
    block = {**stats, "no_data_member_days": no_data}
    if stats["buy_blocked_member_days"] or stats["sell_blocked_member_days"]:
        warnings.append(
            f"池回放可成交性：{stats['buy_blocked_member_days']} 个成员日买不进（开盘即涨停、停牌或"
            f"无 K 线），{stats['sell_blocked_member_days']} 个成员日卖不出（开盘即跌停、停牌或无 K 线），"
            "均按未成交处理、次日继续尝试"
        )
    if stats["volume_capped_member_days"]:
        warnings.append(
            f"池回放成交量约束：{stats['volume_capped_member_days']} 个成员日委托超过 K 线成交量 × "
            "参与率，余量按未成交撤单、次日继续尝试"
        )
    return block


def pool_replay_result(assembly: PoolReplayAssembly, warnings: list[str]) -> dict[str, Any]:
    """结果里的池回放段：成员时间线、换手、来源等级分布、缺口日、回补标记、结果哈希。

    同时把成员序列告警（成交量近似、缺口日、回补日）、缺真实日线成员告警、买不进 / 卖不出
    统计告警（K-03）与成交量触顶告警（K-05b）并入 ``warnings``。
    """
    from my_trader_pkg.adapters.backtest_reproducibility import stable_hash

    warnings.extend(assembly.plan.warnings)
    if assembly.missing_bars:
        warnings.append(missing_bars_warning(assembly.missing_bars))

    plan = assembly.plan
    report = assembly.strategy.report()
    if report["errors"]:
        raise RuntimeError(f"池回放组合策略回调异常: {report['errors'][:3]}")
    by_day = {row["use_day"]: row for row in report["timeline"]}
    timeline: list[dict[str, Any]] = []
    for row in plan.timeline():
        replay = by_day.get(row["use_day"], {})
        grade = row["grade"]
        timeline.append(
            {
                **row,
                "grade_label": GRADE_LABELS.get(grade, grade) if grade else "无成员数据",
                "holdings": replay.get("holdings"),
                "buys": replay.get("buys", 0),
                "sells": replay.get("sells", 0),
                "traded_notional": replay.get("traded_notional", 0.0),
                "turnover": replay.get("turnover", 0.0),
                "equity": replay.get("equity"),
            }
        )
    block: dict[str, Any] = {
        "pool_id": plan.pool_id,
        "start": plan.start.isoformat(),
        "end": plan.end.isoformat(),
        "rebalance": dict(plan.rebalance),
        "series_hash": plan.series_hash,
        "union_size": len(plan.union),
        "grade_distribution": dict(sorted(Counter(plan.grades.values()).items())),
        "gap_days": [dict(gap) for gap in plan.gaps],
        "backfill_days": list(plan.backfill_days),
        "promotion_allowed": False,
        "promotion_blockers": [
            VOLUME_APPROX_BLOCKER,
            *([NOT_TRADE_GRADE_WARNING] if plan.backfill_days else []),
        ],
        "member_pit_status": plan.member_pit_status,
        "timeline": timeline,
        "turnover_total": report["turnover_total"],
        "traded_notional_total": report["traded_notional_total"],
        "trades": report["trades"],
        "skipped": report["skipped"],
        "tradability": _tradability(assembly, report["tradability"], warnings),
    }
    block["result_hash"] = stable_hash(
        {k: block[k] for k in ("series_hash", "rebalance", "timeline", "trades", "skipped")}
    )
    return block
