"""把 LT 双规则的隔离序列和共同行情送入真实 NT 次开回测。"""

from __future__ import annotations

import logging
import math
import sqlite3
from collections.abc import Callable
from contextlib import ExitStack, closing
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, time
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Annotated, Any, Literal

import pandas as pd
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from my_trader_pkg.adapters.backtest_config import RESEARCH_BACKTEST_INITIAL_CASH
from my_trader_pkg.adapters.backtest_reproducibility import research_input_row
from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
from my_trader_pkg.common import uuid_hex
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.env_utils import env_str
from my_trader_pkg.intel.pool_series import PoolSeriesStore
from my_trader_pkg.market.trading_session import (
    is_trading_day_strict,
    next_trading_day,
    previous_trading_day,
)
from my_trader_pkg.research import platform_experiment, pool_backtest
from my_trader_pkg.research.nt_backtest_contract import attach_research_manifest

if TYPE_CHECKING:
    from my_trader_pkg.research.pool_comparison_inputs import (
        ArmResult,
        FrozenPoolInput,
        PoolComparisonRequest,
    )

logger = logging.getLogger(__name__)
_GROUP = "c_pool_baseline"
_ARM_NAMES = ("baseline", "variant")
_VALID = {"valid_empty", "valid_nonempty"}
_CLOSE = time(15)
_OPEN = time(9, 30)
_BAR_FIELDS = ["open", "high", "low", "close", "volume"]


@dataclass(frozen=True)
class _Execution:
    starting_cash: float
    cash_buffer: float
    commission_bps: float = 5.0
    slippage_bps: float = 0.0
    trade_size: int = 100
    segment_days: int = 5


_EXECUTION = {
    "pool-default-execution": _Execution(RESEARCH_BACKTEST_INITIAL_CASH, 0.95),
    "fixture-same-capital-fees": _Execution(100_000.0, 0.85),
}
_STRATEGIES = {"pool-next-open", "fixture-next-open"}
_Price = Annotated[float, Field(strict=True, gt=0)]


class _Bar(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)

    trade_date: date
    open: _Price
    high: _Price
    low: _Price
    close: _Price
    volume: Annotated[int, Field(strict=True, ge=0, le=2_147_483_647)]

    @field_validator("trade_date", mode="before")
    @classmethod
    def _business_date(cls, value: Any) -> date:
        if isinstance(value, str) and len(value) == 10:
            day = date.fromisoformat(value)
            if day.isoformat() == value:
                return day
        raise ValueError("封存日线日期必须使用 YYYY-MM-DD")

    @model_validator(mode="after")
    def _validate_ohlc(self) -> _Bar:
        if not self.low <= min(self.open, self.close) <= max(
            self.open, self.close
        ) <= self.high or any(
            round(px, 2) != px for px in (self.open, self.high, self.low, self.close)
        ):
            raise ValueError("封存 OHLC 越界或精度超过 NT 股票报价档位")
        return self


class _Market(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1]
    execution_config_id: str
    bars: dict[str, list[_Bar]]
    symbol_cap: Annotated[int, Field(strict=True, ge=1, le=500)] = 500
    clock_symbol: str | None = None


@dataclass
class _Segment:
    decisions: list[date] = field(default_factory=list)
    execution: list[date] = field(default_factory=list)
    baseline: set[str] = field(default_factory=set)
    variant: set[str] = field(default_factory=set)

    @property
    def symbols(self) -> set[str]:
        return self.baseline | self.variant

    def fits(
        self, day: date, baseline: set[str], variant: set[str], cap: int, segment_days: int
    ) -> bool:
        venues = {s.rsplit(".", 1)[1] for s in self.symbols}
        new_venues = {s.rsplit(".", 1)[1] for s in baseline | variant}
        return (
            self.execution[-1] == day
            and len(self.decisions) < segment_days
            and len(self.baseline | baseline) <= cap
            and len(self.variant | variant) <= cap
            and new_venues <= venues
        )


def _bars(payload: _Market, calendar: set[date]) -> dict[str, pd.DataFrame]:
    frames = {}
    for symbol, rows in payload.bars.items():
        if route_plain_to_xt_symbol(symbol.split(".", 1)[0]) != symbol or not rows:
            raise ValueError("封存日线包含空序列或无法路由的 A 股代码")
        days = [r.trade_date for r in rows]
        if days != sorted(set(days)) or set(days) - calendar:
            raise ValueError("封存日线包含重复、无序或未登记的交易日")
        frames[symbol] = pd.DataFrame(
            [r.model_dump(exclude={"trade_date"}) for r in rows],
            columns=_BAR_FIELDS,
            index=pd.DatetimeIndex(days),
        )
    if payload.clock_symbol is not None and payload.clock_symbol not in frames:
        raise ValueError("有效空池的时钟标的不在封存日线中")
    return frames


def _series(
    arm: ArmResult, rule_id: str, frozen_sha: str, mode: str, path: Path
) -> PoolSeriesStore:
    data = arm.data
    if (
        data["input_manifest_sha256"] != frozen_sha
        or data["rule"]["id"] != rule_id
        or data["mode"] != mode
    ):
        raise ValueError("臂规则、重算模式或输入摘要与比较请求不符")
    sealed = arm.series_db.read_bytes()
    if platform_experiment.digest(sealed) != data["series_sha256"]:
        raise ValueError("臂序列库的字节已变化")
    path.write_bytes(sealed)
    return PoolSeriesStore(path)


def _decision_eligible(row: dict[str, Any], day: date, opening_day: date) -> bool:
    decision = datetime.fromisoformat(row["decision_at"])
    return decision.tzinfo is not None and datetime.combine(
        day, _CLOSE, CN_TZ
    ) <= decision < datetime.combine(opening_day, _OPEN, CN_TZ)


def _plan(
    request: PoolComparisonRequest,
    frozen: FrozenPoolInput,
    arms: tuple[ArmResult, ArmResult],
    stores: tuple[PoolSeriesStore, PoolSeriesStore],
    frames: dict[str, pd.DataFrame],
    payload: _Market,
    execution: _Execution,
) -> tuple[dict[str, Any], list[_Segment]]:
    segments: list[_Segment] = []
    report = {}
    calendar = frozen.trade_dates
    for i, day in enumerate(calendar):
        if not request.start_date <= day <= request.end_date:
            continue
        key = day.isoformat()
        rows = [arm.data["days"].get(key, {}) for arm in arms]
        states = [row.get("effective_state", "missing_input") for row in rows]
        detail = report[key] = dict(zip(("baseline_state", "variant_state"), states, strict=True))
        opening_day = calendar[i + 1] if i + 1 < len(calendar) else None
        detail["execution_day"] = opening_day.isoformat() if opening_day else None
        reason = None
        if set(states) - _VALID:
            reason = "arm_day_unavailable"
        elif opening_day is None:
            reason = "no_frozen_next_open_day"
        elif any(row.get("next_trade_date") != opening_day.isoformat() for row in rows):
            reason = "arm_calendar_mismatch"
        elif (
            not is_trading_day_strict(day)
            or not is_trading_day_strict(opening_day)
            or next_trading_day(day) != opening_day
        ):
            reason = "nt_calendar_mismatch"
        elif any(not _decision_eligible(row, day, opening_day) for row in rows):
            reason = "decision_outside_close_to_open_window"

        members = [set(row.get("members", ())) for row in rows]
        if reason is None:
            for codes, state, store in zip(members, states, stores, strict=True):
                if store.member_codes(day) != codes or bool(codes) != (state == "valid_nonempty"):
                    reason = "arm_series_mismatch"
                    break
        if reason:
            detail["exclusion_reason"] = reason
            continue

        baseline, variant = [{route_plain_to_xt_symbol(c) for c in codes} for codes in members]
        if None in baseline | variant or (baseline | variant) - frames.keys():
            detail["exclusion_reason"] = "missing_symbol_history"
            continue
        baseline_symbols = {symbol for symbol in baseline if symbol is not None}
        variant_symbols = {symbol for symbol in variant if symbol is not None}
        if max(len(baseline_symbols), len(variant_symbols)) > payload.symbol_cap:
            detail["exclusion_reason"] = "daily_symbol_cap_exceeded"
            continue
        if opening_day is None:  # 对上面的前置分支做类型收窄
            raise AssertionError("已通过日历检查的决策日必须有后继")
        if not segments or not segments[-1].fits(
            day, baseline_symbols, variant_symbols, payload.symbol_cap, execution.segment_days
        ):
            segments.append(_Segment())
        segment = segments[-1]
        segment.decisions.append(day)
        segment.execution.append(opening_day)
        segment.baseline.update(baseline_symbols)
        segment.variant.update(variant_symbols)
        detail["exclusion_reason"] = None
    return report, segments


def _segment_bars(
    segment: _Segment, frames: dict[str, pd.DataFrame], clock_symbol: str | None
) -> tuple[dict[str, pd.DataFrame], list[date]]:
    previous = previous_trading_day(segment.decisions[0])
    valuation = [*segment.decisions, segment.execution[-1]]
    known_days = pd.DatetimeIndex([previous, *valuation])
    symbols = segment.symbols
    if not symbols:
        clock_symbol = clock_symbol or next(
            (s for s in sorted(frames) if known_days.difference(frames[s].index).empty), None
        )
        if clock_symbol is not None:
            symbols = {clock_symbol}
    selected = {
        symbol: frames[symbol].loc[frames[symbol].index.intersection(known_days)]
        for symbol in symbols
    }
    selected = {symbol: frame for symbol, frame in selected.items() if not frame.empty}
    observed = {ts.date() for frame in selected.values() for ts in frame.index}
    if not is_trading_day_strict(previous) or set(known_days.date) - observed:
        raise ValueError("封存行情缺少前一交易日、决策日或估值日，不能返回分段绩效")
    if symbols - selected.keys():
        raise ValueError("分段成员缺少本段行情，不能移除成员继续回测")
    known = set(known_days.date)
    incomplete = {
        symbol: sorted(day.isoformat() for day in known - set(frame.index.date))
        for symbol, frame in selected.items()
        if known - set(frame.index.date)
    }
    if incomplete:
        detail = "；".join(
            f"{symbol} 缺 {','.join(days)}" for symbol, days in sorted(incomplete.items())
        )
        raise ValueError(f"分段成员缺少本段行情，不能移除成员继续回测：{detail}")
    return selected, valuation


def _metrics(
    run: dict[str, Any], valuation: list[date], execution_days: list[date], starting_cash: float
) -> dict[str, Any]:
    curve = {point["time"]: point["value"] for point in run["equity_curve"]}
    timestamps = [
        int(datetime.combine(day, _CLOSE, CN_TZ).astimezone(UTC).timestamp() * 1000)
        for day in valuation
    ]
    navs = [curve.get(ts, math.nan) for ts in timestamps]
    if not all(math.isfinite(nav) and nav > 0 for nav in navs):
        raise ValueError("NT 收盘估值证据不全")
    allowed_fills = {
        int(datetime.combine(day, _OPEN, CN_TZ).astimezone(UTC).timestamp() * 1000)
        for day in execution_days
    }
    traded_value = 0.0
    for fill in run["trades"]:
        if fill["time"] not in allowed_fills:
            raise ValueError("NT 成交落在封存次开窗口外")
        traded_value += fill["price"] * fill["quantity"]
    peak = starting_cash
    drawdown = 0.0
    for nav in navs:
        peak = max(peak, nav)
        drawdown = max(drawdown, 1.0 - nav / peak)
    return {
        "net_return": navs[-1] / starting_cash - 1.0,
        "max_drawdown": drawdown,
        "turnover": traded_value / starting_cash,
        "turnover_denominator": "segment_starting_cash",
        "valuation_frequency": "daily_close",
        "nav": [
            {"date": day.isoformat(), "nav": nav} for day, nav in zip(valuation, navs, strict=True)
        ],
    }


def _run_arm_segment(
    store: PoolSeriesStore,
    segment: _Segment,
    bars: dict[str, pd.DataFrame],
    valuation: list[date],
    config: _Execution,
    parent_id: str,
    scratch: Path,
    signal_id: str,
    market_input: dict[str, Any],
    release_segment: Callable[[], object] | None,
) -> dict[str, Any]:
    try:
        run = pool_backtest._run_segment(
            group=_GROUP,
            bars_by_sym=bars,
            closes=pool_backtest._build_closes_panel(bars),
            starting_cash=config.starting_cash,
            commission_bps=config.commission_bps,
            cash_buffer=config.cash_buffer,
            top_n=1,  # 等名义策略组选取所有成员，不使用 top_n
            trade_size=config.trade_size,
            model_id=signal_id,
            signal_root=scratch,
            series_store=store,
            segment_dates=segment.decisions,
            run_id=uuid_hex(),
            parent_run_id=parent_id,
        )
    finally:
        if release_segment is not None:
            release_segment()
    manifest = run["job_manifest"]
    if (
        manifest["research_effective_config"]["fill_price"] != "next_open"
        or run["nt_engine_run"] is not True
        or run["promotion_allowed"] is not False
        or market_input not in manifest["research_input"]
    ):
        raise ValueError("NT 执行封套未证明封存行情和目标开盘研究撮合")
    if run["n_orders"] and not run["order_events"]:
        raise ValueError("NT 存在订单，但缺少订单事件")
    expected_counts = {day.isoformat(): len(store.member_codes(day)) for day in segment.decisions}
    if run["eligible_pool_n_by_day"] != expected_counts:
        raise ValueError("NT 实际消费的池成员与封存序列不符")
    run["runner_pool_missing_days"] = run.pop("pool_missing_days")
    for skip in run["opening_order_skips"]:
        if skip["reason"] == "missing_next_open":
            frame = bars[skip["instrument_id"]]
            day = pd.Timestamp(skip["expected_open_day"])
            if day in frame.index and frame.at[day, "volume"] > 0:
                raise ValueError("封存目标日有可用柱，NT 却没有处理该开盘")
            skip["market_reason"] = "zero_volume" if day in frame.index else "no_bar"
    run["zero_fill_reason"] = (
        None
        if run["trades"]
        else (
            "opening_order_skipped"
            if run["opening_order_skips"]
            else ("orders_without_fills" if run["n_orders"] else "strategy_has_no_order")
        )
    )
    run["nt_metrics"] = run["metrics"]
    run["metrics"] = _metrics(run, valuation, segment.execution, config.starting_cash)
    return run


def run_lt_comparison_nt(
    request: PoolComparisonRequest,
    frozen: FrozenPoolInput,
    baseline: ArmResult,
    variant: ArmResult,
    *,
    release_segment: Callable[[], object] | None = None,
) -> dict[str, Any]:
    """沿用股票池分段策略。任何输入缺失、执行失败或证据不全均禁止输出对应绩效差。"""
    result: dict[str, Any] = {
        "strict_comparable": False,
        "result_quality": "blocked",
        "comparable_dates": [],
        "days": {},
        "segments": [],
        "arm_runs": {},
        "overall_metrics": None,
        "promotion_allowed": False,
        "reason": None,
    }
    market = frozen.execution_market
    config = _EXECUTION.get(request.execution_config_id)
    if (
        (request.lane, request.layer) != ("lt", "primary")
        or market.adjustment != "none"
        or request.strategy_id != market.signal_id
        or market.signal_id not in _STRATEGIES
        or config is None
    ):
        return {**result, "reason": "unsupported_execution_contract"}
    try:
        payload = _Market.model_validate(market.payload)
        if payload.execution_config_id != request.execution_config_id:
            raise ValueError("封存执行配置与请求不符")
        frames = _bars(payload, set(frozen.trade_dates))
    except ValueError as exc:
        return {**result, "reason": "invalid_sealed_market", "detail": str(exc)}
    result["execution"] = {
        **asdict(config),
        "market_version": market.version,
        "adjustment": market.adjustment,
        "strategy_id": market.signal_id,
        "strategy_group": _GROUP,
        "mode": request.mode,
        "symbol_cap": payload.symbol_cap,
        "fee_basis": "nt_commission_with_standard_estimators",
        "input_manifest_sha256": frozen.sha256,
    }
    arms = baseline, variant
    if baseline.series_db == variant.series_db:
        return {**result, "reason": "arms_share_series"}
    with TemporaryDirectory(prefix="pool_nt_") as name, ExitStack() as stack:
        scratch = Path(name)
        try:
            a = stack.enter_context(
                closing(
                    _series(
                        baseline,
                        request.baseline_rule_id,
                        frozen.sha256,
                        request.mode,
                        scratch / "a.sqlite",
                    )
                )
            )
            b = stack.enter_context(
                closing(
                    _series(
                        variant,
                        request.variant_rule_id,
                        frozen.sha256,
                        request.mode,
                        scratch / "b.sqlite",
                    )
                )
            )
        except (ValueError, OSError, sqlite3.DatabaseError) as exc:
            return {**result, "reason": "invalid_arm_series", "detail": str(exc)}
        stores = a, b
        result["days"], segments = _plan(request, frozen, arms, stores, frames, payload, config)
        if not segments:
            return {**result, "reason": "no_common_eligible_decisions"}
        if not hasattr(pool_backtest, "_add_daily_execution_data"):
            return {**result, "reason": "nt_next_open_runner_unavailable"}
        if env_str("MT_BACKTEST_EQUITY_FEE_DEDUCTION", "auto").strip().lower() != "auto":
            return {**result, "reason": "unsupported_fee_override"}

        parent_ids = {arm: uuid_hex() for arm in _ARM_NAMES}
        receipts: dict[str, list[dict[str, Any]]] = {arm: [] for arm in _ARM_NAMES}
        failed = False
        for segment in segments:
            days = [day.isoformat() for day in segment.decisions]
            row: dict[str, Any] = {
                "decisions": days,
                "execution_days": [day.isoformat() for day in segment.execution],
                "arms": {},
                "performance_difference": None,
            }
            result["segments"].append(row)
            try:
                bars, valuation = _segment_bars(segment, frames, payload.clock_symbol)
            except ValueError as exc:
                failed = True
                row["reason"] = str(exc)
                continue
            row["loaded_market"] = research_input_row(
                "loaded:bars", bars, schema="research.ohlcv.v1"
            )
            row["valuation_days"] = [day.isoformat() for day in valuation]
            for arm, store in zip(_ARM_NAMES, stores, strict=True):
                try:
                    run = _run_arm_segment(
                        store,
                        segment,
                        bars,
                        valuation,
                        config,
                        parent_ids[arm],
                        scratch,
                        market.signal_id,
                        row["loaded_market"],
                        release_segment,
                    )
                except Exception as exc:
                    logger.exception("LT 比较 NT 分段运行失败: %s %s", arm, days)
                    row["arms"][arm] = {"status": "failed", "reason": str(exc)}
                    failed = True
                    continue
                row["arms"][arm] = run
                receipts[arm].append(run["job_manifest"])
            if all(arm in row["arms"] and "metrics" in row["arms"][arm] for arm in _ARM_NAMES):
                a_metrics = row["arms"]["baseline"]["metrics"]
                b_metrics = row["arms"]["variant"]["metrics"]
                row["performance_difference"] = {
                    metric: b_metrics[metric] - a_metrics[metric]
                    for metric in ("net_return", "max_drawdown", "turnover")
                }
                result["comparable_dates"].extend(days)

        for arm, manifests in receipts.items():
            if manifests:
                result["arm_runs"][arm] = attach_research_manifest(
                    {"segment_runs": manifests, "arm": arm},
                    {"run_id": parent_ids[arm], "strategy_id": _GROUP},
                    inputs=[
                        research_input_row(
                            "loaded:segments", manifests, schema="research.segment_results.v1"
                        )
                    ],
                    effective_config=result["execution"],
                )

    complete_days = result["comparable_dates"]
    if failed:
        # 任一臂异常时仍保留成功侧的真实收据，取消整个比较的绩效差。
        for row in result["segments"]:
            row["performance_difference"] = None
        result["reason"] = "nt_segment_incomplete"
    elif not complete_days:
        result["reason"] = "no_completed_nt_segment"
    else:
        result["strict_comparable"] = request.mode == "strict_pit"
        if len(result["segments"]) == 1:
            result["overall_metrics"] = result["segments"][0]["performance_difference"]
    if complete_days:
        result["result_quality"] = (
            "complete" if not failed and len(complete_days) == len(result["days"]) else "partial"
        )
    return result
