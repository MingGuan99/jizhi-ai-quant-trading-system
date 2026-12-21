"""bc 重建池 → NautilusTrader 回测：把池的「代码集合」喂给 NT 引擎出组合级指标。

链路（复用 project 既有实现，禁双实现）：
    bc_pool_rebuild 产物(parquet) → selected 池 → member_sets
    → ``research.pool_backtest`` 的日线开盘撮合装配与 ``make_pool_baseline``
    → ``strategy_support._backtest_helpers`` 的 instrument/venue/结果收集
    → ``BacktestEngine.run()`` → equity_curve + metrics

口径声明（务必与结果一起读）：
- 池 = 每日 top-N 核心池（等名义下单），**不建模 T+1 卖出约束**（NT 层按 bar 平仓）；
- 回测只消费池的 code 集合，**池内分数不进回测**（与生产 pool_backtest 同口径）；
- 未扣印花税专项/冲击成本，只有按 ``--commission-bps`` 的名义佣金。

CLI::

    python -m my_trader_pkg.research.bc_nt_backtest \
        --pool-parquet data/intel_replay/bc_pool_rebuild/bc_pool_base_20250901_20260916.parquet \
        --tag base --out data/intel_replay/bc_nt_backtest
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import math
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from nautilus_trader.common import LogLevel

logger = logging.getLogger("research.bc_nt_backtest")


def _clean_bars_df(df: pd.DataFrame) -> pd.DataFrame:
    """过滤停牌/空值行 —— ``_bars_from_df`` 走 ``Price.from_str``，NaN 会直接抛
    ``ValueError: cannot convert NaN to integer``（本机实测），故入口先净化。"""
    cols = ["open", "high", "low", "close", "volume"]
    out = df.copy()
    for c in cols:
        if c not in out.columns:
            return out.iloc[0:0]
        out[c] = pd.to_numeric(out[c], errors="coerce")
    px = out[["open", "high", "low", "close"]].to_numpy(dtype="float64")
    ok = np.isfinite(px).all(axis=1) & (px > 0).all(axis=1)
    ok &= np.isfinite(out["volume"].to_numpy(dtype="float64"))
    return out[ok]


_DEFAULT_OUT = Path("data/intel_replay/bc_nt_backtest")


def pool_xt_symbols(codes: Iterable[str]) -> dict[str, str]:
    """池 code → xtdata 符号（``600876`` → ``600876.SH``）。

    唯一权威 = ``adapters/common/code_resolver.route_plain_to_xt_symbol``
    （其 docstring 明令「发行面研究链 / 策略工厂 / 监控研究 API 一律走这里，
    禁止再抄『6→SH 否则 SZ』」）。

    ``bc_pool_rebuild`` 产物 ``code`` 是 **6 位裸码**，而 ``load_daily_bars``
    与 ``get_market_data_ex`` 的契约要求**带市场后缀**。无法无歧义路由的码
    （畸形 ``300750SZ``、前缀型 ``SZ300750`` 等）**不入选** —— fail-close，
    绝不猜交易所：下错交易所比少一只票更糟（同 ``code_resolver`` 既有取舍）。

    同型先例（本仓 2026-08-25 真数据实测零成交）: ``research/pool_backtest.py``
    的 ``_xt_symbol_of`` 复用同一路由，本模块此前缺这一步。
    """
    from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol

    out: dict[str, str] = {}
    for raw in codes:
        code = str(raw).strip()
        if not code or code in out:
            continue
        symbol = route_plain_to_xt_symbol(code)
        if symbol:
            out[code] = str(symbol)
    return out


def build_member_sets(
    pool: pd.DataFrame, dates: list[str], ids_by_code: dict[str, str]
) -> tuple[dict[str, tuple[str, ...]], int]:
    """按交易日构造池成员集合（NT ``instrument_id`` 口径），并统计空成员日。

    成员口径必须是 ``str(inst_id)``（``600876.XSHG``），因为
    ``PoolBaselineStrategy._rebalance`` 用 ``str(inst_id) not in target``
    比对成员；``closes`` 的键（``main`` 里 ``iid = str(id_of_sym[s])``）同口径。

    Args:
        pool: 含 ``trade_date`` / ``code`` 两列的池产物（``code`` 为裸码）。
        dates: 窗口内交易日（ISO 字符串）。
        ids_by_code: 池 code → NT instrument_id 字符串。

    Returns:
        ``(member_sets, missing_days)``。``missing_days`` = 成员为空的交易日数 ——
        旧实现在**池符号口径失配**时它等于全窗口天数，与「正常空池」不可区分，
        故由 ``main`` 一并落进产物自证。
    """
    member_sets: dict[str, tuple[str, ...]] = {}
    missing_days = 0
    for day in dates:
        day_codes = pool.loc[pool["trade_date"] == day, "code"]
        members = {ids_by_code[c] for c in map(str, day_codes) if c in ids_by_code}
        if not members:
            missing_days += 1
        member_sets[str(day)] = tuple(sorted(members))
    return member_sets, missing_days


def _jsonable(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: _jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_jsonable(v) for v in obj]
    if isinstance(obj, float) and not math.isfinite(obj):
        return None
    return obj


def _dumps_strict(obj: object, **kwargs: Any) -> str:
    """本模块 JSON 出口的唯一权威：一律 ``allow_nan=False``（只减不增）。

    口径判定（棘轮 ``code_debt_json_no_allow_nan`` 清偿，2026-09-19）
    ---------------------------------------------------------------
    本模块有两个 JSON 出口（产物落盘 / stdout 摘要），两者此前的载荷都已是
    ``_jsonable(...)``，即载荷**可能有** NaN/Inf（引擎指标 / 收益率 / 统计量
    均为浮点），但已在序列化前被折成 ``None``。故补 ``allow_nan=False``：

      - **正常路径零行为变更**：``_jsonable`` 的判据 ``isinstance(obj, float)
        and not math.isfinite(obj)`` 覆盖全部 ``float`` 实例（含 numpy 的
        ``np.float64`` —— 它是 ``float`` 子类），而 ``json`` 编码器把值写成
        ``NaN``/``Infinity`` 的条件恰是 ``float``（子类）实例 ⇒ 两者同域，
        出口处不可能有漏网的有限性违规，正常链路不会被本参数打崩。
      - **兜底语义 = fail-noisy（正确方向）**：若哪天有非有限值绕过
        ``_jsonable``（例如非 ``float`` 载体 / 非字符串键），写出
        ``{"x": NaN}`` 这种**非法 JSON** 的后果远重于当场抛错 —— 产物是给
        下游解析器（``json.loads`` 直接拒收；宽松解析器可能静默取 null/0）
        与研究/回测复盘的输入，「安静地写坏」比「吵着失败」更糟。故此处
        显式要求失败可见，由 ``test_code_debt_clear_20260919.py`` 钉住。
    """
    return json.dumps(obj, allow_nan=False, **kwargs)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="bc 重建池 → NT 回测（只读行情；产物落 intel_replay）")
    ap.add_argument("--pool-parquet", required=True)
    ap.add_argument("--tag", required=True)
    ap.add_argument("--out", default=str(_DEFAULT_OUT))
    ap.add_argument("--starting-cash", type=float, default=1_000_000.0)
    ap.add_argument("--commission-bps", type=float, default=5.0)
    ap.add_argument("--trade-size", type=int, default=100)
    ap.add_argument(
        "--cash-buffer",
        type=float,
        default=0.85,
        help="等名义 sizing 的权益折扣。默认低于 pool_backtest 的 0.95：池内 8 只"
        "同日等名义、按 T-1 收盘定价次日开盘成交，跳空即超扣现金并触发 "
        "AccountBalanceNegative 熔断（本机实测 balance=-410.08）",
    )
    ap.add_argument("--start", default="", help="可选：裁掉池窗口之前的日期")
    ap.add_argument("--end", default="")
    ap.add_argument("--log-level", default="WARNING")
    ap.add_argument(
        "--dump-events",
        action="store_true",
        help="把 trades / order_events 全量写进产物（诊断用，窗口大时体积很大）",
    )
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    from my_trader_pkg.common import uuid_hex
    from my_trader_pkg.adapters.backtest_reproducibility import research_input_row
    from my_trader_pkg.research.nt_backtest_contract import attach_research_manifest

    run_id = uuid_hex()
    pool = pd.read_parquet(args.pool_parquet)
    if "selected" in pool.columns:
        pool = pool[pool["selected"].astype(bool)]
    pool = pool.assign(trade_date=pool["trade_date"].astype(str))
    if args.start:
        pool = pool[pool["trade_date"] >= pd.Timestamp(args.start).date().isoformat()]
    if args.end:
        pool = pool[pool["trade_date"] <= pd.Timestamp(args.end).date().isoformat()]
    dates = sorted(pool["trade_date"].unique())
    # R1 修复（2026-09-18）: 池 code 是 **6 位裸码**，必须先经唯一权威路由成
    # xtdata 符号 —— 裸码既取不到行情（load_daily_bars 要求 600000.SH），
    # 也让后面的成员比对（str(inst_id)）恒假 ⇒ 零成交却照常落盘。
    pool_codes = sorted(set(pool["code"].astype(str)))
    code2sym = pool_xt_symbols(pool_codes)
    syms = sorted(set(code2sym.values()))
    unrouted = [c for c in pool_codes if c not in code2sym]
    logger.info(
        "池：%d 个交易日 / %d 只票 / %d 条选中记录；符号路由 %d/%d",
        len(dates),
        len(syms),
        len(pool),
        len(code2sym),
        len(pool_codes),
    )
    if unrouted:
        logger.warning(
            "以下池 code 无法无歧义路由到 xt 符号，已排除（fail-close，不猜交易所）: %s",
            unrouted[:20],
        )
    if not dates or not syms:
        logger.error("池为空（或全部 code 均无法路由），终止")
        return 2

    from xtquant import xtdata

    from my_trader_pkg.intel.universe import load_daily_bars
    from my_trader_pkg.market.trading_session import next_trading_day, previous_trading_day
    from my_trader_pkg.research.pool_backtest import _normalize_research_bars

    start_d, end_d = _dt.date.fromisoformat(dates[0]), _dt.date.fromisoformat(dates[-1])
    # fill_data=False（消费面显式声明，2026-10-02 B3）：成员缺行情要按「缺失」剔除，
    # 否则停牌成员靠合成平价 bar 进入当日成交集合。
    last_open_day = next_trading_day(end_d)
    frames = load_daily_bars(
        xtdata, syms, previous_trading_day(start_d), last_open_day, fill_data=False
    )
    bars_by_sym = {}
    dropped = 0
    for s, df in frames.items():
        if df is None or len(df) == 0:
            dropped += 1
            continue
        clean = _clean_bars_df(df)
        if len(clean) == 0:
            dropped += 1
            continue
        bars_by_sym[s] = _normalize_research_bars(s, clean)
    logger.info("取回行情 %d / %d 只（净化后剔除 %d 只）", len(bars_by_sym), len(syms), dropped)
    if not bars_by_sym:
        logger.error("行情为空，终止")
        return 2

    from nautilus_trader.config import LoggerConfig as LoggingConfig
    from nautilus_trader.model import TraderId

    from my_trader_pkg.adapters.nt_engine_factory import create_nt_backtest_engine

    from my_trader_pkg.research.nt_backtest_contract import research_backtest_fields
    from my_trader_pkg.research.nt_backtest_contract import build_research_risk_engine_config

    from my_trader_pkg.research.pool_backtest import (
        _OpeningOrders,
        _add_daily_execution_data,
        make_pool_baseline,
    )
    from my_trader_pkg.strategy_support._backtest_helpers import (
        add_venues_and_instruments,
        collect_results,
        make_bar_type,
        make_instrument,
    )

    engine, engine_provenance = create_nt_backtest_engine(
        trader_id=TraderId(f"BC-BT-{args.tag.upper()}"[:28]),
        logging=LoggingConfig(stdout_level=LogLevel.from_str(args.log_level)),
        risk_engine=build_research_risk_engine_config(),
    )
    from my_trader_pkg.engine.business_event_source import install_business_event_source

    business_source = None
    commission_rate = args.commission_bps / 10000.0
    opening_orders = _OpeningOrders(commission_rate, last_open_day=last_open_day)
    try:
        business_source = install_business_event_source(engine, path=":memory:")
        instruments = [make_instrument(s) for s in sorted(bars_by_sym)]
        id_of_sym = {s: i.id for s, i in zip(sorted(bars_by_sym), instruments, strict=True)}
        venues = {i.venue for i in instruments}
        per_venue = {str(v): {"starting_balance": args.starting_cash / len(venues)} for v in venues}
        add_venues_and_instruments(
            engine,
            instruments,
            starting_balance=args.starting_cash / len(venues),
            per_venue_configs=per_venue,
            commission_rate=commission_rate,
            bar_execution=True,
        )
        bar_types = {s: make_bar_type(i, "1d") for s, i in id_of_sym.items()}
        business_source.observe_bars(bar_types.values())
        n_bars = 0
        for s, df in bars_by_sym.items():
            n_bars += _add_daily_execution_data(engine, id_of_sym[s], bar_types[s], df)
        logger.info("灌入 %d 根 Bar", n_bars)

        # 池 code（xt 符号，如 600876.SH）↔ NT instrument_id 字符串（同为 SYMBOL.VENUE）
        # 池成员: 裸码 → xt 符号 → NT ``instrument_id`` 字符串（``600876.XSHG``）。
        # 该口径由策略侧钉死: ``pool_backtest.PoolBaselineStrategy._rebalance`` 用
        # ``str(inst_id) not in target`` 比对成员（closes 的键同口径）。
        ids_by_code = {c: str(id_of_sym[s]) for c, s in code2sym.items() if s in id_of_sym}
        no_bars = [c for c in code2sym if c not in ids_by_code]
        if no_bars:
            logger.warning("以下池 code 已路由但未取到行情，不进成员: %s", no_bars[:20])
        member_sets, missing_days = build_member_sets(pool, dates, ids_by_code)
        if member_sets and missing_days == len(member_sets):
            logger.error(
                "池成员全窗口为空（%d/%d 日）—— 本轮回测将零成交，结果不可采信；"
                "请核对池产物 code 口径与行情可得性",
                missing_days,
                len(member_sets),
            )

        closes: dict[str, dict[str, float]] = {}
        for s, df in bars_by_sym.items():
            iid = str(id_of_sym[s])
            for ts, row in df.iterrows():
                closes.setdefault(pd.Timestamp(ts).date().isoformat(), {})[iid] = float(
                    row["close"]
                )

        cfg_cls, strategy_cls = make_pool_baseline(opening_orders=opening_orders)
        engine.add_strategy(
            strategy=business_source.bind_strategy(
                strategy_cls(
                    config=cfg_cls(
                        bar_types=tuple(bar_types.values()),
                        member_sets=member_sets,
                        closes=closes,
                        trade_size=args.trade_size,
                        cash_buffer=args.cash_buffer,
                    )
                )
            )
        )
        engine.run()
        business_source.drain()
        business_source.close()
        # 成功路径已完成业务事件源收尾；finally 只负责异常路径兜底，避免重复
        # close() 触发“未完成排空”诊断噪声。
        business_source = None
        res = collect_results(engine)

        curve = res.get("equity_curve") or []
        metrics = res.get("metrics") or {}
        vals = [float(p["value"]) for p in curve] if curve else []
        peak, mdd = -1e18, 0.0
        for v in vals:
            peak = max(peak, v)
            if peak > 0:
                mdd = max(mdd, (peak - v) / peak)
        by_strategy = res.get("by_strategy") or {}
        out = {
            **research_backtest_fields(),
            "execution_provenance": engine_provenance,
            "tag": args.tag,
            "fill_price": "next_open",
            "pool_parquet": str(args.pool_parquet),
            "window": {"start": dates[0], "end": dates[-1], "days": len(dates)},
            "universe_instruments": len(instruments),
            "bars": n_bars,
            "member_days": len(member_sets),
            "empty_member_days": missing_days,
            # R1 自证（2026-09-18）: 池符号路由口径。旧实现在此处 routed=0（裸码直用），
            # 于是「零成交」在产物里可被归因，而不再是一份看似正常的结果。
            "pool_symbol_routing": {
                "pool_codes": len(pool_codes),
                "routed": len(code2sym),
                "unrouted_count": len(unrouted),
                "unrouted_sample": unrouted[:20],
                "with_bars": len(ids_by_code),
                "no_bars_count": len(no_bars),
                "no_bars_sample": no_bars[:20],
            },
            "equity_points": len(curve),
            "equity_first": vals[0] if vals else None,
            "equity_last": vals[-1] if vals else None,
            "total_return_pct": (vals[-1] / vals[0] - 1.0) * 100.0 if len(vals) >= 2 else None,
            "max_drawdown_pct": mdd * 100.0,
            "orders_total": engine.cache.orders_total_count(),
            "opening_order_skips": opening_orders.skipped,
            "by_strategy": by_strategy,
            # 只滤掉 list 型（如逐笔明细，体积大且已在 trades 落盘）。
            # **dict 必须保留** —— ``metrics["equity_curve_diag"]`` 是 dict，
            # 是 BUG-BT-620 多账户权益归并的**唯一自证证据**（accounts/venues/
            # starting_total/skipped_events/points）。旧实现在此处一并滤掉 dict，
            # 导致「修复是否生效」在产物里不可验（2026-09-17 发现并修）。
            "metrics": {k: v for k, v in metrics.items() if not isinstance(v, list)},
        }
        if args.dump_events:
            out["trades"] = res.get("trades") or []
            out["order_events"] = res.get("order_events") or []
            out["equity_curve"] = curve
        out_dir = Path(args.out)
        out_dir.mkdir(parents=True, exist_ok=True)
        fp = out_dir / f"bc_nt_{args.tag}_{dates[0]}_{dates[-1]}.json"
        fp.write_text(_dumps_strict(_jsonable(out), ensure_ascii=False, indent=2), encoding="utf-8")
        logger.info("产物：%s", fp)
        print(
            _dumps_strict(
                _jsonable(
                    {
                        "tag": args.tag,
                        "days": len(dates),
                        "instruments": len(instruments),
                        "total_return_pct": out["total_return_pct"],
                        "max_drawdown_pct": out["max_drawdown_pct"],
                        "orders": out["orders_total"],
                        "win_rate": metrics.get("Win Rate"),
                        "sharpe": metrics.get("Sharpe Ratio (252 days)"),
                        "profit_factor": metrics.get("Profit Factor"),
                    }
                ),
                ensure_ascii=False,
            )
        )
        return 0
    finally:
        if business_source is not None:
            try:
                business_source.close()
            except Exception:
                logger.exception("回测业务事件源未完成排空，关闭资源但不报告恢复成功")
        engine.dispose()


if __name__ == "__main__":
    raise SystemExit(main())
