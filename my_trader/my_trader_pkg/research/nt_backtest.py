"""NT 端到端回测：30 只 instrument + multi_factor 信号消费策略.

DEPRECATED（回测总装 SPEC Z-1, 2026-08-27）: 本入口行情仍走 Qlib
(与 D-2「Qlib 限信号生成域」不一致), 且与池×NT 研究链脱钩; 研究对比请改用
``research/pool_backtest.py`` (xtdata 1d, 四组对照)。保留本文件仅供存量研究
脚本与「理想撮合 vs NT 撮合 gap」对照, 新增研究入口禁止再引用。

对比目的
--------
- ``portfolio_simulator`` 跑出来的业绩是"理想撮合"（用 close 价 / 不限手数 / 无滑点）
- NT 真实 BacktestEngine 加上"撮合精度/手数取整/cash account 余额约束"
- 看两者的差距 → 估计实盘业绩与理论业绩的 gap

设计要点
--------
- **简化到 30 只**：v5 rolling × top_n 选最强 30 只过去一年表现 → 减小 NT 实例数
- 每只一个 ``MultiFactorStrategy`` v2 信号消费实例
- 共享 venue ``XSHG``（沪市）/ ``XSHE``（深市），CASH 账户
- 日 bar 数据，``BarSpecification(1, DAY, LAST)``
- 信号目录指 v5 rolling
"""

from __future__ import annotations
from typing import Any

import argparse
import contextlib
import logging
import sys
from my_trader_pkg.common.tz_utils import now_cn
from decimal import Decimal
from pathlib import Path

import pandas as pd

try:
    from my_trader_pkg.research._qlib_patch import activate as _activate_qlib_patch

    _activate_qlib_patch()
except ImportError:
    logging.getLogger(__name__).debug("qlib patch 不可用, 按未打补丁运行", exc_info=True)

# 让 strategies/multi_factor.py 内部 ``from research.xxx import ...`` 能解析
# （NT 在 Rust runtime 里回调 strategy 的 Python 代码时不继承 pytest 的 pythonpath）
_PY_DIR = Path(__file__).resolve().parent.parent.parent  # 仓库根
if str(_PY_DIR) not in sys.path:
    sys.path.insert(0, str(_PY_DIR))

from my_trader_pkg.adapters.backtest_config import RESEARCH_BACKTEST_INITIAL_CASH
from my_trader_pkg.common.logging_setup import ensure_basic_logging

logger = logging.getLogger(__name__)


def _qlib_to_external(qsym: str) -> tuple[str, str]:
    """``sh600000`` → (``600000``, ``SH``).

    DEPRECATED (回测总装 SPEC D-4/F6, 2026-08-31): 本模块整体已退役
    (见模块 docstring Z-1), 本函数属模块内存量转换, 符号/venue 转换权威 =
    ``adapters.common.code_resolver``, 新增代码禁止引用本函数。

    保持双 venue 设计（SH/SZ）：单一 venue 实测下 30+ 实例同 bar 时刻
    portfolio.equity() 的竞态会让 NT cash 检查偶现负值（-4k 量级）→ engine.stop.
    双 venue 各持半数股票，cash 缓冲天然达 50%，最稳.

    ``str(InstrumentId(Symbol("600000"), Venue("SH"))) == "600000.SH"``
    与信号 parquet 里的 ``instrument_id`` 列直接对齐.
    """
    qsym = qsym.lower()
    if qsym.startswith("sh"):
        return qsym[2:], "SH"
    if qsym.startswith("sz"):
        return qsym[2:], "SZ"
    if qsym.startswith("bj"):
        return qsym[2:], "BJ"
    raise ValueError(f"unknown qlib symbol: {qsym!r}")


def load_ohlcv_from_qlib(
    provider_uri: str | Path,
    instruments: list[str],
    start: str,
    end: str,
    region: str = "cn",
) -> dict[str, pd.DataFrame]:
    """从 Qlib 拉每只股票的完整 OHLCV.返回 ``{qlib_symbol: df}``."""
    import qlib
    from qlib.data import D

    qlib.init(provider_uri=str(Path(provider_uri).resolve()), region=region)
    df = D.features(
        instruments,
        ["$open", "$high", "$low", "$close", "$volume"],
        start_time=start,
        end_time=end,
        freq="day",
    )
    # 无数据（空 DataFrame 无 instrument level）→ 空 dict，避免 groupby 抛
    # "level name instrument is not the name of the index"
    if df is None or df.empty:
        return {}
    out: dict[str, pd.DataFrame] = {}
    for inst, sub in df.groupby(level="instrument"):
        s = sub.droplevel("instrument")
        s.index = pd.to_datetime(s.index)
        s.columns = ["open", "high", "low", "close", "volume"]
        out[inst] = s.dropna()
    return out


def run_nt_backtest(
    *,
    provider_uri: str | Path,
    signal_root: str | Path,
    model_id: str,
    instruments: list[str],
    start: str,
    end: str,
    top_n: int = 30,
    starting_cash: float = RESEARCH_BACKTEST_INITIAL_CASH,
    trade_size: int = 100,
    commission_bps: float = 5.0,
    prob_slippage: float = 0.0,
    random_seed: int | None = 42,
    cash_buffer: float = 0.95,
) -> Any:
    """跑 NT BacktestEngine 端到端.

    commission_bps : 双边手续费 bps（默认 5 = A 股近似）
    prob_slippage : 滑点概率（FillModel）；0 = 无滑点
    """
    from nautilus_trader.backtest import BacktestEngine, BacktestEngineConfig
    from nautilus_trader.execution import MakerTakerFeeModel
    from nautilus_trader.common import LogLevel
    from nautilus_trader.config import LoggerConfig
    from nautilus_trader.model import (
        AccountType,
        AggregationSource,
        Bar,
        BarSpecification,
        BarType,
        BarAggregation,
        Currency,
        Equity,
        InstrumentId,
        Money,
        OmsType,
        Price,
        PriceType,
        Quantity,
        Symbol,
        TraderId,
        Venue,
    )

    CNY = Currency.from_str("CNY")

    from strategies.multi_factor import MultiFactorConfig, MultiFactorStrategy
    from my_trader_pkg.research.nt_backtest_contract import (
        build_research_risk_engine_config,
        research_backtest_fields,
    )

    config = BacktestEngineConfig(
        trader_id=TraderId("BACKTESTER-001"),
        logging=LoggerConfig(stdout_level=LogLevel.WARNING),  # 减噪音
        risk_engine=build_research_risk_engine_config(),
    )
    from my_trader_pkg.strategy_support._backtest_helpers import _commission_fee_model

    engine = BacktestEngine(config=config)
    from my_trader_pkg.engine.business_event_source import install_business_event_source

    business_source = None

    # MED-10 修复 (2026-07-16): try/finally 包裹 engine 生命周期, 无论 run()/指标采集
    # 成功或异常都释放 BacktestEngine Rust 资源 (cache/actor 订阅/数据句柄). 参照
    # run_walk_forward.py:156-232 的模式. dispose() 用 contextlib.suppress(Exception)
    # 防止 dispose 自身异常掩盖原异常. 此前 engine.dispose() 在 return summary 之前,
    # 指标采集抛异常会跳过 dispose 导致资源泄漏.
    try:
        business_source = install_business_event_source(engine, path=":memory:")
        # 双 venue SH/SZ — 各 starting_cash/2，避免 NT 多实例同 bar cash 竞态
        from my_trader_pkg.common.unknown import is_unknown
        from my_trader_pkg.strategy_support._backtest_helpers import (
            BacktestConfigRejected,
            make_fill_model,
        )

        fill_model = make_fill_model({"prob_slippage": prob_slippage, "random_seed": random_seed})
        if is_unknown(fill_model):
            raise BacktestConfigRejected(f"研究回测撮合参数非法: {fill_model.reason}")
        SH = Venue("SH")
        SZ = Venue("SZ")
        fee_decimal = Decimal(f"{commission_bps / 10000:.6f}")
        fee_model = MakerTakerFeeModel(fee_decimal, fee_decimal)
        for v in (SH, SZ):
            engine.add_venue(
                venue=v,
                oms_type=OmsType.NETTING,
                account_type=AccountType.CASH,
                base_currency=CNY,
                starting_balances=[Money(starting_cash / 2, CNY)],
                fill_model=fill_model,
                fee_model=_commission_fee_model(commission_bps / 10000.0, CNY),
            )

        # 加载 OHLCV
        logger.info("拉 %d 只 instrument 的 OHLCV ...", len(instruments))
        ohlcv = load_ohlcv_from_qlib(provider_uri, instruments, start, end)
        logger.info("OHLCV 拉到 %d 只", len(ohlcv))

        bar_spec = BarSpecification(1, BarAggregation.DAY, PriceType.LAST)
        inst_strategy_pairs: list[tuple[Equity, MultiFactorStrategy]] = []

        for qsym in instruments:
            if qsym not in ohlcv:
                continue
            sym_str, venue_str = _qlib_to_external(qsym)
            venue = Venue(venue_str)
            instrument_id = InstrumentId(Symbol(sym_str), venue)
            # rc7 费用由同 venue 的 fee_model 承载，不向 Equity 传已删除字段。
            equity = Equity(
                instrument_id=instrument_id,
                raw_symbol=Symbol(sym_str),
                currency=CNY,
                price_precision=2,
                price_increment=Price.from_str("0.01"),
                lot_size=Quantity.from_int(100),
                isin=f"CN{sym_str}",
                ts_event=0,
                ts_init=0,
            )
            engine.add_instrument(equity)

            bar_type = BarType(instrument_id, bar_spec, AggregationSource.EXTERNAL)
            df = ohlcv[qsym]
            bars: list[Bar] = []
            for ts, row in df.iterrows():
                # 北京时间 15:00 收盘 → UTC = 07:00
                ts_close_utc = (
                    pd.Timestamp(ts.date()).tz_localize("Asia/Shanghai").tz_convert("UTC")
                )
                ts_close_utc = ts_close_utc.replace(hour=7)  # 15:00 CST = 07:00 UTC
                ts_ns = int(ts_close_utc.value)
                bars.append(
                    Bar(
                        bar_type=bar_type,
                        open=Price.from_str(f"{row['open']:.2f}"),
                        high=Price.from_str(f"{row['high']:.2f}"),
                        low=Price.from_str(f"{row['low']:.2f}"),
                        close=Price.from_str(f"{row['close']:.2f}"),
                        volume=Quantity.from_int(int(row["volume"])),
                        ts_event=ts_ns,
                        ts_init=ts_ns,
                    )
                )
            engine.add_data(bars)

            strategy = MultiFactorStrategy(
                config=MultiFactorConfig(
                    instrument_id=instrument_id,
                    bar_type=bar_type,
                    trade_size=Decimal(trade_size),
                    model_id=model_id,
                    signal_root=str(Path(signal_root).resolve()),
                    top_n=top_n,
                    fallback_to_flat=True,
                    cash_buffer=cash_buffer,
                )
            )
            engine.add_strategy(strategy=business_source.bind_strategy(strategy))
            inst_strategy_pairs.append((equity, strategy))

        logger.info("注册 %d 个策略实例，开始跑 BacktestEngine ...", len(inst_strategy_pairs))
        engine.run()
        business_source.drain()
        business_source.close()

        # 性能指标 —— rc7 BacktestResult 是唯一结果读面。
        cache: Any = engine.cache
        accounts = [
            account for venue in (SH, SZ) if (account := cache.account_for_venue(venue)) is not None
        ]
        positions = list(engine.cache.positions())
        summary: dict = {
            **research_backtest_fields(),
            "n_instruments": len(inst_strategy_pairs),
            "n_orders": engine.cache.orders_total_count(),
            "n_position_events": sum(p.event_count for p in positions),
            "n_positions_total": engine.cache.positions_total_count(),
            "model_id": model_id,
            "starting_cash": starting_cash,
        }
        # 各账户现金余额
        for account in accounts:
            bal = account.balances_total()
            summary["account_" + account.id.value + "_cash"] = {
                cur.code: float(money.as_double()) for cur, money in bal.items()
            }
        # 走 BacktestResult 出业绩 stats
        try:
            result = engine.get_result()
            summary["pnl_stats"] = dict(getattr(result, "stats_pnls", {}) or {})
            summary["return_stats"] = dict(getattr(result, "stats_returns", {}) or {})
            summary["general_stats"] = dict(getattr(result, "stats_general", {}) or {})
        except Exception as exc:
            summary["backtest_result_error"] = str(exc)

        # Realized PnL（已平仓盈亏汇总）
        realized_total = 0.0
        for p in positions:
            if p.is_closed:
                try:
                    rp = p.realized_pnl
                    if rp is not None:
                        realized_total += float(rp.as_double())
                except Exception:
                    logger.debug("已平仓头寸 realized_pnl 读取失败跳过", exc_info=True)
        summary["realized_pnl_total_cny"] = round(realized_total, 2)

        # 期末持仓数量（未平仓）
        summary["n_open_positions"] = len([p for p in positions if not p.is_closed])
        summary["n_closed_positions"] = len([p for p in positions if p.is_closed])

        from my_trader_pkg.common import uuid_hex
        from my_trader_pkg.adapters.backtest_reproducibility import research_input_row
        from my_trader_pkg.research.nt_backtest_contract import attach_research_manifest

        return attach_research_manifest(
            summary,
            {"run_id": uuid_hex(), "strategy_id": model_id},
            inputs=[
                research_input_row("loaded:qlib_ohlcv", ohlcv, schema="research.ohlcv.v1"),
                {
                    "locator": str(signal_root),
                    "schema": "signals.parquet.v1",
                    "content_sha256": None,
                    "reason": "strategy_signal_reader_does_not_export_loaded_bytes",
                },
            ],
            effective_config={
                "starting_cash": starting_cash,
                "commission_bps": commission_bps,
                "trade_size": trade_size,
                "prob_slippage": prob_slippage,
                "random_seed": random_seed,
                "cash_buffer": cash_buffer,
                "top_n": top_n,
                "risk_engine_bypass": True,
            },
        )
    finally:
        if business_source is not None:
            try:
                business_source.close()
            except Exception:
                logger.exception("回测业务事件源未完成排空，关闭资源但不报告恢复成功")
        with contextlib.suppress(Exception):
            engine.dispose()


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser("nt_backtest")
    p.add_argument("--provider-uri", required=True)
    p.add_argument("--signal-root", default="data/alpha")
    p.add_argument("--model-id", required=True)
    p.add_argument("--start", required=True)
    p.add_argument("--end", required=True)
    p.add_argument("--top-n", type=int, default=30)
    p.add_argument(
        "--n-instruments",
        type=int,
        default=30,
        help="选信号里出现频率最高的前 N 只；设为 0 = 全市场",
    )
    p.add_argument("--starting-cash", type=float, default=RESEARCH_BACKTEST_INITIAL_CASH)
    p.add_argument("--trade-size", type=int, default=100)
    p.add_argument(
        "--commission-bps", type=float, default=5.0, help="双边手续费（A 股近似万 5）；设 0 关闭"
    )
    p.add_argument(
        "--prob-slippage", type=float, default=0.0, help="FillModel 滑点概率（0..1）；0 = 无滑点"
    )
    p.add_argument("--cash-buffer", type=float, default=0.95)
    p.add_argument("--summary-out", type=Path, default=None)
    return p.parse_args()


def main() -> int:
    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s [%(levelname)s] %(message)s", datefmt=None
    )
    args = _parse_args()

    # 选信号目录里最常出现的 top-N 只 instrument
    from .qlib_dump import to_qlib_symbol

    sig_dir = Path(args.signal_root) / args.model_id
    if not sig_dir.exists():
        logger.error("信号目录不存在: %s", sig_dir)
        return 2

    counts: dict[str, int] = {}
    for f in sorted(sig_dir.glob("*.parquet"))[:30]:
        df = pd.read_parquet(f)
        for ins in df["instrument_id"]:
            counts[ins] = counts.get(ins, 0) + 1
    if args.n_instruments == 0:
        # 全市场：所有出现过的 instrument
        external = sorted(counts.keys())
    else:
        external = [
            ins for ins, _ in sorted(counts.items(), key=lambda x: -x[1])[: args.n_instruments]
        ]
    instruments = [to_qlib_symbol(ins) for ins in external]
    logger.info("选取 %d 只 instrument: %s ...", len(instruments), instruments[:5])

    summary = run_nt_backtest(
        provider_uri=args.provider_uri,
        signal_root=args.signal_root,
        model_id=args.model_id,
        instruments=instruments,
        start=args.start,
        end=args.end,
        top_n=args.top_n,
        starting_cash=args.starting_cash,
        trade_size=args.trade_size,
        commission_bps=args.commission_bps,
        prob_slippage=args.prob_slippage,
        cash_buffer=args.cash_buffer,
    )
    import json

    body = {
        "generated_at": now_cn().isoformat(timespec="seconds"),
        **summary,
    }
    print(json.dumps(body, ensure_ascii=False, indent=2, default=str, allow_nan=False))
    if args.summary_out:
        args.summary_out.parent.mkdir(parents=True, exist_ok=True)
        args.summary_out.write_text(
            json.dumps(body, ensure_ascii=False, indent=2, default=str, allow_nan=False),
            encoding="utf-8",
        )
    return 0


__all__ = ["load_ohlcv_from_qlib", "run_nt_backtest"]


if __name__ == "__main__":
    raise SystemExit(main())
