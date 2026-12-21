"""回测共享辅助函数.

为 ``backtest_runner`` / ``backtest_api`` 提供统一的底层工具函数，
消除两模块之间的重复代码.

组件
----
- Instrument / BarType 创建
- 合成数据生成（Bar / Tick）
- 外部数据加载（CSV / Parquet → Bar / Tick）
- NT BacktestEngine venue + instrument 初始化
- SignalActor 创建（供 uses_actor 策略使用）
- 回测结果采集（equity_curve / trades / metrics）
- 手动指标计算（PortfolioAnalyzer 回退方案）
"""

from __future__ import annotations

from dataclasses import dataclass
import contextvars as _contextvars
import csv as _csv
import logging as _logging
import math as _math
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Mapping, cast

import numpy as _np
from my_trader_pkg.common.portfolio_stats import get_risk_free_rate as _get_unified_rf
from my_trader_pkg.common.unknown import Unknown, display, is_unknown
from my_trader_pkg.env_utils import env_str
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.adapters.backtest_config import RESEARCH_BACKTEST_INITIAL_CASH

_logger = _logging.getLogger(__name__)

# rc7 为唯一受支持运行时。
_NAUTILUS_AVAILABLE = True


class BacktestConfigRejected(ValueError):
    """回测装配层「配置了但被拒」的 fail-closed 出口（三态 ``Unknown`` 的上抛形态）。

    用户显式配了 fill_model / latency_model 却被 NT 拒绝构造时，旧实现静默退回
    NT 默认（零滑点/默认概率），回测结果因此偏乐观而无人知晓。装配方必须把
    ``Unknown`` 转成本异常上抛：要么改配置，要么显式删掉该配置。
    """


# MED-02 修复 (2026-07-16): scipy 为可选依赖, 缺失时统计检验 (t-test / PSR / DSR)
# 降级标注 {"error": "scipy not available"} 而非崩溃, 不中断 metrics 采集.
try:
    from scipy import stats as _scipy_stats

    _HAS_SCIPY = True
except ImportError as exc:
    _HAS_SCIPY = False
    _scipy_stats = None
    _logger.debug("scipy 不可用，统计检验采用降级路径: %s", exc, exc_info=True)

# M6 收敛 (NT_REUSE_REDUNDANCY_AUDIT_2026-06-26): rf 不再独立硬编码 0.015,
# 委托 common.portfolio_stats.get_risk_free_rate() 统一源 (env
# MT_BACKTEST_RISK_FREE_RATE > DEFAULT_RISK_FREE_RATE=0.02), 消除五档漂移.
_RISK_FREE_RATE = _get_unified_rf()

# 回测可复现守卫:当启用随机滑点(prob_slippage>0)却未显式给定 random_seed 时,
# 注入此确定性默认种子,避免 NT FillModel 使用未种子 RNG 导致同策略同数据两次回测
# 成交价/净值/Sharpe 漂移。详见 make_fill_model。
_DEFAULT_FILL_RANDOM_SEED = 42


# ── Instrument / BarType ────────────────────────────────────────────────


def make_instrument(symbol: str) -> Any:
    """构造 A 股 Equity instrument.

    佣金由 venue 的 ``MakerTakerFeeModel`` 负责；instrument 只保存标的元数据。
    """
    from nautilus_trader.model import Currency, Equity, InstrumentId, Price, Quantity, Symbol, Venue

    CNY = Currency.from_str("CNY")

    code, exchange = split_symbol(symbol)
    venue = Venue(exchange)
    sym = Symbol(code)
    kwargs: dict[str, Any] = {
        "instrument_id": InstrumentId(sym, venue),
        "raw_symbol": sym,
        "currency": CNY,
        "price_precision": 2,
        "price_increment": Price(0.01, precision=2),
        "lot_size": Quantity(100.0, precision=0),
        "ts_event": 0,
        "ts_init": 0,
        "isin": f"CNE000000{code[-3:]}",
    }
    return Equity(**kwargs)


# E-05 收敛 (2026-05-07 v3): 裸 symbol 缺省 venue 语义化常量.
# DEPRECATED (账户管理 SPEC 20260826 G3/门禁 AN-02): 存量兜底, 禁止新增依赖 ——
# venue 拼写权威 = xtquant 风格 SH/SZ/BJ, XSHG 只允许存在于互转层; 新代码必须显式传 venue。
_DEFAULT_VENUE_FOR_BARE_SYMBOL = "XSHG"


def split_symbol(symbol: str) -> tuple[str, str]:
    if "." in symbol:
        code, exchange = symbol.rsplit(".", 1)
        return code, exchange
    return symbol, _DEFAULT_VENUE_FOR_BARE_SYMBOL


# 回测数据周期 → NT BarSpecification 映射（与 xtdata 周期串对齐）.
# 用途: ``make_bar_type(period=...)`` 让 BarType 与实际加载的数据周期一致,
# 避免「日线数据装 1-MINUTE BarType」的语义漂移（2026-08-04 改造）.
_PERIOD_BAR_SPEC: dict[str, tuple[int, str]] = {
    "1m": (1, "MINUTE"),
    "5m": (5, "MINUTE"),
    "15m": (15, "MINUTE"),
    "30m": (30, "MINUTE"),
    "60m": (60, "MINUTE"),
    "1d": (1, "DAY"),
    "1w": (1, "WEEK"),
    "1M": (1, "MONTH"),
}

# 周期 → 每日 bar 数（limit 估算用）
_BARS_PER_DAY: dict[str, int] = {
    "1d": 1,
    "1w": 1,
    "1M": 1,
    "1m": 240,
    "5m": 48,
    "15m": 16,
    "30m": 8,
    "60m": 4,
}


def make_bar_type(instrument_id: Any, period: str = "1m") -> Any:
    """构造 NT BarType.

    ``period`` 取值与 xtdata 周期串对齐（``1m/5m/15m/30m/60m/1d/1w/1M``）,
    未知周期回退 1-MINUTE（与历史默认行为一致）.
    """
    from nautilus_trader.model import BarSpecification, BarType
    from nautilus_trader.model import BarAggregation, PriceType

    step, agg_name = _PERIOD_BAR_SPEC.get(period, (1, "MINUTE"))
    aggregation = getattr(BarAggregation, agg_name, BarAggregation.MINUTE)

    return BarType(
        instrument_id=instrument_id,
        spec=BarSpecification(step=step, aggregation=aggregation, price_type=PriceType.LAST),
    )


# BUG-XTC-401 方案二 (2026-08-19, 用户裁决): bar 时间戳口径统一 —— 决策层 close /
# 显示层 open. 裁决背景: 实盘 NT INTERNAL 聚合锚定 NT 默认
# time_bars_timestamp_on_close=True (close 对齐, intraday_scalp 2026-06 事故
# 修复后的已验证形态, 详见 git e74322d82/da6a8d091/838442b20); 而历史数据源
# (xtdata t 字段 / kline_aggregator 桶起点 / 合成生成器) 一律 open 对齐 —— 两者
# 混用使回测↔实盘在时间边界 (尾盘 14:57 窗等) 系统性差一根 bar. 收敛方向: 在
# 「历史数据进入 NT 决策层」的加载边界统一换算为 close 标签; 前端 wire
# (kline_bar_aggregator._to_wire) 维持 open 显示口径不变. 三端契约钉子:
# tests/test_bar_ts_convention_20260819.py.


def _bar_close_ts_ns(open_ts_ns: int, bar_type: Any) -> int:
    """bar 的 open 标签时间戳 → close 标签时间戳 (BUG-XTC-401 方案二).

    - MINUTE / HOUR 族: open + 桶宽 (对齐 NT TimeBarAggregator
      ``time_bars_timestamp_on_close=True``: bar 完成于桶关闭时刻).
    - DAY / WEEK / MONTH: 标签日 15:00 北京时间 (A 股收盘时刻, 与
      research/nt_backtest.py 日线钉法同源; WEEK/MONTH 取标签日而非周期末
      交易日 —— 罕用周期的一致性近似, 保证标签单调不减).
    - 其他聚合类型: 原样返回 (bar 加载路径不应出现).
    """
    from nautilus_trader.model import BarAggregation

    spec = getattr(bar_type, "spec", None)
    agg = getattr(spec, "aggregation", None)
    step = int(getattr(spec, "step", 1) or 1)
    if agg == BarAggregation.MINUTE:
        return open_ts_ns + step * 60_000_000_000
    if agg == BarAggregation.HOUR:
        return open_ts_ns + step * 3_600_000_000_000
    if agg in (BarAggregation.DAY, BarAggregation.WEEK, BarAggregation.MONTH):
        label_day = datetime.fromtimestamp(open_ts_ns / 1e9, tz=CN_TZ).replace(
            hour=15, minute=0, second=0, microsecond=0
        )
        # 整秒经 float 仍精确 (< 2^53), 先取整秒再乘 1e9 防纳秒级精度漂移
        return int(label_day.timestamp()) * 1_000_000_000
    _logger.debug(f"[BUG-XTC-401] 未识别聚合类型 {agg!r}, 时间戳原样保留")
    return open_ts_ns


def _ts_label_needs_convert(ts_label: str) -> bool:
    """``ts_label`` ∈ {"open","close"} → 是否需要 open→close 换算.

    "open" (缺省): 文件时间戳为桶起点 (本仓生态口径: xtdata t /
    kline_aggregator 桶起点), 需换算; "close": 文件已是收盘时刻标签
    (如 NT catalog 导出), 原样透传. 未知值 warning 回退 "open".
    """
    if ts_label == "close":
        return False
    if ts_label != "open":
        _logger.warning(f"未知 ts_label={ts_label!r}, 回退 open (将做 open→close 换算)")
    return True


# ── 合成数据生成 ────────────────────────────────────────────────────────


def generate_bars(
    instrument: Any, start_ts: int, days: int, period: str | None = None
) -> list[Any]:
    from nautilus_trader.model import Bar
    from nautilus_trader.model import Quantity

    # P0 修复 (2026-08-04): 合成 bar 的 BarType 与策略订阅周期对齐.
    # 缺省 None 保持历史行为 (240 根/天, 1 分钟间隔, 1-MINUTE BarType),
    # 既有测试零行为变更; 显式给 period 时按周期推导每日 bar 数与间隔.
    if period:
        bars_per_day = max(1, _BARS_PER_DAY.get(period, 240))
        step_ns = _NS_PER_DAY // bars_per_day
    else:
        bars_per_day = 240
        step_ns = 60_000_000_000
    total_bars = days * bars_per_day
    bars: list[Bar] = []
    bar_type = make_bar_type(instrument.id, period or "1m")
    prev_day_close = 10.00

    for i in range(total_bars):
        day_index = i // bars_per_day
        intraday_idx = i % bars_per_day
        phase = i / 80.0
        trend = 0.02 * _math.sin(i / 600.0) + 0.001 * (i / bars_per_day)
        noise = 0.01 * _math.sin(phase) * _math.cos(i / 37.0)
        mid = 10.00 + trend * days + noise
        if intraday_idx == 0 and day_index > 0:
            gap = prev_day_close * _math.sin(day_index / 3.0) * 0.005
            mid = prev_day_close + gap
        open_price = mid - 0.005
        high_price = mid + 0.015
        low_price = mid - 0.015
        close_price = mid + 0.005
        ts_open = start_ts + i * step_ns
        # BUG-XTC-401 方案二 (2026-08-19): 合成 bar 同样以 close 标签产出,
        # 与真实数据加载后的决策层口径一致 (回测↔实盘时间边界对齐).
        ts = _bar_close_ts_ns(ts_open, bar_type)
        bars.append(
            Bar(
                bar_type=bar_type,
                open=instrument.make_price(open_price),
                high=instrument.make_price(high_price),
                low=instrument.make_price(low_price),
                close=instrument.make_price(close_price),
                volume=Quantity.from_str("10000"),
                ts_event=ts,
                ts_init=ts,
            )
        )
        prev_day_close = close_price
    return bars


def generate_ticks(instrument: Any, start_ts: int, days: int) -> list[Any]:
    from nautilus_trader.model import QuoteTick
    from nautilus_trader.model import Quantity

    ticks_per_day = 240 * 60
    total_ticks = days * ticks_per_day
    ticks: list[QuoteTick] = []

    for i in range(total_ticks):
        phase = i / 200.0
        trend = 0.02 * _math.sin(i / 14400.0) + 0.00003 * (i / 14400.0)
        noise = 0.005 * _math.sin(phase) * _math.cos(i / 1000.0)
        mid = 10.00 + trend * days + noise
        # 价差按最小变动价位派生且 ≥2.5 档: 固定 0.01 档位下旧价差(0.01~0.015)
        # 经 make_price 取整后 bid==ask 塌缩, 合成盘口失去价差语义
        increment = float(instrument.price_increment.as_double())
        spread = increment * (2.5 + 1.5 * abs(_math.sin(i / 500.0)))
        bid = mid - spread / 2
        ask = mid + spread / 2
        ts = start_ts + i * 1_000_000_000
        ticks.append(
            QuoteTick(
                instrument_id=instrument.id,
                bid_price=instrument.make_price(bid),
                ask_price=instrument.make_price(ask),
                bid_size=Quantity.from_str("1500"),
                ask_size=Quantity.from_str("800"),
                ts_event=ts,
                ts_init=ts,
            )
        )
    return ticks


# ── 外部数据加载 ─────────────────────────────────────────────────────────

# ── B3 复权与分红除权 (2026-07-19) ────────────────────────────────────────
#
# 引擎按复权口径取价: BacktestConfig.adjust_mode ∈ {"none", "front", "back"}
# 透传到 load_data → csv_to_bars / parquet_to_bars / parquet_to_ticks.
# 复权因子事件由 historical.load_adjust_factors 加载 [{date, factor}],
# 此处仅负责「给定事件表后对价格序列做比例调整」, 不触碰引擎撮合/费用语义.

_NS_PER_DAY = 86_400_000_000_000


def _resolve_adjust_events(symbol: str, adjust_mode: str) -> tuple[list[tuple[int, float]], str]:
    """加载并校验复权因子事件, 返回 ``[(ts_ns, ratio), ...]`` 升序 + 基准模式.

    - ``ratio = factor(t) / factor_base``: front 以最新因子为基准 (最新原始价
      不变, 历史价下压); back 以最早因子为基准 (历史价不变, 最新价抬升).
    - 任何一步失败 (无因子数据 / 校验不通过 / 依赖缺失) 都 graceful 降级为
      空事件表 + WARNING, 引擎按原始价继续, 不阻断回测.
    """
    if adjust_mode not in ("front", "back"):
        return [], adjust_mode
    try:
        from my_trader_pkg.market.historical import load_adjust_factors, validate_adjust_factors
    except ImportError as e:
        _logger.warning(f"[backtest] historical 复权模块不可导入, 按原始价继续: {e}")
        return [], adjust_mode

    events = load_adjust_factors(symbol)
    if not events:
        _logger.warning(
            f"[backtest] adjust_mode={adjust_mode} 但 symbol={symbol!r} 无复权因子数据, "
            "按原始价继续"
        )
        return [], adjust_mode

    report = validate_adjust_factors(events)
    for w in report.get("warnings", []):
        _logger.warning(f"[backtest] 复权因子校验警告 symbol={symbol!r}: {w}")
    if not report.get("ok"):
        # 数据质量红线: 校验失败 (非正/降序破坏/单调性破坏) 时拒绝使用脏因子,
        # 避免错误复权污染回测结果 — 降级为原始价并显式 WARNING.
        _logger.warning(
            f"[backtest] 复权因子校验失败 symbol={symbol!r} errors={report.get('errors')}, "
            "按原始价继续"
        )
        return [], adjust_mode

    factors = [(e["date"], float(e["factor"])) for e in events if "factor" in e]
    if not factors:
        _logger.warning(
            f"[backtest] symbol={symbol!r} 复权因子表无 factor 列 (纯事件表), "
            "load_data 路径暂不递推, 按原始价继续"
        )
        return [], adjust_mode

    base = factors[-1][1] if adjust_mode == "front" else factors[0][1]
    if base <= 0:
        _logger.warning(f"[backtest] 复权基准因子非正 ({base}), 按原始价继续")
        return [], adjust_mode

    out: list[tuple[int, float]] = []
    for d, f in factors:
        try:
            # BUG-BT-303 (BT-BE-3 round1 审计 2026-08-19): 因子生效时刻取
            # 「除权日北京 00:00」（CN_TZ 权威源）而非「除权日 00:00 UTC」。
            # xtdata 导出日线的 bar 时间戳是当日北京午夜（绝对时刻 =
            # 前一日 16:00 UTC），旧生效时刻（北京 08:00）晚于除权日当天
            # bar 时间戳 → 新因子晚一天应用，除权日当天价格错配（与
            # historical.build_adjusted_series 的「除权日当日起生效」日期
            # 语义在除权日当天分歧）。北京午夜生效对两种 bar 时间戳口径
            # （北京午夜 / 当日收盘 15:00）均正确。
            dt = datetime.strptime(d, "%Y-%m-%d").replace(tzinfo=CN_TZ)
        except ValueError:
            _logger.debug(
                "除权日 %r 解析失败，该条因子生效日跳过（保持原有时序）", d, exc_info=True
            )
            continue
        # 因子于除权日北京 00:00 起生效
        ts = int(dt.timestamp() * 1_000_000_000)
        out.append((ts, f / base))
    # 左端基线: 首个因子行之前的 bar 按初始因子 1.0 换算 —— 事件表首行已含
    # 首个除权事件的跳变, 不能回灌到事件日之前 (与 historical.build_adjusted_series
    # 的左端语义一致).
    out.append((0, 1.0 / base))
    out.sort(key=lambda x: x[0])
    _logger.info(
        f"[backtest] 复权取价生效 symbol={symbol!r} mode={adjust_mode} "
        f"事件数={len(out)} 基准因子={base}"
    )
    return out, adjust_mode


def _adjust_ratio_at(events: list[tuple[int, float]], ts: int) -> float:
    """取 ts 时刻生效的复权比例 (<= ts 的最后一个事件); 无生效事件返回 1.0."""
    import bisect

    idx = bisect.bisect_right(events, (ts, float("inf"))) - 1
    return events[idx][1] if idx >= 0 else 1.0


def _adjusted_price(instrument: Any, raw_price: float, ratio: float) -> Any:
    """按复权比例换算价格并落到 instrument 报价精度.

    make_price 本身会按 price_increment 取整, 这里不再额外 round, 避免双重
    精度损失; 仅防非正价格穿透 (除权数据异常时兜底 0.01 最小报价).
    """
    px = float(raw_price) * ratio
    if px <= 0:
        px = 0.01
    return instrument.make_price(px)


def _adjusted_volume(instrument: Any, raw_volume: Any, ratio: float) -> Any:
    """数量反向调整: 价格 ×ratio ⇒ 数量 ÷ratio, 保持成交额口径一致.

    D2 精度面修复 (2026-08-05): 旧实现 Quantity.from_str(f"{vol:.4f}") 对非整数
    复权后数量产出 precision>0 (如 40348.6667 → precision=4), 与 A 股 instrument
    size_precision=0 冲突, engine.add_data 校验抛 RuntimeError. 改用
    instrument.make_qty 对齐 size_precision (同 R-BT-02 模式).
    """
    try:
        vol = float(raw_volume) / ratio
    except (TypeError, ValueError, ZeroDivisionError):
        vol = 0.0
    if vol < 0:
        vol = 0.0
    # make_qty 按 instrument size_precision 取整, 与撮合校验口径一致
    return instrument.make_qty(vol)


# ── B2 成交价假设显式化 (2026-07-19) ──────────────────────────────────────
#
# BacktestConfig.fill_price_mode ∈ {"close", "next_open"} 显式定义 bar 级回测的
# 成交价假设 (此前为隐含约定, 仅靠测试约束而非契约):
#
# - ``close`` (默认): bar 序列原样喂给引擎, 市价单撮合落价为当根 bar 收盘价
#   (NT bar_execution 口径). 历史隐含假设, 此处显式化, 零行为变更.
# - ``next_open``: bar 序列在数据层平移 — 每根 bar 的 OHLC 替换为下一根 bar 的
#   open (末根保持原值), 市价单撮合落价为次日开盘价, 更贴近实盘「收盘出信号、
#   次日开盘才能成交」的约束.
#
# 已知取舍 (显式文档化): next_open 通过数据层平移实现 (与 B3 复权同层), 策略
# on_bar 看到的价格序列同步切换为 next-open 口径 — 即信号输入与成交基准一致,
# 均为次日开盘价; 与「信号用收盘价 + 成交用次日开盘价」的向量化口径存在已知
# 差异. 不改变引擎撮合/费用语义 (红线), 仅变换输入数据; tick 级数据 (QuoteTick
# bid/ask 撮合) 不适用本假设.
FILL_PRICE_MODES = ("close", "next_open")


def next_open_fill_basis(
    ohlcs: list[tuple[float, float, float, float]],
) -> list[tuple[float, float, float, float]]:
    """纯函数: OHLC 序列 → next_open 成交口径 OHLC 序列 (不依赖 NT, 可独立测试).

    每根 bar 的 OHLC 四价统一替换为下一根 bar 的 open (平 bar: O=H=L=C),
    末根 bar 无下一根, 保持原值. 输入/输出均为 ``[(open, high, low, close), ...]``.
    """
    out: list[tuple[float, float, float, float]] = []
    for i, bar in enumerate(ohlcs):
        if i + 1 < len(ohlcs):
            nxt_open = float(ohlcs[i + 1][0])
            out.append((nxt_open, nxt_open, nxt_open, nxt_open))
        else:
            out.append((float(bar[0]), float(bar[1]), float(bar[2]), float(bar[3])))
    return out


def transform_bars_for_fill_mode(
    bars: list[Any], fill_price_mode: str, instrument: Any
) -> list[Any]:
    """按成交价假设变换 NT Bar 序列 (数据层, 不触碰引擎撮合语义).

    - ``close``: 原样返回 (零拷贝, 老行为不变).
    - ``next_open``: 逐根重建 Bar, OHLC = 下一根 bar 的 open (末根保持原值),
      bar_type / volume / ts_event / ts_init 保持原值.
    """
    if fill_price_mode == "close":
        return bars
    if fill_price_mode != "next_open":
        raise ValueError(f"未知 fill_price_mode: {fill_price_mode!r} (合法: {FILL_PRICE_MODES})")
    if not bars:
        return bars
    from nautilus_trader.model import Bar

    ohlcs = [(float(b.open), float(b.high), float(b.low), float(b.close)) for b in bars]
    shifted = next_open_fill_basis(ohlcs)
    out: list[Any] = []
    for b, (o, h, lo, c) in zip(bars, shifted, strict=True):
        out.append(
            Bar(
                bar_type=b.bar_type,
                open=instrument.make_price(o),
                high=instrument.make_price(h),
                low=instrument.make_price(lo),
                close=instrument.make_price(c),
                volume=b.volume,
                ts_event=b.ts_event,
                ts_init=b.ts_init,
            )
        )
    return out


def csv_to_bars(
    instrument: Any,
    csv_path: str,
    start_ts: int | None = None,
    end_ts: int | None = None,
    adjust_events: list[tuple[int, float]] | None = None,
    period: str | None = None,
    ts_label: str = "open",
) -> list[Any] | Unknown | None:
    """H-01 修复: 支持 start_ts/end_ts 时间范围裁剪, 避免加载回测区间外数据.

    B3: ``adjust_events`` 非空时按复权比例调整 OHLC 价格与成交量.
    P0 (2026-08-04): ``period`` 驱动 BarType 周期 (缺省 1-MINUTE 向后兼容),
    与实际数据周期/策略订阅对齐.
    BUG-XTC-401 方案二 (2026-08-19): ``ts_label`` 声明文件时间戳口径,
    "open" (缺省, 本仓生态口径) 在构造 Bar 时换算为 close 标签;
    "close" 原样透传 (文件已是收盘时刻标签, 如 NT catalog 导出).
    时间范围裁剪 (start_ts/end_ts) 语义不变 —— 按文件原始 open 标签过滤.

    三态返回 (fail-open 清偿, 2026-09-19)
    ------------------------------------
    - ``list``  : 读到数据（可能为空 = 文件确认无有效行）
    - ``None``  : **确认不可用** —— nautilus 缺失 / 文件不存在（显式前置判定，非吞异常）
    - ``Unknown``: **读取失败** —— 文件在但打不开/解析炸（原因随 ``Unknown.reason`` 上浮，
      由 ``load_data`` 显式分流；读失败绝不与「确认无数据」同形）
    """
    # 文件确认不存在 = 确认不可用（非读失败）：显式前置判定，不再靠 FileNotFoundError 兜底。
    if not Path(csv_path).exists():
        _logger.warning(f"csv_to_bars: 文件不存在 path={csv_path}（确认不可用，非读失败）")
        return None
    try:
        from nautilus_trader.model import Bar

        bar_type = make_bar_type(instrument.id, period or "1m")
        _convert_ts = _ts_label_needs_convert(ts_label)
        bars = []
        with open(csv_path, encoding="utf-8") as f:
            reader = _csv.DictReader(f)
            # LOW-04 修复 (2026-07-16): 兼容多 ts 列名 (ts_event/timestamp/ts),
            # 原硬编码 row["ts"] 在 NT 风格导出 (ts_event 列) 上 KeyError 被 except
            # 捕获静默返回 None, 表现为无数据却无显式提示.
            ts_col = next(
                (c for c in ("ts_event", "timestamp", "ts") if c in (reader.fieldnames or [])),
                None,
            )
            if ts_col is None:
                _logger.warning("csv_to_bars: 未找到 ts_event/timestamp/ts 列, 回退合成数据")
                return []
            for row in reader:
                ts = int(row[ts_col])
                # H-01: 时间范围裁剪 (纳秒)
                if start_ts is not None and ts < start_ts:
                    continue
                if end_ts is not None and ts > end_ts:
                    continue
                # BUG-XTC-401 方案二: 复权比率仍按原始 open 标签查事件表
                # (_adjust_ratio_at(ts)), 仅 Bar 时间戳换算为 close 标签.
                bar_ts = _bar_close_ts_ns(ts, bar_type) if _convert_ts else ts
                if adjust_events:
                    # B3: 复权口径取价 — 价格 ×ratio, 数量 ÷ratio
                    ratio = _adjust_ratio_at(adjust_events, ts)
                    bars.append(
                        Bar(
                            bar_type=bar_type,
                            open=_adjusted_price(instrument, float(row["open"]), ratio),
                            high=_adjusted_price(instrument, float(row["high"]), ratio),
                            low=_adjusted_price(instrument, float(row["low"]), ratio),
                            close=_adjusted_price(instrument, float(row["close"]), ratio),
                            volume=_adjusted_volume(instrument, row.get("volume", "0"), ratio),
                            ts_event=bar_ts,
                            ts_init=bar_ts,
                        )
                    )
                else:
                    bars.append(
                        Bar(
                            bar_type=bar_type,
                            open=instrument.make_price(float(row["open"])),
                            high=instrument.make_price(float(row["high"])),
                            low=instrument.make_price(float(row["low"])),
                            close=instrument.make_price(float(row["close"])),
                            # D2 精度面修复 (2026-08-05): 旧实现 Quantity.from_str(str)
                            # 对 float 量 (如 "30261.0") 产出 precision=1, 与 A 股
                            # size_precision=0 冲突, engine.add_data 抛 RuntimeError.
                            # 改用 instrument.make_qty 对齐精度 (同 R-BT-02 模式).
                            volume=instrument.make_qty(float(row.get("volume", 0) or 0)),
                            ts_event=bar_ts,
                            ts_init=bar_ts,
                        )
                    )
        return bars
    except (OSError, UnicodeDecodeError, _csv.Error, KeyError, IndexError, ValueError) as e:
        # 读/解析失败 ≠ 确认无数据：返回三态 Unknown（异常类型已收窄到「数据/IO」，
        # 代码缺陷如 AttributeError / NT 构造契约漂移一律上抛，不再被吞成「无数据」）。
        _logger.warning(f"CSV 读取失败 path={csv_path}: {e}", exc_info=True)
        return Unknown(f"CSV 读取失败 path={csv_path}: {e}")


def parquet_to_bars(
    instrument: Any,
    parquet_path: str,
    start_ts: int | None = None,
    end_ts: int | None = None,
    adjust_events: list[tuple[int, float]] | None = None,
    period: str | None = None,
    ts_label: str = "open",
) -> list[Any] | Unknown | None:
    """H-01 修复: 支持 start_ts/end_ts 时间范围裁剪, 避免加载回测区间外数据.

    B3: ``adjust_events`` 非空时按复权比例调整 OHLC 价格与成交量.
    P0 (2026-08-04): ``period`` 驱动 BarType 周期 (缺省 1-MINUTE 向后兼容).
    BUG-XTC-401 方案二 (2026-08-19): ``ts_label`` 声明文件时间戳口径,
    "open" (缺省, 本仓生态口径) 在构造 Bar 时换算为 close 标签;
    "close" 原样透传. 时间范围裁剪按文件原始 open 标签过滤, 语义不变.

    三态返回 (fail-open 清偿, 2026-09-19): ``None`` = 确认不可用（文件不存在）；
    ``Unknown`` = 读取失败（文件在但 pyarrow 缺失/文件损坏，原因随 reason 上浮）。
    """
    # 文件确认不存在 = 确认不可用（非读失败）：显式前置判定，不再靠 FileNotFoundError 兜底。
    if not Path(parquet_path).exists():
        _logger.warning(f"parquet_to_bars: 文件不存在 path={parquet_path}（确认不可用，非读失败）")
        return None
    try:
        import pyarrow.parquet as pq
        from nautilus_trader.model import Bar

        table = pq.read_table(parquet_path)
        bar_type = make_bar_type(instrument.id, period or "1m")
        _convert_ts = _ts_label_needs_convert(ts_label)
        bars = []
        # LOW-05 修复 (2026-07-16): parquet 无 ts_event 列时, 原逻辑 ts=0 会被
        # start_ts 时间裁剪静默丢弃全部行 (回测无数据却无显式提示). 改为显式 warning
        # 并返回 [], 由 load_data 回退合成数据.
        ts_col = next((c for c in table.column_names if c.lower() == "ts_event"), None)
        if ts_col is None:
            _logger.warning(
                "parquet_to_bars: parquet 无 ts_event 列, 所有行 ts=0 将被 start_ts "
                f"过滤丢弃, 回退合成数据 path={parquet_path}"
            )
            return []

        # LOW-03 修复 (2026-07-16): 改用 table.to_pylist() 一次性转 list[dict],
        # 替代逐行 {c: table.column(c)[i].as_py()} 的 O(n×m) 构造.
        for row in table.to_pylist():
            ts = int(row[ts_col])
            # H-01: 时间范围裁剪 (纳秒)
            if start_ts is not None and ts < start_ts:
                continue
            if end_ts is not None and ts > end_ts:
                continue
            # BUG-XTC-401 方案二: 复权比率仍按原始 open 标签查事件表,
            # 仅 Bar 时间戳换算为 close 标签.
            bar_ts = _bar_close_ts_ns(ts, bar_type) if _convert_ts else ts
            if adjust_events:
                ratio = _adjust_ratio_at(adjust_events, ts)
                bars.append(
                    Bar(
                        bar_type=bar_type,
                        open=_adjusted_price(instrument, float(row.get("open", 0)), ratio),
                        high=_adjusted_price(instrument, float(row.get("high", 0)), ratio),
                        low=_adjusted_price(instrument, float(row.get("low", 0)), ratio),
                        close=_adjusted_price(instrument, float(row.get("close", 0)), ratio),
                        volume=_adjusted_volume(instrument, row.get("volume", 0), ratio),
                        ts_event=bar_ts,
                        ts_init=bar_ts,
                    )
                )
            else:
                bars.append(
                    Bar(
                        bar_type=bar_type,
                        open=instrument.make_price(float(row.get("open", 0))),
                        high=instrument.make_price(float(row.get("high", 0))),
                        low=instrument.make_price(float(row.get("low", 0))),
                        close=instrument.make_price(float(row.get("close", 0))),
                        # D2 精度面修复 (2026-08-05): 同 csv_to_bars, parquet float
                        # 列经 str() 后带小数点 → from_str 产出 precision>0 与
                        # size_precision=0 冲突. 改用 instrument.make_qty.
                        volume=instrument.make_qty(float(row.get("volume", 0) or 0)),
                        ts_event=bar_ts,
                        ts_init=bar_ts,
                    )
                )
        _logger.info(f"Parquet 加载完成 path={parquet_path} rows={len(bars)}")
        return bars
    except ImportError as e:
        # pyarrow 属可选 extra（pyproject `lakehouse` / `e2e`），缺失=确认能力不可用，
        # 但必须与「文件里确实没数据」可区分：返回 Unknown 交 load_data 显式分流。
        _logger.warning("pyarrow 未安装，无法加载 Parquet 数据")
        return Unknown(f"pyarrow 不可用（可选 extra lakehouse/e2e 未安装）: {e}")
    except (OSError, ValueError, TypeError, KeyError, IndexError) as e:
        # 读失败 ≠ 确认无数据（异常类型已收窄到数据/IO 面）。
        _logger.warning(f"Parquet 读取失败 path={parquet_path}: {e}", exc_info=True)
        return Unknown(f"Parquet 读取失败 path={parquet_path}: {e}")


def parquet_to_orderbook_deltas(
    instrument: Any, parquet_path: str, start_ts: int | None = None, end_ts: int | None = None
) -> list[Any] | Unknown | None:
    """V2.9.4: 加载 OrderBookDeltas 数据 (L2/L3 订单簿增量) 用于 NT 回测.

    H-01 修复: 支持 start_ts/end_ts 时间范围裁剪, 避免加载回测区间外数据.

    期望的 Parquet 列 schema (NT 风格):
    - ``action``: int / str — ADD / UPDATE / DELETE / CLEAR
    - ``side``: int / str — BUY / SELL / NO_ORDER_SIDE
    - ``price``: float — 价格
    - ``size``: float — 数量
    - ``order_id``: int — 订单 ID (CLEAR action 时可为 0)
    - ``flags``: int — NT 标志位 (可缺省 0)
    - ``sequence``: int — 序列号 (可缺省 0)
    - ``ts_event``: int — 纳秒时间戳

    失败/缺依赖时返回 None.
    """
    # 文件确认不存在 = 确认不可用（非读失败）：显式前置判定。
    if not Path(parquet_path).exists():
        _logger.warning(
            f"parquet_to_orderbook_deltas: 文件不存在 path={parquet_path}（确认不可用，非读失败）"
        )
        return None
    try:
        import pyarrow.parquet as pq
        from nautilus_trader.model import BookOrder, OrderBookDelta
        from nautilus_trader.model import BookAction, OrderSide

        table = pq.read_table(parquet_path)
        deltas: list[Any] = []
        ts_col = next((c for c in table.column_names if c.lower() == "ts_event"), None)
        # BUG-BT-103 (审计 2026-08-19): 缺 ts_event 列时旧行为 ts=0 —— 会被 H-01
        # start_ts 时间过滤静默清空 (无过滤时 ts=0 直通, 时间戳失真)。LOW-05 口径
        # 此前只盖了 parquet_to_bars, 此处对齐: 显式 WARNING + 返回 [] 交上级回退链。
        if ts_col is None:
            _logger.warning(
                "parquet_to_orderbook_deltas: parquet 无 ts_event 时间列, 所有行 ts=0 "
                f"将被时间过滤丢弃或时间戳失真, 回退上级处理 path={parquet_path}"
            )
            return []

        def _parse_action(v: Any) -> Any:
            if isinstance(v, int):
                # variants() 的元素类型声明为可空；None 不是合法枚举成员，先窄化再建值→成员表。
                by_code: dict[int, Any] = {
                    item.value: item for item in BookAction.variants() if item is not None
                }
                return by_code[v]
            return BookAction.from_str(str(v).upper())

        def _parse_side(v: Any) -> Any:
            if isinstance(v, int):
                by_code: dict[int, Any] = {
                    item.value: item for item in OrderSide.variants() if item is not None
                }
                return by_code[v]
            return OrderSide.from_str(str(v).upper())

        # LOW-03 修复 (2026-07-16): 改用 table.to_pylist() 一次性转 list[dict],
        # 替代逐行 {c: table.column(c)[i].as_py()} 的 O(n×m) 构造.
        for row in table.to_pylist():
            ts = int(row[ts_col]) if ts_col else 0
            # H-01: 时间范围裁剪 (纳秒)
            if start_ts is not None and ts < start_ts:
                continue
            if end_ts is not None and ts > end_ts:
                continue
            action = _parse_action(row.get("action", "ADD"))
            sequence = int(row.get("sequence", 0) or 0)
            if action == BookAction.CLEAR:
                deltas.append(OrderBookDelta.clear(instrument.id, sequence, ts, ts))
                continue
            side = _parse_side(row.get("side", "BUY"))
            price = instrument.make_price(float(row.get("price", 0) or 0))
            # D2 精度面修复 (2026-08-05): 同上, size 改 instrument.make_qty 对齐
            # size_precision, 避免 from_str(float 字符串) 精度冲突.
            size = instrument.make_qty(float(row.get("size", 0) or 0))
            order_id = int(row.get("order_id", 0) or 0)
            flags = int(row.get("flags", 0) or 0)
            book_order = BookOrder(side=side, price=price, size=size, order_id=order_id)
            deltas.append(
                OrderBookDelta(
                    instrument_id=instrument.id,
                    action=action,
                    order=book_order,
                    flags=flags,
                    sequence=sequence,
                    ts_event=ts,
                    ts_init=ts,
                )
            )
        _logger.info(f"Parquet OrderBookDeltas 加载完成 path={parquet_path} rows={len(deltas)}")
        return deltas
    except ImportError as e:
        _logger.warning("pyarrow / nautilus_trader 不可用, OrderBookDeltas 跳过")
        return Unknown(f"pyarrow 不可用（可选 extra lakehouse/e2e 未安装）: {e}")
    except (OSError, ValueError, TypeError, KeyError, IndexError) as e:
        _logger.warning(f"OrderBookDeltas 读取失败 path={parquet_path}: {e}", exc_info=True)
        return Unknown(f"OrderBookDeltas 读取失败 path={parquet_path}: {e}")


def parquet_to_ticks(
    instrument: Any,
    parquet_path: str,
    start_ts: int | None = None,
    end_ts: int | None = None,
    adjust_events: list[tuple[int, float]] | None = None,
) -> list[Any] | Unknown | None:
    """H-01 修复: 支持 start_ts/end_ts 时间范围裁剪, 避免加载回测区间外数据.

    B3: ``adjust_events`` 非空时按复权比例调整 bid/ask 价格与挂单量.

    三态返回 (fail-open 清偿, 2026-09-19): ``None`` = 确认不可用（文件不存在）；
    ``Unknown`` = 读取失败（pyarrow 缺失 / 文件损坏，原因随 reason 上浮）。
    """
    # 文件确认不存在 = 确认不可用（非读失败）：显式前置判定。
    if not Path(parquet_path).exists():
        _logger.warning(f"parquet_to_ticks: 文件不存在 path={parquet_path}（确认不可用，非读失败）")
        return None
    try:
        import pyarrow.parquet as pq
        from nautilus_trader.model import QuoteTick

        table = pq.read_table(parquet_path)
        ticks = []
        # BUG-XTD-303（XTD 一轮）: 录制端（scripts/market_recorder.py）写
        # ``timestamp_ns`` 列，此前只认 ``ts_event`` → ts 恒 0 → H-01 时间过滤
        # 把录制数据全数清空、回测静默掉合成数据。候选列按权威优先级排列。
        ts_col = next(
            (c for c in table.column_names if c.lower() in ("ts_event", "timestamp_ns")),
            None,
        )
        # BUG-BT-103 (审计 2026-08-19): 两候选列均缺失时旧行为 ts=0 静默 ——
        # 会被 H-01 start_ts 时间过滤全数清空 (无过滤时 ts=0 直通, 时间戳失真)。
        # LOW-05 口径此前只盖了 parquet_to_bars, 此处对齐: 显式 WARNING + 返回 []
        # 交 load_data 回退链处理 (BUG-XTD-303 只扩了候选列, 未盖全缺失场景)。
        if ts_col is None:
            _logger.warning(
                "parquet_to_ticks: parquet 无 ts_event/timestamp_ns 时间列, 所有行 "
                f"ts=0 将被时间过滤丢弃或时间戳失真, 回退上级处理 path={parquet_path}"
            )
            return []

        # LOW-03 修复 (2026-07-16): 改用 table.to_pylist() 一次性转 list[dict],
        # 替代逐行 {c: table.column(c)[i].as_py()} 的 O(n×m) 构造.
        for row in table.to_pylist():
            ts = int(row[ts_col]) if ts_col else 0
            # H-01: 时间范围裁剪 (纳秒)
            if start_ts is not None and ts < start_ts:
                continue
            if end_ts is not None and ts > end_ts:
                continue
            if adjust_events:
                ratio = _adjust_ratio_at(adjust_events, ts)
                ticks.append(
                    QuoteTick(
                        instrument_id=instrument.id,
                        bid_price=_adjusted_price(
                            instrument, float(row.get("bid_price", 0)), ratio
                        ),
                        ask_price=_adjusted_price(
                            instrument, float(row.get("ask_price", 0)), ratio
                        ),
                        bid_size=_adjusted_volume(instrument, row.get("bid_size", 0), ratio),
                        ask_size=_adjusted_volume(instrument, row.get("ask_size", 0), ratio),
                        ts_event=ts,
                        ts_init=ts,
                    )
                )
            else:
                ticks.append(
                    QuoteTick(
                        instrument_id=instrument.id,
                        bid_price=instrument.make_price(float(row.get("bid_price", 0))),
                        ask_price=instrument.make_price(float(row.get("ask_price", 0))),
                        # D2 精度面修复 (2026-08-05): 同 csv_to_bars, 挂单量改
                        # instrument.make_qty 对齐 size_precision.
                        bid_size=instrument.make_qty(float(row.get("bid_size", 0) or 0)),
                        ask_size=instrument.make_qty(float(row.get("ask_size", 0) or 0)),
                        ts_event=ts,
                        ts_init=ts,
                    )
                )
        _logger.info(f"Parquet 加载完成 path={parquet_path} rows={len(ticks)}")
        return ticks
    except ImportError as e:
        _logger.warning("pyarrow 未安装，无法加载 Parquet 数据")
        return Unknown(f"pyarrow 不可用（可选 extra lakehouse/e2e 未安装）: {e}")
    except (OSError, ValueError, TypeError, KeyError, IndexError) as e:
        _logger.warning(f"Parquet 读取失败 path={parquet_path}: {e}", exc_info=True)
        return Unknown(f"Parquet 读取失败 path={parquet_path}: {e}")


# ── xtquant 缓存 fallback (P0-4) ────────────────────────────────────────


_NT_VENUE_TO_XT = {
    "XSHG": "SH",
    "XSHE": "SZ",
    "XBJE": "BJ",
    "SH": "SH",
    "SZ": "SZ",
    "BJ": "BJ",
    # BUG-H2-401 (2026-08-17): 历史遗留别名后缀归一化, 防复权因子/行情池查找落空
    "SSE": "SH",
    "SZSE": "SZ",
    "BSE": "BJ",
    "BJE": "BJ",
}


def _nt_id_to_xt_id(nt_id_str: str) -> str:
    """NT instrument id (600000.XSHG) → xtquant id (600000.SH).

    DEPRECATED (回测总装 SPEC D-4/F6, 2026-08-31): 存量自写符号转换 ——
    符号/venue 转换权威 = ``adapters.common.code_resolver``；本函数与其语义互补
    (code_resolver 只路由 .XTQUANT, 本函数做 NT venue → xt 后缀归一化),
    仅供本模块 xtquant 缓存回退路径 (load_data) 使用, 禁止新增依赖。

    xtquant 内部用 .SH/.SZ/.BJ 后缀; NT 默认 venue 是 XSHG/XSHE/XBJE.
    既存 .SH/.SZ/.BJ 直接透传.
    """
    if "." not in nt_id_str:
        return nt_id_str
    code, venue = nt_id_str.rsplit(".", 1)
    xt_venue = _NT_VENUE_TO_XT.get(venue, venue)
    return f"{code}.{xt_venue}"


# ── P1/P0 数据正确性工具 (2026-08-04) ─────────────────────────────

# 覆盖度校验: 首条数据晚于请求起点超过请求区间的 20% 视为头部大面积缺失.
# 交易日历非连续, 阈值按日历日比例粗估即可, 不引入日历依赖.
_COVERAGE_HEAD_GAP_RATIO = 0.20
# 评审意见修复 (2026-08-04, 警告2): 头部缺口超阈值时不再硬丢弃 ——
# 若总条数 ≥ 区间理论条数的 50%, 保留真实数据并追加停牌/未上市警示
# (停牌股区间开头停牌、新股上市日晚于起点都会被旧硬丢弃误杀).
_COVERAGE_SOFT_KEEP_RATIO = 0.50


def check_head_coverage_graded(
    first_ts_ns: int,
    start_ts: int,
    days: int,
    count: int,
    theoretical_count: int,
    label: str,
) -> bool:
    """分级头部覆盖校验 (评审意见修复 2026-08-04, 警告2).

    - 首条时间戳晚于起点 ≤ 20% 区间 → True (覆盖可接受);
    - 晚于 20% 但总条数 ≥ 理论条数 50% → True, 追加「前段无行情
      (可能停牌/未上市)」警示, 保留真实数据;
    - 又少又晚 (<50%) → False, 已记回退警示, 调用方应返回 ``[]``
      交上层走合成回退并打 data_quality 标记.
    """
    if days <= 0 or first_ts_ns <= 0:
        return True
    window_ns = int(days) * _NS_PER_DAY
    gap_ns = int(first_ts_ns) - int(start_ts)
    if gap_ns <= window_ns * _COVERAGE_HEAD_GAP_RATIO:
        return True
    # 头部缺口超阈值: 按总条数占比分级, 避免停牌股/新股被硬丢弃.
    theo = max(1, int(theoretical_count))
    if count >= theo * _COVERAGE_SOFT_KEEP_RATIO:
        _logger.warning(
            f"[backtest] 数据头部覆盖不足但总量可接受 ({label}): 首条晚于起点 "
            f"{gap_ns / _NS_PER_DAY:.1f} 天, 保留 {count}/{theo} 条真实数据"
        )
        # 大白话警示上浮 data_warnings (不含标的标识符, 前端展示约束).
        _data_load_warnings_collector().append(
            "回测区间前段无行情数据 (可能停牌或未上市), 指标仅覆盖有数据区间"
        )
        return True
    gap_days = gap_ns / _NS_PER_DAY
    _logger.warning(
        f"[backtest] 数据头部覆盖不足 ({label}): 首条数据晚于请求起点 "
        f"{gap_days:.1f} 天 (> 请求区间 {days} 天的 "
        f"{_COVERAGE_HEAD_GAP_RATIO:.0%}) 且总量仅 {count}/{theo} 条, "
        "判定头部大面积缺失, 回退上级处理"
    )
    # P0 补充 (2026-08-04): 大白话警示上浮 data_warnings (不含标的标识符).
    _data_load_warnings_collector().append(
        "历史数据起始时间明显晚于回测起点, 头部数据可能缺失, 本次未采用该真实数据源"
    )
    return False


def check_head_coverage(first_ts_ns: int, start_ts: int, days: int, label: str) -> bool:
    """校验数据头部覆盖: 首条时间戳晚于请求起点超过区间 20% 返回 False.

    旧硬丢弃语义 (无总量分级), 仅作向后兼容保留; 数据加载路径一律改用
    ``check_head_coverage_graded`` (评审意见修复 2026-08-04, 警告2).
    """
    return check_head_coverage_graded(first_ts_ns, start_ts, days, 0, 1, label)


# data_quality 来源优先级: synthetic > file > real (多标的取「最差」).
_DATA_ORIGIN_PRIORITY: dict[str, int] = {"real": 0, "file": 1, "synthetic": 2}

# P0 补充 (2026-08-04): 数据加载阶段中文警示累加器 (截断/达上限等).
# 由 drain_data_load_warnings() 抽走汇入 result["data_warnings"].
#
# 任务 #4 修复 (2026-08-04): 旧实现是无锁模块级全局 list, 线程模式
# (MT_BACKTEST_SUBPROCESS=0) 多回测线程并发、以及 asyncio.to_thread 并发
# 数据加载时会张冠李戴 (job A 的警示被 job B 的 drain 抽走) 且存在丢写窗口.
# 改用 ContextVar 按执行上下文局部化:
# - 每个 threading.Thread 启动时自带全新空 context (Python 3.12 语义, 已实测),
#   线程模式下各回测 job 线程首次取用时惰性创建各自独立的收集器, 天然隔离;
# - asyncio.to_thread 会复制当前 context, 每个并发调用进入工作线程时携带的
#   副本里本变量尚未 set (默认 None), 首次取用各自惰性创建独立 list, 互不串扰;
# - 子进程模式单进程单上下文顺序执行, 语义与旧版逐字节一致.
_DATA_LOAD_WARNINGS_VAR: _contextvars.ContextVar[list[str] | None] = _contextvars.ContextVar(
    "_DATA_LOAD_WARNINGS", default=None
)


def _data_load_warnings_collector() -> list[str]:
    """取当前 context 的警示收集器 (default_factory 风格: 无则惰性创建并 set 回去).

    注意: 不得给 ContextVar 直接设置默认 list —— 默认值对象会被所有
    context 共享, 等于退回旧的全局累加缺陷.
    """
    collector = _DATA_LOAD_WARNINGS_VAR.get()
    if collector is None:
        collector = []
        _DATA_LOAD_WARNINGS_VAR.set(collector)
    return collector


def worst_data_origin(origins: list[str] | None) -> str:
    """多 instrument 来源汇总: 任一 synthetic → synthetic; 否则任一 file → file; 否则 real."""
    worst = "real"
    for o in origins or []:
        if _DATA_ORIGIN_PRIORITY.get(o, 0) > _DATA_ORIGIN_PRIORITY.get(worst, 0):
            worst = o if o in _DATA_ORIGIN_PRIORITY else worst
    return worst


def summarize_data_quality(origins: list[str] | None, warnings: list[str] | None) -> dict:
    """组装结果 dict 的 ``data_quality`` 字段 (runner 与 worker 双侧共用,
    避免双实现漂移).

    Returns:
        ``{"origin": "real"|"file"|"synthetic", "warnings": [...]}``
    """
    return {
        "origin": worst_data_origin(origins),
        "warnings": [str(w) for w in (warnings or [])],
    }


def drain_data_load_warnings() -> list[str]:
    """P0 补充 (2026-08-04): 取走并清空数据加载阶段的中文警示.

    ``try_load_bars/ticks_from_xtquant_cache`` 在发生截断/达上限时把
    用户可读警示追加进累加器; runner/worker 在每次调用后用本函数抽走,
    汇入 ``result["data_warnings"]`` 持久化, 前端据此展示警示条.

    任务 #4 (2026-08-04): 收集器按 contextvars 局部化, 本函数只读写
    当前执行上下文自己的收集器, 签名与返回语义保持不变.
    实现上用「取走后 set 一个全新空 list」而非原地 clear:
    context 副本 (copy_context / asyncio.to_thread) 是浅拷贝, 若父上下文
    已 set 过 list, 副本会短暂共享同一对象; drain 换新对象即可在副本内
    立即脱钩 (runner/worker 加载循环前均有 drain 清场, 先于任何 append).
    """
    collector = _data_load_warnings_collector()
    out = list(collector)
    _DATA_LOAD_WARNINGS_VAR.set([])
    return out


def try_load_bars_from_xtquant_cache(
    instrument: Any,
    start_ts: int,
    days: int,
    *,
    period: str = "1d",
    fq: str = "none",
    bar_type: Any = None,
) -> list[Any]:
    """P0-4 修复 (2026-07-20): 从 xtquant 本地缓存取真实历史 K 线, 转 NT Bar 列表.

    用途: ``backtest_runner`` 在 ``data_source=None`` 时, 先尝试本函数从 xtquant
    缓存取真实数据; 失败 (无 xtquant / 无缓存 / 解析失败) 才显式
    ``load_data(..., allow_synthetic=True)`` opt-in 合成数据.

    2026-08-04 datadir 改造:
    - ``get_kline_bars_via_xtdata`` 已改为「本地 datadir 优先 + 缺失区间
      download_history_data 实时回补」, 分钟级/日线均可取真实数据;
    - ``fq`` 透传复权口径（与 job.adjust_mode 对齐）;
    - ``bar_type`` 显式传入时直接使用（与策略订阅的 BarType 同源）,
      缺省按 ``period`` 推导, 避免「日线装 1-MINUTE」语义漂移.

    Args:
        instrument: NT Equity 对象 (用 instrument.id / instrument.make_price)
        start_ts: 起始纳秒时间戳
        days: 回测天数
        period: xtquant K 线周期, 默认 ``1d`` (日线). 也可 ``1m``/``5m``/``15m``/``30m``/``60m``.
        fq: 复权类型 ``none``/``front``/``back``.
        bar_type: 可选 NT BarType; None 时按 period 推导.

    Returns:
        NT Bar 列表 (按时间升序); 任何失败路径返回 ``[]`` (调用方在 fallback 链里串接).
    """
    if not _NAUTILUS_AVAILABLE:
        _logger.debug("[P0-4] nautilus_trader 不可用, xtquant 缓存 fallback 跳过")
        return []
    # 加载期依赖导入 (2026-09-19 fail-open 清偿): ``xtdata_history`` 是本仓一方适配层
    # (内部自带 xtquant SDK 探测, 见 adapters/xtquant/__init__._check_xtquant), nautilus
    # 也已由 _NAUTILUS_AVAILABLE 探过 —— 此处的 ImportError 只可能来自部署残缺/打包缺文件/
    # 包内代码缺陷, 不是「本机没有真实行情通道」。旧实现吞成 ``[]``, 会让「环境坏了」与
    # 「确认无数据」同形 → 静默降级合成数据回测。故删除该 handler, 让 ImportError 上抛。
    from my_trader_pkg.adapters.xtquant.xtdata_history import get_kline_bars_via_xtdata
    from nautilus_trader.model import Bar

    nt_id_str = str(getattr(instrument, "id", "") or "")
    if not nt_id_str:
        _logger.debug("[P0-4] instrument.id 为空, xtquant 缓存 fallback 跳过")
        return []
    xt_id = _nt_id_to_xt_id(nt_id_str)

    # start_ts (纳秒) → YYYYMMDD; end = start + days
    from datetime import UTC, datetime

    start_dt = datetime.fromtimestamp(start_ts / 1e9, tz=UTC) if start_ts > 0 else datetime.now(UTC)
    end_dt = datetime.fromtimestamp((start_ts + days * 86_400_000_000_000) / 1e9, tz=UTC)
    start_date = start_dt.strftime("%Y-%m-%d")
    end_date = end_dt.strftime("%Y-%m-%d")

    # limit: 天数 × 每日 bar 数 (日线=1, 分钟线=240); 留 2x 余量防边界
    limit = max(1, days * _BARS_PER_DAY.get(period, 1) * 2)

    raw_bars = get_kline_bars_via_xtdata(
        xt_id,
        period,
        start_date=start_date,
        end_date=end_date,
        limit=limit,
        fq=fq,
        fill_data=False,  # XA-G5-04/ED-D03: 回测禁停牌假 bar（K 线画图侧仍默认 True）
    )
    # P0 补充 (2026-08-04): 修复1 尾部截断信号上浮 — 底层只打日志,
    # 调用方以「柱数达有效上限」判定截断, 写入 data_warnings 警示链.
    try:
        from my_trader_pkg.env_utils import env_int as _env_int_bars

        _max_bars_cap_env = _env_int_bars("MT_BACKTEST_MAX_BARS", 200_000)
    except ImportError:  # pragma: no mutate
        import os as _os_bars

        try:
            _max_bars_cap_env = int(_os_bars.environ.get("MT_BACKTEST_MAX_BARS", "") or 200_000)
        except (TypeError, ValueError):
            _max_bars_cap_env = 200_000
    # 提示4 修复 (评审 2026-08-04): env 上限钳制下限, 防负值产生恒真假警示.
    _max_bars_cap_env = max(1, _max_bars_cap_env)
    effective_cap = min(limit, _max_bars_cap_env)
    # 警告1 修复 (评审 2026-08-04): 记录截断标志 —— 达上限时保留尾部真实
    # 数据并跳过覆盖度校验, 避免「截断丢头部」与「头部覆盖度校验」互相打架
    # (超长区间整体降级合成数据 + 两条矛盾警示).
    bars_truncated = bool(raw_bars) and len(raw_bars) >= effective_cap
    if bars_truncated:
        # P0 补充 (2026-08-04): 大白话警示, 不含标的标识符 (前端展示约束).
        _data_load_warnings_collector().append(
            "K 线数据量已达回测上限, 可能发生截断, 建议缩短回测区间或改用更长周期"
        )
    if not raw_bars:
        _logger.info(
            f"[P0-4] xtquant 缓存无可用数据 (instrument={xt_id}, period={period}, "
            f"start={start_date}, end={end_date}); 将显式 opt-in 合成数据"
        )
        return []

    resolved_bar_type = bar_type if bar_type is not None else make_bar_type(instrument.id, period)
    bars: list[Any] = []
    for rb in raw_bars:
        t_ms = int(rb.get("t", 0))
        if t_ms <= 0:
            continue
        # BUG-XTC-401 方案二 (2026-08-19): xtdata t 字段恒为桶起点 open 标签
        # (xtdata_history 模块头口径), 进入 NT 决策层前换算为 close 标签,
        # 与实盘 NT INTERNAL 聚合 (time_bars_timestamp_on_close 默认 True) 对齐.
        ts_ns = _bar_close_ts_ns(t_ms * 1_000_000, resolved_bar_type)  # ms → ns + open→close
        o = float(rb.get("o", 0.0))
        h = float(rb.get("h", 0.0))
        low = float(rb.get("l", 0.0))
        c = float(rb.get("c", 0.0))
        v = float(rb.get("v", 0.0))
        if o <= 0 or h <= 0 or low <= 0 or c <= 0:
            continue
        try:
            bars.append(
                Bar(
                    bar_type=resolved_bar_type,
                    open=instrument.make_price(o),
                    high=instrument.make_price(h),
                    low=instrument.make_price(low),
                    close=instrument.make_price(c),
                    # R-BT-02 修复 (2026-07-26): volume 用 instrument.make_qty 对齐
                    # size_precision —— 旧实现 Quantity.from_str(str(v)) 对小数成交量
                    # (如 30261.0) 产出 precision=1，与 A股 instrument size_precision=0
                    # 冲突, engine.add_data 校验抛 RuntimeError 致回测失败。
                    volume=instrument.make_qty(v),
                    ts_event=ts_ns,
                    ts_init=ts_ns,
                )
            )
        except Exception as e:
            _logger.debug(f"[P0-4] Bar 构造失败 (t={t_ms}): {e}")
            continue

    # P1 修复 (2026-08-04): 覆盖度校验 — 首条数据晚于请求起点超过区间 20%
    # 视为头部大面积缺失, 返回 [] 交上层走合成回退并打 data_quality 标记.
    # 警告1 修复 (评审 2026-08-04): 上限截断时保留尾部真实数据, 跳过校验;
    # 警告2 修复: 分级判定 —— 总量 ≥ 理论柱数 50% 时保留并追加停牌警示.
    if bars and not bars_truncated:
        theoretical_bars = max(1, int(days) * _BARS_PER_DAY.get(period, 1))
        if not check_head_coverage_graded(
            int(bars[0].ts_event),
            start_ts,
            days,
            len(bars),
            theoretical_bars,
            f"bar {xt_id}",
        ):
            return []

    _logger.info(
        f"[P0-4] xtquant 缓存 fallback 加载 {len(bars)} 条真实 bar "
        f"(instrument={xt_id}, period={period}, fq={fq}, start={start_date}, end={end_date})"
    )
    return bars


def try_load_ticks_from_xtquant_cache(instrument: Any, start_ts: int, days: int) -> list[Any]:
    """从 xtquant 本地缓存/实时回补取真实历史 tick, 转 NT QuoteTick 列表.

    2026-08-04 datadir 改造新增: ``backtest_runner`` 在 ``data_source=None`` 且
    ``data_type=tick`` 时先尝试本函数; 失败才显式 opt-in 合成 tick.

    盘口映射: xt tick 的 bidPrice/askPrice 非有限或 <=0 时退回 lastPrice
    （零价差报价）; bidVol/askVol 非有限或 <=0 退回 100 股兜底.

    Returns:
        NT QuoteTick 列表 (按时间升序); 任何失败路径返回 ``[]``.
    """
    if not _NAUTILUS_AVAILABLE:
        _logger.debug("[bt-tick] nautilus_trader 不可用, xtquant tick fallback 跳过")
        return []
    # 同 try_load_bars_from_xtquant_cache (2026-09-19): 一方适配层 + 已探过的 nautilus,
    # 此处 ImportError = 部署/代码缺陷, 不吞成「确认无数据」(否则静默降级合成回测)。
    from my_trader_pkg.adapters.xtquant.xtdata_history import get_tick_data_via_xtdata
    from nautilus_trader.model import QuoteTick

    nt_id_str = str(getattr(instrument, "id", "") or "")
    if not nt_id_str:
        return []
    xt_id = _nt_id_to_xt_id(nt_id_str)

    from datetime import UTC, datetime

    start_dt = datetime.fromtimestamp(start_ts / 1e9, tz=UTC) if start_ts > 0 else datetime.now(UTC)
    end_dt = datetime.fromtimestamp((start_ts + days * 86_400_000_000_000) / 1e9, tz=UTC)
    start_date = start_dt.strftime("%Y-%m-%d")
    end_date = end_dt.strftime("%Y-%m-%d")

    # P0 修复 (2026-08-04): 旧实现不传 limit → xtdata 全量读入爆内存.
    # 现按 days × 每日 tick 估算值 (20000) 显式传 limit, 并受
    # MT_BACKTEST_MAX_TICKS (默认 5_000_000) 总量防护; 超限时 warning
    # 提示缩短回测区间.
    try:
        from my_trader_pkg.env_utils import env_int

        max_ticks = env_int("MT_BACKTEST_MAX_TICKS", 5_000_000)
    except ImportError:  # pragma: no mutate
        import os as _os

        try:
            max_ticks = int(_os.environ.get("MT_BACKTEST_MAX_TICKS", "") or 5_000_000)
        except (TypeError, ValueError):
            max_ticks = 5_000_000
    # 提示4 修复 (评审 2026-08-04): env 上限钳制下限, 防负值产生恒真假警示.
    max_ticks = max(1, max_ticks)
    est_ticks = max(1, int(days)) * 20_000
    limit = max(1, min(est_ticks, max_ticks))
    if est_ticks > max_ticks:
        _logger.warning(
            f"[bt-tick] 请求区间估算 tick 数 {est_ticks} 超过 MT_BACKTEST_MAX_TICKS="
            f"{max_ticks}, 已按上限截断 (instrument={xt_id}); 请缩短回测区间以获得完整数据"
        )
        # P0 补充 (2026-08-04): 同步上浮至 data_warnings (大白话, 不含标识符).
        _data_load_warnings_collector().append(
            "tick 数据量超过回测上限, 已按上限截断, 请缩短回测区间以获得完整数据"
        )

    raw = get_tick_data_via_xtdata(xt_id, start_date=start_date, end_date=end_date, limit=limit)
    if not raw:
        _logger.info(
            f"[bt-tick] xtquant 无可用 tick 数据 (instrument={xt_id}, "
            f"start={start_date}, end={end_date}); 将显式 opt-in 合成数据"
        )
        return []

    ticks: list[Any] = []
    for r in raw:
        t_ms = int(r.get("t", 0))
        if t_ms <= 0:
            continue
        ts_ns = t_ms * 1_000_000
        bid = float(r.get("bid", 0.0))
        ask = float(r.get("ask", 0.0))
        if bid <= 0 or ask <= 0:
            continue
        bid_vol = float(r.get("bid_vol", 0.0))
        ask_vol = float(r.get("ask_vol", 0.0))
        try:
            ticks.append(
                QuoteTick(
                    instrument_id=instrument.id,
                    bid_price=instrument.make_price(bid),
                    ask_price=instrument.make_price(ask),
                    bid_size=instrument.make_qty(
                        max(1.0, float(int(bid_vol))) if bid_vol > 0 else 100.0
                    ),
                    ask_size=instrument.make_qty(
                        max(1.0, float(int(ask_vol))) if ask_vol > 0 else 100.0
                    ),
                    ts_event=ts_ns,
                    ts_init=ts_ns,
                )
            )
        except Exception as e:
            _logger.debug(f"[bt-tick] QuoteTick 构造失败 (t={t_ms}): {e}")
            continue

    # P1 修复 (2026-08-04): 覆盖度校验 (同 bar 路径, 阈值按日历日比例粗估).
    # 警告1 修复 (评审 2026-08-04): 上限截断时保留尾部真实数据, 跳过校验;
    # 警告2 修复: 分级判定 —— 总量 ≥ 理论 tick 数 (days×20000) 50% 时保留.
    if ticks and est_ticks <= max_ticks:
        theoretical_ticks = max(1, int(days)) * 20_000
        if not check_head_coverage_graded(
            int(ticks[0].ts_event),
            start_ts,
            days,
            len(ticks),
            theoretical_ticks,
            f"tick {xt_id}",
        ):
            return []

    _logger.info(
        f"[bt-tick] xtquant fallback 加载 {len(ticks)} 条真实 tick "
        f"(instrument={xt_id}, start={start_date}, end={end_date})"
    )
    return ticks


# NT ParquetDataCatalog 目录形态（1.231 write_data 实证）：
#   <root>/data/quote_tick/<instrument_id>/*.parquet
#   <root>/data/bar/<bar_type>/*.parquet
#   <root>/data/order_book_deltas/<instrument_id>/*.parquet
# 认目录、不认新环境变量，避免 env_bypass 棘轮回升。
_NT_CATALOG_DATA_KINDS = ("quote_tick", "bar", "trade_tick", "order_book_deltas")


def _nt_catalog_root(path: Path) -> Path | None:
    """若 ``path`` 是 NT catalog 根（含 data/<kind>/）或 data/ 本身，返回 catalog 根。"""
    if not path.is_dir():
        return None
    data = path / "data"
    if data.is_dir() and any((data / name).is_dir() for name in _NT_CATALOG_DATA_KINDS):
        return path
    if path.name == "data" and any((path / name).is_dir() for name in _NT_CATALOG_DATA_KINDS):
        return path.parent
    return None


def _note_data_read_failure(what: str, unknown: Unknown) -> None:
    """读失败显式分流: 三态 ``Unknown`` → 日志 + ``data_warnings``（随结果上浮）。

    fail-open 清偿 (2026-09-19): 「确认无数据」与「读取失败」此前同形, 降级动作
    只写日志、不进结果 —— 前端只看到一排好看的数字。此处把失败原因推入
    ``data_warnings``（``data_quality.warnings``），降级不再是隐形的；
    降级方向仍由 ``load_data`` 的既有链决定（``allow_synthetic`` 门控不变）。
    文案大白话且不含标的标识符（前端展示约束）。
    """
    _logger.warning("[backtest] %s 读取失败，按降级链继续: %s", what, unknown.reason)
    _data_load_warnings_collector().append(f"{what}读取失败，已按降级链继续（详见运行日志）")


def _load_from_nt_catalog(
    instrument: Any,
    data_type: str,
    catalog_root: Path,
    start_ts: int,
    end_ts: int,
    *,
    adjust_events: list[tuple[int, float]] | None = None,
    bar_period: str | None = None,
) -> list[Any] | Unknown:
    """catalog 目录只走 ``ParquetDataCatalog``（双读已关，不再回退 ``parquet_to_*``）。

    ``parquet_to_*`` 仍留给 hive / 单文件 wire。三态返回（fail-open 清偿
    2026-09-19）：

    - ``[]``  = **确认无数据**：目录不存在（前置判定）/ 查询成功但零行；
    - ``Unknown(reason)`` = **读取失败**：目录存在但查询炸了（schema 不匹配 /
      文件损坏 / NT 后端报错）。由 ``load_data`` 显式分流：留痕 +
      ``data_quality.warnings``，再返回 ``[]``（双读已关，禁止掉合成数据）。

    旧实现把读失败吞成 ``[]``，与「确认无数据」同形 —— 用户只看到空回测，
    无从知道是「真没数据」还是「数据坏了」。
    """
    # SB9-F2: 复权事件在本路径无叠加实现, 但调用方已按 adjust_mode 打了「复权
    # 取价生效」日志 —— 静默丢弃会造成「日志宣称复权、数据未复权」的口径分裂。
    # 诚实留痕: 传入复权意图时明确告警本路径不叠加。
    if adjust_events:
        _logger.warning(
            "NT catalog 数据源不叠加复权事件(%d 条被忽略, 价格含除权跳变); "
            "复权需求请改用 CSV/Parquet 数据源",
            len(adjust_events),
        )
    del adjust_events, bar_period
    iid = str(
        getattr(getattr(instrument, "id", None), "value", None) or getattr(instrument, "id", "")
    )
    # catalog 目录确认不存在 = 确认不可用（非读失败）：显式前置判定。
    if not Path(catalog_root).exists():
        _logger.warning("NT catalog 根目录不存在 root=%s（确认不可用，非读失败）", catalog_root)
        return []
    try:
        from nautilus_trader.persistence import ParquetDataCatalog

        # rc7 pyi 未声明 query_* / sql 访问器面；运行时对象按 Any 调用（真实 API 由 rc7 实测）。
        cat: Any = ParquetDataCatalog(str(catalog_root))
        rows: list[Any] | None
        if data_type == "tick":
            rows = cat.quote_ticks(instrument_ids=[iid], start=start_ts, end=end_ts)
        elif data_type == "orderbook_deltas":
            rows = cat.order_book_deltas(instrument_ids=[iid], start=start_ts, end=end_ts)
        else:
            rows = cat.bars(instrument_ids=[iid], start=start_ts, end=end_ts)
        return list(rows or [])
    except (OSError, ValueError, TypeError, KeyError, IndexError, RuntimeError) as e:
        # 读失败 ≠ 确认无数据：返回 Unknown（原因上浮），由 load_data 显式分流 ——
        # 旧实现返回 [] 与「catalog 确实为空」同形，双读已关时用户只看到空回测。
        # RuntimeError 必须收：NT parquet 后端的 schema 不匹配 / 查询失败走的
        # 就是它（实测 "Schema error: No field named ts_init"）。收窄后仍再抛的
        # 只剩 AttributeError 这类 API 契约漂移 —— 那才是该炸的信号。
        _logger.warning(
            "NT catalog 读取失败 root=%s data_type=%s: %s；双读已关，不回退 parquet_to_*",
            catalog_root,
            data_type,
            e,
            exc_info=True,
        )
        return Unknown(f"NT catalog 读取失败 root={catalog_root} data_type={data_type}: {e}")


def load_data(
    instrument: Any,
    data_type: str,
    data_source: str | None,
    start_ts: int,
    days: int,
    *,
    adjust_mode: str = "none",
    fill_price_mode: str = "close",
    allow_synthetic: bool = False,
    bar_period: str | None = None,
    origin_out: list[str] | None = None,
    file_ts_label: str = "open",
) -> list[Any]:
    # H-L1 (2026-08-15): origin_out 可选出参 —— 调用方 (backtest_api) 传单元素
    # list, 本函数在返回前写入数据来源 ("real"|"file"|"synthetic"), 供结果标注
    # data_quality.origin (基准生成/退化检测对合成数据设防)。None 时零行为变更。
    # BUG-XTC-401 方案二 (2026-08-19): file_ts_label 声明文件数据源 (CSV/Parquet)
    # 的时间戳口径, 缺省 "open" (本仓生态口径, 构造 Bar 时换算 close 标签);
    # "close" 供已是收盘标签的外部文件 (如 NT catalog 导出) 透传.

    def _set_origin(value: str) -> None:
        # F-001 修复 (审计 2026-08-16): 切片赋值对空 list 亦合法 —— 旧写法
        # ``origin_out[0] = value`` 在调用方传空 list (backtest_api 初始形态)
        # 时抛 IndexError, api 标准化入口 (基准生成/批量回测) 数据加载必崩。
        if origin_out is not None:
            origin_out[:] = [value]

    # H-01 修复: 由 start_ts + days 推导出 end_ts (纳秒), 透传给数据加载函数做时间范围裁剪,
    # 避免加载回测区间外数据导致回测结果失真或性能浪费.
    end_ts = start_ts + int(days) * _NS_PER_DAY

    # B3: 解析复权因子事件表
    # BUG-H2-401 (2026-08-17): 旧实现 ``split(".")[0]+"."+split(".")[-1]`` 对两段
    # id 是恒等式, NT 风格 id (600000.XSHG) 原样传给 historical.load_adjust_factors,
    # 而磁盘布局是 symbol=600000.SH → CSV/Parquet 路径复权因子永远找不到、静默
    # 不复权. 改走 _nt_id_to_xt_id 归一化 (XSHG→SH/XSHE→SZ, .SH/.SZ 透传),
    # 与 xtquant 路径同口径.
    _raw_id = str(getattr(instrument, "id", ""))
    _symbol = _nt_id_to_xt_id(_raw_id)
    adjust_events, _ = _resolve_adjust_events(_symbol, adjust_mode)

    # B2 (2026-07-19): 成交价假设显式化 — fill_price_mode ∈ FILL_PRICE_MODES.
    # 仅作用于 bar 级数据 (csv/parquet/合成 bar): next_open 在数据层平移 OHLC
    # (见 transform_bars_for_fill_mode); close 零拷贝原样返回. tick 级数据
    # (QuoteTick bid/ask 撮合) 不适用本假设, 原样透传. 未知模式 warning + 回退
    # close (与 backtest_runner 侧 adjust_mode 未知值的 graceful 口径一致).
    if fill_price_mode not in FILL_PRICE_MODES:
        _logger.warning(f"[backtest] 未知 fill_price_mode={fill_price_mode!r}, 回退 close")
        fill_price_mode = "close"

    # HXMR .bin 录制/回放链已于 2026-08-18 整体退役（无存量文件, 生产录制走
    # Parquet 链; 详见 channel_boundary.md §四）。replay:// 前缀保留显式报错
    # —— 防止存量 backtest 配置静默回退合成数据（MED-03 当年修的就是静默回退）。
    if data_source and isinstance(data_source, str) and data_source.startswith("replay://"):
        raise ValueError(
            f"replay:// 数据源已退役 (HXMR .bin 录制/回放链删除, 2026-08-18): "
            f"data_source={data_source!r} —— 回测历史数据请改用 Parquet/CSV 数据源"
        )

    if data_source:
        path = Path(data_source)
        if not path.exists():
            _logger.warning(f"数据源不存在 path={data_source}，回退到合成数据")
        else:
            catalog_root = _nt_catalog_root(path)
            if catalog_root is not None:
                # 双读已关：catalog 目录独占官方 API，空/失败不再走 parquet_to_* 或合成。
                catalog_rows = _load_from_nt_catalog(
                    instrument,
                    data_type,
                    catalog_root,
                    start_ts,
                    end_ts,
                    adjust_events=adjust_events,
                    bar_period=bar_period,
                )
                _set_origin("file")
                if is_unknown(catalog_rows):
                    # 读失败 ≠ 确认无数据：显式留痕后按原设计返回空（双读已关，
                    # 该目录不回退 parquet_to_* / 合成 —— 见本函数 docstring）。
                    _note_data_read_failure("NT catalog 数据", catalog_rows)
                    return []
                if not catalog_rows:
                    return []
                if data_type in ("tick", "orderbook_deltas"):
                    return catalog_rows
                return transform_bars_for_fill_mode(catalog_rows, fill_price_mode, instrument)
        if path.exists() and path.suffix == ".csv":
            bars = csv_to_bars(
                instrument,
                str(path),
                start_ts=start_ts,
                end_ts=end_ts,
                adjust_events=adjust_events,
                period=bar_period,
                ts_label=file_ts_label,
            )
            if is_unknown(bars):
                # 读失败 ≠ 确认无数据：显式留痕，再走既有降级链（allow_synthetic 门控不变）。
                _note_data_read_failure("CSV 数据", bars)
            elif bars:
                # B2: bar 级数据按成交价假设变换 (close 零拷贝, next_open 平移 OHLC)
                _set_origin("file")
                return transform_bars_for_fill_mode(bars, fill_price_mode, instrument)
        elif path.exists() and path.suffix == ".parquet":
            # V2.9.4: 新增 orderbook_deltas 数据类型支持 (L2/L3 订单簿增量)
            if data_type == "orderbook_deltas":
                deltas = parquet_to_orderbook_deltas(
                    instrument, str(path), start_ts=start_ts, end_ts=end_ts
                )
                if is_unknown(deltas):
                    _note_data_read_failure("Parquet 订单簿数据", deltas)
                elif deltas:
                    _set_origin("file")
                    return deltas
            elif data_type == "tick":
                ticks = parquet_to_ticks(
                    instrument,
                    str(path),
                    start_ts=start_ts,
                    end_ts=end_ts,
                    adjust_events=adjust_events,
                )
                if is_unknown(ticks):
                    _note_data_read_failure("Parquet tick 数据", ticks)
                elif ticks:
                    _set_origin("file")
                    return ticks
            else:
                bars = parquet_to_bars(
                    instrument,
                    str(path),
                    start_ts=start_ts,
                    end_ts=end_ts,
                    adjust_events=adjust_events,
                    period=bar_period,
                    ts_label=file_ts_label,
                )
                if is_unknown(bars):
                    _note_data_read_failure("Parquet bar 数据", bars)
                elif bars:
                    # B2: bar 级数据按成交价假设变换 (close 零拷贝, next_open 平移 OHLC)
                    _set_origin("file")
                    return transform_bars_for_fill_mode(bars, fill_price_mode, instrument)
    else:
        # V4-C-05 收敛 (2026-05-10): data_source=None 历史上静默走合成数据,
        # 策略评估可能在伪数据上得出失真指标 (sharpe/maxdd 不可信). 加 warning
        # 让运维感知; 单元测试若依赖合成数据可用 logging.disable(logging.WARNING)
        # 抑制噪声.
        _logger.warning(
            "[V4-C-05] data_source=None, 将使用合成数据 (data_type=%s, "
            "instrument=%s, start_ts=%d, days=%d). 策略性能指标 "
            "(sharpe/maxdd/winrate) 仅为算法正确性 sanity check, "
            "不应作为生产策略评估依据.",
            data_type,
            getattr(instrument, "id", instrument),
            start_ts,
            days,
        )

    # P0-4 修复 (2026-07-20): 任何走合成数据的路径 (data_source=None / 路径不存在 /
    # CSV/Parquet 解析为空) 都需要调用方显式 allow_synthetic=True opt-in, 否则 raise.
    # 旧版静默回退合成数据导致用户以为在跑真实回测实则跑合成, metrics (sharpe/maxdd/
    # winrate) 不可信. backtest_runner 应当先尝试 xtquant 缓存 fallback 取真实数据,
    # 失败再显式 allow_synthetic=True; 不应让回测在用户未察觉的情况下跑合成数据.
    if not allow_synthetic:
        _inst_id = getattr(getattr(instrument, "id", None), "value", None) or str(instrument)
        raise ValueError(
            f"P0-4: load_data 拒绝静默回退合成数据 "
            f"(data_source={data_source!r}, data_type={data_type}, "
            f"instrument={_inst_id}, start_ts={start_ts}, days={days}). "
            f"请显式提供有效 data_source (CSV/Parquet 路径, 文件存在且非空), "
            f"或调用方显式传 allow_synthetic=True opt-in 合成数据 "
            f"(仅用于算法 sanity check, metrics 不可信)."
        )

    if data_type == "orderbook_deltas":
        # V2.9.4: 合成 OrderBookDeltas 数据不实用 (订单簿动力学复杂, 假数据
        # 撮合无意义). 用户选 orderbook_deltas 但没提供 data_source 时, 退回
        # 到 QuoteTick 合成数据, 让回测能跑通 (策略需要适配多 data_type)
        _logger.warning(
            "[V2.9.4] orderbook_deltas + 无 data_source: 退回 QuoteTick 合成数据 "
            "(真实 L2 数据需通过 ParquetDataCatalog 提供)"
        )
        _set_origin("synthetic")
        return generate_ticks(instrument, start_ts, days)
    if data_type == "tick":
        _set_origin("synthetic")
        return generate_ticks(instrument, start_ts, days)
    else:
        # B2: 合成 bar 同样按成交价假设变换 (close 零拷贝, next_open 平移 OHLC);
        # P0 (2026-08-04): bar_period 透传使合成 BarType 与策略订阅对齐.
        _set_origin("synthetic")
        return transform_bars_for_fill_mode(
            generate_bars(instrument, start_ts, days, period=bar_period),
            fill_price_mode,
            instrument,
        )


# ── Engine 初始化 ────────────────────────────────────────────────────────


_VALID_OMS_TYPES = {"NETTING", "HEDGING"}
_VALID_ACCOUNT_TYPES = {"CASH", "MARGIN", "BETTING"}
_VALID_BOOK_TYPES = {"L1_MBP", "L2_MBP", "L3_MBO"}
_VALID_CURRENCIES = {"CNY", "USD", "USDT", "HKD", "EUR", "JPY"}


def _normalize_stamp_tax_rate(stamp_tax: float | None) -> float | None:
    """校验印花税率，并把零费率归一为未启用原生税费。"""
    if stamp_tax is None:
        return None
    try:
        stamp_rate = float(stamp_tax)
    except (TypeError, ValueError) as exc:
        raise BacktestConfigRejected(f"stamp_tax 必须为有限数值: {stamp_tax!r}") from exc
    if not _math.isfinite(stamp_rate) or not 0.0 <= stamp_rate <= 1.0:
        raise BacktestConfigRejected(f"stamp_tax 必须位于 [0, 1]: {stamp_tax!r}")
    return stamp_rate or None


def _commission_fee_model(
    commission_rate: float | None,
    currency: Any,
    stamp_tax: float | None = None,
) -> Any:
    """构造 NT 费用模型；A 股印花税只计入卖出成交的 NT commission。"""
    from nautilus_trader.execution import FeeModel, FixedFeeModel, MakerTakerFeeModel
    from nautilus_trader.model import Money, OrderSide

    try:
        rate = float(commission_rate or 0.0)
    except (TypeError, ValueError):
        rate = 0.0
    base_model: Any
    if not _math.isfinite(rate) or rate <= 0.0:
        base_model = FixedFeeModel(commission=Money(0, currency))
    else:
        decimal_rate = Decimal(str(rate))
        base_model = MakerTakerFeeModel(maker_rate=decimal_rate, taker_rate=decimal_rate)

    stamp_rate = _normalize_stamp_tax_rate(stamp_tax)
    if stamp_rate is None:
        return base_model

    class AShareStampDutyFeeModel(FeeModel):
        """组合既有佣金模型与卖出印花税，账户现金由 NT 统一扣减。"""

        def __init__(self, base: Any, rate: Decimal) -> None:
            self._base = base
            self._rate = rate

        def _with_stamp_duty(
            self,
            base_commission: Any,
            order: Any,
            fill_quantity: Any,
            fill_px: Any,
            instrument: Any,
        ) -> Any:
            total = base_commission.as_decimal()
            if order.side == OrderSide.SELL:
                total += fill_quantity.as_decimal() * fill_px.as_decimal() * self._rate
            return Money(total, instrument.quote_currency)

        def get_commission(
            self,
            order: Any,
            fill_quantity: Any,
            fill_px: Any,
            instrument: Any,
        ) -> Any:
            base_commission = self._base.get_commission(order, fill_quantity, fill_px, instrument)
            return self._with_stamp_duty(base_commission, order, fill_quantity, fill_px, instrument)

        def get_commission_with_context(
            self,
            order: Any,
            fill_quantity: Any,
            fill_px: Any,
            instrument: Any,
            _underlying_px: Any = None,
        ) -> Any:
            base_commission = self._base.get_commission_with_context(
                order,
                fill_quantity,
                fill_px,
                instrument,
                _underlying_px=_underlying_px,
            )
            return self._with_stamp_duty(base_commission, order, fill_quantity, fill_px, instrument)

    return AShareStampDutyFeeModel(base_model, Decimal(str(stamp_rate)))


def _cache_accounts(engine: Any) -> list[Any]:
    """rc7: ``Cache.accounts()`` 已删除（无枚举等价）；按引擎 venue 逐个 ``account_for_venue`` 取账户对象。

    调用点均为 ``engine.run()`` 之后（账户已注册），逐 venue 枚举与旧 ``accounts()`` 语义等价：
    每个 venue 恰好一个账户（NETTING/CASH 口径），顺序按 ``list_venues()`` 稳定。
    """
    cache = engine.cache
    accounts: list[Any] = []
    for venue in engine.list_venues():
        account = cache.account_for_venue(venue)
        if account is not None:
            accounts.append(account)
    return accounts


def _resolve_currency(code: str) -> Any:
    """V2.8: 由代码字符串解析 NT Currency 对象, 不支持时回退到 CNY."""
    from nautilus_trader.model import Currency

    code = (code or "CNY").upper()
    if code not in _VALID_CURRENCIES:
        _logger.warning("[backtest] 未识别的 base_currency=%s, 回退到 CNY", code)
        code = "CNY"
    return Currency.from_str(code)


def make_fill_model(fill_cfg: dict | None) -> Any | Unknown:
    """V2.8: 由 dict 配置构造 NautilusTrader FillModel.

    支持字段:
    - ``prob_fill_on_limit``: 限价单成交概率 [0,1], 默认 1.0
    - ``prob_slippage``: 滑点发生概率 [0,1], 默认 0.0
    - ``random_seed``: 随机数种子, 用于复现, 默认 None

    返回三态 (fail-open 清偿, 2026-09-19):
    - FillModel  : 构造成功
    - ``None``   : **未配置** —— ``fill_cfg`` 为 None/空 dict（显式走 NT 默认行为）
    - ``Unknown``: **配置了但构造失败**（值非法 / 缺字段）—— 旧实现把这一态也返
      ``None``，与「未配置」同形，用户配的滑点/成交概率被静默丢弃、回测退回 NT 默认
      （结果偏乐观）。消费方必须 ``is_unknown`` 分流，禁止当「未配置」用。

    可复现守卫: 当 ``prob_slippage>0`` 但未显式给定 ``random_seed`` 时, NT FillModel 会用
    未种子的 RNG —— 同策略同数据两次回测的成交价/净值/Sharpe 会漂移, 动摇"用回测验证
    策略再上真金"的根基。此处注入确定性默认种子 (``_DEFAULT_FILL_RANDOM_SEED``) 并告警,
    既保证默认可复现, 又提示调用方显式设置 ``random_seed`` 并用多个种子做稳健性检验。
    ``random_seed=0`` 视为合法显式种子(不触发注入)。
    """
    if not fill_cfg:
        return None
    if not _NAUTILUS_AVAILABLE:
        # 确认能力缺失(非读失败, 也非配置非法): 显式走 NT 默认行为 —— 前置判定,
        # 不再与「配置非法」共用同一个 except 分支。
        _logger.warning("[backtest] nautilus_trader 不可用, fill_model 配置不生效(走 NT 默认)")
        return None
    try:
        from nautilus_trader.execution import FillModel
        from nautilus_trader.execution import LimitOrderPartialFillModel

        prob_slippage = float(fill_cfg.get("prob_slippage", 0.0))
        prob_fill_on_limit = float(fill_cfg.get("prob_fill_on_limit", 1.0))
        random_seed = fill_cfg.get("random_seed")
        # rc7 LOPFM 越界概率抛 RuntimeError；这里显式前置校验，避免「非法配置被
        # 当成无随机源 → 静默退回默认撮合」的二次静默丢失（fail-closed 到 Unknown）。
        if not 0.0 <= prob_fill_on_limit <= 1.0:
            return Unknown(
                f"fill_model.prob_fill_on_limit 越界({prob_fill_on_limit})，合法区间 [0, 1]"
            )
        if not 0.0 <= prob_slippage <= 1.0:
            return Unknown(f"fill_model.prob_slippage 越界({prob_slippage})，合法区间 [0, 1]")
        # SB9-F1: 限价成交概率(<1)同样走随机判定(prob_fill_on_limit 或滑点任一
        # 随机即需种子) —— 旧守卫只覆盖 prob_slippage>0, 限价随机场景两次回测
        # 成交/净值/Sharpe 漂移。
        if (prob_slippage > 0 or prob_fill_on_limit < 1.0) and random_seed is None:
            random_seed = _DEFAULT_FILL_RANDOM_SEED
            _logger.warning(
                "[backtest] fill_model prob_slippage=%.4f/prob_fill_on_limit=%.4f 含随机"
                "但未设 random_seed, 已注入默认确定性种子 %d 以保证回测可复现; 建议显式"
                "设置 random_seed 并用多个种子做稳健性检验。",
                prob_slippage,
                prob_fill_on_limit,
                _DEFAULT_FILL_RANDOM_SEED,
            )
        # rc7 实测（gate venv 2.0.0rc7）：`FillModel.__new__(*_args, **_kwargs)`
        # 静默吞掉全部 kwargs —— `FillModel(prob_slippage=1.0)` 与 `FillModel()`
        # 逐位等价（is_slipped() 恒 False、回测成交价不变）。rc7 参数真正可见的
        # 构造器是 `LimitOrderPartialFillModel(prob_fill_on_limit, prob_slippage,
        # random_seed)`（同环境真回测实测：prob_slippage=1.0 时成交价从 10.00
        # 变为 10.0195；非法值抛 RuntimeError）。
        stochastic = prob_slippage > 0 or prob_fill_on_limit < 1.0
        if not stochastic:
            # 无随机源：保持 NT 默认撮合（不得改用 LOPFM —— 其基线撮合语义不同，
            # 实测会把无滑点成交价从 10.00 改成 10.0095）。
            return FillModel()
        try:
            model = LimitOrderPartialFillModel(
                prob_fill_on_limit=prob_fill_on_limit,
                prob_slippage=prob_slippage,
                random_seed=random_seed,
            )
        except (TypeError, ValueError, RuntimeError) as e:
            _logger.warning("[backtest] FillModel 配置非法 cfg=%s err=%s", fill_cfg, e)
            return Unknown(f"fill_model 配置非法, rc7 拒绝构造: {e}")
        _logger.warning(
            "[backtest] rc7 FillModel 已无参数绑定（kwargs 被静默忽略）；已按真实路径改用"
            " rc7 可配置撮合模型 LimitOrderPartialFillModel(prob_fill_on_limit=%r, "
            "prob_slippage=%r, random_seed=%r)。注意语义差异：该模型为 NT 官方"
            "「限价单部分成交」模型（best 价最多 5 手、其余劣一档），与 1.231 "
            "FillModel 随机滑点模型非逐位等价，回测口径变化须在对比报告注明。",
            prob_fill_on_limit,
            prob_slippage,
            random_seed,
        )
        return model
    except (TypeError, ValueError) as e:
        # 配置非法 ≠ 未配置: 返回三态 Unknown（原因上浮），由装配方显式拒用 ——
        # 静默退回 NT 默认会让用户配的滑点/成交概率凭空消失（回测结果偏乐观）。
        _logger.warning("[backtest] FillModel 配置非法 cfg=%s err=%s", fill_cfg, e)
        return Unknown(f"fill_model 配置非法, NT 拒绝构造: {e}")


def make_latency_model(latency_cfg: dict | None) -> Any | Unknown:
    """V2.8: 由 dict 配置构造 NautilusTrader LatencyModel.

    支持字段(单位均为纳秒, 但接受毫秒键名为友好别名):
    - ``base_latency_nanos`` / ``base_latency_ms``: 基础延迟, 默认 1_000_000_000 ns (1 ms)
    - ``insert_latency_nanos`` / ``insert_latency_ms``: 下单额外延迟
    - ``update_latency_nanos`` / ``update_latency_ms``: 改单额外延迟
    - ``cancel_latency_nanos`` / ``cancel_latency_ms``: 撤单额外延迟

    返回三态 (fail-open 清偿, 2026-09-19): ``None`` = 未配置（走 NT 默认延迟）;
    ``Unknown`` = 配置了但构造失败（值非法）—— 消费方必须 ``is_unknown`` 分流,
    禁止当「未配置」用（那会把用户配的延迟静默抹平）。
    """
    if not latency_cfg:
        return None
    if not _NAUTILUS_AVAILABLE:
        # 确认能力缺失(非配置非法): 显式前置判定, 不与被吞的构造异常同形。
        _logger.warning("[backtest] nautilus_trader 不可用, latency_model 配置不生效")
        return None
    try:
        from nautilus_trader.execution import StaticLatencyModel as LatencyModel

        def _ns(key_ns: str, key_ms: str, default: int) -> int:
            if key_ns in latency_cfg:
                return int(latency_cfg[key_ns])
            if key_ms in latency_cfg:
                return int(float(latency_cfg[key_ms]) * 1_000_000)
            return default

        return LatencyModel(
            base_latency_nanos=_ns("base_latency_nanos", "base_latency_ms", 1_000_000),
            insert_latency_nanos=_ns("insert_latency_nanos", "insert_latency_ms", 0),
            update_latency_nanos=_ns("update_latency_nanos", "update_latency_ms", 0),
            cancel_latency_nanos=_ns("cancel_latency_nanos", "cancel_latency_ms", 0),
        )
    except (TypeError, ValueError) as e:
        _logger.warning("[backtest] LatencyModel 配置非法 cfg=%s err=%s", latency_cfg, e)
        return Unknown(f"latency_model 配置非法, NT 拒绝构造: {e}")


def slippage_to_prob_slippage(
    slippage: float, price_ref: float | None, price_increment: float | None
) -> float | None:
    """H-F1 (2026-08-15): venue_config.slippage (价格比例) → NT FillModel.prob_slippage.

    NT FillModel 语义 = 每笔成交滑一个 tick 的伯努利概率; 用户配置语义 = 成交价
    劣化比例。期望成本等价换算: ``p = min(1.0, slippage × price_ref / tick)``
    (NT 表达能力上限 = 每笔 1 tick, 封顶 1.0 为可达最保守值)。

    返回 None 表示不可换算 (缺 ref / tick 非正), 调用方记 WARNING 不生效。
    单一权威源: ``add_venue_and_instrument`` 与 backtest_runner 的数据加载后
    回补路径共用本函数, 禁止各自内联公式。

    ``slippage`` 非数值 (2026-09-19 fail-open 清偿): 属**调用方契约违规**
    (签名声明 ``float``, 两个生产调用点均已 ``float()`` 归一化), 旧实现把它吞成
    None 与「用户确实不要滑点」同形 —— 配置写错会静默变成零滑点回测。现删掉该
    handler, 让 ``float()`` 的 TypeError/ValueError 直接上抛(配置错误必须响)。
    """
    tick = float(price_increment) if price_increment else 0.0
    ref = float(price_ref) if price_ref else 0.0
    if tick <= 0 or ref <= 0:
        return None
    slip = float(slippage)
    # F-002 修复 (审计 2026-08-16): 非有限/非正不生效 —— NaN/Inf 经
    # ``min(1.0, nan)=1.0`` 语义会被静默封顶成每笔 1 tick, 负值经 abs 被静默
    # 翻正, 均造成回测指标无声失真; 此处统一拒绝 (与 api 侧 _opt_friction
    # 的 v>0 口径一致, 补 isfinite)。
    if not _math.isfinite(slip) or slip <= 0:
        return None
    return min(1.0, slip * ref / tick)


def parse_per_venue_slippage(per_venue_configs: dict | None) -> dict[str, float]:
    """F-003 (2026-08-16): 从 per_venue_configs 解析 {venue_str: slippage} (仅正有限值).

    web 白名单已放行 per_venue_configs.slippage (数值域 [0, 0.01]), 此处二次
    过滤防御非 web 调用方的异常输入 (NaN/Inf/负值/非数), 拒绝非有限/非正值。
    非数/不可解析的条目**跳过并留痕**（本函数返回的是「可用子集」，缺项由
    调用方按 venue 冒泡到顶层 slippage）；与 ``slippage_to_prob_slippage``
    的区别在于：后者入参已归一化为 float，故其非数值视为契约违规直接上抛。
    单一权威源: runner / worker 共用。
    """
    out: dict[str, float] = {}
    for venue, cfg in (per_venue_configs or {}).items():
        if not isinstance(cfg, dict) or cfg.get("slippage") is None:
            continue
        try:
            slip = float(cfg["slippage"])
        except (TypeError, ValueError):
            _logger.debug("slippage 配置值 %r 非数值，该 venue 跳过", exc_info=True)
            continue
        if _math.isfinite(slip) and slip > 0:
            out[str(venue).upper()] = slip
    return out


def infer_price_ref(data: list) -> float | None:
    """H-F1 (2026-08-15): 从已加载数据推断 slippage 换算参考价.

    bar → 首根 close; tick → 首个 bid/ask 中价; 空/不可解析 → None。
    单一权威源: runner / worker / api 三条装配路径共用, 禁止各自内联。

    fail-open 清偿 (2026-09-19, 分支语义修正)
    ----------------------------------------
    旧实现按**属性是否存在**分派(``if close is not None:``), 与上面声明的
    「bar → close; tick → bid/ask」**按数据类型分派**不一致, 且 close 不可转
    float 时直接 ``return None`` —— 两个 ``except`` 都折叠成确定空值。
    后果: 首条记录同时带 close(**脏值**)与有效 bid/ask 时白丢参考价 →
    ``slippage`` 静默不生效(用户配了滑点, 回测里零滑点), 且无从区分
    「确实推不出参考价」与「推出来了但读炸了」。

    现改为按**可用性**分派: close 可用 → 用它; close 不可用(缺失或脏值)→
    继续走 bid/ask 中价; 两路都不可用才 ``None``。数值归一化统一委托
    ``_safe_num``(禁止本函数再内联 try/float 双实现)。

    数值影响: 仅「close 脏值 + bid/ask 有效」一条路径由「返 None(滑点不生效)」
    变为「返中价(滑点生效)」—— 这是**纠错**而非改口径, 已由
    ``test_infer_price_ref_dirty_close_falls_back_to_bid_ask_mid`` 钉住。
    """
    if not data:
        return None
    first = data[0]
    close = _safe_num(getattr(first, "close", None))
    if close is not None and not is_unknown(close):
        return close
    if is_unknown(close):
        _logger.debug("首条数据 close=%r 非可用数值，回落 bid/ask 中间价", close.reason)
    bid = _safe_num(getattr(first, "bid_price", None))
    ask = _safe_num(getattr(first, "ask_price", None))
    if bid is not None and ask is not None and not is_unknown(bid) and not is_unknown(ask):
        return (bid + ask) / 2
    return None


def apply_slippage_fill_models(
    engine: Any,
    instruments: list,
    *,
    slippage: float | None,
    price_refs: dict[str, float],
    explicit_fill_cfg: dict | None = None,
    per_venue_slippage: dict[str, float] | None = None,
) -> int:
    """H-F1 (2026-08-15): 数据加载后按 venue 回补 FillModel (slippage 生效主路径).

    venue 装配先于数据加载 (runner/worker 结构顺序), price_ref 此刻才可得 ——
    按 venue 分组取该 venue 内最保守换算值 (最大概率) 经
    ``BacktestEngine.change_fill_model`` 回写。显式 ``fill_model.prob_slippage``
    优先, 不被覆盖。返回实际回补的 venue 数 (0 = 未生效: 无配置/无 ref/显式优先)。

    F-003 修复 (审计 2026-08-16): ``per_venue_slippage`` 为 per_venue_configs
    的 slippage 解析结果 (``{venue_str: slippage}``), 按 venue 优先于顶层
    ``slippage`` —— 此前 per_venue_configs.slippage 经 web 白名单放行却在
    venue 装配层换算不出 (无 price_ref) 且回补层不读, 是死配置。

    单一权威源: runner 与 worker 共用, 禁止各自内联 (H-R2 双实现教训)。
    """
    slip = float(slippage) if slippage else 0.0
    pv_slip = {str(k): float(v) for k, v in (per_venue_slippage or {}).items()}
    if (slip <= 0 and not pv_slip) or not price_refs:
        return 0
    if isinstance(explicit_fill_cfg, dict) and (explicit_fill_cfg.get("prob_slippage") is not None):
        return 0
    venue_probs: dict[str, float] = {}
    for inst in instruments:
        ref = price_refs.get(str(inst.id))
        venue_str = str(inst.venue)
        v_slip = pv_slip.get(venue_str, slip)
        prob = slippage_to_prob_slippage(v_slip, ref, getattr(inst, "price_increment", None))
        if prob is None:
            continue
        venue_probs[venue_str] = max(venue_probs.get(venue_str, 0.0), prob)
    if not venue_probs:
        return 0
    from nautilus_trader.model import Venue

    applied = 0
    for venue_str, prob in venue_probs.items():
        fm = make_fill_model(
            {
                **(explicit_fill_cfg if isinstance(explicit_fill_cfg, dict) else {}),
                "prob_slippage": prob,
            }
        )
        if is_unknown(fm):
            # 配置非法不得静默跳过回补 —— 跳过等于「用户配的滑点没生效」且无人知晓。
            raise BacktestConfigRejected(f"滑点回补的 fill_model 配置非法: {fm.reason}")
        if fm is not None:
            engine.change_fill_model(Venue(venue_str), fm)
            applied += 1
    return applied


def add_venue_and_instrument(
    engine: Any,
    instrument: Any,
    *,
    oms_type: str = "NETTING",
    account_type: str = "CASH",
    base_currency: str = "CNY",
    starting_balance: float = RESEARCH_BACKTEST_INITIAL_CASH,
    book_type: str = "L1_MBP",
    default_leverage: float = 1.0,
    fill_model: dict | None = None,
    latency_model: dict | None = None,
    bar_execution: bool = True,
    trade_execution: bool = True,
    reject_stop_orders: bool = True,
    commission_rate: float | None = None,
    slippage: float | None = None,
    stamp_tax: float | None = None,
    slippage_price_ref: float | None = None,
) -> dict[str, float]:
    """装配 venue，并返回实际进入 NT 费用模型的逐标的印花税率。

    C-M02 修复 (2026-07-16): starting_balance 默认值统一为 1_000_000.0,
    与 backtest_runner.py / backtest_config.py 三处保持一致, 消除口径漂移;
    G2 (2026-08-26) 改引 RESEARCH_BACKTEST_INITIAL_CASH 单源常量.

    P0-1 修复 (2026-07-20): 新增 ``commission_rate`` / ``slippage`` / ``stamp_tax``
    三个可选参数, 消费 venue_config 中的费率字段 (前端 StepAdvanced UI 已发送,
    extras._validate_venue_config 已校验, 但此前下游完全丢弃).
    - ``commission_rate`` 统一由 venue ``fee_model`` 消费；Equity 不再承载费率字段。
    - ``slippage`` (H-F1 修复 2026-08-15): 按期望成本等价换算驱动 FillModel 的
      ``prob_slippage`` (NT 语义 = 每笔成交滑一个 tick 的伯努利概率):
      ``p = min(1.0, slippage × slippage_price_ref / price_increment)``。
      ``slippage_price_ref`` 由调用方从已加载数据的首个 bar close (或 tick 中价)
      推断; 缺 ref/tick 时无法换算, 记 WARNING 不生效。显式 ``fill_model.prob_slippage``
      优先, 不被覆盖。NT FillModel 表达能力上限 = 每笔 1 tick, 换算值 ≥1.0 时
      封顶 1.0 (可达到的最保守值) 并 WARNING。
    - ``stamp_tax``: 通过组合 ``FeeModel`` 只向卖出成交追加税费，直接计入 NT
      commission 和账户现金；非法费率 fail-closed，不再停留于“已接收未消费”。

    向后兼容: 所有参数都有合理默认值, 老调用 `add_venue_and_instrument(engine, inst)`
    行为等价 (NETTING / CASH / CNY / 1_000_000 / L1_MBP / 零滑点)。
    """
    from decimal import Decimal

    from nautilus_trader.execution import FixedFeeModel
    from nautilus_trader.model import AccountType, BookType, OmsType
    from nautilus_trader.model import Money

    oms = oms_type.upper() if oms_type else "NETTING"
    acc = account_type.upper() if account_type else "CASH"
    bt = book_type.upper() if book_type else "L1_MBP"
    if oms not in _VALID_OMS_TYPES:
        _logger.warning("[backtest] 未知 oms_type=%s, 回退到 NETTING", oms)
        oms = "NETTING"
    if acc not in _VALID_ACCOUNT_TYPES:
        _logger.warning("[backtest] 未知 account_type=%s, 回退到 CASH", acc)
        acc = "CASH"
    if bt not in _VALID_BOOK_TYPES:
        _logger.warning("[backtest] 未知 book_type=%s, 回退到 L1_MBP", bt)
        bt = "L1_MBP"

    currency = _resolve_currency(base_currency)
    # C-M02: fallback 与默认值一致 (RESEARCH_BACKTEST_INITIAL_CASH), 旧的 10_000_000 已废弃
    bal = max(0.0, float(starting_balance or RESEARCH_BACKTEST_INITIAL_CASH))
    native_stamp_tax_rate = _normalize_stamp_tax_rate(stamp_tax)

    kwargs: dict[str, Any] = {
        "venue": instrument.venue,
        "oms_type": getattr(OmsType, oms),
        "account_type": getattr(AccountType, acc),
        "base_currency": currency,
        "starting_balances": [Money(bal, currency)],
        "book_type": getattr(BookType, bt),
        "default_leverage": Decimal(str(max(1.0, float(default_leverage or 1.0)))),
        "bar_execution": bar_execution,
        "trade_execution": trade_execution,
        "reject_stop_orders": reject_stop_orders,
        # rc7 add_venue 要求显式 fee_model（含零费）；佣金费率须落在 venue fee_model
        # （rc7 Equity 已删 maker_fee/taker_fee instrument 级通道）。
        "fee_model": _commission_fee_model(commission_rate, currency, native_stamp_tax_rate),
    }

    # H-F1 修复 (2026-08-15): venue_config.slippage → FillModel.prob_slippage
    # 期望成本等价换算 (slippage × price_ref / tick, 封顶 1.0); 显式
    # fill_model.prob_slippage 优先不被覆盖。
    merged_fill_cfg: dict | None = dict(fill_model) if fill_model else None
    _explicit_prob = (fill_model or {}).get("prob_slippage") is not None
    if slippage is not None and not _explicit_prob:
        prob = slippage_to_prob_slippage(
            float(slippage),
            slippage_price_ref,
            getattr(instrument, "price_increment", None),
        )
        if prob is not None:
            if prob >= 1.0:
                _logger.warning(
                    "[H-F1] slippage=%s × price_ref=%s / tick=%s ≥ 1.0, prob_slippage "
                    "封顶 1.0 (NT FillModel 每笔最多滑 1 tick, 实际滑点弱于配置意图)",
                    slippage,
                    slippage_price_ref,
                    float(getattr(instrument, "price_increment", 0) or 0),
                )
            merged_fill_cfg = dict(merged_fill_cfg or {})
            merged_fill_cfg["prob_slippage"] = prob
        else:
            _logger.warning(
                "[H-F1] venue_config.slippage=%s 无法换算 (price_ref=%s), 本单滑点未生效",
                slippage,
                slippage_price_ref,
            )

    fm = make_fill_model(merged_fill_cfg)
    if is_unknown(fm):
        # 用户配了 fill_model 却被 NT 拒绝 → 禁止静默退回 NT 默认(结果偏乐观)。
        raise BacktestConfigRejected(f"venue fill_model 配置非法: {fm.reason}")
    if fm is not None:
        kwargs["fill_model"] = fm
    lm = make_latency_model(latency_model)
    if is_unknown(lm):
        raise BacktestConfigRejected(f"venue latency_model 配置非法: {lm.reason}")
    if lm is not None:
        kwargs["latency_model"] = lm

    engine.add_venue(**kwargs)
    # 佣金与印花税均由 venue fee_model 承载，instrument 不再重建。
    engine.add_instrument(instrument)
    if native_stamp_tax_rate is None:
        return {}
    return {str(instrument.id).upper(): native_stamp_tax_rate}


def add_venues_and_instruments(
    engine: Any,
    instruments: list,
    *,
    oms_type: str = "NETTING",
    account_type: str = "CASH",
    base_currency: str = "CNY",
    starting_balance: float = RESEARCH_BACKTEST_INITIAL_CASH,
    book_type: str = "L1_MBP",
    default_leverage: float = 1.0,
    fill_model: dict | None = None,
    latency_model: dict | None = None,
    bar_execution: bool = True,
    trade_execution: bool = True,
    reject_stop_orders: bool = True,
    per_venue_configs: dict[str, dict[str, Any]] | None = None,
    commission_rate: float | None = None,
    slippage: float | None = None,
    stamp_tax: float | None = None,
    extra_venues: list[dict[str, Any]] | None = None,
) -> dict[str, float]:
    """批量装配 venue，并返回实际进入 NT 费用模型的逐标的印花税率。

    C-M02 修复 (2026-07-16): starting_balance 默认值统一为 1_000_000.0.

    P0-1 修复 (2026-07-20): 同步加 ``commission_rate`` / ``slippage`` / ``stamp_tax``
    三个可选参数并转发给 ``add_venue_and_instrument`` (可被 per_venue_configs 覆盖).

    NT 一个 instrument.venue 对应一个 venue, 同一 venue 只能 add_venue 一次.
    本函数按 venue 去重, 每个唯一 venue 调用一次 add_venue, 然后逐个 add_instrument.

    V2.10.1 per_venue_configs:
    - 形如 {"XSHG": {"account_type": "MARGIN", "starting_balance": 5_000_000}, ...}
    - 给定的 venue 会用该 dict 覆盖默认 venue 配置 (account_type/starting_balance/
      base_currency/book_type/oms_type/default_leverage 等)
    - 未指定 venue 走 kwargs 默认值
    - 让多账户回测 (e.g. SH 现金 + SZ 保证金) 一次性配置完成

    向后兼容: instruments=[single_inst] 时行为等价于 add_venue_and_instrument.
    """
    if not instruments:
        raise ValueError("instruments 不能为空")
    pvc = per_venue_configs or {}
    seen_venues: set = set()
    native_stamp_tax_rates: dict[str, float] = {}
    native_rate_by_venue: dict[str, float] = {}
    for inst in instruments:
        venue = inst.venue
        if venue in seen_venues:
            # 同 venue 第二次, 仅 add_instrument (仍需应用 commission_rate)
            # BUG-BT-102 (审计 2026-08-19): 此前只拿顶层 commission_rate, 未查
            # per_venue_configs 的 per-venue override —— 多标的同 venue 时费率
            # 只对首个 instrument 生效, 其余标的 NT 侧零佣金 (费用口径失真)。
            # 与下方首个 instrument 的 override.get("commission_rate", ...) 对齐。
            _ovr_dup = pvc.get(str(venue), {}) if isinstance(pvc, dict) else {}
            _rate_dup = _ovr_dup.get("commission_rate", commission_rate)
            if _rate_dup:
                _logger.warning(
                    "[P0-1] rc7 venue fee_model 在首次 add_venue 已固定，同 venue 第二标的"
                    " commission_rate=%s 不再生效（如需区分请按 venue 拆分）",
                    _rate_dup,
                )
            engine.add_instrument(inst)
            native_rate = native_rate_by_venue.get(str(venue), 0.0)
            if native_rate > 0.0:
                native_stamp_tax_rates[str(inst.id).upper()] = native_rate
            continue
        seen_venues.add(venue)

        # V2.10.1: 找到针对该 venue 的覆盖配置 (按 str(venue) 匹配)
        override = pvc.get(str(venue), {}) if isinstance(pvc, dict) else {}

        venue_native_rates = add_venue_and_instrument(
            engine,
            inst,
            oms_type=str(override.get("oms_type", oms_type)),
            account_type=str(override.get("account_type", account_type)),
            base_currency=str(override.get("base_currency", base_currency)),
            starting_balance=float(override.get("starting_balance", starting_balance)),
            book_type=str(override.get("book_type", book_type)),
            default_leverage=float(override.get("default_leverage", default_leverage)),
            fill_model=override.get("fill_model", fill_model),
            latency_model=override.get("latency_model", latency_model),
            bar_execution=bool(override.get("bar_execution", bar_execution)),
            trade_execution=bool(override.get("trade_execution", trade_execution)),
            reject_stop_orders=bool(override.get("reject_stop_orders", reject_stop_orders)),
            commission_rate=override.get("commission_rate", commission_rate),
            # F-003 修复 (审计 2026-08-16): slippage 不在此转发 —— venue 装配
            # 时无 price_ref 可换算, per_venue_configs.slippage 由数据加载后的
            # apply_slippage_fill_models(per_venue_slippage=...) 生效 (此处转发
            # 只会产出「无法换算」误导 WARNING 且永不放行)。
            stamp_tax=override.get("stamp_tax", stamp_tax),
        )
        native_stamp_tax_rates.update(venue_native_rates)
        native_rate_by_venue[str(venue)] = venue_native_rates.get(str(inst.id).upper(), 0.0)

    # GAP-08：显式命名的额外 venue 注册到同一个 NT BacktestEngine。
    from decimal import Decimal

    # instrument_ids 必须由上游同批 add_instrument 提供；否则拒绝，防止 venue 配置静默未消费。
    from nautilus_trader.model import AccountType, BookType, OmsType
    from nautilus_trader.model import Venue
    from nautilus_trader.model import Money

    instrument_by_id = {str(inst.id): inst for inst in instruments}
    registered = {str(inst.venue) for inst in instruments}
    for cfg in extra_venues or []:
        name = str(cfg.get("name") or cfg.get("venue") or "").upper()
        requested_ids = [str(value) for value in (cfg.get("instrument_ids") or [])]
        missing_ids = [value for value in requested_ids if value not in instrument_by_id]
        if missing_ids:
            raise ValueError(f"extra venue {name} 的 instrument_ids 未进入本次回测: {missing_ids}")
        wrong_venue = [
            value for value in requested_ids if str(instrument_by_id[value].venue).upper() != name
        ]
        if wrong_venue:
            raise ValueError(f"extra venue {name} 的 instrument_ids venue 不匹配: {wrong_venue}")
        if not name or name in registered:
            # 已由主 instrument 装配的 venue 已经消费了 per_venue_configs；
            # 不重复调用 add_venue。
            continue
        oms_name = str(cfg.get("oms_type", oms_type)).upper()
        acct_name = str(cfg.get("account_type", account_type)).upper()
        book_name = str(cfg.get("book_type", book_type)).upper()
        venue = Venue(name)
        currency = _resolve_currency(str(cfg.get("base_currency", base_currency)))
        balance = max(0.0, float(cfg.get("starting_balance", starting_balance)))
        engine.add_venue(
            venue=venue,
            oms_type=getattr(OmsType, oms_name),
            account_type=getattr(AccountType, acct_name),
            base_currency=currency,
            starting_balances=[Money(balance, currency)],
            book_type=getattr(BookType, book_name),
            default_leverage=Decimal(
                str(max(1.0, float(cfg.get("default_leverage", default_leverage))))
            ),
            bar_execution=bool(cfg.get("bar_execution", bar_execution)),
            trade_execution=bool(cfg.get("trade_execution", trade_execution)),
            reject_stop_orders=bool(cfg.get("reject_stop_orders", reject_stop_orders)),
            # rc8 add_venue 要求显式 fee_model（含零费），与主 venue 同口径：
            # 未配置 commission_rate/stamp_tax 时落显式零费模型，禁止静默省略。
            fee_model=_commission_fee_model(
                cfg.get("commission_rate"),
                currency,
                cfg.get("stamp_tax"),
            ),
        )
        registered.add(name)
    return native_stamp_tax_rates


def make_imbalance_actor(instrument: Any, bar_type: Any, signals: list[tuple[int, float]]) -> Any:
    from nautilus_trader.common import DataActor as Actor
    from nautilus_trader.config import DataActorConfig as ActorConfig
    from nautilus_trader.model import Bar
    from nautilus_trader.model import InstrumentId

    @dataclass
    class _SignalActorConfig(ActorConfig):
        instrument_id: InstrumentId
        bar_type: Any
        signals: list

    class _SignalActor(Actor):
        def __init__(self, config: Any) -> None:
            super().__init__(config)
            self._signal_name = f"Level2Imbalance_{config.instrument_id}"
            self._signal_map: dict[int, float] = dict(config.signals)
            self._bar_count = 0

        def _require_bar_type(self) -> Any:
            config = self.config
            if config is None:
                raise RuntimeError("DataActorConfig 未注入：Actor.config 非法为 None")
            return config.bar_type

        def on_start(self) -> None:
            self.subscribe_bars(self._require_bar_type())

        def on_bar(self, bar: Bar) -> None:
            self._bar_count += 1
            value = self._signal_map.get(self._bar_count)
            if value is not None:
                self.publish_signal(
                    name=self._signal_name,
                    value=value,
                    ts_event=self.clock.timestamp_ns(),
                )

        def on_stop(self) -> Any:
            self.unsubscribe_bars(self._require_bar_type())

    return _SignalActor(
        config=_SignalActorConfig(
            instrument_id=instrument.id,
            bar_type=bar_type,
            signals=signals,
        )
    )


# ── 时间范围解析 ─────────────────────────────────────────────────────────


def resolve_time_range(
    start_date: str = "",
    end_date: str = "",
    lookback_days: int = 180,
) -> tuple[int, int]:
    from nautilus_trader.core import dt_to_unix_nanos

    try:
        end_dt = datetime.strptime(end_date or "", "%Y-%m-%d").replace(tzinfo=UTC)
    except (ValueError, TypeError):
        end_dt = datetime.now(UTC)

    try:
        start_dt = datetime.strptime(start_date or "", "%Y-%m-%d").replace(tzinfo=UTC)
    except (ValueError, TypeError):
        days = lookback_days
        start_dt = end_dt - timedelta(days=days)
    else:
        # 2.4 (2026-08-04): 日期倒挂显式报错 — 旧实现 max(1, days) 静默夹到 1 天,
        # 会拿错误区间跑出误导性结果. Web 入口 (/api/backtest/run) 已在上游 400
        # 拦截, 此处为兜底, 防未来新调用方绕过入口校验.
        if start_dt > end_dt:
            raise ValueError(f"start_date 不能晚于 end_date: {start_date!r} > {end_date!r}")
        days = max(1, (end_dt - start_dt).days)

    return dt_to_unix_nanos(start_dt), days


# ── 回测结果采集 ─────────────────────────────────────────────────

# D3 费用口径 (2026-08-05): 权益曲线估算费扣减策略.
# 实证 (NT 1.230.0 BacktestEngine): instrument 配置 maker/taker 费率后,
# CashAccount 余额在 OrderFilled 时已净佣金 (账户 total = 初始资金 ± 现金流
# − 佣金). 旧 M-09 实现无条件把 CommissionManager 估算费再扣到 equity_curve
# 上 → 双重扣费. 策略三态:
# - auto (默认): NT 订单事件存在非零 commission → 账户已净费, 跳过估算费扣减;
#   全零 (未配费率) 保留旧行为 (估算费作为唯一费用源反映到曲线).
# - apply: 强制旧行为 (无条件扣估算费).
# - skip: 强制不扣 (完全信任 NT 账户余额).
_EQUITY_FEE_MODES = ("auto", "apply", "skip")


def _coerce_nt_money(value: Any) -> tuple[float, str | None] | None:
    """把 rc8 Money/字符串佣金统一成金额与币种。

    rc8 ``BacktestEngine.generate_fills_report()`` 将 ``commission`` 序列化为
    ``"10.20 CNY"``；旧路径则可能仍给出 Money 或数值对象。金额先走官方
    ``Money.from_str``，避免用 ``float("10.20 CNY")`` 静默丢失真实佣金。
    """

    import math

    if value is None:
        return None
    currency: str | None = None
    amount: float | None = None
    try:
        if isinstance(value, str):
            from nautilus_trader.model import Money

            money = Money.from_str(value)
            amount = float(money.as_double())
            currency = str(money.currency)
        elif hasattr(value, "as_double"):
            amount = float(value.as_double())
            raw_currency = getattr(value, "currency", None)
            currency = str(raw_currency) if raw_currency is not None else None
        elif hasattr(value, "as_decimal"):
            amount = float(value.as_decimal())
            raw_currency = getattr(value, "currency", None)
            currency = str(raw_currency) if raw_currency is not None else None
        else:
            amount = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        _logger.debug("佣金值解析失败，跳过该值: %r (%s)", value, exc)
        pass
    if amount is None or not math.isfinite(amount):
        return None
    return amount, currency


def _sum_nt_commissions(fills: Any) -> float:
    """汇总 NT 订单事件里实际产生的佣金 (判断账户余额是否已净费).

    入参为 Order 对象列表 (cache.orders() 回退路径) 或旧版 Fill 列表;
    仅 Order 对象携带 events. 无 events / 无 commission 字段计 0.
    """
    total = 0.0
    for f in fills:
        events = getattr(f, "events", None)
        if not events:
            continue
        try:
            event_list = list(events)
        except TypeError:
            _logger.debug("事件容器不可迭代，跳过该容器", exc_info=True)
            continue
        for ev in event_list:
            if type(ev).__name__ != "OrderFilled":
                continue
            commission = getattr(ev, "commission", None)
            if commission is None:
                continue
            parsed = _coerce_nt_money(commission)
            if parsed is None:
                _logger.debug("事件时间字段解析失败，跳过该事件", exc_info=True)
                continue
            total += parsed[0]
    return total


def _trade_nt_commission(fill: Any) -> tuple[float | None, str | None]:
    """披露成交行的真实 NT 佣金；聚合订单须所有成交事件金额、币种完整。"""
    import math

    events = getattr(fill, "events", None)
    if events is None:
        event_list = [fill]
    else:
        try:
            event_list = list(events)
        except TypeError:
            return None, None
    total = Decimal("0")
    currency: str | None = None
    observed = False
    for event in event_list:
        if type(event).__name__ != "OrderFilled":
            continue
        commission = getattr(event, "commission", None)
        event_currency = getattr(commission, "currency", None)
        if commission is None or event_currency is None:
            return None, None
        code = getattr(event_currency, "code", None)
        if not isinstance(code, str) or not code or (currency is not None and currency != code):
            return None, None
        decimal_amount = getattr(commission, "as_decimal", None)
        if not callable(decimal_amount):
            return None, None
        try:
            amount = decimal_amount()
        except (TypeError, ValueError, OverflowError):
            return None, None
        if not isinstance(amount, Decimal) or not amount.is_finite():
            return None, None
        total += amount
        currency = code
        observed = True
    amount_sum = float(total)
    return (amount_sum, currency) if observed and math.isfinite(amount_sum) else (None, None)


def _estimate_backtest_fee_breakdown(
    price: float, qty: float, side: str, instrument_id: str
) -> tuple[float, float, float]:
    """按实盘同源费率返回 ``(总额, 印花税, 过户费)``。

    C-03 收敛（2026-05-07）：复用 ``configs/commission.CommissionManager``.
    旧实现硬编码佣金率（万 2.5）+ 印花税（千 5）+ 过户费（万 0.1）+ 最低佣金 5 元，
    与中央 ``CommissionManager``（环境变量驱动）漂移；实盘费率调整后回测口径滞后，
    年化收益、回撤等核心指标失真.

    BUG-H2-301 修复 (2026-08-17): auto 费用模式下 NT 已净佣金时旧实现整体跳过
    估算费扣减, 连当时未进入 NT 费用模型的印花税/过户费一并跳过 → 卖方费用系统性缺失.
    拆分返回值后, 调用方只补扣尚未进入 NT 的税费残差, 避免重复扣费.

    - ``总额`` = ``estimate_total``（佣金 + 印花税 + 过户费, 与实盘同规则）;
    - ``非佣金部分`` = ``estimate_stamp_tax`` + ``estimate_transfer_fee``;
    - 异常时退回 ``(0.0, 0.0)`` 并记录 WARNING, 让回测引擎按"零费用"上限运行;
    - 显式检查 CommissionManager 初始化状态, 未就绪时提前返回 0.
    """
    try:
        from my_trader_pkg.configs.commission import get_commission_manager
    except Exception as exc:
        _logger.warning(
            f"回测费用估算：CommissionManager 不可用，"
            f"返回 0 费用 instrument_id={instrument_id} exc={exc}"
        )
        return 0.0, 0.0, 0.0

    try:
        from my_trader_pkg.adapters.common.execution_shared import (
            _classify_instrument as _classify_impl,
        )

        _classify_instrument: Any = _classify_impl
    except Exception as exc:
        _classify_instrument = None
        _logger.warning(
            f"回测费用估算：_classify_instrument 不可用，将使用本地代码前缀回退分类 "
            f"instrument_id={instrument_id} exc={exc}"
        )

    turnover = price * qty
    if turnover <= 0:
        return 0.0, 0.0, 0.0
    security_id = instrument_id.split(".")[0] if "." in instrument_id else instrument_id
    # L15 修复 (NT_REUSE_REDUNDANCY_AUDIT_2026-06-26): 用 try_from_instrument_id
    # (返回 None 不抛) 替代 try/except 兜底, 且兜底逻辑补 .BJ 北交所 (market_id="4"),
    # 不再误划入 SZSE (market_id="2").
    _resolver = None
    try:
        from my_trader_pkg.adapters.common.exchange_resolver import ExchangeResolver

        _resolver = ExchangeResolver.try_from_instrument_id(instrument_id)
    except ImportError as e:
        _logger.warning("ExchangeResolver 不可用: %s，使用后备逻辑", e)
    if _resolver is not None:
        is_sse = _resolver.market_id == "1"
        market_id = _resolver.market_id
    else:
        _logger.debug(
            "ExchangeResolver 解析失败 instrument_id=%s，使用 BSE 感知后备逻辑",
            instrument_id,
        )
        if instrument_id.endswith((".SH", ".XSHG", ".SSE")):
            is_sse = True
            market_id = "1"
        elif instrument_id.endswith((".BJ", ".XBJS", ".BSE", ".BJE")):
            is_sse = False
            market_id = "4"
        else:
            is_sse = False
            market_id = "2"
    if _classify_instrument is not None:
        try:
            inst_class = _classify_instrument(security_id, market_id)
        except Exception as exc:
            # L-02 修复: 不再把 ETF/CB/BOND 一律误分类为 STOCK, 按代码前缀正确分类
            inst_class = _fallback_classify_instrument(security_id, is_sse, market_id)
            _logger.warning(
                f"回测费用估算：_classify_instrument 调用失败，回退到 "
                f"inst_class={inst_class} security_id={security_id} market_id={market_id} exc={exc}"
            )
    else:
        # L-02 修复: 同上, 走本地前缀分类, 不再误归类为 STOCK
        inst_class = _fallback_classify_instrument(security_id, is_sse, market_id)

    try:
        mgr = get_commission_manager()
        if not mgr.is_ready:
            _logger.warning(
                f"回测费用估算：CommissionManager 未完成初始化（费率表为空），"
                f"返回 0 费用 instrument_id={instrument_id}"
            )
            return 0.0, 0.0, 0.0
        total = float(mgr.estimate_total(turnover, side, inst_class, market_id))
        # 费率/税费口径全域专项 (2026-09-17): 过户费必须带券种 —— 旧实现只传
        # market_id, 使沪市 ETF/CB/BOND 被错收过户费 (权威源新增券种维度后,
        # 这里不传参即等于豁免失效, 属"改了权威源但消费方没跟上"的假修)。
        stamp_tax = float(mgr.estimate_stamp_tax(turnover, side, inst_class))
        transfer_fee = float(mgr.estimate_transfer_fee(turnover, market_id, inst_class))
        return total, stamp_tax, transfer_fee
    except Exception as exc:
        _logger.warning(
            f"回测费用估算：CommissionManager 操作异常，"
            f"返回 0 费用 instrument_id={instrument_id} turnover={turnover} exc={exc}"
        )
        return 0.0, 0.0, 0.0


def _estimate_backtest_fee_parts(
    price: float, qty: float, side: str, instrument_id: str
) -> tuple[float, float]:
    """保留历史二元合同：返回 ``(总额, 印花税 + 过户费)``。"""
    total, stamp_tax, transfer_fee = _estimate_backtest_fee_breakdown(
        price, qty, side, instrument_id
    )
    return total, min(stamp_tax + transfer_fee, total)


def _estimate_backtest_fee(price: float, qty: float, side: str, instrument_id: str) -> float:
    """单值费用估算（历史契约保留）：返回 ``_estimate_backtest_fee_parts`` 的总额."""
    return _estimate_backtest_fee_parts(price, qty, side, instrument_id)[0]


def _fallback_classify_instrument(security_id: str, is_sse: bool, market_id: str) -> str:
    """L-02 修复 (2026-07-16): 本地前缀分类回退逻辑.

    当 ``adapters.common.execution_shared._classify_instrument`` 不可用或调用失败时,
    旧实现把 ETF/CB/BOND 一律误分类为 STOCK, 导致回测费率/印花税与实盘漂移
    (ETF/CB/BOND 免印花税且佣金率不同). 此处按代码前缀正确分类, 与
    ``adapters.common.constants._classify_builtin`` 口径一致:

    - BSE 北交所: market_id="4" 或代码 8/9 开头 → ``BSE_STOCK``
    - CB 可转债: 11/12/13 前缀 → ``{SSE|SZSE}_CB``
    - ETF: 15/51/52/56/58 前缀 → ``{SSE|SZSE}_ETF``
    - BOND 债券: 01/02/03/011/012/013/018/019 前缀 → ``{SSE|SZSE}_BOND``
    - 其余按交易所默认为 STOCK
    """
    if not security_id:
        return "DEFAULT"
    # BSE 北交所股票
    if market_id == "4" or security_id.startswith(("8", "9")):
        return "BSE_STOCK"
    # CB 可转债: 11/12/13 前缀
    if security_id.startswith(("11", "12", "13")):
        return "SSE_CB" if is_sse else "SZSE_CB"
    # ETF: 15/51/52/56/58 前缀
    if security_id.startswith(("15", "51", "52", "56", "58")):
        return "SSE_ETF" if is_sse else "SZSE_ETF"
    # BOND 债券: 01/02/03 等前缀
    if security_id.startswith(("01", "02", "03", "011", "012", "013", "018", "019")):
        return "SSE_BOND" if is_sse else "SZSE_BOND"
    # 其余按交易所默认股票
    return "SSE_STOCK" if is_sse else "SZSE_STOCK"


def _safe_num(v: Any) -> float | Unknown | None:
    """把可能是 Money/Decimal/Quantity/str 的 NT 数值统一转 float.

    三态返回 (fail-open 清偿, 2026-09-19):
    - ``float``   : 可用数值（已剔除 NaN/Inf）
    - ``None``    : **确认无值** —— ``v is None``，或数值非有限（该指标本就不产出）
    - ``Unknown`` : **读值不可用** —— 取值不是数值/不可转换（NT API 漂移、脏值）。
      旧实现把这一态也折叠成 ``None``，消费方无从区分「无该指标」与「指标读炸了」，
      报表里表现为该指标**静默消失**。消费方必须 ``is_unknown`` 显式分流。
    """
    if v is None:
        return None
    try:
        if hasattr(v, "value"):
            v = v.value
        f = float(v.as_double()) if hasattr(v, "as_double") else float(v)
    except (TypeError, ValueError) as e:
        _logger.debug(
            "NT 数值 %r(%s) 不是可用数值, 返回 Unknown 由调用方分流",
            v,
            type(v).__name__,
            exc_info=True,
        )
        return Unknown(f"{type(v).__name__} 不是可用数值: {e}")
    if _math.isnan(f) or _math.isinf(f):
        return None
    return f


def _collect_portfolio_stats(engine: Any) -> dict[str, float]:
    """从 rc7 ``BacktestResult`` 提取已完成回测的数值统计。"""
    out: dict[str, float] = {}
    try:
        get_result = getattr(engine, "get_result", None)
        if not callable(get_result):
            return out
        result = get_result()
        for attr in ("stats_returns", "stats_general"):
            stats = getattr(result, attr, {}) or {}
            if not isinstance(stats, dict):
                continue
            for key, value in stats.items():
                num = _safe_num(value)
                if is_unknown(num):
                    _logger.warning("[backtest] 指标 %s 读值不可用: %s", key, num.reason)
                elif num is not None:
                    out[str(key)] = round(num, 6)
        pnls = getattr(result, "stats_pnls", {}) or {}
        if isinstance(pnls, dict):
            for currency, currency_stats in pnls.items():
                if not isinstance(currency_stats, dict):
                    continue
                for key, value in currency_stats.items():
                    num = _safe_num(value)
                    if is_unknown(num):
                        _logger.warning("[backtest] 盈亏指标 %s 读值不可用: %s", key, num.reason)
                    elif num is not None:
                        suffix = f" [{currency}]" if len(pnls) > 1 else ""
                        out[f"{key}{suffix}"] = round(num, 6)
    except Exception as e:
        _logger.debug("[backtest] BacktestResult 提取失败: %s", e)
    return out


def _snapshot_num(value: Any) -> float | None:
    """终态证据数值：缺字段可为 None，读值失败/NaN/Inf 必须显式报错。"""
    if value is None:
        return None
    number = _safe_num(value)
    if number is None or is_unknown(number):
        raise ValueError(f"终态数值不可用: {value!r}")
    return float(number)


def _collect_order_events(
    engine: Any,
    errors: list[str] | None = None,
) -> list[dict[str, Any]]:
    """采集确定性订单事件流，保留前端字段并补充回放证据字段。"""
    events: list[dict[str, Any]] = []
    try:
        cache = getattr(engine, "cache", None) or getattr(engine.trader, "cache", None)
        if cache is None:
            if errors is not None:
                errors.append("order_events: cache unavailable")
            return events
        if not hasattr(cache, "orders"):
            if errors is not None:
                errors.append("order_events: cache.orders unavailable")
            return events
        orders_iter = cache.orders()
        for order in orders_iter or []:
            try:
                client_oid = str(getattr(order, "client_order_id", "")) or None
                inst_id = str(getattr(order, "instrument_id", "")) or None
                side = str(getattr(order, "side", "")) or None
                order_type = str(getattr(order, "order_type", "")) or None
                qty = _safe_num(getattr(order, "quantity", None))
                price = _safe_num(getattr(order, "price", None))
                if is_unknown(qty) or is_unknown(price):
                    _logger.debug(
                        "[backtest] 订单数量/价格读值未知, 前端落占位: qty=%r price=%r", qty, price
                    )
                for sequence, ev in enumerate(_maybe_call(getattr(order, "events", None)) or []):
                    ts = int(getattr(ev, "ts_event", 0) or 0)
                    last_qty = _safe_num(getattr(ev, "last_qty", None))
                    last_px = _safe_num(getattr(ev, "last_px", None))
                    commission = getattr(ev, "commission", None)
                    parsed_commission = (
                        _coerce_nt_money(commission) if commission is not None else None
                    )
                    events.append(
                        {
                            "time": int(ts / 1_000_000) if ts else 0,
                            "ts_event_ns": ts,
                            "event_sequence": sequence,
                            "event": type(ev).__name__,
                            "client_order_id": client_oid,
                            "strategy_id": str(getattr(order, "strategy_id", "")) or None,
                            "instrument_id": inst_id,
                            "side": side,
                            "order_type": order_type,
                            "quantity": display(qty) if is_unknown(qty) else qty,
                            "price": display(price) if is_unknown(price) else price,
                            "last_qty": display(last_qty) if is_unknown(last_qty) else last_qty,
                            "last_px": display(last_px) if is_unknown(last_px) else last_px,
                            "commission": parsed_commission[0] if parsed_commission else None,
                            "commission_currency": (
                                parsed_commission[1] if parsed_commission else None
                            ),
                            "liquidity_side": str(getattr(ev, "liquidity_side", "")) or None,
                            "reason": str(getattr(ev, "reason", "")) or None,
                        }
                    )
            except Exception as exc:
                if errors is not None:
                    errors.append(f"order_events: {type(exc).__name__}: {exc}")
                _logger.debug("[backtest] 跳过无法解析的订单事件", exc_info=True)
                continue
    except Exception as exc:
        if errors is not None:
            errors.append(f"order_events: {type(exc).__name__}")
        _logger.debug("[backtest] 订单事件提取失败: %s", exc)
    events.sort(
        key=lambda item: (
            item.get("ts_event_ns", 0),
            item.get("client_order_id") or "",
            item.get("event_sequence", 0),
        )
    )
    return events


def _collect_terminal_state(
    engine: Any,
    equity_curve: list[dict[str, Any]],
    errors: list[str],
) -> dict[str, Any]:
    """采集回放所需的订单、现金、持仓与权益终态；缺失证据 fail-closed。"""
    orders: list[dict[str, Any]] = []
    cash: list[dict[str, Any]] = []
    positions: list[dict[str, Any]] = []
    cache = getattr(engine, "cache", None) or getattr(engine.trader, "cache", None)
    if cache is None:
        errors.append("terminal_state: cache unavailable")
    else:
        try:
            for order in list(cache.orders() or []):
                client_order_id = str(getattr(order, "client_order_id", ""))
                if not client_order_id:
                    raise ValueError("订单缺少 client_order_id")
                orders.append(
                    {
                        "client_order_id": client_order_id,
                        "strategy_id": str(getattr(order, "strategy_id", "")),
                        "instrument_id": str(getattr(order, "instrument_id", "")),
                        "side": str(getattr(order, "side", "")),
                        "order_type": str(getattr(order, "order_type", "")),
                        "status": str(getattr(order, "status", "")),
                        "time_in_force": str(getattr(order, "time_in_force", "")),
                        "quantity": _snapshot_num(getattr(order, "quantity", None)),
                        "filled_qty": _snapshot_num(getattr(order, "filled_qty", None)),
                        "leaves_qty": _snapshot_num(getattr(order, "leaves_qty", None)),
                        "price": _snapshot_num(getattr(order, "price", None)),
                        "avg_px": _snapshot_num(getattr(order, "avg_px", None)),
                        "ts_created_ns": int(getattr(order, "ts_created", 0) or 0),
                        "ts_last_ns": int(
                            getattr(order, "ts_last", getattr(order, "ts_event", 0)) or 0
                        ),
                        "event_count": len(_maybe_call(getattr(order, "events", None)) or []),
                    }
                )
            orders.sort(key=lambda item: (item["client_order_id"], item["instrument_id"]))
        except Exception as exc:
            errors.append(f"terminal_state.orders: {type(exc).__name__}: {exc}")
            orders = []

        try:
            for position in list(cache.positions() or []):
                position_id = str(getattr(position, "id", getattr(position, "position_id", "")))
                if not position_id:
                    raise ValueError("持仓缺少 position_id")
                positions.append(
                    {
                        "position_id": position_id,
                        "strategy_id": str(getattr(position, "strategy_id", "")),
                        "instrument_id": str(getattr(position, "instrument_id", "")),
                        "side": str(getattr(position, "side", "")),
                        "entry": str(getattr(position, "entry", "")),
                        "quantity": _snapshot_num(getattr(position, "quantity", None)),
                        "peak_qty": _snapshot_num(getattr(position, "peak_qty", None)),
                        "avg_px_open": _snapshot_num(getattr(position, "avg_px_open", None)),
                        "avg_px_close": _snapshot_num(getattr(position, "avg_px_close", None)),
                        "realized_pnl": _snapshot_num(getattr(position, "realized_pnl", None)),
                        "is_open": bool(_maybe_call(getattr(position, "is_open", False))),
                        "ts_opened_ns": int(getattr(position, "ts_opened", 0) or 0),
                        "ts_last_ns": int(getattr(position, "ts_last", 0) or 0),
                    }
                )
            positions.sort(key=lambda item: (item["position_id"], item["instrument_id"]))
        except Exception as exc:
            errors.append(f"terminal_state.positions: {type(exc).__name__}")
            positions = []

    try:
        accounts = _cache_accounts(engine)
        if not accounts:
            errors.append("terminal_state.cash: no accounts")
        for account in accounts:
            account_id = str(getattr(account, "id", ""))
            if not account_id:
                raise ValueError("账户缺少 account_id")
            venue = account_id.split("-", 1)[0]
            balances = _maybe_call(getattr(account, "balances", None)) or {}
            items = (
                list(balances.items())
                if isinstance(balances, Mapping)
                else [(getattr(balance, "currency", ""), balance) for balance in balances]
            )
            for currency, balance in items:
                cash.append(
                    {
                        "account_id": account_id,
                        "venue": venue,
                        "currency": str(currency),
                        "total": _snapshot_num(getattr(balance, "total", None)),
                        "free": _snapshot_num(getattr(balance, "free", None)),
                        "locked": _snapshot_num(getattr(balance, "locked", None)),
                    }
                )
        cash.sort(key=lambda item: (item["account_id"], item["currency"]))
    except Exception as exc:
        errors.append(f"terminal_state.cash: {type(exc).__name__}")
        cash = []

    final_equity = None
    if equity_curve:
        try:
            final_equity = _snapshot_num(equity_curve[-1].get("value"))
        except ValueError as exc:
            errors.append(f"terminal_state.equity: {type(exc).__name__}")
    else:
        errors.append("terminal_state.equity: empty curve")
    return {
        "complete": not errors,
        "errors": sorted(set(errors)),
        "orders": orders,
        "cash": cash,
        "positions": positions,
        "equity": {"final_value": final_equity, "points": len(equity_curve)},
    }


def _strategy_id_of_fill(fill: Any) -> str:
    """从 OrderFilled 事件抽取 strategy_id; 取不到回退 'UNKNOWN'."""
    sid = getattr(fill, "strategy_id", None)
    if sid is None:
        return "UNKNOWN"
    return str(sid)


def _maybe_call(x: Any) -> Any:
    """R-BT-03: NT 基类方法在实现类里可能被同名 list/dict 属性遮蔽，双兼容。"""
    return x() if callable(x) else x


def _account_state_total(ev: Any) -> float | None:
    """从 AccountState 事件聚合账户总值（R-BT-03：NT 新版账户事件结构）。"""
    bals = _maybe_call(getattr(ev, "balances", None))
    if not bals:
        return None
    total = 0.0
    for b in bals:
        t = getattr(b, "total", None)
        if t is None:
            return None
        total += float(getattr(t, "value", t))
    return total


# ── 净值口径权益曲线重建 + 回撤/年化派生 (G2/G1 修复, 2026-09-16) ───────────


def _collect_bar_price_series(engine: Any) -> dict[str, list[tuple[int, float]]]:
    """收集每个标的的 bar 收盘价序列 ``{iid: [(ts_ns, close), ...]}``(按时间升序)。

    G2 修复用: 旧权益曲线只含账户现金余额, 不含持仓市值 —— 买入瞬间会凭空
    "跳水"(少掉建仓成本)、持仓期浮动盈亏完全不可见、回测结束仍持仓时末点漏
    市值(总收益虚亏)。这里取回逐根 bar 价格, 供按 bar 时间轴做 mark-to-market。

    取不到 bar(如 tick 级回测, 数据不产 bar)时返回空 dict, 调用方回退旧口径。
    """
    out: dict[str, list[tuple[int, float]]] = {}
    try:
        cache = getattr(engine, "cache", None)
        if cache is None:
            return out
        bar_types_fn = getattr(cache, "bar_types", None)
        bars_fn = getattr(cache, "bars", None)
        if not callable(bar_types_fn) or not callable(bars_fn):
            return out
        # rc7: Cache.bar_types() 必填 aggregation_source；EXTERNAL/INTERNAL 都要覆盖
        # （add_data 的外部分钟 bar 是 EXTERNAL，引擎内部聚合 bar 是 INTERNAL）。
        from nautilus_trader.model import AggregationSource

        _bar_types: list[Any] = []
        for _src in (AggregationSource.EXTERNAL, AggregationSource.INTERNAL):
            try:
                _bar_types.extend(bar_types_fn(_src) or [])
            except TypeError:
                _logger.debug("[backtest] bar_types(%s) 读取失败", _src, exc_info=True)
        for bar_type in _bar_types:
            iid = str(getattr(bar_type, "instrument_id", ""))
            if not iid:
                continue
            try:
                bars = bars_fn(bar_type) or []
            except Exception:
                _logger.debug("[backtest] 跳过无法读取的 bar_type %s", bar_type, exc_info=True)
                continue
            series = out.setdefault(iid, [])
            for bar in bars:
                try:
                    series.append((int(bar.ts_event), float(bar.close)))
                except (AttributeError, TypeError, ValueError):
                    _logger.debug("对象属性读取失败，跳过该条", exc_info=True)
                    continue
        for iid in list(out):
            deduped = sorted(set(out[iid]))
            if deduped:
                out[iid] = deduped
            else:
                del out[iid]
    except Exception as e:
        _logger.debug("[backtest] bar 价格序列收集失败: %s", e)
    return out


def _rebuild_net_equity_curve(
    *,
    price_series: dict[str, list[tuple[int, float]]],
    cash_points: list[tuple[int, float]],
    position_events: list[tuple[int, str, float]],
    initial_value: float,
) -> list[dict[str, Any]]:
    """按 bar 时间轴逐点重建【净值】权益曲线。

    ``净值(ts) = 现金余额(ts) + Σ_i 持仓量_i(ts) × 最新价_i(ts)``

    - 现金取账户事件(权威值, 已含 NT 佣金), 按时间前向填充;
    - 持仓量由成交流水累计(BUY 加、SELL 减);
    - 价格对每根 bar 前向填充; 某标的尚无价格时该持仓不计入(不假设成本价,
      避免把未 mark 的持仓算成"零浮盈"而污染曲线)。

    返回空 list 表示数据不足(无 bar), 调用方应回退旧口径。
    """
    if not price_series:
        return []
    timeline = sorted({ts for series in price_series.values() for ts, _px in series})
    if not timeline:
        return []

    cash_sorted = sorted(cash_points, key=lambda x: x[0])
    pos_sorted = sorted(position_events, key=lambda x: x[0])
    ptr: dict[str, int] = {iid: 0 for iid in price_series}
    last_px: dict[str, float] = {}

    ci = 0
    pi = 0
    cash = float(initial_value)
    holdings: dict[str, float] = {}
    out: list[dict[str, Any]] = []
    prev: float | None = None

    for ts in timeline:
        while ci < len(cash_sorted) and cash_sorted[ci][0] <= ts:
            cash = float(cash_sorted[ci][1])
            ci += 1
        while pi < len(pos_sorted) and pos_sorted[pi][0] <= ts:
            _ts, symbol, signed_qty = pos_sorted[pi]
            holdings[symbol] = holdings.get(symbol, 0.0) + float(signed_qty)
            pi += 1
        for iid, series in price_series.items():
            j = ptr[iid]
            n = len(series)
            while j < n and series[j][0] <= ts:
                last_px[iid] = series[j][1]
                j += 1
            ptr[iid] = j

        nav = cash
        for symbol, qty in holdings.items():
            if qty == 0.0:
                continue
            px = last_px.get(symbol)
            if px is not None:
                nav += qty * px

        out.append(
            {
                "time": ts // 1_000_000,
                "value": nav,
                "pnl": 0.0 if prev is None else nav - prev,
            }
        )
        prev = nav
    return out


def _derive_risk_metrics(equity_curve: list[dict[str, Any]]) -> dict[str, float]:
    """从净值曲线派生总收益 / 回撤 / 年化 / Calmar 四项(G1/G2 修复, 2026-09-16)。

    口径(四项**同源同基** —— 都以曲线首点为基准、末点为终值, 因此彼此自洽):
      * ``total_return_pct``      —— ``末点/首点 − 1`` 的百分数。净值曲线的唯一权威
        派生口径; 覆盖上游 NT ``PnL% (total)`` 的现金口径(见下方实测根因);
      * ``max_drawdown_pct``      —— 逐点收益喂 NT ``MaxDrawdown``, 转百分数
        负值域(与 ``DEFAULT_METRIC_THRESHOLDS`` 声明一致: -20 表示 20% 回撤);
      * ``annualized_return_pct`` —— 首尾净值按实际跨度年化(365 日历日),
        跨度不足 1 天不做年化(避免 ``(1+r) ** 365`` 量级爆炸), 百分数;
      * ``calmar_ratio``          —— 年化收益 / |最大回撤|, 回撤为 0 时不产出。

    为什么必须自己派生(实测根因, 2026-09-16):
      * ``max_drawdown_pct`` / ``annualized_return_pct`` / ``calmar_ratio`` 三项恒缺 ——
        NT ``PortfolioAnalyzer._statistics`` 初始为空, 且回撤不在
        ``get_performance_stats_*`` 的返回集内(其内部走 ``_calculate_returns_stats``,
        只含 Sharpe/Sortino/波动率等)。后果: report 核心指标表只渲染 5 项(设计 8 项)、
        hyperopt 的 calmar 目标恒 None、SOP 的 P1/P2/P4/P5 四项 MDD 判据全部无数据。
      * ``total_return_pct`` 取自 NT ``get_performance_stats_pnls()["PnL% (total)"]``,
        而它用**账户余额**做终值。CASH 账户下余额即纯现金, **不含持仓市值** ——
        收盘仍持仓时该值系统性偏低。实测(合成数据: 本金 1,000,000, 10,000 股 @10.0075
        建仓持有到收盘, 收盘价 11.00): NT 给 ``PnL% (total) = -10.0075``,
        而 ``portfolio.equity() = 1,009,925``(真值 +0.99%) —— 一个盈利策略被报成
        -10%, 且该键被 hyperopt 目标(``_VALID_OBJECTIVES``)、baseline 棘轮
        (``_METRIC_DIRECTION``)、报告表、``DEFAULT_METRIC_THRESHOLDS`` 共同消费,
        会直接误导选参与基线判定。故以净值曲线为唯一权威源覆盖之。
    """
    vals = [float(p["value"]) for p in equity_curve if "value" in p]
    if len(vals) < 2:
        return {}
    out: dict[str, float] = {}

    # 总收益: 末点 / 首点 - 1 (与下面两项同基, 保证报告内部自洽)
    if vals[0] > 0:
        out["total_return_pct"] = round((vals[-1] / vals[0] - 1.0) * 100, 6)

    # 最大回撤: 复用 common.portfolio_stats 的 NT MaxDrawdown 封装(唯一实现)
    returns = [
        (vals[i] - vals[i - 1]) / vals[i - 1] for i in range(1, len(vals)) if vals[i - 1] > 0
    ]
    if returns:
        try:
            from my_trader_pkg.common.portfolio_stats import calc_max_drawdown

            mdd = calc_max_drawdown(returns)
            if mdd is not None and _math.isfinite(float(mdd)):
                out["max_drawdown_pct"] = round(float(mdd) * 100, 6)
        except Exception as e:
            _logger.debug("[backtest] max_drawdown 派生失败: %s", e)

    # 年化收益: 按首尾时间跨度年化
    t0 = int(equity_curve[0].get("time", 0))
    t1 = int(equity_curve[-1].get("time", 0))
    if vals[0] > 0 and t1 > t0:
        days = (t1 - t0) / 86_400_000.0
        total = vals[-1] / vals[0] - 1.0
        try:
            ann = total if days < 1.0 else (1.0 + total) ** (365.0 / days) - 1.0
            if _math.isfinite(ann):
                out["annualized_return_pct"] = round(ann * 100, 6)
        except (OverflowError, ValueError, ZeroDivisionError):
            _logger.debug("年化收益计算溢出/非法，该指标留空", exc_info=True)
            pass

    # Calmar = 年化收益 / |最大回撤|
    ann_pct = out.get("annualized_return_pct")
    mdd_pct = out.get("max_drawdown_pct")
    if ann_pct is not None and mdd_pct:
        out["calmar_ratio"] = round(ann_pct / abs(mdd_pct), 6)
    return out


def collect_results(
    engine: Any,
    strategy_instance: Any = None,
    strategy_specs: list[dict] | None = None,
    *,
    native_stamp_tax_rates: Mapping[str, float] | None = None,
) -> dict[str, Any]:
    native_rates: dict[str, float] = {}
    for key, value in (native_stamp_tax_rates or {}).items():
        try:
            rate = float(value)
        except (TypeError, ValueError) as exc:
            raise BacktestConfigRejected(f"原生印花税率必须为有限数值: {key}={value!r}") from exc
        if not _math.isfinite(rate) or not 0.0 <= rate <= 1.0:
            raise BacktestConfigRejected(f"原生印花税率必须位于 [0, 1]: {key}={value!r}")
        native_rates[str(key).upper()] = rate
    # BUG-BT-620 (2026-09-17): 多账户权益曲线归并.
    # 旧实现 `account = _accts[0]` 在多 venue 回测(SSE/SZSE 各一个 CashAccount)
    # 下**只取第 0 个账户**重建曲线 → 其余 venue 的起始资金与全部盈亏都不进曲线,
    # total_return_pct / max_drawdown_pct / Sharpe 系统性失真; 且起点只取单个
    # base_ccy → 多币种起点偏低. 现逐账户预取「起始总额(全币种) + 事件流」, 按
    # ts_event **归并**到单一时间轴(每账户用自身最新状态 forward-fill), 曲线点 =
    # Σ 各账户最新总额; 起点 = Σ 各账户 starting_balances 全部币种总额.
    _equity_curve_diag: dict[str, Any] = {
        "accounts": 0,
        "venues": [],
        "currencies_starting": {},
        "starting_total": 0.0,
        "skipped_events": 0,
        "failed_accounts": [],
    }
    try:
        # R-BT-03 修复 (2026-07-26): NT API 漂移 — 旧链
        # trader.generate_account_report(engine.run_state_id).starting_balances/
        # balance_updates 全部不存在 (方法签名变为 (venue, account_id) 且返回
        # DataFrame)。改从 cache.accounts() 的账户对象重建权益曲线:
        # starting_balances() 起点 + account.events() 逐事件总值.
        equity_curve = []
        prev_value = None
        _accts = _cache_accounts(engine)
        if not _accts:
            raise RuntimeError("backtest cache 无账户对象")

        # 逐账户预取: 起始总额 + (ts_ms, total) 事件序列
        _acct_streams: list[tuple[list[tuple[int, float]], float]] = []
        for _idx, _acct in enumerate(_accts):
            try:
                _starting = _maybe_call(_acct.starting_balances) or {}
                _start_total = 0.0
                _ccy_start: dict[str, float] = {}
                for _ccy, _amt in _starting.items():
                    try:
                        _v = float(getattr(_amt, "value", _amt))
                    except (TypeError, ValueError):
                        _logger.debug("数值转换失败，该指标留空", exc_info=True)
                        continue
                    if _math.isnan(_v) or _math.isinf(_v):
                        continue
                    _start_total += _v
                    _ck = str(_ccy)
                    _ccy_start[_ck] = _ccy_start.get(_ck, 0.0) + _v
                # venue 标识: NT 部分版本 CashAccount 不暴露 .venue → 退回
                # account.id (AccountId 形如 {venue}-{code}; get_issuer() 是
                # **方法**须调用). 保证 len(venues) == accounts 不变量恒成立。
                _venue = getattr(_acct, "venue", None)
                if _venue is None:
                    _acct_id = getattr(_acct, "id", None)
                    _issuer = getattr(_acct_id, "get_issuer", None)
                    if callable(_issuer):
                        try:
                            _venue = _issuer()
                        except Exception:
                            _venue = None
                    if not _venue and _acct_id is not None:
                        _venue = str(_acct_id).split("-", 1)[0]

                _stream: list[tuple[int, float]] = []
                _skipped = 0
                for _ev in list(_maybe_call(_acct.events) or []):
                    _total = _account_state_total(_ev)
                    _ts = getattr(_ev, "ts_event", None)
                    if _total is None or _ts is None:
                        _skipped += 1
                        continue
                    _total = float(_total)
                    if _math.isnan(_total) or _math.isinf(_total):
                        _skipped += 1
                        continue
                    _stream.append((int(_ts / 1_000_000), _total))

                # 本账户**全部**预取成功后才原子提交 diag —— 失败账户不得污染
                # 起点总额 / 币种口径 / venue 计数(否则 len(venues) != accounts,
                # 且曲线起点会含一个未纳入曲线的账户资金 → 自相矛盾)。
                _acct_streams.append((_stream, _start_total))
                _equity_curve_diag["accounts"] += 1
                _equity_curve_diag["starting_total"] += _start_total
                _equity_curve_diag["skipped_events"] += _skipped
                for _ck, _cv in _ccy_start.items():
                    _equity_curve_diag["currencies_starting"][_ck] = (
                        _equity_curve_diag["currencies_starting"].get(_ck, 0.0) + _cv
                    )
                _equity_curve_diag["venues"].append(str(_venue) if _venue else f"#{_idx}")
            except Exception as e:
                _equity_curve_diag["failed_accounts"].append(f"acct[{_idx}]: {e}")
                _logger.warning("[backtest] BUG-BT-620: 账户[%d] 权益流预取失败: %s", _idx, e)

        if not _acct_streams:
            raise RuntimeError("backtest 全部账户权益流预取失败")

        # 多路归并: 每账户各自 forward-fill 最新状态, 曲线点 = Σ 最新总额
        _sizes = [len(s) for s, _ in _acct_streams]
        _ii = [0] * len(_acct_streams)
        _last = [st for _, st in _acct_streams]
        _first_ts = min((s[0][0] for s, _ in _acct_streams if s), default=0)
        equity_curve.append(
            {"time": _first_ts, "value": _equity_curve_diag["starting_total"], "pnl": 0}
        )
        prev_value = _equity_curve_diag["starting_total"]
        while True:
            _cands = [s[_ii[j]][0] for j, (s, _) in enumerate(_acct_streams) if _ii[j] < _sizes[j]]
            if not _cands:
                break
            _t = min(_cands)
            for j, (s, _) in enumerate(_acct_streams):
                while _ii[j] < _sizes[j] and s[_ii[j]][0] == _t:
                    _last[j] = s[_ii[j]][1]
                    _ii[j] += 1
            _total = sum(_last)
            if _math.isnan(_total) or _math.isinf(_total):
                continue
            equity_curve.append(
                {
                    "time": _t,
                    "value": _total,
                    "pnl": _total - prev_value if prev_value is not None else 0,
                }
            )
            prev_value = _total
    except Exception as e:
        _logger.warning(f"提取 equity_curve 失败: {e}")
        equity_curve = []
        _equity_curve_diag["error"] = str(e)
        _equity_curve_diag["equity_curve_empty"] = True

    collection_errors: list[str] = []
    trades = []
    total_fees = 0.0
    # BUG-H2-301 (2026-08-17): 单独累计尚未进入 NT 的印花税残差与过户费,
    # auto 模式下 NT 已净佣金时只补扣这部分, 不重复扣除原生印花税.
    total_non_comm_fees = 0.0
    total_estimated_non_comm_fees = 0.0
    # D4 口径标注 (2026-08-05): trades 源从旧版逐笔 fill (Trader.fills) 变为
    # 聚合订单行 (cache.orders(), avg_px/filled_qty) 后, winrate 等 FIFO 配对
    # 指标的分母口径随之变化; 在 metrics 中标注粒度供前端展示口径说明.
    trades_granularity = "unknown"
    nt_commission_sum = 0.0
    try:
        # R-BT-03 修复 (2026-07-26): NT API 漂移 — Trader.fills 已不存在,
        # 成交明细改从 cache.orders() 取成交订单 (filled_qty>0 过滤被拒单).
        # rc7: Trader.fills / Cache.orders() 均已移除；真实成交读面 =
        # BacktestEngine.generate_fills_report()（每笔 fill 一行，含 commission）。
        _fills_df = engine.generate_fills_report()
        _fills_src = _fills_df.to_dict("records") if _fills_df is not None else []
        trades_granularity = "fill"
        # D3: 汇总 NT 实际佣金（rc7 fills 报告 commission 列为 Money/None）。
        for _row in _fills_src:
            _comm0 = _row.get("commission")
            if _comm0 is not None:
                parsed_commission = _coerce_nt_money(_comm0)
                if parsed_commission is None:
                    _logger.debug("[backtest] 无法解析 fill commission，佣金汇总跳过该笔")
                else:
                    nt_commission_sum += parsed_commission[0]
        for fill in _fills_src:
            px = float(fill.get("last_px") or 0.0)
            qty = float(fill.get("last_qty") or 0.0)
            inst_id = str(fill.get("instrument_id") or "")
            side = str(fill.get("order_side") or "")
            _ts_raw = fill.get("ts_event")
            if hasattr(_ts_raw, "value"):  # pandas.Timestamp（DataFrame.to_dict 默认值）
                t_ms = int(_ts_raw.value) // 1_000_000
            else:
                t_ms = int(_ts_raw or 0) // 1_000_000
            fee, estimated_stamp_tax, transfer_fee = _estimate_backtest_fee_breakdown(
                px, qty, side, inst_id
            )
            estimated_non_comm = min(estimated_stamp_tax + transfer_fee, fee)
            venue = inst_id.rsplit(".", 1)[-1].upper() if "." in inst_id else ""
            native_rate = native_rates.get(inst_id.upper(), native_rates.get(venue))
            native_stamp_tax = (
                px * qty * native_rate
                if native_rate is not None and side.upper() == "SELL"
                else 0.0
            )
            fee_non_comm = (
                max(0.0, estimated_stamp_tax - native_stamp_tax) + transfer_fee
                if native_rate
                else estimated_non_comm
            )
            nt_commission = 0.0
            nt_commission_currency = "CNY"
            _comm = fill.get("commission")
            if _comm is not None:
                parsed_commission = _coerce_nt_money(_comm)
                if parsed_commission is not None:
                    nt_commission, parsed_currency = parsed_commission
                    if parsed_currency is not None:
                        nt_commission_currency = parsed_currency
                else:
                    _logger.debug("[backtest] 无法解析单笔 fill commission，按 0 记录")
            total_fees += fee
            total_non_comm_fees += fee_non_comm
            total_estimated_non_comm_fees += estimated_non_comm
            # V2.9.1: 携带 strategy_id, 用于多策略并发回测时分组归因
            strat_id = str(fill.get("strategy_id") or "")
            trades.append(
                {
                    "time": t_ms,
                    "symbol": inst_id,
                    "side": side,
                    "price": px,
                    "quantity": qty,
                    "fee": round(fee, 4),
                    "fee_basis": "estimated",
                    "nt_commission": nt_commission,
                    "nt_commission_currency": nt_commission_currency,
                    "non_comm_fee": round(fee_non_comm, 4),
                    "estimated_non_comm_fee": round(estimated_non_comm, 4),
                    "native_stamp_tax": round(native_stamp_tax, 4),
                    "strategy_id": strat_id,
                }
            )
    except Exception as e:
        collection_errors.append(f"trades: {type(e).__name__}")
        _logger.warning(f"提取 trades 失败: {e}")

    # ── G2 修复 (2026-09-16): 净值口径权益曲线 ──────────────────────────────
    # 上面的 equity_curve 由 account.events() 重建, 而账户事件的 balances 只有
    # 【货币余额】(CASH 账户即纯现金), 不含持仓市值。实测后果:
    #   * 买入 1000 股 @10.00 后曲线立刻从 1,000,000 掉到 990,000(买一次"跳"一次);
    #   * 持仓期浮动盈亏完全不可见(1687 根 bar 的持仓波动压成平点);
    #   * 回测结束仍持仓时末点漏市值 —— 价格恒 10.00、买入后不卖的场景末点为
    #     990,000 而真实净值 1,000,000, 报告显示 -1.00% 总收益(真实 +0.00%)。
    # 现改用 bar 价格逐点 mark-to-market 重建 净值 = 现金 + Σ持仓×最新价。
    # 取不到 bar(如 tick 级回测, 数据不产 bar)时保持旧口径, 不阻断主流程。
    try:
        _price_series = _collect_bar_price_series(engine)
        if _price_series and equity_curve:
            # BUG-BT-620 (2026-09-17): 净值口径的现金流同样须**多账户归并** ——
            # 旧实现取 _accts2[0] 单账户, 与上面的曲线是同一处失真源的第二个
            # 出口(G2 市值化会把单账户现金流再变成净值曲线, 缺陷被"继承").
            _accts2 = _cache_accounts(engine)
            _first_ts_ms = int(equity_curve[0].get("time", 0))
            _first_value = float(equity_curve[0].get("value", 0.0))
            _cash_points: list[tuple[int, float]] = [(_first_ts_ms * 1_000_000, _first_value)]
            # G2 种子对齐（G2 EXEC-B 独立审计 2026-09-28）: 与 G1 主归并（BUG-BT-620
            # 修复段）同三件纪律 —— 此前 G2 拷贝漏掉:
            #   ① 每账户种子 = 自身 starting 总额而非 0.0（各 venue 首个账户事件
            #      ts 错开时, 早段把未出事件账户按 0 现金合并, nav 头部凭空跳水）;
            #   ② 零事件账户保留在合并面（否则其 starting 现金从 nav 整体消失,
            #      多 venue 下回撤/收益指标系统性失真 —— 正是 BT-620 要修的失真
            #      在第二出口复发）;
            #   ③ 事件值 NaN/Inf 过滤（NaN 入任一账户流 → sum→NaN → nav 全烂,
            #      G1 同款过滤）。
            _cash_streams: list[tuple[list[tuple[int, float]], float]] = []
            for _acct2 in _accts2:
                _start_total2 = 0.0
                for _amt2 in (_maybe_call(_acct2.starting_balances) or {}).values():
                    try:
                        _v2 = float(getattr(_amt2, "value", _amt2))
                    except (TypeError, ValueError):
                        _logger.debug("G2 起始余额数值转换失败，跳过该币种", exc_info=True)
                        continue
                    if _math.isnan(_v2) or _math.isinf(_v2):
                        continue
                    _start_total2 += _v2
                _s2: list[tuple[int, float]] = []
                for _ev in list(_maybe_call(_acct2.events) or []):
                    _cash = _account_state_total(_ev)
                    if _cash is None:
                        continue
                    _ts2 = getattr(_ev, "ts_event", None)
                    if _ts2 is None:
                        continue
                    _cf2 = float(_cash)
                    if _math.isnan(_cf2) or _math.isinf(_cf2):
                        continue
                    _s2.append((int(_ts2), _cf2))
                _cash_streams.append((_s2, _start_total2))
            if _cash_streams:
                _sz2 = [len(s) for s, _ in _cash_streams]
                _i2 = [0] * len(_cash_streams)
                _last2 = [st for _, st in _cash_streams]
                while True:
                    _c2 = [
                        s[_i2[j]][0] for j, (s, _) in enumerate(_cash_streams) if _i2[j] < _sz2[j]
                    ]
                    if not _c2:
                        break
                    _t2 = min(_c2)
                    for j, (s, _) in enumerate(_cash_streams):
                        while _i2[j] < _sz2[j] and s[_i2[j]][0] == _t2:
                            _last2[j] = s[_i2[j]][1]
                            _i2[j] += 1
                    _cash_points.append((_t2, sum(_last2)))
            _pos_events: list[tuple[int, str, float]] = []
            for _tr in trades:
                # trades 元素是异构 dict, mypy 把值推断成 object → `float(...)`/`int(...)`
                # 会报 arg-type / call-overload。先落到显式 Any 再窄化; 不用
                # 不写内联类型忽略注释 —— 那会顶破 quality-ratchet 的 type_ignore 天花板。
                _qty_raw: Any = _tr.get("quantity")
                try:
                    _qty = float(_qty_raw or 0.0)
                except (TypeError, ValueError):
                    _logger.debug("数值转换失败，跳过该条", exc_info=True)
                    continue
                if _qty == 0.0:
                    continue
                _side = str(_tr.get("side", "")).upper()
                _signed = _qty if _side == "BUY" else (-_qty if _side == "SELL" else 0.0)
                if _signed == 0.0:
                    continue
                _time_raw: Any = _tr.get("time", 0)
                _pos_events.append(
                    (int(_time_raw) * 1_000_000, str(_tr.get("symbol", "")), _signed)
                )
            _nav_curve = _rebuild_net_equity_curve(
                price_series=_price_series,
                cash_points=_cash_points,
                position_events=_pos_events,
                initial_value=_first_value,
            )
            if _nav_curve:
                equity_curve = _nav_curve
    except Exception as e:
        _logger.warning(f"净值口径权益曲线重建失败, 回退现金口径: {e}")

    # 旧实现：把 total_fees 平均扣减到每个 equity 点(含起始点)，会污染初始
    # 资金、扭曲 total_return_pct/sharpe 等指标.改为按 trade.time 把每笔
    # 手续费精确累计到首个 ts >= trade.time 的曲线点；起始点不受影响.
    # M-09 修复 (2026-07-16): 加边界保护 —— 按时间排序的首个曲线点为初始资金点,
    # 无前值对比, 跳过扣减, 避免起始点被首笔交易费用污染导致 total_return_pct 失真.
    # D3 修复 (2026-08-05): 双重扣费治理 —— NT BacktestEngine 的 CashAccount
    # 余额在 instrument 配置费率后已净佣金 (实测: 买卖同价往返 1000 股@千一,
    # 账户 final total = 初始 − 20.02 佣金). 若此处再扣 CommissionManager 估算费
    # 即双重扣费. 默认 auto 模式: NT 实际佣金 > 0 → 跳过估算费扣减;
    # 可用 env MT_BACKTEST_EQUITY_FEE_DEDUCTION=apply/skip 强制切换.
    # BUG-H2-301 (2026-08-17): auto 模式 NT 已净佣金时只补扣未进入 NT 的
    # 印花税残差/过户费（此前整体跳过 → 卖方费用系统性缺失）.
    _fee_mode = env_str("MT_BACKTEST_EQUITY_FEE_DEDUCTION", "auto").strip().lower()
    if _fee_mode not in _EQUITY_FEE_MODES:
        _logger.warning("[backtest] 未知 MT_BACKTEST_EQUITY_FEE_DEDUCTION=%s, 回退 auto", _fee_mode)
        _fee_mode = "auto"
    if _fee_mode == "auto":
        # NT 已净佣金 → 只补扣非佣金部分; 未净佣金 → 扣全量估算费 (旧行为)
        _use_non_comm = nt_commission_sum > 0
        _deduct_total = total_non_comm_fees if _use_non_comm else total_fees
    elif _fee_mode == "apply":
        _use_non_comm = False
        _deduct_total = total_fees
    else:  # skip
        _use_non_comm = False
        _deduct_total = 0.0
    if _use_non_comm and total_non_comm_fees > 0:
        _logger.info(
            "[backtest] BUG-H2-301: NT 已净佣金=%.4f, 补扣印花税/过户费=%.4f (估算总额=%.4f)",
            nt_commission_sum,
            total_non_comm_fees,
            total_fees,
        )
    if _deduct_total > 0 and equity_curve and trades:
        sorted_curve_idx = sorted(
            range(len(equity_curve)), key=lambda i: equity_curve[i].get("time", 0)
        )
        cumulative_fee = 0.0
        sorted_trades = sorted(trades, key=lambda t: t.get("time", 0))  # type: ignore[arg-type, return-value]
        trade_iter = iter(sorted_trades)
        next_trade = next(trade_iter, None)
        # M-09: 起始点 idx == sorted_curve_idx[0] (按时间最早) 跳过扣减
        first_idx = sorted_curve_idx[0] if sorted_curve_idx else -1
        for idx in sorted_curve_idx:
            if idx == first_idx:
                # 起始点无前值对比, 保留原始初始资金, 不扣减累计费用
                continue
            ts_ms = equity_curve[idx].get("time", 0)
            while next_trade is not None and next_trade.get("time", 0) <= ts_ms:
                _fee_key = "non_comm_fee" if _use_non_comm else "fee"
                cumulative_fee += float(cast(Any, next_trade.get(_fee_key, 0.0)))
                next_trade = next(trade_iter, None)
            equity_curve[idx]["value"] = max(equity_curve[idx]["value"] - cumulative_fee, 0.0)

    # V2.8: PortfolioAnalyzer 完整 dump (修复了 dict-当 list 迭代 bug)
    # G-08: value 类型放宽为 Any —— rolling_*_60d 滚动指标为 list[float | None].
    metrics: dict[str, Any] = _collect_portfolio_stats(engine)

    # 关键派生指标统一别名 (兼容前端旧 key 名)
    def _grab(*candidates: str) -> float | None:
        lower_map = {k.lower(): v for k, v in metrics.items()}
        for c in candidates:
            # G-08: metrics 可能含 list 值 (rolling_*_60d 序列), 仅接受数值 ——
            # 否则 "sharpe" 子串误匹配 "rolling_sharpe_60d" 后 float(list) TypeError.
            v_exact = lower_map.get(c.lower())
            if isinstance(v_exact, (int, float)):
                return float(v_exact)
            for k_lower, v in lower_map.items():
                if c.lower() in k_lower and isinstance(v, (int, float)):
                    return float(v)
        return None

    alias_pairs: dict[str, tuple[str, ...]] = {
        "sharpe_ratio": ("sharpe_ratio", "sharpe"),
        "sortino_ratio": ("sortino_ratio", "sortino"),
        "max_drawdown_pct": ("max_drawdown_pct", "max drawdown"),
        "win_rate_pct": ("win_rate_pct", "win rate"),
        "profit_factor": ("profit_factor", "profit factor"),
        "total_return_pct": ("total_return_pct", "pnl% (total)"),
        "annualized_return_pct": ("annualized_return_pct", "annual return", "ann_return"),
        "annualized_volatility_pct": ("annualized_volatility_pct", "annual volatility"),
        "expectancy": ("expectancy",),
        "avg_winner": ("avg winner", "average winner"),
        "avg_loser": ("avg loser", "average loser"),
        "largest_winner": ("largest winner",),
        "largest_loser": ("largest loser",),
    }
    for canonical, candidates in alias_pairs.items():
        if canonical not in metrics:
            v = _grab(*candidates)
            if v is not None:
                metrics[canonical] = round(v, 6)

    # G-08 (2026-07-17): 滚动指标在 analyzer 主路径补算, 保证产出
    # rolling_*_60d 序列供前端 RollingMetricsChart.
    if "rolling_sharpe_60d" not in metrics and len(equity_curve) >= 60:
        try:
            raw_values = [float(p["value"]) for p in equity_curve]
            metrics["rolling_sharpe_60d"] = compute_rolling_sharpe(
                raw_values, window=60, risk_free_rate=_RISK_FREE_RATE
            )
            metrics["rolling_return_60d"] = compute_rolling_return(
                raw_values, window=60, annualize=True
            )
        except Exception as e:
            _logger.debug("[backtest] rolling metrics 补算失败: %s", e)

    # NT 复用收敛 (2026-08-21): var_95/cvar_95/var_99/cvar_99 不再手写分位点,
    # 委托 NT pyo3 原生 ValueAtRisk/ExpectedShortfall (历史模拟法)。
    _vc_metrics = _compute_var_cvar_metrics(calc_daily_returns(equity_curve))
    if is_unknown(_vc_metrics):
        # 读失败/能力缺失 ≠ 「本就没有该指标」：留痕, 不让风险面板静默少四个键。
        _logger.warning("[backtest] VaR/CVaR 指标不可用: %s", _vc_metrics.reason)
    else:
        metrics.update(_vc_metrics)

    # ── G1 修复 (2026-09-16): 总收益/回撤/年化/Calmar 派生 ───────────────────
    # 这四项一律以【净值曲线】为唯一权威源 —— 上游 NT analyzer 的同名键要么不存在
    # (max_drawdown_pct / annualized_return_pct / calmar_ratio 恒缺, 见 _derive_risk_metrics
    # docstring), 要么口径互斥 (total_return_pct 走账户现金余额, 收盘仍持仓时系统性偏低
    # —— 实测盈利策略被报成 -10%)。若上游给的值与净值口径不同, 记 INFO 留痕后以净值
    # 口径覆盖, 避免同一份结果里两个口径并存(报告自相矛盾 / hyperopt 选参被误导)。
    for _mk, _mv in _derive_risk_metrics(equity_curve).items():
        _upstream = metrics.get(_mk)
        if isinstance(_upstream, (int, float)) and abs(float(_upstream) - _mv) > 0.01:
            _logger.info(
                "[backtest] 指标 %s 上游=%s 净值口径=%s, 以净值口径为准",
                _mk,
                _upstream,
                _mv,
            )
        metrics[_mk] = _mv

    metrics["total_trades"] = len(trades)
    metrics["iteration_count"] = engine.iteration
    # D4 口径标注: trades 粒度 + D3 费用扣减策略, 供前端展示口径说明.
    metrics["trades_granularity"] = trades_granularity
    metrics["equity_fee_deduction"] = {
        "mode": _fee_mode,
        "applied": bool(_deduct_total > 0),
        "estimated_fees": round(total_fees, 4),
        "non_commission_fees": round(total_non_comm_fees, 4),
        "estimated_non_commission_fees": round(total_estimated_non_comm_fees, 4),
        "nt_commissions": round(nt_commission_sum, 4),
    }
    # BUG-BT-620 自证 (2026-09-17): 权益曲线重建口径 —— accounts / venues /
    # currencies_starting / starting_total / skipped_events / failed_accounts /
    # points。缺此项则「曲线是否真的聚合了全部 venue 账户」在产物里**不可外验**
    # (修复前后的 total_return 差异无法归因), 故随 metrics 一并落盘。
    _equity_curve_diag["points"] = len(equity_curve)
    metrics["equity_curve_diag"] = _equity_curve_diag

    order_events = _collect_order_events(engine, collection_errors)
    terminal_state = _collect_terminal_state(engine, equity_curve, collection_errors)

    # V2.9.1: 多策略并发回测的分组聚合 (by_strategy + by_instrument).
    # 单策略单标的回测也会返回这两个字段, 仅 1 项, 前端逻辑无需特判.
    by_strategy: dict[str, dict[str, Any]] = {}
    by_instrument: dict[str, dict[str, Any]] = {}

    for tr in trades:
        sid = str(tr.get("strategy_id", "UNKNOWN"))
        inst = str(tr.get("symbol", ""))
        side = str(tr.get("side", "")).upper()
        _fee_raw = tr.get("fee", 0.0) or 0.0
        fee = float(_fee_raw) if isinstance(_fee_raw, (int, float, str)) else 0.0
        for bucket, key in ((by_strategy, sid), (by_instrument, inst)):
            slot = bucket.setdefault(
                key,
                {
                    "trades": 0,
                    "buys": 0,
                    "sells": 0,
                    "fees": 0.0,
                    "instruments": set(),
                    "strategies": set(),
                },
            )
            slot["trades"] += 1
            slot["fees"] = round(slot["fees"] + fee, 4)
            if side == "BUY":
                slot["buys"] += 1
            elif side == "SELL":
                slot["sells"] += 1
            # 交叉信息: 该策略涉及哪些标的, 该标的被哪些策略交易
            if bucket is by_strategy:
                slot["instruments"].add(inst)
            else:
                slot["strategies"].add(sid)

    # set 序列化前转 list
    for bucket in (by_strategy, by_instrument):
        for slot in bucket.values():
            if "instruments" in slot:
                slot["instruments"] = sorted(slot["instruments"])
            if "strategies" in slot:
                slot["strategies"] = sorted(slot["strategies"])

    # BUG-BT-612 (审计 2026-08-19, 原 DQ-BT-601): by_instrument slot 补
    # pnl / win_rate_pct —— 前端 PortfolioBreakdown 柱图消费
    # byInstrument[sym]?.pnl (safeNum 兜 0), 缺键时柱图恒空转。
    # NT 复用收敛 (2026-08-21): 盈亏源从自研 FIFO 价差配对改为 NT 原生
    # Position.realized_pnl (已平仓 round-trip, 含佣金) —— 唯一权威源,
    # 删除自研配对器。
    # 无 round-trip (只买未平) 时 win_rate_pct 置 None (键必须在, schema 统一)。
    # by_strategy 不加此二键: 前端无消费方, 控制爆炸半径。
    for slot in by_instrument.values():
        slot.setdefault("pnl", 0.0)
        slot.setdefault("win_rate_pct", None)
    _pnl_by_sym = _collect_position_pnls_by_instrument(engine)
    for inst, pnls in _pnl_by_sym.items():
        # 新变量名: `slot` 已被外层循环绑定为 dict[str, Any], 重绑 get() 的
        # `| None` 会让 mypy 报 assignment + 后续 None 分支假性 unreachable
        target = by_instrument.get(inst)
        if target is None:
            continue  # 理论不可达: 有成交必先建 slot
        target["pnl"] = round(sum(pnls), 4)
        target["win_rate_pct"] = (
            round(sum(1 for p in pnls if p > 0) / len(pnls) * 100, 2) if pnls else None
        )

    # 即使没成交也把 spec 列出来 (用户至少能看到 "策略 X 0 笔成交")
    if strategy_specs:
        for spec in strategy_specs:
            sid = str(spec.get("strategy_id", ""))
            inst = str(spec.get("instrument_id", ""))
            if sid and sid not in by_strategy:
                # AUDIT-2026-07-17 B-05 修复: 与非空成交路径 (lines 1226-1236) schema
                # 对齐, 补全 6 键. 旧实现缺 "strategies" 键, 消费方按统一 schema
                # 迭代会 KeyError.
                by_strategy[sid] = {
                    "trades": 0,
                    "buys": 0,
                    "sells": 0,
                    "fees": 0.0,
                    "instruments": [inst] if inst else [],
                    "strategies": [sid],
                }
            if inst and inst not in by_instrument:
                # AUDIT-2026-07-17 B-05 修复: 同上, 补全 "instruments" 键.
                # BUG-BT-612: 空成交兜底 slot 同步携带 pnl/win_rate_pct (schema 统一).
                by_instrument[inst] = {
                    "trades": 0,
                    "buys": 0,
                    "sells": 0,
                    "fees": 0.0,
                    "instruments": [inst],
                    "strategies": [sid] if sid else [],
                    "pnl": 0.0,
                    "win_rate_pct": None,
                }

    return {
        "equity_curve": equity_curve,
        "trades": trades,
        "metrics": metrics,
        "order_events": order_events,
        "terminal_state": terminal_state,
        "by_strategy": by_strategy,
        "by_instrument": by_instrument,
        # NT 复用收敛 (#3815 后修复): 已平仓 round-trip 盈亏全局平铺序列
        # (Position.realized_pnl 口径, 含佣金), 供 statistical_tests 端点
        # t-test 消费 —— 端点只有结果 JSON, 无法自取 engine positions。
        "realized_pnls": [pnl for pnls in _pnl_by_sym.values() for pnl in pnls],
    }


def _compute_var_cvar_metrics(daily_returns: list[float]) -> dict[str, float] | Unknown:
    """计算前端所需的百分比 VaR/CVaR 指标。"""
    if len(daily_returns) < 30:
        return {}
    from my_trader_pkg.risk.risk_analytics import RiskAnalytics

    analytics = RiskAnalytics()
    return {
        "var_95": round(analytics.compute_var(daily_returns, 0.95) * 100, 4),
        "cvar_95": round(analytics.compute_cvar(daily_returns, 0.95) * 100, 4),
        "var_99": round(analytics.compute_var(daily_returns, 0.99) * 100, 4),
        "cvar_99": round(analytics.compute_cvar(daily_returns, 0.99) * 100, 4),
    }


def calc_daily_returns(equity_curve: list[dict]) -> list[float]:
    if len(equity_curve) < 2:
        return []
    daily_map: dict[str, tuple[float, float]] = {}
    for point in equity_curve:
        ts_ms = point["time"]
        day_key = datetime.fromtimestamp(ts_ms / 1000, CN_TZ).strftime("%Y-%m-%d")
        val = float(point["value"])
        if day_key not in daily_map:
            daily_map[day_key] = (val, val)
        else:
            prev_first, _ = daily_map[day_key]
            daily_map[day_key] = (prev_first, val)

    sorted_days = sorted(daily_map.keys())
    returns = []
    for i in range(1, len(sorted_days)):
        prev_close = daily_map[sorted_days[i - 1]][1]
        curr_close = daily_map[sorted_days[i]][1]
        if prev_close > 0:
            returns.append((curr_close - prev_close) / prev_close)
    return returns


# ── G-08 滚动指标 (2026-07-17): rolling Sharpe / rolling return ─────────────


def compute_rolling_sharpe(
    equity_curve: list[float],
    window: int = 60,
    risk_free_rate: float = 0.03,
    annualization_factor: int = 252,
) -> list[float | None]:
    """计算滚动 Sharpe 比率.

    Args:
        equity_curve: 权益曲线（每日净值）
        window: 滚动窗口大小（交易日）
        risk_free_rate: 年化无风险利率
        annualization_factor: 年化因子（默认 252 交易日）

    Returns:
        与 equity_curve 等长的列表，前 window-1 个位置为 None，
        之后每个位置为该窗口的 Sharpe 比率.
        sharpe = (mean_daily_ret * 252 - rf) / (std_daily_ret * sqrt(252))
    """
    n = len(equity_curve)
    result: list[float | None] = [None] * n
    if window < 2 or n < window:
        return result
    values: _np.ndarray = _np.asarray(equity_curve, dtype=_np.float64)
    sqrt_ann = _math.sqrt(annualization_factor)
    for i in range(window - 1, n):
        seg = values[i - window + 1 : i + 1]
        prev, curr = seg[:-1], seg[1:]
        # 仅对 prev > 0 的相邻点计算日收益, 避免除零/非正净值伪收益
        valid = prev > 0
        if int(valid.sum()) < 2:
            continue
        rets = curr[valid] / prev[valid] - 1.0
        mean_ret = float(_np.mean(rets))
        std_ret = float(_np.std(rets, ddof=1))
        ann_return = mean_ret * annualization_factor
        ann_vol = std_ret * sqrt_ann
        excess = ann_return - risk_free_rate
        if ann_vol <= 0:
            # 零波动窗口: 正超额收益 → +inf (理论 Sharpe 发散), 否则 0
            # (与 compute_metrics_manual 全样本零波动兜底 sharpe=0 语义兼容)
            result[i] = _math.inf if excess > 0 else 0.0
        else:
            result[i] = round(excess / ann_vol, 6)
    return result


def compute_rolling_return(
    equity_curve: list[float],
    window: int = 60,
    annualize: bool = True,
    annualization_factor: int = 252,
) -> list[float | None]:
    """计算滚动收益率（默认年化）.

    Args:
        equity_curve: 权益曲线（每日净值）
        window: 滚动窗口大小（交易日）
        annualize: 是否年化 (默认 True)
        annualization_factor: 年化因子（默认 252 交易日）

    Returns:
        与 equity_curve 等长的列表，前 window 个位置为 None，
        之后每个位置为该窗口的 (annualized) return.
        窗口收益 r = equity[i] / equity[i-window] - 1;
        年化 = (1 + r) ** (annualization_factor / window) - 1.
    """
    n = len(equity_curve)
    result: list[float | None] = [None] * n
    if window < 1 or n <= window:
        return result
    for i in range(window, n):
        start = float(equity_curve[i - window])
        end = float(equity_curve[i])
        if start <= 0:
            continue
        r = end / start - 1.0
        if not annualize:
            result[i] = round(r, 6)
        elif r <= -1.0:
            result[i] = -1.0  # 净值清零窗口: 年化收益下界 -100%
        else:
            result[i] = round((1.0 + r) ** (annualization_factor / window) - 1.0, 6)
    return result


def _collect_position_pnls_by_instrument(engine: Any) -> dict[str, list[float]]:
    """按标的聚合已平仓 NT Position 的 realized_pnl（含佣金，NT 权威口径）.

    NT 复用收敛 (2026-08-21, 原 DQ-BT-601/BUG-BT-612): 旧实现用成交行 FIFO
    价差配对估算 round-trip 盈亏（不扣费），与 NT 原生开平仓实现盈亏双轨。
    现直接读 ``engine.cache.positions()`` 的已平仓 Position —— NT 每次从空仓
    开新仓都会生成独立 Position 对象，``realized_pnl`` 天然给出 round-trip
    粒度且含佣金，删除自研配对器。
    """
    out: dict[str, list[float]] = {}
    try:
        positions = engine.cache.positions() or []
    except Exception as e:
        _logger.warning(f"提取已平仓 Position 盈亏失败: {e}")
        return out
    for pos in positions:
        if not getattr(pos, "is_closed", False):
            continue
        rp = _safe_num(getattr(pos, "realized_pnl", None))
        if is_unknown(rp):
            # 已平仓却读不到实现盈亏 = 读失败(非确认无值): 必须留痕, 否则该笔
            # round-trip 从统计检验样本里静默消失, 样本量/盈亏分布被无声改变。
            _logger.warning(
                "[backtest] 已平仓持仓 %s 的实现盈亏读值不可用: %s",
                getattr(pos, "instrument_id", "?"),
                rp.reason,
            )
            continue
        if rp is None:
            continue
        out.setdefault(str(pos.instrument_id), []).append(round(rp, 4))
    return out


# ── 统计检验 / 过拟合 / 蒙特卡洛 / 幸存者偏差 ──────────────────────────────


def compute_statistical_tests(
    trade_pnls: list[float],
    equity_curve: list[dict],
    risk_free_rate: float | None = None,
    random_seed: int = 42,
) -> dict:
    """计算统计检验：t-test + bootstrap 置信区间.

    对已平仓 round-trip 盈亏序列 (NT Position.realized_pnl 口径, 2026-08-21
    收敛, 原 FIFO 价差配对已删除) 做单样本 t-test (H0: mean=0)，
    对 equity curve 做 bootstrap 1000 次抽样计算夏普比率的 95% 置信区间.
    """
    # HIGH-01 修复 (2026-07-16): risk_free_rate 入参化, 优先用调用方传入的
    # BacktestConfig.risk_free_rate, 未传时回退到模块级统一源 _RISK_FREE_RATE.
    rf = risk_free_rate if risk_free_rate is not None else _RISK_FREE_RATE
    result: dict[str, Any] = {}

    # --- t-test on trade PnL ---
    trade_pnls = [float(p) for p in trade_pnls]
    if trade_pnls and len(trade_pnls) >= 2:
        arr = _np.array(trade_pnls, dtype=_np.float64)
        n = len(arr)
        mean = float(_np.mean(arr))
        std = float(_np.std(arr, ddof=1))
        t_stat = mean / (std / _np.sqrt(n)) if std > 0 else 0.0
        # MED-02 修复 (2026-07-16): scipy 不可用时降级标注, 不中断 metrics 采集.
        if not _HAS_SCIPY:
            result["t_test"] = {
                "t_statistic": round(t_stat, 6),
                "error": "scipy not available",
                "mean_pnl": round(mean, 4),
                "std_pnl": round(std, 4),
                "n_trades": n,
            }
        else:
            p_value = float(2 * _scipy_stats.t.sf(abs(t_stat), df=n - 1))
            result["t_test"] = {
                "t_statistic": round(t_stat, 6),
                "p_value": round(p_value, 6),
                "mean_pnl": round(mean, 4),
                "std_pnl": round(std, 4),
                "n_trades": n,
                "significant_at_5pct": p_value < 0.05,
            }
    else:
        result["t_test"] = {"error": "insufficient trades (need >= 2)"}

    # --- bootstrap Sharpe 95% CI ---
    daily_returns = calc_daily_returns(equity_curve)
    if daily_returns and len(daily_returns) >= 5:
        rets = _np.array(daily_returns, dtype=_np.float64)
        n_bootstrap = 1000
        # LOW-01 修复 (2026-07-16): 随机种子由参数注入, 默认 42 保持向后兼容.
        rng = _np.random.default_rng(random_seed)
        n_obs = len(rets)
        sharpe_samples: _np.ndarray = _np.empty(n_bootstrap, dtype=_np.float64)
        for i in range(n_bootstrap):
            sample = rng.choice(rets, size=n_obs, replace=True)
            ann_mean = float(_np.mean(sample)) * 252
            ann_std = float(_np.std(sample, ddof=1)) * _np.sqrt(252)
            # HIGH-01 修复 (2026-07-16): 使用入参 rf 而非模块级 _RISK_FREE_RATE.
            sharpe_samples[i] = (ann_mean - rf) / ann_std if ann_std > 0 else 0.0
        ci_lower = float(_np.percentile(sharpe_samples, 2.5))
        ci_upper = float(_np.percentile(sharpe_samples, 97.5))
        result["sharpe_bootstrap"] = {
            "ci_95_lower": round(ci_lower, 4),
            "ci_95_upper": round(ci_upper, 4),
            "mean_sharpe": round(float(_np.mean(sharpe_samples)), 4),
            "n_bootstrap": n_bootstrap,
            "n_daily_returns": n_obs,
        }
    else:
        result["sharpe_bootstrap"] = {"error": "insufficient daily returns (need >= 5)"}

    return result


def compute_overfitting_score(
    equity_curve: list[dict],
    n_trials: int = 1,
    risk_free_rate: float | None = None,
) -> dict:
    """检测过拟合：参数稳定性、IS/OOS 一致性.

    计算 Deflated Sharpe Ratio (DSR) 和 Probability of Backtest
    Overfitting (PBO)，基于 Bailey & Lopez de Prado 的方法.
    """
    # HIGH-01 修复 (2026-07-16): risk_free_rate 入参化, 优先用调用方传入的
    # BacktestConfig.risk_free_rate, 未传时回退到模块级统一源 _RISK_FREE_RATE.
    rf = risk_free_rate if risk_free_rate is not None else _RISK_FREE_RATE
    result: dict[str, Any] = {}
    daily_returns = calc_daily_returns(equity_curve)
    if not daily_returns or len(daily_returns) < 5:
        result["error"] = "insufficient daily returns (need >= 5)"
        return result

    rets = _np.array(daily_returns, dtype=_np.float64)
    n = len(rets)
    ann_mean = float(_np.mean(rets)) * 252
    ann_std = float(_np.std(rets, ddof=1)) * _np.sqrt(252)
    sharpe = (ann_mean - rf) / ann_std if ann_std > 0 else 0.0

    # Excess kurtosis
    excess_kurtosis = (
        float(_np.mean((rets - _np.mean(rets)) ** 4) / (_np.var(rets, ddof=1) ** 2) - 3)
        if _np.var(rets, ddof=1) > 0
        else 0.0
    )

    # Skewness
    skew = (
        float(_np.mean((rets - _np.mean(rets)) ** 3) / (_np.std(rets, ddof=1) ** 3))
        if _np.std(rets, ddof=1) > 0
        else 0.0
    )

    # Probabilistic Sharpe Ratio
    sharpe_0 = 0.0
    # BUG-H2-302 (2026-08-17): 按 Bailey & López de Prado 标准误公式修正 ——
    # SE[SR] = sqrt((1 - γ3·SR + ((γ4-1)/4)·SR²)/(n-1)), γ4 为原始峰度.
    # 旧实现 ①凭空多 +0.5·SR² 项; ②(excess_kurtosis-3) 双减 (raw kurt-6, 且
    # 高 SR 低峰度时内层可为负 → sqrt(NaN) → PSR/DSR 静默退化 0.0); ③分母用 n.
    # 修正为 (excess+2)/4 (= (γ4-1)/4) 且分母 n-1, 内层对典型数据恒正.
    _inner = 1.0 - skew * sharpe + 0.25 * (excess_kurtosis + 2.0) * sharpe**2
    sr_se = _np.sqrt(max(_inner, 0.0) / max(n - 1, 1))
    # MED-02 修复 (2026-07-16): scipy 不可用时降级标注, 不中断 metrics 采集.
    if not _HAS_SCIPY:
        psr = None
        dsr = None
    else:
        psr = float(_scipy_stats.norm.cdf((sharpe - sharpe_0) / sr_se)) if sr_se > 0 else 0.0

        # Deflated Sharpe Ratio: PSR adjusted for multiple testing.
        # MED-03 修复 (2026-07-16): n_trials 入参化, 由调用方传入实际试过的策略数/
        # 参数组合数; 默认 1 保持向后兼容. DSR 公式不变, 仅入参化.
        max_sr_expected = _scipy_stats.norm.ppf(1 - 1.0 / (n_trials * 2)) if n_trials > 1 else 0.0
        dsr = float(_scipy_stats.norm.cdf((sharpe - max_sr_expected) / sr_se)) if sr_se > 0 else 0.0

    # PBO: split data into IS/OOS halves, compare performance
    split = n // 2
    if split >= 5:
        is_rets = rets[:split]
        oos_rets = rets[split:]
        # HIGH-01 修复 (2026-07-16): IS/OOS Sharpe 使用入参 rf.
        is_sharpe = (
            (float(_np.mean(is_rets)) * 252 - rf)
            / (float(_np.std(is_rets, ddof=1)) * _np.sqrt(252))
            if float(_np.std(is_rets, ddof=1)) > 0
            else 0.0
        )
        oos_sharpe = (
            (float(_np.mean(oos_rets)) * 252 - rf)
            / (float(_np.std(oos_rets, ddof=1)) * _np.sqrt(252))
            if float(_np.std(oos_rets, ddof=1)) > 0
            else 0.0
        )
        # PBO = OOS Sharpe < IS Sharpe * 0.5 (simplified)
        pbo = float(oos_sharpe < is_sharpe * 0.5)
        # MED-04 修复 (2026-07-16): 标注 PBO 实现为简化版单次切分, 不可作为
        # 过拟合决策依据 (算法不变, 仅加标注字段).
        result["pbo"] = {
            "is_sharpe": round(is_sharpe, 4),
            "oos_sharpe": round(oos_sharpe, 4),
            "pbo_flag": int(pbo),
            "overfitting_warning": bool(pbo),
            "pbo_method": "simplified_single_split",
        }
    else:
        result["pbo"] = {
            "error": "insufficient data for IS/OOS split",
            "pbo_method": "simplified_single_split",
        }

    # MED-02 修复 (2026-07-16): scipy 不可用时 dsr/psr 标注 error.
    if dsr is not None:
        result["deflated_sharpe_ratio"] = round(dsr, 6)
    else:
        result["deflated_sharpe_ratio"] = {"error": "scipy not available"}
    if psr is not None:
        result["probabilistic_sharpe_ratio"] = round(psr, 6)
    else:
        result["probabilistic_sharpe_ratio"] = {"error": "scipy not available"}
    result["sharpe_ratio"] = round(sharpe, 4)
    result["skewness"] = round(skew, 4)
    result["excess_kurtosis"] = round(excess_kurtosis, 4)

    return result


def compute_monte_carlo(
    equity_curve: list[dict],
    n_sims: int = 1000,
    random_seed: int = 42,
) -> dict:
    """蒙特卡洛模拟：随机抽样收益序列生成分布.

    从 equity curve 的日收益率中随机抽样生成 n_sims 条模拟路径，
    输出终端值的分位数分布.
    """
    result: dict[str, Any] = {}
    daily_returns = calc_daily_returns(equity_curve)
    if not daily_returns or len(daily_returns) < 5:
        result["error"] = "insufficient daily returns (need >= 5)"
        return result

    rets = _np.array(daily_returns, dtype=_np.float64)
    n_obs = len(rets)
    # LOW-01 修复 (2026-07-16): 随机种子由参数注入, 默认 42 保持向后兼容.
    rng = _np.random.default_rng(random_seed)
    n_sims = max(100, min(n_sims, 10000))

    # 初始资金取 equity_curve 第一条的 value
    initial_value = float(equity_curve[0]["value"]) if equity_curve else 1.0

    terminal_values: _np.ndarray = _np.empty(n_sims, dtype=_np.float64)
    for i in range(n_sims):
        sample = rng.choice(rets, size=n_obs, replace=True)
        # 累积收益
        path = initial_value * _np.cumprod(1 + sample)
        terminal_values[i] = float(path[-1])

    percentiles = [1, 5, 10, 25, 50, 75, 90, 95, 99]
    pct_values: dict[str, float] = {}
    for p in percentiles:
        pct_values[f"p{p}"] = round(float(_np.percentile(terminal_values, p)), 2)

    # 上行/下行概率
    up_prob = float(_np.mean(terminal_values > initial_value))
    result["terminal_value_distribution"] = {
        "initial_value": round(initial_value, 2),
        "percentiles": pct_values,
        "mean_terminal": round(float(_np.mean(terminal_values)), 2),
        "std_terminal": round(float(_np.std(terminal_values, ddof=1)), 2),
        "prob_profit": round(up_prob, 4),
        "prob_loss": round(1 - up_prob, 4),
        "n_sims": n_sims,
        "n_days": n_obs,
    }

    return result


def check_survivorship_bias(symbol: str, start_date: str, end_date: str) -> dict:
    """幸存者偏差检查：检查标的在回测期间是否存续.

    根据 symbol 格式判断（A股 .SH/.SZ/.BJ 后缀），检查 start_date 之前的
    上市日期和 end_date 时的退市状态.
    """
    result: dict[str, Any] = {"symbol": symbol, "start_date": start_date, "end_date": end_date}

    # 解析 symbol
    code, exchange = split_symbol(symbol)
    exchange_upper = exchange.upper()

    if exchange_upper not in (
        "XSHG",
        "SH",
        "SSE",
        "XSHE",
        "SZ",
        "SZSE",
        "BJ",
        "XBJS",
        "BSE",
        "BJE",
    ):
        result["status"] = "not_applicable"
        result["reason"] = f"非 A 股标的 (exchange={exchange_upper})，不适用幸存者偏差检查"
        return result

    # 检查上市日期 vs start_date
    try:
        start_dt = datetime.strptime(start_date, "%Y-%m-%d").replace(tzinfo=CN_TZ)
    except (ValueError, TypeError):
        result["status"] = "error"
        result["reason"] = f"start_date 格式无效: {start_date}"
        return result

    try:
        end_dt = datetime.strptime(end_date, "%Y-%m-%d").replace(tzinfo=CN_TZ)
    except (ValueError, TypeError):
        result["status"] = "error"
        result["reason"] = f"end_date 格式无效: {end_date}"
        return result

    # 尝试通过 xtdata 获取上市/退市信息
    ipo_date = None
    delist_date = None
    try:
        from my_trader_pkg.adapters.xtquant import xtdata_available

        if xtdata_available():
            from xtquant import xtdata

            try:
                # BUG-SS-20260915 (P3): NT 风格 venue (.XSHG/.XSHE/.XBJE) 不经
                # 归一直接查 xtdata 会静默查不到 → IPO/退市信息回退到前缀粗推断
                # (告警精度丢失)。与 BUG-H2-401 同口径归一 .SH/.SZ/.BJ; 裸代码
                # 按本模块缺省 venue 语义 (split_symbol 默认 XSHG) 补后缀。
                xt_symbol = _nt_id_to_xt_id(symbol)
                if "." not in xt_symbol:
                    xt_symbol = _nt_id_to_xt_id(f"{symbol}.{exchange}")
                detail = xtdata.get_instrument_detail(xt_symbol)
                if detail:
                    ipo_date = detail.get("OpenDate", None) or detail.get("ListedDate", None)
                    if ipo_date:
                        # L3 覆盖面补缺(2026-08-21): xtdata OpenDate 为 8 位
                        # YYYYMMDD —— 归一化为 YYYY-MM-DD, 与函数内 strptime
                        # 假设/前缀推断格式/警告文案统一(此前 xtquant 可用时
                        # 归一化缺失 → strptime 抛错被 except pass 静默吞,
                        # IPO 检查实际失效)。
                        _raw = str(ipo_date).replace("T", " ").split(" ")[0]
                        ipo_date = (
                            f"{_raw[:4]}-{_raw[4:6]}-{_raw[6:8]}"
                            if len(_raw) == 8 and _raw.isdigit()
                            else _raw
                        )
                    delist_date = detail.get("ExpireDate", None) or detail.get("DelistedDate", None)
                    if delist_date:
                        _raw = str(delist_date).replace("T", " ").split(" ")[0]
                        delist_date = (
                            f"{_raw[:4]}-{_raw[4:6]}-{_raw[6:8]}"
                            if len(_raw) == 8 and _raw.isdigit()
                            else _raw
                        )
            except Exception:
                _logger.debug(
                    "[backtest] 退市日期解析失败，保留原值 %s", delist_date, exc_info=True
                )
    except ImportError:
        _logger.debug("xtquant 导入失败，降级为无 xtdata 路径", exc_info=True)
        pass

    # 根据代码前缀推断上市日期范围（粗略）
    # BUG-H2-306 (2026-08-17): 旧阈值链按 3-4 位代码设计, 六位股票代码
    # (600000 → int 600000 → else) 全部误标 "2022-01-01" 伪 warning.
    # 六位代码改按前三位前缀映射主要板块上市窗口 (仅 xtquant 上市日不可得时兜底).
    if ipo_date is None:
        code_num = code.lstrip("0")
        if code.isdigit() and len(code) == 6:
            # BUG-SS-20260915 (P3): 旧实现先 lstrip("0") 再判六位 —— 前导零代码
            # (000/001/002/003) 被剥成 3-4 位落入旧阈值阶梯 (002594 → "2000-01-01",
            # 真实板块基准 2004-06-25), 六位前缀映射表中 000/001/002/003 条目成为
            # 死条目. 前缀改按原始代码取, 与 600/688 等条目同口径.
            _SIX_DIGIT_PREFIX_IPO: dict[str, str] = {
                # 沪市主板 / 科创板
                "600": "1990-01-01",
                "601": "1990-01-01",
                "603": "1990-01-01",
                "605": "2015-01-01",
                "688": "2019-07-22",
                "689": "2019-07-22",
                # 深市主板 / 中小板 / 创业板
                "000": "1990-01-01",
                "001": "1990-01-01",
                "002": "2004-06-25",
                "003": "2004-06-25",
                "300": "2009-10-30",
                "301": "2009-10-30",
                "302": "2009-10-30",
                # 北交所
                "400": "2021-11-15",
                "430": "2021-11-15",
                "830": "2021-11-15",
                "870": "2021-11-15",
                "871": "2021-11-15",
                "920": "2021-11-15",
            }
            ipo_date = _SIX_DIGIT_PREFIX_IPO.get(code[:3], "2015-01-01")
        elif code_num and code_num.isdigit():
            code_int = int(code_num)
            if code_int <= 1000:
                ipo_date = "1990-01-01"
            elif code_int <= 2000:
                ipo_date = "1995-01-01"
            elif code_int <= 3000:
                ipo_date = "2000-01-01"
            elif code_int <= 4000:
                ipo_date = "2005-01-01"
            elif code_int <= 5000:
                ipo_date = "2010-01-01"
            elif code_int <= 6000:
                ipo_date = "2015-01-01"
            elif code_int <= 7000:
                ipo_date = "2020-01-01"
            else:
                ipo_date = "2022-01-01"
        else:
            ipo_date = "2010-01-01"

    warnings: list[str] = []

    try:
        ipo_dt = datetime.strptime(ipo_date, "%Y-%m-%d").replace(tzinfo=CN_TZ)
        if ipo_dt > start_dt:
            warnings.append(
                f"标的 {symbol} 上市日期 {ipo_date} 晚于回测起始日期 {start_date}，回测期间可能包含未上市时段"
            )
    except (ValueError, TypeError):
        _logger.debug("上市日期 %r 解析失败，跳过上市期校验", exc_info=True)
        pass

    if delist_date:
        try:
            delist_dt = datetime.strptime(delist_date, "%Y-%m-%d").replace(tzinfo=CN_TZ)
            if delist_dt < end_dt:
                warnings.append(
                    f"标的 {symbol} 退市日期 {delist_date} 早于回测结束日期 {end_date}，存在幸存者偏差风险"
                )
        except (ValueError, TypeError):
            _logger.debug("退市日期 %r 解析失败，跳过退市期校验", exc_info=True)
            pass

    if warnings:
        result["status"] = "warning"
        result["warnings"] = warnings
        result["survivorship_bias_risk"] = True
    else:
        result["status"] = "ok"
        result["survivorship_bias_risk"] = False

    result["ipo_date"] = ipo_date
    result["delist_date"] = delist_date

    return result


# ── 多回测结果相关性矩阵 (G-10) ──────────────────────────────────────────


def _rank_series(arr: _np.ndarray) -> _np.ndarray:
    """秩次化 (平均秩处理并列值), 供 spearman 相关使用; scipy 缺失时退化为顺序秩."""
    if _HAS_SCIPY:
        return _np.asarray(_scipy_stats.rankdata(arr), dtype=_np.float64)
    order = _np.argsort(arr, kind="mergesort")
    ranks: _np.ndarray = _np.empty(len(arr), dtype=_np.float64)
    ranks[order] = _np.arange(len(arr), dtype=_np.float64)
    return ranks


def compute_backtest_correlation(
    equity_curves: dict[str, list[float]],
    method: str = "pearson",
) -> dict[str, dict[str, float]]:
    """G-10 P2 (2026-07-17): 计算多个回测结果净值曲线之间的相关性矩阵.

    实现步骤:
    1. 各 equity_curve 清洗为非有限值剔除后的 float 净值序列, 按最短长度对齐截断;
    2. pearson 直接 ``numpy.corrcoef``; spearman 先逐序列秩次化再 corrcoef;
       kendall 用 ``scipy.stats.kendalltau`` 两两计算 (无 scipy 时退化为 spearman
       并记录 warning, 但仍返回数值, 不阻断调用方);
       (Pearson/Spearman 对单调仿射变换不变, 等价于在归一化累计收益率上计算)
    3. 转嵌套 dict, 对角线恒为 1.0; 常数序列 (方差为 0) 的非对角相关性记 0.0;
       对齐后有效点 < 2 时非对角记 0.0.

    Args:
        equity_curves: ``{job_id: equity_curve}`` 净值序列字典
        method: 相关性方法 (``"pearson"`` / ``"spearman"`` / ``"kendall"``)

    Returns:
        嵌套字典 ``{job_id_1: {job_id_2: correlation_value}}``, 对角线元素为 1.0.
    """
    # L-24-b R8 followup 修复 (2026-07-21): 新增 kendall 支持,
    # 与前端 CorrelationMatrixPanel 暴露的三按钮对齐.
    if method not in ("pearson", "spearman", "kendall"):
        raise ValueError(f"unsupported correlation method: {method!r} (pearson/spearman/kendall)")

    job_ids = [str(j) for j in equity_curves]
    if not job_ids:
        return {}

    series: dict[str, list[float]] = {}
    for jid in job_ids:
        vals: list[float] = []
        for v in equity_curves.get(jid) or []:
            try:
                f = float(v)
            except (TypeError, ValueError):
                _logger.debug("时间戳转换失败，跳过该条", exc_info=True)
                continue
            if _math.isnan(f) or _math.isinf(f):
                continue
            vals.append(f)
        series[jid] = vals

    min_len = min((len(v) for v in series.values()), default=0)
    if min_len < 2:
        return {j1: {j2: (1.0 if j1 == j2 else 0.0) for j2 in job_ids} for j1 in job_ids}

    mat = _np.array([series[j][:min_len] for j in job_ids], dtype=_np.float64)

    # L-24-b R8 followup: kendall 走两两 scipy.stats.kendalltau 路径.
    # corrcoef 无法直接计算 kendall τ (它本质是 Pearson on ranks 而非 τ-b),
    # 必须用 O(N^2) 配对计算. scipy 缺失时退化为 spearman (秩相关) 作为兜底,
    # 因两者都是基于秩的非参数方法, 数值方向一致 (虽然数值不等价).
    if method == "kendall":
        if not _HAS_SCIPY:
            # scipy 不可用 → 退化为 spearman (rank-based) 兜底
            mat = _np.apply_along_axis(_rank_series, 1, mat)
            with _np.errstate(invalid="ignore", divide="ignore"):
                # atleast_2d: 单 job 时 corrcoef 返回标量 float64, 统一提升为 2D
                # 供下方 [i, k] 索引 (与 spearman/pearson 分支口径一致).
                corr = _np.atleast_2d(_np.corrcoef(mat))
        else:
            n = len(job_ids)
            corr_arr: _np.ndarray = _np.eye(n, dtype=_np.float64)
            for i in range(n):
                for k in range(i + 1, n):
                    # scipy.stats.kendalltau 返回 (tau, pvalue); 仅取 tau
                    tau, _ = _scipy_stats.kendalltau(mat[i], mat[k])
                    if _math.isnan(tau) or _math.isinf(tau):
                        tau = 0.0
                    corr_arr[i, k] = tau
                    corr_arr[k, i] = tau
            corr = corr_arr
    elif method == "spearman":
        mat = _np.apply_along_axis(_rank_series, 1, mat)
        with _np.errstate(invalid="ignore", divide="ignore"):
            # atleast_2d: 单 job 时 corrcoef 返回标量 float64, 统一提升为 2D
            # 供下方 [i, k] 索引 (mypy 亦据此收窄类型).
            corr = _np.atleast_2d(_np.corrcoef(mat))
    else:  # pearson
        with _np.errstate(invalid="ignore", divide="ignore"):
            corr = _np.atleast_2d(_np.corrcoef(mat))

    result: dict[str, dict[str, float]] = {}
    for i, j1 in enumerate(job_ids):
        row: dict[str, float] = {}
        for k, j2 in enumerate(job_ids):
            if j1 == j2:
                row[j2] = 1.0
            else:
                v = float(corr[i, k])
                if _math.isnan(v) or _math.isinf(v):
                    v = 0.0
                row[j2] = round(v, 6)
        result[j1] = row
    return result


def _sig_returns_from_curve(curve: list[Any]) -> tuple[list[float], str]:
    """从 equity 曲线提取收益率序列, 返回 (序列, 口径标注).

    [risk-reviewed: BUG-BT-105 口径清偿 2026-08-19]

    - 点流输入 (元素为带 ``time``/``value`` 的 dict, 即 AccountState 事件点):
      按 CN_TZ 交易日聚合取每日末值, 输出**真实日收益率** (与
      ``calc_daily_returns`` 同口径, 复用其实现) —— t-test 的 n 为日数;
    - 纯数值序列输入 (无时间戳, DB 老数据/直接调用方): 无法按日重采样,
      退化为**相邻事件点收益** (``v[i]/v[i-1]-1``) 并如实标注
      ``"event"`` —— 调用方据此知晓 n 为事件点数, 非日数.

    非法点 (缺字段/非有限值/不可转数值) 一律剔除, 不进检验.
    """
    point_stream = any(isinstance(p, dict) for p in curve)
    if point_stream:
        cleaned: list[dict[str, float]] = []
        for p in curve:
            if not isinstance(p, dict):
                continue  # 混入的裸数值点无时间戳, 不进日聚合
            try:
                ts, val = float(p["time"]), float(p["value"])
            except (KeyError, TypeError, ValueError):
                _logger.debug("字段解析失败，跳过该条", exc_info=True)
                continue
            if _math.isnan(ts) or _math.isinf(ts) or _math.isnan(val) or _math.isinf(val):
                continue
            cleaned.append({"time": ts, "value": val})
        return calc_daily_returns(cleaned), "daily"

    vals: list[float] = []
    for v in curve:
        try:
            f = float(v)
        except (TypeError, ValueError):
            _logger.debug("浮点转换失败，跳过该值", exc_info=True)
            continue
        if _math.isnan(f) or _math.isinf(f):
            continue
        vals.append(f)
    rets = [vals[i] / vals[i - 1] - 1.0 for i in range(1, len(vals)) if vals[i - 1] > 0]
    return rets, "event"


def compute_statistical_significance(
    equity_curves: dict[str, list[Any]],
) -> dict[str, dict[str, dict[str, Any]]]:
    """P1-3 (2026-07-21): 计算多个回测结果之间的统计显著性检验 (两两 t-test).

    [risk-reviewed: BUG-BT-105 口径清偿 2026-08-19]

    对每对回测的收益率序列做两样本 t-test，判断收益差异是否统计显著.
    口径 (BUG-BT-105, 2026-08-19 起):

    - 点流输入 (带 ``time``/``value`` 的 AccountState 事件点): 按 CN_TZ
      交易日重采样出**真实日收益率**再检验, cell 标注 ``returns_basis="daily"``;
    - 纯数值序列输入 (无时间戳): 退化为相邻事件点收益, cell 如实标注
      ``returns_basis="event"`` (n 为事件点数, 非日数);
    - scipy 缺失时 p 值保守 1.0, cell 显式标注 ``degraded=true`` +
      ``degraded_reason="scipy_missing"`` (DQ-BT-F601 同族, 不抛异常).

    Args:
        equity_curves: ``{job_id: equity_curve}`` 点流或纯净值序列字典

    Returns:
        嵌套字典 ``{job_id_1: {job_id_2: {t_statistic, p_value, significant,
        mean_diff, returns_basis[, degraded, degraded_reason]}}}``
        (对角恒等 cell 仅四键: t_statistic=0/p_value=1/significant=0/mean_diff=0)
    """
    job_ids = [str(j) for j in equity_curves]
    if len(job_ids) < 2:
        return {}

    daily_returns: dict[str, tuple[list[float], str]] = {}
    for jid in job_ids:
        curve = equity_curves.get(jid) or []
        if len(curve) < 2:
            continue
        rets, basis = _sig_returns_from_curve(curve)
        if len(rets) >= 2:
            daily_returns[jid] = (rets, basis)

    if len(daily_returns) < 2:
        return {}

    result: dict[str, dict[str, dict[str, Any]]] = {}
    id_list = list(daily_returns.keys())

    for _i, j1 in enumerate(id_list):
        row: dict[str, dict[str, Any]] = {}
        for _k, j2 in enumerate(id_list):
            if j1 == j2:
                row[j2] = {"t_statistic": 0.0, "p_value": 1.0, "significant": 0.0, "mean_diff": 0.0}
                continue

            rets1, basis1 = daily_returns[j1]
            rets2, _basis2 = daily_returns[j2]
            arr1 = _np.array(rets1, dtype=_np.float64)
            arr2 = _np.array(rets2, dtype=_np.float64)

            min_len = min(len(arr1), len(arr2))
            if min_len < 2:
                row[j2] = {"t_statistic": 0.0, "p_value": 1.0, "significant": 0.0, "mean_diff": 0.0}
                continue

            arr1 = arr1[:min_len]
            arr2 = arr2[:min_len]

            mean1 = float(_np.mean(arr1))
            mean2 = float(_np.mean(arr2))
            mean_diff = mean1 - mean2

            std1 = float(_np.std(arr1, ddof=1))
            std2 = float(_np.std(arr2, ddof=1))
            n1, n2 = len(arr1), len(arr2)

            pooled_std = (
                _math.sqrt(((n1 - 1) * std1**2 + (n2 - 1) * std2**2) / (n1 + n2 - 2))
                if (n1 + n2 - 2) > 0
                else 0.0
            )

            if pooled_std == 0:
                t_stat = 0.0
                p_value = 1.0
            else:
                t_stat = mean_diff / (pooled_std * _math.sqrt(1 / n1 + 1 / n2))
                if _HAS_SCIPY and _scipy_stats is not None:
                    df = n1 + n2 - 2
                    p_value = float(2 * (1 - _scipy_stats.t.cdf(abs(t_stat), df)))
                else:
                    # DQ-BT-F601 同族 (2026-08-19): scipy 缺失不再静默 p=1.0,
                    # cell 显式降级标注, 前端/调用方可据此提示口径受损.
                    p_value = 1.0

            significant = 1.0 if p_value < 0.05 else 0.0

            cell: dict[str, Any] = {
                "t_statistic": round(t_stat, 6),
                "p_value": round(p_value, 6),
                "significant": significant,
                "mean_diff": round(mean_diff * 100, 6),
                # BUG-BT-105: 如实标注收益口径 (daily=交易日重采样 / event=事件点)
                "returns_basis": basis1,
            }
            if pooled_std != 0 and not (_HAS_SCIPY and _scipy_stats is not None):
                cell["degraded"] = True
                cell["degraded_reason"] = "scipy_missing"
            row[j2] = cell
        result[j1] = row
    return result


# ---------------------------------------------------------------------------
# R5-06 (2026-09-20): 回测参与率约束 + Almgren-Chriss √冲击成本（结果层折算）
# ---------------------------------------------------------------------------


def impact_bps_for_curve(participation: float, sigma: float, curve: str = "sqrt") -> float:
    """冲击成本曲线统一入口：sqrt（默认，√参与率）/ linear（线性）."""
    if participation <= 0:
        return 0.0
    if curve == "linear":
        return abs(sigma) * participation * 10000.0
    from my_trader_pkg.risk.liquidity_risk_monitor import impact_bps_sqrt

    return impact_bps_sqrt(participation, sigma)


def apply_participation_impact(
    fills: list[dict[str, Any]],
    volume_by_inst_day: dict[tuple[str, str], float],
    *,
    max_participation: float = 0.10,
    sigma: float = 0.01,
    curve: str = "sqrt",
) -> dict[str, Any]:
    """对成交流水做参与率截断 + 冲击成本折算（结果层纯函数，不进 NT 引擎）.

    Parameters
    ----------
    fills : list[dict]
        成交流水，每条至少含 ``instrument_id`` / ``qty`` / ``price`` / ``side``
        (BUY/SELL) / ``day`` (YYYY-MM-DD)。
    volume_by_inst_day : dict[(instrument_id, day), float]
        对应标的当日的市场成交量（股数）；缺失/<=0 时该 fill 不截断不加成本，
        记入 ``warnings``（fail-visible）。
    max_participation : float
        参与率上限（默认 0.10）；fill 可成交量 = 市场量 × 上限，超出部分截断
        （量缩价不变）并累计 ``truncated_qty``。
    sigma : float
        冲击模型波动率参数（默认 0.01）。
    curve : str
        ``sqrt``（默认，Almgren-Chriss 简化式）或 ``linear``。

    Returns
    -------
    dict
        ``fills``（截断后流水，每条加 ``impact_bps``/``adj_price``/``truncated_qty``）、
        ``impact_cost_bps_total``（按成交额加权平均的冲击成本 bps）、
        ``impact_cost_value``（冲击成本金额合计）、``truncated_qty_total``、
        ``warnings``（fail-visible 记录）。

    Notes
    -----
    冲击成本方向：BUY 抬升成交价、SELL 压低成交价（``adj_price``）。
    落点刻意在结果收集层（NT Rust FillModel 无成交量钩子，不进撮合引擎）；
    ``slippage_to_prob_slippage`` 的 tick 级伯努利语义不受影响，本函数是独立加性成本项。
    """
    adjusted: list[dict[str, Any]] = []
    warnings: list[str] = []
    impact_value_total = 0.0
    turnover_total = 0.0
    truncated_qty_total = 0.0
    for fill in fills:
        inst = str(fill.get("instrument_id", ""))
        day = str(fill.get("day", ""))
        qty = float(fill.get("qty", 0.0))
        price = float(fill.get("price", 0.0))
        side = str(fill.get("side", "BUY")).upper()
        market_vol = float(volume_by_inst_day.get((inst, day), 0.0))
        new_fill = dict(fill)
        if qty <= 0 or price <= 0:
            new_fill["impact_bps"] = 0.0
            new_fill["adj_price"] = price
            new_fill["truncated_qty"] = 0.0
            adjusted.append(new_fill)
            continue
        if market_vol <= 0:
            warnings.append(f"volume_missing:{inst}@{day}")
            new_fill["impact_bps"] = 0.0
            new_fill["adj_price"] = price
            new_fill["truncated_qty"] = 0.0
            adjusted.append(new_fill)
            continue
        # 1) 参与率截断
        cap_qty = market_vol * max_participation
        exec_qty = qty
        truncated = 0.0
        if exec_qty > cap_qty:
            truncated = exec_qty - cap_qty
            exec_qty = cap_qty
            truncated_qty_total += truncated
        # 2) 冲击成本（按截断后执行量）
        participation = exec_qty / market_vol
        bps = impact_bps_for_curve(participation, sigma, curve)
        adj_price = (
            price * (1.0 + bps / 10000.0) if side == "BUY" else price * (1.0 - bps / 10000.0)
        )
        impact_value_total += price * (bps / 10000.0) * exec_qty
        turnover_total += price * exec_qty
        new_fill["qty"] = exec_qty
        new_fill["impact_bps"] = bps
        new_fill["adj_price"] = adj_price
        new_fill["truncated_qty"] = truncated
        adjusted.append(new_fill)
    impact_bps_total = (
        (impact_value_total / turnover_total * 10000.0) if turnover_total > 0 else 0.0
    )
    return {
        "fills": adjusted,
        "impact_cost_bps_total": impact_bps_total,
        "impact_cost_value": impact_value_total,
        "truncated_qty_total": truncated_qty_total,
        "warnings": warnings,
    }
