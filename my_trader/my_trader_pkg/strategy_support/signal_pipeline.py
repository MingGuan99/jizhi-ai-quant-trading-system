"""统一信号过滤管道（Signal Pipeline）——责任链模式.

解决审计报告 CRIT-1 策略状态孤岛 + 4.3 过滤链重复问题.
各策略不再独立实现信号生成→过滤→校验链，而是通过可组合的过滤器
管道统一处理.

架构
----
::

    ┌─────────────────────────────────────────────────────────┐
    │  SignalPipeline                                          │
    │                                                          │
    │  [IndicatorValidityFilter] → [CooldownFilter] →          │
    │  [ConfirmationFilter] → [MinStrengthFilter] →            │
    │  [PortfolioStateFilter] → [MaxPositionFilter] →          │
    │  [TimeWindowFilter] → [SignalTTLFilter]                  │
    │                                                          │
    │  每个过滤器接收 (SignalContext, Signal) → 返回 Signal    │
    │  或 None（丢弃）.                                       │
    └─────────────────────────────────────────────────────────┘

用法
----
::

    from signal_pipeline import (
        SignalPipeline, SignalContext, SignalFilter,
        IndicatorValidityFilter, CooldownFilter,
        ConfirmationFilter, MinStrengthFilter,
        PortfolioStateFilter, TimeWindowFilter,
        pipeline_from_config,
    )

    # 方式一：直接构建
    pipeline = SignalPipeline("my_strategy")
    pipeline.add(IndicatorValidityFilter(["bb"]))
    pipeline.add(CooldownFilter(bars=3))
    pipeline.add(ConfirmationFilter(bars=2))
    pipeline.add(MinStrengthFilter(0.01))
    pipeline.add(PortfolioStateFilter(require_flat=True))

    def on_bar(self, bar):
        ctx = SignalContext.from_bar(bar, self)
        result = pipeline.process(ctx)
        if result:
            self.submit_order(...)

    # 方式二：从配置构建
    pipeline = pipeline_from_config({
        "filters": [
            {"type": "indicator_validity", "indicator_names": ["bb"]},
            {"type": "cooldown", "bars": 3},
            {"type": "confirmation", "bars": 2},
            {"type": "min_strength", "threshold": 0.01},
            {"type": "portfolio_state", "require_flat": true},
        ],
    })

    # 方式三：使用 Mixin（零侵入）
    from signal_pipeline import PipelineStrategyMixin

    class MyStrategy(PipelineStrategyMixin, Strategy):
        def __init__(self, config):
            super().__init__(config)
            self._init_pipeline([
                IndicatorValidityFilter(["bb"]),
                CooldownFilter(bars=3),
                ConfirmationFilter(bars=2),
                PortfolioStateFilter(require_flat=True),
            ])

        def on_bar(self, bar):
            ctx = SignalContext.from_bar(bar, self)
            signal = self._process_signal(ctx)
            if signal and signal.direction == "BUY":
                self.submit_order(...)

兼容性
------
- ``SignalConfirmer`` (signal_confirmer.py) 保持可用，现有策略无需强制迁移
- Pipeline 的 ``CooldownFilter`` + ``ConfirmationFilter`` 语义上等价于 ``SignalConfirmer``
- ``Signal`` 类型与 signal_confirmer.Signal 兼容
"""

from __future__ import annotations

import logging
import math
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from nautilus_trader.model import Bar, QuoteTick
    from nautilus_trader.trading import Strategy

logger = logging.getLogger("hx.signal_pipeline")


@dataclass
class Signal:
    """标准化信号对象.

    与 signal_confirmer.Signal 保持接口兼容.
    """

    direction: str = ""
    strength: float = 0.0
    instrument_id: str = ""
    source: str = ""
    timestamp_ns: int = 0
    metadata: dict[str, Any] = field(default_factory=dict)

    def __bool__(self) -> bool:
        return bool(self.direction)


@dataclass
class SignalContext:
    """过滤器上下文 —— 携带当前 Bar/Tick 及策略/组合状态.

    所有过滤器通过 ctx 访问所需信息，避免过滤器直接依赖策略实例.
    """

    instrument_id: str = ""
    bar_type: str = ""
    bar_close: float = 0.0
    bar_high: float = 0.0
    bar_low: float = 0.0
    bar_volume: float = 0.0
    bar_timestamp_ns: int = 0
    tick_ask: float = 0.0
    tick_bid: float = 0.0
    tick_timestamp_ns: int = 0
    source: str = "bar"
    portfolio_is_flat: bool = True
    portfolio_is_long: bool = False
    portfolio_is_short: bool = False
    net_position_qty: int = 0
    avg_entry_price: float = 0.0
    equity: float = 0.0
    indicator_values: dict[str, float] = field(default_factory=dict)
    indicator_initialized: dict[str, bool] = field(default_factory=dict)
    custom: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_bar(
        cls,
        bar: Bar,
        strategy: Strategy,
        *,
        indicator_values: dict[str, float] | None = None,
        indicator_initialized: dict[str, bool] | None = None,
        **custom: Any,
    ) -> SignalContext:
        # NT 1.227 Bar 无 instrument_id, 从 bar_type 取
        inst_id = str(bar.bar_type.instrument_id)
        pos = strategy.portfolio.net_position(bar.bar_type.instrument_id)
        # NT 1.227 net_position 直接返回 Decimal
        pos_qty = int(pos) if pos is not None else 0
        avg_px = 0.0  # NT 1.227 Position 无 avg_px_open
        try:
            eq = float(cast(Any, strategy.portfolio.equity()))
        except Exception:
            eq = 0.0
        return cls(
            instrument_id=inst_id,
            bar_type=str(bar.bar_type),
            bar_close=float(bar.close),
            bar_high=float(bar.high),
            bar_low=float(bar.low),
            bar_volume=float(getattr(bar, "volume", 0)),
            bar_timestamp_ns=int(bar.ts_event),
            source="bar",
            # rc7：Portfolio.is_flat 已移除。is_net_flat(instrument_id, account_id=None)
            # 语义 = 该标的净仓是否为零，参数面与旧 is_flat(instrument_id) 一致；
            # 注意 is_completely_net_flat(account_id=None) 是账户级「全部标的」语义，不可互换。
            portfolio_is_flat=strategy.portfolio.is_net_flat(bar.bar_type.instrument_id),
            portfolio_is_long=strategy.portfolio.is_net_long(bar.bar_type.instrument_id),
            portfolio_is_short=strategy.portfolio.is_net_short(bar.bar_type.instrument_id),
            net_position_qty=pos_qty,
            avg_entry_price=avg_px,
            equity=eq,
            indicator_values=indicator_values or {},
            indicator_initialized=indicator_initialized or {},
            custom=custom,
        )

    @classmethod
    def from_quote_tick(
        cls,
        tick: QuoteTick,
        strategy: Strategy,
        **custom: Any,
    ) -> SignalContext:
        inst_id = str(tick.instrument_id)
        pos = strategy.portfolio.net_position(tick.instrument_id)
        # 修复(2026-06-15, 与 PR#756 C9 / PR#757 EMA 家族同根的 NT API 误用):
        #   - net_position() 返回 **Decimal**(非 Position 对象, 无 .net_qty / .avg_px_open);
        #   - QuoteTick 用 **ask_price / bid_price**(无 .ask / .bid)。
        # 旧 from_quote_tick 对任意 tick 必抛 AttributeError(整方法不可用)。对齐已正确的
        # 孪生方法 from_bar(:165-167)。
        pos_qty = int(pos) if pos is not None else 0
        avg_px = 0.0  # NT 1.227 Position 无 avg_px_open
        try:
            eq = float(cast(Any, strategy.portfolio.equity()))
        except Exception:
            eq = 0.0
        return cls(
            instrument_id=inst_id,
            tick_ask=float(tick.ask_price),
            tick_bid=float(tick.bid_price),
            tick_timestamp_ns=int(tick.ts_event),
            source="quote_tick",
            # rc7：同 from_bar 注释，is_flat → is_net_flat（按标的；非账户级 is_completely_net_flat）。
            portfolio_is_flat=strategy.portfolio.is_net_flat(tick.instrument_id),
            portfolio_is_long=strategy.portfolio.is_net_long(tick.instrument_id),
            portfolio_is_short=strategy.portfolio.is_net_short(tick.instrument_id),
            net_position_qty=pos_qty,
            avg_entry_price=avg_px,
            equity=eq,
            custom=custom,
        )


class SignalFilter(ABC):
    """信号过滤器抽象基类.

    每个过滤器实现 `apply(ctx, signal)`：
    - 返回 ``Signal`` → 信号通过，传递给下一个过滤器
    - 返回 ``None`` → 信号被拦截，管道终止
    - 返回的 Signal 可以是新的（如修改 strength）或原封不动传入的

    Attributes
    ----------
    name : str
        过滤器名称，用于日志和调试.
    """

    def __init__(self, name: str = "") -> None:
        self.name = name or self.__class__.__name__

    @abstractmethod
    def apply(self, ctx: SignalContext, signal: Signal) -> Signal | None: ...

    def reset(self) -> None:  # noqa: B027  # 有意空 hook(默认 no-op,子类可选覆盖)
        pass

    def filter_name(self) -> str:
        return self.name


# ── 内置过滤器 ────────────────────────────────────────────────────────────────


class IndicatorValidityFilter(SignalFilter):
    """指标有效性过滤器.

    拒绝条件：
    - 指定指标未初始化
    - 指标值为 NaN / Inf / <= 0

    参数
    ----
    indicator_names : list[str]
        需要检查的指标名列表（对应 ctx.indicator_values 的 key）.
    require_positive : bool
        是否要求指标值 > 0（默认 True）.
    require_finite : bool
        是否要求指标值为有限值（默认 True）.
    """

    def __init__(
        self,
        indicator_names: list[str] | None = None,
        *,
        require_positive: bool = True,
        require_finite: bool = True,
        name: str = "",
    ) -> None:
        super().__init__(name or "IndicatorValidity")
        self._names = indicator_names or []
        self._require_positive = require_positive
        self._require_finite = require_finite

    def apply(self, ctx: SignalContext, signal: Signal) -> Signal | None:
        for key in self._names:
            initialized = ctx.indicator_initialized.get(key, False)
            if not initialized:
                logger.debug(
                    "[%s] 指标未初始化: %s",
                    self.name,
                    key,
                )
                return None
            val = ctx.indicator_values.get(key, 0.0)
            if self._require_finite and not math.isfinite(val):
                logger.debug(
                    "[%s] 指标值无效 (非有限): %s=%.4f",
                    self.name,
                    key,
                    val,
                )
                return None
            if self._require_positive and val <= 0:
                logger.debug(
                    "[%s] 指标值 <= 0: %s=%.4f",
                    self.name,
                    key,
                    val,
                )
                return None
        return signal

    def reset(self) -> None:
        pass


class CooldownFilter(SignalFilter):
    """冷却期过滤器（bar 数或秒）.

    参数
    ----
    bars : int
        冷却 bar 数（默认 3）.设为 0 禁用 bar 冷却.
    seconds : float
        冷却秒数（默认 0）.设为 0 禁用时间冷却.
    """

    def __init__(
        self,
        bars: int = 3,
        seconds: float = 0.0,
        name: str = "",
    ) -> None:
        super().__init__(name or "Cooldown")
        self._bars = max(0, bars)
        self._seconds = max(0.0, seconds)
        self._bars_since: int = max(0, bars)
        self._last_trigger_time: float = 0.0
        self._lock = __import__("threading").Lock()

    def apply(self, ctx: SignalContext, signal: Signal) -> Signal | None:
        with self._lock:
            if self._bars > 0 and self._bars_since < self._bars:
                self._bars_since += 1
                return None
            if self._seconds > 0:
                elapsed = time.monotonic() - self._last_trigger_time
                if elapsed < self._seconds:
                    return None
        return signal

    def mark_triggered(self) -> None:
        with self._lock:
            self._bars_since = 0
            self._last_trigger_time = time.monotonic()

    def reset(self) -> None:
        with self._lock:
            self._bars_since = self._bars
            self._last_trigger_time = 0.0

    def filter_name(self) -> str:
        return self.name


class ConfirmationFilter(SignalFilter):
    """连续确认过滤器 —— 要求连续 N 根 bar 方向一致才通过.

    参数
    ----
    bars : int
        需要连续确认的 bar 数（默认 2）.
    require_flip : bool
        是否要求方向翻转后重新计数（默认 True）.设 False 则同方向可以
        反复触发（如持续的 BUY 信号每 N 根 bar 触发一次）.
    """

    def __init__(
        self,
        bars: int = 2,
        *,
        require_flip: bool = True,
        name: str = "",
    ) -> None:
        super().__init__(name or "Confirmation")
        self._required = max(1, bars)
        self._require_flip = require_flip
        self._last_direction: str = ""
        self._count: int = 0

    def apply(self, ctx: SignalContext, signal: Signal) -> Signal | None:
        norm = signal.direction.upper().strip()
        if not norm:
            self._count = 0
            self._last_direction = ""
            return None
        if self._last_direction and norm != self._last_direction:
            self._count = 1
            self._last_direction = norm
        else:
            if not self._last_direction:
                self._count = 1
                self._last_direction = norm
            else:
                if self._require_flip and self._count >= self._required:
                    if norm == self._last_direction:
                        logger.debug(
                            "[%s] 同方向已耗尽，需翻转: %s",
                            self.name,
                            norm,
                        )
                        return None
                    else:
                        self._count = 1
                        self._last_direction = norm
                else:
                    self._count += 1
        if self._count < self._required:
            logger.debug(
                "[%s] 确认中: %s %d/%d",
                self.name,
                norm,
                self._count,
                self._required,
            )
            return None
        self._count = self._required
        return signal

    def reset(self) -> None:
        self._last_direction = ""
        self._count = 0


class MinStrengthFilter(SignalFilter):
    """最小信号强度过滤器.

    参数
    ----
    threshold : float
        最小强度阈值（绝对值），默认 0.0（不过滤）.
    """

    def __init__(self, threshold: float = 0.0, name: str = "") -> None:
        super().__init__(name or "MinStrength")
        self._threshold = threshold

    def apply(self, ctx: SignalContext, signal: Signal) -> Signal | None:
        if abs(signal.strength) < self._threshold:
            logger.debug(
                "[%s] 强度不足: %.4f < %.4f",
                self.name,
                abs(signal.strength),
                self._threshold,
            )
            return None
        return signal

    def reset(self) -> None:
        pass


class SignalTTLFilter(SignalFilter):
    """信号有效期（TTL）过滤器.

    参数
    ----
    ttl_seconds : float
        信号有效期秒数，超过此时间自动丢弃（默认 60.0）.设为 0 禁用.
    """

    def __init__(self, ttl_seconds: float = 60.0, name: str = "") -> None:
        super().__init__(name or "SignalTTL")
        self._ttl = ttl_seconds

    def apply(self, ctx: SignalContext, signal: Signal) -> Signal | None:
        if self._ttl <= 0:
            return signal
        if signal.timestamp_ns <= 0:
            return signal
        now_ns = ctx.bar_timestamp_ns or ctx.tick_timestamp_ns
        if now_ns <= 0 or now_ns <= signal.timestamp_ns:
            # G-SP-03 (2026-08-15): 旧实现 now 恒取 ctx 时间, 而 process() 路径
            # signal.timestamp_ns 就是由同一 ctx 时间盖章的 → age 恒 0 → 死过滤器。
            # ctx 时间未领先于信号时间 (同源盖章 / 无 ctx 时间) 时改按**到达墙钟**
            # 计龄: 实盘迟到/积压信号 (age > ttl) 被正确丢弃。
            # 口径提示: 墙钟计龄在 TestClock 历史时间回测下会误杀同源信号 ——
            # 本过滤器当前仅 event_driven 实盘策略使用, 无回测消费方; 若未来接入
            # 回测管线须显式传领先的 ctx 时间或改用引擎时钟。
            now_ns = int(time.time() * 1e9)
        age = (now_ns - signal.timestamp_ns) / 1e9
        if age > self._ttl:
            logger.debug(
                "[%s] 信号过期: age=%.1fs ttl=%.0fs",
                self.name,
                age,
                self._ttl,
            )
            return None
        return signal

    def reset(self) -> None:
        pass


class PortfolioStateFilter(SignalFilter):
    """组合状态过滤器 —— 基于当前持仓状态决定是否允许信号通过.

    参数
    ----
    require_flat : bool
        仅允许在空仓时通过（默认 True）.
    require_position : bool
        仅允许在有仓位时通过（默认 False）.
    block_reversal : bool
        如果信号方向与当前持仓方向相反，拦截该信号（防止裸反转，默认 True）.
    """

    def __init__(
        self,
        *,
        require_flat: bool = True,
        require_position: bool = False,
        block_reversal: bool = True,
        name: str = "",
    ) -> None:
        super().__init__(name or "PortfolioState")
        self._require_flat = require_flat
        self._require_position = require_position
        self._block_reversal = block_reversal

    def apply(self, ctx: SignalContext, signal: Signal) -> Signal | None:
        if self._require_flat and not ctx.portfolio_is_flat:
            logger.debug(
                "[%s] 非空仓，拦截",
                self.name,
            )
            return None
        if self._require_position and ctx.portfolio_is_flat:
            logger.debug(
                "[%s] 空仓，拦截（require_position）",
                self.name,
            )
            return None
        if self._block_reversal:
            norm = signal.direction.upper()
            if ctx.portfolio_is_long and norm == "SELL":
                logger.debug(
                    "[%s] 持多仓时拒绝卖出信号（block_reversal）",
                    self.name,
                )
                return None
            if ctx.portfolio_is_short and norm == "BUY":
                logger.debug(
                    "[%s] 持空仓时拒绝买入信号（block_reversal）",
                    self.name,
                )
                return None
        return signal

    def reset(self) -> None:
        pass


class TimeWindowFilter(SignalFilter):
    """交易时间窗口过滤器（基于 bar.ts_event 的纳秒时间戳）.

    参数
    ----
    open_utc_hour : int
        允许交易开始的 UTC 小时（默认 1，对应北京时间 9:00）.
    close_utc_hour : int
        允许交易结束的 UTC 小时（默认 7，对应北京时间 15:00）.
    close_minute : int
        close 小时的分钟偏移（默认 0）.
    """

    def __init__(
        self,
        open_utc_hour: int = 1,
        close_utc_hour: int = 7,
        close_minute: int = 0,
        name: str = "",
    ) -> None:
        super().__init__(name or "TimeWindow")
        self._open_ns = open_utc_hour * 3_600_000_000_000
        self._close_ns = close_utc_hour * 3_600_000_000_000 + close_minute * 60_000_000_000

    def apply(self, ctx: SignalContext, signal: Signal) -> Signal | None:
        ts = ctx.bar_timestamp_ns or ctx.tick_timestamp_ns
        if ts <= 0:
            return signal
        sod_ns = (ts // 86_400_000_000_000) * 86_400_000_000_000
        intraday = ts - sod_ns
        if intraday < self._open_ns:
            logger.debug(
                "[%s] 未到开盘时间: 日内=%dns",
                self.name,
                intraday,
            )
            return None
        if intraday >= self._close_ns:
            logger.debug(
                "[%s] 已过收盘时间: 日内=%dns",
                self.name,
                intraday,
            )
            return None
        return signal

    def reset(self) -> None:
        pass


class MaxPositionFilter(SignalFilter):
    """最大持仓过滤器 —— 如果净仓位已超过上限，拦截同向信号.

    参数
    ----
    max_qty : int
        最大持仓数量（默认 1000）.设为 0 禁用.
    """

    def __init__(self, max_qty: int = 1000, name: str = "") -> None:
        super().__init__(name or "MaxPosition")
        self._max_qty = max_qty

    def apply(self, ctx: SignalContext, signal: Signal) -> Signal | None:
        if self._max_qty <= 0:
            return signal
        norm = signal.direction.upper()
        pos_qty = abs(ctx.net_position_qty)
        if norm == "BUY" and ctx.portfolio_is_long and pos_qty >= self._max_qty:
            logger.debug(
                "[%s] 多仓已达上限: %d >= %d",
                self.name,
                pos_qty,
                self._max_qty,
            )
            return None
        if norm == "SELL" and ctx.portfolio_is_short and pos_qty >= self._max_qty:
            logger.debug(
                "[%s] 空仓已达上限: %d >= %d",
                self.name,
                pos_qty,
                self._max_qty,
            )
            return None
        return signal

    def reset(self) -> None:
        pass


class VolumeSurgeFilter(SignalFilter):
    """成交量放量确认过滤器 —— 要求当前 bar 成交量 ≥ N 倍均量.

    参数
    ----
    period : int
        成交量 MA 周期（默认 20）.
    multiplier : float
        放量倍数阈值（默认 1.5）.
    """

    def __init__(
        self,
        period: int = 20,
        multiplier: float = 1.5,
        name: str = "",
    ) -> None:
        super().__init__(name or "VolumeSurge")
        self._period = period
        self._multiplier = multiplier
        self._volumes: list[float] = []

    def apply(self, ctx: SignalContext, signal: Signal) -> Signal | None:
        vol = ctx.bar_volume
        if vol <= 0:
            return signal
        self._volumes.append(vol)
        if len(self._volumes) > self._period * 2:
            self._volumes = self._volumes[-self._period * 2 :]
        if len(self._volumes) < self._period:
            return signal
        avg_vol = sum(self._volumes[-self._period :]) / self._period
        if avg_vol <= 0:
            return signal
        if vol < avg_vol * self._multiplier:
            logger.debug(
                "[%s] 成交量不足: %.0f < %.0f×%.1f",
                self.name,
                vol,
                avg_vol,
                self._multiplier,
            )
            return None
        return signal

    def reset(self) -> None:
        self._volumes.clear()


class DayTradeOnceFilter(SignalFilter):
    """每日仅交易一次过滤器 —— 同交易日不开第二单.

    参数
    ----
    get_session_date : callable | None
        从 bar_timestamp_ns 提取交易日期的函数（纳秒 → ISO 日期字符串）.
        默认按 UTC+8 提取.
    """

    def __init__(
        self,
        get_session_date: Any = None,
        name: str = "",
    ) -> None:
        super().__init__(name or "DayTradeOnce")
        self._get_date = get_session_date or self._default_session_date
        self._last_trade_date: str = ""

    @staticmethod
    def _default_session_date(ts_ns: int) -> str:
        from datetime import datetime

        from my_trader_pkg.common.tz_utils import CN_TZ

        return datetime.fromtimestamp(ts_ns / 1e9, tz=CN_TZ).date().isoformat()

    def apply(self, ctx: SignalContext, signal: Signal) -> Signal | None:
        ts = ctx.bar_timestamp_ns or ctx.tick_timestamp_ns
        if ts <= 0:
            return signal
        session = self._get_date(ts)
        if session == self._last_trade_date:
            logger.debug(
                "[%s] 今日已交易: %s",
                self.name,
                session,
            )
            return None
        return signal

    def mark_triggered(self, ctx: SignalContext) -> None:
        ts = ctx.bar_timestamp_ns or ctx.tick_timestamp_ns
        if ts > 0:
            self._last_trade_date = self._get_date(ts)

    def reset(self) -> None:
        self._last_trade_date = ""


class BandWidthFilter(SignalFilter):
    """带宽度过滤器 —— 当指标带宽过窄时拒绝信号（避免噪音交易）.

    用于均值回归类策略：band_width = upper - middle，过窄时不交易.

    参数
    ----
    upper_key : str
        ctx.indicator_values 中上轨 key（默认 "upper"）.
    middle_key : str
        ctx.indicator_values 中中轨 key（默认 "middle"）.
    min_abs : float
        最小绝对带宽（默认 0.0）.
    min_ratio : float
        最小带宽/中轨比例（默认 5e-4）.
    """

    def __init__(
        self,
        upper_key: str = "upper",
        middle_key: str = "middle",
        min_abs: float = 1e-6,
        min_ratio: float = 5e-4,
        name: str = "",
    ) -> None:
        super().__init__(name or "BandWidth")
        self._upper = upper_key
        self._middle = middle_key
        self._min_abs = min_abs
        self._min_ratio = min_ratio

    def apply(self, ctx: SignalContext, signal: Signal) -> Signal | None:
        upper = ctx.indicator_values.get(self._upper, 0.0)
        middle = ctx.indicator_values.get(self._middle, 0.0)
        band_width = upper - middle
        min_band = max(self._min_abs, abs(middle) * self._min_ratio)
        if band_width <= min_band:
            logger.debug(
                "[%s] 带宽过窄: bw=%.6f min=%.6f",
                self.name,
                band_width,
                min_band,
            )
            return None
        return signal

    def reset(self) -> None:
        pass


class MarketStateFilter(SignalFilter):
    """市场状态过滤器 —— 基于 ctx.custom["market_regime"] 放行/拦截信号.

    配合 ``market_state.ADXTracker`` 使用：
    策略在 ``on_bar`` 中将 ``tracker.regime`` 写入 ``ctx.custom["market_regime"]``，
    本过滤器据此决定是否放行.

    参数
    ----
    allowed_regimes : list[str]
        允许交易的市场状态列表，默认 ["ranging"]。
        例如：
        - 均值回归策略: ["ranging"]
        - 趋势跟踪策略: ["trending_up", "trending_down"]
        - 仅做多趋势: ["trending_up"]
    require_initialized : bool
        是否要求 ADX 已初始化（默认 True）。
        未初始化时（unknown）拒绝信号或放行取决于 ``pass_when_unknown``.
    pass_when_unknown : bool
        data 不足时是否放行（默认 True，避免因数据不足完全停摆）.
    """

    def __init__(
        self,
        allowed_regimes: list[str] | None = None,
        *,
        require_initialized: bool = True,
        pass_when_unknown: bool = True,
        name: str = "",
    ) -> None:
        super().__init__(name or "MarketState")
        self._allowed: frozenset[str] = frozenset(allowed_regimes or ["ranging"])
        self._require_init = require_initialized
        self._pass_unknown = pass_when_unknown

    def apply(self, ctx: SignalContext, signal: Signal) -> Signal | None:
        regime = str(ctx.custom.get("market_regime", "unknown"))
        if regime == "unknown":
            if self._require_init and not self._pass_unknown:
                logger.debug(
                    "[%s] 市场状态未初始化，拦截",
                    self.name,
                )
                return None
            return signal  # pass_when_unknown = True 时放行

        if regime not in self._allowed:
            logger.debug(
                "[%s] 市场状态 %s 不在允许列表 %s 中，拦截",
                self.name,
                regime,
                sorted(self._allowed),
            )
            return None

        logger.debug(
            "[%s] 市场状态 %s 放行",
            self.name,
            regime,
        )
        return signal

    def reset(self) -> None:
        pass


# ── 管道核心 ──────────────────────────────────────────────────────────────────


class SignalPipeline:
    """信号过滤管道 —— 责任链模式.

    将多个 SignalFilter 按添加顺序串联执行：
    - 任一 filter 返回 None → 管道终止，信号被拦截
    - 所有 filter 返回 Signal → 信号通过

    用法
    ----
    ::

        pipe = SignalPipeline("my_strategy")
        pipe.add(IndicatorValidityFilter(["bb"]))
        pipe.add(CooldownFilter(bars=3))

        def on_bar(self, bar):
            ctx = SignalContext.from_bar(bar, self)
            result = pipe.process(ctx)
            if result is not None:
                self._execute(result)
                pipe.notify_executed()
    """

    def __init__(self, name: str = "") -> None:
        self._name = name or "SignalPipeline"
        self._filters: list[SignalFilter] = []
        self._cooldown_filter: CooldownFilter | None = None
        self._day_trade_filter: DayTradeOnceFilter | None = None

    @property
    def name(self) -> str:
        return self._name

    @property
    def filters(self) -> list[SignalFilter]:
        return list(self._filters)

    def add(self, flt: SignalFilter) -> SignalPipeline:
        self._filters.append(flt)
        if isinstance(flt, CooldownFilter) and self._cooldown_filter is None:
            self._cooldown_filter = flt
        if isinstance(flt, DayTradeOnceFilter) and self._day_trade_filter is None:
            self._day_trade_filter = flt
        return self

    def process(
        self,
        ctx: SignalContext,
        *,
        direction: str = "",
        strength: float = 0.0,
        signal_source: str = "",
    ) -> Signal | None:
        sig = Signal(
            direction=direction,
            strength=strength,
            instrument_id=ctx.instrument_id,
            source=signal_source or ctx.source,
            timestamp_ns=ctx.bar_timestamp_ns or ctx.tick_timestamp_ns,
        )
        for flt in self._filters:
            try:
                sig = flt.apply(ctx, sig)  # type: ignore[assignment]
            except Exception:
                # G-SP-01 (2026-08-15): fail 模式显式定义 = fail-closed。
                # 过滤器异常不再冒泡进 on_bar/on_signal 炸掉策略回调,
                # 也绝不 fail-open 放行 —— 信号直接丢弃并留 ERROR 日志。
                logger.exception(
                    "[%s] 过滤器 %s 抛异常, fail-closed 丢弃信号",
                    self._name,
                    flt.filter_name(),
                )
                return None
            sig_any: Any = sig
            if sig_any is None:
                logger.debug(
                    "[%s] 被 %s 拦截",
                    self._name,
                    flt.filter_name(),
                )
                return None
        return sig

    def notify_executed(self, ctx: SignalContext | None = None) -> None:
        # 通知所有 CooldownFilter（BUG-006 修复：原实现只通知第一个）
        for flt in self._filters:
            if isinstance(flt, CooldownFilter):
                flt.mark_triggered()
        if self._day_trade_filter is not None and ctx is not None:
            self._day_trade_filter.mark_triggered(ctx)

    def reset(self) -> None:
        for flt in self._filters:
            flt.reset()


# ── 便捷构建 ───────────────────────────────────────────────────────────────────


_FILTER_REGISTRY: dict[str, type[SignalFilter]] = {
    "indicator_validity": IndicatorValidityFilter,
    "cooldown": CooldownFilter,
    "confirmation": ConfirmationFilter,
    "min_strength": MinStrengthFilter,
    "signal_ttl": SignalTTLFilter,
    "portfolio_state": PortfolioStateFilter,
    "time_window": TimeWindowFilter,
    "max_position": MaxPositionFilter,
    "volume_surge": VolumeSurgeFilter,
    "day_trade_once": DayTradeOnceFilter,
    "band_width": BandWidthFilter,
    "market_state": MarketStateFilter,
}


def pipeline_from_config(
    config: dict[str, Any],
    *,
    name: str = "",
    registry: dict[str, type[SignalFilter]] | None = None,
) -> SignalPipeline:
    reg = registry or _FILTER_REGISTRY
    pipe = SignalPipeline(name or config.get("name", "pipeline"))
    for spec in config.get("filters", []):
        ftype = spec.get("type", "")
        cls = reg.get(ftype)
        if cls is None:
            # G-SP-02 (2026-08-15): 未知过滤器 fail-closed 抛错, 不再静默跳过。
            # 旧实现 warning + continue = fail-open: 配置拼错过滤器名时该层防护
            # 无声缺失, 策略带病上线。
            raise ValueError(f"未知过滤器类型: {ftype!r}；可用: {sorted(reg.keys())}")
        params = {k: v for k, v in spec.items() if k != "type"}
        try:
            pipe.add(cls(**params))
        except TypeError as e:
            # G-SP-02: 参数构建失败同样 fail-closed (错配参数 = 配置错误, 上线即暴露)。
            raise ValueError(f"构建过滤器 {ftype} 失败 ({params}): {e}") from e
    return pipe


# ── Mixin ──────────────────────────────────────────────────────────────────────


# rc7 为唯一受支持运行时。
_NT_AVAILABLE = True
if _NT_AVAILABLE:

    class PipelineStrategyMixin:
        """SignalPipeline 策略 Mixin.

        提供 ``_init_pipeline()`` / ``_process_signal()`` 便捷方法.
        策略类需继承了本 Mixin + NT Strategy：

        ::

            class MyStrategy(PipelineStrategyMixin, Strategy):
                ...
        """

        pipeline: SignalPipeline | None = None

        def _init_pipeline(
            self,
            filters: list[SignalFilter],
            *,
            pipeline_name: str = "",
        ) -> None:
            name = pipeline_name or getattr(
                getattr(self, "config", None),
                "instrument_id",
                "signal_pipeline",
            )
            self.pipeline = SignalPipeline(str(name))
            for flt in filters:
                self.pipeline.add(flt)
            logger.info(
                "[%s] Pipeline 初始化完成: %d 个过滤器",
                self.pipeline.name,
                len(self.pipeline.filters),
            )

        def _make_context(
            self,
            bar: Any = None,
            tick: Any = None,
            **custom: Any,
        ) -> SignalContext:
            if bar is not None:
                return SignalContext.from_bar(bar, cast(Any, self), **custom)
            if tick is not None:
                return SignalContext.from_quote_tick(tick, cast(Any, self), **custom)
            return SignalContext(**custom)

        def _process_signal(
            self,
            ctx: SignalContext,
            *,
            direction: str = "",
            strength: float = 0.0,
            source: str = "",
        ) -> Signal | None:
            if self.pipeline is None:
                logger.warning("Pipeline 未初始化")
                return None
            return self.pipeline.process(
                ctx,
                direction=direction,
                strength=strength,
                signal_source=source,
            )

        def _notify_pipeline_executed(
            self,
            ctx: SignalContext | None = None,
        ) -> None:
            if self.pipeline is not None:
                self.pipeline.notify_executed(ctx)

        def _reset_pipeline(self) -> None:
            if self.pipeline is not None:
                self.pipeline.reset()

else:

    class PipelineStrategyMixin:  # type: ignore[no-redef]
        pipeline: SignalPipeline | None = None

        def _init_pipeline(self, filters: Any, **kw: Any) -> None:
            pass

        def _make_context(self, **kw: Any) -> Any:
            return SignalContext()

        def _process_signal(self, ctx: Any, **kw: Any) -> None:
            return None

        def _notify_pipeline_executed(self, ctx: Any = None) -> None:
            pass

        def _reset_pipeline(self) -> None:
            pass


# ── 导出 ────────────────────────────────────────────────────────────────────────

__all__ = [
    "BandWidthFilter",
    "ConfirmationFilter",
    "CooldownFilter",
    "DayTradeOnceFilter",
    "IndicatorValidityFilter",
    "MarketStateFilter",
    "MaxPositionFilter",
    "MinStrengthFilter",
    "PipelineStrategyMixin",
    "PortfolioStateFilter",
    "Signal",
    "SignalContext",
    "SignalFilter",
    "SignalPipeline",
    "SignalTTLFilter",
    "TimeWindowFilter",
    "VolumeSurgeFilter",
    "pipeline_from_config",
]
