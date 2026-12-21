"""回测 TWAP 执行算法 —— 复用仓内 :class:`AShareExecAlgo`，不依赖 NT examples.

背景（rc8 结构性红）：``adapters.backtest_runner._build_exec_algorithm`` 原先从
``nautilus_trader.examples.algorithms.twap`` 导入 ``TWAPExecAlgorithm``；rc8 wheel
不再随包提供 ``nautilus_trader.examples``（site-packages 内无该目录），TWAP 回测
在导入处即失败。仓内已有 A 股切片算法（``execution/algo_nt.py``，支持
TWAP/VWAP/ICEBERG/POV），故以薄子类复用，不 vendor 上游 examples：

1. ``exec_algorithm_id=TWAP`` —— 与策略（``order_factory.market(exec_algorithm_id=
   ExecAlgorithmId("TWAP"))``）、前端 ``exec_algorithms=["TWAP"]`` 的白名单对齐；
2. 回测母单缺省切片参数 —— 母单只带 ``exec_algorithm_id``（无
   ``exec_algorithm_params``）或只带 ``horizon_secs``/``interval_secs`` 时，
   按母单自身（标的/方向/数量）与可选 horizon/interval 补齐 slots：slices /
   duration_sec / display_qty / algo_id / algo_type / price_limit / notes；
3. 回测价源 —— 未注入 ``quote_fn`` 时从 NT Cache 取最新报价（tick 级回测）或该
   标的最新 bar 收盘价（bar 级回测），使无通道接线的回测也能按 A 股整手限价
   子单切片；A 股整手/涨跌停/申报上限规则全部沿用父类。

隔离保证：``_resolve_params`` 采用「缺省值在下、显式参数在上」的字典合并 ——
生产 live 经 BridgeActor 投影的是 ``_PARAM_KEYS`` 全量参数，合并结果与入参逐键
相同（本类也只在回测装配处 ``_build_exec_algorithm`` 实例化），实盘显式参数路径
零变化。
"""

from __future__ import annotations

import math

from typing import Any

from nautilus_trader.model import AggregationSource, ExecAlgorithmId, InstrumentId
from nautilus_trader.trading import ExecutionAlgorithmConfig

from my_trader_pkg.common.paper_sandbox import quote_snapshot_from_cache
from my_trader_pkg.execution.algo_nt import AShareExecAlgo

#: 回测/前端白名单共用的算法 id（母单路由键）。
TWAP_ALGO_ID = ExecAlgorithmId("TWAP")

#: 母单无切片参数时的回测缺省值（A 股整手口径：5 片 / 120s / 100 股展示量）。
DEFAULT_SLICES = 5
DEFAULT_DURATION_SEC = 120
DEFAULT_DISPLAY_QTY = 100
#: 父类 on_order 的合法区间（slices ≥ 2、duration ≥ 60s）与防御性上界。
MIN_SLICES = 2
MAX_SLICES = 600
MIN_DURATION_SEC = 60
MAX_DURATION_SEC = 86_400


def _as_float(value: Any) -> float | None:
    """把策略传入的 horizon/interval（str 或数值）折成有限 float.

    缺失返回 None；非法/非有限值直接抛 ValueError（回测参数错误必须显式失败，
    不得静默退回默认切片）。
    """
    if value is None or isinstance(value, bool):
        return None
    out = float(value)
    if not math.isfinite(out):
        raise ValueError(f"horizon/interval 必须是有限数值: {value!r}")
    return out


class TWAPExecAlgorithm(AShareExecAlgo):
    """回测用 TWAP 执行算法（``exec_algorithm_id=TWAP``），复用 A 股切片本体.

    与父类的差异只有两处，均在回测装配路径（``_build_exec_algorithm``）生效：

    - :meth:`_resolve_params`：缺省切片参数补齐（显式参数优先）；
    - :meth:`_resolve_price`：``quote_fn`` 未接线时回落到 NT Cache 行情。

    Parameters
    ----------
    config : ExecutionAlgorithmConfig, optional
        缺省 ``exec_algorithm_id=TWAP``；父类其余关键字参数（progress_cb /
        quote_fn / lot_size_fn / inflight_fn / max_inflight）原样透传。
    """

    def __init__(self, config: ExecutionAlgorithmConfig | None = None, **kwargs: Any) -> None:
        super().__init__(
            config or ExecutionAlgorithmConfig(exec_algorithm_id=TWAP_ALGO_ID),
            **kwargs,
        )
        # 母单 symbol → 母单 InstrumentId：价源回落用母单真实标的，不反解 symbol
        # 字符串（live 侧 symbol 为 ``600519.SH``、回测侧为 ``600519.XSHG``，两种
        # 形态都曾有调用方使用）。
        self._instrument_by_symbol: dict[str, InstrumentId] = {}

    # ── 母单参数：回测缺省补齐（显式参数优先）──────────────────────────────

    def _resolve_params(self, order: Any) -> dict[str, Any]:
        """补齐回测母单缺失的切片参数；显式全量参数逐键原样透传."""
        explicit = dict(super()._resolve_params(order) or {})
        defaults = self._default_params(order, explicit)
        return {**defaults, **explicit}

    def _default_params(self, order: Any, explicit: dict[str, Any]) -> dict[str, Any]:
        """按母单自身 + 可选 horizon/interval 推导缺省切片参数."""
        instrument_id = getattr(order, "instrument_id", None)
        symbol = str(explicit.get("symbol") or "").strip().upper() or str(instrument_id or "")
        if instrument_id is not None and symbol:
            self._instrument_by_symbol[symbol] = instrument_id

        side = str(
            explicit.get("side") or getattr(getattr(order, "side", None), "name", "")
        ).upper()
        total_qty = explicit.get("total_qty")
        if total_qty is None:
            total_qty = _quantity_int(getattr(order, "quantity", None))

        duration_sec = DEFAULT_DURATION_SEC
        slices = DEFAULT_SLICES
        horizon = _as_float(explicit.get("horizon_secs"))
        interval = _as_float(explicit.get("interval_secs"))
        if horizon is not None and horizon > 0:
            duration_sec = max(MIN_DURATION_SEC, min(int(round(horizon)), MAX_DURATION_SEC))
            if interval is not None and interval > 0:
                # 片数按**调用方原始** horizon/interval 意图算，再落到父类的
                # duration 下界（60s）；用抬升后的 duration 反算会凭空放大片数。
                slices = max(MIN_SLICES, min(int(round(horizon / interval)), MAX_SLICES))

        return {
            "algo_type": "TWAP",
            "symbol": symbol,
            "side": side,
            "total_qty": total_qty,
            "slices": slices,
            "duration_sec": duration_sec,
            "display_qty": DEFAULT_DISPLAY_QTY,
            "price_limit": None,
            "algo_id": str(getattr(order, "client_order_id", "") or ""),
            "notes": "backtest default",
        }

    # ── 价源：quote_fn 未接线时回落 NT Cache ──────────────────────────────

    def _resolve_price(self, state: Any) -> float | None:
        """价格保护/行情优先，其次回测 Cache 报价或最新 bar 收盘价."""
        price = super()._resolve_price(state)
        if price is not None:
            return price
        # Parent None also means a protection rejection, not merely no feed.
        if state.price_limit is not None or self._quote_fn is not None:
            return None
        return self._cache_price(str(getattr(state, "symbol", "") or ""))

    def _cache_price(self, symbol: str) -> float | None:
        """symbol 对应的最新行情价：QuoteTick 优先，无 tick 数据时取最新 bar 收盘价."""
        cache = self.cache
        if cache is None or not symbol:
            return None
        instrument_id = self._instrument_by_symbol.get(symbol)
        if instrument_id is None:
            return None
        # 与 paper 通道共用同一「Cache 最新 QuoteTick → 价格 dict」口径，避免第二套
        # 买卖价/无效价判定（同语义双实现）。
        quote = quote_snapshot_from_cache(cache, str(instrument_id))
        if quote is not None:
            last = float(quote.get("last_price") or 0.0)
            if math.isfinite(last) and last > 0:
                return last
        if not hasattr(cache, "bar_types"):
            return None
        bar_types = cache.bar_types(AggregationSource.EXTERNAL, instrument_id=instrument_id)
        # NT backtest bars become available at ts_init (the interval close).
        # ts_event may label the interval open, so cannot rank mixed bar types.
        clock = self.clock
        if clock is None:
            # 未注册组件的裸实例没有回测时钟：无法判定 bar 是否已可得，fail-closed。
            return None
        now_ns = clock.timestamp_ns()
        latest_ns = -1
        latest_close: float | None = None
        conflicting = False
        for bar_type in bar_types:
            bar = cache.bar(bar_type)
            if bar is None:
                continue
            available_ns = getattr(bar, "ts_init", None)
            if (
                not isinstance(available_ns, int)
                or isinstance(available_ns, bool)
                or available_ns < 0
            ):
                return None
            if available_ns > now_ns:
                continue
            close = float(bar.close)
            if not math.isfinite(close) or close <= 0:
                continue
            if available_ns > latest_ns:
                latest_ns = available_ns
                latest_close = close
                conflicting = False
            elif available_ns == latest_ns and close != latest_close:
                conflicting = True
        return None if conflicting else latest_close


def _quantity_int(quantity: Any) -> int:
    """母单数量折整数股；缺失按 0，非法值显式抛错（不静默变成 0 股母单）."""
    if quantity is None:
        return 0
    return int(quantity)
