"""涨跌停状态追踪器

实时维护每个标的的涨跌停状态，供策略层和执行层查询.
当标的封板（涨停或跌停）时，策略应避免在该方向下单.

设计要点
--------
- 从 HuaxinQuoteTick 的 last_price / upper_limit / lower_limit 推断封板状态
- 线程安全：使用 threading.Lock 保护内部状态
- 提供 is_at_limit_up / is_at_limit_down / is_sealed 等便捷查询
- S-006 修复（2026-05-21）：封板状态带陈旧度（staleness）守护——某标的
  行情通道断流时不再无限沿用旧封板状态，超过 ``limit_staleness_seconds``
  未更新即视为「未封板」，避免用过期状态误拒合法订单（尤其止损 SELL）。
"""

from __future__ import annotations

import logging
import math
import threading
import time
from typing import Any

from my_trader_pkg.common.quote_utils import is_valid_price

# D-16 收敛 (2026-05-09): 走 ConfigManager 权威源。注意（DOC-DG-102 勘误）：下方
# 常量在 import 期一次性求值固化——yaml hot reload 不会反映到默认值，热更新需重启
# 进程；显式传参构造的实例不受影响。类型校验在 schema 注册侧生效。
from my_trader_pkg.configs import get_config as _get_config

logger = logging.getLogger(__name__)

# A 股最小价格档位 0.01 元；默认半档容差 0.005，避免 float roundtrip 误差
# 让"恰好打到涨停"被判负.环境变量仍可覆盖（极端 ETF/可转债场景需调整）.
_LIMIT_TOLERANCE_ABS: float = _get_config().get_float(
    "risk.price_protection.limit_tolerance_abs", 0.005
)
_LIMIT_TOLERANCE_REL: float = _get_config().get_float(
    "risk.price_protection.limit_tolerance_rel", 0.001
)
# J3-B5 B5-03：相对容差带宽上限（元）。高价股下 0.1% 相对容差可达 1.65 元
# ≈ 165 个最小价位，远超「容忍 limit 计算误差」的本意 —— rel 带宽被钳到
# 该绝对上限内（默认 0.02 元 = 2 档）。
_REL_TOLERANCE_MAX: float = 0.02
# S-006 修复（2026-05-21）：封板状态最大有效期（秒）。
# tracker 的 last_price/upper/lower 来自行情 tick；若某标的行情通道断流，
# tracker 会一直保留旧封板状态。查询接口一旦超过本阈值未更新即视为数据
# 陈旧，is_at_limit_*/should_skip_* 返回「未封板」(False)——这是安全方向：
# 漏判封板的后果仅为订单挂柜台不成交（无资金损失），而用过期封板状态
# 误拒合法订单（尤其止损 SELL）会让持仓无法离场。<=0 表示禁用陈旧度检查。
# A 股 L2/L1 快照即使在一字板也每 ~3s 推送一次，正常封板标的永远 fresh，
# 只有真实断流才会触发陈旧降级。
_LIMIT_STALENESS_SECONDS: float = _get_config().get_float(
    "risk.price_protection.limit_staleness_seconds", 30.0
)


class PriceLimitTracker:
    """涨跌停状态追踪器.

    更新涨跌停信息应在行情回调中进行（热路径需高效）.
    查询接口可在策略 on_bar / on_quote_tick 中同步使用.

    Usage
    -----
    >>> tracker = PriceLimitTracker()
    >>> tracker.update("600000.SH", last=10.0, upper=10.5, lower=9.5)
    >>> tracker.is_at_limit_up("600000.SH")
    False
    >>> tracker.update("600000.SH", last=10.5, upper=10.5, lower=9.5)
    >>> tracker.is_at_limit_up("600000.SH")
    True
    """

    def __init__(
        self,
        tolerance: float | None = None,
        staleness_seconds: float | None = None,
        tolerance_rel: float | None = None,
    ) -> None:
        self._tolerance_abs: float = tolerance if tolerance is not None else _LIMIT_TOLERANCE_ABS
        # J3-B5 B5-03（2026-09-28）：rel 容差补构造覆盖（此前第 33-35 行注释
        # 「显式传参构造的实例不受影响」对 rel 不成立）。相对带宽的绝对上限
        # _REL_TOLERANCE_MAX 在 _within_tolerance 处对乘积生效 —— 容差的本意
        # 是容忍 limit 计算的 float roundtrip 误差（远小于半档），不是容忍
        # 价格偏离；高价股下 0.1% 相对容差 = 1.65 元 ≈ 165 个最小价位，会把
        # 涨停价下方 0.1% 内的任意成交价判为「封板」致 should_skip_buy 误跳。
        self._tolerance_rel: float = (
            tolerance_rel if tolerance_rel is not None else _LIMIT_TOLERANCE_REL
        )
        # S-006：封板状态陈旧度阈值（秒）。``is None`` 而非 ``or``，让显式传
        # ``0.0`` 的「禁用陈旧度检查」调用方生效，不被默认值覆盖。
        self._staleness_seconds: float = (
            staleness_seconds if staleness_seconds is not None else _LIMIT_STALENESS_SECONDS
        )
        self._lock = threading.Lock()
        self._last_price: dict[str, float] = {}
        self._upper_limit: dict[str, float] = {}
        self._lower_limit: dict[str, float] = {}
        self._timestamp_ns: dict[str, int] = {}
        # S-006：每标的最近一次有效 update 的 monotonic 时间戳（秒），
        # 用于陈旧度判定。仅在 update 通过价格校验后写入。
        self._updated_at: dict[str, float] = {}

    def _within_tolerance(self, price: float, limit: float) -> bool:
        abs_diff = abs(price - limit)
        # J3-B5 B5-03：相对带宽钳到绝对上限内 —— 高价股下 limit*rel 乘积过宽
        # （1650 元 × 0.1% = 1.65 元 ≈ 165 档）会把涨停价下方任意价判「封板」。
        rel_band = min(abs(limit) * self._tolerance_rel, _REL_TOLERANCE_MAX)
        rel_threshold = max(self._tolerance_abs, rel_band)
        return abs_diff <= rel_threshold

    _is_valid_price = staticmethod(is_valid_price)

    def update(
        self,
        instrument_id: str,
        last_price: float,
        upper_limit: float,
        lower_limit: float,
        timestamp_ns: int = 0,
    ) -> None:
        """更新某标的的涨跌停状态.

        应在每次收到行情 tick 时调用.

        Parameters
        ----------
        instrument_id: str
            标的代码（如 "600000.SH"）
        last_price: float
            最新成交价
        upper_limit: float
            涨停价
        lower_limit: float
            跌停价
        timestamp_ns: int
            行情时间戳（纳秒）
        """
        if not self._is_valid_price(last_price):
            return
        if (
            not math.isfinite(last_price)
            or not math.isfinite(upper_limit)
            or not math.isfinite(lower_limit)
        ):
            return
        if not self._is_valid_price(upper_limit):
            return
        if not self._is_valid_price(lower_limit):
            return

        with self._lock:
            self._last_price[instrument_id] = last_price
            self._upper_limit[instrument_id] = upper_limit
            self._lower_limit[instrument_id] = lower_limit
            if timestamp_ns > 0:
                self._timestamp_ns[instrument_id] = timestamp_ns
            # S-006：记录本次有效更新的本地单调时钟时间，供陈旧度判定。
            self._updated_at[instrument_id] = time.monotonic()

    def _is_stale_locked(self, instrument_id: str) -> bool:
        """判断某标的封板状态是否已陈旧（调用方必须持有 ``self._lock``）.

        S-006：陈旧度检查禁用（``_staleness_seconds <= 0``）时恒返回
        ``False``（保留旧行为）；否则当距最近一次有效 update 超过阈值、
        或从未记录过更新时间时返回 ``True``。
        """
        if self._staleness_seconds <= 0:
            return False
        updated_at = self._updated_at.get(instrument_id)
        if updated_at is None:
            return True
        return (time.monotonic() - updated_at) > self._staleness_seconds

    def is_at_limit_up(self, instrument_id: str) -> bool:
        """检查标的是否在涨停价.

        S-006：行情数据陈旧（超过 ``_staleness_seconds`` 未更新）时返回
        ``False``，不沿用过期封板状态。
        """
        with self._lock:
            last = self._last_price.get(instrument_id)
            upper = self._upper_limit.get(instrument_id)
            stale = self._is_stale_locked(instrument_id)
        if last is None or upper is None or stale:
            return False
        return self._within_tolerance(last, upper)

    def is_at_limit_down(self, instrument_id: str) -> bool:
        """检查标的是否在跌停价.

        S-006：行情数据陈旧（超过 ``_staleness_seconds`` 未更新）时返回
        ``False``，不沿用过期封板状态。
        """
        with self._lock:
            last = self._last_price.get(instrument_id)
            lower = self._lower_limit.get(instrument_id)
            stale = self._is_stale_locked(instrument_id)
        if last is None or lower is None or stale:
            return False
        return self._within_tolerance(last, lower)

    def is_sealed(self, instrument_id: str) -> bool:
        """检查标的是否封板（涨停或跌停）."""
        return self.is_at_limit_up(instrument_id) or self.is_at_limit_down(instrument_id)

    def should_skip_buy(self, instrument_id: str) -> tuple[bool, str]:
        """检查是否应跳过买入.

        Returns
        -------
        (skip, reason)
            skip=True 表示应跳过买入（涨停封板），reason 是人类可读的原因.
        """
        if self.is_at_limit_up(instrument_id):
            return True, f"{instrument_id} 涨停封板，跳过买入"
        return False, ""

    def should_skip_sell(self, instrument_id: str) -> tuple[bool, str]:
        """检查是否应跳过卖出.

        Returns
        -------
        (skip, reason)
            skip=True 表示应跳过卖出（跌停封板），reason 是人类可读的原因.
        """
        if self.is_at_limit_down(instrument_id):
            return True, f"{instrument_id} 跌停封板，跳过卖出"
        return False, ""

    def get_state(self, instrument_id: str) -> dict[str, Any]:
        """获取某标的的完整涨跌停状态快照.

        S-006：``is_at_limit_up`` / ``is_at_limit_down`` 与查询接口口径一致——
        数据陈旧时一律为 ``False``；新增 ``is_stale`` 字段供监控展示。
        """
        with self._lock:
            last = self._last_price.get(instrument_id)
            upper = self._upper_limit.get(instrument_id)
            lower = self._lower_limit.get(instrument_id)
            stale = self._is_stale_locked(instrument_id)
            return {
                "instrument_id": instrument_id,
                "last_price": last or 0.0,
                "upper_limit": upper or 0.0,
                "lower_limit": lower or 0.0,
                "is_at_limit_up": (
                    last is not None
                    and upper is not None
                    and not stale
                    and self._within_tolerance(last, upper)
                ),
                "is_at_limit_down": (
                    last is not None
                    and lower is not None
                    and not stale
                    and self._within_tolerance(last, lower)
                ),
                "is_stale": stale,
                "timestamp_ns": self._timestamp_ns.get(instrument_id, 0),
            }

    def clear(self, instrument_id: str | None = None) -> None:
        """清除状态数据."""
        with self._lock:
            if instrument_id is not None:
                self._last_price.pop(instrument_id, None)
                self._upper_limit.pop(instrument_id, None)
                self._lower_limit.pop(instrument_id, None)
                self._timestamp_ns.pop(instrument_id, None)
                self._updated_at.pop(instrument_id, None)
            else:
                self._last_price.clear()
                self._upper_limit.clear()
                self._lower_limit.clear()
                self._timestamp_ns.clear()
                self._updated_at.clear()


_GLOBAL_PRICE_LIMIT_TRACKER: PriceLimitTracker | None = None
_TRACKER_LOCK = threading.Lock()


def get_price_limit_tracker() -> PriceLimitTracker:
    """获取全局单例 PriceLimitTracker."""
    from my_trader_pkg.engine.engine_context import get_engine_context

    ctx = get_engine_context()
    tracker = getattr(ctx, "price_limit_tracker", None) if ctx is not None else None
    if tracker is not None:
        return tracker
    global _GLOBAL_PRICE_LIMIT_TRACKER
    if _GLOBAL_PRICE_LIMIT_TRACKER is None:
        with _TRACKER_LOCK:
            if _GLOBAL_PRICE_LIMIT_TRACKER is None:
                _GLOBAL_PRICE_LIMIT_TRACKER = PriceLimitTracker()
    return _GLOBAL_PRICE_LIMIT_TRACKER


def _clear_engine_context_tracker() -> None:
    """清 ``EngineContext.price_limit_tracker``（权威模块，非 shim 裸名）。"""
    from my_trader_pkg.engine.engine_context import get_engine_context

    ctx = get_engine_context()
    attached = getattr(ctx, "price_limit_tracker", None) if ctx is not None else None
    if attached is None:
        return
    attached.clear()


def reset_price_limit_tracker_for_test() -> None:
    """测试辅助: 清空 ``PriceLimitTracker`` 跨测试泄漏态并复位模块级单例.

    优先 ``clear()`` 清内部 dict; 再置 ``_GLOBAL_PRICE_LIMIT_TRACKER = None``,
    避免全量套件中 ``update`` / 封板态残留泄漏到后续 submit / 风控路径.
    不调用 ``get_price_limit_tracker()`` 以免意外构造尚未存在的单例;
    ``engine_context`` 上的 tracker 若存在则就地 ``clear()``.
    """
    global _GLOBAL_PRICE_LIMIT_TRACKER

    try:
        _clear_engine_context_tracker()
    except Exception as exc:
        logger.debug("reset_price_limit_tracker_for_test: %s", exc)

    if _GLOBAL_PRICE_LIMIT_TRACKER is not None:
        _GLOBAL_PRICE_LIMIT_TRACKER.clear()
    with _TRACKER_LOCK:
        _GLOBAL_PRICE_LIMIT_TRACKER = None
