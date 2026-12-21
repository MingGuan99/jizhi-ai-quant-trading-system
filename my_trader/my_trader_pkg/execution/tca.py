"""TCA (Transaction Cost Analysis) — Engine 内实时计算

什么时候算：每条订单进入终态（FILLED / PARTIALLY_FILLED → 不再变化）时算一次.
算什么：

  IS (Implementation Shortfall, bps)
    = ((avg_fill_price - decision_price) / decision_price) * 1e4 * sign
    sign = +1 for BUY（买高了 → 正数差），-1 for SELL（卖低了 → 正数差）
    → **正数 = 差于决策价；负数 = 优于决策价**

  VWAP slippage (bps)
    = ((avg_fill_price - vwap_in_window) / vwap_in_window) * 1e4 * sign
    vwap_in_window：订单 arrival_ms 到 finished_ms 之间的成交量加权均价

  Effective spread (bps)
    = (|avg_fill_price - mid_at_arrival| * 2 / mid_at_arrival) * 1e4

数据来源：
  - **decision_price = arrival_price = mid 价**：在订单首次出现（ACCEPTED / PENDING_NEW）时
    用最近一次 quote 的 (bid + ask) / 2 取样
  - **VWAP**：每条 quote 喂进来 → per-symbol 累加 turnover/volume；订单完成时
    取 arrival → finish 时段的差分

无需改 execution.py 或策略代码：bridge_actor 在 publish_order_event 时嗅探订单
状态 + 在 publish_quote 时累加 VWAP；TCAEngine 单例处理细节.
"""

from __future__ import annotations

import logging
import math
import threading
from collections import deque
from collections.abc import Callable
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.engine.persistence import TcaRecordRepo

logger = logging.getLogger(__name__)


_TERMINAL_STATUSES = frozenset({"FILLED", "CANCELED", "CANCELLED", "REJECTED", "EXPIRED"})


class _SymbolState:
    """每个标的一组：最近 mid 价 + 当日累计 turnover/volume 用于差分 VWAP."""

    __slots__ = ("last_mid", "last_quote_ts_ns", "turnover_history")

    def __init__(self) -> None:
        self.last_mid: float | None = None
        self.last_quote_ts_ns: int = 0
        # (ts_ns, cumulative_turnover, cumulative_volume) 时间序列
        # 用 deque 限长（默认保留近 8 小时 = 一个交易日 + 缓冲）
        self.turnover_history: deque[tuple[int, float, float]] = deque(maxlen=20000)


class TCAEngine:
    """全局单例.线程安全."""

    def __init__(self, publish_cb: Callable[[dict[str, Any]], None] | None = None) -> None:
        self._lock = threading.Lock()
        self._symbols: dict[str, _SymbolState] = {}
        # order_id → 到达快照
        self._arrivals: dict[str, dict[str, Any]] = {}
        self._publish = publish_cb
        # 防止 _arrivals 无界增长（订单从未进终态）：1 小时未完成的扔
        self._max_arrivals = 5000
        self._recovery_store: Any = None

    def configure_recovery(self, snapshot: Any) -> None:
        """启动接线时恢复已捕获的行情基准；损坏或读取错误不得当全新启动。"""
        state = snapshot.load("analytics:tca:v1")
        if state is not None:
            if not isinstance(state, dict) or state.get("version") != 1:
                raise ValueError("TCA 恢复状态版本无效")
            arrivals = state.get("arrivals")
            if not isinstance(arrivals, dict):
                raise ValueError("TCA 恢复状态缺少 arrival")
            for key, value in arrivals.items():
                if not isinstance(value, dict) or str(value.get("order_id")) != key:
                    raise ValueError("TCA 恢复 arrival 身份无效")
            with self._lock:
                self._arrivals = {key: dict(value) for key, value in arrivals.items()}
        with self._lock:
            if state is None:
                self._arrivals.clear()
            self._recovery_store = snapshot

    def _save_recovery_locked(self) -> None:
        if self._recovery_store is not None:
            self._recovery_store.save(
                "analytics:tca:v1",
                {"version": 1, "arrivals": self._arrivals},
            )

    def set_publish(self, cb: Callable[[dict[str, Any]], None] | None) -> None:
        with self._lock:
            self._publish = cb

    # ------------------------------------------------------------------
    # quote feed
    # ------------------------------------------------------------------
    def on_quote(self, quote: dict[str, Any]) -> None:
        sym = quote.get("instrument_id")
        if not sym:
            return
        bid = quote.get("bid_price")
        ask = quote.get("ask_price")
        turnover = quote.get("turnover")
        volume = quote.get("volume")
        ts_ns = int(quote.get("timestamp_ns") or 0) or clock.wall_ns()

        mid: float | None = None
        if bid is not None and ask is not None:
            try:
                b = float(bid)
                a = float(ask)
                if b > 0 and a > 0:
                    mid = (b + a) / 2.0
            except (TypeError, ValueError):
                logger.debug("买卖价解析失败，跳过中间价: bid=%r ask=%r", bid, ask, exc_info=True)
                pass

        with self._lock:
            st = self._symbols.get(sym)
            if st is None:
                st = _SymbolState()
                self._symbols[sym] = st
            if mid is not None:
                st.last_mid = mid
                st.last_quote_ts_ns = ts_ns
            if turnover is not None and volume is not None:
                try:
                    t = float(turnover)
                    v = float(volume)
                    if t >= 0 and v >= 0:
                        st.turnover_history.append((ts_ns, t, v))
                except (TypeError, ValueError):
                    logger.debug("成交额/量解析失败，跳过本笔: %r", turnover, exc_info=True)
                    pass

    # ------------------------------------------------------------------
    # order feed
    # ------------------------------------------------------------------
    def on_order_event(self, order: dict[str, Any]) -> None:
        order_id = str(order.get("order_id") or "")
        if not order_id:
            return
        sym = str(order.get("instrument_id") or "")
        status = str(order.get("status") or "").upper()
        record: dict[str, Any] | None = None

        with self._lock:
            # 已完成订单的历史重放不能以重启后的行情重新采样。
            completed = TcaRecordRepo.get(order_id) if self._recovery_store is not None else None
            if completed is not None:
                if status not in _TERMINAL_STATUSES:
                    return
                record = completed
            else:
                if order_id not in self._arrivals:
                    st = None if order.get("replayed") else self._symbols.get(sym)
                    arrival_ts = int(order.get("timestamp_ns") or 0) or clock.wall_ns()
                    self._arrivals[order_id] = {
                        "order_id": order_id,
                        "symbol": sym,
                        "side": str(order.get("side") or "").upper(),
                        "arrival_ns": arrival_ts,
                        "arrival_mid": st.last_mid if st else None,
                        "arrival_turnover": st.turnover_history[-1][1]
                        if st and st.turnover_history
                        else None,
                        "arrival_volume": st.turnover_history[-1][2]
                        if st and st.turnover_history
                        else None,
                    }
                    if len(self._arrivals) > self._max_arrivals:
                        oldest_key = next(iter(self._arrivals))
                        self._arrivals.pop(oldest_key, None)
                # 即使是重试，同一内存状态仍必须成功保存才可确认消费。
                self._save_recovery_locked()
                if status in _TERMINAL_STATUSES:
                    record = self._compute(self._arrivals[order_id], order)

            if record is not None:
                try:
                    TcaRecordRepo.upsert(record)
                except Exception as exc:
                    if self._recovery_store is not None:
                        raise
                    logger.warning("TCA 持久化失败: %s", exc)
                    return
                self._arrivals.pop(order_id, None)
                self._save_recovery_locked()

        if record is not None and self._publish is not None:
            try:
                self._publish(record)
            except Exception as exc:
                if self._recovery_store is not None:
                    raise
                logger.warning("TCA publish 失败: %s", exc)

    # ------------------------------------------------------------------
    # internal: 计算指标.调用方持锁.
    # ------------------------------------------------------------------
    def _compute(self, arrival: dict[str, Any], order: dict[str, Any]) -> dict[str, Any] | None:
        sym = arrival["symbol"]
        side = arrival["side"]
        try:
            avg_fill = float(order.get("avg_fill_price") or 0.0)
            filled_qty = int(order.get("filled_quantity") or 0)
        except (TypeError, ValueError):
            return None
        if avg_fill <= 0 or filled_qty <= 0:
            # 拒单 / 撤单 / 0 成交：仍然写一条记录，但只填基础字段
            return self._terminal_no_fill(arrival, order)

        sign = 1.0 if side == "BUY" else -1.0
        decision_price = arrival.get("arrival_mid")
        is_bps: float | None = None
        eff_spread_bps: float | None = None
        # P0-04 修复：显式校验 decision_price 为合法数值（非 None/NaN/Inf/≤0），
        # 避免静默跳过 IS/Effective Spread 计算。
        if decision_price is not None and math.isfinite(decision_price) and decision_price > 0:
            is_bps = ((avg_fill - decision_price) / decision_price) * 1e4 * sign
            eff_spread_bps = (abs(avg_fill - decision_price) * 2.0 / decision_price) * 1e4

        # VWAP in window: 用 turnover/volume 差分
        vwap_in_window: float | None = None
        st = self._symbols.get(sym)
        if (
            st is not None
            and arrival.get("arrival_turnover") is not None
            and arrival.get("arrival_volume") is not None
            and st.turnover_history
        ):
            end_t, end_v = st.turnover_history[-1][1], st.turnover_history[-1][2]
            d_turnover = end_t - float(arrival["arrival_turnover"])
            d_volume = end_v - float(arrival["arrival_volume"])
            if d_volume > 0 and d_turnover > 0:
                vwap_in_window = d_turnover / d_volume

        vwap_slippage_bps: float | None = None
        if vwap_in_window and vwap_in_window > 0:
            vwap_slippage_bps = ((avg_fill - vwap_in_window) / vwap_in_window) * 1e4 * sign

        finish_ms = int(clock.wall_sec() * 1000)
        return {
            "order_id": arrival["order_id"],
            "symbol": sym,
            "side": side,
            "filled_qty": filled_qty,
            "avg_fill_price": avg_fill,
            "decision_price": decision_price,
            "arrival_price": decision_price,
            "vwap_in_window": vwap_in_window,
            "is_bps": is_bps,
            "vwap_slippage_bps": vwap_slippage_bps,
            "effective_spread_bps": eff_spread_bps,
            "commission": float(order.get("commission") or 0.0),
            "notional": avg_fill * filled_qty,
            "created_at_ms": int(arrival["arrival_ns"] // 1_000_000),
            "finished_at_ms": finish_ms,
        }

    def _terminal_no_fill(self, arrival: dict[str, Any], order: dict[str, Any]) -> dict[str, Any]:
        finish_ms = int(clock.wall_sec() * 1000)
        return {
            "order_id": arrival["order_id"],
            "symbol": arrival["symbol"],
            "side": arrival["side"],
            "filled_qty": 0,
            "avg_fill_price": 0.0,
            "decision_price": arrival.get("arrival_mid"),
            "arrival_price": arrival.get("arrival_mid"),
            "vwap_in_window": None,
            "is_bps": None,
            "vwap_slippage_bps": None,
            "effective_spread_bps": None,
            "commission": float(order.get("commission") or 0.0),
            "notional": 0.0,
            "created_at_ms": int(arrival["arrival_ns"] // 1_000_000),
            "finished_at_ms": finish_ms,
        }

    # ------------------------------------------------------------------
    # 查询
    # ------------------------------------------------------------------
    @staticmethod
    def recent(limit: int = 200) -> list[dict[str, Any]]:
        return TcaRecordRepo.recent(limit)

    @staticmethod
    def summary_today() -> dict[str, Any]:
        return TcaRecordRepo.summary_today()


# 进程级单例
engine = TCAEngine()


__all__ = ["TCAEngine", "engine"]
