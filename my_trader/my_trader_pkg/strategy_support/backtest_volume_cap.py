"""回测成交量参与率约束（AUD-20261218-pool-replay-backtest-audit K-05b / M-05）.

缺口：NT 的 K 线撮合把一根 K 线拆成开高低收四个价位、各挂「成交量 / 4」，超出部分按劣一档
**无限量**成交 —— 成交量 1000 的 K 线上买 100 万股全部成交（审计 evidence/fill_probe）。

口径
----
单笔成交不超过当根 K 线成交量（换算成股）× 参与率，同一根 K 线上同一标的的多笔委托共享
额度。超出部分**不成交**：NT 按本模块给出的有限盘口部分成交，余量留在委托上、不在后续 K 线
补成交，策略可撤单或次日重下（池回放策略在记账阶段撤余量、次日继续补）。买入可成交量按整手
向下取整，避免零股买入。触顶时盘口与 NT 默认撮合同形：最优价挂「原始成交量 / 4」，其余额度
挂劣一档，成交价口径与额度内一致。

- 成交量单位：xtdata 日线 / 分钟线 ``volume`` 的单位是**手**（2026-12-20 只读取证：
  600000.SH、000001.SZ、159915.SZ 的 amount ÷ (volume × close) ≈ 100），按
  ``bar_volume_shares`` 换成股 / 份：股票与场内基金 × 100，可转债按一手 10 张 × 10（可转债
  未取到本地样本，属假设，见审计账本）。文件 / 合成行情按同一口径解释。
- 参与率默认 ``DEFAULT_VOLUME_PARTICIPATION = 0.25``：出处为米筐 RQAlpha 模拟撮合模块
  ``sys_simulation.volume_percent`` 的默认值 0.25（A 股回测框架通行口径）。按交易所经任务的
  ``per_venue_configs.<venue>.volume_participation`` 调整，合法区间 (0, 1]，非法值拒绝任务。
- 成交量取撮合时缓存里该标的最新一根 K 线。次日开盘假设下 K 线已平移：成交价是 T 日开盘价，
  成交量仍是标签日 D 的成交量（近似；D 日量决策时已知，T 日量未知）。
- 成交量缺失或 ≤0（无量的合成 / 文件行情）或引擎无行情缓存时不约束，计数 ``no_volume_checks``。
- venue 配了随机撮合（``prob_slippage`` / ``prob_fill_on_limit``）时 NT 用官方
  ``LimitOrderPartialFillModel``（不可子类化），参与率不生效，结果列出该 venue。

统计写入 ``metrics.volume_participation``：参与率、触顶次数、触顶时未成交股数与明细（前 50 条），
与守卫拒单统计（K-03）分开记，不混。
"""

from __future__ import annotations

import functools
import math
from typing import Any

DEFAULT_VOLUME_PARTICIPATION = 0.25
VOLUME_CAP_REASON = "volume_cap"
_MAX_EVENTS = 50
_MAX_ENGINES = 32
#: xtdata K 线 ``volume`` 每单位对应的股 / 份 / 张数（按板块；缺省为股票 / 基金的一手 100）。
XTDATA_VOLUME_UNIT = {"CB": 10}
_DEFAULT_VOLUME_UNIT = 100
#: ``str(engine.instance_id)`` → {venue: 参与率模型}；collect_results 取统计后弹出。
_MODELS: dict[str, dict[str, Any]] = {}


def bar_volume_shares(instrument_id: str, raw_volume: float) -> float:
    """K 线原始成交量（xtdata 单位：手）→ 股 / 份 / 张。"""
    from my_trader_pkg.adapters.common.a_share_market_rules import classify_board

    unit = XTDATA_VOLUME_UNIT.get(classify_board(str(instrument_id)), _DEFAULT_VOLUME_UNIT)
    return float(raw_volume) * unit


def resolve_volume_participation(value: Any = None) -> float:
    """参与率：未配置取默认；非数值或不在 (0, 1] 时抛 ``ValueError``（不静默改口径）。"""
    if value is None:
        return DEFAULT_VOLUME_PARTICIPATION
    try:
        rate = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"volume_participation 必须为数值: {value!r}") from exc
    if not math.isfinite(rate) or not 0.0 < rate <= 1.0:
        raise ValueError(f"volume_participation 必须位于 (0, 1]: {value!r}")
    return rate


@functools.cache
def volume_capped_fill_model_class() -> type:
    """``VolumeCappedFillModel`` 类（依赖 NT，首次使用时构造）。"""
    from nautilus_trader.execution import FillModel
    from nautilus_trader.model import AggregationSource, BookOrder, BookType, OrderBook, OrderSide

    class VolumeCappedFillModel(FillModel):
        """按当根成交量 × 参与率给出有限盘口；额度内返回 ``None`` 走 NT 默认撮合。"""

        def __init__(self, rate: float, cache: Any) -> None:
            self.rate = rate
            self.cache = cache
            self.consumed: dict[tuple[str, int], float] = {}
            self.events: list[dict[str, Any]] = []
            self.no_volume_checks = 0
            self._bar_types: dict[str, list[Any]] = {}

        def _current_bar(self, instrument_id: Any) -> Any:
            if self.cache is None:
                return None
            key = str(instrument_id)
            if key not in self._bar_types:
                self._bar_types[key] = list(
                    self.cache.bar_types(AggregationSource.EXTERNAL, instrument_id) or []
                )
            bars = [b for b in (self.cache.bar(bt) for bt in self._bar_types[key]) if b is not None]
            return max(bars, key=lambda b: b.ts_event) if bars else None

        def get_orderbook_for_fill_simulation(
            self, instrument: Any, order: Any, best_bid: Any = None, best_ask: Any = None
        ) -> Any:
            buy = order.side == OrderSide.BUY
            price = best_ask if buy else best_bid
            bar = self._current_bar(instrument.id)
            raw = float(bar.volume) if bar is not None else 0.0
            if price is None or raw <= 0.0:
                self.no_volume_checks += 1
                return None
            volume = bar_volume_shares(str(instrument.id), raw)
            slot = (str(instrument.id), int(bar.ts_event))
            remaining = max(math.floor(volume * self.rate) - self.consumed.get(slot, 0.0), 0.0)
            leaves = float(order.leaves_qty)
            if leaves <= remaining:
                self.consumed[slot] = self.consumed.get(slot, 0.0) + leaves
                return None
            lot = float(getattr(instrument, "lot_size", None) or 1) if buy else 1.0
            allowed = math.floor(remaining / lot) * lot if lot > 0 else remaining
            self.consumed[slot] = self.consumed.get(slot, 0.0) + allowed
            self.events.append(
                {
                    "instrument_id": slot[0],
                    "bar_ts": slot[1],
                    "side": "BUY" if buy else "SELL",
                    "client_order_id": str(order.client_order_id),
                    "requested": leaves,
                    "allowed": allowed,
                    "unfilled": leaves - allowed,
                    "bar_volume": raw,
                    "bar_volume_shares": volume,
                }
            )
            book = OrderBook(instrument.id, BookType.L2_MBP)
            side = OrderSide.SELL if buy else OrderSide.BUY
            # 与 NT 默认 K 线撮合同形：最优价挂原始成交量 / 4，其余额度挂劣一档。
            best_qty = min(allowed, math.floor(raw / 4))
            tick = instrument.price_increment.as_double()
            worse = instrument.make_price(price.as_double() + (tick if buy else -tick))
            for seq, (px, qty) in enumerate(((price, best_qty), (worse, allowed - best_qty))):
                if qty > 0:
                    book.add(BookOrder(side, px, instrument.make_qty(qty), seq + 1), 0, seq + 1, 0)
            return book

    return VolumeCappedFillModel


def is_stochastic_fill_model(model: Any) -> bool:
    """venue 撮合模型是否为随机撮合（非 NT 默认 ``FillModel``，参与率无法叠加）。"""
    from nautilus_trader.execution import FillModel

    return model is not None and type(model) is not FillModel


def _register(engine: Any, venue: str, entry: Any) -> None:
    key = str(getattr(engine, "instance_id", ""))
    if key not in _MODELS and len(_MODELS) >= _MAX_ENGINES:
        _MODELS.pop(next(iter(_MODELS)))  # 未收集结果的旧引擎（异常中断）不无限累积
    _MODELS.setdefault(key, {})[venue] = entry


def make_volume_capped_fill_model(engine: Any, venue: str, rate: Any = None) -> Any:
    """为 venue 构造参与率撮合模型并登记到本引擎（参与率非法抛 ``ValueError``）。"""
    rate_ok = resolve_volume_participation(rate)
    model = volume_capped_fill_model_class()(rate_ok, getattr(engine, "cache", None))
    _register(engine, venue, model)
    return model


def mark_volume_cap_replaced(engine: Any, venue: str, reason: str) -> None:
    """venue 撮合模型是随机撮合：参与率不生效，结果里列出 venue 与原因。"""
    _register(engine, venue, reason)


def pop_volume_participation_summary(engine: Any) -> dict[str, Any] | None:
    """取出本引擎的参与率统计（无登记返回 ``None``）。"""
    models = _MODELS.pop(str(getattr(engine, "instance_id", "")), None)
    if models is None:
        return None
    active = {v: m for v, m in models.items() if not isinstance(m, str)}
    events = [e for m in active.values() for e in m.events]
    return {
        "participation_rate": {v: m.rate for v, m in sorted(active.items())},
        "constrained_venues": sorted(active),
        "unconstrained_venues": {v: m for v, m in sorted(models.items()) if isinstance(m, str)},
        "capped_events": len(events),
        "capped_unfilled_qty": sum(e["unfilled"] for e in events),
        "no_volume_checks": sum(m.no_volume_checks for m in active.values()),
        "events": events[:_MAX_EVENTS],
    }
