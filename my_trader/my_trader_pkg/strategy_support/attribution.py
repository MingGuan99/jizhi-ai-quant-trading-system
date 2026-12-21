"""业绩归因（PnL Attribution）实时引擎

每笔成交回报落表前，先把 PnL 按多个维度切片累加：
  - by_strategy   {strategy_id: {pnl, count}}
  - by_symbol     {instrument_id: {pnl, count}}
  - by_sector     {sector_label: {pnl, count}}
  - by_direction  {long_pnl, short_pnl}
  - realized vs unrealized

每条订单 / 持仓事件触发增量更新；周期性快照（默认 30s）写入
``attribution_snapshots`` 表，配合 ``AttributionView`` 显示当日演化曲线.

与 ``factor_attribution.py``（Brinson + Fama-French 数学库）的关系：
本模块只算"分桶 PnL"，是 Brinson allocation effect 的输入；真正的
benchmark 归因还需要 benchmark 数据（沪深 300 等），生产数据接通后
本模块的 ``snapshot()`` 输出可直接喂给 ``brinson_attribution()``.

线程安全：写入加锁；读取走快照拷贝.
"""

from __future__ import annotations

import logging
import math
import threading
from collections.abc import Callable
from datetime import date, datetime
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.clock import clock
from my_trader_pkg.engine.persistence import AttributionSnapshotRepo

logger = logging.getLogger(__name__)


from my_trader_pkg.market.sector_map import infer_board as _infer_sector

_TERMINAL_FILL = frozenset({"FILLED", "PARTIALLY_FILLED"})


class AttributionEngine:
    """全局单例.线程安全."""

    def __init__(self, publish_cb: Callable[[dict[str, Any]], None] | None = None) -> None:
        self._lock = threading.Lock()
        # R8 C4 (2026-09-06): 跨日清零用 CN_TZ 北京午夜 (对齐 research_worker/
        # strategy_attribution 同库口径) —— 本地时区部署在非东八区主机时,
        # 归因会在当地午夜而非收盘后清零, 当日归因被整体清掉重来。
        self._trade_date = datetime.now(tz=CN_TZ).date()
        # 每个维度：key → {pnl, count}
        self._by_strategy: dict[str, dict[str, float]] = {}
        self._by_symbol: dict[str, dict[str, float]] = {}
        self._by_sector: dict[str, dict[str, float]] = {}
        self._long_pnl = 0.0
        self._short_pnl = 0.0
        self._realized_pnl = 0.0
        self._unrealized_pnl = 0.0
        self._publish = publish_cb
        # 防重复：order_id → (filled_qty, commission)（订单回报的累计值）
        # 同一订单 PARTIALLY_FILLED → FILLED 多次回报，按差分计算贡献
        self._seen: dict[str, tuple[int, float]] = {}
        # 持仓快照覆盖式更新需要保存上次值
        self._position_pnl: dict[str, tuple[float, bool]] = {}
        self._position_pnl_breakdown: dict[str, tuple[float, float]] = {}
        self._recovery_store: Any = None

    def configure_recovery(self, snapshot: Any) -> None:
        """在消费前恢复同一交易日的桶及去重水位；损坏状态不能静默跳过。"""
        state = snapshot.load("analytics:attribution:v1")
        with self._lock:
            self._trade_date = date.min
            self._roll_date_locked()
            if state is not None:
                if not isinstance(state, dict) or state.get("version") != 1:
                    raise ValueError("归因恢复状态版本无效")
                saved_day = date.fromisoformat(str(state.get("trade_date")))
                if saved_day == self._trade_date:
                    for field in (
                        "by_strategy",
                        "by_symbol",
                        "by_sector",
                        "seen",
                        "position_pnl",
                        "position_pnl_breakdown",
                    ):
                        if not isinstance(state.get(field), dict):
                            raise ValueError(f"归因恢复状态缺少 {field}")
                    self._by_strategy = state["by_strategy"]
                    self._by_symbol = state["by_symbol"]
                    self._by_sector = state["by_sector"]
                    self._seen = {k: (int(v[0]), float(v[1])) for k, v in state["seen"].items()}
                    self._position_pnl = {
                        k: (float(v[0]), bool(v[1])) for k, v in state["position_pnl"].items()
                    }
                    self._position_pnl_breakdown = {
                        k: (float(v[0]), float(v[1]))
                        for k, v in state["position_pnl_breakdown"].items()
                    }
                    for field in ("long_pnl", "short_pnl", "realized_pnl", "unrealized_pnl"):
                        value = float(state[field])
                        if not math.isfinite(value):
                            raise ValueError("归因恢复状态包含非有限值")
                        setattr(self, f"_{field}", value)
            self._recovery_store = snapshot

    def _save_recovery_locked(self) -> None:
        if self._recovery_store is not None:
            self._recovery_store.save(
                "analytics:attribution:v1",
                {
                    "version": 1,
                    "trade_date": self._trade_date.isoformat(),
                    "by_strategy": self._by_strategy,
                    "by_symbol": self._by_symbol,
                    "by_sector": self._by_sector,
                    "long_pnl": self._long_pnl,
                    "short_pnl": self._short_pnl,
                    "realized_pnl": self._realized_pnl,
                    "unrealized_pnl": self._unrealized_pnl,
                    "seen": self._seen,
                    "position_pnl": self._position_pnl,
                    "position_pnl_breakdown": self._position_pnl_breakdown,
                },
            )

    def set_publish(self, cb: Callable[[dict[str, Any]], None] | None) -> None:
        with self._lock:
            self._publish = cb

    def on_order_event(self, order: dict[str, Any]) -> None:
        """订单事件入口.只对 FILLED / PARTIALLY_FILLED 增量计算贡献.

        贡献计算：每个 FILL 事件假设是市场中性的（fill 价 = 公允价），
        实际 PnL 留待 position_update 计算.这里贡献是 **notional 与方向**，
        让前端按维度看流量.

        真实 PnL 走 ``on_position_update``.
        """
        order_id = str(order.get("order_id") or "")
        if not order_id:
            return
        status = str(order.get("status") or "").upper()
        if status not in _TERMINAL_FILL:
            return
        try:
            avg_px = float(order.get("avg_fill_price") or 0.0)
            filled_qty = int(order.get("filled_quantity") or 0)
        except (TypeError, ValueError):
            return
        if avg_px <= 0 or filled_qty <= 0:
            return

        commission = float(order.get("commission") or 0.0)
        if not math.isfinite(commission):
            raise ValueError("归因费用不是有限值")
        symbol = str(order.get("instrument_id") or "")
        side = str(order.get("side") or "").upper()
        strategy_id = str(order.get("strategy_id") or "unknown")
        sector = _infer_sector(symbol)

        with self._lock:
            self._roll_date_locked()
            prev_qty, prev_commission = self._seen.get(order_id, (0, 0.0))
            if filled_qty < prev_qty:
                self._save_recovery_locked()
                return
            correction = bool(order.get("fee_correction"))
            next_commission = commission if correction else max(commission, prev_commission)
            if filled_qty == prev_qty and next_commission == prev_commission:
                self._save_recovery_locked()
                return
            contribution = -(next_commission - prev_commission)
            self._seen[order_id] = (filled_qty, next_commission)
            self._add(self._by_strategy, strategy_id, contribution)
            self._add(self._by_symbol, symbol, contribution)
            self._add(self._by_sector, sector, contribution)
            if side == "BUY":
                self._long_pnl += contribution
            else:
                self._short_pnl += contribution
            self._realized_pnl += contribution
            self._save_recovery_locked()

    def on_position_update(self, position: dict[str, Any]) -> None:
        """持仓快照：把当前持仓的 realized + unrealized 重算覆盖到对应桶.

        因为持仓快照是**当前完整状态**（不是增量），同一标的多次更新需要先减
        旧贡献再加新贡献.我们用单独的 ``_position_pnl[symbol]`` 跟踪每标的
        最新贡献，覆盖式更新.
        """
        symbol = str(position.get("instrument_id") or "")
        if not symbol:
            return
        try:
            unrealized = float(position.get("unrealized_pnl") or 0.0)
            realized = float(position.get("realized_pnl") or 0.0)
        except (TypeError, ValueError):
            return
        side = str(position.get("side") or "").upper()
        is_long = side in ("LONG", "BUY_LONG")
        sector = _infer_sector(symbol)
        new_total = unrealized + realized

        # SB8-a: 主生产者(engine_assembly position 桥)已带 strategy_id 字段,
        # 旧实现不消费 → by_strategy 桶恒只剩订单佣金(恒负), 前端策略归因长期
        # 显示「全部亏损」。持仓 PnL 增量按 strategy_id 同口径分桶。
        strategy_id = str(position.get("strategy_id") or "").strip()
        # 同一证券可以由多个策略持有；恢复水位按持仓身份隔离，展示桶仍按证券聚合。
        position_key = str(position.get("position_id") or "") or f"{strategy_id}|{symbol}"

        with self._lock:
            self._roll_date_locked()
            old_total, old_is_long = self._position_pnl.get(position_key, (0.0, is_long))
            if (
                position_key in self._position_pnl
                and old_total == new_total
                and old_is_long == is_long
                and self._position_pnl_breakdown.get(position_key) == (realized, unrealized)
            ):
                self._save_recovery_locked()
                return
            delta = new_total - old_total
            # 撤旧 → 加新
            self._add(self._by_symbol, symbol, delta)
            self._add(self._by_sector, sector, delta)
            if strategy_id:
                self._add(self._by_strategy, strategy_id, delta)
            if old_is_long:
                self._long_pnl -= old_total
            else:
                self._short_pnl -= old_total
            if is_long:
                self._long_pnl += new_total
            else:
                self._short_pnl += new_total
            # 累加实现 / 浮动
            old_realized, old_unrealized = self._position_pnl_breakdown.get(
                position_key, (0.0, 0.0)
            )
            self._realized_pnl += realized - old_realized
            self._unrealized_pnl += unrealized - old_unrealized
            self._position_pnl[position_key] = (new_total, is_long)
            self._position_pnl_breakdown[position_key] = (realized, unrealized)
            self._save_recovery_locked()

    def _roll_date_locked(self) -> None:
        """跨日重置（调用方持锁）."""
        today = datetime.now(tz=CN_TZ).date()
        if today == self._trade_date:
            return
        self._trade_date = today
        self._by_strategy.clear()
        self._by_symbol.clear()
        self._by_sector.clear()
        self._long_pnl = 0.0
        self._short_pnl = 0.0
        self._realized_pnl = 0.0
        self._unrealized_pnl = 0.0
        self._seen.clear()
        self._position_pnl.clear()
        self._position_pnl_breakdown.clear()

    @staticmethod
    def _add(bucket: dict[str, dict[str, float]], key: str, delta: float) -> None:
        cur = bucket.get(key)
        if cur is None:
            bucket[key] = {"pnl": delta, "count": 1.0}
        else:
            cur["pnl"] = cur.get("pnl", 0.0) + delta
            cur["count"] = cur.get("count", 0.0) + 1.0

    # ------------------------------------------------------------------
    # 快照 + 持久化
    # ------------------------------------------------------------------
    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            self._roll_date_locked()
            return {
                "snapshot_at_ms": int(clock.wall_sec() * 1000),
                "trade_date": self._trade_date.isoformat(),
                "total_pnl": self._realized_pnl + self._unrealized_pnl,
                "realized_pnl": self._realized_pnl,
                "unrealized_pnl": self._unrealized_pnl,
                "long_pnl": self._long_pnl,
                "short_pnl": self._short_pnl,
                "by_strategy": {k: dict(v) for k, v in self._by_strategy.items()},
                "by_symbol": {k: dict(v) for k, v in self._by_symbol.items()},
                "by_sector": {k: dict(v) for k, v in self._by_sector.items()},
            }

    def persist_snapshot(self) -> dict[str, Any]:
        """计算 + 写表 + （可选）publish.供周期 task 调."""
        snap = self.snapshot()
        try:
            AttributionSnapshotRepo.upsert(snap)
        except Exception as e:
            logger.warning(f"归因快照持久化失败: {e}")
        if self._publish is not None:
            try:
                self._publish(snap)
            except Exception as e:
                logger.warning(f"归因快照 publish 失败: {e}")
        return snap


# 进程级单例
engine = AttributionEngine()


__all__ = ["AttributionEngine", "engine"]
