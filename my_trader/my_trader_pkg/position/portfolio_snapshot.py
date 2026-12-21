"""PortfolioAccess 的 xtquant 直销持仓快照簇 (R3-5, 2026-06-23).

2026-09-15 拆分 (python_large_files 棘轮清偿): ``portfolio_access.py`` 超 1000 行,
本自洽函数簇 (update_position_snapshot / get_position_snapshot / get_sellable_qty)
独立成模块, ``PortfolioAccess`` 经 ``PositionSnapshotMixin`` 继承保持原 API 与
行为不变 —— 既有 ``from my_trader_pkg.position.portfolio_access import
PortfolioAccess`` 及 ``pa.get_position_snapshot()`` 等调用路径全部保持.
"""

from __future__ import annotations

import contextlib
import logging
import math
from collections.abc import Mapping
from typing import Any

logger = logging.getLogger(__name__)


class PositionSnapshotMixin:
    """xtquant 直销持仓快照读写簇 —— ``PortfolioAccess`` 的 Mixin (R3-5).

    依赖 ``PortfolioAccess.__init__`` 提供的实例属性 ``_pos_lock`` /
    ``_position_slots``; 此处仅声明类型供 mypy 收窄, 无运行期副作用.
    """

    _pos_lock: Any
    _position_slots: dict[str, dict[str, Any]]

    # ─── R3-5: xtquant 直销持仓缓存 (2026-06-23) ─────────────────────
    # 展示通道 (dashboard) 不经过 NT Portfolio, 由 xtquant _on_position_safe
    # 直接把柜台直报的持仓快照推到这里. 解决 NT Cache 没注册 xtquant instrument
    # 时持仓报告被静默过滤 → dashboard 持仓数/总权益全为 0 的架构问题.

    def update_position_snapshot(
        self,
        instrument_id: str,
        qty: int,
        market_value: float,
        avg_price: float,
        *,
        can_use: int | None = None,
    ) -> None:
        """xtquant 直销通道: 写入单条持仓快照.

        由 ``_on_position_safe`` / 启动对账逐标的调用. 按 instrument_id 去重,
        后写覆盖先写.

        ``can_use`` 为柜台可卖量 (A 股 T+1 已扣当日买入不可卖部分), 供
        ``require_base_position`` 策略在 NT Portfolio 对账晚到时读权威底仓;
        None 表示调用方未提供.

        BUG-XTA-304 (XTA round1 审计 2026-08-19) 勘误: 上段「策略读权威底仓」
        与实际不符 —— 本方法当前生产消费方为零（T+1 卖出门禁由 EPG 本地推算
        决策，柜台口径仅经 ``engine_position_guard._cross_check_today_buy``
        的 BUG-XTA-108 告警旁路观测）。保留读口供排障/未来接线，勿再据此
        docstring 推断策略行为。
        """
        if not instrument_id or not math.isfinite(market_value):
            return
        # 入站边界审计 P1-3 (2026-08-16): API 层同样拒负仓 —— 底仓权威源
        # 不可被负 qty 污染 (策略 get_position_snapshot 消费)。
        if qty < 0:
            logger.warning("update_position_snapshot 拒收负持仓: %s qty=%s", instrument_id, qty)
            return
        with self._pos_lock:
            # qty=0 → 已清仓, 删除条目 (防止 stale 残留致 position_count 虚高)
            if qty == 0:
                self._position_slots.pop(instrument_id, None)
                return
            slot: dict[str, Any] = {
                "qty": int(qty),
                "market_value": float(market_value),
                "avg_price": float(avg_price) if math.isfinite(avg_price) else 0.0,
            }
            if can_use is not None:
                with contextlib.suppress(TypeError, ValueError):
                    slot["can_use"] = max(0, int(can_use))
            self._position_slots[instrument_id] = slot

    def replace_position_snapshot(self, slots: Mapping[str, Mapping[str, Any]]) -> None:
        """原子替换 xtquant 直销持仓快照（BigQMT 全量投影专用）.

        与逐条 ``update_position_snapshot`` 的区别：调用方已完成柜台行的字段
        归一与脏值过滤，本方法在同一把锁内**整体替换** ``_position_slots`` ——
        柜台本轮未返回的标的不会残留为幽灵持仓，重复刷新幂等。

        空映射表示「查询成功且柜台确实无持仓」，与查询失败严格区分：查询失败/
        结果未知时调用方**不得**调用本方法，旧快照必须保留。

        每条 slot 原样浅拷贝，字段口径与 ``update_position_snapshot`` 写入的
        槽位一致（qty / market_value / avg_price / can_use）；空 instrument_id
        或非映射条目被跳过。
        """
        normalized: dict[str, dict[str, Any]] = {}
        for instrument_id, slot in slots.items():
            if not instrument_id or not isinstance(slot, Mapping):
                continue
            normalized[str(instrument_id)] = dict(slot)
        with self._pos_lock:
            self._position_slots = normalized

    def get_position_snapshot(self) -> dict[str, dict]:
        """读取 xtquant 直销持仓快照 (深拷贝, 线程安全).

        返回 {instrument_id: {qty, market_value, avg_price[, can_use]}}.
        调用方 (``_collect_pa_dashboard_fund``) 据此计算
        ``pos_mv`` / ``position_count`` / 浮动盈亏; 策略读 ``can_use``/``qty``
        作底仓权威源.
        """
        with self._pos_lock:
            return {k: dict(v) for k, v in self._position_slots.items()}

    def get_sellable_qty(self, instrument_id: str) -> int | None:
        """柜台可卖数量权威读取 (策略底仓 / T+0 可用仓).

        有直销快照且含 ``can_use`` → 返回该值.
        有快照但无 ``can_use`` → 返回 ``qty`` (调用方如需再扣今日买入请自行处理).
        无快照 → None (调用方回退 NT Portfolio).
        """
        if not instrument_id:
            return None
        with self._pos_lock:
            snap = self._position_slots.get(instrument_id)
            if snap is None:
                return None
            has_can_use = "can_use" in snap
            raw: Any = snap["can_use"] if has_can_use else snap.get("qty", 0)
            try:
                return max(0, int(raw))
            except (TypeError, ValueError):
                return None if has_can_use else 0
