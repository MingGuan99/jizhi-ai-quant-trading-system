"""Strategy Worker 进程的运行时框架（步 B Phase 1 骨架）.

模块组成
--------
- :class:`PortfolioMirror` —— Worker 端通过 IPC 维护的本地只读持仓视图
- :class:`RemoteStrategy`  —— 跨进程策略基类（不依赖 NautilusTrader）
- :class:`WorkerEngine`    —— Worker 主循环：连接 HFT、注册策略、分发消息

设计约束（来自步 B 设计文档第 7 节）
-----------------------------------
- RemoteStrategy 不 import NT 任何模块；行情/订单全走 IPC
- WorkerEngine 单一 asyncio loop；不再开线程池（CPU 卸载用 ``cpu_executor``）
- PortfolioMirror 在主 loop 内更新；策略读取无锁（GIL 原子）
- OrderIntent 单向递交后立即返回 intent_id；结果通过 ``on_order_result`` 异步回调

骨架阶段不实现的部分
--------------------
- 真正连华鑫的双进程联调（要等 Phase 2 的 ``run_hft_engine.py``）
- 进程级故障检测 / 自动重连退避（沿用 ``ipc/web_client.py`` 的实现，Phase 2 复用）
- ~~策略热加载、批量 OrderIntent 等高级特性~~ → 策略热加载/卸载已实现
  （2026-07-31）：``cmd_load_strategy`` / ``cmd_unload_strategy`` 经 Engine
  转发至 Worker，由 ``WorkerEngine.load_strategy`` / ``unload_strategy``
  执行实例化/注册/on_start 或 on_stop/解注册；批量 OrderIntent 仍待实现。
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import itertools
import logging
import math
import os
import threading
from abc import ABC
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Protocol, cast

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.num_utils import coerce_int_quantity

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from my_trader_pkg.ipc.strategy_protocol import (
        BarPayload,
        OrderResultPayload,
        PositionSyncPayload,
        QuoteFeedPayload,
    )

logger = logging.getLogger(__name__)


# ──────────────────────────────────────────────────────────────────
# PortfolioMirror —— 本地持仓只读视图
# ──────────────────────────────────────────────────────────────────


class PortfolioMirror:
    """通过 IPC 推送维护的本地账户视图（持仓 + 余额 + 合约元数据）.

    线程模型
    --------
    所有写入由 ``WorkerEngine._dispatch`` 在 Worker 主 loop 内调用；
    策略侧的读取也在同一 loop 内（RemoteStrategy.on_bar 等回调中），
    单线程访问，无需锁.

    读取语义
    --------
    - ``position(instrument_id)`` 返回净仓数量（多正空负），缺省 0
    - ``avg_px(instrument_id)`` 返回持仓均价，无持仓时返回 0.0
    - ``balance(currency, account_id="")`` 账户余额；缺省返回空 ``AccountBalancePayload``
    - ``instrument_meta(instrument_id)`` 合约元数据；缺省返回 None
    - ``last_sync_ns(instrument_id)`` 用于策略判断状态是否新鲜
    """

    def __init__(self) -> None:
        self._positions: dict[str, PositionSyncPayload] = {}
        # IPC-SP1: per-strategy 视图(strategy_id → instrument_id → payload),
        # 供 RemoteStrategy 按本策略仓位决策(防账户级聚合跨策略串仓)。
        self._positions_by_strategy: dict[str, dict[str, PositionSyncPayload]] = {}
        # 帧的归属和版本独立保存；零仓仍保留版本，拒绝迟到帧复活已平仓位。
        self._position_rows: dict[tuple[str, str, str], PositionSyncPayload] = {}
        self._position_stream_id = ""
        self._snapshot_sequence = -1
        # account_id → currency → balance
        self._balances: dict[str, dict[str, Any]] = {}
        self._instruments: dict[str, Any] = {}

    def update(self, payload: PositionSyncPayload) -> bool:
        if (
            not payload.instrument_id
            or isinstance(payload.quantity, bool)
            or not isinstance(payload.quantity, int)
            or isinstance(payload.timestamp_ns, bool)
            or payload.timestamp_ns < 0
            or any(
                not math.isfinite(v)
                for v in (payload.avg_px, payload.realized_pnl, payload.unrealized_pnl)
            )
        ):
            raise ValueError("持仓帧数量、时间或金额无效")
        if (
            isinstance(payload.position_sequence, bool)
            or not isinstance(payload.position_sequence, int)
            or payload.position_sequence < 0
        ):
            raise ValueError("持仓发布序号无效")
        if self._position_stream_id and (
            payload.position_stream_id != self._position_stream_id
            or payload.position_sequence <= self._snapshot_sequence
        ):
            return False
        key = (payload.account_id, payload.strategy_id, payload.instrument_id)
        previous = self._position_rows.get(key)
        if previous is not None:
            if (
                payload.position_stream_id
                and payload.position_stream_id == previous.position_stream_id
            ):
                if payload.position_sequence <= previous.position_sequence:
                    return False
            elif payload.timestamp_ns < previous.timestamp_ns:
                return False
        self._position_rows[key] = payload
        rows = [p for k, p in self._position_rows.items() if k[2] == payload.instrument_id]
        # Bridge 的事件与完整快照都逐个 NT Position 发送；空策略键是未归属
        # 分仓，不能因为它时间较新就抹掉已知策略仓。旧整户帧只在单独出现时
        # 兼容；完整快照协议不接受旧版本无 ACK 的混合生产者。
        self._merge_position_rows(self._positions, payload.instrument_id, rows)
        for sid in {p.strategy_id for p in rows if p.strategy_id}:
            view = self._positions_by_strategy.setdefault(sid, {})
            self._merge_position_rows(
                view, payload.instrument_id, [p for p in rows if p.strategy_id == sid]
            )
            if not view:
                self._positions_by_strategy.pop(sid, None)
        return True

    @staticmethod
    def _merge_position_rows(
        view: dict[str, PositionSyncPayload], iid: str, rows: list[PositionSyncPayload]
    ) -> None:
        quantity = sum(p.quantity for p in rows)
        if not quantity:
            view.pop(iid, None)
            return
        gross = sum(abs(p.quantity) for p in rows)
        newest = max(rows, key=lambda p: p.timestamp_ns)
        view[iid] = replace(
            newest,
            quantity=quantity,
            avg_px=sum(p.avg_px * abs(p.quantity) for p in rows) / gross,
            realized_pnl=sum(p.realized_pnl for p in rows),
            unrealized_pnl=sum(p.unrealized_pnl for p in rows),
        )

    def update_balance(self, payload: Any) -> None:
        """同账户同币种仅接受不早于当前源时间的余额帧。"""
        per_account = self._balances.setdefault(payload.account_id, {})
        previous = per_account.get(payload.currency)
        if previous is not None and payload.timestamp_ns < previous.timestamp_ns:
            return
        per_account[payload.currency] = payload

    def update_instrument_meta(self, payload: Any) -> None:
        """传入 :class:`InstrumentMetaPayload`."""
        self._instruments[payload.instrument_id] = payload

    def reset(self) -> None:
        self._positions.clear()
        self._positions_by_strategy.clear()
        self._position_rows.clear()
        self._position_stream_id = ""
        self._snapshot_sequence = -1
        self._balances.clear()
        self._instruments.clear()

    def reset_positions(self) -> None:
        """只清空持仓视图（F-001, 2026-08-16）。

        重连再同步专用：instrument_meta 仅在 BridgeActor.on_start 推送一轮、
        余额依赖 NT account 事件刷新 —— 二者均无重连回补通道，整体 reset()
        会让 lot_size() 永久回落 default=100、equity() 恒 0 直至引擎重启。
        """
        self._positions.clear()
        self._positions_by_strategy.clear()
        self._position_rows.clear()
        self._position_stream_id = ""
        self._snapshot_sequence = -1

    def position(self, instrument_id: str, strategy_id: str | None = None) -> int:
        if strategy_id:
            p = self._positions_by_strategy.get(strategy_id, {}).get(instrument_id)
            return p.quantity if p else 0
        p = self._positions.get(instrument_id)
        return p.quantity if p else 0

    def avg_px(self, instrument_id: str) -> float:
        p = self._positions.get(instrument_id)
        return p.avg_px if p else 0.0

    def realized_pnl(self, instrument_id: str) -> float:
        p = self._positions.get(instrument_id)
        return p.realized_pnl if p else 0.0

    def unrealized_pnl(self, instrument_id: str) -> float:
        p = self._positions.get(instrument_id)
        return p.unrealized_pnl if p else 0.0

    def last_sync_ns(self, instrument_id: str) -> int:
        p = self._positions.get(instrument_id)
        return p.timestamp_ns if p else 0

    def snapshot(self, strategy_id: str | None = None) -> dict[str, PositionSyncPayload]:
        # IPC-SP1: 传 strategy_id 返回该策略视图(平仓循环等决策入口);
        # None 保持账户级聚合(兼容既有消费方与展示路径)。
        if strategy_id:
            return dict(self._positions_by_strategy.get(strategy_id, {}))
        return dict(self._positions)

    def is_flat(self, instrument_id: str) -> bool:
        return self.position(instrument_id) == 0

    def balance(self, currency: str = "CNY", account_id: str = "") -> Any:
        """返回 ``AccountBalancePayload`` 或 None.

        默认查 ``account_id=""``（单账户场景）；多账户场景显式传 account_id.
        """
        per_account = self._balances.get(account_id)
        if per_account is None:
            return None
        return per_account.get(currency)

    def balance_ready(self, currency: str = "CNY", account_id: str = "") -> bool:
        """DQ-XTA-13 (2026-08-19): 余额就绪标志.

        ``equity()``/``cash()`` 无对应余额时返回 0.0 (BUG-XTA-204/216)，
        0.0 与「真零余额」不可区分；调用方须先以本标志区分「无数据」与
        「零余额」再消费数值。
        """
        return self.balance(currency, account_id) is not None

    def equity(self, currency: str = "CNY", account_id: str = "") -> float:
        """便捷：返回 equity；无对应余额返回 0（先查 ``balance_ready`` 区分无数据）."""
        b = self.balance(currency, account_id)
        return float(b.equity) if b is not None else 0.0

    def cash(self, currency: str = "CNY", account_id: str = "") -> float:
        b = self.balance(currency, account_id)
        return float(b.cash) if b is not None else 0.0

    def instrument_meta(self, instrument_id: str) -> Any:
        """返回 :class:`InstrumentMetaPayload` 或 None."""
        return self._instruments.get(instrument_id)

    def lot_size(self, instrument_id: str, default: int = 100) -> int:
        meta = self._instruments.get(instrument_id)
        return int(meta.lot_size) if meta is not None else default


# ──────────────────────────────────────────────────────────────────
# RemoteStrategy —— 跨进程策略基类
# ──────────────────────────────────────────────────────────────────


class _IntentDispatcher(Protocol):
    """WorkerEngine 暴露给 RemoteStrategy 的最小接口.

    使用 Protocol 而非 ABC 是为了让单测可以注入纯字典式 mock，
    无需继承 WorkerEngine 实例.
    """

    def submit_order_intent(
        self,
        *,
        strategy_id: str,
        instrument_id: str,
        side: str,
        quantity: int,
        order_type: str,
        price: float,
        time_in_force: str,
        post_only: bool,
        account_id: str,
        metadata: dict[str, Any],
    ) -> str: ...

    def submit_algo_intent(
        self,
        *,
        strategy_id: str,
        algo: dict[str, Any],
    ) -> str: ...

    def cancel_order_intent(
        self,
        *,
        strategy_id: str,
        intent_id: str,
        venue_order_id: str = "",
    ) -> None: ...

    @property
    def portfolio(self) -> PortfolioMirror: ...


class RemoteStrategy(ABC):  # noqa: B024  # 有意抽象基类(子类按需实现,无强制抽象方法)
    """跨进程策略基类.

    子类需在 ``__init__`` 中赋值实例属性 ``name`` / ``instrument_ids`` /
    ``bar_types``，然后实现至少 ``on_bar``.其他生命周期 hook 默认空实现.

    与 NT Strategy 的差异
    ---------------------
    - 不持有 NT MessageBus / Cache / Portfolio；通过 ``self.portfolio``
      访问 PortfolioMirror
    - ``submit_order`` 立即返回 intent_id；订单结果走 ``on_order_result`` 回调
    - 所有回调（on_bar / on_position / on_order_result）均同步调用，
      重计算应使用 ``cpu_executor.run_cpu_bound`` 卸载

    Phase 3 helper
    --------------
    - ``last_close(instrument_id)`` 返回最近一根 Bar 的 close（自动缓存）
    - ``equity()`` / ``cash()`` 通过 PortfolioMirror.balance 拿账户净值 / 现金
    - ``lot_size(instrument_id, default)`` 通过 InstrumentMeta 缓存查 lot_size
    - ``close_position(instrument_id)`` 基于 mirror 持仓发反向单清仓
    """

    name: str = ""
    instrument_ids: tuple[str, ...] = ()
    bar_types: tuple[str, ...] = ()
    account_id: str = ""

    _engine: _IntentDispatcher | None = None
    _intent_counter = itertools.count()

    def __init__(self) -> None:
        # 最近一根 Bar 的 close 缓存：instrument_id → close
        self._last_close: dict[str, float] = {}

    # ── 生命周期 hooks（子类按需重写） ────────────────────────────

    def on_start(self) -> None:
        return None

    def on_stop(self) -> None:
        return None

    def on_bar(self, bar: BarPayload) -> None:
        return None

    def on_quote(self, quote: QuoteFeedPayload) -> None:
        return None

    def on_position(self, pos: PositionSyncPayload) -> None:
        return None

    def on_order_result(self, result: OrderResultPayload) -> None:
        return None

    # ── WorkerEngine 调用的内部 hook（子类不应重写） ─────────────

    def _record_bar_close(self, bar: BarPayload) -> None:
        # 容错：子类未调 super().__init__() 时也能用
        cache = getattr(self, "_last_close", None)
        if cache is None:
            cache = {}
            self._last_close = cache
        # RD-1: inf 不得入缓存 —— `close > 0` 对 +inf 为 True, 下游
        # compute_target_qty 对 inf 除法不抛异常, 静默得 0 目标量 → 全额卖出。
        if math.isfinite(bar.close) and bar.close > 0:
            cache[bar.instrument_id] = bar.close

    # ── 子类调用的查询 helper ─────────────────────────────────────

    @property
    def portfolio(self) -> PortfolioMirror:
        if self._engine is None:
            raise RuntimeError(
                "RemoteStrategy 未挂载到 WorkerEngine，无法访问 portfolio "
                "（请通过 WorkerEngine 注入策略实例后再使用）"
            )
        return self._engine.portfolio

    def last_close(self, instrument_id: str) -> float:
        """最近一根 Bar 的收盘价；未收到时返回 0.0."""
        cache = getattr(self, "_last_close", None)
        if cache is None:
            return 0.0
        return cache.get(instrument_id, 0.0)

    def equity(self, currency: str = "CNY") -> float:
        """便捷：账户净值（cash + 持仓市值，DQ-XTA-2 对齐后口径）."""
        return self.portfolio.equity(currency, self.account_id)

    def cash(self, currency: str = "CNY") -> float:
        return self.portfolio.cash(currency, self.account_id)

    def lot_size(self, instrument_id: str, default: int = 100) -> int:
        return self.portfolio.lot_size(instrument_id, default)

    def own_net_position(self, instrument_id: str) -> int:
        """本策略自己的净仓(IPC-SP1) —— 账户级 net_position 会把同账户
        其他策略的同标的持仓算进来, diff 计算/平仓决策必须用本视图。"""
        return self.portfolio.position(instrument_id, strategy_id=self.name)

    def net_position(self, instrument_id: str) -> int:
        # C-15 审计结论：此处 self.portfolio 是 PortfolioMirror（Worker 进程本地
        # IPC 推送维护的持仓视图），不是 NT Portfolio。PortfolioAccess 依赖
        # nautilus_trader.model.InstrumentId，而 Worker 进程禁止
        # import nautilus_trader，因此 PortfolioAccess 无法在此使用。
        # PortfolioMirror 是 Worker 进程中持仓查询的唯一正确入口。
        return self.portfolio.position(instrument_id)

    def is_flat(self, instrument_id: str) -> bool:
        # 注意：self.portfolio 是 PortfolioMirror（IPC 持仓视图，见上方 C-15 注释），
        # 不是 NT Portfolio；此处 is_flat 是 Mirror 自有方法（position(iid)==0），
        # 与 rc7 NT Portfolio.is_flat 移除无关，禁止改成 NT 的 is_net_flat。
        return self.portfolio.is_flat(instrument_id)

    # ── 下单 / 撤单 / 清仓 API ────────────────────────────────────

    def submit_order(
        self,
        *,
        instrument_id: str,
        side: str,
        quantity: int,
        order_type: str = "LIMIT",
        price: float = 0.0,
        time_in_force: str = "DAY",
        post_only: bool = False,
        metadata: dict[str, Any] | None = None,
    ) -> str:
        if self._engine is None:
            raise RuntimeError("RemoteStrategy 未挂载到 WorkerEngine，无法 submit_order")
        # F1（第四批独立审计 2026-09-29）：旧 ``int(quantity)`` 静默截断 200.5→200、
        # ``True``→1 股；与 I1 及 D6 的 fail-closed 口径同源，改为显式拒。
        _qty, _qty_err = coerce_int_quantity(quantity, name="quantity")
        if _qty is None:
            raise ValueError(f"RemoteStrategy.submit_order: {_qty_err}")
        return self._engine.submit_order_intent(
            strategy_id=self.name,
            instrument_id=instrument_id,
            side=side.upper(),
            quantity=_qty,
            order_type=order_type.upper(),
            price=float(price),
            time_in_force=time_in_force.upper(),
            post_only=bool(post_only),
            account_id=self.account_id,
            metadata=dict(metadata or {}),
        )

    def cancel_order(self, intent_id: str, *, venue_order_id: str = "") -> None:
        if self._engine is None:
            raise RuntimeError("RemoteStrategy 未挂载到 WorkerEngine，无法 cancel_order")
        self._engine.cancel_order_intent(
            strategy_id=self.name,
            intent_id=intent_id,
            venue_order_id=venue_order_id,
        )

    def execute_algo(
        self,
        *,
        instrument_id: str,
        side: str,
        total_qty: int,
        preset: str | None = None,
        algo_type: str | None = None,
        slices: int | None = None,
        duration_sec: int | None = None,
        display_qty: int | None = None,
        price_limit: float | None = None,
        notes: str = "",
    ) -> str:
        """策略层启动算法切片单 (TWAP / VWAP / ICEBERG / POV).

        二选一传参方式
        --------------
        1. ``preset``: 用命名模板 (e.g. ``"gentle_buy_30m"``), 模板已绑定
           algo_type + 默认参数; 可通过 ``slices`` / ``duration_sec`` /
           ``display_qty`` 覆盖默认.
        2. ``algo_type``: 直接指定算法类型, 需自行填 ``slices`` / ``duration_sec``.

        Returns
        -------
        algo_id : str
            算法单 id; 由 WorkerEngine 在发 CMD_ALGO_START 前生成,
            与 HTTP 路由 ``POST /api/algo/orders`` 返回格式一致.

        Raises
        ------
        ValueError
            两种参数路径都没传, 或 preset / algo_type 非法.
        RuntimeError
            策略未挂载到 WorkerEngine.
        """
        if self._engine is None:
            raise RuntimeError("RemoteStrategy 未挂载到 WorkerEngine，无法 execute_algo")
        if not instrument_id:
            raise ValueError("instrument_id is required")
        if int(total_qty) <= 0:
            raise ValueError("total_qty must be > 0")

        if preset is not None:
            from my_trader_pkg.execution.algo_presets import apply_preset

            overrides: dict[str, Any] = {}
            if slices is not None:
                overrides["slices"] = slices
            if duration_sec is not None:
                overrides["duration_sec"] = duration_sec
            if display_qty is not None:
                overrides["display_qty"] = display_qty
            algo = apply_preset(
                preset,
                symbol=instrument_id,
                side=side,
                total_qty=int(total_qty),
                price_limit=price_limit,
                notes=notes,
                overrides=overrides,
            )
        elif algo_type is not None:
            at = algo_type.upper()
            if at not in ("TWAP", "VWAP", "ICEBERG", "POV"):
                raise ValueError(f"invalid algo_type: {algo_type!r}")
            algo = {
                "type": at,
                "symbol": instrument_id.strip().upper(),
                "side": side.upper(),
                "total_qty": int(total_qty),
                "slices": max(2, int(slices or 10)),
                "duration_sec": max(60, int(duration_sec or 1800)),
                "display_qty": max(100, int(display_qty or 100)),
                "notes": (notes or "")[:200],
            }
            if price_limit is not None:
                algo["price_limit"] = float(price_limit)
        else:
            raise ValueError("execute_algo 必须传 preset 或 algo_type 之一")

        algo["strategy_id"] = self.name
        return self._engine.submit_algo_intent(strategy_id=self.name, algo=algo)

    def execute_basket(
        self,
        legs: Iterable[Any],
        *,
        allocation_mode: str = "custom",
        total_amount: float | None = None,
        notes: str = "",
    ) -> list[dict[str, Any]]:
        """策略层一篮子下单 (BasketView 的策略机器流量版).

        每条 leg 调 ``submit_order_intent``, 返回 intent_id 列表供策略后续
        关联 OrderResult. 与 ``submit_order`` 同路径, 没有快路径.

        Parameters
        ----------
        legs : Iterable[dict]
            每条至少含 ``instrument_id`` / ``side``. custom 模式必须给 ``quantity``;
            equal_amount / equal_weight 模式必须给 ``price`` 用于派生 quantity.
            可选 ``order_type`` (默认 LIMIT, price 为 0 时自动 MARKET)/``weight``.
        allocation_mode : str
            ``equal_amount`` / ``equal_weight`` / ``custom``.
        total_amount : float | None
            等额/等权模式必传, custom 模式忽略.
        notes : str
            篮子级备注; 每条订单自动追加 ``[basket:i/n]`` 序号到 metadata.

        Returns
        -------
        list[dict]
            ``[{index, instrument_id, intent_id|error, quantity}]``. 部分失败
            条目带 ``error``; 调用方需自行扫描.

        Raises
        ------
        RuntimeError
            策略未挂载到 WorkerEngine.
        ValueError
            allocation_mode 非法或必填参数缺失.
        """
        if self._engine is None:
            raise RuntimeError("RemoteStrategy 未挂载到 WorkerEngine，无法 execute_basket")
        legs_list = list(legs)
        if not legs_list:
            raise ValueError("legs must be non-empty")
        mode = (allocation_mode or "custom").lower()
        if mode not in ("equal_amount", "equal_weight", "custom"):
            raise ValueError(
                f"allocation_mode must be equal_amount/equal_weight/custom, got {allocation_mode!r}"
            )
        if mode in ("equal_amount", "equal_weight") and (
            total_amount is None or float(total_amount) <= 0
        ):
            raise ValueError(f"{mode} 模式必须传 total_amount > 0")

        n = len(legs_list)
        base_amount = float(total_amount or 0)
        results: list[dict[str, Any]] = []

        for idx, leg in enumerate(legs_list):
            if not isinstance(leg, dict):
                results.append({"index": idx, "error": "leg must be a dict"})
                continue
            iid = str(leg.get("instrument_id") or leg.get("symbol") or "").strip().upper()
            side_u = str(leg.get("side") or "").upper()
            if not iid or side_u not in ("BUY", "SELL"):
                results.append(
                    {"index": idx, "instrument_id": iid, "error": "invalid instrument_id/side"}
                )
                continue

            price = leg.get("price")
            try:
                price_f = float(price) if price is not None else 0.0
            except Exception:
                results.append({"index": idx, "instrument_id": iid, "error": "invalid price"})
                continue

            if mode == "custom":
                # F1（2026-09-29）：数量收严与其余入口同口径（拒 bool/小数/非有限），
                # 非法量按 0 落 error 行（不改「逐腿报错不中断整批」语义）。
                _leg_qty, _ = coerce_int_quantity(leg.get("quantity"), name="quantity")
                qty = _leg_qty or 0
            elif mode == "equal_amount":
                if price_f <= 0:
                    results.append(
                        {"index": idx, "instrument_id": iid, "error": "equal_amount 必须给 price"}
                    )
                    continue
                lot = self.lot_size(iid)
                if lot <= 0:
                    results.append({"index": idx, "instrument_id": iid, "error": "lot_size 无效"})
                    continue
                qty = int((base_amount / n) / price_f // lot) * lot
            else:  # equal_weight
                try:
                    weight = float(leg.get("weight") or (1.0 / n))
                except Exception:
                    weight = 1.0 / n
                if price_f <= 0:
                    results.append(
                        {"index": idx, "instrument_id": iid, "error": "equal_weight 必须给 price"}
                    )
                    continue
                lot = self.lot_size(iid)
                if lot <= 0:
                    results.append({"index": idx, "instrument_id": iid, "error": "lot_size 无效"})
                    continue
                qty = int((base_amount * weight) / price_f // lot) * lot

            if qty <= 0:
                results.append({"index": idx, "instrument_id": iid, "error": "quantity <= 0"})
                continue

            order_type = (leg.get("order_type") or ("LIMIT" if price_f > 0 else "MARKET")).upper()
            leg_notes = f"[basket:{idx + 1}/{n}] {notes}".strip()
            metadata: dict[str, Any] = {
                "basket_index": idx,
                "basket_size": n,
                "basket_notes": leg_notes[:200],
            }
            try:
                intent_id = self.submit_order(
                    instrument_id=iid,
                    side=side_u,
                    quantity=qty,
                    order_type=order_type,
                    price=price_f if order_type != "MARKET" else 0.0,
                    metadata=metadata,
                )
                results.append(
                    {
                        "index": idx,
                        "instrument_id": iid,
                        "quantity": qty,
                        "intent_id": intent_id,
                    }
                )
            except Exception as e:
                logger.exception("execute_basket leg %d 提交异常", idx)
                results.append(
                    {
                        "index": idx,
                        "instrument_id": iid,
                        "quantity": qty,
                        "error": str(e),
                    }
                )

        return results

    def close_position(
        self,
        instrument_id: str,
        *,
        order_type: str = "MARKET",
        price: float = 0.0,
    ) -> str | None:
        """根据 PortfolioMirror 当前持仓发反向单清仓.

        无持仓时返回 None；有持仓时返回 intent_id.

        注：此处 self.portfolio 是 PortfolioMirror（Worker 进程本地 IPC 推送
        维护的持仓视图），不是 NT Portfolio。PortfolioAccess 无法在 Worker 进程
        中使用（依赖 nautilus_trader），因此直接调用 PortfolioMirror.position()
        是正确的做法。参见 C-15 审计结论。
        """
        # IPC-SP1: 平仓量按本策略仓位(账户级会把其他策略持仓一并平掉)
        qty = self.portfolio.position(instrument_id, strategy_id=self.name)
        if qty == 0:
            return None
        side = "SELL" if qty > 0 else "BUY"
        return self.submit_order(
            instrument_id=instrument_id,
            side=side,
            quantity=abs(qty),
            order_type=order_type,
            price=price,
        )

    # 内部：WorkerEngine 注入引擎引用
    def _attach_engine(self, engine: _IntentDispatcher) -> None:
        self._engine = engine

    @classmethod
    def _next_intent_id(cls, strategy_id: str) -> str:
        return f"{strategy_id}-{clock.monotonic_ns():x}-{next(cls._intent_counter):06x}"


# ──────────────────────────────────────────────────────────────────
# WorkerEngine —— Worker 进程主循环
# ──────────────────────────────────────────────────────────────────


class _StrategyClient(Protocol):
    """WorkerEngine 依赖的 IPC 客户端接口（让单测可以注入 mock）."""

    async def connect(self) -> None: ...
    async def close(self) -> None: ...
    async def send_command(self, msg_type: str, payload: dict[str, Any]) -> None: ...
    def set_event_handler(
        self,
        handler: EventHandler,
    ) -> None: ...

    async def run_forever(self) -> None: ...


class EventHandler(Protocol):
    async def __call__(self, msg_type: str, payload: dict[str, Any]) -> None: ...


class WorkerEngine:
    """Strategy Worker 进程的中心调度器.

    生命周期
    --------
    1. ``__init__`` —— 接收 IPC client + 策略列表，构建 bar_bus 路由表
    2. ``run`` —— async 启动：connect → register_all → run_forever（消息分发）
    3. ``shutdown`` —— 主动停机：unregister_all → close

    消息分发
    --------
    所有 IPC 消息走 :meth:`_dispatch`：

    - ``EVT_BAR_FEED``      → 按 bar_type 路由到订阅的 RemoteStrategy
    - ``EVT_QUOTE_FEED``    → 按 instrument_id 路由
    - ``EVT_POSITION_SYNC`` → 更新 PortfolioMirror + 通知关心该 instrument 的策略
    - ``EVT_ORDER_RESULT``  → 按 strategy_id 路由（依据 intent_id 前缀）
    """

    def __init__(
        self,
        client: _StrategyClient,
        strategies: Sequence[RemoteStrategy],
        *,
        worker_id: str | None = None,
        recovery_store: Any = None,
    ) -> None:
        self._client = client
        self._strategies: list[RemoteStrategy] = list(strategies)
        self._portfolio = PortfolioMirror()
        self._worker_id = worker_id or f"worker-{os.getpid():x}"

        # 路由表：bar_type → 策略列表 / instrument_id → 策略列表
        self._bar_routes: dict[str, list[RemoteStrategy]] = {}
        self._quote_routes: dict[str, list[RemoteStrategy]] = {}
        self._strategy_by_name: dict[str, RemoteStrategy] = {}

        # OrderIntent 出账等待表：intent_id → strategy
        self._pending_intents: dict[str, RemoteStrategy] = {}
        # G-RT-03 (2026-08-15): 统一用 threading.Lock —— 原 asyncio.Lock 只能被
        # async 上下文持有, 导致同步写路径 submit_order_intent 绕锁裸写
        # _pending_intents; 单事件循环下无实际竞态但口径不一致。threading.Lock
        # 让读(异步分发/断线 drain/卸载)与写(同步提交)共享同一把锁, 且临界区
        # 内均无 await, 不存在锁内阻塞风险。
        self._pending_lock = threading.Lock()
        # OrderResult 帧丢失时保留原意图身份；超时请求订单结果和完整持仓，
        # 不能用 TIMEOUT/CONNECTION_LOST 伪造终态或计作自动恢复。
        self._pending_deadline: dict[str, int] = {}
        self._pending_timeout_ns = 30_000_000_000  # 30s
        self._sweep_interval_s = 5.0
        self._sweep_task: asyncio.Task[None] | None = None

        # BUG-001 修复: fire-and-forget IPC 发送任务的**强引用**集合.
        # asyncio 事件循环只持 Task 的弱引用(asyncio.all_tasks 内部即 WeakSet),
        # 未被强引用持有的 fire-and-forget Task 可能在执行前被 GC 回收 → 下单/撤单/
        # 算法单 IPC 消息静默丢失(官方文档明示需保存引用). 必须用普通 set 强引用,
        # done 回调里 discard 释放. ⚠️ 用 weakref.WeakSet 持引用是**无效修复** ——
        # 弱引用同样拦不住 GC, 等价于不持引用.
        self._bg_tasks: set[asyncio.Task[Any]] = set()

        for s in self._strategies:
            if not s.name:
                raise ValueError(f"RemoteStrategy 缺少 name 属性: {s!r}")
            s._attach_engine(self)
            self._strategy_by_name[s.name] = s
            for bt in s.bar_types:
                self._bar_routes.setdefault(bt, []).append(s)
            for iid in s.instrument_ids:
                self._quote_routes.setdefault(iid, []).append(s)

        self._client.set_event_handler(self._dispatch)
        self._running = False
        self._shutdown_done = False
        self._position_sync_pending = False
        self._snapshot_request_id = ""
        self._snapshot_requested_ns = 0
        self._snapshot_deltas: list[PositionSyncPayload] = []
        self._snapshot_pending_intent_ids: tuple[str, ...] = ()
        self._order_result_events: dict[str, dict[str, Any]] = {}
        self._recovery_store = recovery_store
        identity = sorted((s.name, s.account_id) for s in self._strategies)
        identity_bytes = json.dumps(
            identity, ensure_ascii=False, allow_nan=False, separators=(",", ":")
        ).encode()
        self._recovery_key = "worker_order_recovery:" + hashlib.sha256(identity_bytes).hexdigest()
        self._recovery_token: str | None = None
        self._restore_order_recovery()

    def _restore_order_recovery(self) -> None:
        """恢复出站身份和已消费回执；损坏状态不能当作没有在途订单。"""
        if self._recovery_store is None:
            return
        data, self._recovery_token = self._recovery_store.load_with_token(self._recovery_key)
        if data is None:
            return
        pending = data.get("pending")
        seen = data.get("seen")
        if data.get("version") != 1 or not isinstance(pending, dict) or not isinstance(seen, dict):
            raise ValueError("Worker 订单恢复记录损坏")
        for intent_id, name in pending.items():
            if (
                not isinstance(intent_id, str)
                or not intent_id
                or name not in self._strategy_by_name
            ):
                raise ValueError("Worker 订单恢复身份不属于当前策略集合")
            self._pending_intents[intent_id] = self._strategy_by_name[name]
            self._pending_deadline[intent_id] = clock.monotonic_ns() + self._pending_timeout_ns
        for event_id, result in seen.items():
            if not isinstance(event_id, str) or not event_id or not isinstance(result, dict):
                raise ValueError("Worker 订单消费回执损坏")
            from my_trader_pkg.ipc.strategy_protocol import OrderResultPayload

            receipt = OrderResultPayload.from_dict(result)
            if (
                receipt.event_id != event_id
                or self._lookup_strategy_by_intent(receipt.intent_id) is None
            ):
                raise ValueError("Worker 订单消费回执身份不匹配")
        self._order_result_events.update(seen)
        self._position_sync_pending = True

    def _persist_order_recovery(self) -> None:
        if self._recovery_store is None:
            return
        with self._pending_lock:
            pending = {intent_id: strat.name for intent_id, strat in self._pending_intents.items()}
        token = self._recovery_store.compare_and_save(
            self._recovery_key,
            {"version": 1, "pending": pending, "seen": self._order_result_events},
            expected_token=self._recovery_token,
        )
        if token is None:
            self._position_sync_pending = True
            raise RuntimeError("Worker 订单恢复记录被其它写者修改，保持暂停")
        self._recovery_token = token

    def _apply_order_result(self, payload: dict[str, Any]) -> bool:
        """以正式结果身份去重，失败不移除 pending，也不确认消费成功。"""
        from my_trader_pkg.ipc.strategy_protocol import OrderResultPayload

        event_id = payload.get("event_id")
        if not isinstance(event_id, str) or not event_id:
            raise ValueError("订单结果缺少稳定 event_id")
        result = OrderResultPayload.from_dict(payload)
        canonical = result.to_dict()
        previous = self._order_result_events.get(event_id)
        if previous is not None:
            if previous != canonical:
                raise ValueError("订单结果 event_id 内容冲突")
            return True
        with self._pending_lock:
            strat = self._pending_intents.get(result.intent_id)
        if strat is None:
            strat = self._lookup_strategy_by_intent(result.intent_id)
        if strat is None:
            raise ValueError(f"订单结果无法关联当前策略: {result.intent_id!r}")
        consumed = False
        try:
            strat.on_order_result(result)
        except Exception:
            self._position_sync_pending = True
            logger.exception("订单结果消费失败，保留待恢复意图: %s", result.intent_id)
            return consumed
        # 策略须按 event_id 幂等：钩子副作用到本回执提交之间崩溃可能再次调用。
        self._order_result_events[event_id] = canonical
        with self._pending_lock:
            previous_strategy = self._pending_intents.get(result.intent_id)
            previous_deadline = self._pending_deadline.get(result.intent_id)
            if result.status in ("FILLED", "REJECTED", "CANCELED", "EXPIRED", "DENIED"):
                self._pending_intents.pop(result.intent_id, None)
                self._pending_deadline.pop(result.intent_id, None)
            elif result.intent_id in self._pending_intents:
                self._pending_deadline[result.intent_id] = (
                    clock.monotonic_ns() + self._pending_timeout_ns
                )
        try:
            self._persist_order_recovery()
        except Exception:
            self._order_result_events.pop(event_id, None)
            if previous_strategy is not None:
                with self._pending_lock:
                    self._pending_intents[result.intent_id] = previous_strategy
                    if previous_deadline is not None:
                        self._pending_deadline[result.intent_id] = previous_deadline
            self._position_sync_pending = True
            raise
        return True

    @property
    def portfolio(self) -> PortfolioMirror:
        return self._portfolio

    @property
    def worker_id(self) -> str:
        return self._worker_id

    @property
    def strategies(self) -> list[RemoteStrategy]:
        return list(self._strategies)

    # ── 生命周期 ───────────────────────────────────────────────

    async def run(self) -> None:
        """主入口 —— 优先走 ``run_with_reconnect`` 实现自愈.

        鲁棒性加固：旧实现里 ``client.run_forever`` 退出即调 ``shutdown`` 退进程.
        现改为：若 client 提供 ``run_with_reconnect`` 入口（StrategyIPCClient 有，
        测试 mock 可不有），把 register/clear-pending 作为 on_reconnect/
        on_disconnect 钩子注入；进程在 HFT 重启期间持续重连.
        """
        run_with_reconnect = getattr(self._client, "run_with_reconnect", None)
        set_on_reconnect = getattr(self._client, "set_on_reconnect", None)
        set_on_disconnect = getattr(self._client, "set_on_disconnect", None)
        if (
            callable(run_with_reconnect)
            and callable(set_on_reconnect)
            and callable(set_on_disconnect)
        ):
            set_on_reconnect(self._on_reconnect)
            set_on_disconnect(self._on_disconnect)
            self._start_pending_sweeper()  # 债-51
            try:
                await run_with_reconnect()
            finally:
                self._running = False
                await self._stop_pending_sweeper()
                await self.shutdown()
            return

        # 单次连接也必须经过相同的完整快照准备闸。
        await self._client.connect()
        await self._on_reconnect()
        self._start_pending_sweeper()  # 债-51
        try:
            await self._client.run_forever()
        finally:
            self._running = False
            await self._stop_pending_sweeper()
            await self.shutdown()

    def _start_pending_sweeper(self) -> None:
        """债-51: run() 启动时挂 pending 超时扫描(单例 task, 退出时 cancel)."""
        if self._sweep_task is None or self._sweep_task.done():
            self._sweep_task = asyncio.get_running_loop().create_task(
                self._sweep_pending_timeouts()
            )

    async def _stop_pending_sweeper(self) -> None:
        t, self._sweep_task = self._sweep_task, None
        if t is not None:
            t.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await t

    async def _sweep_pending_timeouts(self) -> None:
        """超时触发状态和结果补交，不把未确认订单当成已终止。"""
        while True:
            await asyncio.sleep(self._sweep_interval_s)
            now = clock.monotonic_ns()
            with self._pending_lock:
                expired = any(dl <= now for dl in self._pending_deadline.values())
            retry = (
                self._position_sync_pending
                and self._snapshot_request_id
                and now - self._snapshot_requested_ns >= self._pending_timeout_ns
            )
            if (expired and not self._position_sync_pending) or retry:
                try:
                    await self._request_position_snapshot()
                except Exception:
                    logger.exception("订单结果/持仓完整恢复请求失败，策略保持暂停")

    async def _request_position_snapshot(self) -> None:
        from my_trader_pkg.ipc.messages import CMD_QUERY_POSITION
        from my_trader_pkg.ipc.strategy_protocol import QueryPositionPayload

        self._position_sync_pending = True
        self._snapshot_request_id = os.urandom(16).hex()
        self._snapshot_requested_ns = clock.monotonic_ns()
        self._snapshot_deltas.clear()
        with self._pending_lock:
            self._snapshot_pending_intent_ids = tuple(self._pending_intents)
        await self._client.send_command(
            CMD_QUERY_POSITION,
            QueryPositionPayload(
                strategy_id="",
                snapshot_request_id=self._snapshot_request_id,
                pending_intent_ids=self._snapshot_pending_intent_ids,
            ).to_dict(),
        )

    async def _on_reconnect(self) -> None:
        """首次连接和重连均先登记、请求快照，ACK 到齐后才恢复策略决策。"""
        from my_trader_pkg.adapters.common.metric_helper import (
            inc_worker_ipc_reconnects,
            set_worker_ipc_connected,
        )

        self._position_sync_pending = True
        await self._register_all()
        set_worker_ipc_connected(1.0)
        if self._running:
            inc_worker_ipc_reconnects()
        await self._request_position_snapshot()

    async def _accept_position_snapshot(self, payload: dict[str, Any]) -> None:
        from my_trader_pkg.ipc.strategy_protocol import PositionSyncPayload

        if (
            not self._position_sync_pending
            or payload.get("snapshot_request_id") != self._snapshot_request_id
        ):
            return
        if payload.get("success") is not True or not isinstance(payload.get("positions"), list):
            logger.error("持仓快照不可用，策略保持暂停: %s", payload.get("error", "响应不完整"))
            return
        stream_id = payload["position_stream_id"]
        cutoff = payload["snapshot_sequence"]
        if (
            not isinstance(stream_id, str)
            or not stream_id
            or isinstance(cutoff, bool)
            or not isinstance(cutoff, int)
            or cutoff < 0
        ):
            raise ValueError("完整持仓快照缺少有效发布版本")
        rows = [PositionSyncPayload.from_dict(row) for row in payload["positions"]]
        replacement = PortfolioMirror()
        for row in rows:
            if row.position_stream_id != stream_id or row.position_sequence != cutoff:
                raise ValueError("快照行与完整快照版本不一致")
            replacement.update(row)
        replacement._position_stream_id = stream_id
        replacement._snapshot_sequence = cutoff
        for row in self._snapshot_deltas:
            replacement.update(row)
        # 同一事件循环内原子替换，外部持有的 portfolio 对象仍有效。
        self._portfolio._positions = replacement._positions
        self._portfolio._positions_by_strategy = replacement._positions_by_strategy
        self._portfolio._position_rows = replacement._position_rows
        self._portfolio._position_stream_id = stream_id
        self._portfolio._snapshot_sequence = cutoff
        self._snapshot_deltas.clear()
        # 旧/测试 bridge 没有耐久业务源时只返回持仓快照；正式 durable
        # bridge 会显式提供两份列表。缺省按空列表兼容，不削弱有值时的类型校验。
        results = payload.get("order_results", [])
        unknown = payload.get("unknown_intent_ids", [])
        if not isinstance(results, list) or not isinstance(unknown, list):
            raise ValueError("完整恢复响应中的订单结果或未确认意图清单格式非法")
        if any(not isinstance(intent_id, str) or not intent_id for intent_id in unknown):
            raise ValueError("未确认意图清单格式非法")
        acknowledged: set[str] = set()
        for result in results:
            if not isinstance(result, dict):
                raise ValueError("恢复订单结果格式非法")
            if not self._apply_order_result(result):
                return
            if result.get("status") in (
                "INITIALIZED",
                "SUBMITTED",
                "ACCEPTED",
                "PARTIALLY_FILLED",
                "FILLED",
                "REJECTED",
                "CANCELED",
                "EXPIRED",
                "DENIED",
                "PENDING_CANCEL",
                "PENDING_UPDATE",
            ):
                acknowledged.add(str(result.get("intent_id", "")))
        if acknowledged.intersection(unknown):
            raise ValueError("恢复响应同时确认并否认同一意图")
        with self._pending_lock:
            unresolved = set(self._snapshot_pending_intent_ids).intersection(self._pending_intents)
        unresolved.difference_update(acknowledged)
        if unresolved:
            logger.error("订单结果尚未恢复，策略保持暂停: %s", sorted(unresolved))
            return
        self._snapshot_pending_intent_ids = ()
        self._position_sync_pending = False
        if not self._running:
            self._running = True
            await self._call_on_start_all()

    async def _on_disconnect(self) -> None:
        """断线只暂停决策，保留意图及关联，重连向引擎补交真实结果。"""
        from my_trader_pkg.adapters.common.metric_helper import set_worker_ipc_connected

        set_worker_ipc_connected(0.0)
        self._position_sync_pending = True
        self._snapshot_request_id = ""
        self._snapshot_deltas.clear()
        self._persist_order_recovery()

    async def shutdown(self) -> None:
        # G-W-01 (2026-08-15): 幂等关停 —— run() 的 finally 与 run_strategy_worker
        # 的停机路径会先后各调一次 shutdown, 旧实现 on_stop 副作用 (解注册等)
        # 重复提交两份。首次执行后直接短路。
        if self._shutdown_done:
            logger.debug("WorkerEngine.shutdown 已执行过, 跳过重复关停")
            return
        self._shutdown_done = True
        await self._stop_pending_sweeper()  # 债-51: 直调 shutdown 路径兜底
        await self._call_on_stop_all()
        try:
            await self._unregister_all()
        except Exception:
            logger.debug("shutdown 时 _unregister_all 失败（可能已断线）")
        finally:
            from my_trader_pkg.adapters.common.metric_helper import set_worker_ipc_connected

            set_worker_ipc_connected(0.0)
            # 用户级停机: 调 stop() 而非 close()，唤醒任何还在 run_with_reconnect
            # / connect_with_retry 退避循环里的协程.对老 client（无 stop）兼容.
            stop = getattr(self._client, "stop", None)
            if callable(stop):
                await stop()
            else:
                await self._client.close()

    @property
    def running(self) -> bool:
        return self._running

    # ── _IntentDispatcher 接口实现 ────────────────────────────

    def submit_order_intent(
        self,
        *,
        strategy_id: str,
        instrument_id: str,
        side: str,
        quantity: int,
        order_type: str,
        price: float,
        time_in_force: str,
        post_only: bool,
        account_id: str,
        metadata: dict[str, Any],
    ) -> str:
        from my_trader_pkg.ipc.messages import CMD_ORDER_INTENT
        from my_trader_pkg.ipc.strategy_protocol import OrderIntentPayload

        if self._position_sync_pending:
            raise RuntimeError("持仓完整快照尚未确认，禁止提交新订单")
        intent_id = RemoteStrategy._next_intent_id(strategy_id)
        payload = OrderIntentPayload(
            intent_id=intent_id,
            strategy_id=strategy_id,
            instrument_id=instrument_id,
            side=side,
            order_type=order_type,
            quantity=quantity,
            price=price,
            time_in_force=time_in_force,
            post_only=post_only,
            account_id=account_id,
            metadata=metadata,
        )
        strat = self._strategy_by_name.get(strategy_id)
        if strat is not None:
            # G-RT-03: 写路径与读路径共用同一把 _pending_lock
            with self._pending_lock:
                self._pending_intents[intent_id] = strat
                self._pending_deadline[intent_id] = clock.monotonic_ns() + self._pending_timeout_ns
            try:
                # 先保存身份再发送 IPC，写盘失败不能让订单先出站。
                self._persist_order_recovery()
            except Exception:
                self._position_sync_pending = True
                raise
        # fire-and-forget：在主 loop 中异步发送，但同步返回 intent_id.
        # SB7-F3: 无 running loop（非 loop 线程回调, 如 run_cpu_bound 内 submit）
        # 时跳过 IPC 发送**并回滚已写入的 pending** —— 旧实现保留 pending 条目
        # 却永不发送, 产生幻影 pending(策略误以为订单在途, 永久悬挂)。
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            with self._pending_lock:
                self._pending_intents.pop(intent_id, None)
                self._pending_deadline.pop(intent_id, None)
            self._persist_order_recovery()
            logger.warning(
                "OrderIntent 提交于无事件循环线程, 已回滚 (intent_id=%s, strategy=%s)",
                intent_id,
                strategy_id,
            )
            return intent_id
        task = loop.create_task(self._client.send_command(CMD_ORDER_INTENT, payload.to_dict()))
        # BUG-001 修复: 强引用持有 fire-and-forget 任务防 GC 回收(见 __init__ _bg_tasks).
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

        def _on_intent_sent(t: asyncio.Task) -> None:
            try:
                t.result()
                result_label = "success"
            except (Exception, asyncio.CancelledError) as exc:
                # 发送异常不能证明引擎没有收到；保留原身份等待重连查询。
                self._position_sync_pending = True
                logger.error("OrderIntent 发送结果未知，保留恢复意图 %s: %s", intent_id, exc)
                self._persist_order_recovery()
                result_label = "error"
            from my_trader_pkg.adapters.common.metric_helper import inc_worker_intents_sent

            inc_worker_intents_sent(result_label)

        task.add_done_callback(_on_intent_sent)
        return intent_id

    def cancel_order_intent(
        self,
        *,
        strategy_id: str,
        intent_id: str,
        venue_order_id: str = "",
    ) -> None:
        from my_trader_pkg.ipc.messages import CMD_CANCEL_INTENT
        from my_trader_pkg.ipc.strategy_protocol import CancelIntentPayload

        payload = CancelIntentPayload(
            intent_id=intent_id,
            strategy_id=strategy_id,
            venue_order_id=venue_order_id,
        )
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        # R5-P1-RT-01 / BUG-001 修复: fire-and-forget 任务需用**强引用**集合持有,
        # 否则 CPython 事件循环只持弱引用, 高负载下任务可能在执行前被 GC 回收, 导致
        # 撤单静默丢失. (此前用 weakref.WeakSet 持引用是无效修复: 弱引用拦不住 GC.)
        task = loop.create_task(self._client.send_command(CMD_CANCEL_INTENT, payload.to_dict()))
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        # SB7-F2: 异常必须被消费 —— 旧实现只有 discard 回调, send_command 失败
        # (连接刚断/drain 超时)时异常无人 retrieve, 策略以为撤单已发出而原单
        # 继续挂在工作状态(G C 时 asyncio 报 "Task exception was never retrieved")。
        task.add_done_callback(
            lambda t: (
                logger.error("CancelIntent 发送失败 (intent_id=%s): %s", intent_id, t.exception())
                if not t.cancelled() and t.exception() is not None
                else None
            )
        )

    def submit_algo_intent(
        self,
        *,
        strategy_id: str,
        algo: dict[str, Any],
    ) -> str:
        """策略层启动算法切片单, 发 CMD_ALGO_START 给 HFT Engine.

        与 ``submit_order_intent`` 不同, 算法单不走 OrderIntent /
        OrderResult 闭环 —— ``AlgoExecutor`` 在 Engine 进程内自己维护
        切片状态, 子单成交通过 ``OrderResult`` 路由回到 ``filled_qty``.
        策略层只需要拿 ``algo_id`` 做后续 control (pause/resume/stop).

        Returns
        -------
        algo_id : str
            算法单 id; 格式 ``{ALGO_TYPE}-{10位 hex}``, 与 HTTP 路由
            ``POST /api/algo/orders`` 返回格式一致.
        """
        from my_trader_pkg.ipc.messages import CMD_ALGO_START

        if self._position_sync_pending:
            raise RuntimeError("持仓完整快照尚未确认，禁止提交算法单")
        algo_type = str(algo.get("type", "ALGO"))
        algo_id = str(algo.get("id") or f"{algo_type}-{os.urandom(5).hex()}")
        algo["id"] = algo_id
        algo.setdefault("origin", "strategy")
        algo.setdefault("strategy_id", strategy_id)

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            # 同步测试上下文: 返回 algo_id 让单测能校验状态, 不实际发 IPC
            return algo_id

        task = loop.create_task(self._client.send_command(CMD_ALGO_START, {"algo": algo}))
        # BUG-001 修复: 强引用持有 fire-and-forget 任务防 GC 回收(见 __init__ _bg_tasks).
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

        def _on_algo_sent(t: asyncio.Task) -> None:
            try:
                t.result()
            except Exception as exc:
                logger.error("AlgoIntent 发送失败 (algo_id=%s): %s", algo_id, exc)

        task.add_done_callback(_on_algo_sent)
        return algo_id

    # ── 内部：消息分发 ────────────────────────────────────────

    async def _dispatch(self, msg_type: str, payload: dict[str, Any]) -> None:
        from my_trader_pkg.ipc.messages import (
            CMD_LOAD_STRATEGY,
            CMD_UNLOAD_STRATEGY,
            EVT_ACCOUNT_BALANCE,
            EVT_BAR_FEED,
            EVT_INSTRUMENT_META,
            EVT_ORDER_RESULT,
            EVT_POSITION_SYNC,
            EVT_QUOTE_FEED,
        )
        from my_trader_pkg.ipc.strategy_protocol import (
            AccountBalancePayload,
            BarPayload,
            InstrumentMetaPayload,
            OrderResultPayload,
            PositionSyncPayload,
            QuoteFeedPayload,
        )

        _t0 = clock.perf_ns()
        try:
            from my_trader_pkg.ipc.messages import CMD_QUERY_POSITION, ack_type_of

            if msg_type == ack_type_of(CMD_QUERY_POSITION):
                await self._accept_position_snapshot(payload)
                return
            if self._position_sync_pending and msg_type in (EVT_BAR_FEED, EVT_QUOTE_FEED):
                return
            if msg_type == EVT_BAR_FEED:
                bar = BarPayload.from_dict(payload)
                for s in self._bar_routes.get(bar.bar_type, ()):
                    s._record_bar_close(bar)
                    self._safe_call(s, "on_bar", bar)
                return

            if msg_type == EVT_QUOTE_FEED:
                q = QuoteFeedPayload.from_dict(payload)
                for s in self._quote_routes.get(q.instrument_id, ()):
                    self._safe_call(s, "on_quote", q)
                return

            if msg_type == EVT_POSITION_SYNC:
                pos = PositionSyncPayload.from_dict(payload)
                if self._position_sync_pending:
                    self._snapshot_deltas.append(pos)
                    return
                if not self._portfolio.update(pos):
                    return
                for s in self._strategies:
                    if pos.instrument_id in s.instrument_ids:
                        self._safe_call(s, "on_position", pos)
                return

            if msg_type == EVT_ACCOUNT_BALANCE:
                bal = AccountBalancePayload.from_dict(payload)
                self._portfolio.update_balance(bal)
                return

            if msg_type == EVT_INSTRUMENT_META:
                meta = InstrumentMetaPayload.from_dict(payload)
                self._portfolio.update_instrument_meta(meta)
                return

            if msg_type == EVT_ORDER_RESULT:
                self._apply_order_result(payload)
                return

            # Engine → Worker 下行命令：策略热加载/卸载（forward_id 关联原请求）
            if msg_type == CMD_LOAD_STRATEGY:
                await self._handle_load_strategy_cmd(payload)
                return

            if msg_type == CMD_UNLOAD_STRATEGY:
                await self._handle_unload_strategy_cmd(payload)
                return

            # HFT → Worker 命令回执（fire-and-forget 的 ack 流）：server 侧
            # handler 失败/超时/异常时回 {"success": False, "error": ...}。
            # 失败必须 ERROR 暴露详情 —— 否则 CMD_ORDER_INTENT 在 HFT 侧构造
            # 失败时 Worker/策略无感知，订单意图静默丢失；成功 ack 走 debug，
            # 避免高频回执(soak 10Hz)刷 WARNING 洪泛日志。
            if msg_type.endswith("_ack"):
                if payload.get("success") is False:
                    logger.error(
                        "WorkerEngine 收到失败回执: type=%s error=%s payload=%s",
                        msg_type,
                        payload.get("error", ""),
                        payload,
                    )
                    self._release_failed_order_intent_ack(msg_type, payload)
                else:
                    logger.debug("WorkerEngine 收到回执: type=%s payload=%s", msg_type, payload)
                return

            logger.warning("WorkerEngine 收到未知消息类型: %s", msg_type)
        except Exception:
            if msg_type == EVT_ORDER_RESULT:
                self._position_sync_pending = True
            logger.exception("WorkerEngine 消息分发异常 (type=%s)", msg_type)
        finally:
            _elapsed_us = (clock.perf_ns() - _t0) / 1000.0
            from my_trader_pkg.adapters.common.metric_helper import observe_worker_dispatch_latency

            observe_worker_dispatch_latency(_elapsed_us, msg_type)

    def _release_failed_order_intent_ack(self, msg_type: str, payload: dict[str, Any]) -> None:
        """只用引擎保存的真实拒绝结果结清；通用失败不证明订单未提交。"""
        from my_trader_pkg.ipc.messages import CMD_ORDER_INTENT, ack_type_of

        if msg_type != ack_type_of(CMD_ORDER_INTENT):
            return
        intent_id = str(payload.get("intent_id") or "").strip()
        if not intent_id:
            return
        result = payload.get("order_result")
        if not isinstance(result, dict):
            self._position_sync_pending = True
            logger.error("下单失败回执缺少可恢复订单结果，保留意图 %s", intent_id)
            return
        if result.get("intent_id") != intent_id or result.get("status") not in (
            "REJECTED",
            "DENIED",
        ):
            self._position_sync_pending = True
            raise ValueError("下单失败回执与权威拒绝结果不一致")
        self._apply_order_result(result)

    def _lookup_strategy_by_intent(self, intent_id: str) -> RemoteStrategy | None:
        # intent_id 格式：``{strategy_id}-{ns:x}-{counter:06x}``
        # 解析失败时返回 None；不抛异常，避免拖垮分发循环
        if "-" not in intent_id:
            return None
        sid = intent_id.rsplit("-", 2)[0] if intent_id.count("-") >= 2 else ""
        if not sid:
            return None
        return self._strategy_by_name.get(sid)

    def _safe_call(self, strat: RemoteStrategy, method: str, *args: Any) -> None:
        try:
            getattr(strat, method)(*args)
        except Exception:
            logger.exception(
                "RemoteStrategy %s.%s 抛异常（已捕获，不拖垮调度循环）",
                strat.name,
                method,
            )

    # ── 内部：批量注册 / 解注册 ────────────────────────────────

    async def _register_one(self, s: RemoteStrategy) -> None:
        """单个策略注册到 Engine + 订阅 bar/quote（启动与热加载共用）。"""
        from my_trader_pkg.ipc.messages import (
            CMD_REGISTER_STRATEGY,
            CMD_SUBSCRIBE_BARS,
            CMD_SUBSCRIBE_QUOTES,
        )
        from my_trader_pkg.ipc.strategy_protocol import (
            RegisterStrategyPayload,
            SubscribeBarsPayload,
            SubscribeQuotesPayload,
        )

        await self._client.send_command(
            CMD_REGISTER_STRATEGY,
            RegisterStrategyPayload(
                strategy_id=s.name,
                instrument_ids=tuple(s.instrument_ids),
                bar_types=tuple(s.bar_types),
                account_id=s.account_id,
            ).to_dict(),
        )
        if s.bar_types:
            await self._client.send_command(
                CMD_SUBSCRIBE_BARS,
                SubscribeBarsPayload(
                    strategy_id=s.name,
                    bar_types=tuple(s.bar_types),
                ).to_dict(),
            )
        if s.instrument_ids:
            await self._client.send_command(
                CMD_SUBSCRIBE_QUOTES,
                SubscribeQuotesPayload(
                    strategy_id=s.name,
                    instrument_ids=tuple(s.instrument_ids),
                ).to_dict(),
            )

    async def _unregister_one(self, s: RemoteStrategy) -> None:
        """单个策略从 Engine 解注册（停机与热卸载共用）。"""
        from my_trader_pkg.ipc.messages import CMD_UNREGISTER_STRATEGY

        await self._client.send_command(
            CMD_UNREGISTER_STRATEGY,
            {"strategy_id": s.name},
        )

    async def _register_all(self) -> None:
        for s in self._strategies:
            await self._register_one(s)

    async def _unregister_all(self) -> None:
        for s in self._strategies:
            try:
                await self._unregister_one(s)
            except Exception:
                logger.warning("解注册策略 %s 时失败（已忽略）", s.name)

    # ── 策略热加载 / 卸载（Engine → Worker 下行命令） ──────────

    async def _handle_load_strategy_cmd(self, payload: dict[str, Any]) -> None:
        """处理 Engine 转发来的 cmd_load_strategy：加载后回 ack（带 forward_id）。"""
        from my_trader_pkg.ipc.messages import CMD_LOAD_STRATEGY, ack_type_of

        forward_id = str(payload.get("forward_id", ""))
        strategy_name = str(payload.get("strategy_name", ""))
        strategy_id = str(payload.get("strategy_id", ""))

        ack = await self.load_strategy(strategy_name, strategy_id=strategy_id)
        if forward_id:
            ack["forward_id"] = forward_id
        try:
            await self._client.send_command(ack_type_of(CMD_LOAD_STRATEGY), ack)
        except Exception:
            logger.exception("WorkerEngine: 发送 cmd_load_strategy_ack 失败")

    async def _handle_unload_strategy_cmd(self, payload: dict[str, Any]) -> None:
        """处理 Engine 转发来的 cmd_unload_strategy：卸载后回 ack（带 forward_id）。"""
        from my_trader_pkg.ipc.messages import CMD_UNLOAD_STRATEGY, ack_type_of

        forward_id = str(payload.get("forward_id", ""))
        strategy_name = str(payload.get("strategy_name", ""))
        strategy_id = str(payload.get("strategy_id", ""))

        ack = await self.unload_strategy(strategy_name, strategy_id=strategy_id)
        if forward_id:
            ack["forward_id"] = forward_id
        try:
            await self._client.send_command(ack_type_of(CMD_UNLOAD_STRATEGY), ack)
        except Exception:
            logger.exception("WorkerEngine: 发送 cmd_unload_strategy_ack 失败")

    async def load_strategy(self, strategy_name: str, *, strategy_id: str = "") -> dict[str, Any]:
        """运行时加载策略：从 REMOTE_STRATEGY_REGISTRY 实例化 → 注册 Engine → on_start.

        幂等：若 ``strategy_name`` 已存在则直接返回成功（``already_loaded=True``），
        避免热重载场景下重复实例化导致路由表重复注册。

        Parameters
        ----------
        strategy_name : str
            ``REMOTE_STRATEGY_REGISTRY`` 中的 factory key（如 ``factor_signal_remote``）。
        strategy_id : str
            可选运行时实例 ID；非空且与 factory 默认 ``name`` 不同时覆盖实例 ``name``，
            用于多实例场景。为空则保留 factory 默认 ``name``。

        Returns
        -------
        dict[str, Any]
            ``{"success": True, "strategy_id": <instance.name>}`` 或
            ``{"success": False, "error": ...}``.
        """
        from my_trader_pkg.env_utils import env_str

        from strategies.remote.registry import REMOTE_STRATEGY_REGISTRY

        if not strategy_name:
            return {"success": False, "error": "strategy_name is required"}

        if strategy_name in self._strategy_by_name:
            return {
                "success": True,
                "strategy_id": strategy_name,
                "already_loaded": True,
            }

        factory = REMOTE_STRATEGY_REGISTRY.get(strategy_name)
        if factory is None:
            available = ", ".join(sorted(REMOTE_STRATEGY_REGISTRY.keys()))
            return {
                "success": False,
                "error": f"unknown strategy: {strategy_name!r}；已注册：{available}",
            }

        try:
            instance: Any = cast(Any, factory)(env_str)
        except Exception as e:
            logger.exception("WorkerEngine: factory %s 抛异常", strategy_name)
            return {"success": False, "error": f"factory exception: {e}"}

        if instance is None:
            return {
                "success": False,
                "error": "factory returned None（环境变量未配置）",
            }
        if not isinstance(instance, RemoteStrategy):
            return {
                "success": False,
                "error": f"factory 返回 {type(instance).__name__}，应为 RemoteStrategy 子类",
            }

        # 可选覆盖实例 name（支持自定义 strategy_id）
        if strategy_id and strategy_id != instance.name:
            instance.name = strategy_id

        # G-RT-01 (2026-08-15): 覆盖后的最终实例名必须再做重名检查 ——
        # 旧实现只查 factory key (strategy_name), 自定义 strategy_id 撞上已加载
        # 实例时静默覆盖 _strategy_by_name 路由表条目: 旧实例残留在 _strategies /
        # _bar_routes / _quote_routes, OrderResult 前缀路由却解析到新实例, 回调错乱。
        if instance.name in self._strategy_by_name:
            return {
                "success": False,
                "error": (
                    f"strategy_id {instance.name!r} 已被同名已加载实例占用"
                    f"（factory={strategy_name}）"
                ),
            }

        # 装配前先注册到路由表 + attach engine
        instance._attach_engine(self)
        self._strategies.append(instance)
        self._strategy_by_name[instance.name] = instance
        for bt in instance.bar_types:
            self._bar_routes.setdefault(bt, []).append(instance)
        for iid in instance.instrument_ids:
            self._quote_routes.setdefault(iid, []).append(instance)

        # 注册到 Engine + on_start；失败回滚装配
        try:
            await self._register_one(instance)
            instance.on_start()
        except Exception as e:
            self._detach_strategy(instance)
            logger.exception("WorkerEngine: load_strategy 注册/on_start 失败 %s", instance.name)
            return {"success": False, "error": f"register/on_start failed: {e}"}

        self._update_active_metric()
        logger.info("WorkerEngine: 策略 %s 已热加载", instance.name)
        return {"success": True, "strategy_id": instance.name}

    async def unload_strategy(
        self, strategy_name: str = "", *, strategy_id: str = ""
    ) -> dict[str, Any]:
        """运行时卸载策略：on_stop → 解注册 Engine → 移除路由表 + pending intents.

        查找顺序：先按 ``strategy_name`` 匹配 ``_strategy_by_name``，未命中再按
        ``strategy_id`` 匹配。幂等：未找到也返回成功（``already_unloaded=True``）。
        """
        if not strategy_name and not strategy_id:
            return {"success": False, "error": "strategy_name 或 strategy_id 必填"}

        instance = self._strategy_by_name.get(strategy_name)
        if instance is None and strategy_id:
            instance = self._strategy_by_name.get(strategy_id)
        if instance is None:
            return {
                "success": True,
                "strategy_id": strategy_name or strategy_id,
                "already_unloaded": True,
            }

        # on_stop（异常不阻断卸载）
        try:
            instance.on_stop()
        except Exception:
            logger.exception("WorkerEngine: 策略 %s on_stop 异常", instance.name)

        # 解注册 Engine（异常不阻断本地清理）
        try:
            await self._unregister_one(instance)
        except Exception:
            logger.warning("WorkerEngine: 解注册策略 %s 失败（已忽略）", instance.name)

        # 移除路由表 + pending intents
        self._detach_strategy(instance)
        with self._pending_lock:
            stale_iids = [iid for iid, s in self._pending_intents.items() if s is instance]
            for iid in stale_iids:
                self._pending_intents.pop(iid, None)
                self._pending_deadline.pop(iid, None)

        self._update_active_metric()
        logger.info("WorkerEngine: 策略 %s 已热卸载", instance.name)
        return {"success": True, "strategy_id": instance.name}

    def _detach_strategy(self, instance: RemoteStrategy) -> None:
        """从 _strategies / _strategy_by_name / 路由表移除实例（load 回滚 / unload 共用）。"""
        with contextlib.suppress(ValueError):
            self._strategies.remove(instance)
        self._strategy_by_name.pop(instance.name, None)
        for bt in instance.bar_types:
            routes = self._bar_routes.get(bt)
            if routes and instance in routes:
                routes.remove(instance)
                if not routes:
                    self._bar_routes.pop(bt, None)
        for iid in instance.instrument_ids:
            routes = self._quote_routes.get(iid)
            if routes and instance in routes:
                routes.remove(instance)
                if not routes:
                    self._quote_routes.pop(iid, None)

    def _update_active_metric(self) -> None:
        from my_trader_pkg.adapters.common.metric_helper import set_worker_strategies_active

        set_worker_strategies_active(len(self._strategies))

    async def _call_on_start_all(self) -> None:
        for s in self._strategies:
            try:
                s.on_start()
            except Exception:
                logger.exception("策略 %s on_start 异常", s.name)

    async def _call_on_stop_all(self) -> None:
        for s in self._strategies:
            try:
                s.on_stop()
            except Exception:
                logger.exception("策略 %s on_stop 异常", s.name)


__all__ = [
    "PortfolioMirror",
    "RemoteStrategy",
    "WorkerEngine",
]
