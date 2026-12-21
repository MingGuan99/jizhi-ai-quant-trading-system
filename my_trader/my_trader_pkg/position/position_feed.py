"""统一持仓事件分发总线 + PositionStore 同步桥接 (P08 持仓视图统一).

所有风控 guard 通过此总线订阅成交事件，不再各自在
``execution_reporter.handle_trade_report`` 或 ``order_events``
中独立调用 ``record_fill``.

P08 唯一写入权:
  PositionFeed 是成交路径上 PositionStore 的**唯一写入方**.
  所有仓位查询走 PositionStore, 不再维护本地 ``_positions`` 副本.
  NT Portfolio 同步由 ``update_batch_from_nt()`` 提供第二条写入路径.

事件类型
--------
- **Trade 事件**: 每笔成交触发，携带 strategy_id 用于策略级路由
- **PositionUpdate 事件**: 每次仓位变动触发，由 PositionFeed 内部计算
  net_qty 变更后发布，免去各模块重复推导
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, ExitStack, contextmanager
from contextvars import ContextVar
from decimal import Decimal
from typing import Any

from .position_source_of_truth import (
    PositionSnapshot,
    SourceOfTruth,
    get_position_store,
)

logger = logging.getLogger(__name__)

TradeCallback = Callable[[str, str, int, Decimal, Decimal, str, str, str], None]
PositionUpdateCallback = Callable[[str, int, int, str, Decimal, str, str, str, int], None]
PositionProvider = Callable[[str], int]
AllPositionsProvider = Callable[[], dict[str, int]]


_trade_delivery_context: ContextVar[dict[str, Any] | None] = ContextVar(
    "position_feed_trade_delivery", default=None
)


def current_trade_delivery(participant: object) -> dict[str, Any] | None:
    """返回当前订阅回调的交付阶段；只在 Feed 动态调用范围内有效。"""
    context = _trade_delivery_context.get()
    if context is None or not context["active"]:
        return None
    context = context["state"]
    return context.setdefault("participants", {}).setdefault(
        participant, {"old_qty": context["old_qty"]}
    )


class PositionFeed:
    """统一持仓事件分发 + PositionStore 唯一写入方 (P08).

    ``emit_trade`` 由成交处理路径调用一次，
    所有注册的 guard 回调在同一线程内同步执行.

    P08: 不再维护本地 ``_positions`` 副本, 所有仓位状态
    读写统一经全局 ``PositionStore``. PositionFeed 是
    ``source=FEED`` 路径的**唯一写入方**.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        # 2026-05-16: 整段 emit_trade 串行化锁 — read old_qty / callback /
        # write store 必须原子, 否则并发 emit 同一 instrument 时 old_qty
        # 出现 race (两线程都读到旧值, 各加 quantity 写覆盖, 丢失一笔成交).
        self._emit_lock = threading.RLock()
        # 每个订阅者登记 (callback, want_account):
        #   want_account is None → 组合级/全局订阅者(NetExposureGuard / EnginePositionGuard /
        #     PositionStore 同步),关心**所有账户**的成交,不做账户过滤;
        #   want_account 为具体 account_id → per-account 守卫(DailyLossGuard),只接收
        #     本账户的成交。多账户实盘下避免别账户成交串扰本账户口径(§11 D2 R1 续:
        #     #458 复合主键只隔离了"持久化写入键",此处隔离"喂入口径")。
        self._trade_subscribers: list[tuple[TradeCallback, str | None]] = []
        # 仅由需要确认入账的调用者提供 delivery_key；保留完成阶段，失败重试不重放成功回调。
        self._trade_deliveries: dict[str, dict[str, Any]] = {}
        self._pending_trade_delivery: dict[str, str] = {}
        self._position_update_subscribers: list[PositionUpdateCallback] = []
        self._corporate_action_subscribers: list[
            tuple[Callable[[Any], AbstractContextManager[Callable[[], None]]], str]
        ] = []

        self._store = get_position_store()

    def subscribe_trade(self, callback: TradeCallback, *, account_id: str | None = None) -> None:
        """订阅成交事件。

        Parameters
        ----------
        callback
            成交回调,签名见 ``TradeCallback``(8 参,不含 account_id)。
        account_id
            ``None``(默认)= 关心**所有账户**的成交(组合级订阅者:NetExposureGuard /
            EnginePositionGuard / PositionStore 同步,语义就该聚合,保持原行为)。
            传具体 ``account_id`` = 只接收该账户的成交(per-account 守卫如 DailyLossGuard)。
            多账户实盘下,别账户成交不再串扰本账户的 ``realized_pnl`` / 日内亏损硬限制。
        """
        with self._lock:
            self._trade_subscribers.append((callback, account_id))

    def serialized_updates(self) -> AbstractContextManager[Any]:
        """公司行为与成交共用更新边界；锁序为 feed → guard → ledger。

        使用既有 RLock，成交回调内的同线程重入不会自锁。
        """
        return self._emit_lock

    def require_complete_trade_deliveries(self) -> None:
        """公司行为不能越过尚未完成的成交成本阶段；调用方须持序列锁。"""
        if self._pending_trade_delivery:
            raise RuntimeError("PositionFeed 存在未完成成交，公司行为等待成交恢复")

    def subscribe_corporate_action(
        self,
        callback: Callable[[Any], AbstractContextManager[Callable[[], None]]],
        *,
        account_id: str,
    ) -> None:
        """账户成本账本订阅；不能像缺账户成交那样广播公司行为。"""
        with self._lock:
            entry = (callback, account_id)
            if entry not in self._corporate_action_subscribers:
                self._corporate_action_subscribers.append(entry)

    def unsubscribe_corporate_action(
        self,
        callback: Callable[[Any], AbstractContextManager[Callable[[], None]]],
        *,
        account_id: str,
    ) -> None:
        """撤销临时账户成本订阅，避免离线入口重入时重复施加公司行为。"""
        with self._lock:
            entry = (callback, account_id)
            if entry in self._corporate_action_subscribers:
                self._corporate_action_subscribers.remove(entry)

    @contextmanager
    def prepare_corporate_actions(self, event: Any) -> Iterator[list[Callable[[], None]]]:
        """准备同账户成本副本，收集写入器；外部事务成功退出才发布所有内存副本。"""
        with self._emit_lock, ExitStack() as stack:
            with self._lock:
                subscribers = list(self._corporate_action_subscribers)
            writers = [
                stack.enter_context(callback(event))
                for callback, account_id in subscribers
                if account_id == event.account_id
            ]
            yield writers

    def unsubscribe_trade(self, callback: TradeCallback) -> None:
        """移除成交订阅回调.

        P0-03 (audit/Claude-Opus-4.5): 原始实现只有 subscribe 无 unsubscribe，
        当 guard/watcher 对象被销毁时回调仍残留在订阅列表，导致：
        (1) 长期运行内存泄漏；(2) 向已销毁对象发事件触发 AttributeError.
        """
        with self._lock:
            # _trade_subscribers 存的是 (callback, account_id) 元组, 不能直接 remove(callback)
            # —— 裸 callback 与元组永不相等, 旧实现 remove 必抛 ValueError 被吞 → unsubscribe
            # 实为 no-op, P0-03 要修的泄漏其实没修好。按 callback 过滤元组才真正移除。
            # (本修复由 master #752 落地;本审计分支 C6 与之撞车, 以 master 版为准,
            #  仅保留 tests/audit_regression/test_audit_opus48_posfeed_unsub.py 作回归。)
            before = len(self._trade_subscribers)
            self._trade_subscribers = [
                entry for entry in self._trade_subscribers if entry[0] != callback
            ]
            if len(self._trade_subscribers) == before:
                logger.debug(
                    "PositionFeed unsubscribe_trade: callback 不在订阅列表中 (可能已自动清理)"
                )

    def subscribe_position_update(self, callback: PositionUpdateCallback) -> None:
        with self._lock:
            self._position_update_subscribers.append(callback)

    def unsubscribe_position_update(self, callback: PositionUpdateCallback) -> None:
        """移除仓位更新订阅回调.

        P0-03 (audit/Claude-Opus-4.5): 同 unsubscribe_trade 的修复原因.
        """
        with self._lock:
            try:
                self._position_update_subscribers.remove(callback)
            except ValueError:
                logger.debug(
                    "PositionFeed unsubscribe_position_update: callback 不在订阅列表中 (可能已自动清理)"
                )

    def emit_trade(
        self,
        instrument_id: str,
        side: str,
        quantity: int,
        price: Decimal,
        commission: Decimal,
        trade_id: str,
        order_id: str,
        strategy_id: str = "",
        *,
        timestamp_ns: int = 0,
        raw_commission: Decimal | None = None,
        account_id: str = "",
        delivery_key: str = "",
        position_quantity: int | None = None,
    ) -> bool:
        # account_id(§11 D2 R1 续 / 多账户日内亏损隔离):本笔成交所属账户。
        # 由成交回报 emit 侧(华鑫 execution_reporter / xtquant xttrader_client)从
        # **本 exec client 的 ``_owning_account_id``** 传入(与 wire_multi_account_guards
        # 订阅 DailyLossGuard 时用的同一 account_id 同源,保证字符串一致)。
        # 用于把 per-account 订阅者(登记了 want_account 的 DailyLossGuard)按账户路由:
        # 只有 want_account 与本笔 account_id 一致(或订阅者 want_account=None / 本笔
        # account_id 为空)时才回调。空 account_id(单账户 / 旧调用方 / CTP)= 不过滤,
        # 退回原聚合语义(**宁可多记不可漏记**:漏记会让某账户亏损逃过日内硬限制)。
        # D-12 FIX: 入口校验 quantity <= 0，避免异常成交导致 subscribers 被通知但
        # PositionStore 未更新（old_qty == new_qty 时跳过 store 更新）
        if quantity <= 0:
            logger.warning(
                "PositionFeed.emit_trade: quantity=%s <= 0, instrument=%s trade_id=%s — 跳过",
                quantity,
                instrument_id,
                trade_id,
            )
            return False
        # M-05 修复（2026-05-08）：``raw_commission`` 形参实际未被消费（订阅者
        # 只看到 ``commission``）；保留参数以维持调用兼容性，但若调用方误用
        # 不同值时记 warning，强制收敛"单一带符号 commission"语义.
        if raw_commission is not None and raw_commission != commission:
            logger.warning(
                "[M-05] emit_trade raw_commission 与 commission 不一致 "
                "(commission=%s raw_commission=%s)，已忽略 raw_commission；"
                "请调用方只传 commission（带符号真实值）.",
                commission,
                raw_commission,
            )

        # 2026-05-16: 先 snapshot 当前持仓再 callback subscribers, 避免
        # subscriber (例如 NetExposureGuard.on_trade) 内部也写 store 后
        # 这里再读 store 时变成 (callback 已写值 + quantity), 出现 double
        # counting (single emit 量被翻倍计入). 把 old_qty/new_qty 算到
        # callback 之前, store.update_from_feed 用 PRE-base 计算的 new_qty
        # 覆盖 subscriber 临时写入值; FEED 是最高优先级 source of truth.
        # 整段 read-callback-write 串行化在 _emit_lock 内, 避免并发 emit
        # 时 old_qty race 导致同一 instrument 多笔成交相互覆盖.
        with self._emit_lock:
            state = self._trade_deliveries.get(delivery_key) if delivery_key else None
            signature = (
                instrument_id,
                side,
                quantity,
                price,
                commission,
                trade_id,
                order_id,
                account_id,
            )
            if state is not None and state["signature"] != signature:
                raise ValueError("PositionFeed delivery_key 对应的成交内容发生变化")
            if state is not None and state.get("complete"):
                return True
            if state is None:
                # 前一笔成本/持仓阶段未完成时，后继成交必须等待，保留 FIFO 顺序。
                if instrument_id in self._pending_trade_delivery:
                    logger.error("PositionFeed 前序成交阶段待恢复: %s", instrument_id)
                    return False
                snap_pre = self._store.get(instrument_id)
                old_qty = int(snap_pre.net_quantity) if snap_pre is not None else 0
                # Sandbox 成交发布时 NT 已更新 Portfolio；绝对持仓反推成交前数量，
                # 避免 NT 快照先到时在其上重复累加本笔成交。
                if position_quantity is not None:
                    if isinstance(position_quantity, bool) or not isinstance(
                        position_quantity, int
                    ):
                        raise ValueError("position_quantity 必须是 NT 绝对持仓整数")
                    delta = quantity if side.upper() in ("BUY", "1") else -quantity
                    old_qty = position_quantity - delta
                state = {
                    "signature": signature,
                    "old_qty": old_qty,
                    "trade_done": set(),
                    "position_done": set(),
                }
                if delivery_key:
                    self._trade_deliveries[delivery_key] = state
                    self._pending_trade_delivery[instrument_id] = delivery_key
            old_qty = state["old_qty"]
            complete = True
            side_upper = side.upper()
            if side_upper in ("BUY", "1"):
                new_qty = old_qty + quantity
            elif side_upper in ("SELL", "2"):
                new_qty = old_qty - quantity
            else:
                # J3-03 (J3 初筛 2026-09-22): side 非法原为裸 return —— 成交静默
                # 丢弃零日志（对比上方 quantity<=0 有 warning），持仓与 PnL 无声
                # 漂移。不抛异常（数据面防御，单条脏回报不得中断 feed），但必须
                # WARNING 带原始 side 值可见，供对账定位丢掉的成交。
                logger.warning(
                    "PositionFeed.emit_trade: 非法 side=%r (需 BUY/1/SELL/2), "
                    "成交被丢弃 — instrument=%s quantity=%s trade_id=%s order_id=%s",
                    side,
                    instrument_id,
                    quantity,
                    trade_id,
                    order_id,
                )
                if delivery_key:
                    self._trade_deliveries.pop(delivery_key, None)
                    self._pending_trade_delivery.pop(instrument_id, None)
                return False

            with self._lock:
                trade_subs = list(self._trade_subscribers)
            for cb, want_account in trade_subs:
                # 账户路由:订阅者只关心某账户(want_account 非 None)、且本笔成交带了
                # 明确账户(account_id 非空)、二者不一致 → 跳过该订阅者。
                # want_account=None(组合级)或 account_id 空(单账户/旧调用方)→ 不过滤。
                if want_account is not None and account_id and want_account != account_id:
                    continue
                if cb in state["trade_done"]:
                    continue
                callback_state = state.setdefault("subscriber_states", {}).setdefault(
                    cb, {"old_qty": old_qty}
                )
                scope = {"state": callback_state, "active": True}
                context_token = _trade_delivery_context.set(scope if delivery_key else None)
                try:
                    cb(
                        instrument_id,
                        side,
                        quantity,
                        price,
                        commission,
                        trade_id,
                        order_id,
                        strategy_id,
                    )
                    state["trade_done"].add(cb)
                except Exception:
                    complete = False
                    logger.exception(
                        "PositionFeed trade subscriber 异常: instrument=%s trade_id=%s",
                        instrument_id,
                        trade_id,
                    )
                finally:
                    scope["active"] = False
                    _trade_delivery_context.reset(context_token)

            # 成交已发生，前序守卫失败也须通知其余守卫，不能挡住日损止损。
            # 本笔全部订阅完成前不推进仓位阶段；成功订阅仍由 trade_done 去重。
            if delivery_key and not complete:
                return False

            if old_qty == new_qty:
                return complete

            pos_subs: list[PositionUpdateCallback]
            with self._lock:
                pos_subs = list(self._position_update_subscribers)

            for _cb in pos_subs:
                if _cb in state["position_done"]:
                    continue
                try:
                    _cb(
                        instrument_id,
                        old_qty,
                        new_qty,
                        side,
                        price,
                        trade_id,
                        order_id,
                        strategy_id,
                        timestamp_ns,
                    )
                    state["position_done"].add(_cb)
                except Exception:
                    complete = False
                    logger.exception(
                        "PositionFeed position_update subscriber 异常: instrument=%s trade_id=%s",
                        instrument_id,
                        trade_id,
                    )
                    if delivery_key:
                        return False

            try:
                snapshot = PositionSnapshot(
                    instrument_id=instrument_id,
                    net_quantity=new_qty,
                    last_update_ns=max(0, timestamp_ns),
                    source=SourceOfTruth.FEED,
                )
                if not state.get("store_done"):
                    self._store.update_from_feed(snapshot)
                    state["store_done"] = True
            except Exception:
                complete = False
                # R2F-306（2026-08-17）：debug → exception。FEED 是成交路径
                # 唯一写入方，写失败=已发生成交的持仓累计丢失（后续成交从
                # old_qty=0 起算 → 持仓低估），档位与后果对齐（同文件
                # subscriber 异常即 logger.exception）。
                logger.exception(
                    "PositionStore 同步失败（持仓账本丢失风险）: instrument=%s qty=%d",
                    instrument_id,
                    new_qty,
                )
            state["complete"] = complete
            if complete:
                self._pending_trade_delivery.pop(instrument_id, None)
                # 完成项仅保留轻量去重身份，不让十万项缓存持有整本成本快照。
                state.pop("subscriber_states", None)
                state.pop("trade_done", None)
                state.pop("position_done", None)
            # 只回收已完成去重项；未完成项必须保留用于重试。
            if len(self._trade_deliveries) > 100_000:
                for key, prior in self._trade_deliveries.items():
                    if prior.get("complete"):
                        del self._trade_deliveries[key]
                        break
            return complete


_feed: PositionFeed | None = None
_feed_lock = threading.Lock()


def get_position_feed() -> PositionFeed:
    """全局单例.始终在锁内检查，兼容无 GIL 的 Python 3.13+ free-threaded 模式."""
    from my_trader_pkg.engine.engine_context import get_engine_context

    ctx = get_engine_context()
    feed = getattr(ctx, "position_feed", None) if ctx is not None else None
    if feed is not None:
        return feed
    global _feed
    if _feed is not None:
        return _feed
    with _feed_lock:
        if _feed is None:
            _feed = PositionFeed()
    return _feed


def reset_position_feed_for_test() -> None:
    """测试辅助: 复位 ``PositionFeed`` 模块级单例与订阅列表.

    清空 ``_feed`` / 订阅列表; 若 ``PositionStore`` 已被 swap (见
    ``reset_position_store``), 把仍存活的 feed 实例 ``_store`` 指回
    ``get_position_store()`` —— 与 conftest 对 ledger/NEG 的 rebind 顺序一致.

    [risk-reviewed: 仅测试复位 PositionFeed 单例/订阅，不改成交写入与 fail-closed]
    """
    global _feed

    store = get_position_store()

    def _scrub_feed(feed: PositionFeed) -> None:
        with feed._lock:
            feed._trade_subscribers.clear()
            feed._trade_deliveries.clear()
            feed._pending_trade_delivery.clear()
            feed._position_update_subscribers.clear()
            feed._corporate_action_subscribers.clear()
        feed._store = store

    try:
        from my_trader_pkg.engine.engine_context import get_engine_context

        ctx = get_engine_context()
        ctx_feed = getattr(ctx, "position_feed", None) if ctx is not None else None
        if ctx_feed is not None:
            _scrub_feed(ctx_feed)
    except ImportError:
        logger.debug("engine_context 不可用，跳过 engine 侧清理: %r", _feed, exc_info=True)
        pass

    if _feed is not None:
        _scrub_feed(_feed)

    with _feed_lock:
        _feed = None
