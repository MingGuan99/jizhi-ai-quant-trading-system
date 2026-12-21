"""rc7 paper 的受控提交边界；原生拒单、原守卫和成交观察共用同一缓存。"""

from __future__ import annotations

import math
import datetime as dt
import logging
import threading
import types
from decimal import Decimal
from typing import Any

logger = logging.getLogger("paper.native_guard")


class _GuardAttachment:
    """供原引擎装配器注入守卫；不提供执行、账户或撮合能力。"""

    _owning_account_id: str
    daily_loss: Any
    engine_position: Any
    net_exposure: Any

    def set_daily_loss_guard(self, guard: Any) -> None:
        self.daily_loss = guard

    def set_engine_position_guard(self, guard: Any) -> None:
        self.engine_position = guard

    def set_net_exposure_guard(self, guard: Any) -> None:
        self.net_exposure = guard

    def set_algo_executor(self, executor: Any) -> None:
        if executor is not None:
            raise ValueError("paper 不接受旧执行器")

    def set_daily_loss_guard_for_account(self, account_id: str, guard: Any) -> None:
        self.set_daily_loss_guard(guard)

    def set_engine_position_guard_for_account(self, account_id: str, guard: Any) -> None:
        self.set_engine_position_guard(guard)

    def ensure_funds_ready(self) -> tuple[bool, str]:
        """只读原 PA 业务账户资金与完整持仓市值，不以现金代替净值。"""
        from my_trader_pkg.market.market_data_view import get_market_data_view
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        pa = PortfolioAccess.get_instance()
        balance = pa.get_cached_fund_balance(self._owning_account_id)
        if balance is None or str(balance.account_id) != self._owning_account_id:
            return False, "PAPER_GUARD_BUSINESS_FUNDS_MISSING"
        view = get_market_data_view()
        for iid, qty in pa.get_all_positions().items():
            if qty and view.get_price_or_none(iid) is None:
                return False, "PAPER_GUARD_POSITION_MARKET_VALUE_UNKNOWN"
        equity = pa.get_total_equity(self._owning_account_id, allow_fallback=False)
        if equity is None or not math.isfinite(equity) or equity <= 0:
            return False, "PAPER_GUARD_NET_ASSET_VALUE_UNKNOWN"
        self.net_exposure.try_set_initial_equity_if_needed(Decimal(str(equity)))
        return True, ""


class PaperGuardBinding:
    """只接收已捕获的公开对象，不访问 node/kernel 或真实券商客户端。"""

    def __init__(
        self,
        *,
        cache: Any,
        caps: Any,
        confirm_gate: Any,
        journal_binding: Any,
        account_id: str,
        guards: Any,
        denier: Any,
        funds_projector: Any,
        delivery_health: Any = None,
        require_external_confirm_gate: bool = True,
    ) -> None:
        from my_trader_pkg.common.paper_sandbox import sandbox_fee_bps, sandbox_min_commission

        if journal_binding.participation_validated is not True:
            raise RuntimeError("PARTICIPATION_UNKNOWN: paper守卫缺少已验证参与范围")
        scope = journal_binding.participation_scope
        self.journal_id = scope["journal_id"]
        self._declared_venues = frozenset(scope["declared_venues"])
        self.cache = cache
        self.caps = caps
        self.confirm_gate = confirm_gate
        self.journal_binding = journal_binding
        self.account_id = account_id
        self.guards = guards
        self.denier = denier
        if not callable(funds_projector):
            raise TypeError("paper 必须提供同缓存的原资金投影入口")
        self.funds_projector = funds_projector
        self.delivery_health = delivery_health
        #: 是否套用 PF/LT 的**外部信号确认闸**（D2/d15/d1 fire-set，缺省 fail-closed）。
        #: HFT/MC paper 入口的策略自带确认语义（MC 动能确认 / EBB 快筛），没有 PF/LT
        #: 的信号文件口径；该入口在装配期显式声明本运行面不挂外部闸，禁止把
        #: ``gate_enabled()`` 的 PF 缺省误套成「PAPER_CONFIRM_GATE_MISSING」整日拒买。
        #: PF/LT 调用方保持缺省 True（行为逐字段不变）。
        self._require_external_confirm_gate = bool(require_external_confirm_gate)
        self._fees = (*sandbox_fee_bps(), sandbox_min_commission())
        self._lock = threading.RLock()
        self._reservations: dict[str, set[str]] = {}
        self._aliases: dict[str, str] = {}
        self._fill_cursors: dict[str, int] = {}
        self._epg_orders: dict[str, tuple[str, str]] = {}
        self._pending_fills: dict[tuple[str, str], Any] = {}
        self._fill_plan: list[tuple[Any, int]] = []
        self._plan_cursor = 0
        self._terminals: set[str] = set()
        self._last_fill_times: dict[tuple[str, str], tuple[int, int]] = {}
        self._draining = False
        self._failed = False
        journal_binding.add_order_observer(self.observe_order)

    @property
    def clean(self) -> bool:
        return (
            not self._failed
            and not self._draining
            and not self._pending_fills
            and not self._fill_plan
            and not self._terminals
            and bool(self.journal_binding.clean)
        )

    @property
    def failed(self) -> bool:
        return self._failed or bool(self.journal_binding.failed)

    def poll(self, limit: int = 100) -> dict[str, Any]:
        result = self.journal_binding.poll(limit=limit)
        self._drain_observed()
        return {**result, "clean": self.clean, "guard_failed": self._failed}

    def flush(self, limit: int = 100, max_rounds: int = 100) -> dict[str, Any]:
        result = self.journal_binding.flush(limit=limit, max_rounds=max_rounds)
        self._drain_observed()
        return {**result, "clean": self.clean, "guard_failed": self._failed}

    def _fields(self, order: Any) -> tuple[str, str, int, float]:
        quantity = order.quantity.as_decimal()
        if not quantity.is_finite() or quantity <= 0 or quantity != quantity.to_integral_value():
            raise ValueError("paper A股数量必须为正整数股")
        side = order.side.name
        price_obj = getattr(order, "price", None)
        if price_obj is None:
            quote = self.cache.quote(order.instrument_id)
            if quote is None:
                raise ValueError("paper 市价单缺少原生报价")
            price_obj = quote.ask_price if side == "BUY" else quote.bid_price
        price = float(price_obj.as_decimal())
        if not math.isfinite(price) or price <= 0:
            raise ValueError("paper 价格必须有限且大于零")
        return str(order.instrument_id), side, int(quantity), price

    def _check(self, order: Any) -> tuple[bool, str]:
        from my_trader_pkg.adapters.common.order_validators import (
            validate_daily_loss,
            validate_net_exposure,
            validate_position_guard,
        )

        if self.delivery_health is not None:
            try:
                healthy = self.delivery_health()
            except Exception as exc:
                return False, f"PAPER_BUSINESS_DELIVERY_UNAVAILABLE:{type(exc).__name__}"
            if healthy is not True:
                return False, "PAPER_BUSINESS_DELIVERY_UNAVAILABLE"
        if self._failed or self.journal_binding.failed or not self.clean:
            return False, "PAPER_GUARD_OBSERVATION_FAILED"
        if not self.denier.is_registered():
            raise RuntimeError("paper 原生拒单器未注册")
        if str(order.instrument_id.venue) not in self._declared_venues:
            return False, "PAPER_GUARD_ORDER_OUTSIDE_PARTICIPATION_SCOPE"
        if getattr(order, "exec_algorithm_id", None) is not None:
            return False, "PAPER_GUARD_UNSUPPORTED_EXEC_ALGORITHM"
        # 2026-11-24 用户裁决「只给行情，不放开下单」：运行期补注册合约在 Sandbox
        # 撮合同样不可下单（进程内策略直连 NT，不经策略桥接与柜台出口）。
        from my_trader_pkg.adapters.common.market_only_instruments import is_market_only

        if is_market_only(str(order.instrument_id)):
            return False, "PAPER_GUARD_MARKET_ONLY_INSTRUMENT"
        if order.is_quote_quantity:
            return False, "PAPER_GUARD_UNSUPPORTED_QUOTE_QUANTITY"
        contingency = getattr(order, "contingency_type", None)
        if contingency is not None and contingency.name != "NO_CONTINGENCY":
            return False, "PAPER_GUARD_UNSUPPORTED_CONTINGENCY"
        if self.funds_projector() is not True:
            return False, "PAPER_GUARD_FUNDS_PROJECTION_FAILED"
        ready, reason = self.guards.ensure_funds_ready()
        if not ready:
            return False, reason
        iid, side, qty, price = self._fields(order)
        if side == "SELL":
            allowed, reason = self.guards.engine_position.check_can_sell_t_plus_1(iid, qty)
            if not allowed:
                return False, reason
        checks = (
            validate_position_guard(self.guards.engine_position, iid, side, qty),
            validate_daily_loss(self.guards.daily_loss, iid, side, qty, price),
            validate_net_exposure(self.guards.net_exposure, iid, side, qty, price),
        )
        for allowed, reason in checks:
            if not allowed:
                return False, reason
        if self.confirm_gate is not None:
            return self.confirm_gate.check(iid, side, qty, price)
        if not self._require_external_confirm_gate:
            # 本运行面策略自带确认语义（HFT/MC 入口显式声明），无 PF/LT 外部信号集。
            return True, ""
        from my_trader_pkg.paper_confirm_gate import gate_enabled

        if gate_enabled():
            return False, "PAPER_CONFIRM_GATE_MISSING"
        return True, ""

    def submit(self, orders: list[Any], original: Any, *args: Any, **kwargs: Any) -> Any:
        """整批校验及预留后才能调用原生提交；异常拒单也走原生事件。"""
        if not orders:
            raise ValueError("paper 拒绝空订单批")
        with self._lock:
            self.flush()
            keys = [str(order.client_order_id) for order in orders]
            if len(set(keys)) != len(keys) or any(
                self.cache.order(order.client_order_id) is not None for order in orders
            ):
                raise ValueError("paper 拒绝重复订单标识")
            # A股 paper BUY 是风险增量；卖空仍由原 EPG 拒绝。
            # 原 NEG/DLG 没有在途/批量预算投影 API，不能另抄公式或建风险账本。
            # 因此仅串行增量单；SELL 仍走原子可卖预留，保持退出路径。
            increasing = any(order.side.name == "BUY" for order in orders)
            unavailable = ""
            if increasing and len(orders) > 1:
                unavailable = "PAPER_GUARD_BATCH_RISK_PROJECTION_UNAVAILABLE"
            elif increasing and any(side == "BUY" for _, side in self._epg_orders.values()):
                unavailable = "PAPER_GUARD_RISK_INCREMENT_INFLIGHT"
            if unavailable:
                for order in orders:
                    self.denier.deny_order(order, unavailable)
                self.flush()
                return None
            reason = ""
            reserved = False
            try:
                for order in orders:
                    allowed, reason = self._check(order)
                    if not allowed:
                        break
                else:
                    key = keys[0]
                    allowed, reason = self.caps.reserve_batch(
                        [self._fields(o) for o in orders], key
                    )
                    if allowed:
                        self._reservations[key] = set(keys)
                        self._aliases.update(dict.fromkeys(keys, key))
                        for order in orders:
                            iid, side, qty, _ = self._fields(order)
                            reserve = (
                                self.guards.engine_position.check_can_open_and_reserve
                                if side == "BUY"
                                else self.guards.engine_position.check_can_sell_and_reserve
                            )
                            allowed, reason = reserve(
                                iid,
                                side,
                                qty,
                                order_id=str(order.client_order_id),
                                account_id=self.account_id,
                            )
                            if not allowed:
                                self._release(key)
                                break
                            self._epg_orders[str(order.client_order_id)] = (iid, side)
                        else:
                            reserved = True
            except Exception as exc:
                if keys[0] in self._reservations:
                    self._release(keys[0])
                reason = f"PAPER_GUARD_CHECK_FAILED:{type(exc).__name__}:{exc}"
            if reserved:
                try:
                    result = original(*args, **kwargs)
                except BaseException:
                    # 提交可能已经进入原生缓存/路由；异常不能当作未发送并提前释放。
                    self._failed = True
                    for order in orders:
                        if self.cache.order(order.client_order_id) is None:
                            self.denier.deny_order(order, "PAPER_NATIVE_SUBMIT_FAILED")
                    self.flush()
                    raise
                self.flush()
                return result
            for order in orders:
                self.denier.deny_order(order, reason or "PAPER_GUARD_REJECTED")
            self.flush()
            return None

    def _release(self, key: str) -> None:
        self.caps.release_reservation(key)
        for child in set(self._reservations.get(key, set())):
            self._release_engine(child)
            self._aliases.pop(child, None)
        self._reservations.pop(key, None)

    def _release_engine(self, key: str) -> None:
        reservation = self._epg_orders.get(key)
        if reservation is not None:
            self.guards.engine_position.release(reservation[0], key)
            self._epg_orders.pop(key, None)

    def observe_order(self, order: Any) -> None:
        """只收集 journal 已持久化的事实；完整窗口归并后才投递及释放。"""
        from nautilus_trader.model import OrderFilled
        from my_trader_pkg.common.paper_sandbox import is_reconciliation_fill
        from my_trader_pkg.common.tz_utils import CN_TZ

        with self._lock:
            key = str(order.client_order_id)
            events = order.events()
            cursor = self._fill_cursors.get(key, 0)
            if cursor > len(events):
                self._failed = True
                raise RuntimeError("paper 守卫成交事件发生回退")
            while cursor < len(events):
                event = events[cursor]
                if isinstance(event, OrderFilled) and not is_reconciliation_fill(event, self.cache):
                    if (
                        dt.datetime.fromtimestamp(int(event.ts_event) / 1_000_000_000, CN_TZ).date()
                        != self.journal_binding.trade_date
                    ):
                        # journal 同样只消费本业务日；恢复旧缓存不能重记今日买入。
                        cursor += 1
                        self._fill_cursors[key] = cursor
                        continue
                    identity = (str(event.account_id), str(event.trade_id))
                    if identity in self._pending_fills:
                        raise RuntimeError("paper 重复成交身份，拒绝猜测覆盖")
                    self._pending_fills[identity] = event
                cursor += 1
                self._fill_cursors[key] = cursor
            if order.is_closed:
                self._terminals.add(key)
            elif key in self._epg_orders and order.status.name in {"ACCEPTED", "PARTIALLY_FILLED"}:
                self.guards.engine_position.mark_order_active(self._epg_orders[key][0], key)

    def _make_fill_plan(self) -> bool:
        """从完整窗口与最终原生持仓逆投影逐笔净量，不维护另一份持仓账本。"""
        events = sorted(
            self._pending_fills.values(), key=lambda e: (int(e.ts_event), int(e.ts_init))
        )
        groups: dict[tuple[str, str], list[Any]] = {}
        for event in events:
            groups.setdefault((str(event.instrument_id), str(event.account_id)), []).append(event)
        quantities: dict[tuple[str, str], int] = {}
        for group, fills in groups.items():
            reference = fills[0]
            positions = self.cache.positions_open(
                instrument_id=reference.instrument_id, account_id=reference.account_id
            )
            final_qty = sum((Decimal(str(p.signed_qty)) for p in positions), Decimal(0))
            delta = sum((self._signed_fill_quantity(e) for e in fills), Decimal(0))
            if not final_qty.is_finite() or final_qty != final_qty.to_integral_value():
                raise RuntimeError("paper 原生持仓净量非法")
            quantities[group] = int(final_qty - delta)
            previous_in_window: tuple[int, int] | None = None
            previous_order: str | None = None
            historical_last = self._last_fill_times.get(group, (-1, -1))
            for event in fills:
                stamp = (int(event.ts_event), int(event.ts_init))
                # 前窗先后与同单 events() append 序均为原生事实；跨单 tie 无此证据。
                if stamp < historical_last or (
                    previous_in_window is not None
                    and stamp == previous_in_window
                    and str(event.client_order_id) != previous_order
                ):
                    raise RuntimeError("paper 成交顺序有歧义或倒退，拒绝猜测trade_id排序")
                previous_in_window = stamp
                previous_order = str(event.client_order_id)
        if not self.journal_binding.clean:
            return False
        plan = []
        for event in events:
            group = (str(event.instrument_id), str(event.account_id))
            quantities[group] += int(self._signed_fill_quantity(event))
            plan.append((event, quantities[group]))
        self._fill_plan = plan  # 首建即冻结；失败重试不得随新成交重算旧窗口。
        self._plan_cursor = 0
        self._pending_fills.clear()
        return True

    @staticmethod
    def _signed_fill_quantity(event: Any) -> Decimal:
        qty = event.last_qty.as_decimal()
        if not qty.is_finite() or qty <= 0 or qty != qty.to_integral_value():
            raise RuntimeError("paper 成交数量必须为正整数股")
        if event.order_side.name not in {"BUY", "SELL"}:
            raise RuntimeError("paper 成交方向非法")
        return qty if event.order_side.name == "BUY" else -qty

    def _drain_observed(self) -> None:
        from my_trader_pkg.common.paper_sandbox import _sandbox_fill_fee
        from my_trader_pkg.position.position_feed import get_position_feed

        with self._lock:
            if self._draining or not self.journal_binding.clean:
                return
            self._draining = True
            try:
                while self._fill_plan or self._pending_fills:
                    if not self._fill_plan and not self._make_fill_plan():
                        return
                    while self._plan_cursor < len(self._fill_plan):
                        event, net_qty = self._fill_plan[self._plan_cursor]
                        delivered = get_position_feed().emit_trade(
                            instrument_id=str(event.instrument_id),
                            side=event.order_side.name,
                            quantity=int(event.last_qty.as_decimal()),
                            price=event.last_px.as_decimal(),
                            commission=_sandbox_fill_fee(
                                event.last_qty.as_decimal() * event.last_px.as_decimal(),
                                event.order_side.name == "SELL",
                                self._fees,
                            ),
                            trade_id=str(event.trade_id),
                            order_id=str(event.client_order_id),
                            strategy_id=str(event.strategy_id),
                            timestamp_ns=int(event.ts_event),
                            account_id=self.account_id,
                            delivery_key=f"paper-native:{event.account_id}:{event.trade_id}",
                            position_quantity=net_qty,
                        )
                        # 旧版 PositionFeed 回调约定无返回值；显式 False 才表示投递失败，
                        # 保留该兼容语义，同时不吞掉真实失败结果。
                        if delivered is False:
                            raise RuntimeError("paper 成交未完整投递原守卫")
                        self._last_fill_times[(str(event.instrument_id), str(event.account_id))] = (
                            int(event.ts_event),
                            int(event.ts_init),
                        )
                        self._plan_cursor += 1
                    self._fill_plan = []
                    self._plan_cursor = 0
                for key in set(self._terminals):
                    self._release_engine(key)
                    parent = self._aliases.get(key)
                    if parent is not None:
                        self._reservations[parent].discard(key)
                        self._aliases.pop(key, None)
                        if not self._reservations[parent]:
                            self._release(parent)
                    self._terminals.discard(key)
            except BaseException:
                self._failed = True
                raise
            finally:
                self._draining = False

    def install(self, strategies: list[Any]) -> None:
        for strategy in strategies:
            if getattr(strategy, "paper_native_guard_binding", None) is not None:
                raise ValueError("paper 策略已绑定提交守卫，拒绝重复装配")
            original = strategy.submit_order
            original_list = strategy.submit_order_list

            def submit_one(
                this: Any, order: Any, *args: Any, _original: Any = original, **kwargs: Any
            ) -> Any:
                return self.submit([order], _original, order, *args, **kwargs)

            def submit_list(
                this: Any,
                order_list: Any,
                *args: Any,
                _original: Any = original_list,
                **kwargs: Any,
            ) -> Any:
                # rc7 OrderFactory.bracket 返回原生 list，已无旧 OrderList.orders 契约。
                if not isinstance(order_list, list):
                    raise TypeError("rc7 submit_order_list 必须传原生订单 list")
                return self.submit(order_list, _original, order_list, *args, **kwargs)

            def reject_modify(this: Any, *args: Any, **kwargs: Any) -> None:
                raise RuntimeError("PAPER_GUARD_UNSUPPORTED_ORDER_MODIFICATION")

            def close_position(
                this: Any,
                position: Any,
                client_id: Any = None,
                tags: Any = None,
                time_in_force: Any = None,
                reduce_only: Any = None,
                quote_quantity: Any = None,
                params: Any = None,
            ) -> Any:
                return self.close_position(
                    this,
                    position,
                    client_id=client_id,
                    tags=tags,
                    time_in_force=time_in_force,
                    reduce_only=reduce_only,
                    quote_quantity=quote_quantity,
                    params=params,
                )

            def close_all_positions(
                this: Any,
                instrument_id: Any,
                position_side: Any = None,
                client_id: Any = None,
                tags: Any = None,
                time_in_force: Any = None,
                reduce_only: Any = None,
                quote_quantity: Any = None,
                params: Any = None,
            ) -> None:
                positions = self.cache.positions_open(
                    instrument_id=instrument_id, strategy_id=this.strategy_id, side=position_side
                )
                for position in positions:
                    self.close_position(
                        this,
                        position,
                        client_id=client_id,
                        tags=tags,
                        time_in_force=time_in_force,
                        reduce_only=reduce_only,
                        quote_quantity=quote_quantity,
                        params=params,
                    )

            def reject_market_exit(this: Any, *args: Any, **kwargs: Any) -> None:
                raise RuntimeError("PAPER_GUARD_UNSUPPORTED_NATIVE_MARKET_EXIT")

            strategy.submit_order = types.MethodType(submit_one, strategy)
            strategy.submit_order_list = types.MethodType(submit_list, strategy)
            strategy.modify_order = types.MethodType(reject_modify, strategy)
            strategy.modify_orders = types.MethodType(reject_modify, strategy)
            strategy.close_position = types.MethodType(close_position, strategy)
            strategy.close_all_positions = types.MethodType(close_all_positions, strategy)
            strategy.market_exit = types.MethodType(reject_market_exit, strategy)
            strategy.paper_native_guard_binding = self

    def close_position(
        self,
        strategy: Any,
        position: Any,
        *,
        client_id: Any = None,
        tags: Any = None,
        time_in_force: Any = None,
        reduce_only: Any = None,
        quote_quantity: Any = None,
        params: Any = None,
    ) -> Any:
        """仅投影原生平仓请求参数，末端改走受控提交，不实现撮合或OMS。

        官方 v2.0.0rc7 crates/trading/src/strategy/mod.rs:1041-1149 的公开
        close_* 无 pretrade hook，两算法字段固定 None，params 不能改变路由。
        原生 close 绕过 Python submit，故保持原 OrderFactory/Position/Quantity，
        仅把最终提交交回统一边界；不改 reduce_only 缺省与 position_id 语义。
        """
        from nautilus_trader.model import OrderSide, PositionSide

        if position.is_closed or position.side == PositionSide.FLAT:
            return None
        side = OrderSide.SELL if position.side == PositionSide.LONG else OrderSide.BUY
        order = strategy.order_factory.market(
            instrument_id=position.instrument_id,
            order_side=side,
            quantity=position.quantity,
            time_in_force=time_in_force,
            reduce_only=True if reduce_only is None else reduce_only,
            quote_quantity=quote_quantity,
            tags=tags,
        )
        return strategy.submit_order(
            order, position_id=position.id, client_id=client_id, params=params
        )


def build_paper_guard_binding(
    *,
    strategies: list[Any],
    cache: Any,
    portfolio: Any,
    caps: Any,
    confirm_gate: Any,
    risk_config: Any,
    journal_binding: Any,
    account_id: str,
    funds_projector: Any,
    delivery_health: Any = None,
    require_external_confirm_gate: bool = True,
) -> PaperGuardBinding:
    """复用引擎唯一守卫构造器；调用者必须在运行前注册返回的 denier。

    ``require_external_confirm_gate=False`` 只给「策略自带确认语义、没有 PF/LT
    外部信号集」的 HFT/MC paper 运行面使用；PF/LT 保持缺省 True，拒买口径不变。
    """
    from nautilus_trader.trading import ExecutionAlgorithm, ExecutionAlgorithmConfig
    from my_trader_pkg.engine.engine_assembly import wire_multi_account_guards
    from my_trader_pkg.market.market_data_view import get_market_data_view

    if not account_id or journal_binding.cache is not cache:
        raise ValueError("paper 守卫账户或缓存身份不一致")
    if not callable(getattr(caps, "reserve_batch", None)) or not callable(
        getattr(caps, "release_reservation", None)
    ):
        raise TypeError("paper position_cap 必须支持原子预留和释放")
    attachment = _GuardAttachment()
    get_market_data_view().set_cache(cache)
    wire_multi_account_guards(
        types.SimpleNamespace(cache=cache, portfolio=portfolio),
        {account_id: attachment},
        risk_config,
        attachment,
        attachment,
        None,
    )
    denier = ExecutionAlgorithm(ExecutionAlgorithmConfig(exec_algorithm_id="PAPERGUARD"))
    binding = PaperGuardBinding(
        cache=cache,
        caps=caps,
        confirm_gate=confirm_gate,
        journal_binding=journal_binding,
        account_id=account_id,
        guards=attachment,
        denier=denier,
        funds_projector=funds_projector,
        delivery_health=delivery_health,
        require_external_confirm_gate=require_external_confirm_gate,
    )
    binding.install(strategies)
    return binding


def wire_sandbox_fill_feed(client: Any, *args: Any, **kwargs: Any) -> None:
    if args or kwargs:
        from my_trader_pkg.common.paper_sandbox import _wire_sandbox_fill_feed_impl

        return _wire_sandbox_fill_feed_impl(client, *args, **kwargs)
    # rc7 的 Python ``MessageBus.subscribe`` 只注册 Any 路由；原生
    # ``OrderFilled`` 走 typed router，不能靠 ``events.order.*`` 或精确主题
    # 静默接收。默认兼容入口若继续假装订阅会漏成交，必须 fail-closed，生产
    # paper 请使用 ``PaperGuardBinding.poll`` 或显式 delivery（上面的参数形态）。
    raise RuntimeError(
        "rc7 typed OrderFilled 不经 Python MessageBus Any 路由；"
        "请使用 PaperGuardBinding.poll 或显式 delivery 接线"
    )


def install_position_cap_on_submit(client: Any, gate: Any, *, delivery: Any = None) -> None:
    from my_trader_pkg.common.paper_sandbox import _install_position_cap_on_submit_impl

    if delivery is None:
        delivery = client.msgbus if hasattr(client, "msgbus") else None
        if delivery is None and hasattr(client, "_msgbus"):
            delivery = client._msgbus
    return _install_position_cap_on_submit_impl(client, gate, delivery=delivery)


def install_sandbox_algo_adapter(
    client: Any, *, submit_order: Any = None, submit_command: Any = None
) -> None:
    submit_order = submit_order or submit_command or getattr(client, "submit_order", None)
    if getattr(client, "sandbox_algo_adapter_installed", False):
        return
    if callable(getattr(client, "submit_limit_order", None)):
        client.sandbox_algo_adapter_installed = True
        return

    async def _submit_limit_order(
        symbol: str,
        side: str,
        quantity: int,
        price: float,
    ) -> dict[str, Any]:
        try:
            import time
            from nautilus_trader.core import UUID4
            from nautilus_trader.live import SubmitOrder
            from nautilus_trader.model import (
                ClientOrderId,
                InstrumentId,
                LimitOrder,
                OrderSide,
                Price,
                Quantity,
                StrategyId,
                TimeInForce,
            )

            qty_int = int(quantity)
            px = float(price)
            if qty_int <= 0 or not math.isfinite(px) or px <= 0:
                return {
                    "success": False,
                    "client_order_id": None,
                    "error": "Sandbox 算法子单数量或限价无效",
                }
            trader_id = getattr(client, "trader_id", None)
            if trader_id is None:
                raise RuntimeError("Sandbox execution client 缺少 trader_id")
            if not callable(submit_order):
                raise RuntimeError("Sandbox 算法子单缺少已注册 Strategy 的提交回调")
            strategy_id = StrategyId("ALGO-SANDBOX")
            client_order_id = ClientOrderId(f"ALGO-{UUID4()}")
            ts_init = time.time_ns()
            order = LimitOrder(
                trader_id=trader_id,
                strategy_id=strategy_id,
                instrument_id=InstrumentId.from_str(str(symbol)),
                client_order_id=client_order_id,
                order_side=OrderSide.BUY if str(side).upper() == "BUY" else OrderSide.SELL,
                quantity=Quantity.from_int(qty_int),
                price=Price.from_str(str(px)),
                time_in_force=TimeInForce.GTC,
                post_only=False,
                reduce_only=False,
                quote_quantity=False,
                init_id=UUID4(),
                ts_init=ts_init,
            )
            from my_trader_pkg.common.nt_order_submission import submit_order_async

            command_id = UUID4()
            command_type: Any = SubmitOrder
            try:
                command: Any = command_type(
                    trader_id=trader_id,
                    strategy_id=strategy_id,
                    order=order,
                    position_id=None,
                    client_id=getattr(client, "id", None),
                    command_id=command_id,
                    ts_init=ts_init,
                )
            except TypeError:
                command = types.SimpleNamespace(
                    trader_id=trader_id,
                    strategy_id=strategy_id,
                    order=order,
                    position_id=None,
                    client_id=getattr(client, "id", None),
                    command_id=command_id,
                    ts_init=ts_init,
                )
            await submit_order_async(submit_order, command)
            return {"success": True, "client_order_id": str(client_order_id)}
        except Exception as exc:
            logger.warning("Sandbox 算法子单经 rc7 订单对象通道失败: %s", exc)
            return {"success": False, "client_order_id": None, "error": str(exc)}

    client.submit_limit_order = _submit_limit_order
    client.sandbox_algo_adapter_installed = True
