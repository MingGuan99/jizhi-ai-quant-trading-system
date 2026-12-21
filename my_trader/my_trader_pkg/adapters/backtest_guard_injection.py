"""回测业务守卫装配层统一注入器 (H-G1 修复, 2026-08-15).

背景 (xtquant 审核 H 组预审, docs/audit-archive/batch-20261025/xtquant_audit_H_group_precheck.md):
``BacktestBusinessGuard`` 原为 opt-in 契约 —— 装配层 (backtest_runner /
_backtest_worker / backtest_api) 只把守卫实例挂到策略的
``_backtest_business_guard`` 属性, 策略必须在 on_bar/on_order_filled/submit_order
**主动调用**守卫方法才生效。全库唯一消费者是 ``strategies/_ema_cross_base.py``
(仅 my_ema_cross 继承), 31 个注册策略中 30 个的涨跌停/T+1 业务约束全部裸奔:
T+0 系回测可当日回转 (高估资金利用率)、涨停板买入照常全额撮合 (高估入场)。

修复方式: 装配层在挂属性之外, 对**未自喂守卫**的策略实例包装三个 NT 生命周期
方法 (实例属性遮蔽, 分发链 actor.pyx ``handle_bar → self.on_bar(bar)`` 走通用
属性查找), 使策略零改动即被守卫覆盖:

- ``on_bar`` 前插 ``guard.update_bar`` (封板判定依据);
- ``on_order_filled`` 前插 ``guard.on_order_filled`` (T+1 当日买入累加);
- ``submit_order`` / ``submit_order_list`` 前插 ``guard.check_submit``
  (拒单则不提交, 含 H-B2 在途卖单扣减 —— 对齐实盘 engine_position_guard 口径)。

自喂策略 (``EMACrossBase`` 族, 类属性 ``_backtest_guard_self_fed = True``) 不重复
包装 —— 其覆写的 on_order_filled 已喂成交回报, 再包装会双计 today_buy_qty 导致
T+1 拒单过度。

守卫异常一律 graceful (放行/跳过喂入), 与 ``_ema_cross_base`` 既有契约一致;
关闭守卫仍走 ``MT_BACKTEST_BUSINESS_GUARD=0`` (装配层门控, 本模块不重复判断)。

拒单契约 (F-006, 24h 审计 2026-08-16): 守卫拒绝的订单**返回 False** 并
**合成 ``OrderRejected`` 事件**经 ``strategy.handle_event`` 交付 —— 对齐
实盘语义 (柜台拒单回 OrderRejected 事件)。F-005 旧契约「静默丢弃、不得依赖
拒单回调」与 G-TM-01 状态机 (依赖拒单事件收敛 pending) 互撞, 曾致带
instrument_limits 的回测在封板拒单后死锁。事件合成/交付为 best-effort,
任何异常不影响拒单 (只留 warning)。
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

# 自喂标记: 策略类自行消费守卫 (on_bar/on_order_filled/submit_order 覆写),
# 注入器只挂属性不再包装 (防成交回报双喂 → T+1 双计)。
SELF_FED_ATTR = "_backtest_guard_self_fed"


def _feed_guard_bar(guard: Any, bar: Any) -> None:
    """喂最新 bar 给守卫 (封板判定依据); 任何异常跳过 (graceful)."""
    try:
        guard.update_bar(
            str(bar.bar_type.instrument_id),
            bar.high.as_double(),
            bar.low.as_double(),
            bar.close.as_double(),
            int(bar.ts_event),
            volume=bar.volume.as_double(),
        )
    except Exception:  # 守卫异常不得阻断行情处理 (graceful, 对齐 _ema_cross_base)
        logger.warning("业务守卫 update_bar 异常 (注入器), 跳过本根 bar", exc_info=True)


def _feed_guard_fill(guard: Any, event: Any) -> None:
    """喂成交回报给守卫 (T+1 当日买入累加); 任何异常跳过 (graceful)."""
    try:
        guard.on_order_filled(
            str(event.instrument_id),
            event.order_side.name,
            int(event.last_qty),
            int(event.ts_event),
        )
    except Exception:  # 守卫异常不得阻断事件处理 (graceful)
        logger.warning("业务守卫 on_order_filled 异常 (注入器)", exc_info=True)


def _position_total(strategy: Any, instrument_id: Any) -> int:
    """当前总持仓 (股) —— 汇总本标的未平仓位绝对量 (NETTING 下通常单一仓位).

    与 ``_ema_cross_base._business_guard_allow_submit`` 同口径。
    F-004 (审计 2026-08-16): 按 strategy_id 过滤 —— NT 回测引擎内所有策略
    共享同一 Cache, 不过滤会把同标的其他策略的持仓计入本策略 (T+1 可卖量
    虚高假放行)。测试替身无 id 时退化为不过滤 (graceful)。
    """
    total = 0
    sid = getattr(strategy, "id", None)
    for pos in strategy.cache.positions_open(instrument_id=instrument_id, strategy_id=sid):
        total += int(abs(pos.quantity))
    return total


def _pending_sell_qty(strategy: Any, instrument_id: Any) -> int:
    """在途卖单未成交量合计 (H-B2: T+1 可卖量扣减, 对齐实盘 S-001 预扣口径).

    实盘 ``engine_position_guard`` 的 ``sellable = 持仓 - 今日买入 - 在途卖单``
    (在途预扣与 T+1 独立恒生效); 回测从 NT cache 查 open SELL 单的未成交量。
    F-004 (审计 2026-08-16): 按 strategy_id 过滤 —— 同标的多策略 job 下共享
    Cache 会把其他策略的在途卖单计入本策略 (假拒单)。
    """
    from nautilus_trader.model import OrderSide

    pending = 0
    sid = getattr(strategy, "id", None)
    try:
        orders = strategy.cache.orders_open(
            instrument_id=instrument_id, side=OrderSide.SELL, strategy_id=sid
        )
    except TypeError:  # 旧版 cache 无 side 过滤 → 全量取再筛
        orders = [
            o
            for o in strategy.cache.orders_open(instrument_id=instrument_id)
            if o.side == OrderSide.SELL and (sid is None or getattr(o, "strategy_id", None) == sid)
        ]
    for order in orders:
        pending += max(0, int(order.quantity) - int(order.filled_qty))
    return pending


def _allow_submit(strategy: Any, guard: Any, order: Any) -> tuple[bool, str]:
    """pre-submit 业务校验: 返回 ``(ok, reason)`` (F-006, 2026-08-16).

    拒绝时记 warning 返回 ``(False, reason)`` (订单不提交, 拒因供合成拒单
    事件); 异常一律放行 (graceful), 与 ``_ema_cross_base`` 契约一致。
    """
    try:
        ok, reason = guard.check_submit(
            str(order.instrument_id),
            order.side.name,
            int(order.quantity),
            position_total=_position_total(strategy, order.instrument_id),
            pending_sell_qty=_pending_sell_qty(strategy, order.instrument_id),
        )
    except Exception:  # 守卫异常不得阻断下单链路 (graceful)
        logger.warning("业务守卫 check_submit 异常 (注入器), 放行订单", exc_info=True)
        return True, ""
    if not ok:
        logger.warning(
            "业务守卫拒绝下单 (%s %s): %s",
            order.side.name,
            int(order.quantity),
            reason,
        )
        return False, str(reason or "business_guard_reject")
    return True, ""


def _emit_guard_reject(strategy: Any, order: Any, reason: str) -> None:
    """守卫拒单 → 合成 OrderRejected 经 ``strategy.handle_event`` 交付 (F-006).

    对齐实盘语义 (柜台拒单回 OrderRejected 事件), 使被包装策略零改动即恢复
    事件驱动状态收敛 (如 tick_momentum 的 pending 复位)。best-effort:
    事件合成/交付任何异常只留 warning, 不影响拒单语义。
    """
    try:
        from nautilus_trader.core import UUID4
        from nautilus_trader.model import OrderRejected
        from nautilus_trader.model import AccountId, TraderId

        trader_id = getattr(strategy, "trader_id", None) or TraderId("BACKTEST-000")
        account_id = getattr(order, "account_id", None) or AccountId("SIM-000")
        clock = getattr(strategy, "clock", None)
        try:
            ts = int(clock.timestamp_ns()) if clock is not None else 0
        except Exception:
            ts = 0
        evt = OrderRejected(
            trader_id=trader_id,
            strategy_id=getattr(strategy, "id", None) or order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            account_id=account_id,
            reason=str(reason)[:200],
            event_id=UUID4(),
            ts_event=ts,
            ts_init=ts,
            reconciliation=False,
        )
        handler = getattr(strategy, "handle_event", None)
        if handler is not None:
            handler(evt)
    except Exception:
        logger.warning("业务守卫拒单事件合成/交付失败 (graceful): %s", reason, exc_info=True)


def attach_business_guard(strategy: Any, guard: Any) -> bool:
    """把业务守卫挂到策略实例并包装生命周期方法 (H-G1 装配层统一入口).

    - 恒挂 ``strategy._backtest_business_guard`` (既有 opt-in 契约保持);
    - 自喂策略 (类属性 ``_backtest_guard_self_fed=True``, 如 EMACrossBase 族)
      只挂属性返回 False —— 策略自身的守卫覆写继续生效, 防成交回报双喂;
    - 其余策略包装 on_bar/on_order_filled/submit_order/submit_order_list
      (实例属性遮蔽类方法) 返回 True。

    幂等性: 重复调用会叠加包装层, 装配层应每策略只调一次 (与既有「每策略
    实例化一个守卫」的装配语义一致)。
    """
    strategy._backtest_business_guard = guard
    if getattr(strategy, SELF_FED_ATTR, False):
        return False

    # 逐方法判空: NT Strategy 子类恒有这四个方法, 但测试替身/非标准策略对象
    # 可能缺个别方法 —— 缺哪个跳过哪个, 不因替身不全而 AttributeError
    # (F-002, 盲审 2026-08-15: 无条件读属性曾使 33 个存量替身测试连锁红)。
    orig_on_bar = getattr(strategy, "on_bar", None)
    orig_on_filled = getattr(strategy, "on_order_filled", None)
    orig_submit = getattr(strategy, "submit_order", None)
    orig_submit_list = getattr(strategy, "submit_order_list", None)

    def on_bar(_bar: Any) -> None:
        _feed_guard_bar(guard, _bar)
        if orig_on_bar is not None:
            orig_on_bar(_bar)

    def on_order_filled(event: Any) -> None:
        _feed_guard_fill(guard, event)
        if orig_on_filled is not None:
            orig_on_filled(event)

    def submit_order(
        order: Any,
        position_id: Any = None,
        client_id: Any = None,
        params: Any = None,
    ) -> Any:
        # NT 内部 close_position/close_all_positions 也经 self.submit_order 对象
        # 协议调用, 平仓单同样受守卫约束 (与 _ema_cross_base 覆写同语义)。
        _ok, _reason = _allow_submit(strategy, guard, order)
        if not _ok:
            # F-006: 合成 OrderRejected 事件交付策略 (对齐实盘拒单语义),
            # 返回 False 与「提交成功(None)」可区分, 供策略复位待提交状态.
            _emit_guard_reject(strategy, order, _reason)
            return False
        if orig_submit is None:
            return None
        return orig_submit(order, position_id=position_id, client_id=client_id, params=params)

    def submit_order_list(
        order_list: Any,
        position_id: Any = None,
        client_id: Any = None,
        params: Any = None,
    ) -> Any:
        # bracket 等订单组: 仅校验非 reduce_only 订单 (入场腿); 止损/止盈腿
        # (reduce_only=True) 不单独拦, 避免误杀保护性平仓单 (对齐 _ema_cross_base)。
        for order in order_list.orders:
            if getattr(order, "is_reduce_only", False):
                continue
            _ok, _reason = _allow_submit(strategy, guard, order)
            if not _ok:
                _emit_guard_reject(strategy, order, _reason)
                return False
        if orig_submit_list is None:
            return None
        return orig_submit_list(
            order_list, position_id=position_id, client_id=client_id, params=params
        )

    strategy.on_bar = on_bar
    strategy.on_order_filled = on_order_filled
    strategy.submit_order = submit_order
    strategy.submit_order_list = submit_order_list
    return True


def load_business_guard_cls() -> Any:
    """导入 ``BacktestBusinessGuard`` 类 (三装配点 runner/worker/api 统一入口).

    BT-BE-108 (审计 2026-08-18): 此前同构 try/except 块在三个装配文件各抄一份
    (~8 行 × 3) —— 包内名优先, ImportError 回退顶层名 (兼容历史执行环境与
    测试 sys.modules 替身注入); importlib 动态导入规避 mypy no-redef。
    收敛到本模块单实现, 调用点一行取类。
    """
    import importlib

    try:
        _guard_mod = importlib.import_module("my_trader_pkg.adapters.backtest_business_guard")
    except ImportError:
        # 兼容历史执行环境与测试 sys.modules 顶层替身
        _guard_mod = importlib.import_module("backtest_business_guard")
    return _guard_mod.BacktestBusinessGuard


__all__ = ["SELF_FED_ATTR", "attach_business_guard", "load_business_guard_cls"]
