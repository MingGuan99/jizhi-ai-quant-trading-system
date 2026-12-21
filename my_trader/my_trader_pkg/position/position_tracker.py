"""FIFO 持仓成本 + 已实现 PnL 共享算法 + 统一持仓成本账本.

``daily_loss_guard`` 与 ``risk_manager`` 之前各自实现了一份"BUY 入队 / SELL FIFO
匹配 / commission 按比例分摊 / mark-to-market"逻辑，重复且容易在 commission
分摊基数、剩余量警告、负价校验等细节上漂移.本模块以**纯函数 + dict 由调用方
持有**的形态把这套算法抽出来：

- ``costs`` 始终是 ``dict[instrument_id, deque[(Decimal price, int qty)]]``
  的引用，由调用方（DailyLossGuard）拥有，函数只在原 dict
  上做 in-place 修改；既不引入新对象拥有权，也保持单测里 ``guard._position_costs``
  直接断言/赋值的契约不破.
- 已实现 PnL 不在本模块持有：调用方接收 ``record_sell`` 返回的增量，自行加到
  ``self._realized_pnl`` / ``self._daily_pnl`` 上——两边的字段名/语义略有差异，
  保留各自字段比强行统一更安全.
- 线程同步由调用方负责（DailyLossGuard 使用 ``threading.Lock``），本模块不申请锁.

P3 统一持仓成本 —— PositionCostLedger（2026-05）
---------------------------------------------------
``PositionCostLedger`` 是线程安全的 FIFO 持仓成本账本，统一 ``long`` /
``short`` 两本账，所有读写通过 ``ledger.lock`` 串行化.

账本归属（§11 D2 R1 修复，2026-06-07）
  曾经 DailyLossGuard 与 NetExposureGuard **共用** ``get_position_cost_ledger()``
  全局单例。但两守卫都订阅同一 ``PositionFeed`` 且都在 ``on_trade`` 内对账本
  ``record_buy`` / ``record_sell`` —— 一笔成交被记两遍(BUY 1000 → ``long``
  队列 2000),致 MTM 浮盈浮亏翻倍(放大浮盈掩盖真实亏损=安全洞)、多价位 FIFO
  被各消费一遍致已实现盈亏失真。

  两守卫账本模型本就不同(DailyLoss 仅多头、NEG 多空状态机 #439),已实现盈亏
  须各自消费 FIFO 才能算出,无法共享单写。故修复后:

  - **全局单例**(``get_position_cost_ledger()``)= **NetExposureGuard 单一写入方**;
  - **DailyLossGuard 持有私有实例**(见 ``daily_loss_guard.py`` ``__init__``),
    自己单一写入,与全局互不串扰。

  即"每本账各有唯一写入方",而非旧的"两守卫各写同一本"。

2026-05-07 D-06 收敛: 新增 ``reconcile_with_position_store()`` 方法,
将本账本的 FIFO 队列净持仓量与全局 ``PositionStore`` 权威缓存对账,
发现不一致时以 PositionStore 为准并告警.

环境变量：无.
"""

from __future__ import annotations

import logging
import math
import threading
from collections import deque
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from my_trader_pkg.reconciliation.reconciliation_tolerances import QTY_TOL_SHARES

logger = logging.getLogger(__name__)

CostQueue = "deque[tuple[Decimal, int]]"
CostsDict = "dict[str, deque[tuple[Decimal, int]]]"


def _require_finite_positive_price(price: Decimal, *, fn: str, instrument_id: str) -> None:
    """拒 NaN/Inf/非正价，避免 FIFO 与 PnL 被非有限值污染."""
    if not price.is_finite() or price <= 0:
        raise ValueError(f"{fn}: price must be finite and > 0, got {price} for {instrument_id}")


def record_buy(costs: dict, instrument_id: str, price: Decimal, qty: int) -> None:
    """记录一笔 BUY 成本到 FIFO 队列尾部."""
    _require_finite_positive_price(price, fn="record_buy", instrument_id=instrument_id)
    if qty <= 0:
        raise ValueError(f"record_buy: qty must be > 0, got {qty} for {instrument_id}")
    costs.setdefault(instrument_id, deque()).append((price, qty))


def record_sell(
    costs: dict,
    instrument_id: str,
    sell_price: Decimal,
    sell_qty: int,
    commission: Decimal = Decimal(0),
    commission_base_qty: int | None = None,
) -> tuple[Decimal, int]:
    """SELL 按 FIFO 出队匹配，返回 ``(本笔 PnL 增量, 未匹配剩余量)``.

    Parameters
    ----------
    commission_base_qty : int | None
        commission 按比例分摊的基数（默认 = ``sell_qty``）.当一笔 OrderFilled 事件
        把若干分笔成交合并发回时，``last_qty`` 是分笔量而 commission 是整笔量，
        调用方需要传整笔量作为分摊基数；否则按 ``sell_qty`` 自洽分摊.
    """
    if not sell_price.is_finite():
        raise ValueError(
            f"record_sell: sell_price must be finite, got {sell_price} for {instrument_id}"
        )
    realized_delta = Decimal(0)
    remaining = sell_qty
    cost_queue = costs.get(instrument_id)
    if cost_queue is None:
        return realized_delta, remaining
    base_qty = commission_base_qty if commission_base_qty is not None else sell_qty
    while remaining > 0 and cost_queue:
        buy_price, buy_qty = cost_queue[0]
        matched_qty = min(remaining, buy_qty)
        gross = (sell_price - buy_price) * Decimal(str(matched_qty))
        if base_qty > 0 and commission != 0:
            commission_share = commission * Decimal(str(matched_qty)) / Decimal(str(base_qty))
        else:
            commission_share = Decimal(0)
        realized_delta += gross - commission_share
        remaining -= matched_qty
        if matched_qty >= buy_qty:
            cost_queue.popleft()
        else:
            cost_queue[0] = (buy_price, buy_qty - matched_qty)
    return realized_delta, remaining


def mtm_single(costs: dict, instrument_id: str, current_price: Decimal) -> Decimal:
    """单标的未实现盈亏：``(current_price - avg_cost) * total_qty``."""
    cost_queue = costs.get(instrument_id)
    if not cost_queue:
        return Decimal(0)
    total_qty = sum(qty for _, qty in cost_queue)
    if total_qty == 0:
        return Decimal(0)
    total_cost: Decimal = sum(
        (price * Decimal(str(qty)) for price, qty in cost_queue),
        Decimal(0),
    )
    avg_cost = total_cost / Decimal(str(total_qty))
    unrealized: Decimal = (current_price - avg_cost) * Decimal(str(total_qty))
    return unrealized


def mtm_all(costs: dict, prices: Mapping[str, Decimal]) -> Decimal:
    """所有持仓的未实现盈亏合计；``prices`` 缺标的则该标的贡献 0."""
    if not prices or not costs:
        return Decimal(0)
    total = Decimal(0)
    for inst_id in costs:
        current_price = prices.get(inst_id)
        # D-003 / R8Z-01: 跳过缺失、非有限或 <=0 的价格 —— NaN/Inf 无法被
        # 普通 `<=0` 拦下（NaN 比较恒 False，+inf 比较为 False），放行会把
        # NaN/Infinity 传染到 total。与"缺标的贡献 0"语义一致。
        if current_price is None or not current_price.is_finite() or current_price <= 0:
            continue
        total += mtm_single(costs, inst_id, current_price)
    return total


def serialize_costs(costs: dict) -> dict[str, list[tuple[str, int]]]:
    """``{symbol: [(price_str, qty_int), ...]}``，可直接 JSON 化用于持久化."""
    return {sym: [(str(p), int(q)) for p, q in queue] for sym, queue in costs.items()}


def restore_costs_into(target: dict[str, Any], payload: Mapping[str, Any]) -> None:
    """从 ``serialize_costs`` 的 payload 反序列化到 ``target``，原子替换.

    先解析到临时 dict，全部验证成功后再原子替换 ``target``.
    解析失败时 ``target`` 保持原样，数据不丢失.
    """
    temp: dict[str, Any] = {}
    for sym, entries in payload.items():
        queue: deque = deque()
        for p, q in entries:
            price = Decimal(str(p))
            qty = int(q)
            if not price.is_finite() or price <= 0 or qty <= 0:
                raise ValueError(f"restore_costs_into 拒绝非法 FIFO: {sym} price={price} qty={qty}")
            queue.append((price, qty))
        temp[sym] = queue
    target.clear()
    target.update(temp)


class PositionCostLedger:
    """线程安全的 FIFO 持仓成本账本.

    所有读写通过 ``lock`` 上下文管理器串行化.

    账本归属(§11 D2 R1 修复, 2026-06-07): 全局单例
    ``get_position_cost_ledger()`` 由 NetExposureGuard **单一写入**;
    DailyLossGuard 另持**私有实例**单独写入. 二者不再共用同一实例
    (旧共用导致一笔成交被两守卫各记一遍, 见模块级 docstring "账本归属").

    Attributes
    ----------
    long : dict[str, deque[tuple[Decimal, int]]]
        多头 FIFO 成本队列.
    short : dict[str, deque[tuple[Decimal, int]]]
        空头 FIFO 成本队列.
    lock : threading.Lock
        保护 long/short 的互斥锁.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.long: dict[str, deque[tuple[Decimal, int]]] = {}
        self.short: dict[str, deque[tuple[Decimal, int]]] = {}

    @property
    def lock(self) -> threading.Lock:
        return self._lock

    def reconcile_with_position_store(self) -> list[str]:
        """将本账本的净持仓量与全局 PositionStore 对账.

        遍历 long + short 的 FIFO 队列,计算每个 instrument 的
        net_qty (long - short),与 ``PositionStore`` 权威缓存对比.
        不一致的标的列表返回,同时写 warning 日志.

        Returns
        -------
        list[str]
            不一致的 instrument_id 列表. 空列表表示完全一致.

        Examples
        --------
        >>> ledger = PositionCostLedger()
        >>> mismatches = ledger.reconcile_with_position_store()
        >>> if mismatches:
        ...     logger.warning(f"对账发现 {len(mismatches)} 个标的不一致")
        """
        from my_trader_pkg.position.position_source_of_truth import get_position_store

        store = get_position_store()
        mismatches: list[str] = []

        with self._lock:
            store_ids: set[str] = set()
            get_all = getattr(store, "get_all", None)
            raw = get_all() if callable(get_all) else None
            if isinstance(raw, Mapping):
                for sid, snap in raw.items():
                    if snap is None:
                        continue
                    net_raw = getattr(snap, "net_quantity", None)
                    if isinstance(net_raw, bool) or not isinstance(net_raw, (int, float, Decimal)):
                        continue
                    if abs(float(net_raw)) > QTY_TOL_SHARES:
                        store_ids.add(str(sid))
            all_ids = set(self.long.keys()) | set(self.short.keys()) | store_ids
            for instrument_id in all_ids:
                long_qty = sum(qty for _, qty in self.long.get(instrument_id, deque()))
                short_qty = sum(qty for _, qty in self.short.get(instrument_id, deque()))
                net_qty = long_qty - short_qty

                store_snap = store.get(instrument_id)
                if store_snap is None:
                    if net_qty != 0:
                        mismatches.append(instrument_id)
                        logger.warning(
                            "仓位对账不一致: %s ledger_net=%d store=N/A",
                            instrument_id,
                            net_qty,
                        )
                # DQ-XTC-032（2026-08-19）: int/float 精确 == 直比改为容差比 ——
                # FIFO 累加的浮点漂移(~1e-9)会假报不一致; 统一用容差权威表
                # 0.5 股(整数股语义下仍「差一股就报」)。
                elif abs(float(store_snap.net_quantity) - float(net_qty)) > QTY_TOL_SHARES:
                    mismatches.append(instrument_id)
                    logger.warning(
                        "仓位对账不一致: %s ledger_net=%d store_net=%g source=%s",
                        instrument_id,
                        net_qty,
                        store_snap.net_quantity,
                        store_snap.source,
                    )
        return mismatches

    def force_sync_from_store(self) -> list[str]:
        """对账模式 — D-01 Phase 3 收敛 (2026-05-09).

        **行为变更**: 旧实现暴力修改 FIFO 队列首 lot 的 qty 字段以匹配
        PositionStore.net_quantity, 但保留首 lot 的成本基准, 这破坏了
        "FIFO 成本队列" 的成本语义 — 修正后的 (cost, qty) 元组的
        cost-per-share 不再反映真实买入成本, 下游 ``get_avg_cost``
        会得出失真值.

        D-01 Phase 3 起本方法**不再修改任何 FIFO 数据**, 仅:

        1. 调用 ``reconcile_with_position_store()`` 列出 ledger ↔ store 不一致的标的
        2. 写 critical 日志告警 (运维需介入: 重启同步 / 人工对账 / 修复柜台 ack 链)

        Returns
        -------
        list[str]
            **不一致的** instrument_id 列表 (语义从 "已修正" 改为 "已检出差异").
            调用方需自行决定是否触发上层补救 (重启 / 告警 / 暂停下单).

        Notes
        -----
        - 若需要重置账本到 PositionStore 一致状态, 必须显式调用
          ``ledger.long.clear() / ledger.short.clear()`` + 重新从 store
          快照回放, 而非由本方法隐式覆盖.
        - daily_loss_guard / 风控 hot-path 应继续每 5s 调用本方法, 但
          只把返回值视为 metric/告警信号, 不再依赖其"修正"副作用.
        """
        mismatches = self.reconcile_with_position_store()
        if mismatches:
            logger.critical(
                "[D-01 P3] PositionCostLedger ↔ PositionStore 不一致 %d 个标的: %s "
                "— 已不再自动修正 FIFO 队列 (避免破坏成本语义), 请运维介入对账.",
                len(mismatches),
                mismatches,
            )
        return mismatches


from my_trader_pkg.common.singleton import threadsafe_lazy_with_shutdown

_get_ledger_impl, _reset_ledger_impl = threadsafe_lazy_with_shutdown(PositionCostLedger)
get_position_cost_ledger = _get_ledger_impl


def reset_position_cost_ledger() -> None:
    _reset_ledger_impl()


def force_sync_from_store() -> list[str]:
    """模块级便捷入口: 强制 PositionCostLedger 与 PositionStore 对齐."""
    return get_position_cost_ledger().force_sync_from_store()


def get_avg_cost(instrument_id: str) -> float:
    """从 PositionStore 取持仓平均成本(engine 从 order events 投影的真值源).

    pos-1 修复 (audit/opus48-20260615): 删除原"柜台 fund_query 为 primary"分支 ——
    它 ``from adapters.common.fund_query import get_fund_query_client`` 引用的符号在
    fund_query 中**不存在**(只有 ``get_fund_query_provider``),且方法名 ``query_positions``
    也错(应为 ``query_position_list``、返回 ``HuaxinFundPosition`` 对象而非 dict)。该分支自始
    至终因 ImportError 被静默吞、**从未运行**(``# type: ignore[attr-defined]`` 还掩盖了
    mypy 报错)。激活它需在 NAV 周期循环内做同步柜台 RPC(见 pos-3 事件循环阻塞风险),
    故以**删除死代码 + 改正文档**为安全修法 —— PositionStore 本就是该函数实际唯一生效
    的来源。
    """
    logger = logging.getLogger(__name__)

    store_px: float = 0.0
    try:
        from my_trader_pkg.position.position_source_of_truth import get_position_store

        store = get_position_store()
        snap = store.get(instrument_id) if store is not None else None
        if snap is not None and snap.avg_price > 0:
            store_px = float(snap.avg_price)
    except ImportError:
        logger.debug("position_source_of_truth 不可用")
    except Exception:
        logger.warning("PositionStore 查询 %s 平均成本异常", instrument_id, exc_info=True)

    if store_px > 0:
        return store_px

    logger.debug("无法获取 %s 的平均成本，返回 0.0", instrument_id)
    return 0.0


__all__ = [
    "PositionCostLedger",
    "adjust_for_corporate_action",
    "force_sync_from_store",
    "get_avg_cost",
    "get_position_cost_ledger",
    "mtm_all",
    "mtm_single",
    "record_buy",
    "record_sell",
    "reset_position_cost_ledger",
    "restore_costs_into",
    "serialize_costs",
]


def adjust_for_corporate_action(
    costs: dict,
    instrument_id: str,
    action_type: str,
    ratio: float = 1.0,
    dividend_per_share: float = 0.0,
    new_shares: int = 0,
    issue_price: float = 0.0,
) -> Decimal:
    """调整持仓成本以适应公司行为（分红送股/转增/配股/转股）.

    Parameters
    ----------
    costs : dict
        持仓成本 dict（会被原地修改）.
    instrument_id : str
        标的代码.
    action_type : str
        "split"     - 送股/转增：ratio 为每 1 股分拆后的总股数（如 10送10 → ratio=2.0）
        "dividend"  - 现金分红：dividend_per_share 为每股现金金额
        "rights"    - 配股：new_shares 为配股获得的新股数量，issue_price 为配股价
        "convert"   - 可转债转股：ratio 为每张转债可转股数（= 面值/转股价）

    Returns
    -------
    Decimal
        分红/配股对应的现金影响（正值=收入，负值=支出），供调用方计入 PnL.
    """
    cost_queue = costs.get(instrument_id)
    if not cost_queue:
        return Decimal(0)

    cash_impact = Decimal(0)

    if action_type == "split":
        if not math.isfinite(ratio) or ratio <= 0:
            return Decimal(0)
        total_qty_before = sum(qty for _, qty in cost_queue)
        for i in range(len(cost_queue)):
            price, qty = cost_queue[i]
            cost_queue[i] = (
                price / Decimal(str(ratio)),
                int(qty * Decimal(str(ratio))),
            )
        total_qty_after = sum(qty for _, qty in cost_queue)
        diff = int(total_qty_before * Decimal(str(ratio))) - total_qty_after
        if diff > 0 and cost_queue:
            cost_queue[-1] = (cost_queue[-1][0], cost_queue[-1][1] + diff)
    elif action_type == "dividend":
        dps = Decimal(str(dividend_per_share))
        total_qty = sum(qty for _, qty in cost_queue)
        cash_impact = Decimal(str(total_qty)) * dps
        for i in range(len(cost_queue)):
            price, qty = cost_queue[i]
            new_price = price - dps
            if new_price < 0:
                new_price = Decimal("0.001")
            cost_queue[i] = (new_price, qty)
    elif action_type == "rights":
        if new_shares > 0 and issue_price > 0:
            cost_queue.append((Decimal(str(issue_price)), new_shares))
            cash_impact = -Decimal(str(new_shares)) * Decimal(str(issue_price))
    elif action_type == "convert":
        # 可转债转股：1 张债转为 ratio 股，每股成本 = 债券原价 / ratio.
        # 旧实现仅放大数量、保留原价，导致每股成本被高估 ratio 倍，
        # 进而虚增未实现亏损、可能错误触发 DailyLossGuard 硬限制.
        # J3-07 (J3 初筛 2026-09-22): 数量换算对齐本函数 split 路径口径 ——
        # Decimal 精确乘法 + int() 截断 + 尾差补偿到最后一手，废弃
        # ``round(qty * float(ratio))`` (half-even，.5 边界可比交易所整股
        # 规则多/少 1 股，且 float 乘法本身有精度漂移)。isfinite 守卫亦对齐
        # split 路径（NaN ratio 修前会在 round() 处抛 ValueError）。
        if not math.isfinite(ratio) or ratio <= 0:
            return cash_impact
        ratio_dec = Decimal(str(ratio))
        kept_qty_before = sum(qty for _, qty in cost_queue if qty > 0)
        new_queue: deque[tuple[Decimal, int]] = deque()
        for price, qty in cost_queue:
            if qty <= 0:
                continue
            converted_qty = int(qty * ratio_dec)
            if converted_qty <= 0:
                continue
            new_price = price / ratio_dec
            new_queue.append((new_price, converted_qty))
        # 尾差补偿（同 split 路径 L422-425）: 逐手截断的累计残差并入最后一手，
        # 保证转股后总量 == int(转股前总量 × ratio) 精确成立。
        total_after = sum(q for _, q in new_queue)
        diff = int(kept_qty_before * ratio_dec) - total_after
        if diff > 0 and new_queue:
            last_price, last_qty = new_queue[-1]
            new_queue[-1] = (last_price, last_qty + diff)
        cost_queue.clear()
        cost_queue.extend(new_queue)

    return cash_impact
