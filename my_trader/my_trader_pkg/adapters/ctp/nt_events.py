"""CTP 柜台回报 → NautilusTrader 事件转换(M1b 第二增量).

把 :class:`CtpTraderConnection` 经 SPI 收到、已落到 loop 线程的报单/成交回报
(``CtpOrderReport`` / ``CtpTradeReport`` / 录入错误)转成 NT 执行事件
``generate_order_accepted / filled / canceled / rejected``(设计 §6.5)。

**函数式 + 显式传 client**(对齐 huaxin ``execution_reporter`` 的可测形态):所有
函数第一参为 ``client``(``CtpExecutionClient`` 或测试用的轻量假 client),只依赖
client 暴露的少量协议:

- ``client.cache.order(ClientOrderId)`` / ``client.cache.instrument(InstrumentId)``
- ``client.generate_order_accepted / filled / canceled / rejected(...)``
- ``client.clock.timestamp_ns()``、``client._conn``(录入错误反查 CID)
- ``client._ctp_seen_trades``(成交去重 set)、``client._event_dlq``(失败事件 DLQ)
- ``client.base_currency``(可选,缺省 CNY)

**两个华鑫已踩、CTP 必复刻的坑**:

1. **INITIALIZED→FILLED 静默丢失**:CTP/华鑫都不发 ``OrderSubmitted``,NT 订单在收到
   柜台 ACCEPTED 回报前一直停在 ``INITIALIZED``。直接 ``generate_order_filled`` 会触发
   NT 非法转换 ``INITIALIZED→FILLED``,被 ``ExecutionEngine`` 仅 WARN 后静默丢弃
   (不入 DLQ、不重试)→ 成交在 NT 侧丢失、持仓/PnL 失真。故补 fill 前先按 NT 实际
   态补 ``OrderAccepted``(:func:`_ensure_nt_order_accepted`,幂等安全)。
2. **NT 事件发射失败**:``generate_*`` 抛异常时该事件若仅记日志即永久丢失。故统一经
   :func:`_emit_nt_event_safely` 包装,失败 → critical 日志 + 入 DLQ(CTP 私有
   ``CtpEventDLQ``,见 :mod:`adapters.ctp.event_dlq` —— §11 审计 P2-16:刻意**不复用** huaxin
   ``EventDLQ`` 以隔离其 import 副作用;重试 worker :func:`run_ctp_event_dlq_retry_loop`)。

**线程**:本模块函数均在 NT 事件 loop 线程被调用(``CtpTraderConnection._loop`` 已被
``CtpExecutionClient._connect`` 设为本 client 的 NT loop;SPI 经 ``dispatch_to_loop``
投递)——满足 NT「事件只在 loop 线程发射」与审计 P2-1。
"""

from __future__ import annotations

import logging
import math
from typing import Any, cast

from my_trader_pkg.common.clock import clock

from my_trader_pkg.adapters.ctp.constants import CTP_INSERT_ERR_SRC_UNKNOWN
from my_trader_pkg.adapters.ctp.order_mapping import (
    NT_ACTION_ACCEPT,
    NT_ACTION_CANCEL,
    NT_ACTION_REJECT,
    classify_ctp_order_report,
)
from my_trader_pkg.adapters.ctp.types import CtpOrderReport, CtpTradeReport

logger = logging.getLogger(__name__)

try:  # pragma: no cover - 取决于环境是否装 nautilus_trader
    from nautilus_trader.model import LiquiditySide, OrderStatus
    from nautilus_trader.model import ClientOrderId, TradeId, VenueOrderId
    from nautilus_trader.model import Currency, Money, Price, Quantity

    HAS_NAUTILUS = True
except ImportError:  # pragma: no cover - M0 最小环境
    HAS_NAUTILUS = False

# NT TradeId 上限 36 字符(超限直接构造会 Rust panic 进程 abort,见记忆
# nt_identifier_nonascii_aborts_process);CTP TradeID(≤21)+ 交易所(≤6)远小于上限,
# 仅作极端兜底。
_TRADE_ID_MAX = 36

# §11 审计 P2-8:成交去重集 LRU 上限(OrderedDict;对齐 huaxin order_events)。CTP TradeID
# 当日唯一、跨多交易日(client 进程级复用)无需保留,超限淘汰最旧防长跑内存泄漏。
_CTP_SEEN_TRADES_MAX = 20000

# 审计 20260915 P1(多腿录入错误不连坐):cid → 已录入失败 OrderRef 集合的登记表上限
# (配合 emit_order_insert_error;超限丢最旧防长跑泄漏,与 _CTP_SEEN_TRADES_MAX 同哲学)。
_CTP_INSERT_ERROR_REFS_MAX = 10000


# ── 对外:报单回报 → NT 事件 ──────────────────────────────────────
def emit_order_report(client: Any, report: CtpOrderReport) -> None:
    """``OnRtnOrder`` 回报 → ``generate_order_accepted / canceled / rejected``。

    成交本身**不**在此发(由 :func:`emit_trade_report` 经 ``OnRtnTrade`` 驱动)。
    """
    if not HAS_NAUTILUS:
        return
    cid = report.client_order_id
    if not cid:
        logger.warning(
            "[CTP报单] 无法反查 client_order_id(幽灵单)ref=%s sysid=%s status=%s,跳过",
            report.order_ref,
            report.order_sys_id,
            report.order_status,
        )
        return
    order = _lookup_order(client, cid)
    if order is None:
        logger.warning("[CTP报单] NT cache 无此订单 coid=%s(他 session/已清理?),跳过", cid)
        return

    coid = ClientOrderId(cid)
    strategy_id = order.strategy_id
    instrument_id = order.instrument_id
    ts = int(client.clock.timestamp_ns())
    void = VenueOrderId(report.order_sys_id) if report.order_sys_id else None

    action = classify_ctp_order_report(
        report.order_status,
        report.order_submit_status,
        status_msg=report.status_msg,
    )
    if action == NT_ACTION_ACCEPT:
        _ensure_nt_order_accepted(client, order, strategy_id, instrument_id, coid, void, ts)
    elif action == NT_ACTION_CANCEL:
        _emit_canceled(client, order, strategy_id, instrument_id, coid, void, ts)
    elif action == NT_ACTION_REJECT:
        reason = report.status_msg or (
            f"CTP 柜台拒单(status={report.order_status} submit={report.order_submit_status})"
        )
        _emit_rejected(client, order, strategy_id, instrument_id, coid, reason, ts)
    # NT_ACTION_IGNORE:中间态 / AllTraded(成交由 OnRtnTrade 驱动)→ 不发事件


def emit_trade_report(client: Any, report: CtpTradeReport, commission_cny: float = 0.0) -> None:
    """``OnRtnTrade`` 成交回报 → ``generate_order_filled``(含补 ACCEPTED + 去重)。

    ``commission_cny``(§11 审计 P2-4):本笔手续费(CNY),由 ``execution.on_ctp_trade_report``
    经 ``CommissionManager.estimate_futures_commission``(费率唯一权威源,按交易所最低费用)算出
    透传;缺省 0.0(裸调 / 测试向后兼容,退旧 commission=0 行为)。
    """
    if not HAS_NAUTILUS:
        return
    cid = report.client_order_id
    if not cid:
        logger.warning(
            "[CTP成交] 无法反查 client_order_id tradeid=%s sysid=%s,跳过",
            report.trade_id,
            report.order_sys_id,
        )
        return
    order = _lookup_order(client, cid)
    if order is None:
        logger.warning("[CTP成交] NT cache 无此订单 coid=%s,跳过 fill", cid)
        return

    # §11 审计 P3-10:空 trade_id 显式拒(柜台 TradeID 必填;空值会把去重键折叠成 (cid,'')
    # 误判多笔为重复,且 _safe_trade_id 生成空 TradeId 抛错入 DLQ 反复重试)。不污染去重集。
    if not report.trade_id:
        logger.error("[CTP成交] 空 trade_id 跳过 coid=%s sysid=%s", cid, report.order_sys_id)
        return
    # 去重:(coid, trade_date, trade_id) 唯一;先登记再发(对齐 huaxin —— DLQ 重试时不再二次计数)。
    # 审计 20260915 P3:键补 trade_date 对齐 connection._seen_trade_keys —— CTP TradeID 仅
    # 当日唯一、跨交易日复用,SDK 长连跨日续跑时次日同 TradeID 的真成交会被昨日键误杀
    # (NT fill 静默丢弃)。空值退登录 trading_day(与 connection 层同口径)。
    _conn = client._conn
    _day = str(report.trade_date or "")
    if not _day and _conn is not None:
        _day = str(_conn.trading_day or "")
    dedup_key = (cid, _day, report.trade_id)
    seen = client._ctp_seen_trades
    if dedup_key in seen:
        logger.debug("[CTP成交] 重复成交回报忽略 coid=%s tradeid=%s", cid, report.trade_id)
        return

    if report.volume <= 0:
        logger.error(
            "[CTP成交] 非法 volume=%s 跳过 coid=%s tradeid=%s", report.volume, cid, report.trade_id
        )
        return
    price = float(report.price)
    if not (price > 0.0) or not math.isfinite(price):
        logger.error(
            "[CTP成交] 非法 price=%s 跳过 coid=%s tradeid=%s", report.price, cid, report.trade_id
        )
        return

    coid = ClientOrderId(cid)
    strategy_id = order.strategy_id
    instrument_id = order.instrument_id
    ts = int(client.clock.timestamp_ns())
    # 审计 20260915 P0(多腿 venue 撞车):fill 的 venue_order_id **优先用 NT 订单已固化值**
    # (对齐 emit_cancel_reject 既有防御)。plan_offsets 拆的多腿单各腿是不同 OrderSysID,
    # 首腿 ACCEPT 已把订单固化为首腿 sysid → 第二腿 fill 若逐帧带自己的 sysid,NT
    # Order.apply 的 Condition.equal(venue_order_id) 校验必抛 → 事件入 DLQ 重试同错达限
    # 丢弃 → 非首腿成交在 NT 侧永久丢失(持仓/PnL 与柜台脱钩)。同修兜住 PENDING-{coid} /
    # UNRESOLVED-{trade_id} 占位号被固化后真 sysid 撞车的路径。回报 sysid 仍经
    # connection.register_order_sys_id 进反查表(撤单定位不受影响),此处只改 NT 事件口径。
    void = order.venue_order_id or (
        VenueOrderId(report.order_sys_id)
        if report.order_sys_id
        else VenueOrderId(f"UNRESOLVED-{report.trade_id}")
    )

    trade_id = _safe_trade_id(report)
    last_qty = _make_quantity(client, instrument_id, report.volume)
    last_px = _make_price(client, instrument_id, price)
    cny = _cny(client)

    # ★ §11 审计 P2-9:fill 闭包**自包含**先补 accept 再 fill。补 ACCEPTED 后若订单仍 INITIALIZED
    # (accept 发射失败),**绝不盲发 fill** —— INITIALIZED→FILLED 是非法转换,被 ExecEngine 仅 WARN
    # 静默丢弃且**不抛**(故不会自动入 DLQ)→ 成交永久丢失。改为 raise 让本 fill 经
    # _emit_nt_event_safely 入 DLQ,retry_fn 即本闭包(重试时重补 accept、生效后再 fill),不丢成交。
    # §11 审计 P2-4:CTP OnRtnTrade 不带手续费 → 改由 execution.on_ctp_trade_report 经
    # CommissionManager(费率唯一权威源,按交易所最低费用)估算并透传 commission_cny,填进
    # NT fill 的 commission(替旧的硬编码 0);缺省 0.0 退旧行为。
    # 自愈舰队审计:commission_cny 正常有限,但极端 garbage 行情(有限但巨大的成交价 →
    # qty×price×mult×rate 溢出 > MONEY_MAX,或上游返回非有限值)会让 Money() 抛 ValueError。
    # 该构造在下方 _do_fill 闭包(_emit_nt_event_safely DLQ 保护)**之外**,抛错会直接逃逸
    # emit_trade_report → execution.on_ctp_trade_report(无 try 兜底)→ **本笔成交永久丢失**,
    # 且连带跳过其后的 DailyLoss 喂入与持仓发布。fail-safe 退 commission=0(对齐
    # _estimate_ctp_commission "失败退 0" 与 _feed_daily_loss_futures_realized 的
    # is_nan/is_infinite 哨兵之既有哲学),使成交照常发出、风控照常喂入。
    try:
        commission = Money(commission_cny, cny) if commission_cny else Money(0, cny)
    except (ValueError, OverflowError):
        logger.warning(
            "[CTP成交] 手续费非法(非有限/超界)commission_cny=%s,fail-safe 退 0 coid=%s tradeid=%s",
            commission_cny,
            cid,
            report.trade_id,
        )
        commission = Money(0, cny)

    def _do_fill() -> None:
        if not _ensure_nt_order_accepted(client, order, strategy_id, instrument_id, coid, void, ts):
            raise RuntimeError(
                f"fill 前置 OrderAccepted 发射失败(已入 DLQ),fill 入 DLQ 重试 coid={cid}"
            )
        client.generate_order_filled(
            order,
            void,
            None,
            trade_id,
            last_qty,
            last_px,
            cny,
            commission,
            LiquiditySide.NO_LIQUIDITY_SIDE,
            ts,
        )
        # ★ 自愈舰队审计 20260621:dedup_key 在事件成功发出后登记(移自 emit_trade_report 尾部)。
        # 原逻辑在 _emit_nt_event_safely 返回 False(入 DLQ)后仍登记,DLQ 丢弃时 dedup_key 仍在
        # → 柜台 RESUME 重传被误去重 → 成交永久丢失(账本与柜台脱钩,持仓/PnL 失真)。
        # 改为事件成功发出后才登记,DLQ 入队/丢弃时不登记,柜台重推可重新处理。
        # teeth 变异 20260621:已验证测试有齿(恢复 bug 后 2 测试重新红)。
        seen[dedup_key] = None
        if len(seen) > _CTP_SEEN_TRADES_MAX:
            seen.popitem(last=False)  # 淘汰最旧

    _emit_nt_event_safely(
        client,
        "order_filled",
        cid,
        _do_fill,
        payload={
            "strategy_id": str(strategy_id),
            "instrument_id": str(instrument_id),
            "venue_order_id": str(void),
            "trade_id": str(trade_id),
            "price": price,
            "quantity": int(report.volume),
            "ts_event": ts,
        },
    )

    # ★ 自愈舰队审计 20260621:dedup_key 登记移至 _do_fill 闭包内(事件成功发出后登记)。
    # 原逻辑在此登记(_emit_nt_event_safely 返回 False/入 DLQ 后仍登记),
    # DLQ 丢弃时 dedup_key 仍在 → 柜台 RESUME 重传被误去重 → 成交永久丢失。
    # 改为事件成功发出后才登记(_do_fill 内),DLQ 入队/丢弃时不登记,柜台重推可重新处理。
    # §11 审计 P2-10 原注释:去重键必须在事件成功发出或已入 DLQ 后登记 ——
    # 本审计修正:DLQ 入队 ≠ 成功发出,DLQ 丢弃后 dedup_key 不应保留。


def emit_order_insert_error(
    client: Any,
    order_ref: str,
    err_id: int,
    err_msg: str,
    source: str = CTP_INSERT_ERR_SRC_UNKNOWN,
) -> None:
    """``OnRspOrderInsert`` / ``OnErrRtnOrderInsert`` 录入错误 → ``generate_order_rejected``。

    录入错误只带 ``OrderRef``(无 NT CID),用本 client 当前会话的
    ``(front_id, session_id, order_ref)`` 经 conn 三层映射反查 CID(草案 §6.5)。
    ``source`` 标注来源(``CTP_INSERT_ERR_SRC_*``,§14 #6),写入 reason 文本供观测;带默认值。
    """
    if not HAS_NAUTILUS:
        return
    conn = getattr(client, "_conn", None)
    cid: str | None = None
    if conn is not None:
        cid = conn.resolve_client_order_id_by_order(conn.front_id, conn.session_id, order_ref)
    if not cid:
        logger.warning(
            "[CTP录入错误] 无法反查 coid src=%s ref=%s [%s] %s", source, order_ref, err_id, err_msg
        )
        return
    order = _lookup_order(client, cid)
    if order is None:
        logger.warning(
            "[CTP录入错误] NT cache 无此订单 src=%s coid=%s [%s] %s", source, cid, err_id, err_msg
        )
        return
    # 审计 20260915 P1(多腿单腿拒不连坐):一笔 NT 单拆多腿后某腿被柜台录入拒绝时,其余
    # 存活腿仍在途 —— 此刻整单 REJECTED 会让后续存活腿 fill 走 REJECTED→FILLED 非法转换
    # 被 ExecEngine 静默丢弃(策略视角"拒单却有持仓")。_submit_order 对「本进程发送失败」
    # 已有同款防御(绝不 REJECT 整单),此处补齐柜台异步拒单回报路径:多腿单只在**全部腿**
    # 均录入失败(无任何存活腿)时才整单 REJECTED;否则记 critical 留对账。
    legs: list[Any] = conn.resolve_order_keys_by_client(cid) if conn is not None else []
    if len(legs) > 1:
        # client._ctp_insert_error_refs 由 CtpExecutionClient.__init__ 提供(有界,上限在下方)。
        rejected_refs = client._ctp_insert_error_refs
        ref_set = rejected_refs.setdefault(cid, set())
        ref_set.add(str(order_ref))
        while len(rejected_refs) > _CTP_INSERT_ERROR_REFS_MAX:
            rejected_refs.pop(next(iter(rejected_refs)))
        if len(ref_set) < len(legs):
            logger.critical(
                "[CTP录入错误] 多腿单一腿被拒(已拒 %d/%d,存活腿在途不连坐,整单不 REJECTED,"
                "缺口留对账) src=%s coid=%s ref=%s [%s] %s",
                len(ref_set),
                len(legs),
                source,
                cid,
                order_ref,
                err_id,
                err_msg,
            )
            return
        logger.warning(
            "[CTP录入错误] 多腿单全部腿录入失败,整单 REJECTED coid=%s legs=%d", cid, len(legs)
        )
        rejected_refs.pop(cid, None)
    coid = ClientOrderId(cid)
    reason = f"CTP 报单录入错误[{source}][{err_id}] {err_msg}"
    _emit_rejected(
        client,
        order,
        order.strategy_id,
        order.instrument_id,
        coid,
        reason,
        int(client.clock.timestamp_ns()),
    )


def emit_cancel_reject(
    client: Any,
    order_sys_id: str,
    front_id: int,
    session_id: int,
    order_ref: str,
    err_id: int,
    err_msg: str,
) -> None:
    """``OnRspOrderAction`` / ``OnErrRtnOrderAction`` 撤单错误 → ``generate_order_cancel_rejected``。

    反查 CID:撤单错误带 ``OrderSysID`` 时以其为主键(最可靠),否则退化用
    ``(front_id, session_id, order_ref)`` 三层键。NT 的 ``OrderCancelRejected`` 仅在订单处于
    ``PENDING_CANCEL`` 时回退状态(base.pyx),否则纯通知不改状态 —— 故不按 is_closed 拦截,
    但 ``venue_order_id`` 必须与 NT 订单已有的一致(Order.apply 校验),优先用订单自身的。
    """
    if not HAS_NAUTILUS:
        return
    conn = getattr(client, "_conn", None)
    cid: str | None = None
    if conn is not None:
        if order_sys_id:
            cid = conn.resolve_client_order_id_by_trade(order_sys_id, order_ref)
        if not cid:
            cid = conn.resolve_client_order_id_by_order(front_id, session_id, order_ref)
    if not cid:
        logger.warning(
            "[CTP撤单错误] 无法反查 coid sysid=%s ref=%s [%s] %s",
            order_sys_id,
            order_ref,
            err_id,
            err_msg,
        )
        return
    order = _lookup_order(client, cid)
    if order is None:
        logger.warning("[CTP撤单错误] NT cache 无此订单 coid=%s [%s] %s", cid, err_id, err_msg)
        return
    coid = ClientOrderId(cid)
    void = order.venue_order_id or (
        VenueOrderId(order_sys_id) if order_sys_id else VenueOrderId(f"CANCEL-{cid}")
    )
    reason = f"CTP 撤单失败[{err_id}] {err_msg}"
    ts = int(client.clock.timestamp_ns())
    _emit_nt_event_safely(
        client,
        "order_cancel_rejected",
        cid,
        lambda: client.generate_order_cancel_rejected(
            order,
            void,
            reason,
            ts,
        ),
        payload={
            "strategy_id": str(order.strategy_id),
            "instrument_id": str(order.instrument_id),
            "venue_order_id": str(void),
            "reason": reason[:500],
            "ts_event": ts,
        },
    )


# ── NT 事件发射(幂等 + accept-before-fill) ──────────────────────
def _ensure_nt_order_accepted(
    client: Any,
    order: Any,
    strategy_id: Any,
    instrument_id: Any,
    coid: Any,
    void: Any,
    ts: int,
) -> bool:
    """若 NT 订单仍 ``INITIALIZED`` 则补发 ``OrderAccepted``(否则幂等跳过)。

    NT 实际态来自 cache(由 ``ExecutionEngine`` 应用先前事件后回写);仅在
    ``INITIALIZED`` 时补,使 ``INITIALIZED→ACCEPTED→(PARTIALLY_)FILLED`` 合法。
    重复 ACCEPTED 不会发(订单已非 INITIALIZED)。

    §11 审计 P2-9:返回 accept 是否就绪 —— 订单已非 INITIALIZED 返 ``True``;否则返本次
    ``OrderAccepted`` 发射结果(``True`` 成功 / ``False`` 失败已入 DLQ)。``emit_trade_report``
    据此决定是否安全发 fill(发射失败时不盲发 fill,否则 INITIALIZED→FILLED 被 NT 静默丢弃)。
    """
    if order.status != OrderStatus.INITIALIZED:
        return True
    void_for_accept = void or VenueOrderId(f"PENDING-{coid.value}")
    return _emit_nt_event_safely(
        client,
        "order_accepted",
        coid.value,
        lambda: client.generate_order_accepted(
            order,
            void_for_accept,
            ts,
        ),
        payload={
            "strategy_id": str(strategy_id),
            "instrument_id": str(instrument_id),
            "venue_order_id": str(void_for_accept),
            "ts_event": ts,
        },
    )


def _emit_canceled(
    client: Any,
    order: Any,
    strategy_id: Any,
    instrument_id: Any,
    coid: Any,
    void: Any,
    ts: int,
) -> None:
    """发 ``OrderCanceled``;订单已终态(已 FILLED/CANCELED/REJECTED 等)则跳过。"""
    if order.is_closed:
        return
    # 审计 20260915:优先 NT 订单已固化 venue_order_id(多腿非首腿 Canceled 帧 / 占位号
    # 固化后,逐帧 sysid 会撞 Condition.equal 校验使终态事件 apply 失败、订单卡 open),
    # 同 emit_trade_report 修复口径;void(回报帧 sysid)仅在其缺席时兜底。
    void_for_cancel = order.venue_order_id or void or VenueOrderId(f"CANCEL-{coid.value}")
    _emit_nt_event_safely(
        client,
        "order_canceled",
        coid.value,
        lambda: client.generate_order_canceled(
            order,
            void_for_cancel,
            ts,
        ),
        payload={
            "strategy_id": str(strategy_id),
            "instrument_id": str(instrument_id),
            "venue_order_id": str(void_for_cancel),
            "ts_event": ts,
        },
    )


def _emit_rejected(
    client: Any,
    order: Any,
    strategy_id: Any,
    instrument_id: Any,
    coid: Any,
    reason: str,
    ts: int,
) -> None:
    """发 ``OrderRejected``;订单已终态则跳过。INITIALIZED→REJECTED / ACCEPTED→REJECTED 均合法。"""
    if order.is_closed:
        return
    _emit_nt_event_safely(
        client,
        "order_rejected",
        coid.value,
        lambda: client.generate_order_rejected(
            order,
            reason,
            ts,
            False,
        ),
        payload={
            "strategy_id": str(strategy_id),
            "instrument_id": str(instrument_id),
            "reason": str(reason)[:500],
            "ts_event": ts,
        },
    )


def _emit_nt_event_safely(
    client: Any,
    event_type: str,
    coid_str: str,
    fn: Any,
    payload: dict[str, Any],
) -> bool:
    """发射 NT ``generate_*``;失败 → critical 日志 + 入 DLQ(``retry_fn`` 闭包带回)。

    返回 True=成功,False=失败(已入 DLQ)。``fn`` 同时作为 ``retry_fn`` —— 闭包持有
    已构造好的 NT Cython 对象(StrategyId/Price/Quantity 等),重试时直接调用,免去
    从 str payload 还原。
    """
    try:
        fn()
        return True
    except Exception as exc:
        logger.critical(
            "CTP NT 事件生成失败,入死信队列:type=%s coid=%s err=%s",
            event_type,
            coid_str,
            exc,
            exc_info=True,
        )
        try:
            dlq = getattr(client, "_event_dlq", None)
            if dlq is not None:
                dlq.enqueue(
                    event_type=event_type,
                    client_order_id=coid_str,
                    payload=payload,
                    error=str(exc)[:500],
                    retry_fn=fn,
                    now_ns=clock.wall_ns(),
                )
        except Exception:
            logger.exception("CTP DLQ 入队失败(已是底线)")
        return False


# ── DLQ 重试 worker(CTP 私有 CtpEventDLQ,刻意不复用 huaxin EventDLQ,见 event_dlq.py) ──
async def run_ctp_event_dlq_retry_loop(
    client: Any,
    *,
    interval_s: float = 1.0,
    max_retries: int = 5,
    max_items_per_cycle: int = 100,
) -> None:
    """周期性把 ``client._event_dlq`` 里到期的失败事件重放(调 ``retry_fn`` 闭包)。

    退出:``client._dlq_retry_running`` 置 False 或 task 被 cancel(disconnect)。
    队列(``CtpEventDLQ``,见 event_dlq.py)§11 审计 P2-16:刻意**不复用** huaxin ``EventDLQ``
    (隔离 import 副作用),本 loop 仅是 CTP 私有的薄重放胶水
    (不触碰 huaxin 全局单例 / 告警链,失败事件与华鑫隔离)。
    """
    import asyncio

    dlq = getattr(client, "_event_dlq", None)
    if dlq is None:
        return
    logger.info("CTP DLQ 重试 worker 启动:interval=%ss max_retries=%d", interval_s, max_retries)
    while getattr(client, "_dlq_retry_running", False):
        try:
            await asyncio.sleep(interval_s)
        except asyncio.CancelledError:
            break
        try:
            now = clock.wall_ns()
            ready = dlq.pop_due(now, max_items=max_items_per_cycle)
        except Exception:
            logger.exception("CTP DLQ pop_due 异常(non-fatal)")
            continue
        for entry in ready:
            # §11 审计 P3-9:单条 entry 处理异常隔离 —— requeue/mark_* 理论不抛,但防御加固,
            # 避免某条 entry 异常冒泡终止整个 DLQ worker + 丢失同批已 pop_due 的其余 entry。
            try:
                _retry_one_dlq_entry(dlq, entry, max_retries, now)
            except Exception:
                logger.exception("CTP DLQ entry 处理异常(已隔离):type=%s", entry.get("event_type"))


def _retry_one_dlq_entry(
    dlq: Any, entry: dict[str, Any], max_retries: int, now_ns: int = 0
) -> None:
    event_type = entry.get("event_type", "<unknown>")
    coid = entry.get("client_order_id", "<unknown>")
    retry_fn = entry.get("retry_fn")
    if retry_fn is None:
        logger.critical("CTP DLQ entry 无 retry_fn 丢弃:type=%s coid=%s", event_type, coid)
        dlq.mark_dropped(entry, reason="missing_retry_fn")
        return
    try:
        retry_fn()
    except Exception as exc:
        retry_count = int(entry.get("retry_count", 0))
        if retry_count + 1 >= max_retries:
            logger.critical(
                "CTP DLQ 重试达上限(%d)丢弃 + 人工核对:type=%s coid=%s err=%s",
                max_retries,
                event_type,
                coid,
                str(exc)[:200],
            )
            entry["last_error"] = str(exc)[:500]
            dlq.mark_dropped(entry, reason="max_retries_exceeded")
        else:
            logger.warning(
                "CTP DLQ 重试失败(第 %d 次)requeue:type=%s coid=%s err=%s",
                retry_count + 1,
                event_type,
                coid,
                str(exc)[:200],
            )
            dlq.requeue(entry, now_ns=now_ns)
        return
    dlq.mark_done(entry)
    logger.info("CTP DLQ 事件重试成功:type=%s coid=%s", event_type, coid)


# ── 小工具 ──────────────────────────────────────────────────────
def _lookup_order(client: Any, cid: str) -> Any:
    try:
        return client.cache.order(ClientOrderId(cid))
    except Exception:
        return None


def _try_instrument(client: Any, instrument_id: Any) -> Any:
    try:
        return client.cache.instrument(instrument_id)
    except Exception:
        return None


def _make_price(client: Any, instrument_id: Any, price: float) -> Any:
    """构造 NT ``Price``:优先用 cache 内 instrument 的 price_precision,缺则按字符串推断。"""
    inst = _try_instrument(client, instrument_id)
    if inst is not None:
        # A-P1-8 修复: 用 Decimal(_fmt_float(price)) 中转, 避免 float(price) 二进制
        # 精度噪声 (如 1.005 → 1.0049999... → Price 取整偏 1 tick), 保留 instrument precision
        from decimal import Decimal

        # rc7 wheel 的 Price.__init__ stub 只声明 float；实测运行期接受 Decimal。
        # cast 仅类型层，运行期仍传 Decimal，保留 A-P1-8 精确十进制中转口径
        # （改用 from_decimal_dp 会在 .125/.995 等边界改舍入，属行为变更）。
        return Price(cast(float, Decimal(_fmt_float(price))), inst.price_precision)
    return Price.from_str(_fmt_float(price))


def _make_quantity(client: Any, instrument_id: Any, volume: int) -> Any:
    """构造 NT ``Quantity``:期货手数为整数(size_precision 通常 0)。"""
    inst = _try_instrument(client, instrument_id)
    if inst is not None:
        return Quantity(float(volume), inst.size_precision)
    return Quantity.from_int(int(volume))


def _safe_trade_id(report: CtpTradeReport) -> Any:
    """构造 NT ``TradeId``:交易所前缀 + TradeID(跨所唯一);超 36 字符兜底定长指纹。"""
    raw = f"{report.exchange_id}-{report.trade_id}" if report.exchange_id else str(report.trade_id)
    if len(raw) > _TRADE_ID_MAX:
        import hashlib

        raw = hashlib.md5(raw.encode(), usedforsecurity=False).hexdigest()[:16]
    return TradeId(raw)


def _fmt_float(x: float) -> str:
    """float → 适合 ``Price.from_str`` 的十进制串(避免科学计数法/浮点噪声)。"""
    s = repr(float(x))
    if "e" in s or "E" in s:
        s = format(float(x), ".10f").rstrip("0").rstrip(".")
    return s


def _cny(client: Any) -> Any:
    cur = getattr(client, "base_currency", None)
    if cur is not None:
        return cur
    return Currency.from_str("CNY")


__all__ = [
    "HAS_NAUTILUS",
    "emit_cancel_reject",
    "emit_order_insert_error",
    "emit_order_report",
    "emit_trade_report",
    "run_ctp_event_dlq_retry_loop",
]
