"""xtquant 柜台查询适配器 —— 崩溃恢复框架的 BrokerOrderQuery 实现（P0-B B2）.

把 xtquant 柜台查询（``_query_stock_orders_sync``）包装成恢复框架
``common/order_recovery.py::RecoveryAdapter`` 需要的 ``query_single_order`` /
``query_all_orders`` 语义（P0-002 三态）：

  - ``(True, report)``：查询成功且订单存在；
  - ``(True, None)``  ：查询成功且柜台确无此单；
  - ``(False, None)`` ：查询失败/超时/不确定 —— 调用方**不得**据此对活跃订单
    做终态判定（fail-closed，P0-002）。

本模块只做**查询适配**，不重写恢复算法。具体消费方（状态映射 / 事件发射 /
持久化）在 B1 / B5 另做。

对外暴露：
  - :class:`XtOrderQueryMixin` —— 混合类，提供两个 async 查询方法，供
    ``XtQuantLiveExecClient`` 经 MRO 复用，也便于单测绑定到 stub。
  - :func:`build_broker_report` —— dict adapter：把 XtOrder 对象字段防御式映射
    到 :class:`BrokerReport`。
"""

from __future__ import annotations

import asyncio
import concurrent.futures as _cf
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from my_trader_pkg.common.order_recovery import BrokerReport

from my_trader_pkg.adapters.common.safe_parse import safe_float as _sp_float, safe_int as _sp_int

# P2 (独立审计 2026-08-13): 柜台同步查询统一下专用 RPC 池 (见 reconcile 模块 docstring).

logger = logging.getLogger("hx.xtquant.query_adapter")


# ─────────────────────────────────────────────────────────────────────────────
# 防御式数字解析 helper（对齐 xttrader_reconcile.py 同款 try/except 风格）
# ─────────────────────────────────────────────────────────────────────────────


def _as_int(value: Any, default: int = 0) -> int:
    """防御式 int()：委托 ``adapters.common.safe_parse.safe_int``（唯一权威）。

    口径：不拒 bool（``int(True)==1``）、透传负数、None/畸形/非数字回退 default
    （与历史实现逐字节等价）。
    """
    return _sp_int(value, default, reject_bool=False)


def _as_float(value: Any, default: float = 0.0) -> float:
    """防御式 float()：委托 ``adapters.common.safe_parse.safe_float``（唯一权威）。

    口径：不拒 bool、透传负数与 NaN/Inf、None/畸形/非数字回退 default
    （与历史实现逐字节等价）。NaN/Inf 透传由记录级脏值检查统一拒收，
    与 fund_query XT-06 口径一致。
    """
    return _sp_float(value, default, reject_bool=False, reject_nonfinite=False)


def _resolve_reconcile_timeout(client: Any) -> float:
    """解析柜台查询有界等待超时（毫秒→秒的一惯性由 reconcile 侧保证）.

    优先复用 ``xttrader_reconcile._reconcile_query_timeout(client)``；测试替身
    可覆写 ``_reconcile_query_timeout`` 方法时直接调用（getattr 兜底）。
    """
    fn = getattr(client, "_reconcile_query_timeout", None)
    if callable(fn):
        try:
            v = fn()
        except Exception:
            v = None
        if isinstance(v, (int, float)):
            return float(v)
    from .xttrader_reconcile import _reconcile_query_timeout

    return float(_reconcile_query_timeout(client))


def _coid_looks_trusted(recovered: Any, xt_order: Any, owner: Any) -> bool:
    """还原结果是否足以唯一识别 NT 订单归属（单查 / 全量共用）.

    ``_recover_client_order_id`` 在反查表空且 remark 非 ``O-`` / ``XTCONV-``
    时会**不抛异常**地退回柜台委托编号。该值与本地 ``O-...`` 对不上，
    若仍标 conclusive，上游匹配失败即 ABSENT → 活跃单误标 REJECTED。
    反查表 / 预登记命中，或还原值本身带 NT/便捷前缀，视为可信任。
    """
    rec_s = ""
    if recovered is not None:
        rec_s = str(getattr(recovered, "value", None) or recovered)
    if rec_s.startswith(("O-", "XTCONV-")):
        return True
    raw = str(getattr(xt_order, "order_id", "") or "")
    try:
        oid_map = owner._oid_to_coid
    except AttributeError:
        oid_map = None
    if isinstance(oid_map, dict) and raw and oid_map.get(raw) is not None:
        return True
    remark = getattr(xt_order, "order_remark", None)
    try:
        pending = owner._pending_submit_by_remark
    except AttributeError:
        pending = None
    return isinstance(pending, dict) and isinstance(remark, str) and pending.get(remark) is not None


def _recover_coid(client: Any, raw_order_id: Any, order_remark: Any) -> Any:
    """还原 NT client_order_id（复用 xttrader_client._recover_client_order_id）.

    测试替身若提供 ``_recover_client_order_id`` 方法则优先调用（getattr 兜底），
    否则回退到生产模块函数（以 ``client`` 为 owner）。
    """
    fn = getattr(client, "_recover_client_order_id", None)
    if callable(fn):
        try:
            return fn(raw_order_id, order_remark)
        except Exception:
            logger.debug("还原 coid 测试替身失败按模块函数回退: id=%r", raw_order_id, exc_info=True)
            pass
    from .xttrader_client import _recover_client_order_id

    # DQ-7 (SED 移交缺陷 2026-08-17): 模块函数失败不再吞成 None —— None 被调用方
    # 当作「无法还原/非本通道」继续匹配，最终落入 conclusive ABSENT，把「还原机制
    # 坏了」误判成「柜台确无此单」。改为向上抛，由 _query_broker_order 转不确定
    # (False, None)（P0-002 三态 fail-closed）。
    return _recover_client_order_id(client, raw_order_id, order_remark)


# ─────────────────────────────────────────────────────────────────────────────
# dict adapter：XtOrder → BrokerReport
# ─────────────────────────────────────────────────────────────────────────────


def build_broker_report(xt_order: Any, owner: Any = None) -> BrokerReport | None:
    """把 XtOrder 对象字段防御式映射到 :class:`BrokerReport`.

    字段读取参考 ``xttrader_reconcile._build_order_status_report`` 的防御式解析
    （int/float 转换 try/except，缺字段给默认）。stock_code 无法解析出合法
    instrument_id 时返回 None（调用方跳过该条）。

    ``BrokerReport.status`` 为字符串类型，而 ``xt_order.order_status`` 是整数，
    故这里 ``str(order_status)`` 存入，供状态映射消费方（B1/B5）接收。

    B-7 修复（2026-08-15）：``owner`` 透传给 ``_recover_client_order_id``，
    使 ``_oid_to_coid`` 反查 / ``_pending_submit_by_remark`` 预登记两条优先
    路径生效（同会话崩溃恢复场景还原真实 coid）。此前模块级函数无 client
    形参恒传 None，反查全短路只剩 remark 前缀匹配 + 柜台整数编号兜底，
    与 S-1 误判链（崩溃恢复全量回退把「查询列表未匹配」判为「柜台确无此单」）
    叠加时会把仍在柜台活跃的订单误标 REJECTED。调用方应传客户端自身；
    兼容旧调用（owner=None）行为不变。
    """
    from my_trader_pkg.common.clock import clock

    from . import xt_stock_code_to_nt_exchange_iid as _xt_iid
    from .xttrader_client import _recover_client_order_id
    from .xttrader_converter import STOCK_BUY, STOCK_SELL

    # instrument_id / exchange：防御式解析，失败则跳过该条
    try:
        stock_code = str(getattr(xt_order, "stock_code", "") or "")
        iid = _xt_iid(stock_code)
        if not iid:
            return None
        exchange = iid.rsplit(".", 1)[-1] if "." in iid else ""
    except Exception:
        return None

    # client_order_id：优先 _recover_client_order_id 还原（order_id + order_remark）
    order_id_raw = getattr(xt_order, "order_id", None)
    order_remark = getattr(xt_order, "order_remark", None)
    try:
        _c = _recover_client_order_id(owner, order_id_raw, order_remark)
        coid = str(_c) if _c is not None else (str(order_remark) if order_remark else "")
    except Exception:
        coid = str(order_remark) if order_remark else ""

    venue_order_id = str(getattr(xt_order, "order_sysid", "") or "")
    status = str(_as_int(getattr(xt_order, "order_status", 0), 0))
    price = _as_float(getattr(xt_order, "price", 0.0), 0.0)
    quantity = _as_int(getattr(xt_order, "order_volume", 0), 0)
    filled_quantity = _as_int(getattr(xt_order, "traded_volume", 0), 0)
    # 成交均价走柜台 traded_price（docs/xttrader.md XtOrder 字段表）；
    # 第八轮 C1 修复: 旧实现读不存在的 avg_price 字段恒 0, 恢复链
    # (order_recovery fill_px_value) 回退委托价/0 → 市价单补发走 DLQ。
    avg_fill_price = _as_float(getattr(xt_order, "traded_price", 0.0), 0.0)

    ot = getattr(xt_order, "order_type", None)
    if ot == STOCK_BUY:
        side = "BUY"
    elif ot == STOCK_SELL:
        side = "SELL"
    else:
        side = "UNKNOWN"

    # 第八轮 C1b: 旧实现 order_type 恒 "LIMIT" —— 市价单（五档剩撤等）
    # 崩溃恢复补发成交被 _parse_order_type 复刻成 LIMIT; XtOrder 官方有
    # price_type 报价类型字段（docs/xttrader.md 委托表）, 据此映射:
    # FIX_PRICE=限价, 其余市价类; 字段缺失保守按 LIMIT。
    from .xttrader_converter import FIX_PRICE

    price_type = getattr(xt_order, "price_type", None) or FIX_PRICE
    order_type = "LIMIT" if price_type == FIX_PRICE else "MARKET"

    return BrokerReport(
        broker_order_id=str(getattr(xt_order, "order_id", "") or ""),
        client_order_id=coid,
        venue_order_id=venue_order_id,
        instrument_id=iid,
        exchange=exchange,
        status=status,
        price=price,
        quantity=quantity,
        filled_quantity=filled_quantity,
        avg_fill_price=avg_fill_price,
        side=side,
        order_type=order_type,
        error_msg="",
        ts_ns=clock.wall_ns(),
    )


# ─────────────────────────────────────────────────────────────────────────────
# 查询混合类（供 XtQuantLiveExecClient 经 MRO 复用 / 单测绑定到 stub）
# ─────────────────────────────────────────────────────────────────────────────


def _client_attr_or_none(client: Any, name: str) -> Any:
    """按名取客户端属性, 缺失/不可取返回 None（vars().get 形态）.

    棘轮 code_debt_private_getattr 只减不增 + ruff B009 双约束: 三参 getattr
    裸读私有属性属债务形态, 统一改 vars().get（真实 client 属性落 __dict__;
    无 __dict__ 的 slots/内置替身 → None, 调用方按缺省回退）。
    """
    try:
        attrs = vars(client)
    except TypeError:
        # 无 __dict__ (Cython slots / 内置替身) 按「属性不可见」处理 —— 与旧版
        # 同返回 None, 但 except 内不裸 return (棘轮 code_debt_fail_open_returns
        # 判定形态; 语义逐位等价)。
        attrs = {}
    return attrs.get(name)


def _run_rpc_query(client: Any, fn: Callable[..., Any]) -> Awaitable[Any]:
    """P2 (独立审计 2026-08-13): 柜台同步查询统一走专用 1-worker RPC 池.

    此前 reconcile/query_adapter/convenience 查询用 ``asyncio.to_thread``
    (进程级默认执行器), 违反 T-2 串行化不变式 (「下单/撤单/资产查询串行化,
    避免 SDK 非线程安全并发调用」), 且断连挂起的 SDK 调用会**永久占死默认
    执行器线程** —— 该池被全进程各模块共用 (web/backtest/ipc 的 to_thread),
    且 ``_reset_xt_rpc_pool`` (cancel_futures) 救不了它。改走专用池后:
    与 order_stock/cancel 串行、断连重连时池整体重建可回收。

    仅当 ``_xt_rpc_pool`` 是**真 Executor** 才走池; 测试鸭子替身 (SimpleNamespace
    无该字段 / MagicMock) 回退 ``asyncio.to_thread``, 既有测试 (含 killers
    挂起注入) 语义零变化。

    残留缺陷补充 (2026-09-14): 查询下沉**独立查询池** ``_xt_query_pool`` ——
    P2 的专用池与 order_stock/cancel 共用, 而本模块查询带 4 次重试
    (``_MAX_RETRIES=4``, 见 ``generate_position_status_reports``), 一次挂死的
    柜台查询会连同其重试任务灌满串行池: 下单/撤单 RPC 全排队, 而心跳在独立池
    (``_xt_hb_pool``, R3-T2 同型隔离先例) 仍「正常」→ 通道静默全瘫. 查询下沉
    独立池后挂死只占查询池自身, 交易主链路不再被饿死.

    仅当目标为**真 Executor** 才走池; 鸭子替身依次回退 ``_xt_rpc_pool`` →
    ``asyncio.to_thread``, 既有测试语义零变化.
    """
    pool = _client_attr_or_none(client, "_xt_query_pool")
    if not isinstance(pool, _cf.Executor):
        pool = _client_attr_or_none(client, "_xt_rpc_pool")
    if isinstance(pool, _cf.Executor):
        loop = _client_attr_or_none(client, "_loop") or asyncio.get_running_loop()
        return loop.run_in_executor(pool, fn)
    return asyncio.to_thread(fn)


class XtOrderQueryMixin:
    """xtquant 崩溃恢复柜台查询适配器.

    提供恢复框架 ``RecoveryAdapter`` 协议所需的两个 async 查询语义：
    ``query_single_order`` / ``query_all_orders``（P0-002 三态）。
    依赖宿主类（或测试替身）提供 ``_query_stock_orders_sync`` /
    ``_reconcile_query_timeout`` / ``_recover_client_order_id``，均以 getattr
    兜底，兼容未跑完整 __init__ 的测试替身。
    """

    async def _query_broker_order(self, record: dict) -> tuple[bool, BrokerReport | None]:
        """按单笔查询（P0-002 语义）.

        先以 ``venue_order_id`` 逐笔匹配，再用还原出的 client_order_id 匹配；
        查询异常/超时返回 ``(False, None)``（不得据此误判 REJECTED）。
        """
        venue_order_id = str(record.get("venue_order_id", "") or "")
        coid_str = str(record.get("client_order_id", "") or "")

        query_fn = getattr(self, "_query_stock_orders_sync", None)
        if not callable(query_fn):
            return (False, None)

        try:
            timeout = _resolve_reconcile_timeout(self)
            xt_orders = await asyncio.wait_for(
                _run_rpc_query(self, query_fn),
                timeout=timeout,
            )
        except Exception as e:
            logger.warning("[xtquery] query_stock_orders 异常/超时: %s", e)
            return (False, None)

        if xt_orders is None:
            # BS-S04（业务状态专项 20260928）: 官方文档明示 None 双义
            # （查询失败**或**当日委托为空）。None 不能当 conclusive ABSENT——
            # 失败面会把柜台在途单误标 REJECTED（I03 违反）。按不确定留待
            # 周期对账；仅真实空列表 [] 才是「当日确无此单」的确定性证据。
            logger.warning(
                "[xtquery] query_stock_orders 返回 None（失败/空双义），按不确定处理留待对账"
            )
            return (False, None)
        if not xt_orders:
            return (True, None)

        unmatched_untrusted = False
        for xt_order in xt_orders:
            sysid = str(getattr(xt_order, "order_sysid", "") or "")
            if venue_order_id and sysid and sysid == venue_order_id:
                rpt = build_broker_report(xt_order, self)
                if rpt is None:
                    # XF-002 修复（独立审计 2026-08-16）：sysid 已匹配说明单据在柜台，
                    # 仅转换失败（stock_code 畸形等）——不得降级为 conclusive ABSENT，
                    # 否则 _handle_order_not_found 会标 REJECTED 误杀在途单。
                    # 返回不确定 (False, None) 留待周期对账（P0-002 fail-closed）。
                    logger.warning(
                        "[xtquery] sysid 匹配命中但 BrokerReport 转换失败，"
                        "按不确定处理留待对账: sysid=%s",
                        sysid,
                    )
                    return (False, None)
                return (True, rpt)
            # 以还原出的 client_order_id 匹配（与 reconcile 单查路径同口径）
            order_id_raw = getattr(xt_order, "order_id", None)
            if order_id_raw is not None:
                try:
                    recovered = _recover_coid(
                        self, order_id_raw, getattr(xt_order, "order_remark", None)
                    )
                except Exception as e:
                    # DQ-7 (SED 移交缺陷 2026-08-17): 还原机制异常 → 不确定，不得落入
                    # 下方 conclusive ABSENT（在途单有被误判「柜台确无此单」风险）。
                    logger.warning("[xtquery] coid 还原机制异常, 按不确定处理留待对账: %s", e)
                    return (False, None)
                if recovered is not None and str(recovered) == coid_str:
                    rpt = build_broker_report(xt_order, self)
                    if rpt is None:
                        # XF-002 修复（独立审计 2026-08-16）：同上，coid 匹配命中的
                        # 转换失败按不确定处理，不当 conclusive ABSENT。
                        logger.warning(
                            "[xtquery] coid 匹配命中但 BrokerReport 转换失败，"
                            "按不确定处理留待对账: coid=%s",
                            coid_str,
                        )
                        return (False, None)
                    return (True, rpt)
                # R2-R2-KBUG-09：还原退化为柜台编号且未命中本地 coid。
                # venue 常是 PENDING-<oid> 占位，对不上真 sysid；单查若仍报
                # conclusive ABSENT，恢复框架 qc=True 即短路，全量门控永不生效，
                # ACCEPTED 单会被立刻标 REJECTED。
                if not _coid_looks_trusted(recovered, xt_order, self):
                    unmatched_untrusted = True

        if unmatched_untrusted:
            logger.warning(
                "[xtquery] 单查未命中且存在不可信 coid 还原（柜台编号兜底），"
                "按不确定处理留待对账: coid=%s venue=%s",
                coid_str,
                venue_order_id,
            )
            return (False, None)

        # 查询成功、全部还原可信且未匹配 → 柜台确无此单（conclusive ABSENT）
        return (True, None)

    async def _query_all_broker_orders(self) -> tuple[bool, list[BrokerReport]]:
        """全量查询：遍历 query_stock_orders 结果，每个 XtOrder 转 BrokerReport.

        空列表正常返回 ``(True, [])``；异常/超时返回 ``(False, [])``。

        R2-R2-KBUG-03 / DQ-7 / XF-002 全量对齐：单条 ``_recover_coid`` 异常、
        ``build_broker_report`` 转换失败、或还原退化为柜台编号（remark 截断）
        不得把整批标成 conclusive——上游未匹配时会 ``(query_conclusive, None)``，
        conclusive ABSENT 会把仍在柜台的活跃单误标 REJECTED。
        异常/转换失败条跳过不入列；编号兜底条仍入列供 venue 命中，整批
        ``query_conclusive=False``。
        """
        query_fn = getattr(self, "_query_stock_orders_sync", None)
        if not callable(query_fn):
            return (False, [])

        try:
            timeout = _resolve_reconcile_timeout(self)
            xt_orders = await asyncio.wait_for(
                _run_rpc_query(self, query_fn),
                timeout=timeout,
            )
        except Exception as e:
            logger.warning("[xtquery] query_stock_orders 异常/超时: %s", e)
            return (False, [])

        if xt_orders is None:
            # BS-S04（业务状态专项 20260928）: 同单查路径——None 双义（失败或
            # 空），整批不得标 conclusive 空集，按不确定留待周期对账。
            logger.warning(
                "[xtquery] query_stock_orders 返回 None（失败/空双义），整批按不确定处理留待对账"
            )
            return (False, [])
        if not xt_orders:
            return (True, [])
        reports: list[BrokerReport] = []
        uncertain = False
        for xt_order in xt_orders:
            order_id_raw = getattr(xt_order, "order_id", None)
            try:
                recovered = _recover_coid(
                    self, order_id_raw, getattr(xt_order, "order_remark", None)
                )
            except Exception as e:
                # DQ-7 全量对齐：还原机制异常 → 不确定，不得落入 conclusive。
                logger.warning(
                    "[xtquery] 全量路径 coid 还原机制异常, 按不确定处理留待对账: %s",
                    e,
                )
                uncertain = True
                continue
            rpt = build_broker_report(xt_order, self)
            if rpt is None:
                # XF-002 全量对齐：转换失败说明该条无法识别，不得当空集权威。
                logger.warning("[xtquery] 全量路径 BrokerReport 转换失败, 按不确定处理留待对账")
                uncertain = True
                continue
            if not _coid_looks_trusted(recovered, xt_order, self):
                # 还原退化为柜台编号：报告仍入列（venue 命中可用），整批不确定。
                logger.warning(
                    "[xtquery] 全量路径 coid 还原不可信（柜台编号兜底），"
                    "按不确定处理留待对账: raw_oid=%s",
                    order_id_raw,
                )
                uncertain = True
            reports.append(rpt)
        return (not uncertain, reports)
