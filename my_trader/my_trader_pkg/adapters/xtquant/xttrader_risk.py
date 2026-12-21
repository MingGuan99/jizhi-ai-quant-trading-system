# mypy: ignore-errors
"""迅投 QMT xttrader 风控/行情方法 Mixin。

从 xttrader_client.py 提取的价格校验、风控管线、行情快照方法，
降低主文件行数。方法体与原始实现完全一致。
"""

from __future__ import annotations

import contextlib
import logging
import time
from typing import Any

logger = logging.getLogger(__name__)  # pragma: no mutate

# XP-021 (24h 审计 2026-08-21): 超时告警节流 —— SDK 半死窗口内 NAV 逐持仓/
# 每单 Gate2 调用都打 warning, 调用频率无界 → 日志刷屏 + 磁盘放大;
# 每 key 每 30s 至多一条, key 数超阈值时清过期条目防无界增长。
_RICH_QUOTE_WARN_INTERVAL_S = 30.0
_RICH_QUOTE_WARN_LAST: dict[str, float] = {}


def _warn_throttled(
    key: str, message: str, interval_s: float = _RICH_QUOTE_WARN_INTERVAL_S
) -> None:
    _now = time.monotonic()
    _last = _RICH_QUOTE_WARN_LAST.get(key, 0.0)
    if _now - _last >= interval_s:
        _RICH_QUOTE_WARN_LAST[key] = _now
        logger.warning(message)
    if len(_RICH_QUOTE_WARN_LAST) > 4096:
        _cut = _now - interval_s
        for _k in [k for k, v in _RICH_QUOTE_WARN_LAST.items() if v < _cut]:
            _RICH_QUOTE_WARN_LAST.pop(_k, None)


# BUG-XTC-104（XTC 一轮 / XTCS-024）：集合竞价/盘后固定价格时段的 Gate2
# 限价单豁免相位集 —— 这些时段无连续撮合簿，tick bid/ask 常为 0 →
# _provide_rich_quote 返回 None → fail-close 会把合法竞价限价单（v7 竞价
# 下单 9:24:57 核心场景）系统性误杀。市价单不豁免（竞价时段交易所本就
# 不受理，早拒语义更清晰）；连续竞价时段缺行情维持 fail-close 原语义。
_AUCTION_LIMIT_EXEMPT_PHASES = frozenset({"OPEN_CALL", "OPEN_FREEZE", "CLOSE_CALL", "AFTER_HOURS"})


def _is_auction_limit_exempt(order_type_str: str) -> bool:
    """Gate2 缺行情 fail-close 的竞价限价单豁免判定（BUG-XTC-104）.

    仅 ``LIMIT`` 单 + 当前处于集合竞价/盘后固定价格相位时 True；
    会话判定异常时 False（保守回退到 fail-close 原语义）。
    """
    if order_type_str != "LIMIT":
        return False
    try:
        from my_trader_pkg.market.trading_session import current_phase

        return current_phase().name in _AUCTION_LIMIT_EXEMPT_PHASES
    except Exception:
        return False


# ── C-01 (2026-09-06): Gate2 价格校验共享外壳(模块级, 两入口单源) ──
def _gate2_price_decision(
    instrument_id: Any,
    price: float | None,
    side_str: str,
    order_type_str: str,
    *,
    log_price: Any = None,
    exempt_note: str = "",
    exempt_suffix: str = "",
    allow_no_quote: bool = False,
) -> tuple[bool, str]:
    """Gate2 价格校验共享外壳（C-01 收敛单源, 2026-09-06）。

    quote 获取 → 竞价豁免分支 → 涨跌停读取 → validate_price 数学核心
    （已单源在 adapters/common/order_validators）此前在
    ``_validate_order_price``（NT Order 版）与
    ``_check_price_for_convenience_order``（纯函数版）各复制一份,
    豁免分支曾双处同修（XTCS-024 实证漂移面）。

    语义:
    - 缺行情: 限价单在竞价/盘后固定价格时段豁免放行（BUG-XTC-104,
      价格约束由竞价机制与交易所价格笼子执行; 市价单 fail-close ——
      交易所竞价时段本就不受理市价单）;
    - G4-1/G4-2/G4-4 (执行域审计 2026-09-15) 两类显式豁免:
      ① 国债逆回购(204xxx/1318xx): 价格=利率, 无股票涨跌停带且日内波动常超
      ±10% —— 行情有无都跳过涨跌停校验, 价格合法性交柜台;
      ② ``allow_no_quote=True``: IPO/新债申购单(未上市标的无买一卖一行情,
      申购价=发行价不可议价) —— 仅由 ipo_subscription 显式传入; 深市申购
      代码=上市代码无法前缀探测, 故走参数而非代码段判定;
    - 其余缺行情/校验失败 → (False, reason) fail-close;
    - ``exempt_note``/``exempt_suffix``/``log_price`` 仅进豁免观测日志,
      两入口历史文案逐字保留。
    """
    from my_trader_pkg.adapters.common.a_share_market_rules import is_repo_instrument
    from my_trader_pkg.adapters.common.order_validators import validate_price
    from my_trader_pkg.market.market_data_view import get_market_data_view

    _is_repo = is_repo_instrument(str(instrument_id))
    quote = get_market_data_view().get_rich_quote(instrument_id)  # pragma: no mutate
    if quote is None:
        if _is_repo and order_type_str == "LIMIT":
            logger.info(
                "Gate2 逆回购限价单豁免%s: inst=%s price=%s side=%s (缺行情, 价格合法性交柜台)",
                exempt_note,
                instrument_id,
                log_price if log_price is not None else price,
                side_str,
            )
            return True, ""
        if allow_no_quote and order_type_str == "LIMIT":
            logger.info(
                "Gate2 申购限价单豁免%s: inst=%s price=%s side=%s%s (未上市标的申购, 发行价不可议价)",
                exempt_note,
                instrument_id,
                log_price if log_price is not None else price,
                side_str,
                exempt_suffix,
            )
            return True, ""
        if _is_auction_limit_exempt(order_type_str):
            # 放行留观测日志（竞价单频率有界不刷屏）。
            logger.info(
                "Gate2 竞价时段限价单豁免%s: inst=%s price=%s side=%s%s",
                exempt_note,
                instrument_id,
                log_price if log_price is not None else price,
                side_str,
                exempt_suffix,
            )
            return True, ""
        return False, f"价格校验缺少行情数据: {instrument_id} (fail-close)"

    if _is_repo:
        # 行情在场也跳过涨跌停带 —— 利率昨收×±10% 自算档对逆回购是错误口径。
        logger.info(
            "Gate2 逆回购价格校验豁免%s: inst=%s price=%s side=%s (利率品种, 交柜台)",
            exempt_note,
            instrument_id,
            log_price if log_price is not None else price,
            side_str,
        )
        return True, ""

    upper_limit = getattr(quote, "upper_limit", None)
    lower_limit = getattr(quote, "lower_limit", None)

    ok, reason = validate_price(
        order_price=price,
        quote=quote,
        upper_limit=upper_limit,
        lower_limit=lower_limit,
        order_type=order_type_str,
        side=side_str,
    )
    if not ok:
        return False, f"价格校验失败: {reason}"
    # R5-11 (2026-09-20): 连续竞价价格笼子本地预检（2% 与 0.1 元孰高）。
    # env 开关 MT_PRICE_CAGE_CHECK=0 可关；基准（买/卖一）缺失时放行
    # （柜台/交易所拒单兜底，预检不成为新 fail-close 源）；逆回购/申购
    # 已在上方豁免分支返回，不会走到这里。
    import os as _os

    if _os.environ.get("MT_PRICE_CAGE_CHECK", "1").strip() not in ("0", "false", "False"):
        from my_trader_pkg.adapters.common.order_validators import check_price_cage

        _bid = getattr(quote, "bid_price", None)
        _ask = getattr(quote, "ask_price", None)
        _bid_f = float(_bid) if _bid is not None else None
        _ask_f = float(_ask) if _ask is not None else None
        if price is not None and order_type_str == "LIMIT":
            cage_ok, cage_reason = check_price_cage(float(price), side_str, _bid_f, _ask_f)
            if not cage_ok:
                return False, f"价格笼子预检拒绝: {cage_reason}"
    return True, ""


class XtQuantRiskMixin:
    """风控 / 行情 Mixin，混入 XtQuantLiveExecClient。"""

    # mypy attr-defined 修复（2026-07-26，G-5 预存债）：声明宿主组合类
    # （XtQuantLiveExecClient / NT ExecutionClient）提供的成员——mixin 独立
    # 成文件后 mypy 无法跨组合关系解析，需显式声明；与兄弟文件
    # xttrader_lifecycle.py 的 `self._trader_reconnect_state` 用法一致。
    generate_order_rejected: Any
    _trader_reconnect_state: str

    @contextlib.contextmanager
    def with_data_lock(self):
        """状态锁上下文（对齐华鑫 with_data_lock 的调用方语义）.

        P2-17 (2026-08-11, T17 闭环): AlgoExecutor 切片节流钩子与共享
        SelfTrade guard 以 ``with_data_lock()`` 读 ``_pending_count_by_key``；
        xtquant 此前缺该方法 → run_hft_engine 节流钩子 AttributeError 兜底
        返回 0（按点照发）。测试桩无锁时退化为无操作上下文.
        """
        lock = getattr(self, "_state_lock", None)
        if lock is None:
            yield self
            return
        with lock:
            yield self

    @property
    def _cross_strategy_pending_count(self) -> dict[tuple[str, str], int]:
        """跨策略在途计数（BUG-XTC-102，XTC 一轮 2026-08-18）.

        共享 RiskRules guard 体读取 ``client._cross_strategy_pending_count``
        ``.get((instrument_id, side), 0)`` 喂 ``not_exceed_pending`` 类规则。
        xtquant 不另维护增量 dict（防与 ``_pending_count_by_key`` 漂移），
        而是按需从同锁保护的 ``_pending_count_by_key`` 聚合 —— 单一事实源，
        调用方（guard 体）已在 ``with_data_lock()`` 内读取，锁语义与华鑫一致。

        已知覆盖面限制（OBS-XTC-1）：``_pending_count_by_key`` 当前只由
        ``_register_algo_pending`` 维护（algo 切片维度，strategy_id 固定
        "submit-limit-HX"），NT 主路径策略单不计数 —— pending 维度规则按 0
        评估（宽松方向，与修复前「整条规则链不评估」相比仍是净收紧）；
        主路径计数接线属后续独立工作，不在本轮 P1 修复内强行铺开。
        """
        out: dict[tuple[str, str], int] = {}
        pc = getattr(self, "_pending_count_by_key", None)
        if not isinstance(pc, dict):
            return out
        for (iid, _sid, side), v in pc.items():
            key = (str(iid), str(side))
            out[key] = out.get(key, 0) + int(v)
        return out

    def _validate_order_price(
        self,
        order,
        side_str: str,
        order_type_str: str,
        ts_init: int,
        client_order_id,
    ) -> bool:
        """价格涨跌停校验（venue-agnostic，走 MarketDataView + validate_price）。

        限价单检查 price 在涨跌停范围内；市价单检查对手价未封板。
        缺行情或涨跌停数据时 fail-close（拒绝订单）。
        C-01: 外壳委托 _gate2_price_decision（单源）。
        """
        instrument_id = order.instrument_id  # pragma: no mutate

        price = None  # pragma: no mutate
        if hasattr(order, "price") and order.price is not None:
            price = getattr(
                order.price, "as_double", lambda: float(order.price)
            )()  # pragma: no mutate

        ok, reason = _gate2_price_decision(
            instrument_id,
            price,
            side_str,
            order_type_str,
            log_price=getattr(order, "price", None),
            exempt_note=" (无连续撮合簿行情)",
            exempt_suffix=" — 依赖交易所价格约束",
        )
        if not ok:
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=instrument_id,
                client_order_id=client_order_id,
                reason=reason,
                ts_event=ts_init,
            )
            return False

        return True  # pragma: no mutate

    def _check_price_for_convenience_order(
        self,
        instrument_id_str: str,
        price: float,
        side_str: str,
        order_type_str: str,
        *,
        allow_no_quote: bool = False,
    ) -> tuple[bool, str]:
        """BUG-T2 修复: 便捷接口 Gate 2 价格涨跌停校验（纯函数版，不依赖 NT order 对象）。

        便捷接口（submit_limit_order / submit_market_order）直接调用，
        无需构造 NT Order 对象。缺行情时 fail-close 拒单，与
        _validate_order_price 行为一致（C-01: 外壳委托 _gate2_price_decision）。

        G4-2 (执行域审计 2026-09-15): ``allow_no_quote`` —— IPO/新债申购单
        显式豁免缺行情 fail-close（未上市标的无买一卖一，申购价=发行价不可议价），
        仅由 ipo_subscription 传入。
        """
        from nautilus_trader.model import InstrumentId

        try:
            iid = InstrumentId.from_str(instrument_id_str)
        except Exception:
            return False, f"无效 instrument_id: {instrument_id_str}"

        return _gate2_price_decision(
            iid,
            price if price > 0 else None,
            side_str,
            order_type_str,
            log_price=price,
            exempt_note="(便捷链)",
            exempt_suffix="",
            allow_no_quote=allow_no_quote,
        )

    def _release_epg_on_local_reject(self, instrument_id_str: str, client_order_id: Any) -> None:
        """T-3 (audit 2026-07-24): 本地拒单（order_stock 异常 / oid<0 / 市价类型
        fail-close）时释放 Gate 3 EPG 预扣。柜台不会再发终态回调，不能依赖
        ``_release_epg_reserve``；幂等，找不到 key 时无操作。
        """
        if not instrument_id_str or client_order_id is None:
            return
        coid_val = getattr(client_order_id, "value", None) or str(client_order_id)
        if not coid_val:
            return
        for attr, method in (
            ("_engine_position_guard", "release"),
            ("_investment_restriction_validator", "release_pending_buy"),
        ):
            guard = getattr(self, attr, None)
            if guard is not None:
                try:
                    getattr(guard, method)(str(instrument_id_str), str(coid_val))
                except Exception as error:
                    logger.error("xtquant 本地拒单 %s 预占释放失败: %s", attr, error)

    def _mark_risk_reserves_submitted(self, instrument_id: str, client_order_id: Any) -> None:
        """提交前保护两种预占；RPC 超时也不能由 TTL 释放未知送达订单。"""
        coid = str(getattr(client_order_id, "value", None) or client_order_id)
        for attr in ("_engine_position_guard", "_investment_restriction_validator"):
            guard = getattr(self, attr, None)
            if guard is not None:
                guard.mark_order_active(str(instrument_id), coid)

    def has_unsettled_position(self, instrument_id: str) -> bool:
        """复用回调阶段状态，终态累计更正也必须等真实入账后解除保护。"""
        try:
            callback = self._xt_callback
        except AttributeError as exc:
            raise RuntimeError("交易回调状态尚未装配，不能确认仓位已结") from exc
        return callback is not None and callback.has_unsettled_position(instrument_id) is True

    def _pre_trade_risk_check(
        self,
        instrument_id_str: str,
        side: str,
        qty_int: int,
        limit_price: float = 0.0,  # pragma: no mutate
        order_type_str: str = "LIMIT",
        client_order_id: str = "",
        strategy_id: str = "",
        reserve_position: bool = True,
    ) -> tuple[bool, str]:
        """下单前风控检查，委托到 RiskPipeline 统一评估。

        沿袭华鑫适配器的架构：构建 ctx dict，由 RiskPipeline 按注册顺序
        依次执行所有 guard。guard 通过 ``_resolve_guard(ctx, ...)`` 从
        ``ctx["client"]`` 读取本 client 上注入的 guard 实例（None 则跳过）。

        ``reserve_position``（audit miniqmt round2 follow-up, 2026-05-29）：
        是否允许 EnginePositionGuard 预扣在途仓位（reserve）。NT 标准下单路径
        (``_submit_order``，coid 唯一) 缺省 True，保留 P0-B/S-001 并发预扣保护；
        便捷下单接口 (``submit_limit_order`` / ``submit_market_order``，无 NT
        order、占位 coid、且 xtquant 通道无 EPG release 接线) 传 False → ctx
        ``epg_reserve=False`` → EPG 只 check 不 reserve，避免占位 coid 同 symbol
        多笔"覆盖而非累加"(under-reserve) 或"预扣不释放"(leak)。详见
        ``risk_pipeline._check_epg``。check-only 不削弱硬上限/裸卖空/T+1 校验。

        注意：此方法会被 monkeypatch（测试注入 mock），签名需保持稳定。
        """
        from my_trader_pkg.adapters.common.risk_pipeline import (
            pre_trade_risk_check as _authoritative_check,
        )

        # 便捷接口(submit_limit_order/market_order)无 NT order → 无 client_order_id;
        # 生成合法占位过 ClientOrderId guard 格式校验(便捷单的真实标识是 xtquant
        # order_stock 返回的 oid). _submit_order 路径传入真实 NT client_order_id.value.
        _coid = str(client_order_id).strip()
        if not _coid:
            # R4-2 修复 (round4 audit): str.isalnum() 对中文/全角字母数字也返回 True
            # (如 '你'.isalnum()/'６'.isalnum() == True), 会让占位 coid 含非 ASCII →
            # 过不了 validate_client_order_id 的 ASCII-only 正则 ^[a-zA-Z0-9_-]+$ →
            # ClientOrderId guard 误拒(理由误导成"含非法字符"). 加 c.isascii() 只留 ASCII.
            _safe = "".join(c for c in str(instrument_id_str) if c.isalnum() and c.isascii())[:48]
            _coid = f"XTCONV-{_safe}" if _safe else "XTCONV-ORDER"

        # audit 2026-08-15（C 组预审 C-M4）：委托权威入口消复制漂移 —— 旧实现
        # 自建 pipeline 编排（含 P0-D D1 手动补的熔断前置），与 risk_pipeline.
        # pre_trade_risk_check 双实现；权威入口新增环节（_populate_irv_ctx_flags /
        # RECONCILING 拒单等）旧入口不会自动获得（漂移已发生过一次）。委托保留
        # 两处 xtquant 特有语义：市价单 price 传 None（金额 guard 内部取行情价，
        # C-M1 缓解）与便捷接口 epg_reserve=False check-only。
        # 熔断前置语义与旧 check_circuit_breaker 相同（均走 validate_circuit_breaker
        # try_acquire），无行为变化。
        return _authoritative_check(
            self,
            instrument_id_str=instrument_id_str,
            side=side,
            qty_int=qty_int,
            limit_price=(limit_price if limit_price > 0 else None),
            order_type_str=order_type_str,
            client_order_id=_coid,
            strategy_id=strategy_id,
            epg_reserve=reserve_position,
        )

    def _provide_rich_quote(self, instrument_id) -> Any | None:
        """为 MarketDataView 提供带涨跌停价的行情数据（来自 xtdata 快照）。

        _validate_order_price 和 RiskPipeline 的 Price/MarketSlippage/LimitBoard
        guard 均通过 MarketDataView.get_rich_quote() 获取行情。本方法作为
        ``rich_quote_provider`` 注册给 MarketDataView，从 xtdata 本地缓存
        查询最新快照和合约明细，构造包含 upper_limit/lower_limit 的 quote 对象。

        xtdata 未就绪或无数据时返回 None（调用方 fail-close）。
        """
        # 延迟导入避免循环依赖；运行时模块已完全加载。
        from my_trader_pkg.adapters.xtquant import xttrader_client as _client_mod

        # 已绑定的只读行情端口不能借用 BigQMT 执行桥作为行情 fallback。
        _data_port = vars(self).get("_data_port")
        # 双域 profile 的行情事实源必须是 MiniQMT xtdata；BigQMT RPC
        # DataPort 只承载执行域协议，不能作为风险价的隐式 fallback。
        if (
            _data_port is not None
            and vars(self).get("_data_profile", "")
            in {
                "miniquote_xtdata",
                "miniquote_xtdata_realtime",
                "miniqmt_xtdata",
            }
            and getattr(_data_port, "source_profile", "") != "miniquote_xtdata"
        ):
            logger.error("双域风险价拒绝使用 BigQMT DataPort（缺少 MiniQMT xtdata 行情源）")
            return None
        if _data_port is not None:
            from .bigqmt_rpc.data_port import BigQmtRpcDataPort

            if isinstance(_data_port, BigQmtRpcDataPort):
                return None
            if self._trader_reconnect_state != "CONNECTED":
                return None
            # XTAUD-D-03 同族防御（BigQMT 分支）：本函数经 Gate2 每单必走且被
            # async submit 在事件循环线程内同步调用；DataPort 的
            # snapshot_quote/get_instrument_detail 是同步 Redis RPC（单次上限
            # response_timeout_s=2s），半死连接下裸调两次可把事件循环冻住 ~4s。
            # 与 direct 分支同款 daemon 线程有界化：快照超时按缺价 fail-close
            # 拒单侧；detail 超时按 None（涨跌停不自算）继续。
            from my_trader_pkg.market.instrument_provider import (
                _DETAIL_RPC_TIMEOUT,
                _DETAIL_RPC_TIMEOUT_S,
                _bounded_rpc,
            )

            bigqmt_quote: Any | None = None
            try:
                code = _client_mod.resolve_xt_code(instrument_id)
                snapshot = _bounded_rpc(
                    lambda: _data_port.snapshot_quote(code),
                    _DETAIL_RPC_TIMEOUT_S,
                    "bigqmt-snapshot-quote",
                )
                if snapshot is _DETAIL_RPC_TIMEOUT:
                    _warn_throttled(
                        code,
                        "BigQMT DataPort snapshot_quote 超时 (Redis 疑半死), "
                        "本单 Gate2 按缺行情 fail-close",
                    )
                    return None
                quote = snapshot.quote
                if quote is None:
                    return None
                detail = _bounded_rpc(
                    lambda: _data_port.get_instrument_detail(code),
                    _DETAIL_RPC_TIMEOUT_S,
                    "bigqmt-instrument-detail",
                )
                if detail is _DETAIL_RPC_TIMEOUT:
                    _warn_throttled(
                        code,
                        "BigQMT DataPort get_instrument_detail 超时 (Redis 疑半死), 涨跌停不自算",
                    )
                    detail = None
                bid_price = float(quote.bid_price or 0)
                ask_price = float(quote.ask_price or 0)
                if bid_price <= 0 and ask_price <= 0:
                    return None
                timestamp_ns = int(quote.source_ts_ns or quote.recv_ts_ns or time.time_ns())
                # detail 可能因有界超时为 None：涨跌停不自算（None 传导至
                # _RichQuoteSnapshot，Gate2 按缺价 fail-close）。
                upper_limit = (
                    float(detail.upper_limit)
                    if detail is not None and detail.upper_limit is not None
                    else None
                )
                lower_limit = (
                    float(detail.lower_limit)
                    if detail is not None and detail.lower_limit is not None
                    else None
                )
                self._feed_price_limit_tracker(
                    code, float(quote.last_price), upper_limit, lower_limit, timestamp_ns
                )
                bigqmt_quote = _client_mod._RichQuoteSnapshot(
                    bid_price=bid_price,
                    ask_price=ask_price,
                    last_price=float(quote.last_price),
                    upper_limit=upper_limit if upper_limit and upper_limit > 0 else None,
                    lower_limit=lower_limit if lower_limit and lower_limit > 0 else None,
                    timestamp_ns=timestamp_ns,
                    high=None,
                    low=None,
                )
            except Exception as exc:
                _warn_throttled(str(instrument_id), f"BigQMT DataPort rich quote failed: {exc}")
            return bigqmt_quote

        if vars(self).get("_execution_port") is not None:
            # BigQMT 只负责执行；行情读取复用已显式装配的 MiniQMT 模块与
            # 进程唯一 Hub 的真实连接事实，不触发 SDK 探测、连接或交易构造。
            from . import xtdata_client as _data_client_mod
            from .connection_hub import get_hub

            if not _data_client_mod._XTDATA_AVAILABLE or not get_hub().is_connected():
                return None
            _xtdata = _data_client_mod.xtdata
        else:
            if (
                not _client_mod._XTDATA_AVAILABLE or self._trader_reconnect_state != "CONNECTED"
            ):  # pragma: no mutate
                return None
            if not _client_mod._xtdata_local_connected:
                return None
            _xtdata = _client_mod.xtdata
        try:
            code = _client_mod.resolve_xt_code(instrument_id)  # pragma: no mutate
        except Exception:
            return None

        # XTAUD-D-03 (上线前终审 2026-08-21): 下单热路径裸调 SDK 同步 RPC 有界化 ——
        # BUG-XTD-304 族 (get_instrument_detail 挂死请求线程) 的第四调用点:
        # 半死连接下裸调无限期挂起 → 冻住引擎事件循环 (Gate2 每单必走)。
        # 改走 instrument_provider 有界 helper (daemon 线程 + join 3s);
        # 超时哨兵按 detail=None 处理 —— 名称不可得则不按非 ST 自算涨跌停
        # （主板 *ST 真实 ±5%，空名 is_st=False 会错成 ±10%），Gate2 缺价 fail-close。
        from my_trader_pkg.market.instrument_provider import (
            _DETAIL_RPC_TIMEOUT,
            _get_instrument_detail_bounded,
        )

        try:
            detail = _get_instrument_detail_bounded(_xtdata, code)
            if detail is _DETAIL_RPC_TIMEOUT:
                _warn_throttled(
                    code,
                    f"xtquant _provide_rich_quote get_instrument_detail({code}) 超时 "
                    "(SDK 疑半死), 名称不可得，涨跌停不自算",
                )
                detail = None
        except Exception:
            detail = None  # pragma: no mutate

        upper_limit = None  # pragma: no mutate
        lower_limit = None  # pragma: no mutate
        if detail is not None:
            try:
                upper_limit = float(detail.get("UpStopPrice", 0) or 0)
                lower_limit = float(detail.get("DownStopPrice", 0) or 0)
            except (TypeError, ValueError):
                logger.debug("涨跌停价转换失败按无界继续: code=%r", code, exc_info=True)
                pass
        # R4-3 修复 (round4 audit): 旧逻辑"任一缺失→双价都置 None"会在仅一边缺失时
        # 连有效的另一边一起丢(如 detail 只给 UpStopPrice、DownStopPrice 缺)→ 封板/价格
        # 保护对**两个方向**整体失效. 改为逐价独立判定: 只把无效(None/<=0)的那一边置 None,
        # 保留有效的另一边, 使涨/跌任一方向的保护不因另一边缺失而连带失效.
        upper_limit = upper_limit if (upper_limit is not None and upper_limit > 0) else None
        lower_limit = lower_limit if (lower_limit is not None and lower_limit > 0) else None

        try:
            # XTAUD-D-03: get_full_tick 同款有界化。超时哨兵按 tick_data=None
            # 处理 → bid/ask=0 → 本函数返回 None → Gate2 fail-close 拒单
            # (安全侧: 宁拒不挂)。
            from my_trader_pkg.market.instrument_provider import _get_full_tick_bounded

            tick_data = _get_full_tick_bounded(_xtdata, [code])
            if tick_data is _DETAIL_RPC_TIMEOUT:
                _warn_throttled(
                    code,
                    f"xtquant _provide_rich_quote get_full_tick({code}) 超时 "
                    "(SDK 疑半死), 本单 Gate2 按缺行情 fail-close",
                )
                tick_data = None
        except Exception:
            tick_data = None  # pragma: no mutate

        bid_price = 0.0  # pragma: no mutate
        ask_price = 0.0  # pragma: no mutate
        last_price = 0.0  # pragma: no mutate
        day_high: float | None = None  # pragma: no mutate
        day_low: float | None = None  # pragma: no mutate
        # 快照时间戳兜底 = 查询时刻; tick 命中时被下方真实交易所时间覆盖
        timestamp_ns = int(time.time() * 1e9)  # pragma: no mutate

        if tick_data and code in tick_data:
            td = tick_data[code]  # pragma: no mutate
            # AHT-02 补修 (PR-3490 复审 2026-08-17): 时间戳必须取 tick 的
            # 交易所事件时间 (``time`` ms, 经唯一权威实现 _parse_xt_tick_time_ns
            # 转 ns), 不得恒用查询时刻 now —— 恒 now 会让 engine_assembly 盘后
            # 收盘价新鲜度校验在本通道恒通过, 停牌/无成交标的仍以前一日
            # lastPrice 快照申报。解析失败(缺 time/非法值)维持 now 兜底。
            from my_trader_pkg.adapters.xtquant.xtdata_converter import _parse_xt_tick_time_ns

            _tick_ts_ns = _parse_xt_tick_time_ns(td)  # pragma: no mutate
            if _tick_ts_ns > 0:
                timestamp_ns = _tick_ts_ns  # pragma: no mutate
            # 今日最高/最低(当日累计); <=0 视为无效置 None(集合竞价前/停牌)
            with contextlib.suppress(TypeError, ValueError):
                _h = float(td.get("high", 0) or 0)
                day_high = _h if _h > 0 else None
            with contextlib.suppress(TypeError, ValueError):
                _l = float(td.get("low", 0) or 0)
                day_low = _l if _l > 0 else None
            # DQ-XTC-046 Phase1(2026-08-19 裁决实施): 真机实证
            # get_instrument_detail 的 UpStopPrice/DownStopPrice 恒 None ——
            # Gate2/LimitBoard/TWAP/tracker 整链失效。用 tick lastClose 昨收 x
            # 板块系数自算缺失侧(仅补 None 的一侧, detail 有效侧保留柜台权威)。
            if upper_limit is None or lower_limit is None:
                _pre_close = 0.0
                with contextlib.suppress(TypeError, ValueError):
                    _pre_close = float(td.get("lastClose", 0) or 0)
                # detail 超时/缺失时名称不可得，不得按 is_st=False 自算主板 ±10%。
                if _pre_close > 0 and isinstance(detail, dict):
                    _name = str(detail.get("InstrumentName") or "")
                    from my_trader_pkg.adapters.common.a_share_market_rules import (
                        compute_price_limits,
                        is_st_by_name,
                    )

                    _up, _low = compute_price_limits(code, _pre_close, is_st=is_st_by_name(_name))
                    if upper_limit is None:
                        upper_limit = _up
                    if lower_limit is None:
                        lower_limit = _low
            # 除权日校验(2026-06-30 实盘日志暴露): xtdata get_full_tick 的 high/low
            # 当日累计、**除权日不除权**, 而 upper_limit/lower_limit 已除权
            # (get_instrument_detail UpStopPrice/DownStopPrice)。除权日(如 10 送 10)
            # 前一日收盘 107, 除权后基准 ~53.5, 但 high 仍报 107 → 策略 _today_high
            # 被污染为 107 → drawdown 误判 50% 深度回撤。high>upper_limit 或
            # low<lower_limit 判为除权未除权脏数据置 None。
            if (
                day_high is not None and upper_limit is not None and day_high > upper_limit
            ):  # pragma: no mutate
                day_high = None  # pragma: no mutate
            if (
                day_low is not None and lower_limit is not None and day_low < lower_limit
            ):  # pragma: no mutate
                day_low = None  # pragma: no mutate

            # A-A3 修复 (audit 2026-05-29): get_full_tick 既可能返回 flat key
            # ("bidPrice[0]") 也可能返回 list 形式 ("bidPrice": [p0, ...]).
            # 旧实现仅认 flat key, SDK 升级到 list 形式后 bid/ask 取 0 →
            # 下单链路 RiskPipeline 拿 None quote 全部 fail-close (silent block).
            # 对齐 xtdata_converter 的 list/flat 双兼容.
            def _first_level(flat_key: str, list_key: str) -> float:
                v = td.get(flat_key)
                if v is None:
                    arr = td.get(list_key)
                    if isinstance(arr, (list, tuple)) and arr:
                        v = arr[0]
                try:
                    return float(v or 0)
                except (TypeError, ValueError):
                    return 0.0

            bid_price = _first_level("bidPrice[0]", "bidPrice")
            ask_price = _first_level("askPrice[0]", "askPrice")
            with contextlib.suppress(TypeError, ValueError):
                last_price = float(td.get("lastPrice", 0) or 0)

        # XA-G7-03 (适配层审计 20260915): 双边皆空 = 无有效行情(维持 None → Gate2
        # fail-close); **单边**空 = 封板数据形态(跌停封死 bid1=0 / 涨停封死 ask1=0,
        # tick 本身有效, 官方数据形态同 converter A-A3 空档报 0) —— 放行部分边快照:
        # 限价单走涨跌停区间校验(validate_price 限价路径不依赖双边价), 跌停限价卖/
        # 涨停限价买不再被误当「无行情」fail-close 拒绝(极端行情退出通道被自己的
        # 闸门掐断); 市价单对手价检查在 validate_price 市价路径内正确拒绝封板侧。
        if bid_price <= 0.0 and ask_price <= 0.0:
            return None

        snapshot = _client_mod._RichQuoteSnapshot(
            bid_price=bid_price,
            ask_price=ask_price,
            last_price=last_price,
            upper_limit=upper_limit,
            lower_limit=lower_limit,
            timestamp_ns=timestamp_ns,
            high=day_high,
            low=day_low,
        )
        # audit 2026-08-15（D 组预审 D-6）：喂 price_limit_tracker —— 旧实现 xtquant
        # 不喂数（华鑫 quote_cache 是唯一喂数方），xtquant 通道 tracker 状态恒空。
        self._feed_price_limit_tracker(
            str(instrument_id), last_price, upper_limit, lower_limit, timestamp_ns
        )
        return snapshot

    @staticmethod
    def _feed_price_limit_tracker(
        instrument_id_str: str,
        last_price: float,
        upper_limit: float | None,
        lower_limit: float | None,
        timestamp_ns: int = 0,
    ) -> None:
        """把 xtdata 快照的涨跌停状态喂给 price_limit_tracker（D-6）。

        涨跌停价缺失（None）时跳过——tracker 自身对非法价有 fail-closed 防御，
        且 pipeline 的 LimitBoard guard 经 MDV rich quote 仍在生效（封板保护不缺）。
        """
        if upper_limit is None or lower_limit is None:
            return
        try:
            from my_trader_pkg.risk.price_limit_tracker import get_price_limit_tracker

            get_price_limit_tracker().update(
                instrument_id_str,
                last_price=float(last_price or 0),
                upper_limit=float(upper_limit),
                lower_limit=float(lower_limit),
                timestamp_ns=int(timestamp_ns or 0),
            )
        except Exception as _tracker_e:
            logger.debug("xtquant 喂 price_limit_tracker 失败 (non-fatal): %s", _tracker_e)

    def _build_self_trade_context(
        self, instrument_id: str, side: str, strategy_id: str = ""
    ) -> dict[str, Any]:
        """venue-agnostic 自成交防护上下文（P0-1 移植，2026-08-11）.

        从 NT Cache 活跃订单枚举同标的挂单（复用官方 Cache 权威源，不新增
        平行状态表）：

        - ``pending_count``: 同策略同方向未决单数；
        - ``cross_pending_count``: 跨策略同方向未决单总数；
        - ``opposite_pending_orders``: 反向未决单 ``[{"price", "side"}]``；
        - ``max_pending`` / ``max_cross_pending``: 客户端可配上限（缺省 3/5）。

        任何异常 → 返回 ``{"error": ...}``（RiskPipeline 侧 fail-closed 拒单）。
        """
        cache = getattr(self, "_cache", None)
        if cache is None:
            return {"error": "no cache"}
        orders: list[Any] = []
        try:
            _orders_open = getattr(cache, "orders_open", None)
            if callable(_orders_open):
                orders = list(_orders_open())
            elif hasattr(cache, "orders"):
                orders = [o for o in cache.orders() if getattr(o, "is_open", False)]
        except Exception as e:
            return {"error": f"orders_open failed: {e}"}

        target_iid = str(instrument_id)
        target_side = str(side).upper().rsplit(".", 1)[-1]
        target_strategy = str(strategy_id)
        same = 0
        cross = 0
        opposite: list[dict[str, Any]] = []
        for o in orders:
            # audit 2026-08-15（SAST B112 收口）：getattr 安全取值替代 try/except-continue
            # —— 解析失败的订单条目按空值处理，落入下方 != target_iid 分支跳过（语义等价）。
            o_iid = str(getattr(getattr(o, "instrument_id", None), "value", "") or "")
            if o_iid != target_iid:
                continue
            try:
                o_side = str(getattr(o.side, "name", o.side)).upper().rsplit(".", 1)[-1]
            except Exception:
                o_side = ""
            o_strategy = str(getattr(getattr(o, "strategy_id", None), "value", "") or "")
            if o_side == target_side:
                if target_strategy and o_strategy == target_strategy:
                    same += 1
                cross += 1
                continue
            px: float | None = None
            try:
                _p = getattr(o, "price", None)
                if _p is not None:
                    _px = getattr(_p, "as_double", None)
                    px = float(_px()) if callable(_px) else float(_p)
                    if px <= 0:
                        px = None
            except Exception:
                px = None
            opposite.append({"price": px or 0.0, "side": o_side})
        return {
            "pending_count": same,
            "cross_pending_count": cross,
            "opposite_pending_orders": opposite,
            "max_pending": int(getattr(self, "_max_self_trade_pending", 3) or 3),
            "max_cross_pending": int(getattr(self, "_max_cross_self_trade_pending", 5) or 5),
        }
