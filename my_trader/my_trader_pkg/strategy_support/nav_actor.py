"""实时 NAV 估算 Actor

NautilusTrader Actor，订阅持仓事件，周期性从 MarketDataView 读取行情计算并发布 NAV 快照.

P08 持仓视图统一: 不再维护独立 ``_positions`` 副本，
仓位数据统一从 ``PositionStore`` 读取，确保与其它模块共享同一份仓位视图.

架构
----
::

    NAVActor (NT Actor)
    ├── 订阅 MessageBus: events.position.*
    ├── 周期性（默认 2s）从 MarketDataView 读取最新行情
    ├── 从 PositionStore 获取持仓 → 转为 PositionHolding 列表
    ├── 调用 NAVEstimator.compute_snapshot()
    └── 通过 EventBridge 发布 EVT_NAV_UPDATE → IPC → Web 前端

与 :class:`NautilusBridgeActor` 的关系：
- BridgeActor 负责订单/持仓/行情事件转 IPC（数据面）
- NAVActor 负责 NAV 估算（计算面），使用 BridgeActor 的 IPC 通道发布
- 两者独立注册到 TradingNode，解耦

环境变量
--------
- ``MT_NAV_ENABLED``           : 是否启用 NAV 估算（默认 "1"）
- ``MT_NAV_UPDATE_INTERVAL``   : NAV 更新间隔（秒，默认 2.0）
- ``MT_NAV_PUBLISH_INTERVAL``  : IPC 发布间隔（秒，默认 2.0，0=每次计算都发）
- ``MT_NAV_TOTAL_UNITS``       : 总份额（默认 1_000_000）
"""

from __future__ import annotations

import asyncio
import logging
import math
import threading
from types import MappingProxyType
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.market.market_data_view import get_market_data_view
from .nav_estimator import NAVEstimator, PositionHolding, get_nav_estimator
from my_trader_pkg.position.position_source_of_truth import get_position_store
from my_trader_pkg.position.position_tracker import get_avg_cost
from my_trader_pkg.risk.valuation_model import ValuationEngine, get_valuation_engine

# D-16 收敛 (2026-05-09): 走 ConfigManager (schema: nav.*).
from my_trader_pkg.configs import get_config as _get_config

logger = logging.getLogger(__name__)


# 延迟导入，避免 nautilus_trader 未安装时启动失败
_NT_ACTOR_BASE: type = object
_NAUTILUS_OK = False
try:
    from nautilus_trader.common import DataActor as _NTActorBase

    _NT_ACTOR_BASE = _NTActorBase
    _NAUTILUS_OK = True
except ImportError:
    logger.debug("nav_actor: nautilus 不可用, 占位基类降级: %r", _NAUTILUS_OK, exc_info=True)


class NAVActorConfig:
    """NAV Actor 配置（非 frozen dataclass，支持环境变量覆盖）."""

    def __init__(
        self,
        update_interval: float | None = None,
        publish_interval: float | None = None,
        total_units: float | None = None,
        enabled: bool | None = None,
    ) -> None:
        _cfg = _get_config()
        self.update_interval = update_interval or _cfg.get_float("nav.update_interval", 2.0)
        self.publish_interval = publish_interval or _cfg.get_float("nav.publish_interval", 2.0)
        self.total_units = total_units or _cfg.get_float("nav.total_units", 1_000_000.0)
        self.enabled = enabled if enabled is not None else _cfg.get_bool("nav.enabled", True)


class NAVActor(_NT_ACTOR_BASE):
    """实时 NAV 估算 Actor.

    注册到 NautilusTrader TradingNode，订阅 MessageBus 持仓事件，
    周期性从 MarketDataView 读取行情计算并发布 NAV 快照.

    P08: 不再维护独立 ``_positions`` 副本, 所有仓位数据从
    ``PositionStore`` 读取.

    Parameters
    ----------
    config : NAVActorConfig
        配置实例.
    bridge : Any, optional
        EventBridge 实例（通过其 _ipc 发布事件）.若为 None 则不发布 IPC 事件.
    valuation_engine : ValuationEngine | None
        估值引擎实例.
    nav_estimator : NAVEstimator | None
        NAV 估算器实例.
    """

    def __new__(cls, *args: Any, **kwargs: Any) -> NAVActor:
        """把扩展入参留给 ``__init__``，只把 ``config`` 透传给基类 ``__new__``.

        rc8 的 ``nautilus_trader.common.DataActor`` 是 Rust 扩展类型，其生成的
        ``__new__`` 只接受 ``config``。而本类构造器还声明了 ``bridge`` /
        ``valuation_engine`` / ``nav_estimator``，若直接透传会让
        ``DataActor.__new__() got an unexpected keyword argument 'bridge'``
        中断装配（engine_assembly 正是用 ``_NAVActor(bridge=bridge)`` 构造）。
        """
        config = kwargs.get("config", args[0] if args else None)
        return super().__new__(cls, config)

    def __init__(
        self,
        config: NAVActorConfig | None = None,
        bridge: Any = None,
        valuation_engine: ValuationEngine | None = None,
        nav_estimator: NAVEstimator | None = None,
    ) -> None:
        if _NAUTILUS_OK:
            super().__init__()
        self._cfg = config or NAVActorConfig()
        self._bridge = bridge
        self._valuation_engine = valuation_engine or get_valuation_engine()
        self._estimator = nav_estimator or get_nav_estimator()

        self._lock = threading.Lock()
        self._store = get_position_store()
        self._cash_balance: float = 0.0
        self._estimated_fees: float = 0.0
        self._liabilities: float = 0.0
        self._account_id: str = ""
        # 架构 deferred B-5 (2026-08-15 闭环): 每 N 次 NAV 更新重算一次预估费用
        # (CommissionManager 口径)，避免历史实现 _estimated_fees 恒 0。
        self._fee_recompute_every_n: int = 10
        # R3-5 (2026-06-23): 通道标识. "XTQUANT"→PA共享缓存; ""/"HUAXIN"→provider.
        self._channel: str = ""

        self._update_task: asyncio.Task | None = None
        self._publish_count: int = 0
        self._update_count: int = 0
        self._last_publish_time: float = 0.0
        self._started: bool = False

        if not self._cfg.enabled:
            logger.info("NAVActor 已禁用（MT_NAV_ENABLED != 1）")

    # ------------------------------------------------------------------
    # NautilusTrader 生命周期
    # ------------------------------------------------------------------

    def on_start(self) -> None:
        if not _NAUTILUS_OK or not self._cfg.enabled:
            return

        loop = asyncio.get_running_loop()
        self._update_task = loop.create_task(self._nav_update_loop())
        self._started = True

        # NT 1.226.0 的 Component.log 是 cython 版，info(self, message, color=...)
        # 不接受 stdlib logging 风格的 *args；得先 f-string 拼好.
        msg = (
            f"NAVActor 已启动 | interval={self._cfg.update_interval:.1f}s "
            f"publish_interval={self._cfg.publish_interval:.1f}s"
        )
        if hasattr(self, "log"):
            self.log.info(msg)
        else:
            logger.info(msg)

    def on_stop(self) -> None:
        if not _NAUTILUS_OK or not self._cfg.enabled:
            return

        self._started = False
        if self._update_task is not None:
            self._update_task.cancel()
            self._update_task = None

        logger.info(
            "NAVActor 已停止 | updates=%d publishes=%d", self._update_count, self._publish_count
        )

    # ------------------------------------------------------------------
    # MessageBus 事件处理
    # ------------------------------------------------------------------

    def _on_quote_event(self, event: Any) -> None:
        """C-10 收敛: 不再维护本地 ``_latest_quotes`` 副本.

        NAV 估值统一通过 ``MarketDataView.get_price()`` /
        ``MarketDataView.get_rich_quote()`` 获取行情，
        本方法保留作为向后兼容的 no-op 入口.
        """

    # ------------------------------------------------------------------
    # 状态注入（供外部在 Actor 外部更新）
    # ------------------------------------------------------------------

    def update_cash_balance(self, balance: float) -> None:
        """手动注入现金余额（紧急 override / 测试用）.

        正常生产链路下，``_compute_and_publish`` 会通过
        ``_refresh_cash_balance_from_provider`` 自动从全局 ``FundQueryProvider``
        拉取，无需外部调用本方法.
        """
        with self._lock:
            self._cash_balance = balance

    def _refresh_cash_balance_from_provider(self) -> None:
        """从全局 ``FundQueryProvider`` 单例拉取最新可用 + 冻结资金.

        - 现金口径取 ``available_fund + frozen_fund`` ——冻结部分虽不可下单使用，
          但仍属本账户资产，纳入 NAV 总资产计算.
        - provider 未激活 / 返回空数据 / 调用异常时静默跳过，
          ``_cash_balance`` 保持上次成功值（避免 NAV 闪跳）.
        - 同步调用，预期 < 100ms；NAV 周期 2s，可接受.

        D-26 收敛 (2026-05-09): 拉到的 balance 同时推送给 ``PortfolioAccess``
        作为共享缓存 — 让 execution_* / funds_transfer 等模块通过
        ``PortfolioAccess.get_cash_balance()`` 复用, 避免重复柜台查询.
        """
        try:
            from my_trader_pkg.adapters.common.fund_query import get_fund_query_provider

            provider = get_fund_query_provider()
            if provider is None or not getattr(provider, "is_available", False):
                return
            account_id = ""
            with self._lock:
                account_id = self._account_id
            balance = provider.query_fund_balance(account_id)
            timestamp = getattr(balance, "timestamp", None)
            if not timestamp:
                return
            # P1-21（2026-10-18）：三参 getattr 的假值默认收敛为显式 None 判读。
            # 语义以**旧可观测行为**为准（AUDIT-8586 裁决，禁止用 0.0 静默覆盖资金字段）：
            #   - 字段缺失（hasattr False）→ 旧默认 0.0，照常更新 cash；
            #   - 字段存在但为 None → 旧路径 ``float(None)`` 抛 TypeError 被本函数外层
            #     except 捕获，效果 = 不更新 ``_cash_balance``、不推送 PA（保留上次成功值）。
            # 此处显式复刻该降级并补 WARNING 留痕（旧路径只有 debug 级日志）。
            frozen_fund_raw = getattr(balance, "frozen_fund", None)
            if frozen_fund_raw is None:
                if hasattr(balance, "frozen_fund"):
                    logger.warning(
                        "NAVActor: frozen_fund 不可用（None），保留上次 cash 且不推送 PA"
                        "（P1-21：等价于旧路径 float(None) 的 TypeError 降级，不按 0.0 覆盖）"
                    )
                    return
                frozen_fund_raw = 0.0
            cash = float(balance.available_fund) + float(frozen_fund_raw)
            # A3-RF-1 同根修复 (audit/glm52-fleet-risk_funds-20260620): 柜台返回
            # NaN/Inf 时 fail-closed cash=0.0, 不传播到 NAV 快照 (IPC + DB 持久化).
            # 风控走 PA.get_cash_balance/get_total_equity (已独立 isfinite 防御),
            # 但 NAVActor._cash_balance 经 _compute_and_publish → NavSnapshotRepo
            # → Web Monitor 展示 + DB 持久化, NaN 会损坏运维数据. 与 PA 口径一致.
            if not math.isfinite(cash):
                logger.warning(
                    "[A3-RF-1] NAVActor: 资金字段非有限值 (available=%s, frozen=%s), "
                    "cash 置 0.0 (fail-closed) — 不传播 NaN/Inf 到 NAV 快照",
                    getattr(balance, "available_fund", None),
                    getattr(balance, "frozen_fund", None),
                )
                cash = 0.0
            with self._lock:
                self._cash_balance = cash

            # D-26: 推送给 PortfolioAccess 共享缓存. 失败不阻塞 NAV 计算.
            try:
                from my_trader_pkg.position.portfolio_access import PortfolioAccess

                PortfolioAccess.get_instance().set_fund_balance(balance, account_id=account_id)
            except Exception as e:
                logger.debug("NAVActor 推送 PortfolioAccess.set_fund_balance 失败: %s", e)
        except Exception as e:
            logger.debug("NAVActor 现金余额刷新失败: %s", e)

    def update_account_id(self, account_id: str) -> None:
        with self._lock:
            self._account_id = account_id

    def update_channel(self, channel: str) -> None:
        """R3-5 (2026-06-23): 设置 NAVActor 服务的柜台通道.
        "XTQUANT"→PA共享缓存; ""/"HUAXIN"/"CTP"→FundQueryProvider.
        """
        self._channel = str(channel or "").strip().upper()

    def _refresh_cash_balance_from_portfolio_access(self) -> None:
        """R3-5: xtquant 通道专用 — 从 PortfolioAccess 共享缓存读资金, 不触发 provider fallback."""
        try:
            from my_trader_pkg.position.portfolio_access import PortfolioAccess

            account_id = ""
            with self._lock:
                account_id = self._account_id
            pa = PortfolioAccess.get_instance()
            slot_key = getattr(pa, "_default_account_id", "") or account_id or "default"
            with pa._fund_lock:
                slot = getattr(pa, "_fund_slots", {}).get(slot_key)
            if slot is None or slot.balance is None:
                return
            balance = slot.balance
            available = float(getattr(balance, "available_fund", None) or 0.0)
            frozen = float(getattr(balance, "frozen_fund", None) or 0.0)
            cash = available + frozen
            if not math.isfinite(cash):
                cash = 0.0
            with self._lock:
                self._cash_balance = cash
        except Exception as e:
            logger.debug("NAVActor (xtquant) 从 PortfolioAccess 读资金失败: %s", e)

    def update_liabilities(self, liabilities: float) -> None:
        with self._lock:
            self._liabilities = liabilities

    def update_estimated_fees(self, fees: float) -> None:
        """显式设置预估费用（保留向后兼容）.

        新代码应使用 :meth:`recompute_estimated_fees_from_positions`
        让 NAV 自动从中央 ``CommissionManager`` 估算，避免外部传值漂移.
        """
        with self._lock:
            self._estimated_fees = fees

    def recompute_estimated_fees_from_positions(
        self,
        positions: list[PositionHolding] | None = None,
        side_for_estimate: str = "SELL",
    ) -> float:
        """C-07 收敛（2026-05-07）：用中央 ``CommissionManager`` 估算费用.

        旧实现 NAV 完全依赖调用方手动 ``update_estimated_fees(fees)`` 传入数值，
        多数 caller 直接传 0 或经验值，与实盘 ``CommissionManager`` 漂移.
        新接口按当前持仓 + 行情视图（MarketDataView）计算"如果这一刻把所有
        持仓全部卖出（或按 ``side_for_estimate`` 指定方向）需要付的总费用"，
        并把结果写回 ``self._estimated_fees`` 同时返回.

        Parameters
        ----------
        positions : list[PositionHolding] | None
            待估值的持仓清单；缺省时由 ``_build_position_holdings`` 从 PositionStore 取.
        side_for_estimate : str
            视为按哪个方向计算交易费（默认 SELL，因为 SELL 含印花税最坏情形）.

        Returns
        -------
        float
            估算后的总费用（含佣金 + 印花税 + 过户费）.

        Notes
        -----
        - 复用 ``configs/commission.CommissionManager.estimate_total``，
          口径与实盘 / 回测 / 风控完全一致；
        - 价格优先用 ``MarketDataView``（唯一权威源）；
        - 单标的估算异常不影响整体（个体 fee=0 计入但记 debug 日志）；
        - 降级语义（PR#3385 审计 F-003, 2026-08-16）：依赖不可用（import 失败 /
          持仓构建异常）或任一持仓行情缺失时，**不落盘、返回旧估算** ——
          避免 B-5 周期重算把 ``_estimated_fees`` 清零导致 NAV 口径跳变/高估
          （与 ``_build_quotes``「缺行情跳过本周期」语义一致）.
        """
        try:
            from my_trader_pkg.adapters.common.execution_shared import _classify_instrument
            from my_trader_pkg.configs.commission import get_commission_manager
        except Exception as e:
            logger.warning(
                "[C-07] CommissionManager / _classify_instrument 不可用，降级保持旧估算: %s",
                e,
            )
            with self._lock:
                return self._estimated_fees

        if positions is None:
            try:
                positions = self._build_position_holdings()
            except Exception:
                logger.exception("[C-07] _build_position_holdings 异常，降级保持旧估算")
                with self._lock:
                    return self._estimated_fees

        quotes = self._build_quotes(positions)
        mgr = get_commission_manager()
        total_fee = 0.0
        missing_quote = False
        for pos in positions:
            sym = pos.symbol
            qty = abs(int(pos.net_qty))
            if qty <= 0:
                continue
            price = quotes.get(sym)
            if price is None or price <= 0:
                # 行情缺失的标的费用无法估算 —— 部分落盘会让总费用骤降
                # (NAV 高估), 本周期整体不落盘、保持旧估算 (F-003 口径).
                missing_quote = True
                continue
            try:
                turnover = float(price) * qty
                # A-07 收敛 (2026-05-09): 走 ExchangeResolver.try_from_instrument_id
                # 替代手写 endswith fallback, 让北交所 (.BJ/.BSE) 也被正确识别.
                from my_trader_pkg.adapters.common.exchange_resolver import ExchangeResolver

                _ident = ExchangeResolver.try_from_instrument_id(sym)
                market_id = _ident.market_id if _ident is not None else "1"
                security_id = sym.split(".")[0] if "." in sym else sym
                inst_class = _classify_instrument(security_id, market_id)
                fee = mgr.estimate_total(turnover, side_for_estimate, inst_class, market_id)
                total_fee += float(fee)
            except Exception:
                logger.debug(
                    "[C-07] 单标的费用估算失败 sym=%s qty=%s price=%s",
                    sym,
                    qty,
                    price,
                    exc_info=True,
                )

        if missing_quote and positions:
            # 任一非零持仓缺行情 → 本周期不落盘（空仓 positions=[] 时
            # total_fee=0 是正确终态, 正常写回）.
            with self._lock:
                return self._estimated_fees

        with self._lock:
            self._estimated_fees = total_fee
        return total_fee

    # ------------------------------------------------------------------
    # 周期性 NAV 更新循环
    # ------------------------------------------------------------------

    @property
    def latest_quotes(self) -> MappingProxyType:
        """C-10 收敛: 委托到 ``MarketDataView`` 获取最新行情快照.

        不再维护本地 ``_latest_quotes`` 副本，所有行情查询统一走
        ``MarketDataView``（权威源）。返回只读映射以保持向后兼容.
        """
        from my_trader_pkg.market.market_data_view import get_market_data_view

        mdv = get_market_data_view()
        snapshot: dict[str, float] = {}
        try:
            positions = self._store.snapshot()  # type: ignore[attr-defined]
            for pos in positions:
                price = mdv.get_price(pos.symbol)
                if price is not None:
                    snapshot[pos.symbol] = float(price)
        except Exception:
            logger.debug("nav_actor: 取行情失败, 部分快照: %r", type(self._store), exc_info=True)
        return MappingProxyType(snapshot)

    def _build_quotes(self, positions: list[PositionHolding]) -> dict[str, float]:
        """构造估值用 quotes 字典 (C-10 彻底收敛 2026-05-08).

        旧实现通过三级回退（NT Cache → rich_quote → 本地 _latest_quotes）
        获取行情，违反 MarketDataView 唯一权威源原则.

        新实现**仅**通过 ``MarketDataView`` 查询，不再维护本地行情副本:
          1) ``MarketDataView.get_price()`` —— NT Cache 标准路径
          2) ``MarketDataView.get_rich_quote()`` —— 华鑫/Paper rich provider

        MarketDataView 未就绪时返回空字典（NAV 估值跳过本周期）.
        """
        mdv = get_market_data_view()
        quotes: dict[str, float] = {}
        for pos in positions:
            fp: float | None = None
            price = mdv.get_price(pos.symbol)
            if price is not None:
                fp = float(price)
            else:
                rq = mdv.get_rich_quote(pos.symbol)
                if rq is not None:
                    last_px = getattr(rq, "last_price", None)
                    if last_px is not None and math.isfinite(last_px) and last_px > 0:
                        fp = float(last_px)
                    else:
                        bid = getattr(rq, "bid_price", None)
                        ask = getattr(rq, "ask_price", None)
                        if bid is not None and ask is not None and bid > 0 and ask > 0:
                            fp = (float(bid) + float(ask)) / 2.0
                        elif bid is not None and bid > 0:
                            fp = float(bid)
                        elif ask is not None and ask > 0:
                            fp = float(ask)
            if fp is not None and math.isfinite(fp) and fp > 0:
                quotes[pos.symbol] = fp
        return quotes

    async def _nav_update_loop(self) -> None:
        while self._started:
            try:
                await asyncio.sleep(self._cfg.update_interval)
                started: bool = self._started
                if not started:
                    break
                self._compute_and_publish()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.warning("NAVActor 更新循环异常: %s", e)

    def _sync_positions_from_nt(self) -> None:
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        pa = PortfolioAccess.get_instance()
        if not pa.is_ready:
            try:
                portfolio = getattr(self, "portfolio", None)
                if portfolio is not None:
                    pa.set_portfolio_ref(
                        lambda: portfolio,
                        snapshot_ready=lambda: self.is_running,
                        cache_ref=lambda: self.cache,
                    )
                # R3-D6 修复 (2026-06-17): NT 1.227.0 Portfolio 不再暴露 cache/_cache
                # 属性, _iter_portfolio_positions 走 portfolio.cache 回退路径会拿不到
                # cache → 返回空 → NAV 漏算持仓市值. 直接注入 Actor.cache (与 Portfolio
                # 内部同一个 Cache 实例).
                cache = getattr(self, "cache", None)
                if cache is not None and portfolio is None:
                    pa.set_cache_ref(lambda: cache)
            except Exception:
                return
        if not pa.is_ready:
            return

        nt_positions = pa.get_complete_net_positions_with_avg()
        if nt_positions is None:
            return
        nt_data: dict[str, tuple[int, float]] = {}
        for sym, (qty, _nt_avg) in nt_positions.items():
            if qty != 0:
                avg_cost = get_avg_cost(sym)
                nt_data[sym] = (qty, avg_cost)
        self._store.update_batch_from_nt(nt_data, confirmed_complete=True)

    def _build_position_holdings(self) -> list[PositionHolding]:
        positions: list[PositionHolding] = []
        for iid, snap in self._store.get_all().items():
            if snap.net_quantity == 0:
                continue
            positions.append(
                PositionHolding(
                    symbol=iid,
                    net_qty=int(snap.net_quantity),
                    avg_cost=snap.avg_price,
                )
            )
        return positions

    def _compute_and_publish(self) -> None:
        # R3-5 (2026-06-23): 通道分流. xtquant→PA共享缓存, 其它→provider.
        if self._channel == "XTQUANT":
            self._refresh_cash_balance_from_portfolio_access()
        else:
            self._refresh_cash_balance_from_provider()
        self._sync_positions_from_nt()
        positions = self._build_position_holdings()
        # 架构 deferred B-5 (2026-08-15 闭环): 按周期从中央 CommissionManager
        # 重算预估费用。recompute 降级语义 (F-003, 2026-08-16): 依赖不可用或
        # 行情缺失时返回旧估算且不落盘, 这里再兜一层保 NAV 循环永不中断.
        # getattr 兜底: killer 测试用 __new__ 绕 __init__ 构造最小桩 (无该属性)
        if self._update_count % getattr(self, "_fee_recompute_every_n", 10) == 0:
            try:
                fees = self.recompute_estimated_fees_from_positions(positions)
            except Exception:
                logger.exception("[nav] 周期费用重算异常，保持旧估算")
                with self._lock:
                    fees = self._estimated_fees
        else:
            with self._lock:
                fees = self._estimated_fees
        with self._lock:
            cash = self._cash_balance
            liabilities = self._liabilities

        quotes = self._build_quotes(positions)

        snapshot = self._estimator.compute_snapshot(
            cash_balance=cash,
            positions=positions,
            quotes=quotes,
            estimated_fees=fees,
            liabilities=liabilities,
        )
        self._update_count += 1

        now = clock.wall_sec()
        should_publish = (
            self._cfg.publish_interval <= 0
            or (now - self._last_publish_time) >= self._cfg.publish_interval
        )
        if should_publish and self._bridge is not None:
            self._publish_nav(snapshot)
            self._last_publish_time = now

    def _publish_nav(self: Any, snapshot: Any) -> None:
        try:
            metrics = self._estimator.get_derived_metrics()
            snapshot_dict = snapshot.to_dict()
            metrics_dict = metrics.to_dict()
            payload = {
                "snapshot": snapshot_dict,
                "metrics": metrics_dict,
                "update_count": self._update_count,
                "publish_count": self._publish_count + 1,
            }
            if self._bridge is not None:
                self._bridge.publish_nav_update(payload)
                self._publish_count += 1
            try:
                from my_trader_pkg.engine.persistence import NavSnapshotRepo

                NavSnapshotRepo.upsert(snapshot_dict, metrics_dict)
            except Exception:
                # R8 C4 (2026-09-06): 原 except: pass 全静默 —— DB 锁/磁盘满时 NAV
                # 历史持久化持续丢失而运维零感知, web 端 NAV 历史曲线静默断流。
                # 持久化失败不阻断 IPC 发布 (与下方发布失败同级的非致命留痕)。
                logger.warning(
                    "NAV 快照 DB 持久化失败 (历史曲线可能断流): %s",
                    getattr(snapshot_dict, "as_of_ns", ""),
                    exc_info=True,
                )
        except Exception as e:
            logger.warning("NAVActor 发布 NAV 事件失败: %s", e)

    # ------------------------------------------------------------------
    # 查询接口
    # ------------------------------------------------------------------

    def get_summary(self) -> dict[str, Any]:
        return self._estimator.get_summary()

    def get_history(self, limit: int = 100) -> list[dict[str, Any]]:
        return self._estimator.get_history(limit)

    def force_compute(self) -> dict[str, Any] | None:
        if not self._started:
            positions = self._build_position_holdings()
            with self._lock:
                cash = self._cash_balance
                fees = self._estimated_fees
                liabilities = self._liabilities

            quotes = self._build_quotes(positions)

            snapshot = self._estimator.compute_snapshot(
                cash_balance=cash,
                positions=positions,
                quotes=quotes,
                estimated_fees=fees,
                liabilities=liabilities,
            )
            self._update_count += 1
            if self._bridge is not None:
                self._publish_nav(snapshot)
            metrics = self._estimator.get_derived_metrics()
            return {
                "snapshot": snapshot.to_dict(),
                "metrics": metrics.to_dict(),
            }
        return None


def _event_to_dict(event: Any) -> dict[str, Any] | None:
    """NT 事件 → dict. 委托给 nt_event_utils.nt_event_to_dict.

    nav_actor 语义：None 输入返回 None（而非 {"raw": "None"}）.
    """
    if event is None:
        return None
    from my_trader_pkg.common.nt_event_utils import nt_event_to_dict

    return nt_event_to_dict(event)


__all__ = [
    "NAVActor",
    "NAVActorConfig",
]
