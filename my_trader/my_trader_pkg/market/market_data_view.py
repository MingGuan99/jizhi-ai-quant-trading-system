"""行情价格统一查询接口（基于 NautilusTrader Cache）.

所有风控、策略、UI 模块必须通过此接口获取最新价格，不得自维护行情缓存.

线程安全，可在 C++ 回调线程和 asyncio 事件循环线程中安全调用.

实现
----
内部委托给 NT Cache 的 rc7 ``quote()`` 查询，不做本地缓存存储.
Price 通过 ``as_decimal()`` 转为 Python Decimal，无精度丢失.

锁模型
------
读路径无锁：``_cache`` 与 ``_iid_cache`` 都是 GIL-safe 的 Python 引用.

  - ``_cache`` 通过单一引用赋值更新（CPython GIL 保证原子可见）
  - ``_iid_cache`` 是 ``dict``，CPython 中单 key 的 ``get`` / setitem 各自原子；
    多线程并发对同一 key 写入仅会多做一次 ``InstrumentId.from_str``（无正确性问题）

仅在 ``set_cache`` 写入时持锁，确保 ``_cache`` 替换与 ``_iid_cache.clear()``
原子可见.这把所有 guard / NAV / 流动性监控的高频读路径解锁.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from decimal import Decimal
from typing import Any

from my_trader_pkg.common.clock import clock

logger = logging.getLogger(__name__)

RichQuoteProvider = Callable[[Any], Any]

_INSTRUMENT_ID: type | None = None


def _nt_iid() -> type:
    global _INSTRUMENT_ID
    if _INSTRUMENT_ID is None:
        from nautilus_trader.model import InstrumentId

        _INSTRUMENT_ID = InstrumentId
    return _INSTRUMENT_ID


class MarketDataView:
    """行情价格查询单例.

    包装 NT CacheFacade，提供 Decimal 类型的价格查询接口.
    NT Cache 由 DataEngine 自动维护，无需手动刷新.

    Notes
    -----
    - ``get_price()`` 返回中间价：(bid + ask) / 2
    - InstrumentId 创建有 dict 缓存，避免重复字符串解析
    - 读路径无锁；写路径（``set_cache``）持 ``_write_lock``
    """

    def __init__(self) -> None:
        self._write_lock = threading.Lock()
        self._cache: Any = None
        self._iid_cache: dict[str, Any] = {}
        self._ready_warned: bool = False
        # 默认 rich quote provider（单槽，向后兼容）：服务所有未被 venue 专属 provider
        # 覆盖的标的。华鑫（A 股）/ xtquant（A 股）/ paper sim 均注册到此槽。
        self._rich_quote_provider: RichQuoteProvider | None = None
        # venue 专属 rich quote provider（venue 路由）：key = 交易所简称大写
        # （``SHFE`` / ``DCE`` / ``SH`` …），value = 该 venue 的 provider。
        # **混合节点动机**：华鑫服务 A 股、CTP 服务期货，二者 instrument 不重叠却共享同一
        # 全局 MarketDataView 单例。若都裸 ``set_rich_quote_provider``（默认槽）会「最后
        # set 者赢」——CTP 在 ``_connect``（晚于华鑫 ``__init__``）注册会覆盖华鑫的 A 股
        # provider → A 股下单取价/价格校验全失效（P0 回归）。venue 路由让期货 venue 走
        # CTP、A 股 venue 走默认槽（华鑫/xtquant），各管各的标的、互不覆盖。
        self._rich_quote_providers_by_venue: dict[str, RichQuoteProvider] = {}

    # ── 缓存引用注入 ───────────────────────────────────────────

    def set_cache(self, cache: Any) -> None:
        with self._write_lock:
            self._cache = cache
            self._iid_cache = {}
            logger.info("MarketDataView 已绑定 NT Cache")

    def reset_for_test(self) -> None:
        """测试辅助：清空全部状态（cache 引用 + 默认/venue 专属 rich quote provider）."""
        with self._write_lock:
            self._cache = None
            self._iid_cache = {}
            self._ready_warned = False
            self._rich_quote_provider = None
            self._rich_quote_providers_by_venue = {}

    @property
    def ready(self) -> bool:
        return self._cache is not None

    # ── 价格查询 ───────────────────────────────────────────────

    def get_price(self, instrument_id: str) -> Decimal | None:
        """获取标的最新中间价 (bid + ask) / 2.

        直接从 NT Cache 读取 QuoteTick，无本地缓存.
        """
        tick = self._get_quote(instrument_id)
        if tick is None:
            return None
        try:
            bid = tick.bid_price.as_decimal()
            ask = tick.ask_price.as_decimal()
            if bid > 0 and ask > 0:
                mid = (bid + ask) / Decimal(2)
                if mid.is_nan() or mid.is_infinite():
                    return None
                return mid
            if bid > 0:
                if bid.is_nan() or bid.is_infinite():
                    return None
                return bid
            if ask > 0:
                if ask.is_nan() or ask.is_infinite():
                    return None
                return ask
        except Exception as e:
            logger.warning("get_price(%s) 价格计算异常: %s", instrument_id, e)
        return None

    def get_price_or_none(self, instrument_id: str) -> Decimal | None:
        """获取标的最新中间价，若 Cache 未就绪则返回 None 并记录一次性警告.

        此方法是 ``get_price()`` 的就绪检查包装版本，调用方无需自行
        检查 ``ready`` 属性或处理重复警告.

        Returns
        -------
        Decimal | None
            中间价；若 Cache 未绑定或 QuoteTick 缺失则返回 None.
        """
        if not self.ready:
            if not self._ready_warned:
                self._ready_warned = True
                logger.warning(
                    "MarketDataView 未绑定 NT Cache（set_cache 未调用），"
                    "get_price_or_none() 将始终返回 None，所有未实现盈亏计算将被跳过."
                    "请在 run_hft_engine.py 中确保 node.build() 后调用 "
                    "get_market_data_view().set_cache(node.cache)."
                )
            return None
        return self.get_price(instrument_id)

    def get_quote(self, instrument_id: str) -> Any | None:
        return self._get_quote(instrument_id)

    # ── 行情陈旧度（E-B3, audit 2026-08-15, E 组预审）────────────────

    def quote_age_ns(self, instrument_id: str, *, now_ns: int | None = None) -> int | None:
        """标的最新 QuoteTick 的年龄（ns）。无 tick 返回 ``None``.

        E-B3: 此前 get_price / _get_quote 只查 cache.quote_tick 不校验
        ts_event 年龄 —— xtquant 断流后（无 quote_degradation 等价物,
        结构性事实）所有风控守卫静默用最后已知价。本方法把「年龄」显式化,
        供 QuoteStalenessMonitor 扫描告警。
        """
        tick = self._get_quote(instrument_id)
        if tick is None:
            return None
        try:
            ts_event = int(tick.ts_event)
        except (AttributeError, TypeError, ValueError):
            return None
        if ts_event <= 0:
            return None
        now = now_ns if now_ns is not None else clock.wall_ns()
        # 保留负年龄，让调用方能拒绝未来时间戳的行情；将未来报价裁成 0
        # 会把时钟漂移/损坏事件误判为最新价。
        return now - ts_event

    def is_quote_stale(
        self, instrument_id: str, max_age_ns: int, *, now_ns: int | None = None
    ) -> bool:
        """行情是否陈旧：无 tick 或年龄超 ``max_age_ns`` 均视为陈旧."""
        age = self.quote_age_ns(instrument_id, now_ns=now_ns)
        return age is None or age < 0 or age > max_age_ns

    # ── Rich quote 查询（华鑫扩展字段：upper/lower_limit、last_price、timestamp_ns 等）─

    @staticmethod
    def _venue_of(instrument_id: Any) -> str | None:
        """从 str / NT ``InstrumentId`` 提取交易所简称（大写）；无法判定返回 ``None``.

        - NT ``InstrumentId`` / 带 ``.venue`` 的对象：取 ``venue.value``（退化 ``str(venue)``）;
        - 字符串 ``"rb2510.SHFE"`` / ``"600000.SH"``：取最后一个 ``.`` 之后的交易所段;
        - 无 ``.`` 的裸字符串（裸合约码 / 无 venue 标识）：返回 ``None`` → 回落默认槽.

        **刻意通用、不认识「期货」概念**：MarketDataView 是 ``python`` 根层、被所有进程
        引用，不耦合 ``adapters.ctp``。venue → provider 的归属由注册方（CTP）注册时**自带**
        venue 集合声明，本方法只做纯字符串 venue 提取。
        """
        venue = getattr(instrument_id, "venue", None)
        if venue is not None:
            val = getattr(venue, "value", None)
            text = str(val if val is not None else venue).strip().upper()
            return text or None
        s = str(instrument_id).strip()
        if "." not in s:
            return None
        tail = s.rsplit(".", 1)[-1].strip().upper()
        return tail or None

    @staticmethod
    def _normalize_venue(venue: Any) -> str | None:
        """注册时的 venue key 归一：NT ``Venue`` / str → 大写简称；空 → ``None``."""
        val = getattr(venue, "value", None)
        text = str(val if val is not None else venue).strip().upper()
        return text or None

    def set_rich_quote_provider(
        self,
        provider: RichQuoteProvider | None,
        *,
        venues: Any = None,
    ) -> None:
        """注册 rich quote 数据源.

        provider(instrument_id) 应返回携带专属字段（upper_limit / lower_limit /
        last_price / timestamp_ns 等）的 quote 对象，None 表示无数据.
        provider 自身需保证线程安全.

        Parameters
        ----------
        provider
            rich quote provider 回调；传 ``None`` 解除对应注册.
        venues
            - ``None``（默认，**向后兼容单槽**）：注册为**默认 provider**，服务所有未被
              venue 专属 provider 覆盖的标的。**2026-09-30 勘误（C8-10 收口残留）**：
              全部生产注册方（华鑫 / xtquant / CTP）均已改 venue 专属槽，
              旧自研 sim 撮合客户端的默认槽注册随宿主退役删除 —— 默认槽当前
              **无任何生产写入方**，仅作向后兼容保留（last-wins 语义不变）。
            - 可迭代的交易所简称（NT ``Venue`` 或 str，如
              ``adapters.common.futures_helpers.SUPPORTED_FUTURES_EXCHANGES``）：注册为这些 venue 的
              **专属 provider**（venue 路由），**不覆盖默认槽**。混合节点（华鑫 A 股 + CTP
              期货，instrument 不重叠）各管各的标的，互不覆盖（见 ``__init__`` 注释）。
              ``provider=None`` 时解除这些 venue 的专属注册.

        Notes
        -----
        venue 专属优先于默认槽：``get_rich_quote`` 先按 instrument 的 venue 查专属 provider，
        miss 才回落默认槽（见 :meth:`get_rich_quote`）.
        """
        with self._write_lock:
            if venues is None:
                self._rich_quote_provider = provider
                return
            for v in venues:
                key = self._normalize_venue(v)
                if key is None:
                    continue
                if provider is None:
                    self._rich_quote_providers_by_venue.pop(key, None)
                else:
                    self._rich_quote_providers_by_venue[key] = provider

    def unregister_rich_quote_provider(
        self,
        provider: RichQuoteProvider,
        *,
        venues: Any,
    ) -> None:
        """解除 venue 专属 provider —— **仅当该 venue 当前 provider 正是 ``provider``** 时.

        **身份守卫**：多 CTP 账户「last-wins」注册同一 venue 时（A 注册 SHFE，B 覆盖 SHFE），
        A 断开不应误删 B 仍 live 的注册。故按 ``is`` 身份比对，只清掉确属自己的那份。
        无条件 ``set_rich_quote_provider(None, venues=...)`` 会忽略身份直接 pop，仅在确知
        独占时用；生命周期注销（``_disconnect``）一律走本方法.
        """
        with self._write_lock:
            for v in venues:
                key = self._normalize_venue(v)
                if key is None:
                    continue
                if self._rich_quote_providers_by_venue.get(key) is provider:
                    self._rich_quote_providers_by_venue.pop(key, None)

    def get_rich_quote(self, instrument_id: Any) -> Any | None:
        """通过已注册的 rich quote provider 查询（venue 路由 + 默认槽回落）.

        先按 ``instrument_id`` 的 venue 查 venue 专属 provider（期货 venue → CTP）；该 venue
        无专属注册时回落默认 provider（A 股 venue → 华鑫/xtquant）。provider 未注册或抛异常
        时返回 None.instrument_id 接 str 或 NT InstrumentId，由 provider 自行处理类型转换.
        """
        provider: RichQuoteProvider | None = None
        venue = self._venue_of(instrument_id)
        if venue is not None:
            # dict 单 key get 在 CPython GIL 下原子；写路径在 _write_lock 内原地改，安全无锁读.
            provider = self._rich_quote_providers_by_venue.get(venue)
        if provider is None:
            provider = self._rich_quote_provider
        if provider is None:
            return None
        try:
            return provider(instrument_id)
        except Exception as e:
            logger.debug("MarketDataView.get_rich_quote(%s) 异常: %s", instrument_id, e)
            return None

    def get_bid_ask(self, instrument_id: str) -> tuple[Decimal, Decimal] | None:
        tick = self._get_quote(instrument_id)
        if tick is None:
            return None
        try:
            return (tick.bid_price.as_decimal(), tick.ask_price.as_decimal())
        except Exception:
            return None

    # ── 内部 ───────────────────────────────────────────────────

    def _get_quote(self, instrument_id: str) -> Any | None:
        cache = self._cache
        if cache is None:
            return None

        iid = self._iid_cache.get(instrument_id)
        if iid is None:
            try:
                iid = _nt_iid().from_str(instrument_id)  # type: ignore[attr-defined]
            except Exception:
                # NT InstrumentId 不可用（测试环境 / nautilus_trader 未安装），
                # 回退用原始字符串直接查 cache（_DictCache 等测试桩用 str() 归一化 key）。
                iid = instrument_id
            self._iid_cache[instrument_id] = iid

        try:
            return cache.quote(iid)
        except Exception as e:
            logger.debug("MarketDataView.quote_tick(%s) 异常: %s", instrument_id, e)
            return None


# ── 全局单例 ────────────────────────────────────────────────────

_VIEW: MarketDataView | None = None
_VIEW_LOCK = threading.Lock()


def get_market_data_view() -> MarketDataView:
    from my_trader_pkg.engine.engine_context import get_engine_context

    ctx = get_engine_context()
    view = getattr(ctx, "market_data_view", None) if ctx is not None else None
    if view is not None:
        return view
    global _VIEW
    if _VIEW is None:
        with _VIEW_LOCK:
            if _VIEW is None:
                _VIEW = MarketDataView()
    return _VIEW


# ── 行情陈旧度扫描（E-B3, audit 2026-08-15, E 组预审）────────────

DEFAULT_STALE_MAX_AGE_NS = 60 * 1_000_000_000  # 60s
_WARN_GRACE_NS = 120 * 1_000_000_000  # 年龄超 max+grace 才告警（吸收午休/集合竞价恢复窗口）
_WARN_REPEAT_NS = 300 * 1_000_000_000  # 持续陈旧期间每 5min 重复告警一次


class QuoteStalenessMonitor:
    """持仓标的行情陈旧度扫描器（配合引擎周期 loop）。

    E-B3: 断流期间全部风控守卫静默用最后已知价盯市。本监控器不改变守卫
    取价语义（无更好价格可替代），只把「盯市价已陈旧」变成**可见信号**：
    - 无 tick（订阅从未生效/退市）→ 立即告警;
    - 有 tick 但年龄超 ``max_age_ns + grace`` → 告警（grace 吸收午休与
      集合竞价恢复期, 避免 13:00 首扫误报）;
    - 告警按标的节流（持续陈旧每 5min 一次）, 恢复后状态清零。
    引擎侧只在交易时段调用（见 run_hft_engine._risk_heartbeat_loop）。
    """

    def __init__(
        self,
        view: MarketDataView | None = None,
        *,
        max_age_ns: int = DEFAULT_STALE_MAX_AGE_NS,
        warn_grace_ns: int = _WARN_GRACE_NS,
        warn_repeat_ns: int = _WARN_REPEAT_NS,
    ) -> None:
        self._view = view if view is not None else get_market_data_view()
        self._max_age_ns = max(1, int(max_age_ns))
        self._warn_grace_ns = max(0, int(warn_grace_ns))
        self._warn_repeat_ns = max(1, int(warn_repeat_ns))
        self._last_warn_ns: dict[str, int] = {}

    def sweep(self, instrument_ids: list[str], *, now_ns: int | None = None) -> list[str]:
        """扫描一轮，返回本轮**已告警**（陈旧确认 + 节流通过）的标的列表."""
        now = now_ns if now_ns is not None else clock.wall_ns()
        warned: list[str] = []
        for iid in instrument_ids:
            age = self._view.quote_age_ns(iid, now_ns=now)
            if age is None:
                # 从未有过 tick: 订阅失效/退市/缓存未就绪 —— 立即告警（节流）
                if self._throttle(iid, now):
                    self._warn(iid, None)
                    warned.append(iid)
                continue
            if 0 <= age <= self._max_age_ns + self._warn_grace_ns:
                self._last_warn_ns.pop(iid, None)  # 恢复 → 状态清零
                continue
            if self._throttle(iid, now):
                self._warn(iid, age)
                warned.append(iid)
        return warned

    def _throttle(self, iid: str, now: int) -> bool:
        last = self._last_warn_ns.get(iid, 0)
        if now - last < self._warn_repeat_ns:
            return False
        self._last_warn_ns[iid] = now
        return True

    def _warn(self, iid: str, age_ns: int | None) -> None:
        if age_ns is None:
            logger.warning(
                "行情陈旧度: %s 无任何行情 tick（订阅失效/退市/缓存未就绪）, 盯市价不可信", iid
            )
        else:
            logger.warning(
                "行情陈旧度: %s 最新行情已 %.0fs 未更新（阈值 %ds）, 风控盯市价可能为断流前旧价",
                iid,
                age_ns / 1e9,
                self._max_age_ns // 1_000_000_000,
            )


# ── 测试辅助 ────────────────────────────────────────────────────


class _FakePrice:
    __slots__ = ("_value",)

    def __init__(self, value: Decimal) -> None:
        self._value = value

    def as_decimal(self) -> Decimal:
        return self._value

    def __float__(self) -> float:
        return float(self._value)

    def __gt__(self, __o: object) -> bool:
        if isinstance(__o, _FakePrice):
            return self._value > __o._value
        return NotImplemented

    def __repr__(self) -> str:
        return f"_FakePrice({self._value})"


class _FakeTick:
    __slots__ = ("ask_price", "bid_price")

    def __init__(self, price: Decimal) -> None:
        p = _FakePrice(price)
        self.bid_price = p
        self.ask_price = p


class _DictCache:
    __slots__ = ("_prices",)

    def __init__(self, prices: dict[str, Decimal]) -> None:
        self._prices = prices

    def quote(self, instrument_id: Any) -> _FakeTick | None:
        key = str(instrument_id)
        price = self._prices.get(key)
        if price is None:
            return None
        return _FakeTick(price)


def inject_test_prices(prices: dict[str, Decimal]) -> None:
    """测试辅助：注入模拟行情数据到 MarketDataView 全局单例.

    Parameters
    ----------
    prices : dict[str, Decimal]
        标的代码 → 价格的映射.注入后会覆盖之前的数据源.
    """
    get_market_data_view().set_cache(_DictCache(prices))
