"""CtpLiveMarketDataClient — CTP 行情客户端(NautilusTrader ``LiveMarketDataClient`` 适配,M1b #18).

职责
----
1. 驱动 :class:`CtpMdConnection`(真连 CTP/openctp 行情前置:登录 → 订阅 →
   收 ``OnRtnDepthMarketData``);
2. 把每笔 :class:`CtpQuoteTick` **双写**:

   - (a) 富行情写回执行客户端缓存(``exec_client.update_quote``),供下单风控经
     ``MarketDataView.get_rich_quote()`` 取价(对齐华鑫:行情走独立通道,**不进**
     NT ``cache.quote_tick``);
   - (b) 转 NT ``QuoteTick``(``CtpQuoteTick.to_nautilus_quote_tick``)经
     ``_handle_data`` 喂 DataEngine,使策略 / ``cache.quote_tick()`` 可用。

线程模型
--------
CTP 行情 SPI 在 C++ 回调线程触发,经 ``md_spi`` 的 ``dispatch_to_loop`` + 连接对象的
``_loop``(``_connect`` 时把 ``conn._loop`` 设为本 client 的 NT 事件 loop)投递到
**loop 线程**;故 :meth:`_on_ctp_tick` 已在 loop 线程执行,可直接 ``_handle_data``
(无需再 ``call_soon_threadsafe``,与华鑫的 PyO3 Rust 回调线程路径不同)。

import-guard
------------
无 nautilus 环境时基类回退 ``object`` 且 ``__init__`` fail-fast:骨架仍可被 import
(测试 collect 不炸),但不可实例化(实例化需真 ``LiveMarketDataClient``)。
"""

from __future__ import annotations

import asyncio
import logging
import threading
from typing import TYPE_CHECKING, Any

from my_trader_pkg.adapters.ctp.quote_tick import CtpQuoteTick

if TYPE_CHECKING:
    from nautilus_trader.common import Cache
    from typing import Any as LiveClock
    from nautilus_trader.common import MessageBus
    from nautilus_trader.live import InstrumentProvider
    from nautilus_trader.live import (
        SubscribeQuotes as SubscribeQuotes,
        UnsubscribeQuotes as UnsubscribeQuotes,
    )
    from nautilus_trader.model import ClientId, Venue

logger = logging.getLogger(__name__)

try:  # pragma: no cover - selected by the installed Nautilus version
    from nautilus_trader.live.clients import MarketDataClient as LiveMarketDataClient

    _DATA_BASE: Any = LiveMarketDataClient
    _NT_RC7 = True
    HAS_NAUTILUS = True
except ImportError:  # pragma: no cover
    try:
        from nautilus_trader.live.clients import MarketDataClient as LiveMarketDataClient

        _DATA_BASE = LiveMarketDataClient
        _NT_RC7 = False
        HAS_NAUTILUS = True
    except ImportError:
        _DATA_BASE = object
        _NT_RC7 = False
        HAS_NAUTILUS = False


def _require_loop(client: Any) -> asyncio.AbstractEventLoop:
    """返回已绑定的事件 loop（rc7 构造期可能未注入 loop）。"""
    loop = client._loop
    if loop is None:
        loop = getattr(client, "loop", None) or asyncio.get_running_loop()
        client._loop = loop
    return loop


def _command_instrument_ids(command: Any) -> list[Any]:
    """从报价订阅/退订命令解析标的列表（只认 rc8 复数字段 ``instrument_ids``）。

    rc8 ``SubscribeQuotes``/``UnsubscribeQuotes`` 只有复数字段 ``instrument_ids``，
    1.x 单数 ``instrument_id`` 已删除；读单数会 AttributeError 使 CTP 行情订阅整链
    断流。只认 list/tuple —— 宽 getattr 会命中 MagicMock 的自动属性，静默迭代 0 项
    造成「订阅成功」假象。
    """
    ids = getattr(command, "instrument_ids", None)
    if not isinstance(ids, (list, tuple)):
        return []
    return list(ids)


class CtpLiveMarketDataClient(_DATA_BASE):
    """CTP 行情客户端(NT ``LiveMarketDataClient`` 适配,M1b #18)。"""

    # venue_router 通道 failover:CTP 只承接 quote tick(无逐笔成交、无 NT bar)。
    VENUE_FAILOVER_SUPPORTED_KINDS: frozenset[str] = frozenset({"quote"})

    _CONSECUTIVE_ERROR_THRESHOLD = 10

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop | None,
        client_id: ClientId,
        venue: Venue | None,
        # rc8 装配不再注入 msgbus（节点级注入）：形参保留可选并原样收下，
        # 仅 1.231 旧基类分支消费该值（对齐 xtquant 客户端 msgbus 可选口径）。
        msgbus: MessageBus | None,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: InstrumentProvider,
        *,
        broker_id: str,
        user_id: str,
        password: str,
        md_front: str,
        exec_client: Any = None,
        connect_timeout_sec: float = 15.0,
        flow_path: str = "",
        config: Any = None,
    ) -> None:
        if not HAS_NAUTILUS:  # pragma: no cover - 无 nautilus 环境
            raise ImportError("NautilusTrader 未安装,无法实例化 CtpLiveMarketDataClient")

        if _NT_RC7:
            # rc7-only export (absent from the 1.231 wheel); resolved dynamically.
            from importlib import import_module

            DataClientConfig = import_module("nautilus_trader.config").DataClientConfig

            # rc7 与 1.231 的基类构造签名不同（rc7 为 name/config/cache/clock/
            # venue/instrument_provider；1.231 为 loop/client_id/venue/msgbus/
            # cache/clock/instrument_provider），静态类型只能匹配当前安装 wheel
            # 的一份签名。经已解析的基类别名 _DATA_BASE（Any）调度：运行时该对象
            # 就是 LiveMarketDataClient 本身，分支选择与实参完全不变。
            _DATA_BASE.__init__(
                self,
                name=getattr(client_id, "value", str(client_id)),
                config=(config if isinstance(config, DataClientConfig) else DataClientConfig()),
                cache=cache,
                clock=clock,
                venue=venue,
                instrument_provider=instrument_provider,
            )
            # Keep aliases used by the CTP implementation during migration.
            self._loop = loop
            # rc7 Component 不再保存 msgbus 引用；测试/兼容面需要时显式镜像（只读槽不可写则跳过）。
            # ``_cache``/``_clock`` 与 NT 基类 ``cdef readonly`` 槽同名
            # （DataClient._cache、Component._clock），Python 层赋值会抛
            # 「attribute ... is not writable」；两个槽已由上面的基类构造参数
            # （cache=/clock=）写入真值，读取沿 MRO 命中即取同一对象，
            # 无需（也不得）镜像赋值（对齐 xtquant 侧 #9763 同型修复）。
        else:
            # 同上：1.231 签名（loop/client_id/msgbus）经 _DATA_BASE（Any）调度。
            _DATA_BASE.__init__(
                self,
                loop=loop,
                client_id=client_id,
                venue=venue,
                msgbus=msgbus,
                cache=cache,
                clock=clock,
                instrument_provider=instrument_provider,
            )

        self._exec_client = exec_client  # 富行情写回目标(get_rich_quote 提供方)
        self._broker_id = broker_id
        self._user_id = user_id
        self._password = password
        self._md_front = md_front
        self._connect_timeout_sec = connect_timeout_sec
        self._flow_path = flow_path or ""  # 审计 INT-6:.con 流基目录(透传给 CtpMdConnection)

        self._conn: Any = None
        # 审计 C-01 防御性锁:当前所有访问均在 NT loop 线程(订阅/退订/断连是 async 方法,
        # tick 回调经 dispatch_to_loop 投递到 loop),运行时安全。但与 CtpMdConnection.
        # _subscribed_lock 对齐加锁,防止未来扩展(如重连重订阅从其他线程访问)引入竞态。
        self._sub_lock = threading.Lock()
        self._subscriptions: set[str] = set()  # 已订阅的 CTP 合约代码(锁内读写)
        self._symbol_to_iid: dict[str, Any] = {}  # CTP 合约代码 → NT InstrumentId(锁内读写)
        self._shutting_down = False
        self._consecutive_handle_errors = 0

    def set_exec_client(self, exec_client: Any) -> None:
        """装配后回填富行情写回目标(data/exec 由独立工厂 create,create 时拿不到对方)。

        engine_assembly 在 node.build() 后对同 channel 的 data client 调用,使
        tick 能写进 exec client 的 CtpExecState 缓存供下单风控 get_rich_quote 取价。
        """
        self._exec_client = exec_client

    # ── 连接(NT 协议:async) ──────────────────────────────────────
    async def _connect(self) -> None:
        from my_trader_pkg.adapters.ctp.connection import CtpMdConnection

        if self._loop is None:
            self._loop = self.loop or asyncio.get_running_loop()
        self._shutting_down = False
        conn = CtpMdConnection(
            broker_id=self._broker_id,
            user_id=self._user_id,
            password=self._password,
            md_front=self._md_front,
            flow_path=self._flow_path or None,  # 审计 INT-6:空串退 None → 系统临时目录
        )
        # SPI 派发目标设为本 client 的 NT 事件 loop → tick 在 loop 线程交付(对齐执行侧 P2-1)。
        conn._loop = self._loop
        conn.set_tick_observer(self._on_ctp_tick)
        self._conn = conn

        # connect() 阻塞等 threading.Event,放线程池跑,避免阻塞 NT 事件 loop。
        ok = await _require_loop(self).run_in_executor(
            None, conn.connect, self._connect_timeout_sec
        )
        if not ok:
            # 行情侧同根修复(execution 侧 #1277 P2-B 已修):connect() 超时/失败后
            # conn._api 已被 CTP SDK Init() 却未 Release() → C++ 线程/socket/流文件句柄泄漏;
            # 引擎重连/重启若不走 _disconnect 即逐次累积。对齐 _disconnect 先 release 半初始化
            # SDK 资源(release 自身幂等、异常不阻断上抛)再置 _conn=None,最后抛。
            try:
                await _require_loop(self).run_in_executor(None, conn.release)
            except Exception as e:
                logger.warning("CTP 行情连接失败后释放异常(忽略): %s", e)
            self._conn = None
            raise ConnectionError(f"CTP 行情连接/登录失败(front={self._md_front})")
        logger.info("CtpLiveMarketDataClient 已连接 CTP 行情前置")

    async def _disconnect(self) -> None:
        self._shutting_down = True
        conn = self._conn
        if conn is None:
            return
        with self._sub_lock:
            subs_snapshot = list(self._subscriptions)
            self._subscriptions.clear()
        for sym in subs_snapshot:
            try:
                await _require_loop(self).run_in_executor(None, conn.unsubscribe, [sym])
            except Exception as e:
                logger.debug("CTP 退订 %s 失败(忽略): %s", sym, e)
        try:
            await _require_loop(self).run_in_executor(None, conn.release)
        except Exception as e:
            logger.warning("CTP 行情连接释放异常(忽略): %s", e)
        self._conn = None

    # ── 订阅 / 退订(NT 协议:收 command 对象,不是裸 instrument_id) ────
    async def _subscribe_quotes(self, command: Any) -> None:
        """rc7 public hook (``SubscribeQuotes``)."""
        await self._subscribe_quote_ticks(command)

    async def _subscribe_quote_ticks(self, command: SubscribeQuotes) -> None:
        iids = _command_instrument_ids(command)
        if not iids:
            # 解析不出标的即 fail-closed：不订阅并告警，避免 NT 侧误信订阅成功而静默断流。
            logger.warning("CTP 报价订阅命令未解析出任何标的 —— fail-closed 不订阅")
            return
        for iid in iids:
            symbol = iid.symbol.value  # CTP 订阅用裸合约代码(不带交易所后缀)
            with self._sub_lock:
                if symbol in self._subscriptions:
                    continue
                self._symbol_to_iid[symbol] = iid  # 登记权威 venue,tick 回来据此还原 InstrumentId
                self._subscriptions.add(symbol)  # 先占位,防 await 期间同 symbol 重复订阅(TOCTOU)
            try:
                await _require_loop(self).run_in_executor(None, self._conn.subscribe, [symbol])
            except Exception:
                # 订阅失败:回滚该标的占位,允许后续重试
                with self._sub_lock:
                    self._subscriptions.discard(symbol)
                    self._symbol_to_iid.pop(symbol, None)
                raise
            logger.info("CTP 订阅行情 %s", iid)

    async def _unsubscribe_quotes(self, command: Any) -> None:
        """rc7 public hook (``UnsubscribeQuotes``)."""
        await self._unsubscribe_quote_ticks(command)

    async def _unsubscribe_quote_ticks(self, command: UnsubscribeQuotes) -> None:
        iids = _command_instrument_ids(command)
        if not iids:
            # 与订阅对称 fail-closed：解析不出标的就不退订，避免订阅态与 SDK 侧不一致。
            logger.warning("CTP 报价退订命令未解析出任何标的 —— fail-closed 不退订")
            return
        for iid in iids:
            symbol = iid.symbol.value
            with self._sub_lock:
                if symbol not in self._subscriptions:
                    continue
                self._subscriptions.discard(symbol)  # 先移除,防 await 期间重复退订
            try:
                await _require_loop(self).run_in_executor(None, self._conn.unsubscribe, [symbol])
            except Exception:
                # 退订失败:回滚,保留订阅状态
                with self._sub_lock:
                    self._subscriptions.add(symbol)
                raise
            logger.info("CTP 退订行情 %s", iid)

    # ── tick 回调(已在 loop 线程) ────────────────────────────────
    def _on_ctp_tick(self, tick: CtpQuoteTick) -> None:
        if self._shutting_down:
            return
        # (a) 富行情写回执行客户端缓存(供下单风控取价;独立通道,不进 NT cache.quote_tick)
        if self._exec_client is not None:
            try:
                self._exec_client.update_quote(tick.instrument_id, tick)
            except Exception:
                logger.exception("CTP 富行情写回 exec_client 失败(non-fatal)")
        # (b) 转 NT QuoteTick 喂 DataEngine
        self._convert_and_handle(tick)

    def _convert_and_handle(self, tick: CtpQuoteTick) -> None:
        iid = self._resolve_iid(tick)
        if iid is None:
            return
        instrument = self.cache.instrument(iid) if self.cache is not None else None
        if instrument is None:
            # 无合约精度无法量化 → 仅写富行情、不喂 NT(待 InstrumentProvider 加载,#19)
            logger.debug("CTP tick 无 instrument %s,跳过 NT QuoteTick(富行情已写)", iid)
            return
        nt_tick = tick.to_nautilus_quote_tick(instrument, ts_init=self.clock.timestamp_ns())
        if nt_tick is not None:
            self._safe_handle_data(nt_tick)

    def _resolve_iid(self, tick: CtpQuoteTick) -> Any:
        """CTP 合约代码 → NT ``InstrumentId``。

        优先用订阅时登记的映射(权威 venue);回退用 ``tick.exchange_id`` 拼接;
        两者皆无 → ``None``(跳过 NT 喂入,避免拿空 venue 误拼默认交易所)。
        """
        with self._sub_lock:
            iid = self._symbol_to_iid.get(tick.instrument_id)
        if iid is not None:
            return iid
        if not tick.exchange_id:
            return None
        try:
            from nautilus_trader.model import InstrumentId, Symbol, Venue

            return InstrumentId(Symbol(tick.instrument_id), Venue(tick.exchange_id))
        except Exception:
            return None

    def _safe_handle_data(self, data: Any) -> None:
        if self._shutting_down:
            return
        try:
            self._handle_data(data)
            self._consecutive_handle_errors = 0
        except Exception as e:
            self._consecutive_handle_errors += 1
            logger.error("CTP _handle_data 异常(已吞): %s", e)
            if self._consecutive_handle_errors >= self._CONSECUTIVE_ERROR_THRESHOLD:
                logger.critical(
                    "CTP _handle_data 连续失败 %d 次(阈值 %d),疑系统性问题",
                    self._consecutive_handle_errors,
                    self._CONSECUTIVE_ERROR_THRESHOLD,
                )
                self._consecutive_handle_errors = 0


__all__ = ["HAS_NAUTILUS", "CtpLiveMarketDataClient"]
