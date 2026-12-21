"""Paper Trading 行情客户端 —— 将 SimQuoteSource 接入 NT DataEngine.

实现 NautilusTrader ``LiveMarketDataClient`` 协议，把合成行情以
NT 标准事件送入 DataEngine → 触发策略 on_quote_tick 回调.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any, cast

from my_trader_pkg.common.clock import clock

if TYPE_CHECKING:
    from collections.abc import Callable

    from nautilus_trader.common import Clock, MessageBus
    from nautilus_trader.live import ClientCache, InstrumentProvider

    # rc7 已移除 SubscribeOrderBook/UnsubscribeOrderBook 命令名；仅注解使用。
    type SubscribeOrderBook = Any
    type UnsubscribeOrderBook = Any
    from nautilus_trader.live import (
        SubscribeQuotes,
        SubscribeTrades,
        UnsubscribeQuotes,
        UnsubscribeTrades,
    )
    from nautilus_trader.model import ClientId, Venue

logger = logging.getLogger(__name__)


def _sim_quote_seed_from_env() -> int | None:
    """``MT_SIM_QUOTE_SEED`` 显式设置时钉死合成行情随机序列（验收确定性）.

    无漂移随机游走的「首达触发价时间」分布重尾 —— 不钉种子时, 对合成行情
    写固定时限断言的验收脚本天生 flaky（2026-08-27 实证: 7.85 基价 90s 内
    上穿 7.90 的单次通过率仅 ~76%, 延长窗口按 1/√t 收敛无效）。缺省 None
    维持既有随机行为, 仅验收脚本显式设置。

    「是否显式设置」以进程环境为唯一事实源（env_str_raw）：env_str 的
    ConfigManager 第二优先级会回声 load_all 时快照的陈旧 HX_* 镜像,
    把「未显式设置」击穿成意外钉死种子（同 #4361 MT_STATE_DB 教训）。
    """
    from my_trader_pkg.env_utils import env_str_raw

    raw = env_str_raw("MT_SIM_QUOTE_SEED", "").strip()
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        logger.warning("MT_SIM_QUOTE_SEED 非整数 %r, 忽略（维持随机）", raw)
        return None


# rc7 moved the data adapter boundary to the public ``DataClient`` class in
# ``nautilus_trader.live.clients``.
from nautilus_trader.live.clients import DataClient as _MarketDataClient

_V2_API_AVAILABLE = True
_NAUTILUS_AVAILABLE = True
LiveMarketDataClient = _MarketDataClient


def _command_symbols(command: Any) -> list[str]:
    """订阅/退订命令的标的符号列表.

    rc8 起 ``nautilus_trader.live.SubscribeQuotes/UnsubscribeQuotes`` 等命令
    只有复数字段 ``instrument_ids``（旧 1.x 单数 ``instrument_id`` 已删）；
    读单数形态会 AttributeError 使 paper/fake-quotes 订阅整链断流
    （2026-11-03 引擎 smoke 实证）。复数优先（**只认 list/tuple**——宽
    getattr 会命中 MagicMock 的自动属性，静默迭代 0 项造成空订阅）、
    单数兜底；两路皆解析为空时显式告警，不做静默空结论。
    """
    ids = getattr(command, "instrument_ids", None)
    if not isinstance(ids, (list, tuple)):
        ids = None
    if not ids:
        legacy = getattr(command, "instrument_id", None)
        ids = [legacy] if legacy is not None else []
    symbols = [iid.value if hasattr(iid, "value") else str(iid) for iid in ids]
    if not symbols:
        logger.warning(
            "sim 订阅命令未解析出任何标的（instrument_ids/instrument_id 均空）"
            "—— 按 fail-closed 不订阅任何标的",
        )
    return symbols


class PaperTradingMarketDataClient(_MarketDataClient):
    """合成行情客户端，对接 SimQuoteSource → NT DataEngine.

    ``_connect`` 时启动 SimQuoteSource 后台循环；
    ``_subscribe_quote_ticks`` 时把标的加入合成池.
    合成 tick 转换为 NT QuoteTick 后通过 ``_handle_data`` 推入 DataEngine.
    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop | None = None,
        client_id: ClientId | None = None,
        venue: Venue | None = None,
        msgbus: MessageBus | None = None,
        cache: ClientCache | None = None,
        clock: Clock | None = None,
        instrument_provider: InstrumentProvider | None = None,
        instruments: tuple[str, ...] = (),
        *,
        name: str | None = None,
        config: Any | None = None,
    ) -> None:
        if not _NAUTILUS_AVAILABLE:
            raise ImportError("NautilusTrader 未安装")

        if _V2_API_AVAILABLE:
            # v2 DataClient owns loop binding and receives only public factory
            # arguments.  The loop is intentionally not passed by adapters.
            if name is None:
                name = str(client_id or "PAPER")
            if config is None:
                # rc8 基类对 config 做 Rust 类型校验（非 DataClientConfig 直接
                # TypeError: Expected DataClientConfig）；旧实现用本地哑类，
                # 仅在 typing 层"够用"，运行期一律拒收。
                from nautilus_trader.live import DataClientConfig

                config = DataClientConfig()
            instruments = tuple(getattr(config, "instruments", instruments) or ())
            # rc7 基类把 cache/clock 声明为非 Optional；构造面沿用 Optional 以保留
            # v1 契约与既有调用（适配器工厂恒传实值）。此处只做类型层收窄，
            # 不新增抛错、不改运行时行为。
            super().__init__(
                name=name,
                config=config,
                cache=cast("ClientCache", cache),
                clock=cast("Clock", clock),
                venue=venue,
                instrument_provider=instrument_provider,
            )
        else:
            # rc7 基类已无 v1 的 loop/client_id/msgbus 签名。该分支只在
            # _V2_API_AVAILABLE 被判为 False 的历史口径下保留，调用面按 v1 契约
            # 作类型放宽，运行时仍是同一次 super().__init__ 调用。
            _v1_init = cast("Callable[..., None]", super().__init__)
            _v1_init(
                loop=loop,
                client_id=client_id,
                venue=venue,
                msgbus=msgbus,
                cache=cache,
                clock=clock,
                instrument_provider=instrument_provider,
            )

        self._sim_source: Any = None
        # 引擎纳管标的 (2026-08-21 接线补齐): Sandbox 撮合只注册引擎标的,
        # SimQuoteSource 若跑 DEFAULT 全集会把未注册标的的 tick 打进
        # SimulatedExchange → 崩 "No matching engine found for ..."。
        from my_trader_pkg.sim.quote_source import DEFAULT_INSTRUMENTS as _DEFAULT_INSTS

        _base_by_inst = dict(_DEFAULT_INSTS)
        # C2-C06 修复（2026-09-30 钱侧 C 组收口轮）：池外标的 10.0 元兜底
        # 原为静默（撮合价/涨跌停带/风控阈值全部基于错误基准价，G1 缺失
        # 即乐观值族）—— 保底行为不变，但必须显式告警暴露口径失真。
        self._instruments: dict[str, float] = {}
        for inst in instruments:
            base = _base_by_inst.get(inst)
            if base is None:
                logger.warning(
                    "sim 池外标的 %s 无配置基准价，按 10.0 元兜底合成 —— "
                    "该标的行情/涨跌停/成交价均为失真口径（paper/fake-quotes 面）",
                    inst,
                )
                base = 10.0
            self._instruments[inst] = base
        self._shutting_down: bool = False

    async def _connect(self) -> None:
        self._shutting_down = False
        from my_trader_pkg.sim.quote_source import SimQuoteSource

        def _on_sim_tick(tick: dict) -> None:
            if self._shutting_down:
                return
            from my_trader_pkg.sim.quote_bus import publish_quote as _bus_publish

            _bus_publish(tick)
            nt_tick = self._sim_tick_to_nt(tick)
            if nt_tick is not None:
                try:
                    self._handle_data(nt_tick)
                except Exception as e:
                    logger.debug(f"_handle_data 异常（sim）: {e}")

        inst_tuples = [(k, v) for k, v in self._instruments.items()] if self._instruments else None
        self._sim_source = SimQuoteSource(
            publish=_on_sim_tick,
            instruments=inst_tuples,
            interval_sec=0.2,
            volatility=0.001,
            random_seed=_sim_quote_seed_from_env(),
        )
        await self._sim_source.start()
        logger.info("Paper Trading 行情客户端已连接 (SimQuoteSource)")

    async def _disconnect(self) -> None:
        self._shutting_down = True
        if self._sim_source is not None:
            await self._sim_source.stop()
            self._sim_source = None
        logger.info("Paper Trading 行情客户端已断开")

    async def _subscribe_quote_ticks(self, command: SubscribeQuotes) -> None:
        for symbol in _command_symbols(command):
            self._subscribe_one_symbol(symbol)

    def _subscribe_one_symbol(self, symbol: str) -> None:
        if symbol not in self._instruments:
            from my_trader_pkg.sim.quote_source import DEFAULT_INSTRUMENTS

            base_price = 10.0
            for inst, bp in DEFAULT_INSTRUMENTS:
                if inst == symbol:
                    base_price = bp
                    break
            else:
                # C2-C06（2026-09-30 收口轮）：订阅路径的池外兜底同样显式告警
                logger.warning(
                    "sim 订阅池外标的 %s 无配置基准价，按 10.0 元兜底合成 —— "
                    "该标的行情/涨跌停/成交价均为失真口径（paper/fake-quotes 面）",
                    symbol,
                )
            self._instruments[symbol] = base_price
            if self._sim_source is not None:
                self._sim_source._instruments.append((symbol, base_price))
        logger.info("Paper Trading 订阅: %s @ base=%.2f", symbol, self._instruments[symbol])

    async def _unsubscribe_quote_ticks(self, command: UnsubscribeQuotes) -> None:
        for symbol in _command_symbols(command):
            self._unsubscribe_one_symbol(symbol)

    def _unsubscribe_one_symbol(self, symbol: str) -> None:
        self._instruments.pop(symbol, None)
        # BUG-SIM-202 修复 (2026-08-17): 退订侧此前只 pop 本客户端台账，不对
        # SimQuoteSource._instruments 对称移除 —— 合成 tick 持续外流经
        # quote_bus/IPC/NT Cache，与真实通道「退订即停流」语义不一致。
        if self._sim_source is not None:
            self._sim_source._instruments[:] = [
                (inst, bp) for inst, bp in self._sim_source._instruments if inst != symbol
            ]
        logger.info("Paper Trading 取消订阅: %s", symbol)

    async def _subscribe_trade_ticks(self, command: SubscribeTrades) -> None:
        pass

    async def _unsubscribe_trade_ticks(self, command: UnsubscribeTrades) -> None:
        pass

    async def _subscribe_order_book_deltas(self, command: SubscribeOrderBook) -> None:
        pass

    async def _subscribe_order_book_depth(self, command: SubscribeOrderBook) -> None:
        pass

    async def _unsubscribe_order_book_deltas(self, command: UnsubscribeOrderBook) -> None:
        pass

    async def _unsubscribe_order_book_depth(self, command: UnsubscribeOrderBook) -> None:
        pass

    # rc7 public DataClient hook names.  Keep the v1 methods above because
    # pinned NT 1.x still dispatches through the ``*_quote_ticks`` family.
    async def _subscribe_quotes(self, command: Any) -> None:
        await self._subscribe_quote_ticks(command)

    async def _unsubscribe_quotes(self, command: Any) -> None:
        await self._unsubscribe_quote_ticks(command)

    async def _subscribe_trades(self, command: Any) -> None:
        await self._subscribe_trade_ticks(command)

    async def _unsubscribe_trades(self, command: Any) -> None:
        await self._unsubscribe_trade_ticks(command)

    async def _subscribe_book_depth(self, command: Any) -> None:
        await self._subscribe_order_book_depth(command)

    async def _unsubscribe_book_depth(self, command: Any) -> None:
        await self._unsubscribe_order_book_depth(command)

    @staticmethod
    def _sim_tick_to_nt(tick: dict) -> Any | None:
        try:
            from nautilus_trader.model import InstrumentId, Price, Quantity, QuoteTick
        except ImportError:
            try:  # v1 compatibility for the pinned repository runtime
                from nautilus_trader.model import QuoteTick
                from nautilus_trader.model import InstrumentId
                from nautilus_trader.model import Price, Quantity
            except ImportError:
                return None

        instrument_id_str = tick.get("instrument_id", "")
        if not instrument_id_str:
            return None
        instrument_id = InstrumentId.from_str(instrument_id_str)

        bid = tick.get("bid_price", 0) or 0
        ask = tick.get("ask_price", 0) or 0
        bid_sz = tick.get("bid_size", 0) or 0
        ask_sz = tick.get("ask_size", 0) or 0
        # 单次采样: 缺 timestamp_ns 时 ts_event / ts_init 必须同源同时刻，
        # 两次 wall_ns() 会各走一次系统时钟（Windows 实测可差数百 ns），
        # 让同一条合成 tick 的事件/初始化时刻出现无意义漂移。
        now_ns = clock.wall_ns()
        ts_event = tick.get("timestamp_ns", now_ns)

        if bid <= 0 or ask <= 0:
            return None

        return QuoteTick(
            instrument_id=instrument_id,
            bid_price=Price.from_str(str(bid)),
            ask_price=Price.from_str(str(ask)),
            bid_size=Quantity.from_str(str(int(bid_sz))),
            ask_size=Quantity.from_str(str(int(ask_sz))),
            ts_event=ts_event,
            ts_init=now_ns,
        )
