"""CtpInstrumentProvider — CTP 期货合约提供器(M1b).

``ReqQryInstrument`` → ``OnRspQryInstrument`` 逐条聚合(由 :class:`CtpTraderConnection`
落成 dict 列表)→ NautilusTrader 官方 ``FuturesContract``(设计 §10;**禁用**已废弃的
``Future``)。继承 NT ``InstrumentProvider``,供引擎装配阶段注入到 ExecutionClient /
MarketDataClient,合约入 NT cache 后下游(下单精度 / 行情 / 风控乘数)统一取用。

字段映射(设计 §10):instrument_id=InstrumentID+ExchangeID、multiplier=VolumeMultiple
(每品种不同,不硬编码)、price_increment=PriceTick、price_precision 由 tick 推、
lot_size=1、expiration=ExpireDate、asset_class 由交易所/品种推断、currency=CNY。
保证金(margin)不在 InstrumentField,留 ``ReqQryInstrumentMarginRate`` / 静态配置(§14)。

import-guard:无 nautilus_trader 时基类回退 ``object``、构造跳过;纯映射在
:mod:`adapters.ctp.instrument_mapping`(无 NT 依赖、独立单测)。
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from my_trader_pkg.adapters.ctp.instrument_mapping import (
    CTP_PRODUCT_FUTURES,
    expire_date_to_ns,
    extract_product_code,
    infer_asset_class_name,
    price_precision_from_tick,
)

logger = logging.getLogger(__name__)

try:  # pragma: no cover - 取决于环境是否装 nautilus_trader
    from nautilus_trader.live import InstrumentProvider as _Base
    from nautilus_trader.model import AssetClass
    from nautilus_trader.model import InstrumentId, Symbol, Venue
    from nautilus_trader.model import FuturesContract
    from nautilus_trader.model import Currency, Price, Quantity

    _ASSET_CLASS_BY_NAME = {
        "INDEX": AssetClass.INDEX,
        "DEBT": AssetClass.DEBT,
        "COMMODITY": AssetClass.COMMODITY,
    }
    HAS_NAUTILUS = True
except ImportError:  # pragma: no cover - M0 最小环境
    # M0 兼容桩仅供类型检查，避免与真实 NT 基类混用。
    _Base = object  # type: ignore[assignment,misc]
    # 其余 NT 符号（AssetClass / FuturesContract / Price ...）与既有条件导入一致不设回退：
    # 构造入口在 HAS_NAUTILUS 守卫之后，M0 环境不可触达（对类名赋 None 亦非法）。
    _ASSET_CLASS_BY_NAME = {}
    HAS_NAUTILUS = False

_DEFAULT_LOAD_TIMEOUT = 30.0


def build_ctp_futures_contract(row: dict[str, Any], ts_init: int) -> Any:
    """CTP 合约 dict → NT ``FuturesContract``;非期货 / 字段非法 → ``None``(跳过)。

    Parameters
    ----------
    row : dict
        ``CtpTraderConnection.query_instruments`` 的一行(键见 ``on_rsp_qry_instrument``:
        InstrumentID / ExchangeID / ProductClass / VolumeMultiple / PriceTick / ExpireDate)。
    ts_init : int
        构造时间戳(ns),作 ``ts_event`` / ``ts_init``。
    """
    if not HAS_NAUTILUS:
        return None
    product = str(row.get("ProductClass", ""))
    if product != CTP_PRODUCT_FUTURES:
        # 期权/组合/现货等非期货 → 跳过(期权需 OptionsContract,留后续增量)
        return None
    symbol = str(row.get("InstrumentID", ""))
    exchange = str(row.get("ExchangeID", ""))
    if not symbol or not exchange:
        logger.warning("CTP 合约缺 InstrumentID/ExchangeID,跳过: %r", row)
        return None
    tick = float(row.get("PriceTick", 0.0) or 0.0)
    multiplier = int(row.get("VolumeMultiple", 0) or 0)
    if tick <= 0 or multiplier <= 0:
        logger.warning(
            "CTP 合约 %s.%s 非法 PriceTick=%s/VolumeMultiple=%s,跳过",
            symbol,
            exchange,
            tick,
            multiplier,
        )
        return None

    precision = price_precision_from_tick(tick)
    # DeepSeek-v2 审计 P2-C 修复: .get() 兜底,防止未知 asset_class KeyError
    # 导致整个合约加载中断(所有期货合约无法入 cache → 风控全 fail-closed).
    _ac_name = infer_asset_class_name(exchange, symbol)
    asset_class = _ASSET_CLASS_BY_NAME.get(_ac_name)
    if asset_class is None:
        logger.warning(
            "CTP 合约 %s.%s asset_class=%r 不在已知映射中,跳过", symbol, exchange, _ac_name
        )
        return None
    return FuturesContract(
        instrument_id=InstrumentId(Symbol(symbol), Venue(exchange)),
        raw_symbol=Symbol(symbol),
        asset_class=asset_class,
        currency=Currency.from_str("CNY"),
        price_precision=precision,
        price_increment=Price(tick, precision),
        multiplier=Quantity.from_int(multiplier),
        lot_size=Quantity.from_int(1),  # 期货按「手」,无整百股
        underlying=extract_product_code(symbol),
        activation_ns=0,  # InstrumentField 无上市日(OpenDate 未取);0=未知
        expiration_ns=expire_date_to_ns(str(row.get("ExpireDate", ""))),
        ts_event=ts_init,
        ts_init=ts_init,
    )


class CtpInstrumentProvider(_Base):
    """CTP 期货合约提供器(M1b)。

    用法:引擎装配阶段注入已连接的 ``CtpTraderConnection``(经 ``set_connection`` 或构造
    传入),NT 引擎启动时调 ``load_all_async`` / ``load_ids_async`` 拉合约入 cache。
    """

    def __init__(
        self,
        connection: Any = None,
        *,
        config: Any = None,
        clock: Any = None,
        load_timeout: float = _DEFAULT_LOAD_TIMEOUT,
    ) -> None:
        if HAS_NAUTILUS:
            super().__init__(config=config)
        self._connection = connection
        self._clock = clock
        self._load_timeout = load_timeout

    def set_connection(self, connection: Any) -> None:
        """注入(已连接的)``CtpTraderConnection``;引擎装配阶段调用。"""
        self._connection = connection

    # ── NT InstrumentProvider 协议(async) ──────────────────────────
    async def load_all_async(self, filters: dict | None = None) -> None:
        """全市场加载:``ReqQryInstrument`` 拉全部 → 逐条建 FuturesContract 入 cache。"""
        rows = await self._query_rows()
        self._add_rows(rows)

    async def load_ids_async(self, instrument_ids: list, filters: dict | None = None) -> None:
        """按 InstrumentId 列表加载(CTP 单次查全市场再客户端过滤;大集留后续优化)。"""
        wanted = {self._symbol_of(i) for i in instrument_ids}
        rows = await self._query_rows()
        self._add_rows([r for r in rows if str(r.get("InstrumentID", "")) in wanted])

    async def load_async(self, instrument_id: Any, filters: dict | None = None) -> None:
        await self.load_ids_async([instrument_id], filters)

    # ── 内部 ────────────────────────────────────────────────────
    async def _query_rows(self) -> list[dict[str, Any]]:
        if self._connection is None:
            raise RuntimeError("CtpInstrumentProvider 未注入 connection,无法查询合约")
        loop = asyncio.get_running_loop()
        # query_instruments 阻塞等 threading.Event → 放线程池,避免阻塞事件 loop
        return await loop.run_in_executor(
            None, self._connection.query_instruments, self._load_timeout
        )

    def _add_rows(self, rows: list[dict[str, Any]]) -> None:
        added = 0
        skipped = 0
        ts = self._now_ns()
        for row in rows:
            inst = build_ctp_futures_contract(row, ts)
            if inst is not None:
                self.add(inst)
                added += 1
            else:
                skipped += 1
        logger.info(
            "CtpInstrumentProvider 已加载 %d 个期货合约(跳过 %d 个非期货/非法)", added, skipped
        )

    def _now_ns(self) -> int:
        if self._clock is not None:
            return int(self._clock.timestamp_ns())
        from my_trader_pkg.common.clock import clock

        return clock.wall_ns()

    @staticmethod
    def _symbol_of(instrument_id: Any) -> str:
        """从 NT InstrumentId 取 CTP InstrumentID(symbol 部分);兜容字符串。"""
        sym = getattr(instrument_id, "symbol", None)
        if sym is not None:
            return str(getattr(sym, "value", sym))
        return str(instrument_id)


__all__ = ["HAS_NAUTILUS", "CtpInstrumentProvider", "build_ctp_futures_contract"]
