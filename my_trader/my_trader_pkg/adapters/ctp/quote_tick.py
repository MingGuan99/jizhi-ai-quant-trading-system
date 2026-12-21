"""CtpQuoteTick — CTP 行情数据结构(Ctp 前缀隔离,M0).

映射 ``openctp_ctp.thostmduserapi`` 的 ``CThostFtdcDepthMarketDataField``
(**5 档**,华鑫是 10 档)。作为「富行情」对象供下单风控经
``MarketDataView.get_rich_quote()`` 取价(对齐华鑫 ``HuaxinQuoteTick`` 的角色:
行情走独立通道,不进 NT ``cache.quote_tick``)。

**CTP 特有坑(纯可测核心)**:涨跌停 / 无报价时,CTP 把价格字段填成哨兵值
``DBL_MAX``(``1.7976931348623157e+308``)。若不归一,§6.3 用对手价模拟市价会
取到天文数字 → 报单被拒或风控误判。``from_ctp_field`` 在构造时把
``|x| >= 阈值`` 的价格一律归 ``NaN``,关键风控字段保留 ``NaN`` 透传由下游整笔拒绝
(对齐华鑫 NaN 策略)。哨兵实际取值需 M1/M2 仿真核对(草案 §7 / §14)。

本模块只用标准库;``to_nautilus_quote_tick`` 需要 Instrument 精度上下文,留 M1。
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Final

# 2026-08-18 共享层迁移(A-25 裁决 B 彻底版):CTP_PRICE_SENTINEL_THRESHOLD 定义随
# futures_helpers 迁至 adapters/common(横切"无值哨兵"被其 _sanitize_limit 消费);
# 此处 re-export 保持本模块与 ctp 包内消费面不变(定义正文原位于下方)。
from my_trader_pkg.adapters.common.futures_helpers import CTP_PRICE_SENTINEL_THRESHOLD

if TYPE_CHECKING:  # 仅类型检查期引用,运行期不强依赖 nautilus_trader
    from nautilus_trader.model import QuoteTick

logger = logging.getLogger(__name__)

# CTP_PRICE_SENTINEL_THRESHOLD 定义已随 futures_helpers 迁至 adapters/common(见顶部 re-export)。

_DEPTH = 5  # CTP 行情档位数

# NT 端时间戳是 u64;超界裁剪到上限,避免构造 QuoteTick 抛错。
_MAX_TIMESTAMP_NS: Final[int] = 2**64 - 1


def normalize_ctp_price(value: Any) -> float:
    """把 CTP 价格字段归一:``None`` / 哨兵(``>=`` 阈值)/ 非数 → ``NaN``。"""
    if value is None:
        return math.nan
    try:
        x = float(value)
    except (TypeError, ValueError):
        return math.nan
    if math.isnan(x) or math.isinf(x) or abs(x) >= CTP_PRICE_SENTINEL_THRESHOLD:
        return math.nan
    return x


def _maybe_nan_zero(value: float) -> float:
    """L-05 修复:CTP 结算类字段盘中未出时可能填 0.0(而非 DBL_MAX),归 NaN。"""
    if value == 0.0:
        return math.nan
    return value


@dataclass
class CtpQuoteTick:
    """CTP 5 档行情快照(富行情)。"""

    instrument_id: str
    exchange_id: str
    last_price: float
    volume: int
    turnover: float
    open_interest: float
    upper_limit: float  # 涨停价(风控关键:保留 NaN 透传)
    lower_limit: float  # 跌停价
    pre_settlement: float
    settlement: float
    bid_price: list[float] = field(default_factory=list)  # 长度 5
    bid_volume: list[int] = field(default_factory=list)
    ask_price: list[float] = field(default_factory=list)
    ask_volume: list[int] = field(default_factory=list)
    update_time: str = ""
    update_millisec: int = 0
    trading_day: str = ""
    action_day: str = ""
    ts_event: int = 0  # 纳秒时间戳(由适配层补)

    @classmethod
    def from_ctp_field(
        cls,
        field_obj: Any,
        *,
        instrument_id: str | None = None,
        exchange_id: str | None = None,
        ts_event: int = 0,
    ) -> CtpQuoteTick:
        """从 ``CThostFtdcDepthMarketDataField``(或 duck-typed 等价物)拷贝字段.

        在 SPI 回调的 C++ 线程内调用,**只做纯字段拷贝 + 哨兵归一**,绝不持有
        Swig 指针跨线程(草案 §4)。``instrument_id`` / ``exchange_id`` 缺省时
        从 field 的 ``InstrumentID`` / ``ExchangeID`` 取。
        """
        g = field_obj
        inst = instrument_id if instrument_id is not None else getattr(g, "InstrumentID", "")
        exch = exchange_id if exchange_id is not None else getattr(g, "ExchangeID", "")

        bid_price: list[float] = []
        bid_volume: list[int] = []
        ask_price: list[float] = []
        ask_volume: list[int] = []
        for i in range(1, _DEPTH + 1):
            bid_price.append(normalize_ctp_price(getattr(g, f"BidPrice{i}", None)))
            ask_price.append(normalize_ctp_price(getattr(g, f"AskPrice{i}", None)))
            bid_volume.append(int(getattr(g, f"BidVolume{i}", 0) or 0))
            ask_volume.append(int(getattr(g, f"AskVolume{i}", 0) or 0))

        return cls(
            instrument_id=inst,
            exchange_id=exch,
            last_price=normalize_ctp_price(getattr(g, "LastPrice", None)),
            volume=max(0, int(getattr(g, "Volume", 0) or 0)),
            turnover=float(getattr(g, "Turnover", 0.0) or 0.0),
            open_interest=float(getattr(g, "OpenInterest", 0.0) or 0.0),
            upper_limit=normalize_ctp_price(getattr(g, "UpperLimitPrice", None)),
            lower_limit=normalize_ctp_price(getattr(g, "LowerLimitPrice", None)),
            pre_settlement=_maybe_nan_zero(
                normalize_ctp_price(getattr(g, "PreSettlementPrice", None))
            ),
            settlement=_maybe_nan_zero(normalize_ctp_price(getattr(g, "SettlementPrice", None))),
            bid_price=bid_price,
            bid_volume=bid_volume,
            ask_price=ask_price,
            ask_volume=ask_volume,
            update_time=str(getattr(g, "UpdateTime", "") or ""),
            update_millisec=int(getattr(g, "UpdateMillisec", 0) or 0),
            trading_day=str(getattr(g, "TradingDay", "") or ""),
            action_day=str(getattr(g, "ActionDay", "") or ""),
            ts_event=ts_event,
        )

    # ── 富行情访问器(供风控取价,纯函数) ──────────────────────
    def best_bid(self) -> float:
        return self.bid_price[0] if self.bid_price else math.nan

    def best_ask(self) -> float:
        return self.ask_price[0] if self.ask_price else math.nan

    def mid(self) -> float:
        """买一卖一中间价;任一缺失(NaN)则退化为另一侧,均缺失返回 NaN。"""
        bid, ask = self.best_bid(), self.best_ask()
        bid_ok, ask_ok = not math.isnan(bid), not math.isnan(ask)
        if bid_ok and ask_ok:
            return (bid + ask) / 2.0
        if bid_ok:
            return bid
        if ask_ok:
            return ask
        return math.nan

    def has_valid_limits(self) -> bool:
        """涨跌停价是否均有效(非 NaN);风控判断市价单可否模拟的前提。"""
        return not math.isnan(self.upper_limit) and not math.isnan(self.lower_limit)

    def to_nautilus_quote_tick(
        self, instrument: Any, *, ts_init: int | None = None
    ) -> QuoteTick | None:
        """转 NT ``QuoteTick`` 喂 DataEngine(M1b #18)。

        用 ``instrument`` 的 ``price_precision`` / ``size_precision`` 量化买一/卖一
        价量,``instrument_id`` 直接取 ``instrument.id``(已带真实交易所 venue)。

        **fail-closed**:CTP 哨兵归一后,买一或卖一价无效(``NaN`` / ``<= 0``)即
        **整笔返回 ``None``**(涨跌停 / 集合竞价无报价时不喂脏 tick 进 NT,对齐华鑫
        ``_validate_price_fields``)。

        ``ts_init`` 由调用方传 NT ``LiveClock`` 的 wall ns;缺省退化为 ``ts_event``。
        CTP 的 ``UpdateTime``(HH:MM:SS)缺日期与时区,无法直接得 epoch ns,故 M1b
        以接收时刻(``ts_init``)作 ``ts_event`` 兜底,真实交易所时间留 M2 解析。
        """
        try:
            from nautilus_trader.model import QuoteTick as _NTQuoteTick
            from nautilus_trader.model import Price, Quantity
        except ImportError:  # pragma: no cover - 无 nautilus 环境
            return None

        bid, ask = self.best_bid(), self.best_ask()
        bid_sz = self.bid_volume[0] if self.bid_volume else 0
        ask_sz = self.ask_volume[0] if self.ask_volume else 0
        if (
            math.isnan(bid)
            or math.isnan(ask)
            or bid <= 0.0
            or ask <= 0.0
            or bid_sz < 0
            or ask_sz < 0
        ):
            return None

        pp = int(instrument.price_precision)
        sp = int(instrument.size_precision)

        now = int(ts_init) if ts_init is not None else 0
        ts_event = int(self.ts_event) if self.ts_event and self.ts_event > 0 else now
        ts_event = max(0, min(ts_event, _MAX_TIMESTAMP_NS))
        # NT 约定 ts_event <= ts_init;接收时刻不早于事件时刻。
        ts_init_v = max(0, min(max(now, ts_event), _MAX_TIMESTAMP_NS))

        try:
            return _NTQuoteTick(
                instrument_id=instrument.id,
                bid_price=Price(bid, pp),
                ask_price=Price(ask, pp),
                bid_size=Quantity(bid_sz, sp),
                ask_size=Quantity(ask_sz, sp),
                ts_event=ts_event,
                ts_init=ts_init_v,
            )
        except (ValueError, OverflowError) as exc:
            # NT Price/Quantity 越界(value > PRICE_MAX ≈ 9.2e9,实测见 test)或精度异常:
            # 整笔丢弃,不让脏价以未处理异常冒泡进 loop 回调。哨兵阈值 1e300 远高于
            # PRICE_MAX,故介于二者之间的损坏/错位价会漏过 NaN 归一,需此兜底(对齐华鑫
            # HuaxinQuoteTick.to_nautilus_quote_tick 的 try→None 防线)。
            logger.warning(
                "CtpQuoteTick→NT QuoteTick 构造失败,丢弃该 tick(inst=%s bid=%s ask=%s): %s",
                getattr(instrument, "id", "?"),
                bid,
                ask,
                exc,
            )
            return None


__all__ = [
    "CTP_PRICE_SENTINEL_THRESHOLD",
    "CtpQuoteTick",
    "normalize_ctp_price",
]
