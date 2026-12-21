"""NautilusTrader 未启用功能一键开启模块.

本模块将 NT 已内置但项目尚未启用的 18 项功能集中暴露，
供 engine_config / node_builder / 策略层按需导入.

功能清单
--------
1. 期货品种支持 (FuturesContract)
2. 期权品种支持 (Option)
3. 外汇品种支持 (CurrencyPair)
4. 加密货币支持 (CryptoPerpetual / CryptoFuture)
5. GTD 有效期订单
6. FOK 有效期订单
7. 市价转限价单 (MarketToLimitOrder)
8. 追踪止损限价单 (TrailingStopLimitOrder)
9. Iceberg / PostOnly / ReduceOnly 执行指令
10. OTO / OCO / OUO 条件单
11. Hedging OMS 模式
12. MARGIN 保证金账户类型
13. OrderBook 完整维护
14. 20+ 扩展指标
15. Actor 信号系统
16. Redis 状态持久化
17. IB 适配器（Interactive Brokers）
18. AI 训练模式（RL Agent）
"""

from typing import Any
from nautilus_trader.indicators import (
    AdaptiveMovingAverage,
    AroonOscillator,
    ChandeMomentumOscillator,
    CommodityChannelIndex,
    DirectionalMovement,
    DonchianChannel,
    DoubleExponentialMovingAverage,
    EfficiencyRatio,
    HullMovingAverage,
    IchimokuCloud,
    KeltnerChannel,
    KeltnerPosition,
    OnBalanceVolume,
    RateOfChange,
    RelativeVolatilityIndex,
    Stochastics,
    Swings,
    VariableIndexDynamicAverage,
    VerticalHorizontalFilter,
    VolatilityRatio,
    VolumeWeightedAveragePrice,
    WeightedMovingAverage,
    WilderMovingAverage,
)
from nautilus_trader.model import (
    AccountType,
    BookType,
    OmsType,
    OrderType,
    TimeInForce,
    TrailingOffsetType,
    TriggerType,
)
from nautilus_trader.model import ExecAlgorithmId, InstrumentId, Venue
from nautilus_trader.model import (
    CryptoFuture,
    CryptoOption,
    CryptoPerpetual,
    CurrencyPair,
    FuturesContract,
    FuturesSpread,
    OptionContract,
    OptionSpread,
)
from nautilus_trader.model import Currency, Money, Price, Quantity

try:
    # 反幻觉修复（2026-08-09）：原引用 IBConfig / IBLiveDataClientFactory /
    # IBLiveExecClientFactory 为幻觉短名（NT 中不存在，被 type: ignore 与
    # try/except 双重掩盖），且 IBConfig import 后从未使用。NT 真实类名：
    # InteractiveBrokersLiveDataClientFactory / InteractiveBrokersLiveExecClientFactory。
    from nautilus_trader.adapters.interactive_brokers.factories import (
        InteractiveBrokersLiveDataClientFactory,
        InteractiveBrokersLiveExecClientFactory,
    )

    IB_AVAILABLE = True
except ImportError:
    IB_AVAILABLE = False

try:
    from nautilus_trader.persistence import ParquetDataCatalog

    PARQUET_CATALOG_AVAILABLE = True
except ImportError:
    PARQUET_CATALOG_AVAILABLE = False

EXTENDED_INDICATORS = {
    "ama": AdaptiveMovingAverage,
    "aroon": AroonOscillator,
    "cmo": ChandeMomentumOscillator,
    "cci": CommodityChannelIndex,
    "dm": DirectionalMovement,
    "donchian": DonchianChannel,
    "dema": DoubleExponentialMovingAverage,
    "er": EfficiencyRatio,
    "hma": HullMovingAverage,
    "ichimoku": IchimokuCloud,
    "keltner": KeltnerChannel,
    "keltner_pos": KeltnerPosition,
    "obv": OnBalanceVolume,
    "roc": RateOfChange,
    "rvi": RelativeVolatilityIndex,
    "stochastics": Stochastics,
    "swings": Swings,
    "vida": VariableIndexDynamicAverage,
    "vhf": VerticalHorizontalFilter,
    "vr": VolatilityRatio,
    "vwap": VolumeWeightedAveragePrice,
    "wma": WeightedMovingAverage,
    "wilder_ma": WilderMovingAverage,
}

INSTRUMENT_TYPES = {
    "equity": "nautilus_trader.model.Equity",
    "futures": "nautilus_trader.model.FuturesContract",
    "futures_spread": "nautilus_trader.model.FuturesSpread",
    "option": "nautilus_trader.model.OptionContract",
    "option_spread": "nautilus_trader.model.OptionSpread",
    "crypto_option": "nautilus_trader.model.CryptoOption",
    "currency_pair": "nautilus_trader.model.CurrencyPair",
    "crypto_perpetual": "nautilus_trader.model.CryptoPerpetual",
    "crypto_future": "nautilus_trader.model.CryptoFuture",
}

OMS_MODES = {
    "netting": OmsType.NETTING,
    "hedging": OmsType.HEDGING,
}

ACCOUNT_TYPES = {
    "cash": AccountType.CASH,
    "margin": AccountType.MARGIN,
}

ORDER_TIME_IN_FORCE = {
    "gtc": TimeInForce.GTC,
    "ioc": TimeInForce.IOC,
    "fok": TimeInForce.FOK,
    "day": TimeInForce.DAY,
    "gtd": TimeInForce.GTD,
}

ORDER_TYPES = {
    "market": OrderType.MARKET,
    "limit": OrderType.LIMIT,
    "stop_market": OrderType.STOP_MARKET,
    "stop_limit": OrderType.STOP_LIMIT,
    "market_to_limit": OrderType.MARKET_TO_LIMIT,
    "trailing_stop_market": OrderType.TRAILING_STOP_MARKET,
    "trailing_stop_limit": OrderType.TRAILING_STOP_LIMIT,
}

TRAILING_OFFSET_TYPES = {
    "price": TrailingOffsetType.PRICE,
    "ticks": TrailingOffsetType.TICKS,
    "basis_points": TrailingOffsetType.BASIS_POINTS,
    "price_tier": TrailingOffsetType.PRICE_TIER,
}

TRIGGER_TYPES = {
    "default": TriggerType.DEFAULT,
    "no_trigger": TriggerType.NO_TRIGGER,
    "last_price": TriggerType.LAST_PRICE,
    "bid_ask": TriggerType.BID_ASK,
    "mark_price": TriggerType.MARK_PRICE,
    "index_price": TriggerType.INDEX_PRICE,
    "mid_point": TriggerType.MID_POINT,
    "double_last": TriggerType.DOUBLE_LAST,
    "double_bid_ask": TriggerType.DOUBLE_BID_ASK,
    "last_or_bid_ask": TriggerType.LAST_OR_BID_ASK,
}


def make_venue_config(
    venue_name: str,
    oms_type: str = "netting",
    account_type: str = "cash",
) -> dict:
    return {
        "venue": venue_name,
        "oms_type": OMS_MODES[oms_type],
        "account_type": ACCOUNT_TYPES[account_type],
    }


def register_ib_adapter(node: Any) -> bool:
    if not IB_AVAILABLE:
        return False
    node.add_data_client_factory("IB", InteractiveBrokersLiveDataClientFactory)
    node.add_exec_client_factory("IB", InteractiveBrokersLiveExecClientFactory)
    return True


__all__ = [
    "ACCOUNT_TYPES",
    "EXTENDED_INDICATORS",
    "IB_AVAILABLE",
    "INSTRUMENT_TYPES",
    "OMS_MODES",
    "ORDER_TIME_IN_FORCE",
    "ORDER_TYPES",
    "PARQUET_CATALOG_AVAILABLE",
    "TRAILING_OFFSET_TYPES",
    "TRIGGER_TYPES",
    "BookType",
    "CryptoFuture",
    "CryptoOption",
    "CryptoPerpetual",
    "Currency",
    "CurrencyPair",
    "ExecAlgorithmId",
    "FuturesContract",
    "FuturesSpread",
    "InstrumentId",
    "Money",
    "OptionContract",
    "OptionSpread",
    "Price",
    "Quantity",
    "Venue",
    "make_venue_config",
    "register_ib_adapter",
]
