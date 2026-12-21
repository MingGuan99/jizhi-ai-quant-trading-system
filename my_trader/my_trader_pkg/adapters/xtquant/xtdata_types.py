"""xtquant <-> NautilusTrader 常量与类型映射表"""

from dataclasses import dataclass

from nautilus_trader.model import CustomData as Data
from nautilus_trader.model import InstrumentId

# rc7 pyo3 禁止 Python 子类化 CustomData（实测 TypeError）；XtL2OrderTick 保持
# 普通 dataclass，发布时由 DataEngine 路径用 ``CustomData(XtL2OrderTick(...))`` 包装。
_CUSTOM_DATA_TYPE = Data


# xtdata K线周期 → NautilusTrader BarAggregation
# xtdata period: tick / 1m / 5m / 15m / 30m / 1h / 1d / 1w / 1mon
XTDATA_PERIOD_MAP: dict[str, str] = {
    "tick": "TICK",
    "1m": "MINUTE_1",
    "5m": "MINUTE_5",
    "15m": "MINUTE_15",
    "30m": "MINUTE_30",
    "1h": "HOUR_1",
    "1d": "DAY_1",
    "1w": "WEEK_1",
    "1mon": "MONTH_1",
}

# xtdata Level2 逐笔周期串（subscribe_quote(period=...) 与 get_l2_transaction /
# get_l2_order 查询共用）。字段说明见 .trae/rules/xtquant_xtdata_api.md §1271-1294。
XTDATA_L2_PERIOD_TRANSACTION = "l2transaction"
XTDATA_L2_PERIOD_ORDER = "l2order"
# 受支持的 Level2 逐笔周期白名单（订阅入口 fail-fast 校验用）
XTDATA_L2_PERIODS: frozenset[str] = frozenset(
    {
        XTDATA_L2_PERIOD_TRANSACTION,
        XTDATA_L2_PERIOD_ORDER,
    }
)

# xtdata 全推快照字段名
XTDATA_BID_PRICES = [f"bidPrice[{i}]" for i in range(10)]
XTDATA_BID_VOLS = [f"bidVol[{i}]" for i in range(10)]
XTDATA_ASK_PRICES = [f"askPrice[{i}]" for i in range(10)]
XTDATA_ASK_VOLS = [f"askVol[{i}]" for i in range(10)]

# Level1 全推快照字段（get_full_tick 返回的单标的数据）
XTDATA_L1_SNAPSHOT_FIELDS = (
    [
        "lastPrice",
        "lastClose",
        "lastSettlementPrice",
        "open",
        "high",
        "low",
        "volume",
        "amount",
        "time",
    ]
    + XTDATA_BID_PRICES[:5]
    + XTDATA_BID_VOLS[:5]
    + XTDATA_ASK_PRICES[:5]
    + XTDATA_ASK_VOLS[:5]
)


@dataclass
class XtL2OrderTick:
    """xtquant Level2 逐笔委托 tick（``period='l2order'``）.

    承载 NT 无原生类型的逐笔委托明细（委托号/委托类型/委托方向）。
    字段映射自 xtdata ``l2order`` 周期（见 ``.trae/rules/xtquant_xtdata_api.md``
    §1271-1280）::

        time               → ts_event (ms → ns)
        price              → price
        volume             → volume
        entrustNo          → entrust_no
        entrustType        → entrust_type
        entrustDirection   → entrust_direction

    采用与 ``HuaxinLevel2Data`` 相同的普通 ``@dataclass`` 形态（仅进程内
    MessageBus 消费，无 to_dict/arrow 序列化调用点）；发布时经
    ``CustomData(XtL2OrderTick)`` 包装走 NT DataEngine 标准自定义数据路径
    （``DataEngine._handle_custom_data`` → ``get_custom_data_topic`` 要求
    ``instrument_id`` 为 ``InstrumentId`` 对象，故此处用对象而非字符串），
    消费方可通过自定义数据订阅或进程内回调注册表取用。
    """

    instrument_id: InstrumentId = InstrumentId.from_str("000000.NULL")  # pragma: no mutate
    price: float = 0.0
    volume: float = 0.0
    entrust_no: str = ""
    entrust_type: int = 0
    entrust_direction: int = 0
    ts_event: int = 0
    ts_init: int = 0

    def __repr__(self) -> str:  # pragma: no mutate
        return (
            f"XtL2OrderTick(instrument_id={self.instrument_id.value!r}, "
            f"price={self.price}, volume={self.volume}, "
            f"entrust_no={self.entrust_no!r}, entrust_type={self.entrust_type}, "
            f"entrust_direction={self.entrust_direction})"
        )
