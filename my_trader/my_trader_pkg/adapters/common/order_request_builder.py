"""订单请求构造器（D-06 拆分 — 第二刀, 2026-05-07 v2）.

从 ``execution.py`` 抽出 2 个高内聚的"订单字段构造"方法：

- :func:`convert_to_huaxin_request` —— NT ``Order`` → ``HuaxinOrderRequest``
  字段映射（拆解 instrument_id、解析方向、推断价格类型/时间属性）
- :func:`get_lot_size` —— 按证券代码前缀返回整手大小（含 LRU 缓存 +
  ``MT_EXECUTION_LOT_SIZE_<INSTRUMENT_ID>`` 环境变量覆盖）

设计形态与 ``price_gate.py`` / ``cleanup.py`` 一致：``client`` 首参 +
裸函数；``HuaxinExecutionClient`` 上保留 ``_convert_to_huaxin_request`` /
``_get_lot_size`` 实例方法作为薄 delegate，让 tests 通过
``client._convert_to_huaxin_request(order)`` /
``monkeypatch.setattr(c, "_convert_to_huaxin_request", ...)`` 等路径
100% 兼容.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

from my_trader_pkg.adapters.common import extract_order_type_str as _extract_order_type_str
from my_trader_pkg.env_utils import env_str_raw

from my_trader_pkg.adapters.common.code_resolver import resolve_xt_code
from my_trader_pkg.adapters.common.constants import (
    HUAXIN_ORDER_PRICE_TYPE_LIMIT,
    HUAXIN_TIME_CONDITION_GFD,
    HUAXIN_VOLUME_CONDITION_ANY,
    map_nt_order_type_to_huaxin,
)
from my_trader_pkg.adapters.common.exchange_resolver import ExchangeResolver
from my_trader_pkg.adapters.common.types import HuaxinOrderRequest

if TYPE_CHECKING:
    from typing import Any as Order


logger = logging.getLogger("hx.huaxin.order_request_builder")

# NT / xtquant / 华鑫柜台 venue 异构: Cache 可能按 XSHG 入库, 下单路径传 SH.
_VENUE_ALIASES: dict[str, tuple[str, ...]] = {
    "SH": ("SH", "XSHG", "SSE"),
    "SS": ("SH", "XSHG", "SSE"),
    "XSHG": ("XSHG", "SH", "SSE"),
    "SSE": ("SSE", "SH", "XSHG"),
    "SZ": ("SZ", "XSHE", "SZSE"),
    "XSHE": ("XSHE", "SZ", "SZSE"),
    "SZSE": ("SZSE", "SZ", "XSHE"),
    "BJ": ("BJ", "BSE", "BJSE", "BJE"),
    "BSE": ("BSE", "BJ", "BJSE"),
    "BJSE": ("BJSE", "BJ", "BSE"),
    "BJE": ("BJE", "BJ"),
}


def convert_to_huaxin_request(
    client: Any,
    order: Order,
) -> HuaxinOrderRequest:
    """将 NautilusTrader ``Order`` 转换为华鑫下单请求.

    Parameters
    ----------
    client: Any
        执行客户端实例（仅取 ``client._account`` 字段）.
    order : Order
        NautilusTrader 订单对象.

    Returns
    -------
    HuaxinOrderRequest
        华鑫柜台下单请求的字段集.

    Raises
    ------
    ValueError
        instrument_id 缺少交易所后缀、交易所未识别、或方向未支持.
    """
    instrument_str = str(order.instrument_id)
    if "." in instrument_str:
        symbol, exchange_suffix = instrument_str.split(".", 1)
    else:
        raise ValueError(
            f"instrument_id 格式错误，缺少交易所后缀: {instrument_str}（期望格式如 '600000.SH'）"
        )

    try:
        ident = ExchangeResolver.from_suffix(exchange_suffix)
    except ValueError as exc:
        raise ValueError(
            f"未知的交易所代码: {exchange_suffix}（instrument_id={instrument_str}），无法确定市场代码"
        ) from exc
    exchange = ident.full
    market_id = ident.market_id

    side_str = getattr(order, "side", None)
    side_str = getattr(side_str, "name", str(side_str)).upper() if side_str is not None else ""
    if side_str not in ("BUY", "SELL"):
        raise ValueError(f"不支持的订单方向: {order.side!r}")

    order_type_str = _extract_order_type_str(order)

    # H-07 修复（2026-05-08）：price_type 走权威 map_nt_order_type_to_huaxin,
    # 替代旧 ``order_type_str in ("MARKET","MOC","MOO")`` 的字符串比较 —— 后者
    # 对 ``MARKET_TO_LIMIT`` / 五档剩转限等类型会错误归类为 LIMIT；
    # send_order_to_huaxin 内部本就再用同一权威映射重算并覆盖，但 request 字段
    # 传出后审计 / persist / TCA 等下游消费方读到错值即漂移. 这里统一权威映射,
    # 单一 source-of-truth.
    try:
        request_price_type = map_nt_order_type_to_huaxin(order_type_str)
    except ValueError:
        # 历史调用方可能直接传字符串字面量（不在 NT 枚举内）；保守 fail-fast
        # 等价等价于旧 fallback：未知类型不应到此层，让 send_order_to_huaxin 早期拒.
        request_price_type = HUAXIN_ORDER_PRICE_TYPE_LIMIT

    return HuaxinOrderRequest(
        instrument_id=instrument_str,
        exchange=exchange,
        price=(
            order.price.as_double()
            if (
                hasattr(order, "price")
                and order.price is not None
                and hasattr(order.price, "as_double")
            )
            else (
                float(order.price) if hasattr(order, "price") and order.price is not None else 0.0
            )
        ),
        quantity=(
            order.quantity.as_double()
            if hasattr(order.quantity, "as_double")
            else float(order.quantity)
        ),
        side=side_str,
        order_type=order_type_str,
        client_order_id=str(order.client_order_id),
        strategy_id=str(order.strategy_id) if hasattr(order, "strategy_id") else "",
        account_id=client._account,
        security_id=symbol,
        market_id=market_id,
        price_type=request_price_type,
        time_condition=HUAXIN_TIME_CONDITION_GFD,
        volume_condition=HUAXIN_VOLUME_CONDITION_ANY,
    )


def _bound_attr(obj: Any, name: str) -> Any:
    """只读实例 vars() 上已绑定的属性, 避免 MagicMock getattr 自动造假对象."""
    try:
        d = vars(obj)
    except TypeError:
        return None
    if not isinstance(d, dict):
        return None
    return d.get(name)


def _is_unittest_mock(obj: Any) -> bool:
    """识别 unittest.mock 替身 (含 NonCallableMock 等未列名子类)."""
    mod = type(obj).__module__ or ""
    return mod == "unittest.mock" or mod.startswith("unittest.mock.")


def _client_attr(obj: Any, name: str) -> Any:
    """先读 vars(); Cython/slots 再 getattr. unittest.mock 禁止 getattr (会造假对象)."""
    bound = _bound_attr(obj, name)
    if bound is not None:
        return bound
    if _is_unittest_mock(obj):
        return None
    return getattr(obj, name, None)


def _instrument_lookup_keys(instrument_id: str) -> list[str]:
    """生成 Cache 查询候选, 覆盖 .SH/.XSHG/.SSE 等异构 venue.

    裸代码先走 ``resolve_xt_code`` (600→SH, 000→SZ), 禁止一律拼 ``.XSHG``
    把深市标的查到沪市 Cache 槽. 路由失败 fail-close 返回空列表, 禁止猜 ``.SH``.
    """
    raw = str(instrument_id).strip()
    if not raw:
        return []
    if "." not in raw:
        routed = resolve_xt_code(f"{raw}.XTQUANT")
        if "." in routed and not routed.endswith(".XTQUANT"):
            raw = routed
        else:
            return []
    symbol, venue = raw.rsplit(".", 1)
    aliases = _VENUE_ALIASES.get(venue.upper(), (venue.upper(),))
    seen: set[str] = set()
    out: list[str] = []
    for alias in aliases:
        key = f"{symbol}.{alias}"
        if key not in seen:
            seen.add(key)
            out.append(key)
    return out


def _coerce_positive_lot(lot: Any) -> int | None:
    """把 instrument.lot_size 收成正整数; 拒绝 Mock / 非数值."""
    if lot is None or isinstance(lot, bool) or _is_unittest_mock(lot):
        return None
    if isinstance(lot, int):
        return lot if lot > 0 else None
    if isinstance(lot, float):
        if lot != lot or lot <= 0 or lot == float("inf"):
            return None
        val = int(lot)
        return val if val > 0 else None
    as_double = getattr(type(lot), "as_double", None)
    if callable(as_double):
        try:
            converted = as_double(lot)
        except (TypeError, ValueError, AttributeError):
            return None
        return _coerce_positive_lot(converted)
    return None


def _lot_size_from_explicit_instrument(client: Any) -> int | None:
    """仅读 client._instrument.lot_size; 不查 Cache."""
    inst = _client_attr(client, "_instrument")
    if inst is None:
        return None
    return _coerce_positive_lot(getattr(inst, "lot_size", None))


def _lot_size_from_client_cache(client: Any, instrument_id: str) -> int | None:
    """从 client 绑定的 Cache 读 lot_size; 不可得返回 None."""
    cache = _client_attr(client, "_cache") or _client_attr(client, "cache")
    if cache is None or not hasattr(cache, "instrument"):
        return None
    try:
        from nautilus_trader.model import InstrumentId
    except ImportError:
        return None
    for key in _instrument_lookup_keys(instrument_id):
        try:
            found = cache.instrument(InstrumentId.from_str(key))
        except (ValueError, TypeError, AttributeError):
            found = None
        if found is None:
            continue
        lot = _coerce_positive_lot(getattr(found, "lot_size", None))
        if lot is not None:
            return lot
    return None


def _code_table_lot_size(instrument_id: str) -> int:
    """A 股代码段整手表 (科创 200 / 可转债 10 / 默认 100)."""
    code = instrument_id.split(".")[0]
    suffix = instrument_id.rsplit(".", 1)[-1].upper() if "." in instrument_id else ""
    if suffix == "BJ" or code.startswith(("4", "8")):
        return 100
    if code.startswith(("688", "689")):
        return 200
    if any(
        code.startswith(p)
        for p in ("000", "001", "002", "003", "300", "301", "600", "601", "603", "605")
    ):
        return 100
    if any(code.startswith(p) for p in ("11", "12", "13")):
        return 10
    if any(code.startswith(p) for p in ("01", "02")):
        return 10
    if any(code.startswith(p) for p in ("15", "16", "18", "50", "51", "52", "56", "58")):
        return 100
    if any(code.startswith(p) for p in ("07", "08", "09", "70", "71", "78", "72", "73", "79")):
        return 1 if suffix == "SZ" else 10
    return 100


def get_lot_size(client: Any, instrument_id: str) -> int:
    """根据证券代码返回整手大小（A 股规则）.

    M-03 修复（2026-05-08）：补全北交所、新股申购配号、REITs、可转债申购等代码段，
    避免历史 fallback 100 让北交所申报数量被柜台拒. instrument_id 解析时
    兼容 ``600000`` / ``600000.SH`` / ``XXXX.BJ`` 多格式. 可通过
    ``MT_EXECUTION_LOT_SIZE_<INSTRUMENT_ID>`` 强制覆盖.

    规则：
      - 科创板（688 开头）：200 股/手
      - 主板 / 创业板（000/001/002/003/300/301/600/601/603/605 开头）：100 股/手
      - 北交所（8/4 开头）：100 股/手（限价 200 申报上限由柜台单独限制）
      - 债券（01/02/11/12/13 开头）：10 张/手
      - ETF / LOF / REITs（15/16/18/50/51/52/56/58 开头）：100 份/手
      - 新股 / 可转债申购（07/08/09/70/71/78/72/73/79 开头）：10 单位/手（沪市），1 单位/手（深市配号）
      - 默认：100

    结果缓存在 ``client._lot_size_cache`` 中，避免重复计算.

    N-03: env 覆盖之后读显式 ``_instrument``; Cache 手数不得压过代码段表的
    非默认规则 (科创 200 / 债 10 等) —— ``run_hft_engine`` 合成 Equity 的
    ``lot_size`` 复用 ``xt_a_share_lot_size`` (主板 100 / 科创 689·688 为 200,
    ED-D07 2026-09-28), 否则会改申报量取整. 主板代码段本就是 100 时 Cache 仍可赢.
    """
    cached = client._lot_size_cache.get(instrument_id)
    if cached is not None:
        return cached

    env_key = "MT_EXECUTION_LOT_SIZE_" + instrument_id.upper().replace(".", "_")
    # R8 P3 收敛: 动态键走 env_str_raw 直读白名单 (ConfigManager 无通配符键注册)
    env_val = env_str_raw(env_key)
    if env_val:
        try:
            lot_size = int(env_val)
            if lot_size > 0:
                client._lot_size_cache[instrument_id] = lot_size
                logger.debug(f"lot_size 从环境变量覆盖: {instrument_id} → {lot_size}")
                return lot_size
        except ValueError:
            logger.warning(f"环境变量 {env_key}={env_val!r} 非法，忽略")

    explicit = _lot_size_from_explicit_instrument(client)
    if explicit is not None:
        client._lot_size_cache[instrument_id] = explicit
        return explicit

    code_lot = _code_table_lot_size(instrument_id)
    cache_lot = _lot_size_from_client_cache(client, instrument_id)
    if cache_lot is not None and (code_lot == 100 or cache_lot == code_lot):
        lot_size = cache_lot
    else:
        lot_size = code_lot

    client._lot_size_cache[instrument_id] = lot_size
    return lot_size


__all__ = [
    "convert_to_huaxin_request",
    "get_lot_size",
]
