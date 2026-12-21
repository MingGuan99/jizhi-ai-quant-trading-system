"""xtdata 原始行情 → NautilusTrader 标准类型转换器"""

from __future__ import annotations

import logging
import math
import time
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Mapping

if TYPE_CHECKING:  # 仅供 mypy 解析类型注解（1.231 类型桩名）
    from ._nt_compat import (
        BookOrder,
        OrderBookDepth,
        QuoteTick,
        TradeTick,
    )
    from ._nt_compat import AggressorSide, OrderSide, RecordFlag
    from ._nt_compat import InstrumentId, TradeId
    from ._nt_compat import Price, Quantity
else:  # 运行时：rc7/1.231 双栈动态解析
    from ._nt_compat import (
        AggressorSide,
        BookOrder,
        InstrumentId,
        OrderBookDepth,
        OrderSide,
        Price,
        Quantity,
        QuoteTick,
        RecordFlag,
        TradeId,
        TradeTick,
    )

from my_trader_pkg.adapters.common.safe_parse import safe_float as _sp_float

from .xtdata_types import XtL2OrderTick

logger = logging.getLogger(__name__)  # pragma: no mutate


def _parse_xt_tick_time_ns(data: Mapping[str, Any]) -> int:
    """D-7 / R3-D12: xtdata tick 的 ``time``(ms) → 交易所事件时间 ns 的唯一权威实现.

    失败/None/非数值/≤0 返回 0。xtdata_client 的 ts_event 路径与
    ``xtdata_tick_to_extras`` 的 timestamp_ns 路径共用本实现（单源化，
    消除「同语义双实现、守卫不一致」漂移风险）。
    """
    raw = data.get("time")
    if raw is None:
        return 0
    try:
        ms = int(raw)
    except (TypeError, ValueError, OverflowError):
        # P2 (pre-release audit 2026-08-08): int(float("inf")) 抛 OverflowError
        # 而非 ValueError, 漏捕会违背本函数"失败返回 0"契约并逃逸到行情热路径.
        return 0
    if ms <= 0:
        return 0
    ns = ms * 1_000_000
    # BUG-XTD-106（XTD 一轮）: 未来/巨大 time 会毒化 client._ts_event_last
    # 非递减钳位表（该表只前钳不回落）→ 后续真 tick 被永久钳到未来时刻、
    # K 线落未来桶。解析层拒收 now+24h 之外的戳，回落 ts_init（本地钟）兜底。
    if ns > time.time_ns() + 24 * 3600 * 1_000_000_000:
        return 0
    return ns


def _safe_float(v: Any) -> float:
    """数值兜底：委托 ``adapters.common.safe_parse.safe_float``（唯一权威）。

    口径：不拒 bool（``float(True)==1.0``）、透传负数、NaN/Inf 拒为 0.0
    （与历史实现逐字节等价）。
    """
    return _sp_float(v, 0.0, reject_bool=False)


def _safe_price(v: Any) -> float:
    """价位安全转 float：委托 safe_parse.safe_float（唯一权威）。

    跟 ``_safe_float`` 区别只在加了 ``reject_negative=True``——首档价不应为负。
    """
    return _sp_float(v, 0.0, reject_bool=False, reject_negative=True)


def _safe_nonneg_float(v: Any) -> float:
    """安全转非负 float：委托 safe_parse.safe_float（唯一权威）。

    用于累计成交量/成交额等不应为负的统计字段。与 ``_safe_price`` 语义相同
    （``reject_negative=True``），以更直观的名称区分非价格字段。
    """
    return _sp_float(v, 0.0, reject_bool=False, reject_negative=True)


def _first_level_raw(data: dict[str, Any], list_key: str, flat_key: str) -> Any:
    """取首档原始值(未清洗). 兼容 list 形式 (``"bidPrice": [...]``) 与
    flat 形式 (``"bidPrice[0]"``). 供 ``_first_level_prices`` 清洗与
    ``_is_dirty_price`` 脏判定**共用同一取值逻辑**, 防两处漂移.
    """
    arr = data.get(list_key)
    if isinstance(arr, (list, tuple)) and arr:
        return arr[0]
    return data.get(flat_key)


def _is_dirty_price(raw: Any) -> bool:
    """首档价是否为"是数值但非法"的脏数据 (``NaN`` / ``Inf`` / 负).

    收紧 (2026-06-19, 摘 PR#1130 的 2 个 P3 xfail; 恢复 M-13 clamp 之前的 fail-close
    设计意图): 价格不可能为无穷 / 负, 出现即数据源异常 → 调用方
    (``xtdata_tick_to_nautilus_quote_tick``) 据此拒整条 tick (fail-close).
    **缺失 / ``None`` / ``0`` / 非数值不算脏** —— 全推 ``subscribe_whole_quote``
    只发 L1, 首档常缺, 属正常无报价, 仍放行 (0.0 兜底). 绝不误伤全推正常 tick.
    """
    if raw is None or isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return False
    f = float(raw)
    return math.isnan(f) or math.isinf(f) or f < 0.0


def _first_level_prices(data: dict[str, Any]) -> tuple[float, float]:
    """提取首档买/卖价. 同时兼容两种 xtdata key 形式：

    - **list 形式** (新版全推回调常用): ``"bidPrice": [11.39, 11.38, ...]``
    - **flat 形式** (旧版 / get_full_tick 兼容): ``"bidPrice[0]": 11.39``

    返回 ``(bid_price, ask_price)``. NaN / Inf / 负 / None / 非数值字段一律当 0.0
    (M-13: 旧 ``float(bid or 0.0)`` 在 NaN 处透传, 因 ``nan`` 是 truthy). 注意此处仅做
    "清洗为合法非负 float"; 脏数据 (NaN/Inf/负) **拒整条 tick** 的判定由
    ``xtdata_tick_to_nautilus_quote_tick`` 经 ``_is_dirty_price`` 前置完成.
    """
    bid = _first_level_raw(data, "bidPrice", "bidPrice[0]")
    ask = _first_level_raw(data, "askPrice", "askPrice[0]")
    return _safe_price(bid), _safe_price(ask)


def _first_level_sizes(data: dict[str, Any]) -> tuple[float, float]:
    """提取首档买/卖量. key 形式约定同 ``_first_level_prices``.

    NaN / Inf / 负 / 非数值字段一律当 0.0 (M-13: 与 price 守卫语义对齐).
    """
    bid = _first_level_raw(data, "bidVol", "bidVol[0]")
    ask = _first_level_raw(data, "askVol", "askVol[0]")
    return _safe_price(bid), _safe_price(ask)


# NT ``Price`` / ``Quantity`` 最大精度为 9 位小数. xtdata 推过来的 float 经常
# 带 repr 污染 (如 ``9.120000000000001``, repr 共 15 位小数). 直接 str() 会让
# Price.from_str 抛 "precision > 9", QuoteTick 被构造失败, 整条 tick 进 None
# 分支, 前端 K 线/分时丢实时. 这里统一把检测和格式化都收敛到 ≤9 位.
_NT_PRICE_MAX_PRECISION = 9  # pragma: no mutate


def _str_decimal_precision(value: object, max_precision: int = _NT_PRICE_MAX_PRECISION) -> int:
    """返回 ``value`` 在十进制下的"自然"小数位数, 已剥离 float-repr 污染.

    步骤::

        round(value, max_precision)  # 先量化到 NT 接受的上限
        repr(rounded)                # 用 repr 拿尾随零保留态
        len(<小数部分>)              # 推自然精度

    保证返回 ``[0, max_precision]``. 与 ``_format_with_precision`` 配合使用,
    后者按返回的精度做 ``f"{v:.{p}f}"`` 格式化, 给 NT ``Price.from_str``
    一个合规字符串. Python 的 ``str(10.50)`` 会输出 ``"10.5"``——本函数与之对齐.
    """
    if not isinstance(value, (int, float)):
        return 0  # pragma: no mutate
    if isinstance(value, bool):  # bool 是 int 子类, 避免误判
        return 0
    if math.isnan(float(value)) or math.isinf(float(value)):
        return 0  # pragma: no mutate
    try:
        rounded = round(float(value), max_precision)  # pragma: no mutate
    except (TypeError, ValueError, OverflowError):
        return 0  # pragma: no mutate
    s = repr(rounded)  # pragma: no mutate
    if "e" in s or "E" in s:
        # BUG-XTD-109（XTD 一轮）: <1e-4 的值 repr 进科学计数法（如 "1e-05"），
        # 此前直接返回精度 0 → _format_with_precision 按 "%.0f" 把值格式化成
        # "0"（L2 碎股量 / 极端小价被清零）。改用 Decimal 求自然十进制精度。
        d = Decimal(s)
        exp = d.as_tuple().exponent
        if not isinstance(exp, int) or exp >= 0:
            return 0  # pragma: no mutate
        return min(-exp, max_precision)
    if "." not in s:
        return 0  # pragma: no mutate
    return min(len(s.split(".", 1)[1]), max_precision)  # pragma: no mutate


def _format_with_precision(value: float, precision: int) -> str:
    """按固定小数位格式化, 保留尾随零, 用作 ``Price.from_str`` 输入."""
    p = max(0, min(int(precision), _NT_PRICE_MAX_PRECISION))  # pragma: no mutate
    if p <= 0:
        return f"{value:.0f}"  # pragma: no mutate
    return f"{value:.{p}f}"  # pragma: no mutate


def xtdata_tick_to_extras(data: dict[str, Any], ts_event_ns: int) -> dict[str, Any] | None:
    """从 xtdata tick 提取 NT ``QuoteTick`` 装不下的扩展字段.

    输出字段对齐 ``EventBridge.publish_quote`` 期望的 wire dict 子集，
    供 ``quote_extras_cache`` 缓存、``NautilusBridgeActor._on_quote`` 合并.

    xtdata 字段映射::

        lastPrice           → last_price
        volume              → volume       (本日累计 手 / 张)
        amount              → turnover     (本日累计成交额)
        open / high / low   → open / high / low
        lastClose           → pre_close
        transactionNum      → num_trades
        time                → timestamp_ns (xtdata 给的是 ms，转 ns)

    若 ``lastPrice`` 缺失或无效，返回 ``None``——意味着这条 tick 不值得缓存
    （仍可能产生 QuoteTick，但前端 last 字段维持 mid 拟合兜底）.
    """
    last_price = _safe_float(data.get("lastPrice"))  # pragma: no mutate
    if last_price <= 0.0:
        return None

    # xtdata time 字段是毫秒（UTC ms）；NT ts_event_ns 是进程时钟纳秒.
    # R3-D12: ms→ns 解析单源化 —— 与 xtdata_client 的 ts_event 路径共用
    # ``_parse_xt_tick_time_ns``（修前此处是另一套 isinstance/math.isnan 内联守卫,
    # 对 str 型 time 与 client 路径产出分叉）。失败用 ts_event_ns 兜底.
    timestamp_ns = _parse_xt_tick_time_ns(data)  # pragma: no mutate
    if timestamp_ns <= 0 and isinstance(ts_event_ns, int) and ts_event_ns > 0:
        timestamp_ns = ts_event_ns  # pragma: no mutate

    extras: dict[str, Any] = {
        "last_price": last_price,
        "volume": _safe_nonneg_float(data.get("volume")),
        "turnover": _safe_nonneg_float(data.get("amount")),
        "open": _safe_float(data.get("open")),  # pragma: no mutate
        "high": _safe_float(data.get("high")),  # pragma: no mutate
        "low": _safe_float(data.get("low")),  # pragma: no mutate
        "pre_close": _safe_float(data.get("lastClose")),  # pragma: no mutate
        "num_trades": int(_safe_float(data.get("transactionNum"))),  # pragma: no mutate
        "timestamp_ns": timestamp_ns,
    }  # pragma: no mutate
    return extras


def _quote_tick_precisions(instrument: Any | None) -> tuple[int, int]:
    """对齐已注册 instrument 的 price/size 精度, 避免 Sandbox 校验杀进程.

    NT ``SimulatedExchange.process_quote_tick`` 要求
    ``tick.bid_price.precision == instrument.price_precision`` 且
    ``tick.bid_size.precision == instrument.size_precision``,
    不匹配即 ``RuntimeError`` → DataEngine ``terminate immediately``
    (2026-08-24 动能确认五户 09:29 全灭: ``bid_size.precision=1`` vs
    ``size_precision=0``; ``bid_price.precision=1`` vs ``price_precision=2``).

    旧实现按 float repr 推断自然精度: ``vol=123.0`` → size=1, ``px=22.0`` →
    price=1, 与 ``run_hft_engine._register_a_share_instruments`` 合成 Equity
    (price=2 / size 默认 0) 冲突. 无 instrument 时与合成合约同口径 2/0.
    """
    if instrument is not None:
        try:
            pp = int(instrument.price_precision)
            sp = int(instrument.size_precision)
        except (TypeError, ValueError, OverflowError):
            pp = -1
            sp = -1
        if 0 <= pp <= _NT_PRICE_MAX_PRECISION and 0 <= sp <= _NT_PRICE_MAX_PRECISION:
            return pp, sp
    return 2, 0


def xtdata_tick_to_nautilus_quote_tick(
    data: dict[str, Any],
    instrument_id: InstrumentId,
    ts_init: int,
    ts_event: int,
    instrument: Any | None = None,
) -> QuoteTick | None:
    """将 xtdata 全推快照的单标的数据转为 NautilusTrader QuoteTick.

    xtdata get_full_tick() 返回的单标的数据结构：
        lastPrice, lastClose, open, high, low, volume, amount, time
        bidPrice[0..4], bidVol[0..4]
        askPrice[0..4], askVol[0..4]

    Args:
        data: xtdata 单标的快照 dict
        instrument_id: NT InstrumentId
        ts_init: NT 初始化时间戳 (ns)
        ts_event: 事件发生时间戳 (ns)
        instrument: 已注册 NT instrument; 有则用其 price/size 精度
            (Sandbox 撮合硬校验). 缺省按 A 股合成 Equity 2/0.

    Returns:
        QuoteTick | None: NaN/Inf/无效数据时返回 None
    """
    last_price = data.get("lastPrice", 0.0)  # pragma: no mutate
    bid_price, ask_price = _first_level_prices(data)
    bid_vol, ask_vol = _first_level_sizes(data)

    if (
        isinstance(last_price, bool)
        or not isinstance(last_price, (int, float))
        or math.isnan(last_price)
        or math.isinf(last_price)
    ):  # pragma: no mutate
        return None

    # 收紧 (2026-06-19, 摘 PR#1130 的 2 个 P3 xfail; 恢复 M-13 clamp 之前的 fail-close
    # 设计意图): 首档买/卖价为 NaN/Inf/负 这类"是数值但非法"的脏数据帧 → 拒整条 tick。
    # 价格不可能为无穷/负, 出现即数据源异常, 整帧 (含 last) 不可信; fail-close 比悄悄把脏价
    # clamp 成 0 更安全 (避免"数据损坏"信号被混入正常"无报价")。**缺失/0/非数值不算脏**
    # —— 全推 subscribe_whole_quote 只发 L1、首档常缺, 仍放行 (0.0 兜底, NT QuoteTick 允许 0)。
    # 脏价极罕见, 拒整条的瞬时断流代价可忽略, 下一帧即补。详见 _is_dirty_price。
    if _is_dirty_price(_first_level_raw(data, "bidPrice", "bidPrice[0]")) or _is_dirty_price(
        _first_level_raw(data, "askPrice", "askPrice[0]")
    ):
        return None

    # 至此 bid/ask 已非脏 (缺失/0/正常正数), _first_level_prices 经 _safe_price 已清洗为
    # 合法非负 float, 无需再 clamp。vol 维持 clamp 语义 (量为 0 = 该档无挂单, 属正常无报价,
    # 不因脏 vol 拒整条; _first_level_sizes 已清洗, 下面是二次保险)。
    if (
        not isinstance(bid_vol, (int, float)) or math.isnan(bid_vol) or math.isinf(bid_vol)
    ):  # pragma: no mutate
        bid_vol = 0  # pragma: no mutate
    if (
        not isinstance(ask_vol, (int, float)) or math.isnan(ask_vol) or math.isinf(ask_vol)
    ):  # pragma: no mutate
        ask_vol = 0  # pragma: no mutate
    bid_vol = max(bid_vol, 0)  # pragma: no mutate
    ask_vol = max(ask_vol, 0)  # pragma: no mutate

    # NT ``QuoteTick`` 要求 bid/ask 同精度; Sandbox 还要求与 instrument 一致.
    # 禁止再按 float repr 推断 (123.0 → size=1 会杀引擎, 见 _quote_tick_precisions).
    # last 仅作脏价守卫, 不参与精度抬升.
    del last_price  # 精度不再消费 last; 脏价守卫已在上方完成
    price_precision, size_precision = _quote_tick_precisions(instrument)

    try:
        tick = QuoteTick(  # pragma: no mutate
            instrument_id=instrument_id,
            bid_price=Price.from_str(_format_with_precision(float(bid_price), price_precision)),
            ask_price=Price.from_str(_format_with_precision(float(ask_price), price_precision)),
            bid_size=Quantity.from_str(_format_with_precision(float(bid_vol), size_precision)),
            ask_size=Quantity.from_str(_format_with_precision(float(ask_vol), size_precision)),
            ts_event=ts_event,
            ts_init=ts_init,
        )
        return tick
    except (ValueError, TypeError, OverflowError) as e:
        # 2026-10-03 审计：原实现静默 return None ⇒ 行情黑洞零信号。改为计数 + 节流
        # warning（与 L2 档位侧 _record_invalid_l2_volume 同形态）；返回语义不变。
        _record_invalid_quote_tick(instrument_id, bid_price, ask_price, e)
        return None  # pragma: no mutate


def apply_paper_sim_book_liquidity(tick: QuoteTick, *, lot_size: int = 100) -> QuoteTick:
    """paper-real: 把 L1 买卖量改成整手深池, 让 Sandbox 按报单量吃满.

    NT ``L1_MBP`` 按 ``QuoteTick.bid_size/ask_size`` 撮合; 真实行情一档常
    只有几十股且非整手. 价格仍用真实行情, 只改量. 价为 0 的一侧保持 0 量.
    """
    from my_trader_pkg.common.paper_account import paper_sim_book_qty

    qty = paper_sim_book_qty(lot_size)
    size_precision = int(tick.bid_size.precision)
    book = Quantity.from_str(_format_with_precision(float(qty), size_precision))
    zero = Quantity.from_str(_format_with_precision(0.0, size_precision))
    return QuoteTick(
        instrument_id=tick.instrument_id,
        bid_price=tick.bid_price,
        ask_price=tick.ask_price,
        bid_size=book if float(tick.bid_price) > 0 else zero,
        ask_size=book if float(tick.ask_price) > 0 else zero,
        ts_event=tick.ts_event,
        ts_init=tick.ts_init,
    )


# L2 十档 volume 显式守卫 (H-08): 跟 price 守卫四级 (isinstance + finite + 非负) 对齐.
# xtdata 偶尔推 NaN/Inf/负 vol, ``Quantity.from_str("nan")`` 抛 ``decimal.InvalidOperation``,
# ``str(float('inf'))`` → ``"inf"`` → ``int("inf")`` 抛 ``OverflowError``——
# 这俩都不被原 ``except (ValueError, TypeError)`` 捕获, 旧代码会让整个 depth 转换异常退出.
# 守卫层挡在 try 之前, 显式跳过坏档 + 模块计数器 + 节流 warning, 不再静默吞.
_invalid_volume_count = 0
_INVALID_VOLUME_LOG_INTERVAL = 100

# QuoteTick 构造失败观测（2026-10-03 审计）：原实现静默 ``return None`` ⇒ 单标的行情
# 黑洞（策略看见的是「无行情」而非「行情坏了」）且零信号 —— S4「失败但 exit 0」家族。
# 与 L2 档位侧 ``_record_invalid_l2_volume`` 同形态：计数 + 节流 warning。
_invalid_quote_tick_count = 0
_INVALID_QUOTE_TICK_LOG_INTERVAL = 100

# 2026-08-08 性能专项: depth10 补位零值模块级复用. NT Price/Quantity 为不可变
# 值对象, 跨 BookOrder 复用安全; 省掉每补位档各一次 from_str 解析 (全缺时 ~20 次/tick).
_PADDING_PRICE_ZERO = Price.from_str("0")
_PADDING_QTY_ZERO = Quantity.from_str("0")
_padding_by_precision: dict[tuple[int, int], tuple[Price, Quantity]] = {}


def _padding_for_precision(price_precision: int, size_precision: int) -> tuple[Price, Quantity]:
    """补位零值必须与 instrument 精度一致, 否则 NT 校验十档也会 terminate."""
    key = (int(price_precision), int(size_precision))
    hit = _padding_by_precision.get(key)
    if hit is not None:
        return hit
    px = Price.from_str(_format_with_precision(0.0, key[0]))
    qty = Quantity.from_str(_format_with_precision(0.0, key[1]))
    _padding_by_precision[key] = (px, qty)
    return px, qty


def _is_valid_l2_volume(v: Any) -> bool:
    """L2 十档 volume 显式守卫: 必须是非负 finite 数值."""
    if isinstance(v, bool):
        return False
    if not isinstance(v, (int, float)):
        return False
    try:
        if math.isnan(v) or math.isinf(v):
            return False
    except TypeError:
        return False
    return v >= 0


def _record_invalid_l2_volume(side: str, level: int, value: Any, err: Exception | None) -> None:
    """计数 + 节流日志: 每 ``_INVALID_VOLUME_LOG_INTERVAL`` 次记录一条 warning.

    Args:
        side: ``"bid"`` 或 ``"ask"``.
        level: 0~9 档位序号.
        value: 触发跳过的原始 volume 值.
        err: 守卫层拒为 ``None``; BookOrder 构造失败时为底层异常.
    """
    global _invalid_volume_count
    _invalid_volume_count += 1
    if _invalid_volume_count % _INVALID_VOLUME_LOG_INTERVAL == 1:
        if err is None:
            logger.warning(
                "L2 %s 第 %d 档 volume 无效 #%d: value=%r",
                side,
                level,
                _invalid_volume_count,
                value,
            )
        else:
            logger.warning(
                "L2 %s 第 %d 档 BookOrder 构造失败 #%d: value=%r err=%r",
                side,
                level,
                _invalid_volume_count,
                value,
                err,
            )


def _record_invalid_quote_tick(
    instrument_id: Any, bid_price: Any, ask_price: Any, err: Exception
) -> None:
    """计数 + 节流日志：每 ``_INVALID_QUOTE_TICK_LOG_INTERVAL`` 次记一条 warning。

    QuoteTick 构造失败原为**静默 return None**（2026-10-03 审计）：单标的行情由此
    消失，策略侧只能观察到「无行情」，无法区分「数据源没推」与「本进程转换失败」。
    本函数与 L2 档位侧 ``_record_invalid_l2_volume`` 同形态，保证失败可观测。
    """
    global _invalid_quote_tick_count
    _invalid_quote_tick_count += 1
    if _invalid_quote_tick_count % _INVALID_QUOTE_TICK_LOG_INTERVAL == 1:
        logger.warning(
            "QuoteTick 构造失败 #%d: instrument=%s bid=%r ask=%r err=%r",
            _invalid_quote_tick_count,
            instrument_id,
            bid_price,
            ask_price,
            err,
        )


def _l1_level_vol(vol: Any) -> float:
    return float(vol) if isinstance(vol, (int, float)) and vol > 0 else 0.0


def xtdata_l1_depth_arrays(
    data: dict[str, Any],
) -> tuple[list[float], list[float], list[float], list[float]]:
    """提取 L1 tick 的五档真档数组 (D-2′ 旁路缓存, 不构造任何 NT 对象).

    L1 全推不再构建 ``OrderBookDepth10`` (2026-09-05: NT 无 5 档簿类型,
    补位 10+10 ``BookOrder`` 占每 tick 转换成本 ~80%), 五档经本函数提取后
    写入 ``adapters.quote_depth_cache`` 供桥接 wire 合并回退读取。

    - list 形 (``"bidPrice": [5 价]``) 与 flat 形 (``"bidPrice[0..4]"``) 双兼容
      (探测模式与 ``xtdata_l2_to_order_book_depth10`` 的入口探测同源);
    - 只保留价格有效 (>0 且非 NaN/Inf) 的档位; 量缺失/非法记 0.0;
    - 全档缺失返回四个空列表 (调用方判空不写缓存, wire 保留 1 档兜底)。
    """
    bp_arr = data.get("bidPrice")  # pragma: no mutate
    bv_arr = data.get("bidVol")  # pragma: no mutate
    ap_arr = data.get("askPrice")  # pragma: no mutate
    av_arr = data.get("askVol")  # pragma: no mutate
    is_list_form = isinstance(bp_arr, (list, tuple)) or isinstance(ap_arr, (list, tuple))

    def _side(
        prices: Any, vols: Any, price_flat_prefix: str, vol_flat_prefix: str
    ) -> tuple[list[float], list[float]]:
        out_p: list[float] = []
        out_s: list[float] = []
        for i in range(5):
            if is_list_form:
                px = prices[i] if isinstance(prices, (list, tuple)) and i < len(prices) else None
                vol = vols[i] if isinstance(vols, (list, tuple)) and i < len(vols) else None
            else:
                px = data.get(f"{price_flat_prefix}[{i}]")  # pragma: no mutate
                vol = data.get(f"{vol_flat_prefix}[{i}]")  # pragma: no mutate
            # isinstance 内联 (非助手函数): mypy 在此自然收窄, 无需 type: ignore
            if (
                isinstance(px, (int, float))
                and px > 0
                and not math.isnan(px)
                and not math.isinf(px)
            ):
                out_p.append(float(px))
                out_s.append(_l1_level_vol(vol))
        return out_p, out_s

    bid_p, bid_s = _side(bp_arr, bv_arr, "bidPrice", "bidVol")
    ask_p, ask_s = _side(ap_arr, av_arr, "askPrice", "askVol")
    return bid_p, bid_s, ask_p, ask_s


def xtdata_l2_to_order_book_depth10(
    data: dict[str, Any],
    instrument_id: InstrumentId,
    ts_init: int,
    ts_event: int,
    instrument: Any | None = None,
) -> OrderBookDepth | None:
    """将 xtdata Level2 十档数据转为 NautilusTrader OrderBookDepth10.

    xtdata L2 数据结构:
        bidPrice[0..9] / bidVol[0..9]  (买 1~10 价/量)
        askPrice[0..9] / askVol[0..9]  (卖 1~10 价/量)

    ⚠️ 注意: xtdata L2 数据是十档快照（snapshot），非增量（delta）。
    NT 通过 OrderBookDepth10 承载完整十档快照。

    Args:
        data: xtdata L2 单标的快照 dict
        instrument_id: NT InstrumentId
        ts_init: NT 初始化时间戳 (ns)
        ts_event: 事件发生时间戳 (ns)

    Returns:
        OrderBookDepth10 | None
    """
    # M-12: xtdata 新版全推回调 L2 用 list 形式 (``"bidPrice": [10 个价]``);
    # 旧版 / get_full_tick 用 flat key (``"bidPrice[0]"``). 这里入口探测一次,
    # 循环里按形式取值, 不改下方守卫逻辑.
    bp_arr = data.get("bidPrice")  # pragma: no mutate
    bv_arr = data.get("bidVol")  # pragma: no mutate
    ap_arr = data.get("askPrice")  # pragma: no mutate
    av_arr = data.get("askVol")  # pragma: no mutate
    is_list_form = isinstance(bp_arr, (list, tuple)) or isinstance(ap_arr, (list, tuple))

    # 2026-08-08 性能专项: 热路径早退/缩圈, 不改输出语义.
    # - list 形式: 原实现对 i >= len 的档位取 0.0/0 后被 bp_ok/ap_ok 守卫跳过,
    #   只迭代真实存在的档位结果完全等价 (实测纯 L1 tick 省 ~10µs 空转);
    # - flat 形式: xtdata 两种产出路径 (whole_quote 回调 / get_full_tick) 带档
    #   必有 [0] 档, 探 [0] 不存在即可判定全档缺失 → 恒返回 None, 提前退出.
    if is_list_form:
        n_levels = max(
            len(bp_arr) if isinstance(bp_arr, (list, tuple)) else 0,
            len(bv_arr) if isinstance(bv_arr, (list, tuple)) else 0,
            len(ap_arr) if isinstance(ap_arr, (list, tuple)) else 0,
            len(av_arr) if isinstance(av_arr, (list, tuple)) else 0,
        )
        level_range = range(min(n_levels, 10))
    else:
        if "bidPrice[0]" not in data and "askPrice[0]" not in data:
            return None
        level_range = range(10)

    bids: list[BookOrder] = []
    asks: list[BookOrder] = []
    price_precision, size_precision = _quote_tick_precisions(instrument)
    pad_px, pad_qty = _padding_for_precision(price_precision, size_precision)

    for i in level_range:
        if is_list_form:
            bp = bp_arr[i] if isinstance(bp_arr, (list, tuple)) and i < len(bp_arr) else 0.0
            bv = bv_arr[i] if isinstance(bv_arr, (list, tuple)) and i < len(bv_arr) else 0
            ap = ap_arr[i] if isinstance(ap_arr, (list, tuple)) and i < len(ap_arr) else 0.0
            av = av_arr[i] if isinstance(av_arr, (list, tuple)) and i < len(av_arr) else 0
        else:
            bp = data.get(f"bidPrice[{i}]", 0.0)
            bv = data.get(f"bidVol[{i}]", 0)
            ap = data.get(f"askPrice[{i}]", 0.0)
            av = data.get(f"askVol[{i}]", 0)

        bp_ok = (
            isinstance(bp, (int, float)) and bp > 0 and not math.isnan(bp) and not math.isinf(bp)
        )
        if bp_ok:
            if _is_valid_l2_volume(bv):
                try:
                    bids.append(
                        BookOrder(
                            side=OrderSide.BUY,
                            # A-B1 修复 (audit 2026-05-29): 用 _format_with_precision
                            # 而非 str() —— 避免 xtdata float-repr 污染
                            # (9.120000000000001) 超 NT 9 位精度致 Price.from_str
                            # 抛错被 except 误记为 invalid_volume(诊断方向错且丢档).
                            price=Price.from_str(
                                _format_with_precision(float(bp), price_precision)
                            ),
                            size=Quantity.from_str(
                                _format_with_precision(float(bv), size_precision)
                            ),
                            order_id=i,
                        )
                    )
                except (ValueError, TypeError) as e:
                    _record_invalid_l2_volume("bid", i, bv, e)
            else:
                _record_invalid_l2_volume("bid", i, bv, None)

        ap_ok = (
            isinstance(ap, (int, float)) and ap > 0 and not math.isnan(ap) and not math.isinf(ap)
        )
        if ap_ok:
            if _is_valid_l2_volume(av):
                try:
                    asks.append(
                        BookOrder(
                            side=OrderSide.SELL,
                            # A-B1: 同 bid 侧, 走 _format_with_precision 防 float-repr 污染.
                            price=Price.from_str(
                                _format_with_precision(float(ap), price_precision)
                            ),
                            size=Quantity.from_str(
                                _format_with_precision(float(av), size_precision)
                            ),
                            order_id=i,
                        )
                    )
                except (ValueError, TypeError) as e:
                    _record_invalid_l2_volume("ask", i, av, e)
            else:
                _record_invalid_l2_volume("ask", i, av, None)

    if not bids and not asks:
        return None  # pragma: no mutate

    bids += [
        BookOrder(
            side=OrderSide.BUY,
            price=pad_px,
            size=pad_qty,
            order_id=i,  # pragma: no mutate
        )
        for i in range(len(bids), 10)
    ]
    asks += [
        BookOrder(
            side=OrderSide.SELL,
            price=pad_px,
            size=pad_qty,
            order_id=i,  # pragma: no mutate
        )
        for i in range(len(asks), 10)
    ]

    # D-10: 语义是十档快照 → F_SNAPSHOT；SDK 无可靠 sequence/笔数 → 保持 0
    return OrderBookDepth(  # pragma: no mutate
        instrument_id,
        bids,
        asks,
        [0] * len(bids),  # pragma: no mutate
        [0] * len(asks),  # pragma: no mutate
        RecordFlag.F_SNAPSHOT.value,  # pragma: no mutate
        0,  # sequence — SDK 无可靠序号，禁止伪造
        ts_event,
        ts_init,
    )


# ─────────────────────────────────────────────────────────────────────────────
# Level2 逐笔成交 / 逐笔委托 → NT 类型（单源转换，2026-08-10 移植）
# ─────────────────────────────────────────────────────────────────────────────

# TradeTick 的 trade_id 长度上限：逐笔成交 tradeIndex 本身是 64 位整数，
# 加标的代码前缀后的字符串长度远低于 NT 上限（检查 NT 契约后放宽无副作用）。
# 常量留作稳定性说明，不参与运行期判断。
_TRADE_ID_PREFIX_SEP = ":"


def _safe_trade_id(value: Any) -> str:
    """把逐笔成交的 ``tradeIndex`` 规整为 NT ``TradeId`` 合法字符串.

    ``None`` / 非数值 / 空 → 返回 ``""``（调用方据此拒整条 tick）。
    整数输入直接透传（不经 float 中转, 避免 >2^53 的 int64 精度丢失）；
    浮点/数值字符串按整数规整（交易所成交记录号是整数）。
    """
    if value is None or isinstance(value, bool):
        return ""
    if isinstance(value, int):
        return str(value) if value > 0 else ""
    try:
        f = float(value)
    except (TypeError, ValueError):
        return ""
    if not math.isfinite(f):
        return ""
    i = int(f)
    if i <= 0:
        return ""
    return str(i)


def xtdata_l2transaction_to_trade_tick(
    data: dict[str, Any],
    instrument_id: InstrumentId,
    ts_init: int,
    ts_event: int,
    instrument: Any | None = None,
) -> TradeTick | None:
    """将 xtdata Level2 逐笔成交（``period='l2transaction'``）转为 NT ``TradeTick``.

    xtdata ``l2transaction`` 数据结构（见 ``.trae/rules/xtquant_xtdata_api.md``
    §1282-1294）::

        time / price / volume / amount / tradeIndex / buyNo / sellNo / tradeType / tradeFlag

    映射规则::

        time           → ts_event（ms → ns，由调用方统一解析）
        price          → TradeTick.price
        volume         → TradeTick.size（必须 > 0，否则拒整条）
        tradeIndex     → TradeTick.trade_id（交易所成交记录号，字符串化）
        buyNo/sellNo   → 不进 NT（NT TradeTick 无此字段）；active aggressor
                         方向不臆断 → AggressorSide.NO_AGGRESSOR（tradeType
                         语义官方文档未定义，不据此映射方向）
        tradeFlag      → 3 = 撤单（深交所）→ 拒整条（E-A1）。其余值
                         （0 未知 / 1 外盘 / 2 内盘）是真实成交，放行；
                         缺失/非数值无法判定，维持放行（防误伤旧 SDK 帧）。
                         语义唯一权威: ``.trae/rules/xtquant_xtdata_api.md``
                         §「成交标志」。

    fail-close 守卫（与 ``xtdata_tick_to_nautilus_quote_tick`` 同形）：
    - price 非有限 / ≤ 0 → None
    - size 非有限 / ≤ 0 → None（NT ``TradeTick`` 要求 size > 0）
    - trade_id 空 → None（NT ``TradeTick`` 要求合法非空字符串）
    - tradeFlag = 3（深交所撤单）→ None（E-A1：撤单行不是成交，price/volume
      为正值时守卫挡不住，必须按标志过滤，否则撤单量被发布为成交 →
      LAST bar 成交量虚增 + phantom 成交价）

    Args:
        data: xtdata ``l2transaction`` 单条逐笔成交 dict（已注入 ``code`` 键）
        instrument_id: NT InstrumentId（交易所 venue 形）
        ts_init / ts_event: NT 时钟纳秒

    Returns:
        ``TradeTick | None``: 无效数据返回 None
    """
    price = _safe_price(data.get("price"))
    if price <= 0.0:
        return None
    size = _safe_nonneg_float(data.get("volume"))
    if size <= 0.0:
        return None
    trade_id = _safe_trade_id(data.get("tradeIndex"))
    if not trade_id:
        return None
    # E-A1 (audit 2026-08-15 一轮 P1; 二轮 BUG-E2-201): 深交所撤单行混在
    # l2transaction 流里, 官方文档 §「成交标志」定义 tradeFlag=3=撤单(深交所)。
    # 撤单行的 price/volume 可能为正 (守卫挡不住), 必须按标志过滤——否则撤单量
    # 被发布为成交, LAST bar 成交量虚增。缺失/非数值 → 无法判定, 放行 (旧行为)。
    trade_flag_raw = data.get("tradeFlag")
    if trade_flag_raw is not None and not isinstance(trade_flag_raw, bool):
        try:
            if int(trade_flag_raw) == 3:
                return None
        except (TypeError, ValueError, OverflowError):
            logger.debug("tradeFlag 非数值按无法判定放行: %r", trade_flag_raw, exc_info=True)
            pass  # 非数值 tradeFlag → 无法判定, 维持放行
    try:
        price_precision, size_precision = _quote_tick_precisions(instrument)
        return TradeTick(
            instrument_id=instrument_id,
            price=Price.from_str(_format_with_precision(price, price_precision)),
            size=Quantity.from_str(_format_with_precision(size, size_precision)),
            aggressor_side=AggressorSide.NO_AGGRESSOR,
            trade_id=TradeId(f"{instrument_id.value}{_TRADE_ID_PREFIX_SEP}{trade_id}"),
            ts_event=ts_event,
            ts_init=ts_init,
        )
    except (ValueError, TypeError, OverflowError):
        return None  # pragma: no mutate


def xtdata_l2order_to_xt_l2_order_tick(
    data: dict[str, Any],
    instrument_id: InstrumentId,
    ts_init: int,
    ts_event: int,
) -> XtL2OrderTick | None:
    """将 xtdata Level2 逐笔委托（``period='l2order'``）转为自定义 ``XtL2OrderTick``.

    xtdata ``l2order`` 数据结构（见 ``.trae/rules/xtquant_xtdata_api.md``
    §1271-1280）::

        time / price / volume / entrustNo / entrustType / entrustDirection

    fail-close 守卫（与逐笔成交同形）：
    - price 非有限 / ≤ 0 → None（委买/委卖方向；撤单 3/4 不受此限——上交所撤单 price 恒为 0）
    - volume 非有限 / ≤ 0 → None（同上）
    - entrustNo 空 → None（委托号是逐笔委托的身份键，缺失即不可信）

    Args:
        data: xtdata ``l2order`` 单条逐笔委托 dict（已注入 ``code`` 键）
        instrument_id: NT InstrumentId（交易所 venue 形）
        ts_init / ts_event: NT 时钟纳秒

    Returns:
        ``XtL2OrderTick | None``: 无效数据返回 None
    """
    # 先解析方向：上交所撤单(3/4)的 price 恒为 0，必须在价格过滤前判断
    entrust_direction_raw = data.get("entrustDirection")
    if entrust_direction_raw is None or entrust_direction_raw == "":
        entrust_direction_i = 0
    else:
        try:
            entrust_direction_i = int(entrust_direction_raw)
        except (TypeError, ValueError, OverflowError):
            entrust_direction_i = 0  # pragma: no mutate
    _is_cancel = entrust_direction_i in (3, 4)

    price = _safe_price(data.get("price"))
    if not _is_cancel and price <= 0.0:
        return None
    volume = _safe_nonneg_float(data.get("volume"))
    if not _is_cancel and volume <= 0.0:
        return None
    entrust_no_raw = data.get("entrustNo")
    if entrust_no_raw is None or isinstance(entrust_no_raw, bool):
        return None
    entrust_no = str(entrust_no_raw).strip()
    if not entrust_no:
        return None
    entrust_type_raw = data.get("entrustType")
    if entrust_type_raw is None or entrust_type_raw == "":
        entrust_type_i = 0
    else:
        try:
            entrust_type_i = int(entrust_type_raw)
        except (TypeError, ValueError, OverflowError):
            entrust_type_i = 0  # pragma: no mutate
    return XtL2OrderTick(
        instrument_id=instrument_id,
        price=price,
        volume=volume,
        entrust_no=entrust_no,
        entrust_type=entrust_type_i,
        entrust_direction=entrust_direction_i,
        ts_event=ts_event,
        ts_init=ts_init,
    )
