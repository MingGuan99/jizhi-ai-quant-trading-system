"""Standalone BigQMT-only Redis Streams bridge for QMT Python 3.6.

This file intentionally has no dependency on my_trader_pkg.  It is copied into the
full QMT strategy Python directory and loaded by the QMT strategy runtime.  The
bridge consumes the repository's domain-separated Redis Streams protocol and calls
only QMT runtime APIs exposed through ContextInfo or the injected global functions.
"""

import contextlib
import hashlib
import json
import logging
import math
import os
import sys
import threading
import time
import uuid

try:
    import redis
except ImportError:
    redis = None

_LOGGER = logging.getLogger("bigqmt.stream_bridge")
# 无效行情丢弃日志的节流间隔（秒）：回调高频，逐条告警会淹没 QMT 策略日志。
_DROP_LOG_INTERVAL_S = 30.0
# 「no usable source timestamp」丢弃的形状诊断：真机回调形状无法离线复现，首次/每
# 5 分钟把 tick 的类型与字段名写进 QMT 策略输出；最多记录 8 种形状，防刷屏。
_DROP_SHAPE_INTERVAL_S = 300.0
_MAX_DROP_SHAPE_SAMPLES = 8
# 时标候选字段：官方 tick 只有 ``time``，真机回调还会给 ``timetag``/``stime`` 等；
# 值可能是字符串、数字或日历文本，统一交给 ``_time_to_ns`` 判单位。
_SOURCE_TIME_KEYS = (
    "time",
    "timestamp",
    "stime",
    "timetag",
    "time_stamp",
    "timeStamp",
    "m_nTime",
    "update_time",
    "updateTime",
)
# 对象 tick 的属性名缓存：高频回调下不能每个 tick 都跑一次 ``dir()``。
_ATTRIBUTE_NAME_CACHE = {}
_MAX_ATTRIBUTE_TYPES = 32
# 实时泵线程的默认轮询间隔（秒）。日线策略回放结束后 QMT 不再按 tick 调用
# handlebar，RPC 消费完全依赖该线程，50ms 足以覆盖客户端秒级超时。
PUMP_INTERVAL_S = 0.05
# 泵线程异常日志的节流间隔（秒）：Redis 抖动时每轮都抛，逐条记录会刷爆日志。
_PUMP_ERROR_LOG_INTERVAL_S = 10.0


def _is_transient_redis_error(exc):
    """识别可重试的 Redis 传输层错误。

    QMT 策略线程与行情回调里抛出的瞬时读超时/断连若向上传播，会终止
    QMT 策略（实测 21:10 一次 socket 读超时即杀掉 pump 线程）。这类错误
    必须吞掉并等下一轮重试；协议/逻辑错误仍然向上抛。
    """
    if redis is not None:
        transient = (
            redis.exceptions.TimeoutError,
            redis.exceptions.ConnectionError,
            redis.exceptions.BusyLoadingError,
            OSError,
        )
    else:
        transient = (OSError,)
    return isinstance(exc, transient)


def _find_host_function(name):
    """沿调用栈查找 QMT 注入的系统函数。

    QMT 可能在策略文件模块的 ``f_globals``/``f_builtins`` 中注入系统函数，而
    bridge 的查询/下单发生在 ``adjust``/``handlebar`` 回调链内——此时调用栈里
    仍有宿主策略模块的帧。逐帧扫描取第一个可调用对象；找不到返回 ``None``。
    """
    try:
        frame = sys._getframe(1)
    except (AttributeError, ValueError):  # pragma: no cover - 非常规调用栈
        return None
    depth = 0
    while frame is not None and depth < 50:
        namespaces = (
            getattr(frame, "f_globals", None),
            getattr(frame, "f_builtins", None),
        )
        for namespace in namespaces:
            if namespace is None:
                continue
            if hasattr(namespace, "get"):
                candidate = namespace.get(name)
            else:
                candidate = getattr(namespace, name, None)
            if callable(candidate):
                return candidate
        frame = frame.f_back
        depth += 1
    return None


def _builtin_function(name):
    """查找 QMT 策略运行时注入的系统函数。

    QMT 把 ``passorder``/``get_trade_detail_data`` 等系统函数注入到策略命名空间
    （部分构建注入 ``builtins``）；本 bridge 是独立模块，``globals()`` 看不到宿主的
    注入，因此依次回退 builtins 模块、调用栈宿主帧；找不到返回 ``None``，由调用方
    决定是 fail-closed 还是报 NotImplementedError。
    """
    try:
        import builtins as _builtin_module
    except ImportError:  # pragma: no cover - QMT 实际为 Python 3.6
        import __builtin__ as _builtin_module  # type: ignore[no-redef]
    fn = getattr(_builtin_module, name, None)
    if callable(fn):
        return fn
    fn = globals().get(name)
    if callable(fn):
        return fn
    return _find_host_function(name)


SCHEMA_VERSION = "1.0"
ENCODING = "json"
WIRE_HASH = hashlib.sha256((SCHEMA_VERSION + ":" + ENCODING).encode("utf-8")).hexdigest()
DATA_CAPABILITIES = (
    "data.quote",
    "data.snapshot",
    "data.instrument_detail",
    "data.dividend_factors",
    # HistoryPort（docs/bigqmt_historyport_数据方法扩展_SPEC_20261103.md）：
    # 只读盘后数据面，支撑 intel T1 采集源切换；不受 BIGQMT_RPC_ALLOW_ORDER_METHODS
    # 开关管辖。签名以 <QMT>/python/_PyContextInfo.py 2026-11-03 真机版为准。
    "data.longhubang",
    "data.period_query",
    "data.north_finance",
    "data.holder",
    # 标准 K 线历史（1m/5m/.../1d/1w/1M）：客户端 HistoryPort.history_data 对应能力。
    "data.history_data",
)
EXEC_CAPABILITIES = (
    "execution.account",
    "execution.asset",
    "execution.positions",
    "execution.orders",
    "execution.trades",
    "execution.submit",
    "execution.cancel",
)
ALL_CAPABILITIES = DATA_CAPABILITIES + EXEC_CAPABILITIES


def _env(name, default=""):
    value = os.environ.get(name)
    return default if value is None else value


def _json(value):
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


def _now_ns():
    return int(time.time() * 1000000000)


def _text(value):
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return value


_MAPPING_ATTRIBUTES = (
    # 账号/资产
    "account_id",
    "account_type",
    "account_status",
    "account",
    "accountId",
    "accountType",
    "cash",
    "frozen_cash",
    "frozenCash",
    "total_asset",
    "totalAsset",
    "available_cash",
    "availableCash",
    "m_dBalance",
    "m_dAvailable",
    "m_dFrozenCash",
    # 标的/委托/成交通用
    "stock_code",
    "stockCode",
    "symbol",
    "order_id",
    "orderId",
    "order_sysid",
    "orderSysid",
    "order_remark",
    "orderRemark",
    "order_type",
    "orderType",
    "order_volume",
    "orderVolume",
    "client_order_id",
    "clientOrderId",
    "traded_id",
    "tradedId",
    "traded_price",
    "tradedPrice",
    "traded_volume",
    "tradedVolume",
    "order_status",
    "orderStatus",
    "price",
    "volume",
    "amount",
    "market",
    "market_value",
    "marketValue",
    "can_use_volume",
    "canUseVolume",
    "open_price",
    "openPrice",
    "last_price",
    "lastPrice",
    "time",
    "timetag",
    # QMT get_trade_detail_data / 回调里的 m_* 字段（真机对象只有这族属性）；
    # 同语义的无前缀短名（nVolume/dLimitPrice …）一并认，兼容不同构建。
    "m_strInstrumentID",
    "m_strExchangeID",
    "m_nVolume",
    "nVolume",
    "m_nCanUseVolume",
    "nCanUseVolume",
    "m_nTradedVolume",
    "nTradedVolume",
    "m_dOpenPrice",
    "dOpenPrice",
    "m_dMarketValue",
    "dMarketValue",
    "m_dLimitPrice",
    "dLimitPrice",
    "m_nOrderStatus",
    "nOrderStatus",
    "m_nOffsetFlag",
    "nOffsetFlag",
    "m_strOrderSysID",
    "m_strRemark",
    "m_strTradeID",
    "m_strTradeTime",
    "m_strTradeDate",
    "m_strInsertDate",
    "m_strInsertTime",
    "m_nVolumeTotalOriginal",
    "m_nTradeTime",
    "m_dPrice",
    "dPrice",
    "m_nOrderID",
    "m_strOrderID",
)


def _mapping(value):
    """QMT 对象 → 字段映射：``__dict__`` 与白名单属性取并集。

    QMT 真机对象通常是 C 扩展/``__slots__`` 类型（无 ``__dict__``），也可能只把
    少数字段放进 ``__dict__``；两种形态都要能取到执行侧字段，否则上游真实值在
    bridge 归一化前就丢了（本轮真机缺陷：持仓 volume/symbol 等 DTO 归零）。
    方法/属性函数不进载荷，避免 JSON 序列化被绑定方法污染。
    """
    if isinstance(value, dict):
        return value
    result = {}
    raw = getattr(value, "__dict__", None)
    if isinstance(raw, dict):
        result.update(raw)
    for name in _MAPPING_ATTRIBUTES:
        if name in result:
            continue
        with contextlib.suppress(Exception):
            attribute = getattr(value, name)
            if not callable(attribute):
                result[name] = attribute
    return result


def _safe_result(value):
    if isinstance(value, (list, tuple)):
        return [_safe_result(item) for item in value]
    if isinstance(value, dict):
        return dict((str(k), _safe_result(v)) for k, v in value.items())
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    # numpy 标量（除权因子 DataFrame 常见）先还原成 Python 标量，否则会被 str()
    # 成 "1.0" 让消费方的 float 解析与 NaN 判定都走样。
    item = getattr(value, "item", None)
    if callable(item):
        with contextlib.suppress(Exception):
            scalar = item()
            if scalar is not value:
                return _safe_result(scalar)
    # pandas.Timestamp / datetime 必须走 isoformat：Timestamp 带 ``__dict__``，
    # 若先走 _mapping 会把 ``time``/``timetag`` 方法误当字段值，序列化直接失败。
    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat):
        with contextlib.suppress(Exception):
            return isoformat()
    # numpy 数组：直接 str() 会得到 "[10.5]" 这类不可解析文本，价格/时标下游全会
    # 失效；还原成 list 交给既有别名与判单位逻辑（pandas Series 也走这里）。
    tolist = getattr(value, "tolist", None)
    if callable(tolist):
        with contextlib.suppress(Exception):
            listed = tolist()
            if isinstance(listed, list):
                return _safe_result(listed)
    if hasattr(value, "__dict__"):
        return _mapping(value)
    attributes = _mapping(value)
    if attributes:
        return attributes
    return str(value)


def _finite(value):
    """递归把 NaN/Inf 清洗成 None，保证 ``allow_nan=False`` 的序列化不会失败。"""
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return dict((key, _finite(item)) for key, item in value.items())
    if isinstance(value, (list, tuple)):
        return [_finite(item) for item in value]
    return value


def _calendar_text_to_ns(text):
    """解析 QMT 真机常见的日历时间文本为纳秒；无法解析返回 0。

    覆盖 ``timetag`` 的 ``"YYYYMMDD HH:MM:SS[.f]"``（小数秒 1~6 位）、14 位
    ``YYYYMMDDHHMMSS`` 与 17 位 ``YYYYMMDDHHMMSSfff``；``datetime.isoformat()``
    的 ``T`` 分隔符同样接受。按本机时区解释（QMT 终端与 bridge 同机），不猜测
    UTC；带时区偏移或非法日期直接返回 0，由调用方计数丢弃。

    刻意不用 ``datetime.strptime``（naive datetime 触发 ruff DTZ007），改用
    ``time.mktime`` 九元组并做往返校验。
    """
    head, _, fraction = text.strip().partition(".")
    digits = head.replace("-", "").replace(":", "").replace(" ", "").replace("T", "")
    if not digits.isdigit():
        return 0
    if fraction:
        if not fraction.isdigit() or len(digits) != 14:
            return 0
        microsecond = int((fraction + "000000")[:6])
    elif len(digits) == 14:
        microsecond = 0
    elif len(digits) == 17:
        microsecond = int(digits[14:17]) * 1000
    else:
        return 0
    year = int(digits[0:4])
    month = int(digits[4:6])
    day = int(digits[6:8])
    hour = int(digits[8:10])
    minute = int(digits[10:12])
    second = int(digits[12:14])
    if year < 1990 or year > 2100:
        return 0
    try:
        seconds = time.mktime((year, month, day, hour, minute, second, 0, 0, -1))
        back = time.localtime(seconds)
    except (OverflowError, OSError, ValueError):
        return 0
    if (back.tm_year, back.tm_mon, back.tm_mday, back.tm_hour, back.tm_min, back.tm_sec) != (
        year,
        month,
        day,
        hour,
        minute,
        second,
    ):
        return 0
    return int(round(seconds * 1e9)) + microsecond * 1000
    return 0


def _time_to_ns(value):
    """把 QMT tick 的时间字段判定单位后还原成纳秒；无法判定返回 0。

    xtdata tick 的 ``time`` 是毫秒时间戳，但真机回调还会给日历形式：
    ``timetag="YYYYMMDD HH:MM:SS.f"``、14 位 ``YYYYMMDDHHMMSS`` 或 17 位
    ``YYYYMMDDHHMMSSfff``。先按日历格式解析（绝不猜 UTC）；其余按数量级判
    秒/毫秒/微秒/纳秒。无法判定返回 0，由调用方计数丢弃。
    """
    if isinstance(value, bool) or value is None:
        return 0
    if isinstance(value, (list, tuple)):
        # 回调字段偶尔是单元素数组（如 ``time=[1762000000000]``）；逐项判定，
        # 取不到就返回 0，绝不拿列表长度或默认值编造时间。
        for entry in value:
            resolved = _time_to_ns(entry)
            if resolved:
                return resolved
        return 0
    item = getattr(value, "item", None)
    if callable(item):
        # numpy 标量/单元素数组：先还原成 Python 标量再判单位。
        with contextlib.suppress(Exception):
            scalar = item()
            if scalar is not value:
                return _time_to_ns(scalar)
    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat):
        # datetime/Timestamp 类时标：转 isoformat 文本走日历解析，不猜时区。
        with contextlib.suppress(Exception):
            value = isoformat()
    if isinstance(value, int):
        digits = str(value)
        if len(digits) in (14, 17):
            calendar_ns = _calendar_text_to_ns(digits)
            if calendar_ns:
                return calendar_ns
        number = float(value)
    elif isinstance(value, float):
        number = value
        if math.isfinite(number) and number > 0 and number == int(number):
            digits = str(int(number))
            if len(digits) in (14, 17):
                calendar_ns = _calendar_text_to_ns(digits)
                if calendar_ns:
                    return calendar_ns
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return 0
        calendar_ns = _calendar_text_to_ns(text)
        if calendar_ns:
            return calendar_ns
        try:
            number = float(text)
        except ValueError:
            return 0
    else:
        return 0
    if not math.isfinite(number) or number <= 0:
        return 0
    if number >= 1e17:
        return int(number)  # 纳秒
    if number >= 1e14:
        return int(number * 1000.0)  # 微秒
    if number >= 1e13:
        # 1e13..1e14 与 YYYYMMDDHHMMSS（14 位）撞量级；日历解析失败时拒绝猜测。
        return 0
    if number >= 1e11:
        return int(number * 1000000.0)  # 毫秒
    if number >= 1e8:
        return int(number * 1000000000.0)  # 秒
    return 0


def _source_ts_ns(payload):
    """归一化源时间戳：显式 ns 优先，其次按候选时间键判单位还原。

    真机 tick 的时间字段可能在嵌套 mapping 里（如 ``{"quote": {"time": ...}}``），
    这里做有限深度下探；仍取不到时返回 0，由调用方计数丢弃，绝不编造时间。
    """
    return _source_ts_ns_depth(payload, 2)


def _source_ts_ns_depth(payload, depth):
    if not isinstance(payload, dict):
        return 0
    value = payload.get("source_ts_ns")
    if isinstance(value, bool) or value is None:
        value = None
    elif isinstance(value, int) and value > 0:
        return value
    elif isinstance(value, float) and math.isfinite(value) and value > 0:
        return int(value)
    for name in _SOURCE_TIME_KEYS:
        if name in payload:
            resolved = _time_to_ns(payload[name])
            if resolved:
                return resolved
    if depth <= 0:
        return 0
    for item in payload.values():
        if isinstance(item, dict):
            resolved = _source_ts_ns_depth(item, depth - 1)
            if resolved:
                return resolved
    return 0


def _class_attribute_names(cls):
    """缓存对象类型的非 dunder 属性名，避免高频回调里反复跑 ``dir()``。"""
    names = _ATTRIBUTE_NAME_CACHE.get(cls)
    if names is not None:
        return names
    names = []
    with contextlib.suppress(Exception):
        for name in dir(cls):
            if not name.startswith("__"):
                names.append(name)
    names = tuple(names[:128])
    if len(_ATTRIBUTE_NAME_CACHE) < _MAX_ATTRIBUTE_TYPES:
        _ATTRIBUTE_NAME_CACHE[cls] = names
    return names


def _tick_fields(value):
    """把回调 tick 归一化成字段字典；不是 tick 形状时返回 ``None``。

    QMT 真机 tick 未必是 dict：可能是策略运行时注入的属性对象、带 ``keys()``
    的 mapping 包装、命名元组或结构化记录。这里优先 mapping 协议，其次
    ``__dict__``/``dtype.names``，最后按类型属性名读取；字段名与 dict 口径一致，
    由调用方统一别名化（价格/时标）。读取失败一律跳过，不伪造字段。
    """
    if isinstance(value, dict):
        return _safe_result(value)
    if isinstance(value, (str, bytes, int, float, bool)) or value is None:
        return None
    fields = {}
    names = getattr(value, "_fields", None)
    if names:
        with contextlib.suppress(Exception):
            # py36 不得用 zip(strict=)，按字段名下标取值。
            for position in range(len(names)):
                fields[str(names[position])] = value[position]
    keys = getattr(value, "keys", None)
    if callable(keys):
        with contextlib.suppress(Exception):
            for name in keys():
                fields[str(name)] = value[name]
    with contextlib.suppress(TypeError):
        for name, item in vars(value).items():
            fields[str(name)] = item
    dtype = getattr(value, "dtype", None)
    dtype_names = getattr(dtype, "names", None)
    if dtype_names:
        with contextlib.suppress(Exception):
            for name in dtype_names:
                fields[str(name)] = value[name]
    for name in _class_attribute_names(type(value)):
        if name in fields:
            continue
        with contextlib.suppress(Exception):
            attribute = getattr(value, name)
            if not callable(attribute):
                fields[name] = attribute
    if not fields:
        return None
    return _safe_result(fields)


def _finite_price(value):
    """把价格字段还原成有限 float；无效/非有限返回 None（由调用方丢弃）。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (list, tuple)):
        value = value[0] if value else None
        if isinstance(value, bool) or value is None:
            return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    return number


def _first_mapping(value):
    """Return the first object-shaped QMT result without inventing a zero row."""
    value = _safe_result(value)
    if isinstance(value, dict):
        return value
    if isinstance(value, (list, tuple)):
        for item in value:
            if isinstance(item, (list, tuple)):
                item = _first_mapping(item)
            if isinstance(item, dict) and item:
                return item
    return {}


def _mapping_rows(value):
    """Flatten QMT's list/list and object/list query shapes to mapping rows."""
    value = _safe_result(value)
    if isinstance(value, dict):
        return [value] if value else []
    rows = []
    if isinstance(value, (list, tuple)):
        for item in value:
            if isinstance(item, (list, tuple)):
                rows.extend(_mapping_rows(item))
            elif isinstance(item, dict) and item:
                rows.append(item)
    return rows


def _first_value(payload, names):
    for name in names:
        if name in payload:
            value = payload.get(name)
            if value is not None and value != "":
                return value
    return None


def _copy_first(payload, target, names):
    if payload.get(target) not in (None, ""):
        return payload
    value = _first_value(payload, names)
    if value is not None:
        payload[target] = value
    return payload


def _as_text(value):
    """QMT 字段 → 去空白文本；None/空值返回空串。"""
    value = _text(value)
    if value is None:
        return ""
    return str(value).strip()


def _int_value(value):
    """QMT 数值字段 → int；布尔、非整数与不可解析文本返回 None（不猜）。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value) or value != int(value):
            return None
        return int(value)
    text = _as_text(value)
    if not text:
        return None
    try:
        return int(text)
    except ValueError:
        try:
            number = float(text)
        except ValueError:
            return None
        if not math.isfinite(number) or number != int(number):
            return None
        return int(number)


# QMT 行只有代码（600000）而交易所单列时，按文档口径拼成 ``代码.交易所``。
_INSTRUMENT_FIELDS = (
    "m_strInstrumentID",
    "instrument_id",
    "stock_code",
    "stockCode",
    "symbol",
)
_EXCHANGE_FIELDS = ("m_strExchangeID", "exchange_id", "exchange", "ExchangeID")
_EXCHANGE_CODES = ("SH", "SZ", "BJ", "HK")

# xttrader 数据字典「交易操作(offset_flag)」：48 买入/开仓、49 卖出/平仓。
# 其余码（强平/平今/平昨/强减）属期货语义，A 股现金账户不映射成 BUY/SELL。
_OFFSET_FLAG_SIDES = {48: "BUY", 49: "SELL"}

# xttrader 数据字典「委托状态(order_status)」→ 语义名（与 ExecutionPort 消费面
# ``xttrader_lifecycle._on_bigqmt_order`` 的 status_map 词表一致，便于事件链路复用）。
_ORDER_STATUS_NAMES = {
    48: "UNREPORTED",
    49: "WAIT_REPORTING",
    50: "REPORTED",
    51: "REPORTED_CANCEL",
    52: "PART_SUCC_CANCEL",
    53: "PART_CANCELED",
    54: "CANCELED",
    55: "PART_SUCCEEDED",
    56: "SUCCEEDED",
    57: "REJECTED",
    255: "UNKNOWN",
}


def _instrument_symbol(payload):
    """QMT 代码字段 → ``代码.交易所``；交易所未知时保留代码原样，绝不猜市场。"""
    instrument = ""
    for name in _INSTRUMENT_FIELDS:
        instrument = _as_text(payload.get(name))
        if instrument:
            break
    if not instrument or "." in instrument:
        return instrument
    for name in _EXCHANGE_FIELDS:
        exchange = _as_text(payload.get(name)).upper()
        if exchange in _EXCHANGE_CODES:
            return instrument + "." + exchange
    return instrument


def _apply_symbol(payload):
    """补 canonical ``symbol``；已有带交易所后缀的符号不被裸代码覆盖。"""
    resolved = _instrument_symbol(payload)
    if not resolved:
        return payload
    current = _as_text(payload.get("symbol"))
    if not current or ("." not in current and "." in resolved):
        payload["symbol"] = resolved
    return payload


def _offset_flag_side(payload):
    """交易操作 48/49 → ``BUY``/``SELL``；未识别的开平语义留空不猜。"""
    flag = _int_value(
        _first_value(payload, ("m_nOffsetFlag", "nOffsetFlag", "offset_flag", "offsetFlag"))
    )
    if flag is None:
        return ""
    return _OFFSET_FLAG_SIDES.get(flag, "")


def _order_status_name(payload):
    """委托状态码 → 语义名；未知码保留原始文本，不猜终态/不静默归零。"""
    value = _first_value(
        payload, ("order_status", "status", "m_nOrderStatus", "nOrderStatus", "orderStatus")
    )
    if value is None:
        return ""
    code = _int_value(value)
    if code is None:
        return _as_text(value)
    return _ORDER_STATUS_NAMES.get(code, str(code))


def _trade_ts_ns(payload):
    """成交时间 → 纳秒；只有可独立判定的时间才换算，缺日期的 ``HHMMSS`` 保持 0。"""
    value = payload.get("trade_ts_ns")
    if value not in (None, ""):
        resolved = _int_value(value)
        if resolved is not None:
            return resolved
    for name in ("m_strTradeTime", "m_nTradeTime", "traded_time"):
        if name not in payload:
            continue
        resolved = _time_to_ns(payload.get(name))
        if resolved:
            return resolved
    return 0


def _apply_side(payload):
    """归一化 ``side``：数字交易操作码 48/49 → BUY/SELL，未识别值原样保留。"""
    current = payload.get("side")
    if current in (None, ""):
        mapped = _offset_flag_side(payload)
    else:
        mapped = _OFFSET_FLAG_SIDES.get(_int_value(current), "")
    if mapped:
        payload["side"] = mapped
    return payload


def _apply_order_status(payload):
    """归一化 ``order_status``：数字状态码 → 语义名，未知码保留原值不猜终态。"""
    status = _order_status_name(payload)
    if status:
        payload["order_status"] = status
    return payload


def _position_payload(value):
    """从 QMT POSITION 字段派生 canonical 持仓字段；缺字段不伪造，空行不造零行。"""
    raw = _safe_result(value)
    if not isinstance(raw, dict):
        return None
    payload = dict(raw)
    _apply_symbol(payload)
    _copy_first(payload, "volume", ("volume", "m_nVolume", "nVolume"))
    _copy_first(
        payload,
        "can_use_volume",
        ("can_use_volume", "canUseVolume", "m_nCanUseVolume", "nCanUseVolume"),
    )
    _copy_first(payload, "open_price", ("open_price", "openPrice", "m_dOpenPrice", "dOpenPrice"))
    _copy_first(
        payload, "market_value", ("market_value", "marketValue", "m_dMarketValue", "dMarketValue")
    )
    return payload


def _asset_payload(value):
    """从 QMT ASSET 字段派生 canonical 资金字段（xttrader.md 资产字段表口径）。"""
    raw = _safe_result(value)
    if not isinstance(raw, dict):
        return None
    payload = dict(raw)
    _copy_first(payload, "cash", ("cash", "m_dAvailable", "available_cash", "availableCash"))
    _copy_first(payload, "frozen_cash", ("frozen_cash", "frozenCash", "m_dFrozenCash"))
    _copy_first(
        payload,
        "market_value",
        ("market_value", "marketValue", "m_dInstrumentValue", "m_dStockValue", "m_dMarketValue"),
    )
    _copy_first(payload, "total_asset", ("total_asset", "totalAsset", "m_dBalance"))
    return payload


def _trade_event_payload(value):
    """从 QMT DEAL 字段派生 canonical 成交标识；无源 ID 不伪造。"""
    raw = _safe_result(value)
    if not isinstance(raw, dict):
        return None
    payload = dict(raw)
    _copy_first(
        payload,
        "trade_id",
        ("trade_id", "tradeId", "traded_id", "tradedId", "m_strTradeID"),
    )
    _apply_symbol(payload)
    # 成交侧对齐委托侧标识：柜台合同编号（m_strOrderSysID）即对账用的 order_id，
    # 同时保留 order_sysid，禁止用本地 m_nOrderID 冒充。
    _copy_first(payload, "order_id", ("order_id", "orderId", "m_strOrderSysID"))
    _copy_first(
        payload,
        "order_sysid",
        ("order_sysid", "orderSysid", "orderSysId", "order_sys_id", "m_strOrderSysID"),
    )
    _copy_first(
        payload,
        "client_order_id",
        ("client_order_id", "clientOrderId", "order_remark", "orderRemark", "m_strRemark"),
    )
    _copy_first(payload, "price", ("traded_price", "tradedPrice", "m_dPrice"))
    _copy_first(payload, "volume", ("traded_volume", "tradedVolume", "m_nVolume", "nVolume"))
    _apply_side(payload)
    resolved_ts = _trade_ts_ns(payload)
    if resolved_ts:
        payload["trade_ts_ns"] = resolved_ts
    return payload


def _order_event_payload(value):
    """从 QMT ORDER 字段派生 canonical 委托标识与风控/对账必需字段；无源值不伪造。"""
    raw = _safe_result(value)
    if not isinstance(raw, dict):
        return None
    payload = dict(raw)
    _copy_first(payload, "order_id", ("order_id", "orderId", "m_nOrderID", "m_strOrderID"))
    _copy_first(
        payload,
        "order_sysid",
        ("order_sysid", "orderSysid", "orderSysId", "order_sys_id", "m_strOrderSysID"),
    )
    _copy_first(
        payload,
        "client_order_id",
        ("client_order_id", "clientOrderId", "order_remark", "orderRemark", "m_strRemark"),
    )
    _apply_symbol(payload)
    _copy_first(
        payload,
        "volume",
        (
            "order_volume",
            "orderVolume",
            "m_nVolumeTotalOriginal",
            "nVolumeTotalOriginal",
            "m_nVolumeTotal",
            "m_nVolume",
            "nVolume",
        ),
    )
    _copy_first(
        payload,
        "traded_volume",
        (
            "traded_volume",
            "tradedVolume",
            "m_nVolumeTraded",
            "nVolumeTraded",
            "m_nTradedVolume",
            "nTradedVolume",
        ),
    )
    _copy_first(payload, "price", ("price", "m_dLimitPrice", "dLimitPrice", "limit_price"))
    _apply_side(payload)
    _apply_order_status(payload)
    return payload


def _quote_mapping(symbol, value):
    """Add the canonical wire fields while retaining QMT camelCase fields."""
    # tick 可能是 dict，也可能是属性对象；统一按 dict 口径别名化。
    result = _safe_result(value) if isinstance(value, dict) else _tick_fields(value)
    if not isinstance(result, dict):
        return result
    result = dict(result)
    if symbol and not result.get("symbol"):
        result["symbol"] = symbol
    aliases = {
        "last_price": ("last_price", "lastPrice", "price"),
        "bid_price": ("bid_price", "bidPrice"),
        "ask_price": ("ask_price", "askPrice"),
        "bid_size": ("bid_size", "bidVol"),
        "ask_size": ("ask_size", "askVol"),
    }
    for canonical, names in aliases.items():
        if canonical in result:
            continue
        for name in names:
            if name in result:
                alias_value = result[name]
                if isinstance(alias_value, (list, tuple)):
                    alias_value = alias_value[0] if alias_value else 0
                result[canonical] = alias_value
                break
    resolved_ts = _source_ts_ns(result)
    if resolved_ts:
        result["source_ts_ns"] = resolved_ts
    else:
        # 无效时间戳不得原样留给下游（DataPort 会以 source_ts_ns 缺失 fail-closed）。
        result.pop("source_ts_ns", None)
    return result


def _has_price(payload):
    return _finite_price(payload.get("last_price", payload.get("lastPrice"))) is not None


def _quote_result(codes, value):
    """Normalize get_full_tick's ``{symbol: quote}`` payload，空/缺标不得降零。"""
    result = _safe_result(value)
    if not isinstance(result, dict):
        return {}
    if any(name in result for name in ("lastPrice", "last_price", "price")):
        symbol = codes[0] if codes else ""
        mapped = _quote_mapping(symbol, result)
        if not isinstance(mapped, dict) or not _has_price(mapped):
            return {}
        return {symbol: mapped} if symbol else mapped
    normalized = {}
    for code in codes:
        if code in result:
            mapped = _quote_mapping(code, result[code])
            if isinstance(mapped, dict) and _has_price(mapped):
                normalized[code] = mapped
    return normalized


def _instrument_result(value):
    result = _safe_result(value)
    if not isinstance(result, dict):
        return {"instrument": result}
    normalized = {"instrument": result}
    aliases = {
        "symbol": ("symbol", "stock_code", "InstrumentID"),
        "exchange": ("exchange", "ExchangeID"),
        "price_tick": ("price_tick", "PriceTick"),
        "upper_limit": ("upper_limit", "UpStopPrice"),
        "lower_limit": ("lower_limit", "DownStopPrice"),
    }
    for canonical, names in aliases.items():
        for name in names:
            if name in result and result[name] is not None:
                normalized[canonical] = result[name]
                break
    return normalized


def _looks_like_quote(payload):
    """单标 tick 判定：含 QMT/规范化任一价格键即视为 tick，不按 code 形状猜。"""
    for name in (
        "lastPrice",
        "last_price",
        "price",
        "bidPrice",
        "bid_price",
        "askPrice",
        "ask_price",
    ):
        if name in payload:
            return True
    return False


def _market_suffix(code):
    """无后缀的 6 位代码按 QMT 板块规则补市场后缀；其余原样返回。

    龙虎榜官方 fun.xml 要求 ``code.market``，无后缀查询恒 0 行。规则：
    6/5 开头 → ``.SH``，0/2/3 开头 → ``.SZ``，4/8 开头或 92 开头 → ``.BJ``；
    BJ 数据源本身无覆盖，归一后仍空属合法空集。已有 ``.`` 后缀保持不动。
    """
    if "." in code:
        return code
    if len(code) != 6 or not code.isdigit():
        return code
    head = code[0]
    if code.startswith("92"):
        return code + ".BJ"
    if head in ("6", "5"):
        return code + ".SH"
    if head in ("0", "2", "3"):
        return code + ".SZ"
    if head in ("4", "8"):
        return code + ".BJ"
    return code


def _normalize_stock_codes(codes):
    """龙虎榜入参后缀归一：逐项补后缀并按首次出现顺序去重。"""
    normalized = []
    for code in codes:
        value = _market_suffix(str(code).strip())
        if value and value not in normalized:
            normalized.append(value)
    return normalized


def _request_codes(payload):
    """归一化请求标的列表；字符串按单标处理，重复标的不重复订阅。"""
    codes = payload.get("stock_codes") or payload.get("codes") or payload.get("symbols")
    if not codes:
        single = payload.get("stock_code") or payload.get("code") or payload.get("symbol")
        codes = [single] if single else []
    if isinstance(codes, (str, bytes)):
        codes = [codes]
    if not isinstance(codes, (list, tuple)):
        codes = [codes]
    result = []
    for item in codes:
        text = _text(item)
        text = str(text) if text is not None else ""
        if text and text not in result:
            result.append(text)
    return result


def _tick_payloads(item):
    """展开回调里的单条/多条 tick，返回 ``(归一化字段, 原始 tick)``。

    官方 ``{code: [data1, data2, ...]}`` 逐条返回；对象 tick 在这里统一成字段
    字典供上层按 dict 口径判价/取时标，同时保留原始对象用于丢弃诊断。命名元组
    （``tuple`` 子类且带 ``_fields``）按单条 tick 处理，不拆成标量序列。
    """
    if isinstance(item, (list, tuple)) and not getattr(item, "_fields", None):
        rows = []
        for entry in item:
            rows.extend(_tick_payloads(entry))
        return rows
    fields = _tick_fields(item)
    if not fields:
        return []
    return [(fields, item)]


def _row_symbol(symbol, bound_code, fields):
    """解析行情行标的：包裹键优先，其次订阅绑定的 code，最后 tick 自带代码。"""
    text = str(symbol) if symbol else ""
    if text:
        return text
    code = fields.get("stock_code") or fields.get("code") or fields.get("symbol") or ""
    return str(bound_code or code)


def _quote_rows(bound_code, value):
    """把回调 payload 展开成 ``(symbol, tick_fields, raw_tick)`` 行并统计未识别条目。

    支持扁平 dict tick、扁平对象 tick（属性访问）、``{code: tick}``、
    ``{code: [tick, ...]}``（tick 可为 dict 或对象）以及顶层 tick 序列。
    返回 ``(rows, skipped)``；``skipped`` 是包裹形状可识别、内容却不是 tick 的
    条目数，由调用方计数告警，绝不静默丢。``raw_tick`` 只用于丢弃诊断。
    """
    if isinstance(value, dict):
        if not value:
            return [], 0
        if _looks_like_quote(value):
            symbol = _row_symbol(
                bound_code or value.get("stock_code") or value.get("code") or value.get("symbol"),
                bound_code,
                {},
            )
            return [(symbol, _safe_result(value), value)], 0
        rows = []
        skipped = 0
        for symbol, item in value.items():
            for fields, raw_tick in _tick_payloads(item):
                if not _looks_like_quote(fields):
                    skipped += 1
                    continue
                rows.append((_row_symbol(symbol, bound_code, fields), fields, raw_tick))
        return rows, skipped
    if isinstance(value, (list, tuple)) and not getattr(value, "_fields", None):
        rows = []
        skipped = 0
        for fields, raw_tick in _tick_payloads(value):
            if not _looks_like_quote(fields):
                skipped += 1
                continue
            rows.append((_row_symbol("", bound_code, fields), fields, raw_tick))
        return rows, skipped
    fields = _tick_fields(value)
    if fields and _looks_like_quote(fields):
        return [(_row_symbol("", bound_code, fields), fields, value)], 0
    return [], 0


def _type_label(value):
    """诊断用类型名：内置类型只给类名，扩展类型带模块名（如 xtquant 的 tick）。"""
    cls = type(value)
    module = getattr(cls, "__module__", "") or ""
    name = getattr(cls, "__name__", "") or "?"
    if module and module != "builtins":
        return module + "." + name
    return name


def _shape_field_names(value, fields=None):
    """诊断用字段名集合：优先已归一化字段，其次回读原始对象/字典的键。"""
    source = fields if fields else _tick_fields(value)
    if not isinstance(source, dict):
        return []
    return sorted(str(name) for name in source)


def _shape_value(value):
    """诊断用值样本：类型 + repr（截断），repr 失败不抛。"""
    text = "<不可打印>"
    with contextlib.suppress(Exception):
        text = repr(value)
    if len(text) > 80:
        text = text[:77] + "..."
    return "{}:{}".format(_type_label(value), text)


def _shape_time_samples(value, fields):
    """列出候选时间字段的取值样本，供真机确认时标字段形状。"""
    source = fields if isinstance(fields, dict) else {}
    parts = []
    for name in _SOURCE_TIME_KEYS + ("source_ts_ns",):
        if name in source:
            parts.append("{}={}".format(name, _shape_value(source[name])))
            continue
        if isinstance(value, dict):
            continue
        with contextlib.suppress(Exception):
            attribute = getattr(value, name)
            if not callable(attribute):
                parts.append("{}={}".format(name, _shape_value(attribute)))
    return parts


def _is_dict_of_dicts(value):
    """判定官方「时间戳 → 字段 dict」形态：外层非空且所有内层值都是 dict。"""
    if not isinstance(value, dict) or not value:
        return False
    return all(isinstance(item, dict) for item in value.values())


def _dict_frame_records(value):
    """``{时间戳: 字段 dict}`` → 每个内层 dict 一行，补 ``time``（内层已有则不覆盖）。"""
    rows = []
    for timestamp, item in value.items():
        row = dict(item)
        row.setdefault("time", str(timestamp))
        rows.append(row)
    return rows


def _records_from_frame(value):
    """DataFrame / ``{时间戳: dict}`` → 原始行列表；其它形态返回 []。"""
    if _is_dict_of_dicts(value):
        # 官方 get_north_finance_change 返回 {时间戳: 16 字段 dict}；
        # 旧实现只认 to_dict，恒返回 []，下游 north_finance 恒 rows=0。
        return _dict_frame_records(value)
    to_dict = getattr(value, "to_dict", None)
    if not callable(to_dict):
        return []
    try:
        records = to_dict("records")
    except TypeError:
        try:
            records = to_dict()
        except TypeError:
            return []
    return _mapping_rows(records)


def _historyport_default_dates(start, end):
    """holder/top10 等接口必须带日期区间；缺省时回退最近 3 年，避免静默空集。"""
    if start and end:
        return start, end
    import datetime as _dt

    # QMT 内置 Python 3.6 无 datetime.UTC（3.11+），此处保留 timezone.utc。
    today = _dt.datetime.now(_dt.timezone.utc).date()  # noqa: UP017
    if not end:
        end = today.strftime("%Y%m%d")
    if not start:
        try:
            start = today.replace(year=today.year - 3).strftime("%Y%m%d")
        except ValueError:
            start = (today - _dt.timedelta(days=365 * 3)).strftime("%Y%m%d")
    return start, end


def _flatten_top10_records(records):
    """QMT top10 返回「每行 10 个股东的 list 列」，摊平成每股一行一股东并补 rank。"""
    flattened = []
    for record in records:
        list_columns = {k: v for k, v in record.items() if isinstance(v, (list, tuple))}
        if not list_columns:
            flattened.append(record)
            continue
        width = max(len(v) for v in list_columns.values())
        for index in range(width):
            row = {}
            for key, value in record.items():
                if isinstance(value, (list, tuple)):
                    row[key] = value[index] if index < len(value) else None
                else:
                    row[key] = value
            row.setdefault("rank", index + 1)
            flattened.append(row)
    return flattened


def _historyport_records(value, max_rows):
    """HistoryPort 统一响应摊平：DataFrame / {code: DataFrame} / {时间戳: dict}。

    清洗链与 ``_dividend_records`` 同源（``_safe_result`` 还原 numpy 标量与
    Timestamp、``_finite`` 把 NaN/Inf 清成 None），保证 ``allow_nan=False``
    序列化不炸。``{code: DataFrame}`` 形态补 ``stock_code`` 列以便下游对拍；
    ``{时间戳: dict}`` 形态整包当单帧，内层 dict 补 ``time``（不标注 stock_code）。
    ``rows`` 报告摊平后的总行数（统计上限 hard_cap 内准确），``records``
    截断到 ``max_rows``；``truncated`` 标记发生截断。
    """
    if value is None:
        return (0, [], [], False)
    frames = []
    if _is_dict_of_dicts(value):
        # 整包当单帧摊平：先判 dict-of-dicts，避免按 {code: DataFrame} 拆帧
        # 把时间戳误当 stock_code 标签。
        frames.append(("", value))
    elif isinstance(value, dict) and value:
        for key in list(value)[:8]:
            frames.append((str(key), value.get(key)))
    else:
        frames.append(("", value))
    records = []
    columns = []
    total = 0
    truncated = False
    hard_cap = max_rows * 3 + 1  # 统计上限保护：防全市场长周期把泵线程摊平拖死
    for label, frame in frames:
        if total >= hard_cap:
            truncated = True
            break
        for row in _records_from_frame(frame):
            total += 1
            if total > hard_cap:
                truncated = True
                break
            if not columns and row:
                columns = [str(key) for key in row]
            if len(records) < max_rows:
                record = _finite(dict((str(key), _safe_result(item)) for key, item in row.items()))
                if label:
                    record.setdefault("stock_code", label)
                records.append(record)
            else:
                truncated = True
    return (total, columns, records, truncated)


_PERIOD_QUERY_WHITELIST = frozenset(
    (
        # 迅投研专属（真机实测 ok，SPEC 附录A）
        "stoppricedata",
        "snapshotindex",
        "limitupperformance",
        # VIP 内容与资金面（真机实测 ok）
        "announcement",
        "interactiveqa",
        "transactioncount1d",
        "northfinancechange1d",
        "northfinancechange1m",
        # 官方基础特色（未实测，白名单预留）
        "specialtreatment",
    )
)

#: 标准 K 线周期白名单（QMT 惯例：``1M`` 表示月线，大小写敏感）。
#: 与 ``_PERIOD_QUERY_WHITELIST`` 相互独立：后者是迅投研特色数据语义，
#: 两者不得合并，否则 ``1d``/``1m`` 会同时命中两种数据面。
_HISTORY_PERIOD_WHITELIST = frozenset(
    (
        "1m",
        "5m",
        "15m",
        "30m",
        "60m",
        "1h",
        "1d",
        "1w",
        "1M",
    )
)

#: 客户端周期 → 宿主 ``get_market_data_ex`` 周期串。
#: 真机能力矩阵（docs/大QMT华鑫券商版数据能力矩阵_20261103.md §A）列出的是
#: ``1h``/``1mon``；仓库 xtdata 口径也明确「月线是 1mon（不是 1M）」
#: （xtdata_history._PERIOD_MAP）。白名单保留客户端口径 ``1M``，只在调宿主前
#: 归一化，否则月线请求会被 QMT 当未知周期静默回空（空≠失败，最坏的一种）。
_HISTORY_QMT_PERIOD = {
    "60m": "1h",
    "1M": "1mon",
}


def _historyport_budget_ms():
    """返回 HistoryPort 单次调用的软超时预算（毫秒）。"""
    raw_seconds = _env("BIGQMT_RPC_DATA_TIMEOUT_S", "")
    if raw_seconds not in (None, ""):
        try:
            value = float(raw_seconds) * 1000.0
        except (TypeError, ValueError):
            return 15000
        return int(value) if value > 0 else 15000
    raw_millis = _env("BIGQMT_RPC_DATA_BUDGET_MS", "15000")
    try:
        value = int(raw_millis)
    except (TypeError, ValueError):
        return 15000
    return value if value > 0 else 15000


def _historyport_data_response(rows, columns, records, truncated, duration_ms):
    budget_ms = _historyport_budget_ms()
    over_budget = duration_ms > budget_ms
    if over_budget:
        return {
            "ok": False,
            "error": "HistoryPort request exceeded timeout budget",
            "error_code": "timeout",
            "rows": 0,
            "columns": [],
            "records": [],
            "truncated": False,
            "duration_ms": duration_ms,
            "budget_ms": budget_ms,
            "over_budget": True,
        }
    return {
        "ok": True,
        "rows": rows,
        "columns": columns,
        "records": records,
        "truncated": truncated,
        "duration_ms": duration_ms,
        "budget_ms": budget_ms,
        "over_budget": False,
    }


def _historyport_error(exc, duration_ms, error_code="data_failed"):
    text = "{}: {}".format(type(exc).__name__, exc)
    budget_ms = _historyport_budget_ms()
    over_budget = duration_ms > budget_ms
    return {
        "ok": False,
        "error": text,
        "error_code": "timeout" if over_budget else error_code,
        "duration_ms": duration_ms,
        "budget_ms": budget_ms,
        "over_budget": over_budget,
    }


def _dividend_records(value):
    """把官方 ``get_divid_factors`` 的 DataFrame 摊平成因子记录列表。"""
    if value is None:
        return []
    records = value
    to_dict = getattr(value, "to_dict", None)
    if callable(to_dict):
        try:
            records = to_dict("records")
        except TypeError:
            records = to_dict()
    rows = _mapping_rows(records)
    _fill_dividend_time_from_index(value, rows)
    normalized = []
    for row in rows:
        normalized.append(
            _finite(dict((str(key), _safe_result(item)) for key, item in row.items()))
        )
    return normalized


def _fill_dividend_time_from_index(frame, rows):
    """官方 DataFrame 的除权日期可能只在 index（无 ``time`` 列），records 会丢索引。

    端口层据 factor 记录的 ``time`` 给出 ``ex_date``；缺有效日期时从 index 补回。
    只接受像日期的 label（datetime 类、``YYYYMMDD`` 整数或日期字符串），pandas
    默认 ``RangeIndex`` 的 0/1/2 不得被当成日期（不伪造 ex_date）。
    """
    if not rows:
        return
    if all(_usable_date_label(row.get("time")) for row in rows):
        return
    index = getattr(frame, "index", None)
    if index is None or isinstance(index, (str, bytes)):
        return
    try:
        labels = list(index)
    except TypeError:
        return
    if len(labels) != len(rows):
        return
    # py36 不得用 zip(strict=)，按等长下标显式写入。
    for position in range(len(labels)):
        row = rows[position]
        if _usable_date_label(row.get("time")):
            continue
        if _usable_date_label(labels[position]):
            row["time"] = labels[position]


def _usable_date_label(value):
    """日期/时间 label 可信判定：挡掉默认 RangeIndex 与小整数，避免伪造时间。

    同时服务两处 index 时间还原：除权日期（``_fill_dividend_time_from_index``）
    与 K 线时间（``_history_frame_records``）。只接受像日期/时间的 label
    （datetime 类、``YYYYMMDD``/``YYYYMMDDHHMMSS`` 整数或字符串）。
    """
    if value is None or isinstance(value, bool):
        return False
    if hasattr(value, "isoformat"):
        return True
    if isinstance(value, int):
        return 19900101 <= value <= 21001231
    if isinstance(value, float):
        return False
    text = str(value).strip()
    if not text or text.lower() in ("none", "nan", "nat"):
        return False
    if text.isdigit():
        return len(text) in (8, 14)
    return text.count("-") == 2 or text.count("/") == 2


def _history_frame(value, code):
    """从 ``get_market_data_ex`` 返回值取出本标的 DataFrame。

    官方返回 ``{code: DataFrame}``；个别签名变体直接回单标 DataFrame。字典里
    既没有本标的、又不是唯一键时按无数据处理（绝不猜别的标的当成本标的）。
    """
    if isinstance(value, dict):
        if code in value:
            return value.get(code)
        if len(value) == 1:
            return list(value.values())[0]
        return None
    return value


def _frame_index_labels(frame):
    """DataFrame index → label 列表；无 index / 标量 index 返回 []。"""
    index = getattr(frame, "index", None)
    if index is None or isinstance(index, (str, bytes)):
        return []
    try:
        return list(index)
    except TypeError:
        return []


def _history_frame_records(frame, code, max_rows):
    """K 线 DataFrame → (rows, columns, records, truncated)，index 时间并入每行。

    ``get_market_data_ex`` 把 K 线时间放在 index 而不是列，``to_dict('records')``
    会丢掉它；这里按位置对齐补 ``time``（只认像日期的 label，``RangeIndex`` 的
    小整数不得伪造成时间）。``rows`` 报 DataFrame 总行数，``records`` 截断到
    ``max_rows``；与 ``_historyport_records`` 同源清洗（numpy 标量还原、NaN→None）。
    """
    raw_rows = _records_from_frame(frame)
    total = len(raw_rows)
    if total == 0:
        return (0, [], [], False)
    labels = _frame_index_labels(frame)
    records = []
    for position in range(min(total, max_rows)):
        row = raw_rows[position]
        record = _finite(dict((str(key), _safe_result(item)) for key, item in row.items()))
        if position < len(labels) and _usable_date_label(labels[position]):
            label = str(_safe_result(labels[position]))
            if record.get("time") in (None, ""):
                record["time"] = label
        record.setdefault("stock_code", code)
        records.append(record)
    columns = [str(key) for key in records[0]] if records else []
    return (total, columns, records, total > len(records))


def _subscription_handle(result):
    """校验 QMT 订阅返回值：官方语义成功 ``>0``、失败 ``-1``；返回 (id, handle)。"""
    if result is None or isinstance(result, bool):
        raise RuntimeError("QMT 未返回有效订阅号（订阅结果未知，按失败处理）")
    if isinstance(result, (int, float)):
        number = int(result)
    else:
        try:
            number = int(str(_text(result)).strip())
        except (TypeError, ValueError):
            raise RuntimeError("QMT 返回的订阅号无法识别: {!r}".format(result)) from None
    if number <= 0:
        raise RuntimeError(
            "QMT 订阅失败（订阅号 {!r}）".format(
                result,
            )
        )
    return str(number), result


class BigQmtStreamsBridge:
    """QMT-thread bridge implementing the repository wire contract."""

    def __init__(self, context=None, xt_trader=None, config=None):
        self.context = context
        self.xt_trader = xt_trader
        cfg = config or {}
        self.qmt_api = cfg.get("qmt_api") or {}
        self.account_type = cfg.get("account_type") or _env("BIGQMT_ACCOUNT_TYPE", "STOCK")
        self.strategy_name = str(cfg.get("strategy_name") or _env("BIGQMT_STRATEGY_NAME", ""))
        self.bridge_id = str(cfg.get("bridge_id") or _env("BIGQMT_BRIDGE_ID", "qmt-bridge"))
        self.account_id = str(cfg.get("account_id") or _env("BIGQMT_ACCOUNT_ID"))
        self.client_id = str(cfg.get("client_id") or _env("BIGQMT_CLIENT_ID", "nt-client"))
        self.host = str(cfg.get("redis_host") or _env("BIGQMT_REDIS_HOST", "127.0.0.1"))
        self.port = int(cfg.get("redis_port") or _env("BIGQMT_REDIS_PORT", "6379"))
        self.db = int(cfg.get("redis_db") or _env("BIGQMT_REDIS_DB", "8"))
        self.password = cfg.get("redis_password") or _env("BIGQMT_REDIS_PASSWORD", "")
        self.allow_orders = bool(
            cfg.get("allow_orders", _env("BIGQMT_RPC_ALLOW_ORDER_METHODS", "0") == "1")
        )
        self.redis = None
        self.epoch = str(cfg.get("epoch") or uuid.uuid4().hex)
        self.seq = {"data": 0, "exec": 0}
        self.groups = {"data": "bigqmt-bridge-data", "exec": "bigqmt-bridge-exec"}
        self.consumer = str(cfg.get("consumer") or self.client_id)
        self.outcomes = {}
        self.outcome_ttl_s = int(cfg.get("outcome_ttl_s") or _env("BIGQMT_OUTCOME_TTL_S", "86400"))
        self.subscriptions = {}
        # 无效行情（缺可用时间戳/价格）丢弃计数 + 节流告警时间戳：绝不静默丢。
        self.dropped_quotes = 0
        self.dropped_quote_log_ts = 0.0
        # 时标丢弃的形状诊断节流：形状键 -> 上次打印时间，限条数防无限增长。
        self.quote_shape_log = {}
        # 实时泵线程状态：QMT 日线策略回放结束后 handlebar 不再被调用，
        # 未起泵时 RPC 请求会一直堆在 DB8 直到客户端超时（2026-11-03 真机证据）。
        self.pump_interval_s = float(
            cfg.get("pump_interval_s") or _env("BIGQMT_PUMP_INTERVAL_S", str(PUMP_INTERVAL_S))
        )
        self.pump_errors = 0
        self._pump_error_log_ts = 0.0
        self._pump_lock = threading.Lock()
        # QMT ContextInfo/交易接口串行锁：策略线程与泵线程不得并发调用 QMT。
        self._dispatch_lock = threading.RLock()
        self._pump_stop = threading.Event()
        self._pump_thread = None
        self.started = False

    def _key(self, domain, kind, *parts):
        return ":".join(["bigqmt", domain, kind, self.bridge_id, self.account_id] + list(parts))

    def _request_stream(self, domain):
        return self._key(domain, "req")

    def _response_stream(self, domain, request_id):
        return self._key(domain, "resp", request_id)

    def _event_stream(self, domain, kind):
        return self._key(domain, kind)

    def _outcome_key(self, request_id):
        return f"bigqmt:exec:outcome:{self.bridge_id}:{self.account_id}:{request_id}"

    def _load_outcome(self, request_id):
        if request_id in self.outcomes:
            return self.outcomes[request_id]
        if self.redis is None or not hasattr(self.redis, "get"):
            return None
        try:
            raw = self.redis.get(self._outcome_key(request_id))
            if raw:
                value = json.loads(_text(raw))
                if isinstance(value, dict):
                    self.outcomes[request_id] = value
                    return value
        except Exception:
            return None
        return None

    def _save_outcome(self, request_id, value):
        self.outcomes[request_id] = value
        if self.redis is None or not hasattr(self.redis, "setex"):
            return
        with contextlib.suppress(Exception):
            self.redis.setex(self._outcome_key(request_id), self.outcome_ttl_s, _json(value))

    def connect(self, client=None):
        if client is not None:
            self.redis = client
        if self.redis is None and redis is None:
            raise RuntimeError("redis-py is required in the QMT Python environment")
        if not self.account_id:
            raise RuntimeError("BIGQMT_ACCOUNT_ID is required")
        if self.host not in ("127.0.0.1", "localhost", "::1"):
            raise RuntimeError("BigQMT bridge Redis must bind to loopback")
        if self.redis is None:
            kwargs = {
                "host": self.host,
                "port": self.port,
                "db": self.db,
                "decode_responses": False,
                "socket_connect_timeout": 0.2,
                "socket_timeout": 0.2,
            }
            if self.password:
                kwargs["password"] = self.password
            self.redis = redis.Redis(**kwargs)
        self.redis.ping()
        for domain in ("data", "exec"):
            stream = self._request_stream(domain)
            try:
                self.redis.xgroup_create(stream, self.groups[domain], id="0-0", mkstream=True)
            except Exception as exc:
                if "BUSYGROUP" not in str(exc).upper():
                    raise
        self.started = True
        return self.handshake_payload()

    def handshake_payload(self):
        capabilities = list(DATA_CAPABILITIES)
        capabilities.extend(EXEC_CAPABILITIES[:5])
        if self.allow_orders:
            capabilities.extend(EXEC_CAPABILITIES[5:])
        return {
            "schema_version": SCHEMA_VERSION,
            "encoding": ENCODING,
            "wire_hash": WIRE_HASH,
            "bridge_id": self.bridge_id,
            "account_id": self.account_id,
            "epoch": self.epoch,
            "capabilities": capabilities,
            "order_methods_enabled": bool(self.allow_orders),
        }

    def _next_seq(self, domain):
        self.seq[domain] += 1
        return self.seq[domain]

    def _envelope(self, domain, payload, request_id=None, method=None, ok=None, error_code=None):
        event_id = uuid.uuid4().hex
        result = {
            "domain": domain,
            "schema_version": SCHEMA_VERSION,
            "bridge_id": self.bridge_id,
            "account_id": self.account_id,
            "event_id": event_id,
            "seq": self._next_seq(domain),
            "epoch": self.epoch,
            "emitted_ts_ns": _now_ns(),
            "payload": payload,
        }
        if request_id is not None:
            result["request_id"] = request_id
        if method is not None:
            result["method"] = method
        if ok is not None:
            result["ok"] = bool(ok)
        if error_code is not None:
            result["error_code"] = error_code
        return result

    def _write_response(self, domain, request_id, payload):
        stream = self._response_stream(domain, request_id)
        self.redis.xadd(stream, {"request_id": request_id, "payload": _json(payload)})

    def _publish_event(self, domain, kind, payload):
        payload = _finite(payload)
        try:
            # 先验证可序列化再分配 seq：序列化失败不得消耗序号。
            _json(payload)
        except (TypeError, ValueError):
            raise ValueError("event payload is not JSON serializable") from None
        envelope = self._envelope(domain, payload)
        try:
            self.redis.xadd(self._event_stream(domain, kind), {"payload": _json(envelope)})
        except Exception as exc:
            if _is_transient_redis_error(exc):
                _LOGGER.warning("BigQMT 事件写入 Redis 瞬时失败，丢弃本条后继续: %s", exc)
                return None
            raise
        return envelope

    def _decode_request(self, fields):
        clean = dict((_text(k), _text(v)) for k, v in fields.items())
        request_id = clean.get("request_id", "")
        method = clean.get("method", "")
        payload = clean.get("payload", "{}")
        if not request_id or not method:
            raise ValueError("request_id and method are required")
        try:
            payload = json.loads(payload)
        except Exception:
            raise ValueError("payload must be JSON") from None
        if not isinstance(payload, dict):
            raise ValueError("payload must be an object")
        if clean.get("bridge_id") != self.bridge_id or clean.get("account_id") != self.account_id:
            raise ValueError("bridge/account identity mismatch")
        return request_id, method, payload

    def pump(self, domain, count=20, block_ms=1):
        if not self.started:
            return 0
        stream = self._request_stream(domain)
        try:
            rows = self.redis.xreadgroup(
                self.groups[domain], self.consumer, {stream: ">"}, count=count, block=block_ms
            )
        except Exception as exc:
            if _is_transient_redis_error(exc):
                _LOGGER.warning("BigQMT bridge pump 读超时/断连，下一轮重试: %s", exc)
                return 0
            raise
        handled = 0
        for _, messages in rows or []:
            for entry_id, fields in messages:
                entry_id = _text(entry_id)
                raw_request_id = fields.get("request_id")
                if raw_request_id is None:
                    raw_request_id = fields.get(b"request_id", "")
                request_id = _text(raw_request_id or "")
                try:
                    request_id, method, payload = self._decode_request(fields)
                    response = self.dispatch(domain, method, payload, request_id)
                except Exception as exc:
                    response = {
                        "ok": False,
                        "error": f"{type(exc).__name__}: {exc}",
                        "error_code": "bridge_error",
                    }
                response_written = False
                try:
                    if request_id:
                        self._write_response(domain, request_id, response)
                        response_written = True
                except Exception:
                    response_written = False
                if response_written or not request_id:
                    with contextlib.suppress(Exception):
                        self.redis.xack(stream, self.groups[domain], entry_id)
                handled += 1
        return handled

    def pump_once(self):
        return self.pump("data") + self.pump("exec")

    def dispatch(self, domain, method, payload, request_id):
        # QMT 的 ContextInfo/交易查询接口不是并发安全的：策略线程（handlebar/adjust）
        # 与常驻泵线程可能同时调用，真机表现为 ``AttributeError: 'NoneType' object
        # has no attribute 'request_id'`` 或响应超时。所有 QMT 调用串行化。
        with self._dispatch_lock:
            return self._dispatch_locked(domain, method, payload, request_id)

    def _dispatch_locked(self, domain, method, payload, request_id):
        if method == "ping":
            return {
                "ok": True,
                "bridge_id": self.bridge_id,
                "account_id": self.account_id,
                "epoch": self.epoch,
            }
        if method == "capability":
            return self.handshake_payload()
        if domain == "data":
            return self.dispatch_data(method, payload, request_id)
        if domain == "exec":
            return self.dispatch_exec(method, payload, request_id)
        raise ValueError("unsupported domain")

    def _context_call(self, name, *args, **kwargs):
        injected = self.qmt_api.get(name) if isinstance(self.qmt_api, dict) else None
        if injected is not None:
            return injected(*args, **kwargs)
        target = self.context
        if target is not None and hasattr(target, name):
            return getattr(target, name)(*args, **kwargs)
        fn = _builtin_function(name)
        if fn is not None:
            return fn(*args, **kwargs)
        raise NotImplementedError(name)

    def _trader_call(self, name, *args):
        injected = self.qmt_api.get(name) if isinstance(self.qmt_api, dict) else None
        if injected is not None:
            return injected(*args)
        if self.xt_trader is not None and hasattr(self.xt_trader, name):
            return getattr(self.xt_trader, name)(*args)
        if self.context is not None:
            candidate = getattr(self.context, name, None)
            if callable(candidate):
                return candidate(*args)
        fn = _builtin_function(name)
        if fn is not None:
            return fn(*args)
        raise NotImplementedError(name)

    def _query_detail(self, detail_type):
        getter = (
            self.qmt_api.get("get_trade_detail_data") if isinstance(self.qmt_api, dict) else None
        )
        if getter is None:
            getter = _builtin_function("get_trade_detail_data")
        if getter is None and self.context is not None:
            candidate = getattr(self.context, "get_trade_detail_data", None)
            if callable(candidate):
                getter = candidate
        if getter is None:
            raise NotImplementedError("get_trade_detail_data")
        # 官方文档示例均为三参：get_trade_detail_data(accountid, accounttype, datatype)，
        # datatype 仅 account/position/order/deal；第四参官方是可选 strategyName（str），
        # 不是 ContextInfo。三参失败时再回退四参（个别 QMT 构建的 C++ 重载需要）。
        try:
            result = getter(self.account_id, self.account_type, detail_type)
        except (TypeError, AttributeError):
            result = getter(
                self.account_id,
                self.account_type,
                detail_type,
                self.strategy_name,
            )
        if result is None:
            raise RuntimeError(f"QMT returned unknown {detail_type} result")
        return result

    @staticmethod
    def _callback_value(args, kwargs):
        value = kwargs.get("quote") if kwargs else None
        if value is None and args:
            value = args[-1]
        return value

    def _publish_quote_events(self, event_kind, code, value):
        """归一化 QMT 行情回调并逐标写入事件流。

        支持扁平 tick（dict 或属性对象）、``{code: tick}``、官方文档的
        ``{code: [data1, data2, ...]}``（tick 同样可为对象）与顶层 tick 序列。
        统一归一化出 ``symbol``/``source_ts_ns``；缺可用时间戳或价格非有限的
        tick 一律丢弃并计数（绝不编造时间、绝不降零）；形状无法识别时同样计数 +
        节流告警，绝不静默零输出。
        """
        rows, skipped = _quote_rows(code, value)
        if skipped:
            self._note_unusable_quote(code, event_kind, "entry is not a tick", count=skipped)
        if not rows:
            if not skipped:
                self._note_unusable_quote(code, event_kind, "unrecognized callback shape")
            return 0
        emitted = 0
        for symbol, item_payload, raw_tick in rows:
            normalized = _quote_mapping(symbol, item_payload)
            if not isinstance(normalized, dict):
                self._note_unusable_quote(symbol, event_kind, "not a mapping")
                continue
            if _finite_price(normalized.get("last_price")) is None:
                self._note_unusable_quote(symbol, event_kind, "no finite last_price")
                continue
            if not normalized.get("source_ts_ns"):
                self._note_unusable_quote(
                    symbol,
                    event_kind,
                    "no usable source timestamp",
                    detail=raw_tick,
                    fields=item_payload,
                )
                continue
            self._publish_event("data", event_kind, normalized)
            emitted += 1
        return emitted

    def _note_unusable_quote(self, symbol, event_kind, reason, count=1, detail=None, fields=None):
        self.dropped_quotes += count
        if reason == "no usable source timestamp" and detail is not None:
            # 形状键只含类型与已归一化字段名，高频丢弃时也不额外跑 dir()。
            shape_key = (
                _type_label(detail),
                tuple(sorted(str(name) for name in (fields or {}))),
            )
            self._report_dropped_quote_shape(shape_key, symbol, event_kind, detail, fields)
        now = time.time()
        if now - self.dropped_quote_log_ts < _DROP_LOG_INTERVAL_S:
            return
        self.dropped_quote_log_ts = now
        _LOGGER.warning(
            "BigQMT 行情丢弃累计 %d 条（原因=%s, 最后标的=%r, 事件=%s）",
            self.dropped_quotes,
            reason,
            symbol,
            event_kind,
        )

    def _report_dropped_quote_shape(self, shape_key, symbol, event_kind, detail, fields):
        """首次/每 5 分钟把时标丢弃 tick 的形状打印到 QMT 策略输出。

        QMT 真机回调形状无法离线复现：只输出类型、字段名与候选时间字段样本
        （不输出字段语义之外的信息，也不改变丢弃判定）；按形状限流并限制样本数，
        避免刷屏 QMT 策略日志。
        """
        now = time.time()
        last = self.quote_shape_log.get(shape_key)
        if last is not None and now - last < _DROP_SHAPE_INTERVAL_S:
            return
        if last is None and len(self.quote_shape_log) >= _MAX_DROP_SHAPE_SAMPLES:
            return
        self.quote_shape_log[shape_key] = now
        message = "BigQMT 行情时标诊断：类型={} 字段={} 时间字段=[{}] 标的={!r} 事件={}".format(
            _type_label(detail),
            _shape_field_names(detail, fields),
            ", ".join(_shape_time_samples(detail, fields)),
            symbol,
            event_kind,
        )
        print(message)

    def _quote_callback(self, *args, **kwargs):
        self._publish_quote_events("quote", None, self._callback_value(args, kwargs))

    def _whole_quote_callback(self, *args, **kwargs):
        self._publish_quote_events("whole_quote", None, self._callback_value(args, kwargs))

    def _subscribe_quote_callback(self, code):
        """按订阅标的绑定回调，避免 QMT 扁平 tick 丢失 code。"""

        def callback(*args, **kwargs):
            self._publish_quote_events("quote", code, self._callback_value(args, kwargs))

        return callback

    def dispatch_data(self, method, payload, request_id):
        if method == "subscribe_quote":
            return self._dispatch_subscribe_quote(_request_codes(payload), payload)
        if method == "subscribe_whole_quote":
            return self._dispatch_subscribe_whole_quote(_request_codes(payload))
        if method == "unsubscribe_quote":
            sub_id = payload.get("subscription_id") or payload.get("seq")
            return self._dispatch_unsubscribe_quote(sub_id)
        if method in ("snapshot_quote", "get_full_tick"):
            return self._dispatch_snapshot_quote(_request_codes(payload))
        if method == "get_instrument_detail":
            code = payload.get("stock_code") or payload.get("code") or payload.get("symbol")
            result = self._context_call("get_instrument_detail", code)
            return dict({"ok": True}, **_instrument_result(result))
        if method == "get_dividend_factors":
            code = payload.get("stock_code") or payload.get("code") or payload.get("symbol")
            return self._dispatch_dividend_factors(code)
        if method == "longhubang":
            return self._dispatch_longhubang(payload)
        if method == "period_query":
            return self._dispatch_period_query(payload)
        if method == "history_data":
            return self._dispatch_history_data(payload)
        if method == "north_finance":
            return self._dispatch_north_finance(payload)
        if method == "holder_num":
            return self._dispatch_holder_num(payload)
        if method == "top10_holder":
            return self._dispatch_top10_holder(payload)
        raise NotImplementedError(method)

    def _dispatch_subscribe_quote(self, codes, payload):
        """逐标订阅；任一失败即回滚已订标的并 fail-closed，不记录未订阅标的。"""
        if not codes:
            return {
                "ok": False,
                "error": "at least one symbol is required",
                "error_code": "invalid_request",
            }
        accepted = []
        try:
            for code in codes:
                callback = self._subscribe_quote_callback(code)
                sub_id, handle = _subscription_handle(
                    self._call_subscribe_quote(code, payload.get("period", "tick"), callback)
                )
                accepted.append((code, sub_id, handle))
        except Exception as exc:
            for _, _, handle in accepted:
                with contextlib.suppress(Exception):
                    self._context_call("unsubscribe_quote", handle)
            return {"ok": False, "error": str(exc), "error_code": "subscribe_failed"}
        for code, sub_id, handle in accepted:
            self.subscriptions[sub_id] = {"codes": [code], "handle": handle}
        return {
            "ok": True,
            "accepted": True,
            "subscription_id": accepted[0][1],
            "subscription_ids": [sub_id for _, sub_id, _ in accepted],
            "symbols": [code for code, _, _ in accepted],
            "epoch": self.epoch,
            "seq": self.seq["data"],
        }

    def _call_subscribe_quote(self, code, period, callback):
        try:
            return self._context_call(
                "subscribe_quote", code, period, "none", "list", callback=callback
            )
        except TypeError:
            try:
                return self._context_call("subscribe_quote", code, period, callback=callback)
            except TypeError:
                return self._context_call("subscribe_quote", code, period, callback)

    def _dispatch_subscribe_whole_quote(self, codes):
        if not codes:
            return {
                "ok": False,
                "error": "market or contract codes are required",
                "error_code": "invalid_request",
            }
        try:
            result = self._context_call(
                "subscribe_whole_quote", codes, callback=self._whole_quote_callback
            )
        except TypeError:
            result = self._context_call("subscribe_whole_quote", codes, self._whole_quote_callback)
        try:
            sub_id, handle = _subscription_handle(result)
        except Exception as exc:
            return {"ok": False, "error": str(exc), "error_code": "subscribe_failed"}
        self.subscriptions[sub_id] = {"codes": list(codes), "handle": handle}
        return {
            "ok": True,
            "accepted": True,
            "subscription_id": sub_id,
            "subscription_ids": [sub_id],
            "symbols": list(codes),
            "epoch": self.epoch,
            "seq": self.seq["data"],
        }

    def _dispatch_unsubscribe_quote(self, sub_id):
        if sub_id is None:
            return {
                "ok": False,
                "error": "subscription_id is required",
                "error_code": "invalid_request",
            }
        record = self.subscriptions.pop(str(sub_id), None)
        handle = record.get("handle", sub_id) if isinstance(record, dict) else sub_id
        result = self._context_call("unsubscribe_quote", handle)
        return {"ok": True, "result": _safe_result(result)}

    def _dispatch_snapshot_quote(self, codes):
        """快照空结果/缺请求标的必须 ok=false，绝不产出零价 DTO 伪装成功。"""
        if not codes:
            return {
                "ok": False,
                "error": "at least one symbol is required",
                "error_code": "invalid_request",
            }
        result = self._context_call("get_full_tick", codes)
        quotes = _quote_result(codes, result)
        if not quotes:
            return {
                "ok": False,
                "error": "get_full_tick returned no usable quote",
                "error_code": "not_ready",
            }
        missing = [code for code in codes if code not in quotes]
        response = {
            "ok": True,
            "quote": quotes,
            "asof_ts_ns": _now_ns(),
            "epoch": self.epoch,
        }
        if missing:
            response["missing_symbols"] = missing
            response["error"] = "partial snapshot: {}".format(",".join(missing))
        return response

    def _dispatch_dividend_factors(self, code):
        if not code:
            return {"ok": False, "error": "symbol is required", "error_code": "invalid_request"}
        try:
            rows = self._dividend_rows(code)
        except NotImplementedError:
            return {
                "ok": False,
                "error": "get_divid_factors is unavailable",
                "error_code": "unsupported",
            }
        except Exception as exc:
            return {"ok": False, "error": str(exc), "error_code": "not_ready"}
        return {"ok": True, "symbol": str(code), "factors": rows}

    def _dividend_rows(self, code):
        """官方名为 get_divid_factors；保留旧名 fallback 以兼容历史策略环境。"""
        last_error = None
        for name in ("get_divid_factors", "get_dividend_factors"):
            try:
                result = self._context_call(name, code)
            except NotImplementedError:
                continue
            except Exception as exc:
                last_error = exc
                continue
            return _dividend_records(result)
        if last_error is not None:
            raise last_error
        raise NotImplementedError("get_divid_factors")

    # ------------------------------------------------------------------
    # HistoryPort 只读数据方法（SPEC: bigqmt_historyport_数据方法扩展_SPEC_20261103）
    # 签名依据 <QMT>/python/_PyContextInfo.py 真机版；空集合法（empty≠失败≠无权限）。

    def _historyport_max_rows(self, payload, default=500):
        raw = payload.get("max_rows", default)
        try:
            value = int(raw)
        except (TypeError, ValueError):
            return default
        if value <= 0:
            return default
        return min(value, 5000)

    def _historyport_dates(self, payload):
        start = str(payload.get("start_time") or payload.get("start") or "")
        end = str(payload.get("end_time") or payload.get("end") or "")
        return start[:8], end[:8]

    def _dispatch_longhubang(self, payload):
        codes = _normalize_stock_codes(_request_codes(payload))
        if not codes:
            return {
                "ok": False,
                "error": "stock codes are required",
                "error_code": "invalid_request",
            }
        start, end = self._historyport_dates(payload)
        if not start or not end:
            return {
                "ok": False,
                "error": "start_time/end_time are required",
                "error_code": "invalid_request",
            }
        t0 = time.time()
        try:
            try:
                value = self._context_call("get_longhubang", codes, start, end)
            except TypeError:
                # 个别真机扩展仍保留 count 第四参；官方三参优先。
                value = self._context_call("get_longhubang", codes, start, end, -1)
        except NotImplementedError as exc:
            return {
                "ok": False,
                "error": "get_longhubang is unavailable: {}".format(exc),
                "error_code": "unsupported",
            }
        except Exception as exc:
            return _historyport_error(exc, int((time.time() - t0) * 1000))
        rows, columns, records, truncated = _historyport_records(
            value, self._historyport_max_rows(payload)
        )
        response = _historyport_data_response(
            rows, columns, records, truncated, int((time.time() - t0) * 1000)
        )
        response["empty_result"] = bool(response.get("ok")) and rows == 0
        return response

    def _dispatch_period_query(self, payload):
        code = payload.get("stock_code") or payload.get("code") or payload.get("symbol")
        period = str(payload.get("period") or "")
        if not code:
            return {"ok": False, "error": "stock code is required", "error_code": "invalid_request"}
        if period not in _PERIOD_QUERY_WHITELIST:
            return {
                "ok": False,
                "error": "period not in whitelist: {}".format(period),
                "error_code": "invalid_period",
            }
        start, end = self._historyport_dates(payload)
        download = bool(payload.get("download", False))
        t0 = time.time()
        dl_info = None
        if download:
            if period not in _HISTORY_PERIOD_WHITELIST:
                return {
                    "ok": False,
                    "error": "download_history_data only supports QMT K-line periods",
                    "error_code": "unsupported",
                }
            if not start or not end:
                return {
                    "ok": False,
                    "error": "start/end required when download=True",
                    "error_code": "invalid_request",
                }
            try:
                injected = None
                if isinstance(self.qmt_api, dict):
                    injected = self.qmt_api.get("download_history_data")
                dl = injected if callable(injected) else _builtin_function("download_history_data")
                if dl is None:
                    raise NotImplementedError("download_history_data not injected")
                dl(str(code), period, start, end)
                dl_info = "ok"
            except Exception as exc:
                return _historyport_error(
                    exc, int((time.time() - t0) * 1000), error_code="download_failed"
                )
        try:
            value = self._call_market_data_ex(code, period, start, end)
        except Exception as exc:
            return _historyport_error(exc, int((time.time() - t0) * 1000))
        rows, columns, records, truncated = _historyport_records(
            value, self._historyport_max_rows(payload)
        )
        response = _historyport_data_response(
            rows, columns, records, truncated, int((time.time() - t0) * 1000)
        )
        response["period"] = period
        response["download"] = dl_info
        response["empty_result"] = bool(response.get("ok")) and rows == 0
        return response

    def _call_market_data_ex(self, code, period, start, end):
        """get_market_data_ex 按真机验证过的 kwargs 形态调用，TypeError 逐级降级。"""
        try:
            return self._context_call(
                "get_market_data_ex",
                [],
                [code],
                period=period,
                start_time=start,
                end_time=end,
                count=-1,
                dividend_type="none",
                fill_data=False,
                subscribe=False,
            )
        except TypeError:
            try:
                return self._context_call(
                    "get_market_data_ex",
                    [],
                    [code],
                    period,
                    start,
                    end,
                    -1,
                    "none",
                    False,
                    False,
                )
            except TypeError:
                try:
                    # 旧版 ContextInfo 没有 subscribe 参数，但第 8 个参数仍是
                    # fill_data；保持显式 False，避免停牌填充假 bar。
                    return self._context_call(
                        "get_market_data_ex", [], [code], period, start, end, -1, "none", False
                    )
                except TypeError:
                    return self._context_call(
                        "get_market_data_ex",
                        [],
                        [code],
                        period=period,
                        count=-1,
                        fill_data=False,
                        subscribe=False,
                    )

    def _dispatch_history_data(self, payload):
        """标准 K 线历史：单标的 ``get_market_data_ex`` → records（index 时间并入每行）。

        与 ``period_query`` 分离：后者只认迅投研特色数据 period，本方法只认 QMT 标准
        周期白名单（``1M``=月线）。``start_time``/``end_time`` 原样透传（``YYYYMMDD``
        或 ``YYYYMMDDHHMMSS``），不按日截断，分钟级区间才能精确到时段。
        """
        codes = _request_codes(payload)
        if not codes:
            return {"ok": False, "error": "symbol is required", "error_code": "invalid_request"}
        if len(codes) > 1:
            return {
                "ok": False,
                "error": "history_data accepts exactly one symbol",
                "error_code": "invalid_request",
            }
        code = codes[0]
        period = str(payload.get("period") or "1d")
        if period not in _HISTORY_PERIOD_WHITELIST:
            return {
                "ok": False,
                "error": "period not in whitelist: {}".format(period),
                "error_code": "invalid_period",
            }
        start = str(payload.get("start_time") or payload.get("start") or "").strip()
        end = str(payload.get("end_time") or payload.get("end") or "").strip()
        t0 = time.time()
        try:
            value = self._call_market_data_ex(
                code, _HISTORY_QMT_PERIOD.get(period, period), start, end
            )
        except Exception as exc:
            return _historyport_error(exc, int((time.time() - t0) * 1000))
        rows, columns, records, truncated = _history_frame_records(
            _history_frame(value, code), code, self._historyport_max_rows(payload)
        )
        response = _historyport_data_response(
            rows, columns, records, truncated, int((time.time() - t0) * 1000)
        )
        response["symbol"] = code
        response["period"] = period
        response["empty_result"] = bool(response.get("ok")) and rows == 0
        return response

    def _dispatch_north_finance(self, payload):
        period = str(payload.get("period") or "1d")
        if period not in ("1d", "1m"):
            return {"ok": False, "error": "period must be 1d or 1m", "error_code": "invalid_period"}
        t0 = time.time()
        try:
            value = self._context_call("get_north_finance_change", period)
        except NotImplementedError as exc:
            return {
                "ok": False,
                "error": "get_north_finance_change is unavailable: {}".format(exc),
                "error_code": "unsupported",
            }
        except Exception as exc:
            return _historyport_error(exc, int((time.time() - t0) * 1000))
        rows, columns, records, truncated = _historyport_records(
            value, self._historyport_max_rows(payload)
        )
        response = _historyport_data_response(
            rows, columns, records, truncated, int((time.time() - t0) * 1000)
        )
        response["period"] = period
        response["empty_result"] = bool(response.get("ok")) and rows == 0
        return response

    def _dispatch_holder_num(self, payload):
        codes = _request_codes(payload)
        if not codes:
            return {
                "ok": False,
                "error": "stock codes are required",
                "error_code": "invalid_request",
            }
        start, end = self._historyport_dates(payload)
        start, end = _historyport_default_dates(start, end)
        t0 = time.time()
        try:
            try:
                value = self._context_call("get_holder_num", codes, start, end)
            except TypeError:
                # 新版扩展增加 report_type；官方/旧版三参优先。
                value = self._context_call(
                    "get_holder_num",
                    codes,
                    start,
                    end,
                    str(payload.get("report_type") or "report_time"),
                )
        except NotImplementedError as exc:
            return {
                "ok": False,
                "error": "get_holder_num is unavailable: {}".format(exc),
                "error_code": "unsupported",
            }
        except Exception as exc:
            return _historyport_error(exc, int((time.time() - t0) * 1000))
        rows, columns, records, truncated = _historyport_records(
            value, self._historyport_max_rows(payload)
        )
        response = _historyport_data_response(
            rows, columns, records, truncated, int((time.time() - t0) * 1000)
        )
        response["empty_result"] = bool(response.get("ok")) and rows == 0
        return response

    def _dispatch_top10_holder(self, payload):
        codes = _request_codes(payload)
        if not codes:
            return {
                "ok": False,
                "error": "stock codes are required",
                "error_code": "invalid_request",
            }
        data_name = str(payload.get("data_name") or "")
        if data_name not in ("holder", "flow_holder"):
            return {
                "ok": False,
                "error": "data_name must be holder or flow_holder",
                "error_code": "invalid_request",
            }
        start, end = self._historyport_dates(payload)
        start, end = _historyport_default_dates(start, end)
        t0 = time.time()
        try:
            try:
                value = self._context_call("get_top10_share_holder", codes, data_name, start, end)
            except TypeError:
                # 新版扩展增加 report_type；官方四参优先。
                value = self._context_call(
                    "get_top10_share_holder",
                    codes,
                    data_name,
                    start,
                    end,
                    str(payload.get("report_type") or "report_time"),
                )
        except NotImplementedError as exc:
            return {
                "ok": False,
                "error": "get_top10_share_holder is unavailable: {}".format(exc),
                "error_code": "unsupported",
            }
        except Exception as exc:
            return _historyport_error(exc, int((time.time() - t0) * 1000))
        rows, columns, records, truncated = _historyport_records(
            value, self._historyport_max_rows(payload)
        )
        records = _flatten_top10_records(records)
        response = _historyport_data_response(
            rows, columns, records, truncated, int((time.time() - t0) * 1000)
        )
        response["data_name"] = data_name
        response["empty_result"] = bool(response.get("ok")) and rows == 0
        return response

    def dispatch_exec(self, method, payload, request_id):
        if method in ("order_stock", "cancel_order_stock", "cancel_order_stock_sysid"):
            cached = self._load_outcome(request_id)
            if cached is not None:
                return cached
        if (
            method in ("order_stock", "cancel_order_stock", "cancel_order_stock_sysid")
            and not self.allow_orders
        ):
            return {"ok": False, "error": "order capability disabled", "error_code": "unsupported"}
        account = payload.get("account_id") or self.account_id
        if account != self.account_id:
            raise ValueError("account mismatch")
        if method == "query_account_infos":
            result = self._query_detail("ACCOUNT")
            return {"ok": True, "accounts": _mapping_rows(result)}
        if method == "query_stock_asset":
            # 官方 get_trade_detail_data 的 datatype 只有 account/position/order/deal，
            # 没有 ASSET；资产取 account 行（含 m_dAvailable/m_dBalance/m_dInstrumentValue）。
            account_rows = _mapping_rows(self._query_detail("ACCOUNT"))
            cash_keys = ("m_dAvailable", "cash", "available_cash", "m_dBalance")
            asset = next(
                (row for row in account_rows if any(key in row for key in cash_keys)),
                None,
            )
            if not asset:
                return {"ok": False, "error": "asset unavailable", "error_code": "not_ready"}
            return {"ok": True, "asset": _asset_payload(asset)}
        if method == "query_stock_positions":
            result = self._query_detail("POSITION")
            rows = _mapping_rows(result)
            return {"ok": True, "positions": [_position_payload(row) for row in rows]}
        if method == "query_stock_orders":
            result = self._query_detail("ORDER")
            rows = _mapping_rows(result)
            return {"ok": True, "orders": [_order_event_payload(row) for row in rows]}
        if method == "query_stock_trades":
            result = self._query_detail("DEAL")
            rows = _mapping_rows(result)
            return {"ok": True, "trades": [_trade_event_payload(row) for row in rows]}
        if method == "order_stock":
            raw_op_type = payload.get("op_type", payload.get("side"))
            try:
                op_type = int(raw_op_type)
            except (TypeError, ValueError):
                op_type = None
            if op_type not in (23, 24):
                raise ValueError(
                    "invalid op_type {!r}: 官方 opType 仅 23(买)/24(卖)，缺失或非法一律 fail-closed".format(
                        raw_op_type
                    )
                )
            passorder = self.qmt_api.get("passorder") if isinstance(self.qmt_api, dict) else None
            if passorder is None:
                passorder = _builtin_function("passorder")
            if passorder is None and self.context is not None:
                candidate = getattr(self.context, "passorder", None)
                if callable(candidate):
                    passorder = candidate
            if passorder is not None:
                # 官方 QMT 策略 API 签名为
                # passorder(opType, orderType, accountID, orderCode, prType, price,
                #           volume, strategyName, quickTrade, userOrderId, ContextInfo)
                # 旧实现漏了 quickTrade，真机会因参数错位/缺参失败；这里补 1=立即下单。
                result = passorder(
                    op_type,
                    payload.get("order_type", 1101),
                    account,
                    payload.get("stock_code"),
                    payload.get("price_type", 11),
                    float(payload.get("price", 0)),
                    int(payload.get("order_volume", payload.get("quantity", 0))),
                    payload.get("strategy_name", "bigqmt"),
                    # 1 仅在最新 bar 触发；2 会在历史 bar 也触发，官方明确要求谨慎使用。
                    int(payload.get("quick_trade", 1)),
                    payload.get("order_remark", payload.get("client_order_id", request_id)),
                    self.context,
                )
            else:
                result = self._trader_call(
                    "order_stock",
                    account,
                    payload.get("stock_code"),
                    payload.get("order_type"),
                    int(payload.get("order_volume", payload.get("quantity", 0))),
                    payload.get("price_type"),
                    float(payload.get("price", 0)),
                    payload.get("strategy_name", "bigqmt"),
                    payload.get("order_remark", payload.get("client_order_id", request_id)),
                )
            response = {
                "ok": True,
                "status": "ACCEPTED",
                "result": _safe_result(result),
                "operation_id": request_id,
            }
            self._save_outcome(request_id, response)
            return response
        if method == "cancel_order_stock":
            cancel = self.qmt_api.get("cancel") if isinstance(self.qmt_api, dict) else None
            if cancel is None:
                cancel = _builtin_function("cancel")
            if cancel is None and self.context is not None:
                candidate = getattr(self.context, "cancel", None)
                if callable(candidate):
                    cancel = candidate
            cancel_order_id = str(payload.get("order_sysid") or payload.get("order_id") or "")
            cancel_account = str(payload.get("account_id") or account)
            cancel_account_type = str(
                payload.get("account_type") or getattr(self, "account_type", None) or "STOCK"
            )
            result = (
                # QMT 策略全局 cancel 的官方签名是
                # ``cancel(orderId, accountId, accountType, ContextInfo)``；
                # 早期实现少传 accountType，真机报
                # ``ArgumentError: Python argument types ... did not match C++ signature``。
                cancel(cancel_order_id, cancel_account, cancel_account_type, self.context)
                if cancel is not None
                else self._trader_call("cancel_order_stock", cancel_account, cancel_order_id)
            )
            response = {
                "ok": True,
                "status": "ACCEPTED",
                "result": _safe_result(result),
                "operation_id": request_id,
            }
            self._save_outcome(request_id, response)
            return response
        if method == "cancel_order_stock_sysid":
            # QMT 内置 Python 没有 cancel_order_stock_sysid；官方只有四参 cancel。
            sysid = payload.get("sysid") or payload.get("order_sysid") or payload.get("order_id")
            forwarded = dict(payload)
            forwarded["order_sysid"] = str(sysid or "")
            return self.dispatch_exec("cancel_order_stock", forwarded, request_id)
        if method == "cancel_order_stock_sysid_legacy":
            result = self._trader_call(
                "cancel_order_stock_sysid", account, payload.get("market"), payload.get("sysid")
            )
            response = {
                "ok": True,
                "status": "ACCEPTED",
                "result": _safe_result(result),
                "operation_id": request_id,
            }
            self._save_outcome(request_id, response)
            return response
        if method == "get_request_outcome":
            outcome_id = payload.get("request_id")
            return {"ok": True, "outcome": self._load_outcome(outcome_id) or {"status": "UNKNOWN"}}
        raise NotImplementedError(method)

    def _pump_cycle(self):
        """执行一轮泵；异常就地消化，绝不逃逸到 QMT 主线程或终止泵线程。"""
        try:
            self.pump_once()
        except Exception as exc:
            self.pump_errors += 1
            now = time.time()
            if now - self._pump_error_log_ts < _PUMP_ERROR_LOG_INTERVAL_S:
                return
            self._pump_error_log_ts = now
            if _is_transient_redis_error(exc):
                _LOGGER.warning(
                    "BigQMT 实时泵 Redis 瞬时错误（累计 %d 次），下一轮重试: %s",
                    self.pump_errors,
                    exc,
                )
            else:
                _LOGGER.exception(
                    "BigQMT 实时泵异常（累计 %d 次），线程继续: %s",
                    self.pump_errors,
                    exc,
                )

    def _pump_loop(self, interval_s):
        """实时泵线程主体：停止事件未置位时按固定间隔持续消费 RPC。"""
        while not self._pump_stop.is_set():
            self._pump_cycle()
            if self._pump_stop.wait(interval_s):
                return

    def start_pump(self, interval_s=None):
        """启动单个 daemon 实时泵线程（幂等）；返回 True 表示本次新建了线程。

        日线策略回放结束后 QMT 不再按 tick 调用 ``handlebar``，若仍只靠回调泵，
        DB8 请求会一直无人消费直到客户端超时。``init``/``configure`` 在 connect
        成功后调用本方法接管实时阶段的 RPC 消费。
        """
        interval = self.pump_interval_s if interval_s is None else float(interval_s)
        with self._pump_lock:
            thread = self._pump_thread
            if thread is not None and thread.is_alive():
                return False
            self._pump_stop.clear()
            thread = threading.Thread(
                target=self._pump_loop,
                args=(interval,),
                name="bigqmt-stream-pump",
                daemon=True,
            )
            try:
                thread.start()
            except Exception:
                _LOGGER.exception("BigQMT 实时泵线程启动失败，RPC 暂时只剩 handlebar 泵")
                return False
            self._pump_thread = thread
            self.pump_interval_s = interval
        _LOGGER.info("BigQMT 实时泵线程已启动（间隔 %.3fs）", interval)
        return True

    def stop(self, timeout_s=1.0):
        """停止实时泵线程（幂等）；QMT 无 stop 钩子时 daemon 线程随进程退出。"""
        with self._pump_lock:
            thread = self._pump_thread
            self._pump_stop.set()
        if thread is None or thread is threading.current_thread():
            return True
        if timeout_s:
            thread.join(timeout_s)
        if thread.is_alive():
            _LOGGER.warning("BigQMT 实时泵线程在 %.1fs 内未退出，等待其自然结束", timeout_s)
            return False
        with self._pump_lock:
            if self._pump_thread is thread:
                self._pump_thread = None
        return True

    def run_forever(self, interval_s=PUMP_INTERVAL_S):
        """前台泵（等价 start_pump 后 join）；``stop()`` 置位停止事件即返回。"""
        if not self.started:
            self.connect()
        self.start_pump(interval_s)
        thread = self._pump_thread
        if thread is not None and thread is not threading.current_thread():
            thread.join()


_BRIDGE = None

_QMT_API_NAMES = (
    "get_trade_detail_data",
    "passorder",
    "cancel",
    "get_full_tick",
    "get_instrument_detail",
    "get_divid_factors",
    "get_dividend_factors",
    "subscribe_quote",
    "subscribe_whole_quote",
    "unsubscribe_quote",
)


def _capture_host_api(frame):
    """从 QMT 策略宿主帧（caller frame）采集系统函数。

    QMT 把 ``passorder``/``get_trade_detail_data`` 注入**策略文件模块**的 globals
    或该模块的 ``__builtins__`` 映射；bridge 作为独立模块执行时两者都看不到。
    ``init``/``configure`` 在宿主帧里被调用，因此从 caller frame 的
    ``f_globals``/``f_builtins`` 采集一次，供后续查询/下单使用。
    """
    if frame is None:
        return {}
    namespaces = [getattr(frame, "f_globals", None), getattr(frame, "f_builtins", None)]
    captured = {}
    for namespace in namespaces:
        if namespace is None:
            continue
        for name in _QMT_API_NAMES:
            if name in captured:
                continue
            if hasattr(namespace, "get"):
                candidate = namespace.get(name)
            else:
                candidate = getattr(namespace, name, None)
            if callable(candidate):
                captured[name] = candidate
    return captured


def _caller_frame():
    try:
        return sys._getframe(2)
    except (AttributeError, ValueError):  # pragma: no cover - 非常规调用栈
        return None


def _capture_qmt_api(host_frame=None):
    """Capture functions injected into the QMT strategy module namespace.

    QMT injects ``passorder``/``get_trade_detail_data`` into the loaded strategy
    file, while the bridge object is otherwise deliberately standalone.  Copy
    only callable references at init time so queries and order calls remain on
    the QMT strategy thread and no later global lookup silently crosses the
    application process boundary.
    """
    captured = _capture_host_api(host_frame)
    for name in _QMT_API_NAMES:
        if name in captured:
            continue
        candidate = _builtin_function(name)
        if callable(candidate):
            captured[name] = candidate
    return captured


def _resolve_account_id(context):
    """Resolve the account injected by a QMT strategy runtime.

    The full terminal does not guarantee one stable attribute spelling across
    broker builds.  Prefer the explicit environment/config value, then inspect
    the strategy globals and finally the ContextInfo object.  An unresolved
    account remains fail-closed in ``connect``.
    """
    configured = _env("BIGQMT_ACCOUNT_ID", "")
    if configured:
        return str(configured)
    for name in ("account", "account_id", "accountID"):
        value = globals().get(name)
        if value:
            return str(value)
    for name in ("account", "account_id", "accountID", "m_strAccountID"):
        try:
            value = getattr(context, name)
        except Exception:
            value = None
        if value:
            return str(value)
    for name in ("get_account", "get_account_id", "getAccountID"):
        try:
            func = getattr(context, name)
        except Exception:
            func = None
        if callable(func):
            try:
                value = func()
            except Exception:
                value = None
            if value:
                return str(value)
    return ""


def configure(context=None, xt_trader=None, config=None):
    global _BRIDGE
    bridge = BigQmtStreamsBridge(context=context, xt_trader=xt_trader, config=config)
    host_api = _capture_host_api(_caller_frame())
    if host_api:
        bridge.qmt_api = dict(host_api, **(bridge.qmt_api or {}))
    bridge.connect()
    # 新桥 connect 成功后再停旧泵并换桥：connect 失败时旧桥仍可继续服务。
    previous = _BRIDGE
    if previous is not None and previous is not bridge:
        previous.stop()
    _BRIDGE = bridge
    # 官方约束：QMT 策略内 Python 不支持多线程；泵由 wrapper 的
    # ContextInfo.schedule_run/run_time 定时器在策略线程执行。
    return bridge


def init(ContextInfo):
    """QMT strategy entry point; only initializes the bridge and does not submit orders."""
    global _BRIDGE
    if _BRIDGE is None:
        _BRIDGE = BigQmtStreamsBridge(
            context=ContextInfo,
            config={
                "account_id": _resolve_account_id(ContextInfo),
                "qmt_api": _capture_qmt_api(_caller_frame()),
            },
        )
        _BRIDGE.connect()
    # 幂等：重复 init 只会复用已在跑的线程，不会起第二个泵。
    # 官方约束：QMT 策略内 Python 不支持多线程；不启动泵线程，
    # 由 wrapper 的 schedule_run/run_time 定时器在策略线程调用 pump_all。
    return True


def stop(ContextInfo=None):
    """停止实时泵线程（幂等）；QMT 无 stop 钩子时 daemon 线程随进程退出。

    部分 QMT 构建会把 ``stop`` 当策略生命周期回调并传 ``ContextInfo``，这里接受
    并忽略该参数，避免真机回调因签名不符抛 TypeError。
    """
    bridge = _BRIDGE
    if bridge is None:
        return True
    return bridge.stop()


def _is_last_bar(context):
    """当前是否最新 bar；历史回放/无 ContextInfo 时不得消费执行域（官方 1.4）。"""
    if context is None:
        return False
    probe = getattr(context, "is_last_bar", None)
    if not callable(probe):
        return True
    try:
        return bool(probe())
    except Exception:
        return False


def pump_all(ContextInfo=None):
    """在 QMT 策略线程泵数据域；仅最新 bar 才消费执行域。"""
    bridge = _BRIDGE
    if bridge is None:
        return 0
    if ContextInfo is not None:
        bridge.context = ContextInfo
    pumped = bridge.pump("data")
    if _is_last_bar(ContextInfo):
        pumped += bridge.pump("exec")
    return pumped


def adjust(ContextInfo):
    return pump_all(ContextInfo)


def handlebar(ContextInfo):
    return adjust(ContextInfo)


def order_callback(ContextInfo, orderInfo):
    if _BRIDGE is not None:
        payload = _order_event_payload(orderInfo)
        if payload is not None:
            _BRIDGE._publish_event("exec", "order", payload)


def deal_callback(ContextInfo, dealInfo):
    if _BRIDGE is not None:
        payload = _trade_event_payload(dealInfo)
        if payload is not None:
            _BRIDGE._publish_event("exec", "trade", payload)


__all__ = [
    "BigQmtStreamsBridge",
    "configure",
    "init",
    "stop",
    "adjust",
    "handlebar",
    "pump_all",
    "order_callback",
    "deal_callback",
]

if __name__ == "__main__":
    raise SystemExit(
        "BigQmtStreamsBridge must be loaded by QMT strategy init(ContextInfo); standalone start is blocked"
    )
