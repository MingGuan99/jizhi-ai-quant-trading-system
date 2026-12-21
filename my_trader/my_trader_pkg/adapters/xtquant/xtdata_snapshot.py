"""xtdata 行情快照 + 合约详情 旁路 —— 给 Web 行情列表用。

设计动机
--------
前端 ``QuotesView`` 同花顺式行情列表需要一次性显示 167+ 只股票的实时
``last_price/pre_close/volume/turnover/high/low``, 以及静态的 ``total_share/
float_share/industry``. 现有链路是 WS 推送 + Engine watch-list (上限 100 只),
不适合"全市场列表"场景.

xtdata 自身提供:
  - ``get_full_tick(codes)``: 即时快照 (无需订阅, 调用即得最新一帧)
  - ``get_instrument_detail(code)``: 合约详情, 含总股本/流通股本/上下市日期

本模块封装上述两个 API 给 ``web_monitor/routers/extras.py`` 的两个端点用:
  - ``/api/quotes/snapshot``
  - ``/api/instruments/enrich``

复用 ``xtdata_history._ensure_connected`` 的 lazy connect 状态, 保证 Web 进程
内 xtdata 只 connect 一次.

风险点
------
- ``get_instrument_detail`` 是逐个标的调用, 没有批量 API. 调 N 次会阻塞 ~N*5ms.
  调用方应限制单次 batch 大小 (实际通过 extras.py 的 _MAX_SNAPSHOT_BATCH).
  快照的涨跌停回填走 ``_LIMIT_CACHE``: 同一标的同一交易日只取一次详情.
- ``get_full_tick`` 支持批量, 内部一次 RPC 拿全, 几十毫秒级.
- 失败一律返回空 dict, 不抛异常 - 调用方维持降级语义.
"""

from __future__ import annotations

import logging
import threading
import time
from datetime import date
from typing import Any

from my_trader_pkg.adapters.common.safe_parse import safe_float as _sp_float, safe_int as _sp_int
from my_trader_pkg.common.tz_utils import tick_beijing_day

from . import xtdata_available
from .xtdata_history import _ensure_connected

logger = logging.getLogger(__name__)

# XA-G6-01: 快照 RPC 有界等待上限(与 instrument_provider._DETAIL_RPC_TIMEOUT_S 同量级,
# 测试可 monkeypatch 调小)。
_SNAPSHOT_RPC_TIMEOUT_S = 5.0

# 涨跌停回填缓存（2026-12-04）：``get_full_tick`` 的 tick 不带涨跌停，回填只能逐只调
# ``get_instrument_detail``（无批量接口，经有界闸约 3.5ms/只，整池 347 只约 1.2 秒，
# 而 ``get_full_tick`` 本身只要几十毫秒）。股票池页面每 3 秒刷新可见行、每 60 秒整池
# 再取一次，涨跌停价当日不变，重复逐只取是纯浪费，还会挤占详情调用的全局有界闸。
#
# 条目按「标的」存放，带着取数时那一帧 tick 的北京交易日与昨收；读取时两者都对得上才算
# 命中。涨跌停价由昨收决定，绑定昨收可以挡住两种陈旧值：
#   - 跨日：新交易日的 tick 交易日变了，旧条目自动失效并被新值覆盖（不随天数增长）；
#   - 终端隔夜未刷新：详情还是上一交易日的值时，它的昨收与当日 tick 对不上，不写入缓存。
# 只缓存涨停、跌停都大于 0 的结果；取不到、超时或无法核对昨收的一律不缓存，下次照常再取。
# 交易日只认 tick 的 epoch 毫秒 ``time``；只有宿主时区 ``timetag`` 的 tick 不走缓存。
# 条目另有 30 分钟有效期：终端详情隔夜未刷新且两日恰好平收、同日涨跌幅档位又变了
# （戴帽/摘帽）时，陈旧值最多存活一个有效期，之后重取自愈；整池每半小时多取一轮详情，
# 相对 60 秒一轮的轮询可以忽略。
_LIMIT_CACHE_MAX = 8192  # 全市场约 5300 只，留出余量
_LIMIT_CACHE_TTL_S = 1800.0
# 昨收比对容差取最小报价单位 0.001 的一半：两侧经 float32 中转产生的尾差不影响命中，
# 真实的一档价差仍判为不一致
_PRE_CLOSE_EPS = 5e-4
# 值 = (北京交易日, 昨收, 涨停价, 跌停价, 写入时的单调时钟秒)
_LIMIT_CACHE: dict[str, tuple[date, float, float, float, float]] = {}
_LIMIT_CACHE_LOCK = threading.Lock()
# 回填单飞：同一时刻只让一个线程逐只取详情，其余线程等它取完直接读缓存，避免并发请求
# 对同一批标的重复穿透。等待有上限，等不到就本轮不回填（涨跌停留空，与详情超时同口径），
# 不把请求线程无限期压在锁上。
_LIMIT_FILL_LOCK = threading.Lock()
_LIMIT_FILL_WAIT_S = 5.0
# 等锁超时说明回填排队过长（多客户端同时取整池或详情调用持续超时），按分钟限流记 info
_FILL_WAIT_LOG_INTERVAL_S = 60.0
_fill_wait_log_next = 0.0


def _safe_float(v: Any, default: float = 0.0) -> float:
    """数值兜底：委托 ``adapters.common.safe_parse.safe_float``（唯一权威）。

    口径：不拒 bool、透传负数、NaN/Inf 拒为 ``default``（与历史实现逐字节等价）。
    """
    return _sp_float(v, default, reject_bool=False)


def _safe_int(v: Any, default: int = 0) -> int:
    """数值兜底：委托 ``adapters.common.safe_parse.safe_int``（唯一权威）。

    口径：拒 bool（``int(True)==1`` 污染 time 字段）、透传负数、捕获
    ``OverflowError``（``int(float("inf"))`` 沿 _convert_tick_to_quote 逃逸会
    让 get_quote_snapshots 整批 500）。
    """
    return _sp_int(v, default)


def _convert_tick_to_quote(instrument_id: str, tick: object) -> dict[str, Any] | None:
    """xtdata get_full_tick 单条 → 前端 QuoteData dict.

    xtdata tick 关键字段:
      lastPrice / lastClose / open / high / low / volume / amount / time
      bidPrice[0..4], bidVol[0..4], askPrice[0..4], askVol[0..4]
      (兼容旧版 flat key: 'bidPrice[0]')

    返回 None 表示 tick 数据无效 (无 lastPrice 或全 0).
    """
    if not isinstance(tick, dict):
        return None

    last_price = _safe_float(tick.get("lastPrice"))
    # lastClose 在 xtdata 里是前收盘价 (T-1 收盘)
    pre_close = _safe_float(tick.get("lastClose"))
    open_px = _safe_float(tick.get("open"))
    high = _safe_float(tick.get("high"))
    low = _safe_float(tick.get("low"))
    volume = _safe_float(tick.get("volume"))
    turnover = _safe_float(tick.get("amount"))  # xtdata 用 'amount' 表示成交额
    # XA-G6-02 (适配层审计 20260915): 时间解析收敛唯一权威
    # xtdata_converter._parse_xt_tick_time_ns —— 本地内联 `ms*1e6` 缺未来时间
    # 拒收(BUG-XTD-106 同根: 未来/巨大 time 直接放大 10^6 透传, 前端更新时间
    # 列错乱), 权威实现带 >24h 未来拒收守卫。
    from .xtdata_converter import _parse_xt_tick_time_ns

    timestamp_ns = _parse_xt_tick_time_ns(tick) if isinstance(tick, dict) else 0

    # BUG-D10 修复: 按数据结构形式（而非值）判断取值方式，与 xtdata_converter._first_level_prices 对齐
    # 当 list 首元素确实为 0（如跌停时买一为空），不应回退到 flat key 的旧值
    bid_price_raw = tick.get("bidPrice")
    if isinstance(bid_price_raw, (list, tuple)):
        bid_price = (
            _safe_float(bid_price_raw[0]) if bid_price_raw else _safe_float(tick.get("bidPrice[0]"))
        )
    else:
        bid_price = _safe_float(tick.get("bidPrice[0]"))
    ask_price_raw = tick.get("askPrice")
    if isinstance(ask_price_raw, (list, tuple)):
        ask_price = (
            _safe_float(ask_price_raw[0]) if ask_price_raw else _safe_float(tick.get("askPrice[0]"))
        )
    else:
        ask_price = _safe_float(tick.get("askPrice[0]"))
    bid_size_raw = tick.get("bidVol")
    if isinstance(bid_size_raw, (list, tuple)):
        bid_size = (
            _safe_float(bid_size_raw[0]) if bid_size_raw else _safe_float(tick.get("bidVol[0]"))
        )
    else:
        bid_size = _safe_float(tick.get("bidVol[0]"))
    ask_size_raw = tick.get("askVol")
    if isinstance(ask_size_raw, (list, tuple)):
        ask_size = (
            _safe_float(ask_size_raw[0]) if ask_size_raw else _safe_float(tick.get("askVol[0]"))
        )
    else:
        ask_size = _safe_float(tick.get("askVol[0]"))

    # last_price <= 0 视为停牌或脏数据
    if last_price <= 0:
        return None

    from my_trader_pkg.adapters.common.exchange_resolver import ExchangeResolver

    ident = ExchangeResolver.try_from_instrument_id(instrument_id)
    exchange = ident.suffix if ident is not None else ""

    # D-9: tick 本身常无涨跌停；由 get_quote_snapshots 用 get_instrument_detail 回填。
    # 此处保留 0 占位，避免单测 _convert_tick_to_quote 强依赖详情 RPC。
    upper_limit = _safe_float(tick.get("upStopPrice") or tick.get("UpStopPrice") or 0.0)
    lower_limit = _safe_float(tick.get("downStopPrice") or tick.get("DownStopPrice") or 0.0)

    return {
        "instrument_id": instrument_id,
        "exchange": exchange,
        "bid_price": bid_price if bid_price > 0 else None,
        "ask_price": ask_price if ask_price > 0 else None,
        "bid_size": bid_size,
        "ask_size": ask_size,
        "last_price": last_price,
        "volume": volume,
        "turnover": turnover,
        "open": open_px if open_px > 0 else None,
        "high": high if high > 0 else None,
        "low": low if low > 0 else None,
        "pre_close": pre_close if pre_close > 0 else None,
        "upper_limit": upper_limit if upper_limit > 0 else None,
        "lower_limit": lower_limit if lower_limit > 0 else None,
        "num_trades": _safe_int(tick.get("transactionNum"), 0),
        "timestamp_ns": timestamp_ns,  # pragma: no mutate
    }


def get_quote_snapshots(codes: list[str]) -> dict[str, dict[str, Any]]:
    """批量拉取行情快照. xtdata 一次 RPC 返回所有标的最新一帧.

    交易时段返回实时盘中数据; 非交易时段返回当日最后一帧 (即"最新收盘行情").

    Args:
        codes: 标的代码列表, 如 ``["600000.SH", "000001.SZ"]``

    Returns:
        ``{instrument_id: quote_dict}``. 取不到或失败时该标的不出现在返回中.
        quote_dict 字段与前端 ``QuoteData`` 对齐.
    """
    if not codes:
        return {}
    if not xtdata_available():
        return {}
    if not _ensure_connected():
        return {}

    try:
        from xtquant import xtdata
    except ImportError:
        return {}

    # XA-G6-01 (适配层审计 20260915): get_full_tick 裸同步 RPC 在 SDK 半死态无限
    # 挂起(BUG-XTD-304 族第四漏点; try/except 只能捕异常捕不了挂起) —— Web 快照
    # 长轮询每轮吃一个线程直至耗尽默认线程池, 监控面在事故窗口整体失明。复用
    # instrument_provider._get_full_tick_bounded 有界 helper(下单热路径
    # _provide_rich_quote 同款, XTAUD-D-03), 超时按缺失降级返回空 dict。
    from my_trader_pkg.market.instrument_provider import (
        _DETAIL_RPC_TIMEOUT,
        _get_full_tick_bounded,
    )

    try:
        raw = _get_full_tick_bounded(xtdata, list(codes), timeout_s=_SNAPSHOT_RPC_TIMEOUT_S)
    except Exception as e:
        logger.warning(f"[xtdata-snapshot] get_full_tick({len(codes)} codes) 失败: {e}")
        return {}
    if raw is _DETAIL_RPC_TIMEOUT:
        logger.warning(
            f"[xtdata-snapshot] get_full_tick({len(codes)} codes) 超时(>{_SNAPSHOT_RPC_TIMEOUT_S}s, SDK 疑半死), 本轮降级返回空"
        )
        return {}

    if not isinstance(raw, dict):
        return {}

    out: dict[str, dict[str, Any]] = {}
    # 缺涨跌停的标的 → 该帧 tick 的 (北京交易日, 昨收)；无法判定时为 None（不走缓存）
    missing_limits: dict[str, tuple[date, float] | None] = {}
    for code, tick in raw.items():
        quote = _convert_tick_to_quote(str(code), tick)
        if quote is None:
            continue
        out[str(code)] = quote
        if not quote.get("upper_limit") or not quote.get("lower_limit"):
            missing_limits[str(code)] = _limit_cache_stamp(tick, quote)

    # D-9 (audit 2026-07-24): 用 get_instrument_detail 回填涨跌停，前端列不再恒「—」
    if missing_limits:
        _backfill_limits(out, missing_limits)
    return out


def _limit_cache_stamp(tick: Any, quote: dict[str, Any]) -> tuple[date, float] | None:
    """该帧 tick 的 (北京交易日, 昨收)；任一不可得返回 None，表示这只不读写缓存。

    交易日只认 epoch 毫秒 ``time``：``tick_beijing_day`` 在缺 ``time`` 时会退回按宿主时区
    格式化的 ``timetag``，美东主机上北京 D 日下午与 D+1 日上午同为 D，不能当缓存键。
    """
    pre_close = quote.get("pre_close")
    if not pre_close or not isinstance(tick, dict) or tick.get("time") is None:
        return None
    day = tick_beijing_day(tick)
    if day is None:
        return None
    return day, float(pre_close)


def _same_pre_close(a: Any, b: float) -> bool:
    return isinstance(a, (int, float)) and abs(float(a) - b) < _PRE_CLOSE_EPS


def _apply_limits(quote: dict[str, Any], upper: Any, lower: Any) -> None:
    """只补缺失的一侧；tick 自带的涨跌停优先保留。"""
    if not quote.get("upper_limit") and upper:
        quote["upper_limit"] = upper
    if not quote.get("lower_limit") and lower:
        quote["lower_limit"] = lower


def _apply_cached_limits(
    out: dict[str, dict[str, Any]], stamps: dict[str, tuple[date, float] | None]
) -> list[str]:
    """用缓存回填，返回仍需取详情的标的。"""
    pending: list[str] = []
    now = time.monotonic()
    with _LIMIT_CACHE_LOCK:
        for code, stamp in stamps.items():
            cached = _LIMIT_CACHE.get(code) if stamp is not None else None
            if (
                cached is not None
                and stamp is not None
                and cached[0] == stamp[0]
                and _same_pre_close(cached[1], stamp[1])
                and now - cached[4] < _LIMIT_CACHE_TTL_S
            ):
                _apply_limits(out[code], cached[2], cached[3])
            else:
                pending.append(code)
    return pending


def _store_limits(code: str, stamp: tuple[date, float], upper: float, lower: float) -> None:
    with _LIMIT_CACHE_LOCK:
        # 先删再放：同一标的换日后的新条目排到末尾，淘汰时最久未更新的在最前
        _LIMIT_CACHE.pop(code, None)
        while len(_LIMIT_CACHE) >= _LIMIT_CACHE_MAX:
            del _LIMIT_CACHE[next(iter(_LIMIT_CACHE))]
        _LIMIT_CACHE[code] = (stamp[0], stamp[1], upper, lower, time.monotonic())


def _backfill_limits(
    out: dict[str, dict[str, Any]], stamps: dict[str, tuple[date, float] | None]
) -> None:
    """回填缺失的涨跌停：先读缓存，未命中的在单飞锁内逐只取详情并写回缓存。"""
    global _fill_wait_log_next
    pending = _apply_cached_limits(out, stamps)
    if not pending:
        return
    if not _LIMIT_FILL_LOCK.acquire(timeout=_LIMIT_FILL_WAIT_S):
        now = time.monotonic()
        if now >= _fill_wait_log_next:
            _fill_wait_log_next = now + _FILL_WAIT_LOG_INTERVAL_S
            logger.info(
                "[xtdata-snapshot] 等待涨跌停回填超过 %.1fs, 本轮 %d 只不回填涨跌停（%.0fs 内不再重复提示）",
                _LIMIT_FILL_WAIT_S,
                len(pending),
                _FILL_WAIT_LOG_INTERVAL_S,
            )
        return
    try:
        # 等锁期间别的线程可能已经把这批取回来了，再读一次缓存
        pending = _apply_cached_limits(out, stamps)
        if not pending:
            return
        try:
            details = get_instrument_details(pending, include_pre_close=True)
        except Exception as e:
            logger.debug("[xtdata-snapshot] get_instrument_details 回填涨跌停失败: %s", e)
            details = {}
        for code, detail in details.items():
            q = out.get(code)
            if q is None:
                continue
            upper = detail.get("upper_limit")
            lower = detail.get("lower_limit")
            _apply_limits(q, upper, lower)
            stamp = stamps.get(code)
            if (
                stamp is not None
                and upper
                and lower
                and _same_pre_close(detail.get("pre_close"), stamp[1])
            ):
                _store_limits(code, stamp, upper, lower)
    finally:
        _LIMIT_FILL_LOCK.release()


def _reset_limit_cache_for_tests() -> None:
    """清空涨跌停回填缓存（仅测试用，防用例间互相污染）。"""
    with _LIMIT_CACHE_LOCK:
        _LIMIT_CACHE.clear()


def _convert_detail(instrument_id: str, detail: object) -> dict[str, Any]:
    """xtdata get_instrument_detail 单条 → 简化的合约字典.

    xtdata 字段名 (各版本可能略有差异, 这里给多个候选 key):
      - 总股本: TotalVolume / total_volume / TotalShares
      - 流通股本: FloatVolume / float_volume / FloatShares
      - 上下涨跌停: UpStopPrice / DownStopPrice (盘中刷新)
      - PriceTick: 最小价格变动
      - InstrumentName: 中文名
    """
    if not isinstance(detail, dict):
        return {}

    def _pick(*keys: str) -> Any:
        for k in keys:
            if k in detail:
                return detail[k]
        return None

    total_share = _safe_float(_pick("TotalVolume", "total_volume", "TotalShares", "totalShares"))
    float_share = _safe_float(_pick("FloatVolume", "float_volume", "FloatShares", "floatShares"))
    upper_limit = _safe_float(_pick("UpStopPrice", "upStopPrice", "upperLimit"))
    lower_limit = _safe_float(_pick("DownStopPrice", "downStopPrice", "lowerLimit"))
    price_tick = _safe_float(_pick("PriceTick", "priceTick"))
    name = str(_pick("InstrumentName", "name") or "").strip()

    return {
        "instrument_id": instrument_id,
        "name": name,
        "total_share": total_share,
        "float_share": float_share,
        "upper_limit": upper_limit if upper_limit > 0 else None,
        "lower_limit": lower_limit if lower_limit > 0 else None,
        "tick_size": price_tick if price_tick > 0 else None,
    }


def get_instrument_details(
    codes: list[str], *, include_pre_close: bool = False
) -> dict[str, dict[str, Any]]:
    """批量拉取合约详情. 逐个调 ``get_instrument_detail`` (xtdata 无批量 API).

    用于给 ``InstrumentBasic`` 补 ``total_share/float_share/name``,
    让前端"总市值/流通市值"列不再一直显示 "—".

    Args:
        codes: 标的代码列表
        include_pre_close: 额外带出详情里的昨收 ``pre_close``（无效为 None）。只给快照的
            涨跌停回填核对用；默认不带，对外返回结构不变。

    Returns:
        ``{instrument_id: detail_dict}``. 取不到的标的不出现.
    """
    if not codes:
        return {}
    if not xtdata_available():
        return {}
    if not _ensure_connected():
        return {}

    try:
        from xtquant import xtdata
    except ImportError:
        return {}

    # BUG-XTD-304（XTD 一轮）: 此前逐标裸调同步 RPC —— F4/E2-402 有界修复
    # （instrument_provider._get_instrument_detail_bounded）未覆盖的第三调用点，
    # SDK 半死时挂死请求线程（消费方含对账与前端快照回填）。复用有界 helper，
    # 超时哨兵按取不到处理（对齐 universes_xt E2-402R 先例）。
    from my_trader_pkg.market.instrument_provider import (
        _DETAIL_RPC_TIMEOUT,
        _get_instrument_detail_bounded,
    )

    out: dict[str, dict[str, Any]] = {}
    for code in codes:
        try:
            detail = _get_instrument_detail_bounded(xtdata, str(code))
        except Exception as e:
            logger.debug(f"[xtdata-snapshot] get_instrument_detail({code}) 失败: {e}")
            continue  # pragma: no mutate
        if detail is _DETAIL_RPC_TIMEOUT:
            logger.debug(f"[xtdata-snapshot] get_instrument_detail({code}) 超时, 跳过")
            continue  # pragma: no mutate
        if not isinstance(detail, dict):
            continue  # pragma: no mutate
        converted = _convert_detail(str(code), detail)
        if include_pre_close:
            pre_close = _safe_float(detail.get("PreClose"))
            converted["pre_close"] = pre_close if pre_close > 0 else None
        out[str(code)] = converted
    return out


__all__ = ["get_instrument_details", "get_quote_snapshots"]
