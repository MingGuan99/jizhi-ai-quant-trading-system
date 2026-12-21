"""行情"扩展字段"进程级缓存 —— 真 last/turnover/open/high/low 等透传通道.

设计动机
--------
NT ``QuoteTick`` 字段集很窄（只 ``bid/ask`` 价量 + ``ts_event``），但行情源
（xtdata / 华鑫 L1/L2）的 tick 里有更多前端需要的字段：
- ``last_price``：**真**最新成交价（不是 mid 拟合）
- ``volume`` / ``turnover``：累计成交量 / 成交额
- ``open`` / ``high`` / ``low`` / ``pre_close``：当日开/高/低/昨收
- ``upper_limit`` / ``lower_limit``：涨跌停（券种相关）

``QuoteTick`` 装不下这些. 当前 ``nt_quote_tick_to_wire`` 兜底用
``bid_price if bid_price > 0 else ask_price`` 拟合 last，明显不准.

模式 = ``OrderBookDepth`` 已有的"旁路缓存"：
1. **行情适配器**（``xtdata_client._convert_and_handle`` 等）收到 tick 后
   把额外字段写入本模块；
2. **NautilusBridgeActor._on_quote** 在 wire 走完 ``nt_quote_tick_to_wire``
   后调 ``get_extras(inst)`` 合并；
3. 进程级共享 dict + 单把 ``Lock``（CPython GIL 下 dict get/set 已原子，
   Lock 只用来保证插入顺序裁剪期间的可见性）.

容量
----
默认 26000 标的，FIFO 淘汰（dict 插入顺序，``next(iter)`` 拿最旧 key）.
R3-D5: A 股全推（``XTQUANT_WHOLE_MARKET=1``/``subscribe_whole_quote``）单批可含
SH+SZ+BJ 全部 ~5400+ 标的，而全推 2.6 万标的场景（``R3-D5`` 26k 专项）覆盖
A 股 + 基金/债券/可转债等全部上市券种。容量必须 ≥ 全推基数，否则同批先写标的
在批内即被循环淘汰 → ``_on_quote`` extras 恒 miss → 前端 ``last_price`` 系统性
回落 bid 拟合（正是本缓存要消灭的不准值）。26000 = 全推 2.6 万基数 + 余量，
每标的 extras 为 ~10 个标量的 dict，内存量级 ~几十 MB，可控。

不变式
------
- ``set_extras`` **接管** ``extras`` 的引用（D-7 起契约变更：写入即所有权
  移交，模块内不再 ``dict(extras)`` 拷贝）；调用方移交后不得再修改该 dict.
  生产唯一调用点 ``xtdata_client._convert_and_handle`` 每 tick 传入
  ``xtdata_tick_to_extras`` 新建的 dict 且写后不再使用 —— 契约成立.
- ``get_extras`` 返回新的 dict 拷贝，调用方可任意修改不影响缓存.
- 缓存内容是**最近一次** tick 的快照；不做时间衰减.
- 淘汰策略（D-7 惰性 LRU）：以**写序号表**近似 LRU，只在条目数超过
  ``_MAX_INSTRUMENTS × 1.05``（27300）时按写序号一次性批量裁剪回 26000 ——
  26000 ≥ 全推基数，稳态永不触发裁剪，per-tick 写路径从
  「pop + 拷贝 + 重插 + len 判断」收敛为「原地替换 + 序号登记」.
"""

from __future__ import annotations

import threading
from typing import Any

_MAX_INSTRUMENTS: int = 26000  # R3-D5 26k 专项: ≥ 全推 2.6 万标的基数 + 余量
_EVICT_HYSTERESIS: float = 1.05  # D-7: 惰性裁剪迟滞系数 (超过 27300 才裁回 26000)

_cache: dict[str, dict[str, Any]] = {}
_write_seq: dict[str, int] = {}  # D-7: instrument_id → 最近写序号 (近似 LRU)
_write_seq_counter: int = 0
_lock = threading.Lock()


def _evict_oldest_by_seq(target: int) -> None:
    """按写序号从旧到新裁剪到 ``target`` 个（调用方必须已持锁）.

    稳态不触发（容量 ≥ 全推基数）；只在超过迟滞上限或测试改容量时走此
    路径，O(n log n) 一次性批量裁剪，摊还到极少数写入上.
    """
    if len(_cache) <= target:
        return
    excess = len(_cache) - target
    for key, _seq in sorted(_write_seq.items(), key=lambda kv: kv[1]):
        if excess <= 0:
            break
        _cache.pop(key, None)
        del _write_seq[key]
        excess -= 1


def set_extras(instrument_id: str, extras: dict[str, Any]) -> None:
    """写入或更新某标的的扩展字段快照.

    Parameters
    ----------
    instrument_id : str
        NT iid 标准格式，如 ``"600000.SH"``（方案 A 交易所 venue）。
    extras : dict[str, Any]
        关心的字段集. 推荐 keys: ``last_price``, ``volume``, ``turnover``,
        ``open``, ``high``, ``low``, ``pre_close``, ``upper_limit``,
        ``lower_limit``, ``num_trades``, ``timestamp_ns``.
        其它 key 也允许，按需透传.

    Notes
    -----
    D-7 起本函数**接管** ``extras`` 引用（零拷贝）。调用方移交后不得再修改
    该 dict；需要保留可变副本的调用方请自行拷贝后传入拷贝.
    """
    global _write_seq_counter
    if not instrument_id or not isinstance(extras, dict):
        return
    with _lock:
        # D-7: 原地替换 + 写序号登记（近似 LRU），取代原「pop + dict(extras)
        # 拷贝 + 重插」三步 —— 每 tick 省 ~250-300ns；超迟滞上限才批量裁剪.
        _write_seq_counter += 1
        _cache[instrument_id] = extras
        _write_seq[instrument_id] = _write_seq_counter
        if len(_cache) > int(_MAX_INSTRUMENTS * _EVICT_HYSTERESIS):
            _evict_oldest_by_seq(_MAX_INSTRUMENTS)


def get_extras(instrument_id: str) -> dict[str, Any] | None:
    """读取某标的最近一次扩展字段快照. 不存在返回 ``None``.

    返回值是新拷贝，调用方修改不影响缓存.
    """
    if not instrument_id:
        return None
    with _lock:
        snap = _cache.get(instrument_id)
        if snap is None:
            return None
        return dict(snap)


def has_extras(instrument_id: str) -> bool:
    with _lock:
        return instrument_id in _cache


def clear_for_test() -> None:
    """仅供测试：清空全部缓存."""
    global _write_seq_counter
    with _lock:
        _cache.clear()
        _write_seq.clear()
        _write_seq_counter = 0


def size_for_test() -> int:
    with _lock:
        return len(_cache)


def set_capacity_for_test(n: int) -> int:
    """仅供测试：临时调整容量上限，返回旧值."""
    global _MAX_INSTRUMENTS
    with _lock:
        old = _MAX_INSTRUMENTS
        _MAX_INSTRUMENTS = max(1, int(n))
        # 测试改容量立即裁剪到位（不走迟滞，保证确定性）
        _evict_oldest_by_seq(_MAX_INSTRUMENTS)
        return old


__all__ = [
    "clear_for_test",
    "get_extras",
    "has_extras",
    "set_capacity_for_test",
    "set_extras",
    "size_for_test",
]
