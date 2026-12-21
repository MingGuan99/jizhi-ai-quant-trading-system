"""L1 五档旁路缓存 —— D-2′ L1 半侧 (2026-09-05).

L1 全推不再构建 ``OrderBookDepth10``: NT 1.231 无 5 档簿类型, 旧路径把
5 真档补位成 10+10 个 ``BookOrder`` (构造器还会再补一遍 NULL_ORDER,
桥接层又滤掉 price<=0 的补位档 —— 三重浪费), 实测占每 tick 转换成本
~80% (51.4µs / 64.2µs, docs/audit-archive/batch-20260930/全推行情链路延迟实测报告_20260905.md §S3)。

被关注标的的五档数组改由本进程级缓存承载:
``xtdata_client._convert_and_handle_inner`` 每 tick 覆盖写,
``NautilusBridgeActor._merge_depth_into_wire`` 在 NT book 缓存
(``_depth_cache``, L2/华鑫 book 事件路径) 为空时回退读取本缓存 ——
前端五档显示不降级, Web 聚合器按档数自适应切 "L1 盘口" 直通形态。

骨架镜像 ``quote_extras_cache`` (旁路缓存成熟模式复用, 不重造;
authority_sources 纪律)。容量上限与 ``uds_connector._DEPTH_CACHE_MAX_INSTRUMENTS``
(1024) 对齐: 写侧不过滤 (全推覆盖写自淘汰), 读侧已有 watch 早退。
"""

from __future__ import annotations

import threading
from typing import Any

_DEPTH_CACHE_MAX_INSTRUMENTS = 1024

_cache: dict[str, dict[str, list[float]]] = {}
_lock = threading.Lock()


def set_depth(
    instrument_id: str,
    bid_prices: list[float],
    bid_sizes: list[float],
    ask_prices: list[float],
    ask_sizes: list[float],
) -> None:
    """覆盖写某标的最近一次五档 (price<=0 的空档由提取方过滤, 只进真档)."""
    with _lock:
        # 已存在: 先 pop 再写入 = "最近写"序 (与 quote_extras_cache.set_extras 同口径,
        # R8 C2 2026-09-06 修正: 旧实现原位赋值不提升位置, 全推 2.6 万标的覆盖写
        # 1024 容量时, 被关注标的的条目会在桥接异步读窗口内被冷标的挤出 →
        # get_depth miss → 前端五档回落 1 档兜底)。更新即刷新, 被关注标的每 tick
        # 重写永不淘汰, 冷门标的自然挤出。
        _cache.pop(instrument_id, None)
        _cache[instrument_id] = {
            "bid_prices": list(bid_prices),
            "bid_sizes": list(bid_sizes),
            "ask_prices": list(ask_prices),
            "ask_sizes": list(ask_sizes),
        }
        over = len(_cache) - _DEPTH_CACHE_MAX_INSTRUMENTS
        if over > 0:
            for key in list(_cache.keys())[:over]:
                _cache.pop(key, None)


def get_depth(instrument_id: str) -> dict[str, list[float]] | None:
    """读取某标的最近五档 (返回拷贝, 调用方可任意改写)."""
    with _lock:
        snap = _cache.get(instrument_id)
        if snap is None:
            return None
        return {k: list(v) for k, v in snap.items()}


def clear_all() -> None:
    """清空 (深度模式切换 / 断连升代次路径)."""
    with _lock:
        _cache.clear()


def size() -> int:
    return len(_cache)


def snapshot() -> dict[str, Any]:
    """只读快照 (诊断/测试用)."""
    with _lock:
        return {k: {kk: list(vv) for kk, vv in v.items()} for k, v in _cache.items()}
