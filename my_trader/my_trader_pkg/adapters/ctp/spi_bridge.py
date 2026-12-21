"""SPI 回调 → asyncio loop 跨线程派发(M0,纯函数).

CTP 的 SPI 回调由 openctp Swig 层在底层网络 **C++ 线程** 触发,与 Python
asyncio loop 不在同一线程,直接 await / 操作 NT 对象会崩。本函数逐字复刻华鑫
``adapters/huaxin/order_events.py:279-305`` 的安全派发:

1. loop 不存在 / 未运行 → 直接同步调用(fallback);
2. 当前已在 loop 线程 → 直接同步调用;
3. 否则 ``call_soon_threadsafe`` 投递;
4. loop 已关闭(``RuntimeError``)→ 直接同步调用(避免回报丢失)。

调用前**必须**已把 Swig 字段拷成 dataclass(草案 §4:绝不持有 Swig 指针跨线程)。
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

# 派发方式标签(便于日志 / 单测断言)
DISPATCH_DIRECT_NO_LOOP = "direct-no-loop"
DISPATCH_DIRECT_SAME_THREAD = "direct-same-thread"
DISPATCH_THREADSAFE = "threadsafe"
DISPATCH_DIRECT_LOOP_CLOSED = "direct-loop-closed"


def dispatch_to_loop(loop: Any, callback: Callable[..., Any], *args: Any) -> str:
    """把 ``callback(*args)`` 安全派发到 asyncio ``loop`` 线程执行。

    返回派发方式标签(见模块常量)。``callback`` 应是同步函数(在 loop 线程内执行)。
    """
    if loop is None or not loop.is_running():
        callback(*args)
        return DISPATCH_DIRECT_NO_LOOP

    if hasattr(loop, "_thread_id") and threading.get_ident() == loop._thread_id:
        callback(*args)
        return DISPATCH_DIRECT_SAME_THREAD

    try:
        loop.call_soon_threadsafe(callback, *args)
        return DISPATCH_THREADSAFE
    except RuntimeError:
        # loop 已关闭:fallback 直调,避免回报丢失
        # H-03 修复:记录降级警告,此路径在 C++ 回调线程直调可能操作 NT 非线程安全对象
        logging.getLogger(__name__).warning(
            "dispatch_to_loop: loop 已关闭,fallback 在 C++ 回调线程直调 %s(线程安全风险)",
            getattr(callback, "__name__", callback),
        )
        callback(*args)
        return DISPATCH_DIRECT_LOOP_CLOSED


def snapshot_field(field: Any, names: tuple[str, ...]) -> Any:
    """在 C++ 回调线程内把 Swig 字段需要的成员拷成普通 ``SimpleNamespace``(``None→None``)。

    这是上面 ``dispatch_to_loop`` 模块注释里"调用前必须已把 Swig 字段拷成纯对象"那条
    前置约束的实现:连接期查询/登录/订阅回调经 ``dispatch_to_loop`` **异步**投递到 loop
    线程时,**绝不能**把原始 Swig ``pField/pRspInfo`` 指针带过去 —— C++ 回调返回后该对象
    即被释放/复用,loop 线程再读会读到零值/垃圾(真机 TTS 实测:间歇读成 0/非零垃圾)。

    ``getattr`` 触发 Swig 访问器立即返回 Python 副本(str/int/float),拷进纯对象后跨线程
    安全。生成的 ``SimpleNamespace`` 同名属性,下游 hook 的 ``getattr`` 无需改动。
    Trader SPI(``trader_spi``)与 Md SPI(``md_spi``)的连接期回调共用本函数(唯一权威源)。
    """
    if field is None:
        return None
    return SimpleNamespace(**{n: getattr(field, n, None) for n in names})


__all__ = [
    "DISPATCH_DIRECT_LOOP_CLOSED",
    "DISPATCH_DIRECT_NO_LOOP",
    "DISPATCH_DIRECT_SAME_THREAD",
    "DISPATCH_THREADSAFE",
    "dispatch_to_loop",
    "snapshot_field",
]
