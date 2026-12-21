"""intel 只读研究工具的同步阻塞取数卸载设施 (2026-10-15).

**范围**: 只服务 ``ai_tools/tools/intel_research.py`` 与
``ai_tools/tools/intel_release_tools.py`` 的 6 个只读 handler —— 把
akshare 的同步阻塞取数移出事件循环, 并给出容量/等待/取消/收尾四个边界。它不是通用
卸载框架: 其他工具若需同类能力, 应先按 ``.trae/rules/authority_sources.md`` 登记权威
行再复用本模块, 禁止另起第二份同语义实现。

**契约正文** (逐条边界、``status`` 语义、计数口径与全部残余限制) 见
``my_trader/docs/intel_research阻塞取数卸载_执行生命周期_20261015.md``。

**一句话边界**: 停止等待 ≠ 工作已回收 —— 底层同步调用无法终止, 容量只由底层 future
完成回调归还 (调用者超时/取消都不提前释放), 池是进程级单例且与 ``loop`` 默认执行器 /
``common.cpu_executor`` 隔离。
"""

from __future__ import annotations

import asyncio
import atexit
import contextlib
import contextvars
import logging
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future as _CFuture
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from my_trader_pkg.env_utils import env_float, env_int

logger = logging.getLogger("hx.ai_tools.intel_research")

# ── 阻塞取数卸载 (2026-10-15): 专用有界线程池 + 容量/等待/取消/收尾契约 ──
# 契约正文 (逐条边界、计数口径、全部残余限制) 见
# docs/intel_research阻塞取数卸载_执行生命周期_20261015.md。

_FETCH_WAIT_TIMEOUT_ENV = "MT_INTEL_FETCH_WAIT_TIMEOUT"
_FETCH_WAIT_TIMEOUT_DEFAULT = 20.0
_FETCH_CAPACITY_ENV = "MT_INTEL_FETCH_CAPACITY"
_FETCH_CAPACITY_DEFAULT = 8
_FETCH_MAX_WORKERS = 4
_FETCH_THREAD_PREFIX = "hx-intel-fetch"

_state_lock = threading.Lock()
_executor: ThreadPoolExecutor | None = None
_workers = 0
_inflight = 0
_inflight_peak = 0
#: 台账计数 (口径见文档 §3): settled 含被取消/从未执行者; deferred_cancelled 含两类取消。
_stats: dict[str, int] = dict.fromkeys(
    (
        "executors_created",
        "submitted",
        "settled",
        "deferred_timeout",
        "deferred_cancelled",
        "rejected_overload",
        "rejected_shutdown",
        "closed",
    ),
    0,
)

#: 延迟结论文案 (状态 → 模板): 措辞不得把「停止等待」写成「工作已回收」。
_DEFERRED_MSG = {
    "overloaded": "intel_fetch_overloaded: {tool} 取数并发已达容量上限{load}, 未提交底层取数",
    "shutdown": "intel_fetch_shutdown: {tool} 取数执行器已收尾, 未提交底层取数",
    "queued_cancelled": (
        "intel_fetch_queued_cancelled: {tool} 排队中的取数在收尾时被取消 (未执行)"
    ),
    "timeout_started": (
        "intel_fetch_timeout: {tool} 取数等待超时 ({elapsed:.2f}s), "
        "底层同步调用仍在后台执行且无法取消 (仅停止等待, 未回收工作)"
    ),
    "timeout_queued": "intel_fetch_timeout: {tool} 取数等待超时 ({elapsed:.2f}s), 排队中已取消",
}


def _fetch_limits() -> tuple[float, int]:
    """(等待窗口秒, 在飞容量) —— 经 ``env_utils`` 读非 schema 键并钳 [0.01,600] / [1,64]."""
    wait = min(max(env_float(_FETCH_WAIT_TIMEOUT_ENV, _FETCH_WAIT_TIMEOUT_DEFAULT), 0.01), 600.0)
    cap = min(max(env_int(_FETCH_CAPACITY_ENV, _FETCH_CAPACITY_DEFAULT), 1), 64)
    return wait, cap


class IntelFetchDeferred(RuntimeError):
    """取数**未被等到结果** (语义、``started`` 与 ``status`` 口径见文档 §3).

    调用者**自身取消**不构造本异常 (``CancelledError`` 原样传播); 本类是 ``Exception``
    子类, 各 handler 既有 ``except Exception`` 降级分支逐字生效。
    """

    def __init__(
        self, status: str, *, tool: str, started: bool, elapsed_s: float, load: str = ""
    ) -> None:
        self.status, self.tool, self.started, self.elapsed_s = status, tool, started, elapsed_s
        key = f"timeout_{'started' if started else 'queued'}" if status == "timeout" else status
        super().__init__(_DEFERRED_MSG[key].format(tool=tool, elapsed=elapsed_s, load=load))


def _get_fetch_executor() -> ThreadPoolExecutor | None:
    """惰性建**进程级单例**取数池 (已显式收尾则返回 None, 不重建)."""
    global _executor, _workers
    with _state_lock:
        if _executor is not None:
            return _executor
        if _stats["closed"]:
            return None
        _workers = max(1, min(_FETCH_MAX_WORKERS, _fetch_limits()[1]))
        _executor = ThreadPoolExecutor(
            max_workers=_workers, thread_name_prefix=_FETCH_THREAD_PREFIX
        )
        _stats["executors_created"] += 1
        return _executor


def shutdown_intel_fetch_executor(wait: bool = False) -> None:
    """收尾: 不再接受新取数 + 取消池内未开始的工作; **在执行的同步调用无法终止**.

    ``wait=True`` 阻塞到在飞工作结束 (退出路径只用 ``wait=False``); 之后不重建执行器
    (新请求按 ``shutdown`` 拒绝)。atexit 时序限制见文件末注释。
    """
    global _executor
    with _state_lock:
        ex = _executor
        _executor = None
        _stats["closed"] = 1
    if ex is None:
        return
    try:
        ex.shutdown(wait=wait, cancel_futures=True)
    except Exception:
        # 退出阶段 logger 的 stream 可能已关闭: 只尝试留痕, 不阻断退出 (非静默吞)。
        with contextlib.suppress(Exception):
            logger.debug("intel 取数执行器收尾失败", exc_info=True)
    else:
        with contextlib.suppress(ValueError, OSError):
            logger.info("intel 取数执行器已收尾 (wait=%s)", wait)


async def _await_intel_fetch(fn: Callable[..., Any], *args: Any, tool: str) -> Any:
    """在专用有界线程池执行同步阻塞取数, 只在调用者侧限时等待.

    边界: ① ``fn`` (含懒 import 冷成本) 全在工作线程, 限不独占 GIL 的阻塞; ② 超过等待
    窗口抛 ``timeout``; ③ 停止等待 ≠ 回收工作; ④ 容量只由底层 future 完成回调归还
    (超时/取消不提前释放), 满即 fail-fast; ⑤ 底层异常经 ``cfut.result()`` 原样抛出,
    调用者取消原样传播; ⑥ 计数见 :func:`_intel_fetch_stats`。
    """
    global _inflight, _inflight_peak
    wait_timeout, capacity = _fetch_limits()
    with _state_lock:
        admitted = _inflight < capacity
        if admitted:
            _inflight += 1
            _inflight_peak = max(_inflight_peak, _inflight)
        else:
            _stats["rejected_overload"] += 1
        inflight = _inflight
    if not admitted:
        logger.warning(
            "intel 取数容量已满, fail-fast 拒绝: tool=%s inflight=%d/%d", tool, inflight, capacity
        )
        raise IntelFetchDeferred(
            "overloaded",
            tool=tool,
            started=False,
            elapsed_s=0.0,
            load=f" (inflight={inflight}/{capacity})",
        )

    def _release(*, settled: bool) -> None:
        """容量只在底层 future 完成时归还 (唯一归还点)."""
        global _inflight
        with _state_lock:
            if _inflight > 0:
                _inflight -= 1
            if settled:
                _stats["settled"] += 1

    def _orphan(fut: Any) -> None:
        """调用者已停止等待: 取回异常, 避免 Future 异常无主 (仅 debug)."""
        if not fut.cancelled() and fut.exception() is not None:
            logger.debug("intel 取数孤儿结果: tool=%s err=%s", tool, fut.exception())

    executor = _get_fetch_executor()
    if executor is None:
        _release(settled=False)
        with _state_lock:
            _stats["rejected_shutdown"] += 1
        logger.warning("intel 取数执行器已收尾, 拒绝: tool=%s", tool)
        raise IntelFetchDeferred("shutdown", tool=tool, started=False, elapsed_s=0.0)

    started = threading.Event()
    ctx = contextvars.copy_context()

    def _runner() -> Any:
        started.set()
        return ctx.run(fn, *args)

    t_submit = time.perf_counter()
    try:
        # 直接 submit 而非 loop.run_in_executor: 需要并发 Future 句柄, 才能区分
        # 「排队中已取消」与「执行中无法取消」, 并保证容量只由它完成时归还。
        cfut = executor.submit(_runner)
    except RuntimeError:
        _release(settled=False)
        with _state_lock:
            _stats["rejected_shutdown"] += 1
        logger.warning("intel 取数执行器提交失败 (已收尾): tool=%s", tool)
        raise IntelFetchDeferred("shutdown", tool=tool, started=False, elapsed_s=0.0) from None

    def _on_settled(f: _CFuture[Any]) -> None:
        exc = f.cancelled() or f.exception()
        if exc is not None:
            logger.debug("intel 取数后台结束: tool=%s err=%s", tool, exc)
        _release(settled=True)

    cfut.add_done_callback(_on_settled)
    with _state_lock:
        _stats["submitted"] += 1

    loop = asyncio.get_running_loop()
    afut = asyncio.wrap_future(cfut, loop=loop)
    try:
        await asyncio.wait({afut}, timeout=wait_timeout)
    except asyncio.CancelledError:
        # 调用者自身取消: 不 cancel cfut (底层照旧执行, 容量照旧占用), 只记台账。
        with _state_lock:
            _stats["deferred_cancelled"] += 1
        afut.add_done_callback(_orphan)
        logger.warning("intel 取数调用者取消: tool=%s 底层已开始=%s", tool, started.is_set())
        raise
    if afut.done():
        if afut.cancelled():
            # 排队任务被**收尾**取消 (cfut.cancel() 生效): 如实报「未执行」。
            elapsed_s = time.perf_counter() - t_submit
            with _state_lock:
                _stats["deferred_cancelled"] += 1
            logger.warning("intel 取数排队任务被收尾取消: tool=%s (未执行)", tool)
            raise IntelFetchDeferred(
                "queued_cancelled", tool=tool, started=False, elapsed_s=elapsed_s
            )
        return afut.result()  # 底层异常在此原样抛出 (既有降级分支不变)

    # 等待窗口到期: 停止等待。仅当底层尚未开始 (仍在池内排队) 时 cancel 才生效。
    cancel_accepted = cfut.cancel()
    elapsed_s = time.perf_counter() - t_submit
    with _state_lock:
        _stats["deferred_timeout"] += 1
    afut.add_done_callback(_orphan)
    # cancel() 失败 ⇒ future 已 RUNNING; 只看 started 会漏掉「已 RUNNING 但 _runner 尚未
    # 置位」的窗口, 把正在执行的调用谎报成「未执行」。
    work_continues = started.is_set() or not cancel_accepted
    logger.warning(
        "intel 取数等待超时: tool=%s elapsed=%.2fs 已开始=%s 排队取消=%s 工作继续=%s",
        tool,
        elapsed_s,
        started.is_set(),
        cancel_accepted,
        work_continues,
    )
    raise IntelFetchDeferred("timeout", tool=tool, started=work_continues, elapsed_s=elapsed_s)


def _intel_fetch_stats() -> dict[str, int]:
    """取数执行面快照 (容量/在飞/台账), 供排障与离线测试断言."""
    with _state_lock:
        return {
            "capacity": _fetch_limits()[1],
            "workers": _workers,
            "inflight": _inflight,
            "inflight_peak": _inflight_peak,
            **_stats,
        }


# 兜底收尾。CPython 退出先跑 threading._shutdown (join 本池非 daemon worker)、后跑 atexit,
# 故本回调取消不了退出时仍在排队的工作, 也缩短不了退出等待 (≈ ceil(在飞/workers) 轮)。
atexit.register(shutdown_intel_fetch_executor)
