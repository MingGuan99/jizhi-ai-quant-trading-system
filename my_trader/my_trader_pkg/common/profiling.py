"""热路径性能分析工具（P6）

提供两级 profiling 能力：
  1. ``@hot_path`` 装饰器 —— 零开销（可关闭），记录累计耗时/调用次数/p50/p99
  2. ``HotPathProfiler`` —— 手动上下文管理器，用于测量特定代码区域

所有统计使用 ``time.perf_counter_ns()``（单次 ~50ns），比 cProfile 的 1-2μs
开销低 20-40x，适合部署在真实热路径上长期运行.

用法
----
    from profiling import hot_path, get_hot_path_stats, reset_hot_path_stats

    @hot_path("publish_quote")
    def publish_quote(self, quote: dict) -> bool:
        ...

    # 定期快照 → Prometheus / 日志
    stats = get_hot_path_stats()
    # {"publish_quote": {"calls": 12345, "total_ns": ..., "p50_ns": ..., "p99_ns": ...}}

环境变量
--------
``MT_PROFILE_HOT_PATHS=1``  启用热路径统计（默认禁用，零开销）
``MT_PROFILE_LOG_INTERVAL=60``  自动日志输出间隔（秒），0=不自动输出
"""

from __future__ import annotations

import json
import logging
import os
import threading
from collections import deque
from collections.abc import Callable
from contextlib import suppress
from functools import wraps
from typing import Any, Self, TypeVar

from .clock import clock

F = TypeVar("F", bound=Callable[..., Any])

_logger = logging.getLogger("hx.profiling")

_ENABLED = os.environ.get("MT_PROFILE_HOT_PATHS", "").strip() in ("1", "true", "yes", "on")


def _env_int_raw(name: str, default: int) -> int:
    """CMNC-03 (anchor-wave3): env 非法值回落默认 + 警告，不再 import 即崩溃.

    旧实现模块级裸 int()：坏 env 直接 ValueError 打崩宿主启动（消费方含
    risk_pipeline/metrics_server/dependency_health 等常驻链），与仓内
    host_resources._env_float_raw 的回落约定不一致。
    """
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        _logger.warning("环境变量 %s=%r 非法，回落默认 %d", name, raw, default)
        return default


_LOG_INTERVAL = _env_int_raw("MT_PROFILE_LOG_INTERVAL", 60)
_RESERVOIR_SIZE = _env_int_raw("MT_PROFILE_RESERVOIR_SIZE", 10000)

_LOCK = threading.Lock()
_STATS: dict[str, dict[str, Any]] = {}
_RESERVOIRS: dict[str, deque[int]] = {}
_CALL_SITES: dict[str, Any] = {}


def _ensure_stats(name: str) -> dict[str, Any]:
    if name not in _STATS:
        _STATS[name] = {
            "calls": 0,
            "total_ns": 0,
            "min_ns": 0,
            "max_ns": 0,
            "p50_ns": 0,
            "p90_ns": 0,
            "p95_ns": 0,
            "p99_ns": 0,
            "p99_9_ns": 0,
            "avg_ns": 0.0,
            "last_sample_ts": 0.0,
        }
        _RESERVOIRS[name] = deque(maxlen=_RESERVOIR_SIZE)
    return _STATS[name]


def _update_stats(name: str, elapsed_ns: int) -> None:
    stats = _ensure_stats(name)
    stats["calls"] += 1
    stats["total_ns"] += elapsed_ns
    if elapsed_ns < stats["min_ns"] or stats["min_ns"] == 0:
        stats["min_ns"] = elapsed_ns
    stats["max_ns"] = max(stats["max_ns"], elapsed_ns)
    stats["last_sample_ts"] = clock.wall_sec()

    reservoir = _RESERVOIRS[name]
    reservoir.append(elapsed_ns)

    if stats["calls"] % 100 == 0:
        _recalc_percentiles(name)


def _recalc_percentiles(name: str) -> None:
    reservoir = _RESERVOIRS.get(name)
    if not reservoir:
        return
    stats = _STATS.get(name)
    if not stats:
        return
    n = len(reservoir)
    if n == 0:
        return
    sorted_lat = sorted(reservoir)
    total = stats["total_ns"]
    calls = stats["calls"]
    stats["avg_ns"] = total / max(calls, 1)
    stats["p50_ns"] = sorted_lat[n // 2]
    stats["p90_ns"] = sorted_lat[int(n * 0.9)]
    stats["p95_ns"] = sorted_lat[int(n * 0.95)]
    stats["p99_ns"] = sorted_lat[int(n * 0.99)]
    stats["p99_9_ns"] = sorted_lat[min(int(n * 0.999), n - 1)]


def hot_path(name: str) -> Callable[[F], F]:
    """装饰器：记录函数调用的累计耗时与延迟分布.

    仅在 ``MT_PROFILE_HOT_PATHS=1`` 时生效，否则直接透传原函数（零开销）.

    Note: 由于 perf_counter_ns() 本身 ~50ns，对单次 500ns 的调用会有 ~10%
    测量误差；对 ≥1μs 的调用影响 <5%.本工具定位是**长期运行时采样**，
    不是微基准测试（微基准请用 test_benchmark.py + pytest-benchmark）.
    """

    def decorator(func: F) -> F:
        if not _ENABLED:
            return func

        func_path = f"{func.__module__}.{func.__qualname__}"

        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            t0 = clock.perf_ns()
            try:
                return func(*args, **kwargs)
            finally:
                elapsed = clock.perf_ns() - t0
                with _LOCK:
                    _update_stats(name, elapsed)
                    _CALL_SITES[name] = func_path

        return wrapper  # type: ignore[return-value]

    return decorator


class HotPathTimer:
    """手动计时器（上下文管理器），用于测量非函数级代码块."""

    def __init__(self, name: str) -> None:
        self._name = name
        self._t0: int = 0

    def __enter__(self) -> Self:
        self._t0 = clock.perf_ns()
        return self

    def __exit__(self, *_: object) -> None:
        elapsed = clock.perf_ns() - self._t0
        with _LOCK:
            _update_stats(self._name, elapsed)

    @classmethod
    def measure(cls, name: str) -> HotPathTimer:
        return cls(name)


def get_hot_path_stats() -> dict[str, dict[str, Any]]:
    """返回所有热路径统计的快照（线程安全）.

    调用方可周期性（如 metrics_loop 中每 60s）调用此方法并喂给 Prometheus.
    """
    with _LOCK:
        for name in list(_RESERVOIRS.keys()):
            _recalc_percentiles(name)
        result: dict[str, dict[str, Any]] = {}
        for name in sorted(_STATS.keys()):
            entry = dict(_STATS[name])
            entry["call_site"] = _CALL_SITES.get(name, "unknown")
            entry["reservoir_size"] = len(_RESERVOIRS.get(name, deque()))
            result[name] = entry
        return result


def reset_hot_path_stats(name: str | None = None) -> None:
    """重置统计（单条或全部）.

    Args:
        name: 指定要重置的统计；None 表示全部.
    """
    with _LOCK:
        if name is None:
            _STATS.clear()
            _RESERVOIRS.clear()
            _CALL_SITES.clear()
        else:
            _STATS.pop(name, None)
            _RESERVOIRS.pop(name, None)
            _CALL_SITES.pop(name, None)


def get_top_hot_paths(n: int = 10, by: str = "total_ns") -> list[dict[str, Any]]:
    """返回按指定指标排序的 Top-N 热路径.

    Args:
        n: 返回条数
        by: 排序键，可选 "total_ns" / "avg_ns" / "p99_ns" / "calls"
    """
    stats = get_hot_path_stats()
    items = list(stats.items())
    items.sort(key=lambda x: x[1].get(by, 0), reverse=True)
    return [{"name": name, **data} for name, data in items[:n]]


def log_hot_path_summary(top_n: int = 10) -> None:
    """以 INFO 级别输出 Top-N 热路径汇总（用于周期性日志诊断）."""
    if not _ENABLED:
        return
    top = get_top_hot_paths(top_n, by="total_ns")
    if not top:
        return
    lines = [f"[HotPath Profiler] Top-{len(top)} 热路径:"]
    for i, entry in enumerate(top, 1):
        lines.append(
            "  {:2d}. {:40s}  calls={:>8d}  total={:.3f}s  avg={:.0f}ns  p99={:.0f}ns".format(
                i,
                entry["name"][:40],
                entry.get("calls", 0),
                entry.get("total_ns", 0) / 1e9,
                entry.get("avg_ns", 0),
                entry.get("p99_ns", 0),
            )
        )
    _logger.info("\n".join(lines))


def json_dump_hot_path_stats(filepath: str | None = None) -> str:
    """导出所有热路径统计为 JSON 字符串（或写入文件）.

    Args:
        filepath: 可选的文件路径；为 None 时返回 JSON 字符串.
    """
    stats = get_hot_path_stats()
    payload = {
        "timestamp": clock.wall_sec(),
        "enabled": _ENABLED,
        "reservoir_size": _RESERVOIR_SIZE,
        "stats": stats,
    }
    json_str = json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False)
    if filepath:
        with open(filepath, "w", encoding="utf-8") as f:
            f.write(json_str)
    return json_str


# ────────────────────────────────────────────────────────────────────
# 自动日志输出线程（可选）
# ────────────────────────────────────────────────────────────────────
_log_thread: threading.Thread | None = None
_log_stop = threading.Event()


def _auto_log_loop() -> None:
    while not _log_stop.wait(_LOG_INTERVAL):
        with suppress(Exception):
            log_hot_path_summary()


def start_auto_log() -> None:
    """启动周期性日志输出（依赖 ``MT_PROFILE_LOG_INTERVAL`` 环境变量）."""
    global _log_thread
    if not _ENABLED or _LOG_INTERVAL <= 0:
        return
    if _log_thread is not None and _log_thread.is_alive():
        return
    _log_stop.clear()
    _log_thread = threading.Thread(target=_auto_log_loop, daemon=True, name="hprof-log")
    _log_thread.start()
    _logger.info("HotPath profiler 自动日志已启动 (interval=%ds)", _LOG_INTERVAL)


def stop_auto_log() -> None:
    """停止自动日志输出线程."""
    _log_stop.set()
    if _log_thread is not None:
        _log_thread.join(timeout=2.0)


def is_enabled() -> bool:
    return _ENABLED


class _profiling_context:
    """模块级上下文管理器，用于在特定代码区域启用 profiling.

    仅在 _ENABLED=True 时实际测量；否则为 no-op 上下文管理器（零开销）.
    """

    def __init__(self, block_name: str):
        self._name = block_name
        self._timer: HotPathTimer | None = HotPathTimer(block_name) if _ENABLED else None

    def __enter__(self) -> HotPathTimer | None:
        if self._timer is not None:
            return self._timer.__enter__()
        return None

    def __exit__(self, *args: object) -> None:
        if self._timer is not None:
            self._timer.__exit__(*args)


def profile_block(name: str) -> _profiling_context:
    """上下文管理器：测量代码块耗时.仅 MT_PROFILE_HOT_PATHS=1 时生效.

    Example::

        with profile_block("my_block"):
            do_expensive_work()
    """
    return _profiling_context(name)
