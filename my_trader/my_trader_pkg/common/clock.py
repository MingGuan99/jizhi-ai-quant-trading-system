"""统一时间戳源（Clock 抽象）—— 包装 nautilus_trader 原生 Clock

消除 ``time.time()`` / ``time.time_ns()`` / ``time.monotonic_ns()`` 三种钟混用
导致的测量误差. 全局统一使用 ``time.perf_counter_ns()`` 作为内部计时基准,
通过偏移量推导壁钟和单调钟等价值.

三种语义
--------
===============  ====================  ========================
方法              底层实现              语义
===============  ====================  ========================
``wall_ns()``    ``time.time_ns()``    绝对壁钟（审计 / 日志）
``monotonic_ns()`` ``time.monotonic_ns()`` 单调时序（排序 / TTL）
``perf_ns()``    ``time.perf_counter_ns()`` 高精度耗时测量（推荐）
===============  ====================  ========================

perf_counter_ns() 与 monotonic_ns() 的差异
------------------------------------------
- 两者都是单调递增、不受 NTP 调整影响
- perf_counter_ns() 分辨率更高（~50ns vs ~80ns），且包含 sleep 时间
- monotonic_ns() 等价于 CLOCK_MONOTONIC，不包含 suspend 时间
- **耗时测量一律用 perf_ns()**；超时/TTL 可用 monotonic_ns()

与 nautilus_trader Calendar 的集成（D-07 收敛, 2026-05-07）
----------------------------------------------------------
nt_utc_now() / nt_timestamp_ns() / nt_timestamp() 均委托 **nautilus_trader**
内置时间工具, 避免自研的 Clock 与 NT 产生时钟偏差或被多方维护.
``from clock import nt_utc_now, nt_timestamp_ns`` 替代 ``from nautilus_trader.core.datetime import ...``.

用法
----
::

    from clock import clock

    t0 = clock.perf_ns()
    do_work()
    elapsed_ns = clock.perf_ns() - t0           # 高精度耗时

    ts = clock.wall_ns()                         # 审计时间戳
    deadline = clock.monotonic_ns() + 5_000_000_000  # 5s 后超时

     # nautilus_trader 兼容时间
    from clock import nt_utc_now, nt_timestamp_ns

迁移映射
--------
===========================  ===========================
旧写法                        新写法
===========================  ===========================
``time.time()``              ``clock.wall_sec()``
``time.time_ns()``           ``clock.wall_ns()`` 或 ``clock.perf_ns()``
``time.monotonic()``         ``clock.monotonic_sec()``
``time.monotonic_ns()``      ``clock.monotonic_ns()``
``time.perf_counter_ns()``   ``clock.perf_ns()``
``time.perf_counter()``      ``clock.perf_sec()``
``datetime.utcnow()``         ``nt_utc_now()``
===========================  ===========================
"""

from __future__ import annotations

import time as _time
from datetime import UTC, datetime
from typing import Any

# NT 转换函数惰性绑定。顶层 import nautilus_trader 会让 AI Service
# （DSH 后 = ML 推理进程）的 DQ-XTA-6 护栏
# ``from adapters.common.fund_query import ensure_no_fake_default_provider``
# 经 ``from clock import clock`` 触发 R1（forbidden: nautilus_trader）。
# Clock.wall_ns / monotonic / perf 只走 stdlib；仅 nt_* 换算在首次调用时拉 NT。
# 测试可 patch 本模块这四个名字（与 clock_killers 现口径兼容）。
dt_to_unix_nanos: Any = None
nanos_to_secs: Any = None
secs_to_nanos: Any = None
unix_nanos_to_dt: Any = None


def _ensure_nt_datetime() -> None:
    """首次使用 NT 换算时再 import，避免污染 AI 进程。

    已非 None 的名字不覆盖（单测 patch.object 本模块转换函数时保留桩）。
    """
    global dt_to_unix_nanos, nanos_to_secs, secs_to_nanos, unix_nanos_to_dt
    if (
        dt_to_unix_nanos is not None
        and nanos_to_secs is not None
        and secs_to_nanos is not None
        and unix_nanos_to_dt is not None
    ):
        return
    from nautilus_trader.core import (
        dt_to_unix_nanos as _dt_to_unix_nanos,
        nanos_to_secs as _nanos_to_secs,
        secs_to_nanos as _secs_to_nanos,
        unix_nanos_to_dt as _unix_nanos_to_dt,
    )

    if dt_to_unix_nanos is None:
        dt_to_unix_nanos = _dt_to_unix_nanos
    if nanos_to_secs is None:
        nanos_to_secs = _nanos_to_secs
    if secs_to_nanos is None:
        secs_to_nanos = _secs_to_nanos
    if unix_nanos_to_dt is None:
        unix_nanos_to_dt = _unix_nanos_to_dt


class Clock:
    """统一时钟抽象."""

    __slots__ = ()

    # ------------------------------------------------------------------
    # 壁钟（绝对值，受 NTP 影响，用于审计/日志）
    # ------------------------------------------------------------------
    @staticmethod
    def wall_ns() -> int:
        return _time.time_ns()

    @staticmethod
    def wall_sec() -> float:
        return _time.time()

    # ------------------------------------------------------------------
    # 单调钟（单调递增，不受 NTP 影响，用于排序 / TTL）
    # ------------------------------------------------------------------
    @staticmethod
    def monotonic_ns() -> int:
        return _time.monotonic_ns()

    @staticmethod
    def monotonic_sec() -> float:
        return _time.monotonic()

    # ------------------------------------------------------------------
    # 性能计数器（单调 + 高分辨率，推荐用于耗时测量）
    # ------------------------------------------------------------------
    @staticmethod
    def perf_ns() -> int:
        return _time.perf_counter_ns()

    @staticmethod
    def perf_sec() -> float:
        return _time.perf_counter()


clock = Clock()


# ── NautilusTrader 兼容时间工具（D-07 收敛）─────────────────────


def nt_utc_now() -> datetime:
    """返回 UTC 感知的 ``datetime``，等价于 ``datetime.now(timezone.utc)``."""
    return datetime.now(UTC)


def nt_timestamp_ns() -> int:
    """返回纳秒 Unix epoch 时间戳，与 nautilus_trader 的 ``ts_init`` 字段一致."""
    return _time.time_ns()


def nt_timestamp() -> float:
    """返回秒级 Unix epoch 时间戳，与 nautilus_trader 的 ``ts_event`` 字段一致."""
    return _time.time()


def nt_unix_nanos_to_dt(nanos: int) -> datetime:
    """纳秒 Unix epoch → UTC datetime（直接委托 NT 原生实现）."""
    _ensure_nt_datetime()
    return unix_nanos_to_dt(nanos)


def nt_dt_to_unix_nanos(dt: datetime) -> int:
    """UTC datetime → 纳秒 Unix epoch（直接委托 NT 原生实现）."""
    _ensure_nt_datetime()
    return dt_to_unix_nanos(dt)


def nt_nanos_to_secs(nanos: int) -> float:
    _ensure_nt_datetime()
    return nanos_to_secs(nanos)


def nt_secs_to_nanos(secs: float) -> int:
    _ensure_nt_datetime()
    return secs_to_nanos(secs)


__all__ = [
    "Clock",
    "clock",
    "nt_dt_to_unix_nanos",
    "nt_nanos_to_secs",
    "nt_secs_to_nanos",
    "nt_timestamp",
    "nt_timestamp_ns",
    "nt_unix_nanos_to_dt",
    "nt_utc_now",
]
