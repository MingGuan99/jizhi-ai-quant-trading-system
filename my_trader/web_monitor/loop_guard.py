"""Web 进程「事件环存活自检 + 自终止」—— 把「打不死的卡死」变成一次正常的子进程退出。

事故（2026-09-29，``web_monitor`` 进程内）
==========================================
Web Monitor（uvicorn，:8765）当天**三次应用层卡死**：进程活着、端口仍在 listen，
``/api/health`` 全部超时；三份 py-spy dump 都指向主线程常驻
``fastapi/routing.py:474 solve_dependencies``。

卡死期间进程内**所有 async 机制一起停摆**（含 ``ipc_bridge`` 的断连 watchdog
task）⇒ 只有**非 async 线程**才可能察觉。而下游两个兜底都不成立：

1. launcher 的监管循环只报子进程退出、从不重启
   （``my_trader_pkg/run_xtquant_launcher.py`` 的监管段）；
2. ``stack_watchdog`` 因**锁闸**（``my_trader_pkg/stack_watchdog.py`` 的锁闸序）
   拒绝补位。

⇒ 没有任何人恢复，只能人工 kill。本模块补的是**进程内**这一环：自检、自退。
子进程**正常退出**后，监管链（launcher / 计划任务）看到的是一次普通退出事件。

结构（三层，职责单一）
======================
1. **心跳协程** ``heartbeat_loop``：每 ``beat_interval`` 只做一件事 —— 用
   ``monotonic()`` 写一次时标。**不得引入任何可阻塞的 I/O**（否则自检自身会被
   卡死污染）。
2. **非 async 守护线程** ``_watch_loop``：每 ``check_interval`` 判一次滞后。
3. **触发链** ``_on_trigger``：滞后 > ``stale_sec`` **且连续** ``confirmations``
   次命中 ⇒ 结构化 ERROR 日志（``age_sec`` / ``pid`` / ``uptime_sec`` /
   ``confirmations`` / ``dry_run`` …）→ 尽力优雅关停（注入回调优先，其次
   uvicorn ``Server.should_exit``）→ 等 ``grace_sec`` → 仍存活则 ``os._exit``。

为什么用 ``os._exit`` 而不是 ``sys.exit``
========================================
``sys.exit`` 只从**当前线程**抛 ``SystemExit``：卡死时事件环线程根本回不到解释器
退出流程，进程仍会僵在那里（那正是事故现场）。``os._exit`` 是唯一能保证「进程
真的结束」的手段。代价是跳过 ``atexit`` / 缓冲刷新 —— 故先把结构化 ERROR 写进
日志、再留 ``grace_sec`` 的窗口给日志线程落盘（触发日志先于 grace 写出）。

为什么 ``warmup_sec`` 默认 60s
=============================
冷启动期（解释器 + Nautilus import、coverage 插桩、磁盘争抢）事件环可能长时间
不调度；初值 ``_last_beat`` 在 ``start()`` 时写入，若首帧心跳被拖延，没有预热窗
就会误杀**健康**进程。预热期内的命中**不计入**确认计数（预热一结束即从零开始）。

配置（环境变量，口径同 ``my_trader_pkg.env_utils``）
===================================================
===========================================  ==========  ====================================
变量                                          默认        作用
===========================================  ==========  ====================================
``MT_WEB_LOOP_GUARD_ENABLED``                 ``1``       总开关；``0`` ⇒ 不起线程
``MT_WEB_LOOP_GUARD_STALE_SEC``               ``120``     滞后阈值（s）
``MT_WEB_LOOP_GUARD_CONFIRMATIONS``           ``2``       连续命中次数门槛（防抖动）
``MT_WEB_LOOP_GUARD_BEAT_SEC``                ``1.0``     心跳间隔（s）
``MT_WEB_LOOP_GUARD_CHECK_SEC``               ``5.0``     线程判定间隔（s）
``MT_WEB_LOOP_GUARD_GRACE_SEC``               ``10``      优雅关停窗口（s）
``MT_WEB_LOOP_GUARD_EXIT_CODE``               ``3``       强制退出码
``MT_WEB_LOOP_GUARD_DRY_RUN``                 ``0``       ``1`` = 只告警不退出
``MT_WEB_LOOP_GUARD_WARMUP_SEC``              ``60``      启动后免判死窗口（s）
===========================================  ==========  ====================================

可测试性
========
``monotonic_fn`` / ``sleep_fn`` / ``exit_fn`` / ``now_fn`` / ``shutdown_fn`` 全部
可注入 —— 用例**绝不**真的杀测试进程（见 ``tests/test_web_loop_guard_20260929.py``）。

调用点
======
``web_monitor/app.py``：``lifespan`` 里 ``await start_loop_guard()`` /
``stop_loop_guard()``；``start_backend`` 里 ``attach_server(server)`` 交引用。
只读状态（``/api/health`` 的 ``loop_guard`` 段）走 ``loop_guard_snapshot()``。
"""

from __future__ import annotations

import asyncio
import logging
import os
import threading
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, Protocol

logger = logging.getLogger("web.loop_guard")

#: ``stop()`` 里 join 守护线程的上限 —— 线程是 daemon，进程退出不等它；
#: 这里只求「尽量收干净」，绝不让关停路径被监护器拖住。
_STOP_JOIN_TIMEOUT_SEC = 0.2

#: 退出码合法区间（``os._exit`` 只取低 8 位）。
_MIN_EXIT_CODE = 1
_MAX_EXIT_CODE = 255


class _ServerLike(Protocol):
    """uvicorn ``Server`` 的最小结构契约（本模块只写 ``should_exit``）。"""

    should_exit: bool


@dataclass(frozen=True)
class LoopGuardSettings:
    """自检阈值（冻结数据类；``from_env`` 为唯一 env 解析入口）。"""

    enabled: bool = True
    stale_sec: float = 120.0
    confirmations: int = 2
    beat_interval: float = 1.0
    check_interval: float = 5.0
    grace_sec: float = 10.0
    exit_code: int = 3
    dry_run: bool = False
    warmup_sec: float = 60.0

    @classmethod
    def from_env(cls) -> LoopGuardSettings:
        """从 ``MT_WEB_LOOP_GUARD_*`` 读取（非法/越界值回落默认并告警）。"""
        ok_float = _positive_float
        any_float = _non_negative_float
        return cls(
            enabled=_env_bool("MT_WEB_LOOP_GUARD_ENABLED", True),
            stale_sec=ok_float("MT_WEB_LOOP_GUARD_STALE_SEC", cls.stale_sec),
            confirmations=_positive_int("MT_WEB_LOOP_GUARD_CONFIRMATIONS", cls.confirmations),
            beat_interval=ok_float("MT_WEB_LOOP_GUARD_BEAT_SEC", cls.beat_interval),
            check_interval=ok_float("MT_WEB_LOOP_GUARD_CHECK_SEC", cls.check_interval),
            grace_sec=any_float("MT_WEB_LOOP_GUARD_GRACE_SEC", cls.grace_sec),
            exit_code=_exit_code("MT_WEB_LOOP_GUARD_EXIT_CODE", cls.exit_code),
            dry_run=_env_bool("MT_WEB_LOOP_GUARD_DRY_RUN", cls.dry_run),
            warmup_sec=any_float("MT_WEB_LOOP_GUARD_WARMUP_SEC", cls.warmup_sec),
        )


def _env_bool(name: str, default: bool) -> bool:
    from my_trader_pkg.env_utils import env_bool

    return env_bool(name, default)


def _positive_float(name: str, default: float) -> float:
    from my_trader_pkg.env_utils import env_float

    value = env_float(name, default)
    if not value > 0.0:  # NaN / 0 / 负数一律回落默认（NaN 比较恒 False ⇒ 此处为 False）
        logger.warning("loop_guard: %s=%r 非法（须 > 0），回退默认 %s", name, value, default)
        return default
    return value


def _non_negative_float(name: str, default: float) -> float:
    from my_trader_pkg.env_utils import env_float

    value = env_float(name, default)
    if not value >= 0.0:  # NaN / 负数 ⇒ 默认
        logger.warning("loop_guard: %s=%r 非法（须 ≥ 0），回退默认 %s", name, value, default)
        return default
    return value


def _positive_int(name: str, default: int) -> int:
    from my_trader_pkg.env_utils import env_int

    value = env_int(name, default)
    if value < 1:
        logger.warning("loop_guard: %s=%r 非法（须 ≥ 1），回退默认 %s", name, value, default)
        return default
    return value


def _exit_code(name: str, default: int) -> int:
    from my_trader_pkg.env_utils import env_int

    value = env_int(name, default)
    if not _MIN_EXIT_CODE <= value <= _MAX_EXIT_CODE:
        logger.warning(
            "loop_guard: %s=%r 越界（须 %d..%d），回退默认 %s",
            name,
            value,
            _MIN_EXIT_CODE,
            _MAX_EXIT_CODE,
            default,
        )
        return default
    return value


class LoopGuard:
    """事件环存活监护器：心跳时标 + 非 async 守护线程 + 自终止触发链。

    所有时间源与副作用都可注入（``monotonic_fn`` / ``sleep_fn`` / ``exit_fn`` /
    ``now_fn`` / ``shutdown_fn``）：生产走系统实现，测试走替身 —— 测试**绝不会**
    真的杀掉测试进程。
    """

    def __init__(
        self,
        settings: LoopGuardSettings | None = None,
        *,
        monotonic_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] | None = None,
        exit_fn: Callable[[int], None] = os._exit,
        now_fn: Callable[[], float] = time.time,
        shutdown_fn: Callable[[], None] | None = None,
    ) -> None:
        self._settings = settings if settings is not None else LoopGuardSettings.from_env()
        self._monotonic_fn = monotonic_fn
        self._sleep_fn = sleep_fn
        self._exit_fn = exit_fn
        self._now_fn = now_fn
        self._shutdown_fn = shutdown_fn
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._server: _ServerLike | None = None
        started = self._monotonic_fn()
        self._started_at_monotonic = started
        self._started_at_wall = self._now_fn()
        self._last_beat = started
        self._consecutive = 0
        self._triggered_n = 0
        self._max_age_seen = 0.0

    # ── 只读面 ────────────────────────────────────────────────

    @property
    def settings(self) -> LoopGuardSettings:
        return self._settings

    @property
    def enabled(self) -> bool:
        return self._settings.enabled

    @property
    def running(self) -> bool:
        return self._thread is not None or self._heartbeat_task is not None

    def snapshot(self) -> dict[str, Any]:
        """只读状态快照（``/api/health`` 的 ``loop_guard`` 段 / 人工判读）。

        纯内存读 + 计时器读取，**无 I/O** —— 卡死现场也应能被外部读到「滞后多久」。
        """
        now = self._monotonic_fn()
        with self._lock:
            last_beat_age = max(0.0, now - self._last_beat)
            return {
                "enabled": self._settings.enabled,
                "running": self.running,
                "stale_sec": self._settings.stale_sec,
                "confirmations": self._settings.confirmations,
                "beat_interval_sec": self._settings.beat_interval,
                "check_interval_sec": self._settings.check_interval,
                "dry_run": self._settings.dry_run,
                "last_beat_age_sec": round(last_beat_age, 3),
                "max_age_seen_sec": round(self._max_age_seen, 3),
                "consecutive_hits": self._consecutive,
                "triggered_n": self._triggered_n,
                "uptime_sec": round(max(0.0, now - self._started_at_monotonic), 3),
            }

    # ── 生命周期 ──────────────────────────────────────────────

    def attach_server(self, server: _ServerLike) -> None:
        """登记 uvicorn ``Server`` 引用（触发时置 ``should_exit`` 走优雅关停）。"""
        self._server = server

    def start(self) -> bool:
        """启动非 async 守护线程（幂等）。``enabled=False`` ⇒ 不启动、返回 False。"""
        if not self._settings.enabled:
            logger.info("loop_guard 已禁用 (MT_WEB_LOOP_GUARD_ENABLED=0)，不启动监护线程")
            return False
        if self._thread is not None:
            return True
        started = self._monotonic_fn()
        self._started_at_monotonic = started
        self._started_at_wall = self._now_fn()
        self._last_beat = started
        self._thread = threading.Thread(target=self._watch_loop, name="web-loop-guard", daemon=True)
        self._thread.start()
        settings = self._settings
        logger.info(
            "loop_guard 已启动: stale_sec=%.1f confirmations=%d beat=%.2fs check=%.2fs "
            "warmup=%.1fs grace=%.1fs exit_code=%d dry_run=%s",
            settings.stale_sec,
            settings.confirmations,
            settings.beat_interval,
            settings.check_interval,
            settings.warmup_sec,
            settings.grace_sec,
            settings.exit_code,
            settings.dry_run,
        )
        return True

    def start_heartbeat(
        self, *, async_sleep_fn: Callable[[float], Awaitable[None]] | None = None
    ) -> asyncio.Task[None]:
        """在当前事件环上起心跳协程（须在事件环线程内调用）。"""
        task = asyncio.get_running_loop().create_task(
            self.heartbeat_loop(async_sleep_fn=async_sleep_fn), name="web-loop-guard-heartbeat"
        )
        self._heartbeat_task = task
        return task

    def stop(self) -> None:
        """停止监护（幂等）：置停止位（守护线程/心跳协程据此自行收尾）+ 尽力取消心跳。"""
        self._stop_event.set()
        self._cancel_heartbeat()
        thread = self._thread
        self._thread = None
        if thread is not None and thread.is_alive():
            thread.join(timeout=_STOP_JOIN_TIMEOUT_SEC)

    # ── 心跳（事件环内唯一动作）────────────────────────────────

    def beat(self) -> float:
        """写一次时标并返回它 —— 心跳协程的**唯一**动作（无 I/O、无阻塞调用）。"""
        beat_at = self._monotonic_fn()
        with self._lock:
            self._last_beat = beat_at
        return beat_at

    async def heartbeat_loop(
        self, *, async_sleep_fn: Callable[[float], Awaitable[None]] | None = None
    ) -> None:
        """心跳协程：每 ``beat_interval`` 只更新时标，直到 ``stop()``。"""
        sleep = async_sleep_fn if async_sleep_fn is not None else asyncio.sleep
        while not self._stop_event.is_set():
            self.beat()
            await sleep(self._settings.beat_interval)

    # ── 判定与触发 ────────────────────────────────────────────

    def check_once(self) -> bool:
        """执行一次滞后判定；返回 True = 本次**触发了**自终止链。

        线程回调与单测都走这一个入口（判定口径单点，防两处漂移）。
        """
        if not self._settings.enabled:
            return False
        now = self._monotonic_fn()
        with self._lock:
            age = max(0.0, now - self._last_beat)
            uptime = max(0.0, now - self._started_at_monotonic)
            self._max_age_seen = max(self._max_age_seen, age)
            if uptime < self._settings.warmup_sec:
                # 冷启动免判死：预热期命中不计入确认（预热一结束从零计）
                self._consecutive = 0
                return False
            if age <= self._settings.stale_sec:
                self._consecutive = 0
                return False
            self._consecutive += 1
            hits = self._consecutive
            if hits < self._settings.confirmations:
                logger.warning(
                    "loop_guard: 事件环滞后 age_sec=%.1f（第 %d/%d 次确认，未达门槛）",
                    age,
                    hits,
                    self._settings.confirmations,
                )
                return False
            self._consecutive = 0
            self._triggered_n += 1
            triggered_n = self._triggered_n
            wall_uptime = max(0.0, self._now_fn() - self._started_at_wall)
        self._on_trigger(age=age, wall_uptime=wall_uptime, hits=hits, triggered_n=triggered_n)
        return True

    def _on_trigger(self, *, age: float, wall_uptime: float, hits: int, triggered_n: int) -> None:
        """触发链：结构化 ERROR → 尽力优雅关停 → 等 grace → 仍存活则强制退出。"""
        settings = self._settings
        logger.error(
            "loop_guard 事件环卡死自检命中: age_sec=%.1f pid=%d uptime_sec=%.1f "
            "confirmations=%d consecutive_hits=%d triggered_n=%d dry_run=%s "
            "stale_sec=%.1f grace_sec=%.1f exit_code=%d",
            age,
            os.getpid(),
            wall_uptime,
            settings.confirmations,
            hits,
            triggered_n,
            settings.dry_run,
            settings.stale_sec,
            settings.grace_sec,
            settings.exit_code,
        )
        if settings.dry_run:
            logger.error("loop_guard DRY_RUN=1 —— 只告警不退出：本进程继续存活，事件环卡死未被消除")
            return
        self._request_shutdown()
        self._grace_wait(settings.grace_sec)
        if self._stop_event.is_set():
            # 优雅关停已在 grace 内完成（lifespan 收尾走到 stop()）⇒ 不再强制退出
            logger.info("loop_guard: 优雅关停已在 grace 内完成，不强制退出")
            return
        logger.error(
            "loop_guard: 优雅关停未在 %.1fs 内完成 —— 强制退出（exit_code=%d, pid=%d）",
            settings.grace_sec,
            settings.exit_code,
            os.getpid(),
        )
        self._exit_fn(settings.exit_code)

    def _request_shutdown(self) -> None:
        """尽力优雅关停：注入回调优先，其次 uvicorn ``Server.should_exit``。"""
        if self._shutdown_fn is not None:
            try:
                self._shutdown_fn()
                return
            except Exception:
                logger.exception("loop_guard: 注入的 shutdown 回调抛异常，转 should_exit 路径")
        server = self._server
        if server is None:
            logger.warning("loop_guard: 无 shutdown 回调也无 uvicorn Server 引用，跳过优雅关停")
            return
        try:
            server.should_exit = True
            logger.warning("loop_guard: 已置 uvicorn Server.should_exit=True，等待优雅关停")
        except Exception:
            logger.exception("loop_guard: 置 should_exit=True 失败")

    # ── 内部：线程循环与等待 ──────────────────────────────────

    def _watch_loop(self) -> None:
        """守护线程主体：每 ``check_interval`` 判一次；判定异常不终止监护。"""
        while not self._stop_event.is_set():
            if self._wait_next_check():
                return
            try:
                self.check_once()
            except Exception:
                logger.exception("loop_guard: 本轮判定异常（监护继续）")

    def _wait_next_check(self) -> bool:
        """等下一次判定。返回 True = 收到停止信号，线程应退出。"""
        if self._sleep_fn is not None:
            self._sleep_fn(self._settings.check_interval)
            return self._stop_event.is_set()
        return self._stop_event.wait(self._settings.check_interval)

    def _grace_wait(self, seconds: float) -> None:
        """等优雅关停窗口；可被 ``stop()`` 提前打断（生产路径走 Event.wait）。"""
        if seconds <= 0:
            return
        if self._sleep_fn is not None:
            self._sleep_fn(seconds)
            return
        self._stop_event.wait(seconds)

    def _cancel_heartbeat(self) -> None:
        """尽力取消心跳 task（仅当它属于当前事件环时才 cancel —— 跨线程不安全）。"""
        task = self._heartbeat_task
        self._heartbeat_task = None
        if task is None or task.done():
            return
        try:
            running_loop = asyncio.get_running_loop()
        except RuntimeError:
            running_loop = None
        if running_loop is task.get_loop():
            task.cancel()
            return
        # 非本事件环（如测试/信号处理器线程）⇒ 心跳自身会看到 stop_event 后退出
        logger.debug("loop_guard: 心跳 task 不在当前事件环，交由协程自身收尾")


# ── 进程级单例（app.py lifespan 唯一入口）────────────────────────

_guard: LoopGuard | None = None
_guard_lock = threading.Lock()
_pending_server: _ServerLike | None = None


def get_loop_guard() -> LoopGuard | None:
    """当前进程的监护器（未启用/未启动为 None）。"""
    return _guard


def attach_server(server: _ServerLike) -> None:
    """登记 uvicorn ``Server`` 引用。

    ``start_backend`` 在建 ``Server`` 后、lifespan 之前调用 —— 故监护器尚未创建时
    先挂起，待 ``start_loop_guard`` 时补交（引用不会丢）。
    """
    global _pending_server
    guard = _guard
    if guard is not None:
        guard.attach_server(server)
        return
    _pending_server = server


async def start_loop_guard(**overrides: Any) -> LoopGuard | None:
    """启动进程级监护器：守护线程 + 事件环心跳协程（幂等）。

    返回 ``None`` = 已禁用（``MT_WEB_LOOP_GUARD_ENABLED=0``）或启动失败以外的情况；
    ``**overrides`` 仅测试/诊断用（生产一律走 ``LoopGuardSettings.from_env()``）。
    """
    global _guard, _pending_server
    with _guard_lock:
        if _guard is not None:
            return _guard
        guard = LoopGuard(**overrides)
        if not guard.start():
            return None
        server, _pending_server = _pending_server, None
        if server is not None:
            guard.attach_server(server)
        guard.start_heartbeat()
        _guard = guard
        return guard


def stop_loop_guard() -> None:
    """停止进程级监护器（幂等；lifespan 收尾调用 ⇒ 触发链看到 stop 后不再强退）。"""
    global _guard
    with _guard_lock:
        guard, _guard = _guard, None
    if guard is not None:
        guard.stop()


def loop_guard_snapshot() -> dict[str, Any]:
    """只读状态快照；未启用时给出**诚实**的最小字段集（不假装在跑）。"""
    guard = _guard
    if guard is None:
        return {"enabled": False, "running": False, "triggered_n": 0}
    return guard.snapshot()
