"""行情源降级管理器 (Quote Degradation Manager)

当 Level2 行情不可用时自动降级到 Level1，当 Level2 恢复时自动升级回来.

状态机:
    LEVEL2_PRIMARY  ──(Level2 持续断流/重连失败)──>  LEVEL1_FALLBACK
    LEVEL1_FALLBACK ──(Level2 恢复健康)──────────>  LEVEL2_PRIMARY
    LEVEL1_FALLBACK ──(Level1 也不可用)──────────>  DEGRADED_OFFLINE

集成方式:
    1. 在 HuaxinLiveDataClient 中创建 QuoteDegradationManager 实例
    2. 在 _check_data_stream 检测到断流时调用 on_level2_unhealthy()
    3. 在重连成功后调用 on_level2_healthy()
    4. 通过 IPC 将降级状态推送给 Web Monitor

环境变量:
    MT_QUOTE_AUTO_DEGRADE=1    启用自动降级（默认关闭）
    MT_MARKET_DATA_QUOTE_FALLBACK_FRONT     Level1 备选前置地址
    MT_QUOTE_DEGRADE_TIMEOUT    Level2 持续不可用多久后触发降级（秒，默认 120）
    MT_QUOTE_UPGRADE_PROBE      Level1 运行时多久探测一次 Level2 恢复（秒，默认 60）
"""

from __future__ import annotations

import enum
import logging
import threading
from collections.abc import Callable
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.env_utils import env_bool, env_float, env_str

logger = logging.getLogger(__name__)


class QuoteTier(enum.Enum):
    LEVEL2_PRIMARY = "level2_primary"
    LEVEL1_FALLBACK = "level1_fallback"
    DEGRADED_OFFLINE = "degraded_offline"


class DegradationEvent(enum.Enum):
    LEVEL2_UNHEALTHY = "level2_unhealthy"
    LEVEL2_HEALTHY = "level2_healthy"
    LEVEL2_RECONNECT_MAXED = "level2_reconnect_maxed"
    LEVEL1_UNHEALTHY = "level1_unhealthy"
    LEVEL1_HEALTHY = "level1_healthy"
    LEVEL1_FALLBACK = "level1_fallback"
    DEGRADE_TRIGGERED = "degrade_triggered"
    UPGRADE_TRIGGERED = "upgrade_triggered"


class QuoteDegradationManager:
    """行情源降级管理器.

    管理 Level2 → Level1 自动降级和 Level1 → Level2 自动升级.
    当前 Level1 SDK 尚未集成，降级到 Level1 时进入"等待恢复"模式
    （持续尝试 Level2 重连），同时通过 IPC 通知 Web Monitor 展示降级状态.

    Level1 SDK 就绪后，需实现 _switch_to_level1() 和 _switch_to_level2().
    """

    def __init__(
        self,
        *,
        auto_degrade_enabled: bool | None = None,
        fallback_front: str | None = None,
        degrade_timeout_sec: float | None = None,
        upgrade_probe_sec: float | None = None,
    ) -> None:
        if degrade_timeout_sec is not None and degrade_timeout_sec < 0:
            raise ValueError("degrade_timeout_sec must be non-negative")
        if upgrade_probe_sec is not None and upgrade_probe_sec < 0:
            raise ValueError("upgrade_probe_sec must be non-negative")

        self._auto_degrade = (
            auto_degrade_enabled
            if auto_degrade_enabled is not None
            else env_bool("MT_QUOTE_AUTO_DEGRADE", False)
        )
        self._fallback_front = fallback_front or env_str("MT_MARKET_DATA_QUOTE_FALLBACK_FRONT", "")
        # 用 ``is None`` 而非 ``or``：``0.0 or X`` 会短路成 X，让显式传 ``0.0``
        # 的"立即降级 / 立即升级"调用方拿到默认 120s 行为，单测 ``degrade_timeout_sec=0.0``
        # 因此不生效.
        self._degrade_timeout = (
            degrade_timeout_sec
            if degrade_timeout_sec is not None
            else env_float("MT_QUOTE_DEGRADE_TIMEOUT", 120.0)
        )
        self._upgrade_probe = (
            upgrade_probe_sec
            if upgrade_probe_sec is not None
            else env_float("MT_QUOTE_UPGRADE_PROBE", 60.0)
        )

        self._lock = threading.Lock()
        self._tier: QuoteTier = QuoteTier.LEVEL2_PRIMARY
        self._level2_unhealthy_since: float = 0.0
        self._level2_first_unhealthy: float = 0.0
        self._last_degrade_time: float = 0.0
        self._last_upgrade_time: float = 0.0
        self._degrade_count: int = 0
        self._event_callbacks: list[Callable[[DegradationEvent, dict[str, Any]], None]] = []

        self._level1_switch: Callable[[], bool] | None = None
        self._level2_switch: Callable[[], bool] | None = None
        self._level2_health_check: Callable[[], bool] | None = None

        self._upgrade_thread: threading.Thread | None = None
        self._stop_event = threading.Event()

        if self._auto_degrade:
            logger.info(
                "行情自动降级已启用: degrade_timeout=%.0fs, upgrade_probe=%.0fs, fallback_front=%s",
                self._degrade_timeout,
                self._upgrade_probe,
                self._fallback_front if self._fallback_front else "(未配置)",
            )
        else:
            logger.info("行情自动降级未启用（设置 MT_QUOTE_AUTO_DEGRADE=1 以启用）")

    @property
    def tier(self) -> QuoteTier:
        with self._lock:
            return self._tier

    @property
    def is_degraded(self) -> bool:
        return self.tier != QuoteTier.LEVEL2_PRIMARY

    @property
    def auto_degrade_enabled(self) -> bool:
        return self._auto_degrade

    def set_switches(
        self,
        level1_switch: Callable[[], bool],
        level2_switch: Callable[[], bool],
        level2_health_check: Callable[[], bool],
    ) -> None:
        """注册降级/升级的切换回调.

        Parameters
        ----------
        level1_switch : Callable[[], bool]
            切换到 Level1 的回调.返回 True 表示切换成功.
        level2_switch : Callable[[], bool]
            切换到 Level2 的回调.返回 True 表示切换成功.
        level2_health_check : Callable[[], bool]
            检查 Level2 是否健康的回调.返回 True 表示健康.
        """
        self._level1_switch = level1_switch
        self._level2_switch = level2_switch
        self._level2_health_check = level2_health_check

    def add_event_callback(self, cb: Callable[[DegradationEvent, dict[str, Any]], None]) -> None:
        self._event_callbacks.append(cb)

    def _emit(self, event: DegradationEvent, extra: dict[str, Any] | None = None) -> None:
        """发射降级事件给注册回调（**必须在锁外调用**，MKT-04）.

        MKT-04 (anchor-wave3, 2026-10-02 用户裁决执行): 旧实现在 ``with self._lock``
        块内调用本方法 —— 用户回调在**持锁状态**下执行，回调若回读
        ``tier``/``get_status()``（docstring 建议的「推 IPC 给 Web Monitor」
        典型动作，走 property 二次拿锁）即同线程重入**非重入 Lock** → 永久死锁。
        现约定：全部调用点先在锁内收集事件，出锁后再发射；回调承诺运行于
        无锁上下文（可安全回读任何公开状态）。
        """
        data = {
            "event": event.value,
            "tier": self._tier.value,
            "timestamp": clock.wall_sec(),
            **(extra or {}),
        }
        for cb in list(self._event_callbacks):
            try:
                cb(event, data)
            except Exception:
                logger.exception("降级事件回调异常")

    def on_level2_unhealthy(self) -> None:
        """通知 Level2 变为不健康（断流/断连）."""
        if not self._auto_degrade:
            return

        now = clock.monotonic_sec()
        should_trigger = False
        emit_unhealthy = False
        with self._lock:
            if self._tier != QuoteTier.LEVEL2_PRIMARY:
                return
            first_call = self._level2_unhealthy_since == 0.0
            if first_call:
                self._level2_unhealthy_since = now
                self._level2_first_unhealthy = now
                logger.warning(
                    "Level2 行情异常，若 %.0f 秒内未恢复将触发降级",
                    self._degrade_timeout,
                )
                emit_unhealthy = True  # MKT-04: 锁内收集, 出锁发射

            elapsed = now - self._level2_unhealthy_since
            if elapsed >= self._degrade_timeout:
                # 落入"立即降级"的两种场景：
                #   1. 配置 ``degrade_timeout_sec=0`` 显式要求首次不健康即降级
                #   2. 第二次及之后调用，已超过宽限期
                should_trigger = True
            # else: still in grace period, waiting

        if emit_unhealthy:
            self._emit(DegradationEvent.LEVEL2_UNHEALTHY)
        if should_trigger:
            self._trigger_degrade()

    def on_level2_healthy(self) -> None:
        """通知 Level2 恢复健康."""
        with self._lock:
            self._level2_unhealthy_since = 0.0
            tier = self._tier

        if tier == QuoteTier.LEVEL1_FALLBACK or tier == QuoteTier.DEGRADED_OFFLINE:
            self._trigger_upgrade()
        else:
            self._emit(DegradationEvent.LEVEL2_HEALTHY)

    def on_level2_reconnect_maxed(self) -> None:
        """通知 Level2 重连达到最大次数.立即触发降级.

        与 ``on_level2_unhealthy`` 暂态不同：reconnect_maxed 表示 Level2 已
        判定为死掉了，必须落到 Level1，落不下去就只能进入 ``DEGRADED_OFFLINE``.
        """
        if not self._auto_degrade:
            return
        self._emit(DegradationEvent.LEVEL2_RECONNECT_MAXED)
        self._trigger_degrade(fatal_on_l1_failure=True)

    def on_level1_unhealthy(self) -> None:
        """通知 Level1 变为不健康."""
        if not self._auto_degrade:
            return
        self._emit(DegradationEvent.LEVEL1_UNHEALTHY)
        with self._lock:
            if self._tier == QuoteTier.LEVEL1_FALLBACK:
                self._tier = QuoteTier.DEGRADED_OFFLINE
                logger.critical("Level1 和 Level2 均不可用，系统进入离线状态！")

    def on_level1_healthy(self) -> None:
        """通知 Level1 恢复健康, 允许 DEGRADED_OFFLINE -> LEVEL1_FALLBACK 过渡."""
        if not self._auto_degrade:
            return
        self._emit(DegradationEvent.LEVEL1_HEALTHY)
        emit_fallback = False
        with self._lock:
            if self._tier == QuoteTier.DEGRADED_OFFLINE:
                self._tier = QuoteTier.LEVEL1_FALLBACK
                logger.info("Level1 恢复健康，从 DEGRADED_OFFLINE 恢复到 LEVEL1_FALLBACK")
                emit_fallback = True  # MKT-04: 锁内收集, 出锁发射
        if emit_fallback:
            self._emit(DegradationEvent.LEVEL1_FALLBACK)

    def _trigger_degrade(self, fatal_on_l1_failure: bool = False) -> None:
        with self._lock:
            if self._tier != QuoteTier.LEVEL2_PRIMARY:
                return
            logger.warning("触发行情降级: Level2 → Level1 fallback")
            self._tier = QuoteTier.LEVEL1_FALLBACK
            self._last_degrade_time = clock.wall_sec()
            self._degrade_count += 1

        # MKT-04: switch 回调与事件发射全部移出锁外 —— 旧实现在锁内调
        # _level1_switch()/_emit()（用户回调持锁执行, 回读公开状态即死锁）。
        if fatal_on_l1_failure and self._level1_switch is not None:
            try:
                if not self._level1_switch():
                    logger.critical("Level1 切换失败: 落不下去 → 进入 DEGRADED_OFFLINE")
                    with self._lock:
                        self._tier = QuoteTier.DEGRADED_OFFLINE
            except Exception as e:
                logger.critical(f"Level1 切换异常({e}): → DEGRADED_OFFLINE")
                with self._lock:
                    self._tier = QuoteTier.DEGRADED_OFFLINE
        elif not fatal_on_l1_failure and self._level1_switch is not None:
            try:
                success = self._level1_switch()
                if success:
                    logger.info("已切换到 Level1 备选行情源")
                else:
                    # switch 回调返回 False ≠ Level1 已确认不健康——可能只是当前
                    # 回调忙、连接尚未就绪等暂态.这种场景下 fail-soft 到"等待
                    # Level2 恢复 + 持续探测"模式，而不是直接跳进 DEGRADED_OFFLINE
                    # 把系统拉到不可恢复状态.
                    logger.error("切换到 Level1 失败，进入等待 Level2 恢复模式")
                    self._start_upgrade_probe()
            except Exception:
                logger.exception("切换到 Level1 时异常，进入等待 Level2 恢复模式")
                self._start_upgrade_probe()
        else:
            logger.warning(
                "Level1 切换回调未注册，进入等待 Level2 恢复模式."
                "降级期间将持续探测 Level2 健康状态."
            )
            self._start_upgrade_probe()

        self._emit(DegradationEvent.DEGRADE_TRIGGERED)

    def _trigger_upgrade(self) -> None:
        with self._lock:
            if self._tier == QuoteTier.LEVEL2_PRIMARY:
                return
            old_tier = self._tier
            self._tier = QuoteTier.LEVEL2_PRIMARY
            self._last_upgrade_time = clock.wall_sec()
            self._level2_unhealthy_since = 0.0

        # MKT-04: 事件发射移出锁外（回调持锁执行死锁面根治）
        self._emit(DegradationEvent.UPGRADE_TRIGGERED, {"from": old_tier.value})

        if self._level2_switch is not None:
            try:
                self._level2_switch()
                logger.info("已恢复到 Level2 主行情源")
            except Exception:
                logger.exception("恢复到 Level2 时异常")
        else:
            logger.info("已恢复到 Level2 主行情源")

        self._stop_upgrade_probe()

    def _start_upgrade_probe(self) -> None:
        """启动后台线程，定期探测 Level2 是否恢复."""
        if self._upgrade_thread and self._upgrade_thread.is_alive():
            return
        if self._level2_health_check is None:
            return

        self._stop_event.clear()
        self._upgrade_thread = threading.Thread(
            target=self._upgrade_probe_loop,
            daemon=True,
            name="quote_upgrade_probe",
        )
        self._upgrade_thread.start()
        logger.info("Level2 恢复探测线程已启动（间隔 %.0f 秒）", self._upgrade_probe)

    def _stop_upgrade_probe(self) -> None:
        self._stop_event.set()
        thread = self._upgrade_thread
        # BUG-E2-308 (E 组二轮审计 2026-08-17): 升级探测线程成功路径会在自身
        # 线程内经 _trigger_upgrade 调到本方法 —— join(自己) 抛 RuntimeError,
        # 被探测循环 except 捕获后落「恢复探测失败」debug 日志 (实际已升级
        # 成功), 且 _upgrade_thread=None 清理被跳过。当前线程即探测线程时
        # 只 set 事件 + 清引用, 由探测循环自然退出。
        if thread and thread is not threading.current_thread():
            thread.join(timeout=5.0)
        self._upgrade_thread = None

    def _upgrade_probe_loop(self) -> None:
        while not self._stop_event.wait(timeout=self._upgrade_probe):
            if self._level2_health_check is None:
                break
            try:
                if self._level2_health_check():
                    logger.info("Level2 恢复探测成功，触发自动升级")
                    self.on_level2_healthy()
                    break
            except Exception:
                logger.debug("Level2 恢复探测失败，继续等待", exc_info=True)

    def get_status(self) -> dict[str, Any]:
        """返回当前降级状态（供 IPC/Web Monitor 查询）."""
        with self._lock:
            return {
                "tier": self._tier.value,
                "auto_degrade_enabled": self._auto_degrade,
                "degrade_count": self._degrade_count,
                "last_degrade_time": self._last_degrade_time,
                "last_upgrade_time": self._last_upgrade_time,
                "level2_unhealthy_seconds": (
                    clock.monotonic_sec() - self._level2_first_unhealthy
                    if self._level2_first_unhealthy > 0 and self._level2_unhealthy_since > 0
                    else 0.0
                ),
            }

    def stop(self) -> None:
        self._stop_upgrade_probe()
