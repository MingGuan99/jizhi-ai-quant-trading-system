"""CTP 交易连接健康监视(断开/恢复跟踪 + 降级判定)——审计 G2 清单外真实缺口。

CTP SDK 内部自动重连(见 connection.py 重连链 + #489),但**持续重连失败**(网络长断/
认证失效/柜台维护)时,适配器此前只在 on_front_disconnected 记一条 log,上层无任何
「重连耗尽 → 降级 → 拒新单」可观测兜底:结算确认闸门只按 trading_day 判、断线期间仍放行
(它不知道连接已断),于是 insert_order 会一路把单发给已死的会话(ReqOrderInsert 静默失败/
回报丢失),策略无从感知。

本监视器:
- ``mark_disconnected``:on_front_disconnected 触发,记断开时刻 + 计数。
- ``mark_connected``:重登录后结算**重确认**触发(= 连接真恢复),清降级。
- ``is_degraded``:断开持续 ≥ ``degraded_after_sec`` 且未恢复 → True,供 insert_order 拒新单。
- ``snapshot``:连接/降级/断开计数/断开时长,供 Web 监控上报(可观测)。

**只观测、不重连**:绝不自己起第二条重连循环(SDK 已自动重连),避免与 #489 重连链
竞态(双重 Init / 重复登录 / SessionID 错乱)。**默认关闭**(``degraded_after_sec <= 0``
→ is_degraded 恒 False,不拒任何单,零行为变更);但断开计数/快照始终跟踪(白送可观测)。

线程安全:mark_* 在 NT loop 线程(SPI 经 dispatch_to_loop 投递),is_degraded/snapshot 在
insert_order 的 executor 线程读 → 全程 ``_lock`` 守护(避免 is_degraded 读 connected 与
断开时刻时撕裂)。时钟用单调钟(``time.monotonic``),可注入便于测试。
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable


class ConnectionHealthMonitor:
    """跟踪交易连接断开/恢复并判定降级(断开超阈值未恢复)。"""

    def __init__(
        self,
        degraded_after_sec: float = 0.0,
        *,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._threshold = max(0.0, float(degraded_after_sec))
        self._monotonic = monotonic
        self._lock = threading.Lock()
        # 乐观初始为已连(首连前 insert_order 另被结算闸门拦下,且无断开记录→不降级)。
        self._connected = True
        self._last_disconnect_mono: float | None = None
        self._disconnect_count = 0

    @property
    def enabled(self) -> bool:
        """降级拒单是否生效(``degraded_after_sec > 0``)。关闭时 is_degraded 恒 False。"""
        return self._threshold > 0.0

    def mark_disconnected(self) -> None:
        """记一次前置断开(on_front_disconnected 调)。"""
        with self._lock:
            self._connected = False
            self._last_disconnect_mono = self._monotonic()
            self._disconnect_count += 1

    def mark_connected(self) -> None:
        """记连接恢复(结算确认成功 = 登录+结算就绪,首连/重连都调)。"""
        with self._lock:
            self._connected = True
            self._last_disconnect_mono = None

    def _seconds_since_disconnect_locked(self) -> float | None:
        if self._last_disconnect_mono is None:
            return None
        return max(0.0, self._monotonic() - self._last_disconnect_mono)

    def is_degraded(self) -> bool:
        """断开持续 ≥ 阈值且未恢复 → True。阈值<=0(关闭)恒 False。"""
        if self._threshold <= 0.0:
            return False
        with self._lock:
            if self._connected:
                return False
            elapsed = self._seconds_since_disconnect_locked()
            return elapsed is not None and elapsed >= self._threshold

    def degraded_reason(self) -> str | None:
        """降级则返回拒单原因片段(含断开时长),否则 ``None``。

        **单次加锁原子**取"是否降级 + 断开时长"——避免调用方先 is_degraded() 再
        seconds_since_disconnect() 两次加锁间被 mark_connected 插入致日志显示 "0s"。
        关闭(阈值<=0)走无锁快速短路。
        """
        if self._threshold <= 0.0:
            return None
        with self._lock:
            if self._connected:
                return None
            elapsed = self._seconds_since_disconnect_locked()
            if elapsed is None or elapsed < self._threshold:
                return None
            return f"前置断开 {elapsed:.0f}s 未恢复"

    def seconds_since_disconnect(self) -> float | None:
        with self._lock:
            return self._seconds_since_disconnect_locked()

    def snapshot(self) -> dict[str, object]:
        """供 Web 监控上报的健康快照(始终可用,与是否启用降级无关)。"""
        with self._lock:
            elapsed = self._seconds_since_disconnect_locked()
            degraded = (
                self._threshold > 0.0
                and not self._connected
                and elapsed is not None
                and elapsed >= self._threshold
            )
            return {
                "connected": self._connected,
                "degraded": degraded,
                "disconnect_count": self._disconnect_count,
                "seconds_since_disconnect": elapsed,
                "degraded_after_sec": self._threshold,
            }


__all__ = ["ConnectionHealthMonitor"]
