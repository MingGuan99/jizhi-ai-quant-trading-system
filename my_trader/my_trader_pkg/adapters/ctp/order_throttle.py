"""CTP 下单频率限流(令牌桶)——防 ReqOrderInsert 高频/并发连发触发经纪商流控被拒/断线。

§审计 G1(清单外真实缺口):``connection.insert_order`` 是 ``ReqOrderInsert`` 的唯一咽喉
(同时覆盖 NT 多腿下单热路径与 Web 带外 close/reverse 路径),此前**全无节流**。CTP 报单
受经纪商侧流控(常见约每秒数单),高频/并发连发可能被柜台拒单**甚至断开会话**(灾难)。
本限流是**客户端侧主动配速**,把报单速率压在经纪商限制之下,避免触发其流控。

**默认关闭**(``max_per_sec <= 0`` → :meth:`try_acquire` 永远放行,零行为变更);运维按
经纪商实际报单频率限制经 ``CTP_ORDER_THROTTLE_PER_SEC`` / ``CTP_ORDER_THROTTLE_BURST``
opt-in(经 ``CtpExecClientConfig`` → ``CtpExecutionClient`` → ``CtpTraderConnection`` 透传,
同 ``subscribe_resume_mode`` 范式)。

**拒而不阻**:超额时 :meth:`try_acquire` 返回 ``False`` 让 ``insert_order`` 回 ``(False,
reason)`` 拒发本笔,**不**阻塞 executor 线程(阻塞会延迟发出过期价的陈旧单、且可能耗尽
NT 线程池)。被拒腿在 ``_submit_order`` 走既有失败处理:``sent==0`` 整单安全 REJECT;多腿
单若已有腿发出则不 REJECT 整单(缺口留对账,与现有部分发送处理一致)。

**线程安全**:insert_order 可能在 NT loop 的 executor 线程(``run_in_executor``)与紧急停机
扇出线程并发调用,故 token 账加锁。时钟用**单调钟**(``time.monotonic``,不受墙钟回拨影响),
可注入便于测试。
"""

from __future__ import annotations

import math
import threading
import time
from collections.abc import Callable


class OrderRateThrottle:
    """令牌桶限流器。``max_per_sec`` 为补充速率(令牌/秒),``burst`` 为桶容量(突发上限)。"""

    def __init__(
        self,
        max_per_sec: float,
        burst: int = 0,
        *,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._rate = max(0.0, float(max_per_sec))
        # 桶容量:未指定(<=0)时给 max(ceil(rate), 4)。下界 4 容纳常见多腿单(开平拆单
        # 最多约 3 腿,见 build_ctp_order_requests),避免**单笔订单的各腿**被限流劈成
        # 部分发送;又不致积累过大突发把限流形同虚设。
        if burst and burst > 0:
            self._capacity = float(burst)
        else:
            self._capacity = float(max(math.ceil(self._rate), 4))
        self._tokens = self._capacity
        self._monotonic = monotonic
        self._last = monotonic()
        self._lock = threading.Lock()

    @property
    def enabled(self) -> bool:
        """限流是否生效(``max_per_sec > 0``)。关闭时 try_acquire 永远放行。"""
        return self._rate > 0.0

    @property
    def rate(self) -> float:
        return self._rate

    @property
    def capacity(self) -> float:
        return self._capacity

    def try_acquire(self) -> bool:
        """取一个令牌,放行返回 ``True``,超额返回 ``False``。限流关闭(rate<=0)永远放行。"""
        if self._rate <= 0.0:
            return True
        with self._lock:
            now = self._monotonic()
            elapsed = max(0.0, now - self._last)  # 单调钟,理论不回退;max 兜底防注入钟回拨
            self._last = now
            self._tokens = min(self._capacity, self._tokens + elapsed * self._rate)
            if self._tokens >= 1.0:
                self._tokens -= 1.0
                return True
            return False


__all__ = ["OrderRateThrottle"]
