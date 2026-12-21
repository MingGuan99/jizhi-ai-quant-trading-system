"""DLQ 事件告警 cb 适配器（S-005 PR3 修复, 2026-05）.

把 ``EventDLQ`` 的 ``alert_cb`` 桥接到 ``alert_notifier.send_alert``，
让事件入队 / 容量溢出 / 重试上限丢弃都自动触发告警通道.

告警级别 / 文案
---------------
- 入队（普通失败事件）：``warning``，title=``DLQ 事件入队 [type/coid]``
- 容量溢出（``entry["overflow_dropped"]``）：``critical``，title=``DLQ 事件已丢弃-容量溢出 ...``
- 丢弃（``entry["drop_reason"]``，按真实 reason 分类，见 ``_DROP_REASON_LABELS``）：``critical``

抑流
----
- 入队告警按 ``(event_type, client_order_id)`` 60s 抑流：
  防止单次 DLQ 突发（如批量行情解析失败）瞬间刷爆 Slack / 邮件通道.
- 丢弃类告警（``critical``）不抑流：每条都重要，且对单个 entry 只触发一次.

注意 ``AlertNotifier`` 自身另有 5min ``(category:title)`` 去重；title 已包含
``coid`` 保证不同事件不被它合并；同 coid 实际抑流窗口为两者较大者.
"""

from __future__ import annotations

import atexit
import logging
import threading
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor

from my_trader_pkg.common.clock import clock

logger = logging.getLogger("hx.huaxin.dlq.alerts")

_DEFAULT_ENQUEUE_THROTTLE_NS = 60 * 1_000_000_000  # 60s
_THROTTLE_PRUNE_THRESHOLD = 10_000  # dict 超过该规模后顺手清理过期项

# 告警发送线程池 (2026-09-15 T3 审计, P1): dlq_alert_cb 的调用方是 xt 交易回调
# 线程 (xttrader_callback._on_order_safe → enqueue → 本回调), 同步串行 6 渠道
# urllib (每渠道 10s / email 30s) 最坏 ~80s 阻塞回报处理。发送挪到有界后台线程;
# 线程数 2 已够 (入口侧有 60s 抑流 + critical 不抑流但量小), 队列自然背压。
_ALERT_SENDER_WORKERS = 2
_alert_executor: ThreadPoolExecutor | None = None
_alert_executor_lock = threading.Lock()

# D-4（共享适配层审计，2026-09-17）：ThreadPoolExecutor 的 work queue 是**无界**的，
# 「队列自然背压」只对**消费者**成立 —— webhook 全故障时每个任务最坏占住 worker ~80s，
# 而入队速率不受限 ⇒ 待处理任务可无界积压（内存 + 退出时解释器 drain 队列最坏 hang）。
# 处置（不改投递语义，仅加两层护栏）：
#   ① 待处理数超 _MAX_PENDING_ALERTS 即**丢弃并计数**（告警本身是 best-effort 观测面，
#      宁可丢观测也不把交易回调线程/内存拖垮）；丢弃每 _ALERT_DROP_WARN_EVERY 次警示一条；
#   ② 进程退出时 atexit 调 shutdown(wait=False, cancel_futures=True) —— 只取消**未启动**任务，
#      不阻塞解释器退出（正常态无行为变化）。
_MAX_PENDING_ALERTS = 256
_ALERT_DROP_WARN_EVERY = 1000

_pending_alerts = 0
_dropped_alerts = 0
_pending_lock = threading.Lock()


def alert_pool_stats() -> dict[str, int]:
    """告警线程池观测面（运维/测试可读）：待处理数、累计丢弃数、上限。"""
    with _pending_lock:
        return {
            "pending": _pending_alerts,
            "dropped": _dropped_alerts,
            "max_pending": _MAX_PENDING_ALERTS,
        }


def _get_alert_executor() -> ThreadPoolExecutor:
    global _alert_executor
    if _alert_executor is None:
        with _alert_executor_lock:
            if _alert_executor is None:
                _alert_executor = ThreadPoolExecutor(
                    max_workers=_ALERT_SENDER_WORKERS,
                    thread_name_prefix="dlq-alert-sender",
                )
    return _alert_executor


def _submit_alert(fn: Callable[[], None]) -> bool:
    """把告警发送投到后台池，**有界**（D-4）。

    Returns:
        True = 已提交；False = 因待处理数超 ``_MAX_PENDING_ALERTS`` 被丢弃（仅计数，
        交易回调路径不受影响）。
    """
    global _pending_alerts, _dropped_alerts
    with _pending_lock:
        if _pending_alerts >= _MAX_PENDING_ALERTS:
            _dropped_alerts += 1
            dropped_total = _dropped_alerts
            over_cap = True
        else:
            _pending_alerts += 1
            over_cap = False
    if over_cap:
        if dropped_total == 1 or dropped_total % _ALERT_DROP_WARN_EVERY == 0:
            logger.error(
                "DLQ 告警发送积压已达上限 %d，本条及后续丢弃（webhook 疑似全部故障）: "
                "累计丢弃=%d。告警为 best-effort 观测面，丢弃不阻塞交易回调；"
                "请检查 alert_notifier 渠道可用性",
                _MAX_PENDING_ALERTS,
                dropped_total,
            )
        return False

    ran = False

    def _run() -> None:
        global _pending_alerts
        nonlocal ran
        ran = True
        try:
            fn()
        finally:
            with _pending_lock:
                _pending_alerts -= 1

    def _on_alert_future_done(fut: Future[None]) -> None:
        """**未运行即结束**的告警必须归还槽位并计入丢弃（C-04，2026-09-17 清账）。

        关停期 ``shutdown(cancel_futures=True)`` 取消的 future **从不执行** ``_run``
        ⇒ 旧实现的 `finally` 永不触发，后果有二：
        ① ``pending`` 永久虚高（``alert_pool_stats()`` 失真）；
        ② 被取消的告警既不进 ``dropped`` 也无任何告警 —— 退出后的观测面看起来
        **比实际更干净**，把「丢掉且无留痕」这一原缺陷藏得更深（本项由独立盲审
        在另一版实现上抓出，回扫发现已合入版本同样存在）。
        """
        global _dropped_alerts, _pending_alerts
        if ran:
            return
        with _pending_lock:
            if _pending_alerts > 0:
                _pending_alerts -= 1
            _dropped_alerts += 1
            dropped_total = _dropped_alerts
        logger.warning(
            "DLQ 告警未发送即结束（关停窗口内被取消）: 本条计入丢弃, 累计丢弃/取消=%d",
            dropped_total,
        )

    try:
        fut = _get_alert_executor().submit(_run)
    except Exception:
        # 槽位必须归还，否则 pending 单向泄漏直至封顶（新引入的隐性失败模式）。
        # 异常**不吞**：与改前实现一致（master 原为裸 ``submit()``，同样让 submit
        # 异常传播），也避免把「投递失败」折叠成静默的 falsey 返回
        # （fail_open_returns 债务形态）。
        with _pending_lock:
            _pending_alerts -= 1
        raise
    fut.add_done_callback(_on_alert_future_done)
    return True


def _shutdown_alert_executor(wait: bool = False) -> None:
    """幂等关停告警池（D-4）：只取消**未启动**任务 + 不等待，避免解释器退出时 drain 队列挂住。

    由 ``atexit`` 注册；测试可直接调用（第二次调用为 no-op）。

    C-04（2026-09-17 清账）：关停时若仍有待发，先打一条 WARNING ——
    被取消的那些由 ``_on_alert_future_done`` 计入 ``dropped``，
    **「取消」不再是无痕的静默丢失**。

    ``wait=True``（2026-09-30 L3 分块假红收口）：**测试收尾专用** ——
    ``wait=False`` 只发停止信号，worker 线程可能在**下一个用例**的
    ``threading.enumerate()`` 时仍存活（``tests/test_component_hft_engine_startup.py::
    test_engine_shutdown_clean_no_zombie_threads`` 分片报 ``dlq-alert-sender_0`` 实证）。
    ``wait=True`` join 完 worker 后才返回；生产 ``atexit`` 路径保持 ``wait=False``
    不变（解释器退出阶段不得等待网络 IO）。
    """
    global _alert_executor
    with _alert_executor_lock:
        ex = _alert_executor
        _alert_executor = None
    if ex is None:
        return
    with _pending_lock:
        pending_at_shutdown = _pending_alerts
    if pending_at_shutdown:
        logger.warning(
            "DLQ 告警池关停：仍有 %d 笔待发 —— 未启动的将被取消并计入丢弃"
            "（退出路径不等待网络 IO, 故不保证送达）",
            pending_at_shutdown,
        )
    try:
        ex.shutdown(wait=wait, cancel_futures=True)
    except Exception:
        logger.debug("DLQ 告警池关停异常（non-fatal）", exc_info=True)


atexit.register(_shutdown_alert_executor)


class _DLQAlertThrottle:
    """按 ``(event_type, client_order_id)`` 抑流入队告警，线程安全."""

    __slots__ = ("_last_sent", "_lock", "_time_provider", "_window_ns")

    def __init__(
        self,
        window_ns: int = _DEFAULT_ENQUEUE_THROTTLE_NS,
        time_provider: Callable[[], int] = clock.monotonic_ns,
    ) -> None:
        self._window_ns = window_ns
        self._last_sent: dict[tuple[str, str], int] = {}
        self._lock = threading.Lock()
        self._time_provider = time_provider

    def should_send(self, event_type: str, client_order_id: str) -> bool:
        """若该 key 距上次发送已 ≥ window 则放行（并刷新时间戳），否则抑流."""
        key = (event_type, client_order_id)
        now_ns = self._time_provider()
        with self._lock:
            last = self._last_sent.get(key)
            if last is not None and now_ns - last < self._window_ns:
                return False
            self._last_sent[key] = now_ns
            if len(self._last_sent) > _THROTTLE_PRUNE_THRESHOLD:
                self._prune_expired_locked(now_ns)
            return True

    def _prune_expired_locked(self, now_ns: int) -> None:
        cutoff = now_ns - 2 * self._window_ns
        expired = [k for k, ts in self._last_sent.items() if ts < cutoff]
        for k in expired:
            del self._last_sent[k]


_DEFAULT_THROTTLE: _DLQAlertThrottle | None = None
_DEFAULT_THROTTLE_LOCK = threading.Lock()

# AC-10（本审计 2026-09-15）：drop_reason → (标题短名, 详情) 映射。
# 旧实现对四种非容量溢出 reason 一律显示「已丢弃-重试上限 / 丢弃原因: 达重试上限」，
# 运维误读「重试尽了」而压低「事件可能本可恢复被丢弃」的核对紧急度。
_DROP_REASON_LABELS: dict[str, tuple[str, str]] = {
    "max_retries_exceeded": ("重试上限", "达重试上限"),
    "missing_retry_fn": ("缺失重试闭包", "缺少 retry_fn，事件无法重放（可能本可恢复）"),
    "cancelled_during_dispatch": ("关停回灌失败", "关停窗口内 cancel 回灌失败"),
    "dispatch_exception": ("派发异常", "worker 派发外层异常兜底"),
}


def _get_default_throttle() -> _DLQAlertThrottle:
    global _DEFAULT_THROTTLE
    if _DEFAULT_THROTTLE is None:
        with _DEFAULT_THROTTLE_LOCK:
            if _DEFAULT_THROTTLE is None:
                _DEFAULT_THROTTLE = _DLQAlertThrottle()
    return _DEFAULT_THROTTLE


def dlq_alert_cb(
    entry: dict,
    *,
    throttle: _DLQAlertThrottle | None = None,
    sender: Callable[..., dict] | None = None,
) -> None:
    """适配 ``EventDLQ`` 的 ``alert_cb`` 签名 → 决定级别 / 文案 → 必要时抑流 → 发送告警.

    Args:
        entry: ``EventDLQ`` 写入的事件字典（含 ``event_type`` / ``client_order_id`` /
            ``payload`` / ``error`` / 可选 ``overflow_dropped`` / ``drop_reason``）.
        throttle: 抑流器实例；默认走全局单例，测试可注入 fake-clock 版本.
        sender: 发送函数（签名同 ``alert_notifier.send_alert``）；默认延迟 import
            生产实现，测试可注入 mock 隔离副作用.
    """
    event_type = str(entry.get("event_type", "?"))
    coid = str(entry.get("client_order_id", "?"))
    error_str = str(entry.get("error", ""))[:200]
    # None / 非法值不得让 critical 告警在 EventDLQ 的 except 里静默丢（R4-F4-K-RELIAB-01）
    raw_retry = entry.get("retry_count", 0)
    try:
        retry_count = int(raw_retry) if raw_retry is not None else 0
    except (TypeError, ValueError, OverflowError):
        retry_count = 0

    overflow = bool(entry.get("overflow_dropped"))
    drop_reason = entry.get("drop_reason")

    if overflow or drop_reason:
        if overflow:
            title = f"DLQ 事件已丢弃-容量溢出 [{event_type}/{coid}]"
            reason_line = "丢弃原因: 容量溢出（DLQ 已满，丢弃最旧事件）"
        else:
            # AC-10：按真实 drop_reason 分类（未知 reason 原样透传，不冒充重试上限）
            label, detail = _DROP_REASON_LABELS.get(
                str(drop_reason), (str(drop_reason), str(drop_reason))
            )
            title = f"DLQ 事件已丢弃-{label} [{event_type}/{coid}]"
            reason_line = f"丢弃原因: {detail} ({drop_reason})"
        message = (
            f"事件类型: {event_type}\n"
            f"client_order_id: {coid}\n"
            f"{reason_line}\n"
            f"最后错误: {error_str}\n"
            f"已重试: {retry_count}"
        )
        level = "critical"
    else:
        active_throttle = throttle if throttle is not None else _get_default_throttle()
        if not active_throttle.should_send(event_type, coid):
            return
        title = f"DLQ 事件入队 [{event_type}/{coid}]"
        message = (
            f"事件类型: {event_type}\n"
            f"client_order_id: {coid}\n"
            f"错误: {error_str}\n"
            f"已重试: {retry_count}"
        )
        level = "warning"

    active_sender: Callable[..., dict]
    if sender is None:
        from my_trader_pkg.adapters.alert_notifier import send_alert as _send_alert

        active_sender = _send_alert
    else:
        active_sender = sender

    def _send_in_background() -> None:
        try:
            active_sender(
                title=title,
                message=message,
                level=level,
                category="trading.dlq",
            )
        except Exception:
            logger.exception(
                "DLQ 告警发送失败（non-fatal）: type=%s coid=%s level=%s",
                event_type,
                coid,
                level,
            )

    # P1 (2026-09-15): 调用线程是交易回调线程, 外部网络 IO (webhook 超时串行)
    # 不得阻塞它 —— fire-and-forget 到有界后台线程池。
    # D-4 (2026-09-17): 改经 ``_submit_alert`` —— 待处理数有界 + 丢弃计数 + 退出不 drain。
    _submit_alert(_send_in_background)


__all__ = ["_DLQAlertThrottle", "alert_pool_stats", "dlq_alert_cb"]
