"""D-12a/b: 行情负荷速率指标 —— EWMA gauge 起用 + 预算预警 watchdog.

设计: docs/行情热路径修复设计集_20260831.md §12 (六进程全推成本量化与运营)

- 生产者: xtdata_client 每 tick / 全推回调各调一次 note_tick / note_whole_callback
  (进程级 int 自增, ~100ns 量级, 不在热路径做任何 IO).
- 报告线程 (daemon, 惰性启动): 250ms 节流写 gauge ——
  ``hx_tick_rate_per_sec`` (EWMA α=0.05) / ``hx_whole_cb_rate_per_sec`` /
  ``hx_tick_rate_peak_60s`` (60s 滚动峰) / ``hx_arrival_rate_per_sec`` (起用
  死 gauge, = tick 速率) / ``hx_subscribed_symbols_gauge`` (订阅视图规模).
- 预算预警 (D-12b): 单进程速率超 MT_TICK_RATE_WARN (默认 8000/s) 记 WARNING,
  超 MT_TICK_RATE_CRIT (默认 12000/s) 记 ERROR + alert_notifier.send_alert
  (webhook 缺配自动静默). 冷却窗口 5 分钟复用 stale 监控同量级, 防刷屏.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import deque

from my_trader_pkg.env_utils import env_float

logger = logging.getLogger(__name__)

_REPORT_INTERVAL_SEC = 0.25  # 设计: 250ms 节流写
_EWMA_ALPHA = 0.05  # 设计: α=0.05
_PEAK_WINDOW_SEC = 60.0
_ALERT_COOLDOWN_SEC = 300.0  # 5min, 与 _STALE_BACKOFF_MIN_SEC 同量级

_tick_count = 0
_whole_cb_count = 0
_lock = threading.Lock()
_reporter_started = False
_reporter_thread: threading.Thread | None = None
_stop_event = threading.Event()
_subscriptions_view: set[str] | None = None
_ewma_tick_rate: float = 0.0
_ewma_whole_rate: float = 0.0
_peak_window: deque[tuple[float, float]] = deque()  # (mono_ts, rate)
_last_alert_ts: float = 0.0
#: CMNA-02: CRIT 档独立冷却时间戳（不被 WARN 档占用抑制）
_last_crit_alert_ts: float = 0.0


def note_tick(n: int = 1) -> None:
    """热路径计数 (每转换一条 tick 调一次; 首次调用惰性启动报告线程)."""
    global _tick_count, _reporter_started
    _tick_count += n
    if not _reporter_started:
        with _lock:
            if not _reporter_started:
                _reporter_started = True
                _start_reporter_locked()


def note_whole_callback(n: int = 1) -> None:
    """全推 SDK 回调计数 (每批回调调一次)."""
    global _whole_cb_count
    _whole_cb_count += n


def set_subscriptions_view(view: set[str] | None) -> None:
    """注册订阅集共享视图 (adapter 权威源 mutable view, 零拷贝)."""
    global _subscriptions_view
    _subscriptions_view = view


def _start_reporter_locked() -> None:
    global _reporter_thread
    _reporter_thread = threading.Thread(
        target=_reporter_loop, name="hx_tick_rate_metrics", daemon=True
    )
    _reporter_thread.start()


def _reporter_loop() -> None:
    global _tick_count, _whole_cb_count, _ewma_tick_rate, _ewma_whole_rate, _last_alert_ts
    prev_tick = _tick_count
    prev_cb = _whole_cb_count
    prev_mono = time.monotonic()
    while True:
        # 24h 审计 20260908 午间轮: 事件等待替代裸 sleep —— stop_reporter 置位后
        # 线程 ≤250ms 内退出 (旧形态无限循环, 嵌入式/测试进程内永不回收).
        if _stop_event.wait(_REPORT_INTERVAL_SEC):
            return
        now_mono = time.monotonic()
        elapsed = max(1e-6, now_mono - prev_mono)
        cur_tick = _tick_count
        cur_cb = _whole_cb_count
        tick_rate = max(0.0, (cur_tick - prev_tick) / elapsed)
        cb_rate = max(0.0, (cur_cb - prev_cb) / elapsed)
        prev_tick, prev_cb, prev_mono = cur_tick, cur_cb, now_mono

        # EWMA (窗口间一阶递推)
        _ewma_tick_rate += _EWMA_ALPHA * (tick_rate - _ewma_tick_rate)
        _ewma_whole_rate += _EWMA_ALPHA * (cb_rate - _ewma_whole_rate)

        # 60s 滚动峰 —— deque 增删与 snapshot_for_test 的锁内迭代互斥
        # (旧形态报告线程无锁 append, 并发快照可抛 deque 迭代中变更).
        with _lock:
            _peak_window.append((now_mono, tick_rate))
            cutoff = now_mono - _PEAK_WINDOW_SEC
            while _peak_window and _peak_window[0][0] < cutoff:
                _peak_window.popleft()
            peak = max((r for _, r in _peak_window), default=0.0)

        _write_gauges(_ewma_tick_rate, _ewma_whole_rate, peak)
        _budget_watchdog(_ewma_tick_rate, now_mono)


def _write_gauges(tick_rate: float, cb_rate: float, peak: float) -> None:
    try:
        from my_trader_pkg.adapters.common.metric_helper import get_registry

        reg = get_registry()
        if reg is None:
            return
        reg.hx_tick_rate_per_sec.set(round(tick_rate, 2))
        reg.hx_whole_cb_rate_per_sec.set(round(cb_rate, 2))
        reg.hx_tick_rate_peak_60s.set(round(peak, 2))
        # 起用既有死 gauge (面板已挂恒 0)
        reg.hx_arrival_rate_per_sec.set(round(tick_rate, 2))
        view = _subscriptions_view
        reg.hx_subscribed_symbols_gauge.set(float(len(view)) if view is not None else 0.0)
    except Exception as e:  # 指标面任何故障不影响行情主链
        logger.debug("tick_rate_metrics gauge 写入失败 (忽略): %r", e)


def _budget_watchdog(tick_rate: float, now_mono: float) -> None:
    """D-12b: 单进程速率预算预警 (warn/crit + 冷却).

    CMNA-02 (anchor-wave3): WARN 与 CRIT **各持独立冷却时间戳** —— 旧实现
    共享单一 ``_last_alert_ts``，速率爬升场景（先超 WARN 后冲 CRIT）中 CRIT
    被 WARN 占用的冷却整 5 分钟静默抑制，与 AW-5「CRIT 按 critical 发送、
    不受静默限制」的修复意图相悖（名为 CRIT 实被自身冷却吞掉）。
    """
    global _last_alert_ts, _last_crit_alert_ts
    warn = env_float("MT_TICK_RATE_WARN", 8000.0)
    crit = env_float("MT_TICK_RATE_CRIT", 12000.0)
    if tick_rate < warn:
        return
    if tick_rate >= crit:
        # CRIT 档只受 crit 自身冷却（不被 WARN 占用抑制）
        if now_mono - _last_crit_alert_ts < _ALERT_COOLDOWN_SEC:
            return
        _last_crit_alert_ts = now_mono
        logger.error(
            "行情负荷超 CRIT 预算: %.0f tick/s ≥ %d (warn=%d) —— 引擎接近过载, "
            "检查订阅规模/全推白名单",
            tick_rate,
            int(crit),
            int(warn),
        )
        # AW-5（告警接线审计 2026-09-16）：CRIT 档此前按默认 warning 级发送 ——
        # 会被「非交易时段静默 + 300s 去重」双重吞掉，名为 CRIT 实不可达。
        # 引擎过载是进程级风险，按 critical 发送（不受时段静默限制）。
        _try_send_alert(
            f"[CRIT] 行情负荷超预算: {tick_rate:.0f} tick/s ≥ {int(crit)} "
            f"(warn={int(warn)}), 引擎接近过载",
            level="critical",
        )
        return
    if now_mono - _last_alert_ts < _ALERT_COOLDOWN_SEC:
        return
    _last_alert_ts = now_mono
    logger.warning(
        "行情负荷超 WARN 预算: %.0f tick/s ≥ %d (crit=%d)",
        tick_rate,
        int(warn),
        int(crit),
    )


def _try_send_alert(text: str, level: str = "warning") -> None:
    """经既有 alert_notifier 多渠道投递 (webhook 缺配自动静默, 不抛)."""
    try:
        from my_trader_pkg.adapters.alert_notifier import send_alert

        send_alert(text, level=level)
    except Exception as e:
        logger.debug("预算预警 alert 投递失败 (忽略): %r", e)


def stop_reporter() -> None:
    """停止报告线程并复位惰性启动状态 (测试/嵌入式生命周期; 生产进程退出
    由 daemon 回收). 可安全重复调用; 后续 note_tick 惰性重启."""
    global _reporter_started, _reporter_thread
    _stop_event.set()
    t = _reporter_thread
    if t is not None and t.is_alive():
        t.join(timeout=2.0)
    _reporter_started = False
    _reporter_thread = None
    _stop_event.clear()


def snapshot_for_test() -> dict[str, float]:
    """测试观测面: 当前 EWMA/峰值/计数."""
    with _lock:
        return {
            "tick_count": float(_tick_count),
            "whole_cb_count": float(_whole_cb_count),
            "ewma_tick_rate": round(_ewma_tick_rate, 3),
            "ewma_whole_rate": round(_ewma_whole_rate, 3),
            "peak": max((r for _, r in _peak_window), default=0.0),
        }


def reset_for_test() -> None:
    """测试隔离: 复位全部模块级状态 (报告线程保持运行, 只清数据)."""
    global _tick_count, _whole_cb_count, _ewma_tick_rate, _ewma_whole_rate
    global _peak_window, _last_alert_ts, _subscriptions_view
    with _lock:
        _tick_count = 0
        _whole_cb_count = 0
        _ewma_tick_rate = 0.0
        _ewma_whole_rate = 0.0
        _peak_window = deque()
        _last_alert_ts = 0.0
        _subscriptions_view = None


def thresholds_for_test() -> tuple[float, float]:
    return (env_float("MT_TICK_RATE_WARN", 8000.0), env_float("MT_TICK_RATE_CRIT", 12000.0))


__all__ = [
    "note_tick",
    "note_whole_callback",
    "reset_for_test",
    "set_subscriptions_view",
    "snapshot_for_test",
    "stop_reporter",
    "thresholds_for_test",
]
