# 从 execution.py 抽出（B-10 收敛，第 1 轮）
"""B-10：metrics_server 散落调用收敛模块.

历史背景：
  - C-06-followup 首批收敛了 execution 子系统 6 个指标 + do_audit；
  - 但行情 / IPC / Worker / engine_assembly 等 13 个模块仍有直接
    ``from metrics_server import registry as _m`` 的散落埋点，
    每个调用点都重复 try/except 处理 metrics_server 不可用情形.

本模块提供**命名函数**入口，把散落的指标埋点集中：

执行子系统（C-06-followup 已有）：
- :func:`inc_terminal_post_event`     — 终态后回报触发对账（N-26）
- :func:`set_strategy_submit_latency` — 提交延迟 P99
- :func:`inc_cancel_revert`           — 撤单失败回退预扣（N-01）
- :func:`inc_modify_cancel_timeout`   — modify 撤单超时（R-02）
- :func:`inc_feed_state_violation`    — FeedState 非法转换（N-17）
- :func:`inc_callback_attach_failed`  — Python::try_attach 失败（N-23 配套）

行情子系统（B-10 新增）：
- :func:`inc_quotes_dropped`          — 行情队列满丢弃
- :func:`inc_quotes_dropped_breaker`  — 熔断器 OPEN 丢弃行情
- :func:`set_feed_state`              — FeedState 状态切换（含 NT 风格）
- :func:`inc_failover`                — L1↔L2 切换计数
- :func:`set_tick_convert_latency`    — tick 转换延迟 P99
- :func:`set_reconnect_duration`      — 重连恢复耗时
- :func:`inc_reconcile_no_subscriber` — 对账无订阅者
- :func:`inc_clock_jump`              — NTP 时钟跳变
- :func:`inc_reconnect`               — 断线/登录失败重连计数
- :func:`inc_order_report_construct_failed` — 订单回报构造失败
- :func:`inc_trade_report_construct_failed` — 成交回报构造失败
- :func:`inc_batch_dropped`           — 批处理器队列满丢弃

Worker 进程（B-10 新增）：
- :func:`set_worker_ipc_connected`    — Worker IPC 连接状态
- :func:`inc_worker_ipc_reconnects`   — Worker IPC 重连计数
- :func:`inc_worker_intents_sent`     — Worker intent 发送结果
- :func:`observe_worker_dispatch_latency` — Worker 分发延迟

IPC 服务端（B-10 新增）：
- :func:`inc_ipc_l2_restricted_discarded`  — L2 合规丢弃
- :func:`inc_ipc_quote_filtered_discarded` — 行情过滤丢弃
- :func:`inc_ipc_events_published`         — IPC 事件发布计数
- :func:`set_ipc_event_clients`            — IPC 事件客户端数
- :func:`set_ipc_event_journal_segments`   — IPC 日志段数
- :func:`set_ipc_event_journal_size_bytes` — IPC 日志字节数
- :func:`inc_ipc_command_handled`          — IPC 命令处理计数
- :func:`inc_ipc_event_drop`               — IPC 事件丢弃计数
- :func:`set_ipc_event_ack_lag`            — IPC ACK 滞后

审计 / DLQ：
- DLQ 积压/计数指标由 ``adapters/common/event_dlq.py`` 状态转移幂等同步
  （AW-4，2026-09-16），不再经 helper 手工递增。

通用：
- :func:`get_registry`                — 获取 registry 引用（批量采集用）
- :func:`do_audit`                    — 统一审计写入入口

所有函数对 ``metrics_server`` 不可用静默忽略，调用方无需额外 try/except.

复用 nautilus_trader 原生能力的考量：
    NT 的 ``Component.metrics`` 提供基础指标接口，但本系统的指标主要走
    ``metrics_server`` 自研注册表（含 prometheus exposition、自定义柱状图等），
    NT 内置不能满足；保留自研但通过本模块统一调用入口.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def _try_get_registry() -> Any:
    """尝试拿到 metrics_server.registry；失败返回 None（调用方静默忽略）."""
    try:
        import my_trader_pkg.common.metrics_server as _ms

        return _ms.registry
    except Exception:
        return None


def get_registry() -> Any:
    """获取 metrics_server.registry 引用；失败返回 None.

    仅供 engine_assembly 等需要批量访问多个 metric 的场景使用；
    单个指标操作应优先使用本模块的命名函数.
    """
    return _try_get_registry()


def _metric_call(attr: str, method: str, *args: Any, _hasattr: bool = False) -> None:
    """统一指标调用入口（回灌 clean fa413fb72 实现，修 #613 三方合并丢失）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if _hasattr and not hasattr(reg, attr):
            return
        metric = getattr(reg, attr)
        getattr(metric, method)(*args)
    except Exception:
        logger.debug("[metric_helper] %s.%s 失败 (non-fatal)", attr, method, exc_info=True)


# ── 订单执行指标（#613 三方合并丢失，回灌 clean fa413fb72:335-350）──
# execution.py 的 _record_order_rtt / _inc_order_submit_metric / _inc_risk_breach_metric /
# _inc_order_reject_metric 调用这些；缺失会致柜台拒单事件静默丢失（AttributeError 被吞）。


def observe_order_rtt(rtt_ms: float, status_label: str) -> None:
    _metric_call("huaxin_order_rtt_ms", "observe", rtt_ms, status_label)


def inc_order_submit_total(result: str) -> None:
    _metric_call("order_submit_total", "inc", result)


def inc_risk_breach_total(guard_type: str) -> None:
    _metric_call("risk_breach_total", "inc", guard_type)


def inc_order_reject_total(reason: str) -> None:
    _metric_call("order_reject_total", "inc", reason[:64] if reason else "unknown")


def inc_drain_notifier_overwrite() -> None:
    _metric_call("huaxin_drain_notifier_overwrite_total", "inc", _hasattr=True)


# ── 行情/重连告警计数(#613 三方合并丢失, 回灌)──────────────────────
# 调用点 import 这些函数; 缺失会让 quote_tick / connection_manager 的告警分支在运行期
# 直接 ImportError(精度回退未注入 / 重连无 event loop / 重连派发失败)。与
# inc_drain_notifier_overwrite 同款防御式: registry 未注册该 metric 则 no-op。


def inc_precision_fallback_used() -> None:
    """quote_tick: instrument 精度未注入, 退回默认精度的告警计数."""
    _metric_call("huaxin_precision_fallback_used_total", "inc", _hasattr=True)


def inc_reconcile_no_event_loop() -> None:
    """connection_manager: 重连后对账时 LiveDataEngine event loop 缺失的告警计数."""
    _metric_call("huaxin_reconcile_no_event_loop_total", "inc", _hasattr=True)


def inc_reconcile_dispatch_failed() -> None:
    """connection_manager: 重连后对账派发到 ExecutionClient 失败的告警计数."""
    _metric_call("huaxin_reconcile_dispatch_failed_total", "inc", _hasattr=True)


# ── 执行子系统（C-06-followup 已有） ──────────────────────────────


def inc_terminal_post_event() -> None:
    """N-26：终态订单收到不同状态回报计数."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.huaxin_terminal_post_event_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_terminal_post_event 失败 (non-fatal)", exc_info=True)


def set_strategy_submit_latency(elapsed_ns: int) -> None:
    """记录从行情到达到下单完成的端到端延迟 P99（纳秒）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.strategy_submit_order_latency_p99_ns.set(int(elapsed_ns))
    except Exception:
        logger.debug("[metric_helper] set_strategy_submit_latency 失败", exc_info=True)


def inc_cancel_revert() -> None:
    """N-01：撤单 acquire 后柜台失败/异常时的回退计数."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.huaxin_cancel_revert_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_cancel_revert 失败", exc_info=True)


def inc_modify_cancel_timeout() -> None:
    """R-02：modify 撤单超时计数."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.modify_cancel_timeout_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_modify_cancel_timeout 失败", exc_info=True)


def inc_feed_state_violation() -> None:
    """N-17：FeedState 非法转换计数."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.huaxin_feed_state_violation_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_feed_state_violation 失败", exc_info=True)


def inc_callback_attach_failed() -> None:
    """N-23 配套：Python::try_attach 失败计数（Rust 侧调用此 metric 的对偶）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.huaxin_callback_attach_failed_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_callback_attach_failed 失败", exc_info=True)


# ── 行情子系统（B-10 新增） ──────────────────────────────────────


def inc_quotes_dropped() -> None:
    """行情队列满丢弃计数（data_client）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.huaxin_quotes_dropped_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_quotes_dropped 失败", exc_info=True)


def inc_quotes_dropped_breaker() -> None:
    """熔断器 OPEN 时丢弃行情计数（data_client M-14）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_quotes_dropped_breaker_total"):
            reg.huaxin_quotes_dropped_breaker_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_quotes_dropped_breaker 失败", exc_info=True)


def set_feed_state(new_state_value: str, all_state_values: list[str]) -> None:
    """FeedState 状态切换 — 把当前 state label 置 1、其它置 0.

    Parameters
    ----------
    new_state_value : str
        当前 FeedState 的 .value（如 ``"L2_CONNECTED"``）
    all_state_values : list[str]
        所有 FeedState 枚举值的 .value 列表
    """
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_feed_state"):
            for sv in all_state_values:
                reg.huaxin_feed_state.set(1.0 if sv == new_state_value else 0.0, sv)
    except Exception:
        logger.debug("[metric_helper] set_feed_state 失败", exc_info=True)


def set_nt_state(current_nt_label: str) -> None:
    """NT 风格 ComponentState 状态切换（dual_data_client FO-3 阶段 D）.

    Parameters
    ----------
    current_nt_label : str
        当前 NT 状态标签（如 ``"RUNNING"``）
    """
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_nt_state"):
            for nt_label in (
                "INITIALIZED",
                "STARTING",
                "RUNNING",
                "STOPPING",
                "STOPPED",
                "DEGRADING",
                "DEGRADED",
                "FAULTING",
                "FAULTED",
            ):
                reg.huaxin_nt_state.set(1.0 if nt_label == current_nt_label else 0.0, nt_label)
    except Exception:
        logger.debug("[metric_helper] set_nt_state 失败", exc_info=True)


def inc_failover(reason: str) -> None:
    """L1↔L2 切换计数（dual_data_client）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_failover_total"):
            reg.huaxin_failover_total.inc(reason)
    except Exception:
        logger.debug("[metric_helper] inc_failover 失败", exc_info=True)


def set_tick_convert_latency(elapsed_ns: int) -> None:
    """tick 转换延迟 P99（live_data_client）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.huaxin_tick_convert_latency_p99_ns.set(int(elapsed_ns))
    except Exception:
        logger.debug("[metric_helper] set_tick_convert_latency 失败", exc_info=True)


def set_reconnect_duration(duration_seconds: float) -> None:
    """重连恢复耗时（connection_manager SLO）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.huaxin_reconnect_duration_seconds.set(duration_seconds)
    except Exception:
        logger.debug("[metric_helper] set_reconnect_duration 失败", exc_info=True)


def inc_reconcile_no_subscriber() -> None:
    """对账无订阅者计数（connection_manager）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_reconcile_no_subscriber_total"):
            reg.huaxin_reconcile_no_subscriber_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_reconcile_no_subscriber 失败", exc_info=True)


def inc_clock_jump() -> None:
    """NTP 时钟跳变计数（connection_manager）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_clock_jump_total"):
            reg.huaxin_clock_jump_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_clock_jump 失败", exc_info=True)


def inc_reconnect(reason: str) -> None:
    """断线/登录失败重连计数（tick_converter）.

    Parameters
    ----------
    reason : str
        如 ``"fatal_disconnect"`` / ``"non_fatal_disconnect"``
        / ``"fatal_login_failed"`` / ``"login_failed"``
    """
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.huaxin_reconnect_total.inc(reason)
    except Exception:
        logger.debug("[metric_helper] inc_reconnect 失败", exc_info=True)


def inc_order_report_construct_failed() -> None:
    """订单回报构造失败计数（tick_converter）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_order_report_construct_failed_total"):
            reg.huaxin_order_report_construct_failed_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_order_report_construct_failed 失败", exc_info=True)


def inc_trade_report_construct_failed() -> None:
    """成交回报构造失败计数（tick_converter）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_trade_report_construct_failed_total"):
            reg.huaxin_trade_report_construct_failed_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_trade_report_construct_failed 失败", exc_info=True)


def inc_batch_dropped() -> None:
    """批处理器队列满丢弃计数（batch_processor M-01）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_batch_dropped_total"):
            reg.huaxin_batch_dropped_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_batch_dropped 失败", exc_info=True)


def set_l1_stale_seconds(gap: float) -> None:
    """L1 行情 stale 时长（l1_data_client H-12）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_l1_stale_seconds"):
            reg.huaxin_l1_stale_seconds.set(gap)
    except Exception:
        logger.debug("[metric_helper] set_l1_stale_seconds 失败", exc_info=True)


def inc_l1_reconnect() -> None:
    """L1 通道重连计数（l1_data_client H-12）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_l1_reconnect_total"):
            reg.huaxin_l1_reconnect_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_l1_reconnect 失败", exc_info=True)


def inc_failback_no_tick() -> None:
    """切回 L2 后首笔 tick 超时计数（dual_data_client）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_failback_no_tick_total"):
            reg.huaxin_failback_no_tick_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_failback_no_tick 失败", exc_info=True)


def inc_unknown_error_code() -> None:
    """未知华鑫错误码计数（errors.py）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_unknown_error_code_total"):
            reg.huaxin_unknown_error_code_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_unknown_error_code 失败", exc_info=True)


def inc_quotes_received() -> None:
    """行情接收总数（tick_diff_suppressor）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.huaxin_quotes_received_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_quotes_received 失败", exc_info=True)


def observe_quote_ingress(ingress_ns: float, exchange: str) -> None:
    """行情入队延迟直方图（tick_diff_suppressor）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.huaxin_quote_ingress_ns.observe(ingress_ns, exchange)
    except Exception:
        logger.debug("[metric_helper] observe_quote_ingress 失败", exc_info=True)


def observe_quote_e2e_latency(e2e_ms: float) -> None:
    """行情端到端延迟直方图（tick_diff_suppressor）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.quote_e2e_latency_ms.observe(e2e_ms)
    except Exception:
        logger.debug("[metric_helper] observe_quote_e2e_latency 失败", exc_info=True)


def observe_quote_to_order(instrument_iid: str, send_ns: int, ts_event_ns: int) -> None:
    """行情→指令 e2e 延迟直方图打点 (hx_quote_to_order_latency_ms).

    单一权威源 (2026-09-10 从 xttrader_client._observe_quote_to_order 迁入,
    覆盖全部下单通道)。**共享层零通道依赖**: 行情锚点 ts_event_ns 由调用方
    (各通道层) 解析传入 —— 本函数只做 (send - ts_event)/1e6 归零桶 + observe,
    负值归零 (本地钟落后交易所, BUG-XTD-101 同源)。ts_event<=0 (该标的无
    行情) 不采样; registry 缺失/直方图漏注册静默 (观测不拖垮交易热路径)。
    """
    if ts_event_ns <= 0:
        return
    try:
        delta_ms = max(0.0, (int(send_ns) - int(ts_event_ns)) / 1e6)
    except (TypeError, ValueError):
        return
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        metric = getattr(reg, "quote_to_order_latency_ms", None)
        if metric is None:
            return
        metric.observe(delta_ms)
    except Exception:
        logger.debug("[metric_helper] observe_quote_to_order 失败", exc_info=True)


# ── Worker 进程（B-10 新增） ─────────────────────────────────────


def set_worker_strategies_active(count: int) -> None:
    """Worker 活跃策略数."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.hx_worker_strategies_active.set(float(count))
    except Exception:
        logger.debug("[metric_helper] set_worker_strategies_active 失败", exc_info=True)


def set_worker_ipc_connected(value: float) -> None:
    """Worker IPC 连接状态（1.0=已连接, 0.0=断开）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.hx_worker_ipc_connected.set(value)
    except Exception:
        logger.debug("[metric_helper] set_worker_ipc_connected 失败", exc_info=True)


def inc_worker_ipc_reconnects() -> None:
    """Worker IPC 重连计数."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.hx_worker_ipc_reconnects_total.inc()
    except Exception:
        logger.debug("[metric_helper] inc_worker_ipc_reconnects 失败", exc_info=True)


def inc_worker_intents_sent(result_label: str) -> None:
    """Worker intent 发送结果计数.

    Parameters
    ----------
    result_label : str
        如 ``"success"`` / ``"error"`` / ``"timeout"``
    """
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.hx_worker_intents_sent_total.inc(result_label)
    except Exception:
        logger.debug("[metric_helper] inc_worker_intents_sent 失败", exc_info=True)


def observe_worker_dispatch_latency(elapsed_us: float, msg_type: str) -> None:
    """Worker 分发延迟直方图.

    Parameters
    ----------
    elapsed_us : float
        微秒
    msg_type : str
        消息类型标签
    """
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.hx_worker_dispatch_latency_us.observe(elapsed_us, msg_type)
    except Exception:
        logger.debug("[metric_helper] observe_worker_dispatch_latency 失败", exc_info=True)


# ── IPC 服务端（B-10 新增） ──────────────────────────────────────


def inc_ipc_l2_restricted_discarded(event_type: str) -> None:
    """L2 合规丢弃计数（engine_server）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.ipc_l2_restricted_discarded_total.inc(event_type)
    except Exception:
        logger.debug("[metric_helper] inc_ipc_l2_restricted_discarded 失败", exc_info=True)


def inc_ipc_quote_filtered_discarded(event_type: str) -> None:
    """行情过滤丢弃计数（engine_server）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.ipc_quote_filtered_discarded_total.inc(event_type)
    except Exception:
        logger.debug("[metric_helper] inc_ipc_quote_filtered_discarded 失败", exc_info=True)


def inc_ipc_events_published(event_type: str) -> None:
    """IPC 事件发布计数（engine_server）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.ipc_events_published_total.inc(event_type)
    except Exception:
        logger.debug("[metric_helper] inc_ipc_events_published 失败", exc_info=True)


def set_engine_loop_lag_ms(value_ms: float) -> None:
    """引擎事件循环滞后（PL-6，1Hz 心跳实际超时毫秒）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.engine_loop_lag_ms.set(float(value_ms))
    except Exception:
        logger.debug("[metric_helper] set_engine_loop_lag_ms 失败", exc_info=True)


def set_ipc_event_funnel_pending(count: int) -> None:
    """IPC 事件入站漏斗积压条数（PL-6）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.ipc_event_funnel_pending.set(float(count))
    except Exception:
        logger.debug("[metric_helper] set_ipc_event_funnel_pending 失败", exc_info=True)


def set_ipc_event_funnel_oldest_age_ms(value_ms: float) -> None:
    """IPC 事件入站漏斗最老条目年龄毫秒（PL-6）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.ipc_event_funnel_oldest_age_ms.set(float(value_ms))
    except Exception:
        logger.debug("[metric_helper] set_ipc_event_funnel_oldest_age_ms 失败", exc_info=True)


def set_ipc_event_client_queue_frames(count: int) -> None:
    """所有事件客户端队列帧数合计（PL-6）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.ipc_event_client_queue_frames.set(float(count))
    except Exception:
        logger.debug("[metric_helper] set_ipc_event_client_queue_frames 失败", exc_info=True)


def set_ipc_event_client_queue_oldest_age_ms(value_ms: float) -> None:
    """事件客户端队列最老帧年龄毫秒（PL-6）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.ipc_event_client_queue_oldest_age_ms.set(float(value_ms))
    except Exception:
        logger.debug("[metric_helper] set_ipc_event_client_queue_oldest_age_ms 失败", exc_info=True)


def record_sqlite_slow_execute(op: str, duration_ms: float) -> None:
    """SQLite 慢执行（>50ms 阈值由调用方判定）：计数 + 最大值 gauge（PL-6）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.sqlite_slow_execute_total.inc(op)
        reg.sqlite_slow_execute_max_ms.set(float(duration_ms))
    except Exception:
        logger.debug("[metric_helper] record_sqlite_slow_execute 失败", exc_info=True)


def set_ipc_event_clients(count: int) -> None:
    """IPC 事件客户端数（engine_server）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.ipc_event_clients.set(float(count))
    except Exception:
        logger.debug("[metric_helper] set_ipc_event_clients 失败", exc_info=True)


def set_ipc_event_journal_segments(count: int) -> None:
    """IPC 日志段数（engine_server）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.ipc_event_journal_segments.set(float(count))
    except Exception:
        logger.debug("[metric_helper] set_ipc_event_journal_segments 失败", exc_info=True)


def set_ipc_event_journal_size_bytes(size: int) -> None:
    """IPC 日志字节数（engine_server）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.ipc_event_journal_size_bytes.set(float(size))
    except Exception:
        logger.debug("[metric_helper] set_ipc_event_journal_size_bytes 失败", exc_info=True)


def inc_ipc_command_handled(label1: str, label2: str) -> None:
    """IPC 命令处理计数（engine_server）.

    Parameters
    ----------
    label1 : str
        如 ``"event_drop"`` / 命令类型
    label2 : str
        如 ``"queue_full"`` / 结果标签
    """
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.ipc_command_handled_total.inc(label1, label2)
    except Exception:
        logger.debug("[metric_helper] inc_ipc_command_handled 失败", exc_info=True)


def inc_ipc_event_drop(topic: str) -> None:
    """IPC 事件丢弃计数（engine_server）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.ipc_event_drop_total.inc(topic)
    except Exception:
        logger.debug("[metric_helper] inc_ipc_event_drop 失败", exc_info=True)


def set_ipc_event_ack_lag(lag: int, event_type: str) -> None:
    """IPC 事件通道 ACK 滞后（未确认事件数 = 已入队 seq − 已确认 seq）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        reg.ipc_event_ack_lag.set(float(lag), event_type)
    except Exception:
        logger.debug("[metric_helper] set_ipc_event_ack_lag 失败", exc_info=True)


# ── 条件单子系统（A-08 新增：统一到 MetricsRegistry） ────────────


def inc_conditional_orders_total(cond_type: str, status: str) -> None:
    """条件单总数计数（按类型和最终状态）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_conditional_orders_total"):
            reg.huaxin_conditional_orders_total.inc(cond_type, status)
    except Exception:
        logger.debug("[metric_helper] inc_conditional_orders_total 失败", exc_info=True)


def observe_conditional_trigger_latency(seconds: float, cond_type: str) -> None:
    """条件单触发延迟（从条件满足到下单提交）."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_conditional_trigger_latency_seconds"):
            reg.huaxin_conditional_trigger_latency_seconds.observe(seconds, cond_type)
    except Exception:
        logger.debug("[metric_helper] observe_conditional_trigger_latency 失败", exc_info=True)


def set_active_conditional_orders(count: float, cond_type: str, instrument_id: str) -> None:
    """活跃条件单数量."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_active_conditional_orders"):
            reg.huaxin_active_conditional_orders.set(count, cond_type, instrument_id)
    except Exception:
        logger.debug("[metric_helper] set_active_conditional_orders 失败", exc_info=True)


def inc_conditional_events_total(event_type: str) -> None:
    """条件单事件总数计数."""
    reg = _try_get_registry()
    if reg is None:
        return
    try:
        if hasattr(reg, "huaxin_conditional_events_total"):
            reg.huaxin_conditional_events_total.inc(event_type)
    except Exception:
        logger.debug("[metric_helper] inc_conditional_events_total 失败", exc_info=True)


# ── 通用 ─────────────────────────────────────────────────────────


def do_audit(cmd: str, args_json: str, success: bool, error: str = "") -> None:
    """P-08 修复：统一审计写入入口，替代散落的 client._do_audit() 调用.

    委托到 ``common.audit.get_commands_audit_writer()`` + ``tracing.get_trace_id_or``，
    与 ``client_lifecycle.do_audit`` 行为一致，但无需 client 实例.

    所有 ``execution_algo`` / ``execution_reporter`` / ``execution_sender`` /
    ``execution_cond`` / ``submit_phases`` 中的 ``client._do_audit(...)`` 应
    替换为 ``do_audit(...)``.
    """
    try:
        from my_trader_pkg.common.audit import get_commands_audit_writer
        from my_trader_pkg.common.tracing import get_trace_id_or

        writer = get_commands_audit_writer()
        trace_id = get_trace_id_or("")
        writer.write(cmd, success, args_json, error, trace_id=trace_id)
    except Exception as e:
        logger.debug("[metric_helper] do_audit 失败 (non-fatal): %s", e)


__all__ = [
    "do_audit",
    "get_registry",
    "inc_batch_dropped",
    "inc_callback_attach_failed",
    "inc_cancel_revert",
    "inc_clock_jump",
    "inc_conditional_events_total",
    "inc_conditional_orders_total",
    "inc_failback_no_tick",
    "inc_failover",
    "inc_feed_state_violation",
    "inc_ipc_command_handled",
    "inc_ipc_event_drop",
    "inc_ipc_events_published",
    "inc_ipc_l2_restricted_discarded",
    "inc_ipc_quote_filtered_discarded",
    "inc_l1_reconnect",
    "inc_modify_cancel_timeout",
    "inc_order_report_construct_failed",
    "inc_quotes_dropped",
    "inc_quotes_dropped_breaker",
    "inc_quotes_received",
    "inc_reconcile_no_subscriber",
    "inc_reconnect",
    "inc_terminal_post_event",
    "inc_trade_report_construct_failed",
    "inc_unknown_error_code",
    "inc_worker_intents_sent",
    "inc_worker_ipc_reconnects",
    "observe_conditional_trigger_latency",
    "observe_quote_e2e_latency",
    "observe_quote_ingress",
    "observe_worker_dispatch_latency",
    "set_active_conditional_orders",
    "set_feed_state",
    "set_ipc_event_ack_lag",
    "set_ipc_event_clients",
    "set_ipc_event_journal_segments",
    "set_ipc_event_journal_size_bytes",
    "set_l1_stale_seconds",
    "set_nt_state",
    "set_reconnect_duration",
    "set_strategy_submit_latency",
    "set_tick_convert_latency",
    "set_worker_ipc_connected",
    "set_worker_strategies_active",
]
