"""华鑫条件单简单时间/交易日触发 — 从 conditional_order_eval.py 抽出（G-5 拆分, 2026-07-25）.

包含 TIME_AT 触发扫描、expire_at 过期、交易日历 lazy 加载与交易日判定。
均以"裸函数 + manager(mgr) 透传"风格实现; 交易日历进程级缓存仍挂在
conditional_order_eval 模块命名空间, 保持既有 monkeypatch / 测试锚点兼容。
conditional_order_eval.py re-export 这些名字, 调用方零改动。
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.tz_utils import CN_TZ

from my_trader_pkg.conditional.conditional_shared import (
    ConditionalOrderStatus,
    transition_status,
)

logger = logging.getLogger(__name__)


def _eval_module() -> Any:
    """延迟导入 eval 模块, 使 monkeypatch 打在 consumer 命名空间仍生效.

    必须走 ``conditional.conditional_order_eval``（实现权威），不得再经
    ``adapters.huaxin`` stub —— 单通道发行包会整删华鑫目录。
    """
    from my_trader_pkg.conditional import conditional_order_eval as ev

    return ev


def _get_trading_calendar() -> Any:
    """获取交易日历（惰性加载，线程安全）。

    P2-02 FIX: 使用exchange_calendars库获取A股交易日历，
    处理节假日、调休等边界情况。
    AUDIT-04 FIX: 使用 threading.Lock 保护初始化，防止多线程竞态。
    """
    ev = _eval_module()
    cache = ev._trading_calendar_cache
    if cache is not None:
        return cache
    with ev._trading_calendar_lock:
        cache = ev._trading_calendar_cache
        if cache is not None:
            return cache
        try:
            from my_trader_pkg.market.xshg_calendar import get_xshg_calendar

            ev._trading_calendar_cache = get_xshg_calendar()  # 上海证券交易所
            logger.info("交易日历加载成功: XSHG")
        except ImportError:
            logger.warning("exchange_calendars未安装，使用简化交易时段检查")
            ev._trading_calendar_cache = False  # 标记为不可用
        except Exception as e:
            logger.error("交易日历加载失败: %s，使用简化交易时段检查", e)
            ev._trading_calendar_cache = False
    return ev._trading_calendar_cache


# ── ED-C22 A1 可见化（2026-10-18，行为不改）──────────────────────────────────
# 非交易日顺延依赖 calendar.next_open；XSHG 覆盖期 2026-12-31 后该调用会抛
# DateOutOfBounds，原实现只留 debug 日志 ⇒ 生产上等于「静默不重排」。
# 口径：显式 WARNING + 限流（单调钟，默认 1h）+ 累计计数；不改调度语义
# （异常分支仍 continue、不回写 trigger_time）——行为变更留裁决（DQ5-10）。
_NEXT_OPEN_WARN_INTERVAL_SEC = 3600.0
_next_open_fail_count = 0
_next_open_fail_warned_at_mono: float | None = None
_next_open_fail_suppressed = 0


def _warn_next_open_failure(oid: str, exc: BaseException) -> None:
    """记录「非交易日顺延失败」：限流 WARNING + 累计计数（不改调度语义）。

    限流用 clock.monotonic_sec（墙钟回拨不会打穿限流）；被抑制次数在下一条
    WARNING 中显式交代，保证「丢了多少条日志」可审计。
    """
    global _next_open_fail_count, _next_open_fail_warned_at_mono, _next_open_fail_suppressed
    _next_open_fail_count += 1
    now = clock.monotonic_sec()
    last = _next_open_fail_warned_at_mono
    if last is None or now - last >= _NEXT_OPEN_WARN_INTERVAL_SEC:
        suppressed = _next_open_fail_suppressed
        _next_open_fail_suppressed = 0
        _next_open_fail_warned_at_mono = now
        logger.warning(
            "SimpleConditionalOrder %s: 非交易日顺延失败（累计 %d 次，本次抑制 %d 次，"
            "限流 %.0fs）: %s；保持 trigger_time 不变（可见化，不改调度语义）",
            oid,
            _next_open_fail_count,
            suppressed,
            _NEXT_OPEN_WARN_INTERVAL_SEC,
            exc,
            exc_info=True,
        )
    else:
        _next_open_fail_suppressed += 1
        logger.debug(
            "SimpleConditionalOrder %s: 非交易日顺延失败（限流中，累计 %d 次）: %s",
            oid,
            _next_open_fail_count,
            exc,
        )


def check_simple_time_triggers(mgr: Any) -> None:
    """检查 TIME_AT 触发和 expire_at 过期.

    P2-02 FIX: 增强时间边界处理：
    1. 使用交易日历判断节假日
    2. 处理时区和夏令时（A股无时区变化，但代码预留）
    3. 非交易日自动顺延到下一交易日
    """
    ev = _eval_module()

    now_sec = clock.wall_sec()
    time_trigger_ids: list[str] = []
    expire_ids: list[str] = []
    parse_failed_ids: list[str] = []

    # R-10 FIX: 锁内仅收集待检查的条件单，锁外做时间解析
    # C-08 FIX: 使用 _time_trigger_ids 索引，仅遍历 TIME_AT 类型条件单
    pending_time_checks: list[tuple[str, str]] = []
    with mgr._lock:
        for oid in list(mgr._time_trigger_ids):
            order = mgr._simple_orders.get(oid)
            if order is None or order.status != ConditionalOrderStatus.ACTIVE:
                continue
            if order.expire_at is not None and now_sec >= order.expire_at:
                expire_ids.append(oid)
                continue
            if order.trigger_time:
                pending_time_checks.append((oid, order.trigger_time))

    # R-10 FIX: 锁外解析时间和判断触发
    for oid, trigger_time in pending_time_checks:
        try:
            trigger_str = trigger_time.replace(" ", "T")
            # 处理纯时间格式 (HH:MM 或 HH:MM:SS)，无日期前缀时补今日日期.
            # Python 3.11+ datetime.fromisoformat('09:30:00') 抛 ValueError;
            # 纯时间触发语义 = "今日该时刻触发".
            if len(trigger_str) <= 8 and "T" not in trigger_str and ":" in trigger_str:
                # D-01 FIX: 使用 CN_TZ 日期而非系统本地时区，避免海外部署时日期偏移
                trigger_str = f"{datetime.now(CN_TZ).date().isoformat()}T{trigger_str}"
            trigger_dt = datetime.fromisoformat(trigger_str)
            if trigger_dt.tzinfo is None:
                trigger_dt = trigger_dt.replace(tzinfo=CN_TZ)
            now_dt = datetime.now(tz=trigger_dt.tzinfo)
            if now_dt >= trigger_dt:
                # P2-02 FIX: 检查是否为交易日
                if not ev._is_trading_day(now_dt):
                    # P2-02 FIX: 非交易日，自动顺延到下一交易日
                    calendar = ev._get_trading_calendar()
                    if calendar is not False:
                        try:
                            next_open = calendar.next_open(now_dt.date())
                            next_open_dt = datetime.combine(
                                next_open.date(), trigger_dt.time(), tzinfo=CN_TZ
                            )
                            # D-05 FIX: 将 trigger_time 写回条件单，确保下次检查使用正确日期
                            with mgr._lock:
                                _o = mgr._simple_orders.get(oid)
                                if _o is not None and hasattr(_o, "trigger_time"):
                                    _o.trigger_time = next_open_dt.isoformat()
                            logger.info(
                                "SimpleConditionalOrder %s: TIME_AT %s 非交易日，"
                                "自动顺延到下一交易日 %s",
                                oid,
                                trigger_dt.strftime("%Y-%m-%d"),
                                next_open_dt.strftime("%Y-%m-%d"),
                            )
                        except Exception as exc:
                            _warn_next_open_failure(oid, exc)
                    continue

                # P2-02 FIX: 检查交易时段
                if not ev._is_in_trading_hours(now_dt):
                    logger.info(
                        "SimpleConditionalOrder %s: TIME_AT 已到但非交易时段，等待下一交易时段触发",
                        oid,
                    )
                    continue
                time_trigger_ids.append(oid)
        except (ValueError, TypeError) as e:
            logger.warning(
                "SimpleConditionalOrder %s: trigger_time 解析失败: %s, trigger_time=%r",
                oid,
                e,
                trigger_time,
            )
            parse_failed_ids.append(oid)

    expired_orders = []
    for oid in expire_ids:
        with mgr._lock:
            order = mgr._simple_orders.get(oid)
            if order is None or order.status != ConditionalOrderStatus.ACTIVE:
                continue
            if transition_status(order, ConditionalOrderStatus.EXPIRED, oid, "simple_expired"):
                logger.info("SimpleConditionalOrder %s: 已过期", oid)
                expired_orders.append(order)
                mgr._update_metrics("expired")

    # P0-02 FIX: 锁外执行 _publish_update，避免锁内 I/O 阻塞引擎
    for order in expired_orders:
        mgr._publish_update(order)

    # R-10 FIX: 解析失败的条件单标记为 FAILED，避免每次轮询都重复报错日志
    failed_parse_orders = []
    for oid in parse_failed_ids:
        with mgr._lock:
            order = mgr._simple_orders.get(oid)
            if order is None or order.status != ConditionalOrderStatus.ACTIVE:
                continue
            if transition_status(order, ConditionalOrderStatus.FAILED, oid, "simple_parse_failed"):
                order.error_message = f"trigger_time 解析失败: {order.trigger_time!r}"
                failed_parse_orders.append(order)
                mgr._update_metrics("failed")
                mgr._audit(
                    "FAILED",
                    oid,
                    order.type.value,
                    order.instrument_id,
                    order.strategy_id,
                    extra={"reason": "trigger_time parse failed"},
                )
    for order in failed_parse_orders:
        mgr._publish_update(order)

    for oid in time_trigger_ids:
        should_trigger = False
        # P0-06 FIX: 锁内 refetch —— oid 可能在锁外时间解析期间被并发删除
        with mgr._lock:
            order = mgr._simple_orders.get(oid)
            if order is None or order.status != ConditionalOrderStatus.ACTIVE:
                continue
            if transition_status(
                order, ConditionalOrderStatus.TRIGGERING, oid, "simple_time_triggered"
            ):
                order.triggered_at_ns = clock.wall_ns()
                should_trigger = True
        if should_trigger:
            ev._trigger_simple_order(mgr, order)
