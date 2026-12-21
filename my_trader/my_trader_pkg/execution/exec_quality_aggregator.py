"""B17 执行质量指标聚合落盘模块.

将 B15 ExecutionQualityMonitor 的实时快照（EWMA 滑点、撤单率）
周期性写入 audit_daily_metrics 表，供报告生成器和管理面板消费。

设计原则：
- 周期调用（由引擎定时任务驱动），非热路径
- UPSERT 语义：同 (trade_date, category) 只保留最新聚合值
- fail-safe：DB 异常仅 warning，不影响交易
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Any
from my_trader_pkg.common.tz_utils import cn_trading_day

logger = logging.getLogger("hx.exec_quality_aggregator")


class ExecQualityAggregator:
    """执行质量指标聚合器.

    Parameters
    ----------
    pool : object | None
        SQLite 连接池（persistence.get_pool()），None 时延迟获取.
    quality_monitor : object | None
        ExecutionQualityMonitor 实例，None 时延迟获取全局单例.
    """

    def __init__(self, pool: Any | None = None, quality_monitor: Any | None = None) -> None:
        self._pool = pool
        self._quality_monitor = quality_monitor
        self._flush_count: int = 0

    # ── 属性 ─────────────────────────────────────────────────────

    @property
    def flush_count(self) -> int:
        """累计落盘次数."""
        return self._flush_count

    # ── 核心 ─────────────────────────────────────────────────────

    def flush_once(self, trade_date: str | None = None) -> bool:
        """执行一次聚合落盘.

        Parameters
        ----------
        trade_date : str | None
            交易日 YYYY-MM-DD，None 取当天.

        Returns
        -------
        bool
            是否成功写入. B-20 清偿 (2026-09-14): 无有效滑点样本
            （``slippage_samples == 0``，实盘市价单恒传 limit_price=0 时恒真）时
            不写行返回 False —— 恒 0 的 EWMA 落库会被日报渲染成「零滑点」假绿，
            宁可留空行让日报显示「当日无执行质量数据」。回滚判据: 删除跳过
            分支后 test_flush_skips_when_no_slippage_samples 必红。
        """
        flushed = False
        try:
            monitor = self._get_monitor()
            if monitor is None:
                return False

            snap = monitor.snapshot()
            if int(snap.get("slippage_samples", 0)) <= 0:
                logger.debug("B17 exec quality 无有效滑点样本 (slippage_samples=0)，跳过落盘")
                return False
            td = trade_date or cn_trading_day().strftime("%Y-%m-%d")
            now_ms = int(time.time() * 1000)

            pool = self._get_pool()
            if pool is None:
                return False

            conn = pool.get()
            conn.execute(
                """
                INSERT INTO audit_daily_metrics
                    (trade_date, category, event_count, warn_count, error_count,
                     critical_count, cancel_rate, slippage_ewma_bps,
                     reconcile_mismatch_count, guard_breach_count, updated_at_ms)
                VALUES (?, 'EXEC_QUALITY', 0, 0, 0, 0, ?, ?, 0, 0, ?)
                ON CONFLICT(trade_date, category) DO UPDATE SET
                    cancel_rate = excluded.cancel_rate,
                    slippage_ewma_bps = excluded.slippage_ewma_bps,
                    updated_at_ms = excluded.updated_at_ms
                """,
                (td, snap.get("cancel_rate", 0.0), snap.get("slippage_ewma_bps", 0.0), now_ms),
            )

            self._flush_count += 1
            logger.debug(
                "B17 exec quality flushed: date=%s ewma=%.2f cancel_rate=%.4f",
                td,
                snap.get("slippage_ewma_bps", 0.0),
                snap.get("cancel_rate", 0.0),
            )
            flushed = True
        except Exception as e:
            logger.warning("B17 exec quality flush failed: %s", e)
            flushed = False
        if not flushed:
            return False
        return flushed

    # ── 内部 ─────────────────────────────────────────────────────

    def _get_monitor(self) -> Any:
        if self._quality_monitor is not None:
            return self._quality_monitor
        monitor: Any = None
        load_failed = False
        try:
            from my_trader_pkg.execution.execution_quality import get_execution_quality_monitor

            monitor = get_execution_quality_monitor()
        except Exception:
            logger.warning("执行质量监视器不可用，本次 flush 将跳过落盘", exc_info=True)
            load_failed = True
        if load_failed:
            return None
        self._quality_monitor = monitor
        return monitor

    def _get_pool(self) -> Any:
        if self._pool is not None:
            return self._pool
        pool: Any = None
        load_failed = False
        try:
            from my_trader_pkg.engine.persistence import get_pool

            pool = get_pool()
        except Exception:
            logger.warning("执行质量落盘 SQLite 池不可用，本次 flush 将跳过落盘", exc_info=True)
            load_failed = True
        if load_failed:
            return None
        self._pool = pool
        return pool


# ── 全局单例 ─────────────────────────────────────────────────────────────────

_global_aggregator: ExecQualityAggregator | None = None
_global_lock = threading.Lock()


def get_exec_quality_aggregator(**kwargs: Any) -> ExecQualityAggregator:
    """获取全局 ExecQualityAggregator 单例."""
    global _global_aggregator
    if _global_aggregator is None:
        with _global_lock:
            if _global_aggregator is None:
                _global_aggregator = ExecQualityAggregator(**kwargs)
    return _global_aggregator


def reset_exec_quality_aggregator_for_tests() -> None:
    """测试用：重置全局单例."""
    global _global_aggregator
    with _global_lock:
        _global_aggregator = None


__all__ = [
    "ExecQualityAggregator",
    "get_exec_quality_aggregator",
    "reset_exec_quality_aggregator_for_tests",
]
