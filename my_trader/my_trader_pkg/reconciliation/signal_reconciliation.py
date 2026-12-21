"""实盘与回测信号对账模块.

比对实盘信号与回测信号方向一致率，当一致率低于阈值时在报告 notes 中
给出告警提示.

核心指标
--------
- **信号一致率**: 实盘信号与回测信号按 (instrument_id, direction) 键匹配的
  一致比例（R4-02-PY 修复后支持同键多笔的贪心计数）.
- **偏差归因**: 记录信号延迟、价格偏离，以及风控拒绝/未成交/部分成交/成交，
  报告各类数量与可量化金额。

当前对账契约（BUG-BT-506 follow-up，2026-09-20）:
- **延迟偏离**: ``timestamp_ns`` 参与最近邻匹配，并按
  ``ReconThreshold.signal_match_window_ns`` 限制窗口；报告输出均值/最大延迟，
  超过 ``signal_latency_alert_ns`` 时产生告警。
- **信号数量偏离**: 匹配对同时汇总 live/backtest 数量，按
  ``quantity_delta_alert`` 与 ``quantity_delta_alert_ratio`` 独立告警。
- **事件日期分桶**: 使用信号事件时间（纳秒）归属中国交易日；仅对历史兼容的
  小整数测试时间戳回退到当前交易日，避免补跑历史信号污染当日报告。

用法
----
::

    from signal_reconciliation import SignalReconciler

    recon = SignalReconciler()
    recon.record_live_signal("strategy_a", "600000.SH", "BUY", 1234567890)
    recon.record_backtest_signal("strategy_a", "600000.SH", "BUY", 1234567000)
    report = recon.daily_report("strategy_a", "2024-01-15")
"""

from __future__ import annotations

import datetime
import logging
import threading
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from my_trader_pkg.common.reconciliation_base import (
    DEFAULT_THRESHOLD,
    ReconThreshold,
    save_json_report,
)
from my_trader_pkg.env_utils import env_str
from my_trader_pkg.common.tz_utils import CN_TZ, cn_trading_day

logger = logging.getLogger("hx.signal_reconciliation")

_DATA_DIR = Path(env_str("MT_RECONCILIATION_DATA_DIR", "data/reconciliation"))
_data_dir_ready: bool = False


def _ensure_data_dir() -> None:
    """延迟创建数据目录，避免模块导入时文件系统副作用."""
    global _data_dir_ready
    if not _data_dir_ready:
        _DATA_DIR.mkdir(parents=True, exist_ok=True)
        _data_dir_ready = True


@dataclass
class ReconSignal:
    strategy_id: str = ""
    instrument_id: str = ""
    direction: str = ""
    timestamp_ns: int = 0
    price: float = 0.0
    source: str = ""
    signal_id: str = ""
    quantity: float = 0.0


@dataclass
class ExecutionOutcome:
    signal_id: str
    status: str
    decision_timestamp_ns: int = 0
    execution_timestamp_ns: int = 0
    decision_price: float = 0.0
    fill_price: float = 0.0
    expected_quantity: float = 0.0
    filled_quantity: float = 0.0
    rejection_reason: str = ""


@dataclass
class ReconReport:
    date: str = ""
    strategy_id: str = ""
    live_count: int = 0
    backtest_count: int = 0
    match_count: int = 0
    consistency: float = 0.0
    extra_live: list[ReconSignal] = field(default_factory=list)
    extra_backtest: list[ReconSignal] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    latency_mean_ns: float = 0.0
    latency_max_ns: int = 0
    price_slippage_bps: float = 0.0
    attribution: dict[str, Any] = field(default_factory=dict)


class SignalReconciler:
    """实盘与回测信号对账器."""

    def __init__(self, *, threshold: ReconThreshold | None = None) -> None:
        self.threshold = threshold or DEFAULT_THRESHOLD
        self._lock = threading.Lock()
        self._live_signals: list[ReconSignal] = []
        self._backtest_signals: list[ReconSignal] = []
        self._live_by_day: dict[str, list[ReconSignal]] = defaultdict(list)
        self._backtest_by_day: dict[str, list[ReconSignal]] = defaultdict(list)
        self._execution_outcomes: dict[str, ExecutionOutcome] = {}

    def _today_key(self) -> str:
        """Dynamically compute today's date string (avoid stale _today_str)."""
        return cn_trading_day().isoformat()

    def _event_day(self, timestamp_ns: int) -> str:
        """按事件时间分桶；旧测试使用的小整数时间戳沿用当天兼容语义。"""
        ts = int(timestamp_ns or 0)
        if ts >= 10**15:
            return datetime.datetime.fromtimestamp(ts / 1e9, tz=CN_TZ).date().isoformat()
        return self._today_key()

    def record_live_signal(
        self,
        strategy_id: str,
        instrument_id: str,
        direction: str,
        timestamp_ns: int,
        price: float = 0.0,
        quantity: float = 0.0,
    ) -> str:
        # F-07 (2026-09-15 审计): signal_id 与当日分桶键一律在锁内求值 ——
        # 修前 `len(self._live_signals)` 在锁外读取, 并发登记可产生同 ID,
        # 而 `_execution_outcomes` 按 signal_id 覆盖 ⇒ 先写的归因被静默丢弃;
        # `_today_key()` 在锁外求值还会在跨日边界把信号分进错误的一天。
        with self._lock:
            seq = len(self._live_signals)
            s = ReconSignal(
                strategy_id=strategy_id,
                instrument_id=instrument_id,
                direction=direction,
                timestamp_ns=timestamp_ns,
                price=price,
                source="live",
                signal_id=f"live:{strategy_id}:{instrument_id}:{timestamp_ns}:{seq}",
                quantity=float(quantity),
            )
            self._live_signals.append(s)
            self._live_by_day[self._event_day(timestamp_ns)].append(s)
        return s.signal_id

    def record_backtest_signal(
        self,
        strategy_id: str,
        instrument_id: str,
        direction: str,
        timestamp_ns: int,
        price: float = 0.0,
        quantity: float = 0.0,
    ) -> str:
        # F-07: 同上 (锁内构造 signal_id + 分桶)
        with self._lock:
            seq = len(self._backtest_signals)
            s = ReconSignal(
                strategy_id=strategy_id,
                instrument_id=instrument_id,
                direction=direction,
                timestamp_ns=timestamp_ns,
                price=price,
                source="backtest",
                signal_id=f"backtest:{strategy_id}:{instrument_id}:{timestamp_ns}:{seq}",
                quantity=float(quantity),
            )
            self._backtest_signals.append(s)
            self._backtest_by_day[self._event_day(timestamp_ns)].append(s)
        return s.signal_id

    def record_execution_outcome(
        self,
        signal_id: str,
        status: str,
        *,
        decision_timestamp_ns: int = 0,
        execution_timestamp_ns: int = 0,
        decision_price: float = 0.0,
        fill_price: float = 0.0,
        expected_quantity: float = 0.0,
        filled_quantity: float = 0.0,
        rejection_reason: str = "",
    ) -> None:
        """记录信号进入执行层后的结果，供偏差归因使用。"""
        allowed = {"accepted", "risk_rejected", "unfilled", "partial_fill", "filled"}
        if status not in allowed:
            raise ValueError(f"未知执行结果: {status}")
        if not signal_id:
            raise ValueError("signal_id 不能为空")
        with self._lock:
            self._execution_outcomes[signal_id] = ExecutionOutcome(
                signal_id=signal_id,
                status=status,
                decision_timestamp_ns=decision_timestamp_ns,
                execution_timestamp_ns=execution_timestamp_ns,
                decision_price=decision_price,
                fill_price=fill_price,
                expected_quantity=expected_quantity,
                filled_quantity=filled_quantity,
                rejection_reason=rejection_reason,
            )

    def daily_report(self, strategy_id: str | None = None, report_date: str = "") -> ReconReport:
        with self._lock:
            return self._daily_report_unlocked(strategy_id, report_date)

    def _daily_report_unlocked(
        self, strategy_id: str | None = None, report_date: str = ""
    ) -> ReconReport:
        """调用前必须持有 ``self._lock``."""
        day = report_date or self._today_key()
        live = list(self._live_by_day.get(day, []))
        backtest = list(self._backtest_by_day.get(day, []))

        # AUDIT-BUG-001 修复: strategy_id=None 时不过滤，返回所有策略的汇总
        live_filtered = [s for s in live if strategy_id is None or s.strategy_id == strategy_id]
        backtest_filtered = [
            s for s in backtest if strategy_id is None or s.strategy_id == strategy_id
        ]

        report = ReconReport(
            date=day,
            strategy_id=strategy_id or "",
            live_count=len(live_filtered),
            backtest_count=len(backtest_filtered),
        )

        # R4-02-PY 修复(2026-06-12): 旧实现用 dict 作 set 用, 多个相同
        # (instrument_id, direction) 的信号会被覆盖为单条, 匹配计数漏算,
        # extra_live/extra_backtest 互相吃错位, 同向多笔时监控指标系统性偏低.
        # 改用 Counter 配 dict[Key, list] 双索引, 贪心匹配 + 删除已匹配项.
        backtest_counter: Counter = Counter(
            (s.instrument_id, s.direction) for s in backtest_filtered
        )
        # 同时维护 key -> 剩余信号列表, 用于贪心匹配
        backtest_pool: dict[tuple, list] = {}
        for s in backtest_filtered:
            backtest_pool.setdefault((s.instrument_id, s.direction), []).append(s)

        matched = 0
        matched_pairs: list[tuple[ReconSignal, ReconSignal]] = []
        for ls in live_filtered:
            key = (ls.instrument_id, ls.direction)
            candidates = backtest_pool.get(key, [])
            within = [
                (abs(ls.timestamp_ns - bs.timestamp_ns), idx, bs)
                for idx, bs in enumerate(candidates)
                if abs(ls.timestamp_ns - bs.timestamp_ns) <= self.threshold.signal_match_window_ns
            ]
            if within:
                _, idx, matched_signal = min(within, key=lambda item: item[0])
                candidates.pop(idx)
                backtest_counter[key] -= 1
                matched += 1
                matched_pairs.append((ls, matched_signal))
            else:
                report.extra_live.append(ls)

        # 剩余未匹配的 backtest 信号
        for key, remain in backtest_pool.items():
            for bs in remain[: backtest_counter.get(key, 0)]:
                report.extra_backtest.append(bs)

        report.match_count = matched
        total = max(len(live_filtered), len(backtest_filtered), 1)
        report.consistency = round(matched / total * 100, 1)

        paired = matched_pairs
        if paired:
            latencies = [abs(ls.timestamp_ns - bs.timestamp_ns) for ls, bs in paired]
            report.latency_mean_ns = sum(latencies) / len(latencies)
            report.latency_max_ns = max(latencies)
            if report.latency_max_ns:
                report.notes.append(
                    f"匹配信号时间偏移均值 {report.latency_mean_ns / 1e9:.3f}s，最大 {report.latency_max_ns / 1e9:.3f}s"
                )
            if report.latency_max_ns > self.threshold.signal_latency_alert_ns:
                report.notes.append(
                    f"信号延迟最大 {report.latency_max_ns / 1e9:.3f}s，超过 {self.threshold.signal_latency_alert_ns / 1e9:.3f}s 阈值"
                )
            price_pairs = [
                (ls.price, bs.price) for ls, bs in paired if ls.price > 0 and bs.price > 0
            ]
            if price_pairs:
                report.price_slippage_bps = round(
                    sum((live - back) / back * 10000 for live, back in price_pairs)
                    / len(price_pairs),
                    2,
                )
                if report.price_slippage_bps:
                    report.notes.append(f"匹配信号价格偏离均值 {report.price_slippage_bps:.2f}bps")

        outcomes = [o for s in live_filtered if (o := self._execution_outcomes.get(s.signal_id))]
        report.attribution = {
            "risk_rejected": sum(o.status == "risk_rejected" for o in outcomes),
            "unfilled": sum(o.status == "unfilled" for o in outcomes),
            "partial_fill": sum(o.status == "partial_fill" for o in outcomes),
            "filled": sum(o.status == "filled" for o in outcomes),
            "filled_quantity": round(sum(o.filled_quantity for o in outcomes), 6),
            "unfilled_quantity": round(
                sum(max(o.expected_quantity - o.filled_quantity, 0) for o in outcomes), 6
            ),
            "estimated_slippage_amount": round(
                sum(
                    (o.fill_price - o.decision_price) * o.filled_quantity
                    for o in outcomes
                    if o.fill_price > 0 and o.decision_price > 0
                ),
                2,
            ),
            "rejection_reasons": dict(
                Counter(
                    o.rejection_reason
                    for o in outcomes
                    if o.status == "risk_rejected" and o.rejection_reason
                )
            ),
        }
        report.attribution["matched_quantity_live"] = round(sum(ls.quantity for ls, _ in paired), 6)
        report.attribution["matched_quantity_backtest"] = round(
            sum(bs.quantity for _, bs in paired), 6
        )
        report.attribution["quantity_delta"] = round(
            report.attribution["matched_quantity_live"]
            - report.attribution["matched_quantity_backtest"],
            6,
        )
        bt_qty = report.attribution["matched_quantity_backtest"]
        delta = abs(report.attribution["quantity_delta"])
        ratio = delta / bt_qty if bt_qty else (1.0 if delta else 0.0)
        report.attribution["quantity_delta_ratio"] = round(ratio, 6)
        if (
            delta > self.threshold.quantity_delta_alert
            and ratio > self.threshold.quantity_delta_alert_ratio
        ):
            report.notes.append(f"匹配信号数量偏差 {delta:.6g}（{ratio:.2%}）超过阈值")
        if outcomes:
            report.notes.append(
                "执行归因: "
                + ", ".join(
                    f"{k}={v}"
                    for k, v in report.attribution.items()
                    if isinstance(v, (int, float)) and v
                )
            )

        if report.consistency < self.threshold.consistency_min_pct:
            report.notes.append(
                f"信号一致率仅 {report.consistency}%，低于 {self.threshold.consistency_min_pct}% 阈值"
            )

        if report.extra_live:
            symbols = list({s.instrument_id for s in report.extra_live})
            report.notes.append(f"实盘多出的信号涉及: {symbols}")

        if report.extra_backtest:
            symbols = list({s.instrument_id for s in report.extra_backtest})
            report.notes.append(f"回测多出的信号涉及: {symbols}")

        return report

    def generate_report(self) -> dict[str, Any]:
        """实现 BaseReconciler 接口."""
        r = self.daily_report(None, self._today_key())
        return {
            "date": r.date,
            "strategy_id": r.strategy_id,
            "live_count": r.live_count,
            "backtest_count": r.backtest_count,
            "match_count": r.match_count,
            "consistency": r.consistency,
            "latency_mean_ns": r.latency_mean_ns,
            "latency_max_ns": r.latency_max_ns,
            "price_slippage_bps": r.price_slippage_bps,
            "attribution": r.attribution,
            "notes": r.notes,
        }

    def save_report(self, report: ReconReport) -> str:
        _ensure_data_dir()
        data = {
            "date": report.date,
            "strategy_id": report.strategy_id,
            "live_count": report.live_count,
            "backtest_count": report.backtest_count,
            "match_count": report.match_count,
            "consistency": report.consistency,
            "latency_mean_ns": report.latency_mean_ns,
            "latency_max_ns": report.latency_max_ns,
            "price_slippage_bps": report.price_slippage_bps,
            "attribution": report.attribution,
            "notes": report.notes,
        }
        path = save_json_report(
            data,
            _DATA_DIR,
            f"{report.date}_{report.strategy_id}_recon.json",
        )
        logger.info(
            "对账报告已保存: %s consistency=%.1f%%",
            path,
            report.consistency,
        )
        return path

    def reset_daily(self) -> None:
        with self._lock:
            self._live_signals.clear()
            self._backtest_signals.clear()
            self._live_by_day.clear()
            self._backtest_by_day.clear()
            self._execution_outcomes.clear()


_global_reconciler: SignalReconciler | None = None
_global_reconciler_lock = threading.Lock()


def get_signal_reconciler() -> SignalReconciler:
    global _global_reconciler
    if _global_reconciler is not None:
        return _global_reconciler
    with _global_reconciler_lock:
        if _global_reconciler is None:
            _global_reconciler = SignalReconciler()
        return _global_reconciler


__all__ = [
    "ReconReport",
    "ReconSignal",
    "ExecutionOutcome",
    "SignalReconciler",
    "get_signal_reconciler",
]
