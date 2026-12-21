"""盘中持仓核对器 - 本地持仓 vs 柜台持仓实时比对.

提供后台定时核对与手动一次性核对能力，
差异超阈值时通过 dyn_audit emitter 发射告警事件。
"""

from __future__ import annotations

import contextlib
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable


@dataclass
class MismatchRecord:
    """单条持仓差异记录."""

    instrument_id: str
    local_qty: float
    counterparty_qty: float
    diff: float
    ts: float = field(default_factory=time.time)


class IntradayPositionReconciler:
    """盘中持仓核对器.

    Parameters
    ----------
    interval_s : float
        后台核对间隔（秒），默认 300。
    threshold : float
        差异阈值，diff <= threshold 不告警。
    emitter : object | None
        dyn_audit emitter，用于发射事件。
    on_mismatch : Callable[[MismatchRecord], None] | None
        差异回调函数。
    """

    def __init__(
        self,
        interval_s: float = 300,
        threshold: float = 0,
        emitter: Any | None = None,
        on_mismatch: Callable[[MismatchRecord], None] | None = None,
    ) -> None:
        self._interval_s = interval_s
        self._threshold = threshold
        self._emitter = emitter
        self._on_mismatch = on_mismatch

        self._total_mismatches: int = 0
        self._total_reconciliations: int = 0

        self._thread: threading.Thread | None = None
        self._running = False
        self._stop_event = threading.Event()

    # ── Properties ────────────────────────────────────────────────

    @property
    def total_mismatches(self) -> int:
        """累计差异条数."""
        return self._total_mismatches

    @property
    def total_reconciliations(self) -> int:
        """累计核对次数."""
        return self._total_reconciliations

    @property
    def running(self) -> bool:
        """后台线程是否运行中."""
        return self._running

    @property
    def _thread(self) -> threading.Thread | None:
        return self.__thread

    @_thread.setter
    def _thread(self, value: threading.Thread | None) -> None:
        self.__thread = value

    # ── Core Logic ────────────────────────────────────────────────

    def reconcile_once(
        self, local: dict[str, float], counterparty: dict[str, float]
    ) -> list[MismatchRecord]:
        """执行一次核对，返回差异列表.

        Parameters
        ----------
        local : dict[str, float]
            本地持仓 {instrument_id: qty}。
        counterparty : dict[str, float]
            柜台持仓 {instrument_id: qty}。

        Returns
        -------
        list[MismatchRecord]
            差异记录列表。
        """
        all_ids = set(local.keys()) | set(counterparty.keys())
        mismatches: list[MismatchRecord] = []

        for inst_id in all_ids:
            local_qty = local.get(inst_id, 0.0)
            cp_qty = counterparty.get(inst_id, 0.0)
            diff = abs(local_qty - cp_qty)

            if diff > self._threshold:
                record = MismatchRecord(
                    instrument_id=inst_id,
                    local_qty=local_qty,
                    counterparty_qty=cp_qty,
                    diff=diff,
                )
                mismatches.append(record)

                # 发射 dyn_audit 事件
                if self._emitter is not None:
                    self._emitter.emit(
                        category="RECONCILE",
                        event="POSITION_MISMATCH",
                        severity="ERROR",
                        payload={
                            "instrument_id": inst_id,
                            "local_qty": local_qty,
                            "counterparty_qty": cp_qty,
                            "diff": diff,
                        },
                    )

                # XF-006 修复（独立审计 2026-08-16）：POSITION_MISMATCH 此前零消费方
                # （仅写无人读的 JSONL）。真比对差异（柜台侧**有**该标的数据）补
                # send_alert 主动告警通道；柜台侧缺失（B13 柜台侧空占位，F-1 未修时
                # 恒空 dict）不告警，防止接入真实告警渠道后演变为告警洪水。
                # AlertNotifier 内置 300s 去重窗口，周期 loop 不会刷屏；
                # 告警通道自身故障不得影响对账主链路（suppress）。
                if inst_id in counterparty:
                    with contextlib.suppress(Exception):
                        from my_trader_pkg.adapters.alert_notifier import send_alert as _send_alert

                        _send_alert(
                            title=f"盘中持仓对账差异 {inst_id}",
                            message=(
                                f"engine={local_qty} 柜台={cp_qty} diff={diff} "
                                f"(threshold={self._threshold})"
                            ),
                            level="warning",
                            category="reconcile",
                        )

                # 调用回调（异常不传播）
                if self._on_mismatch is not None:
                    with contextlib.suppress(Exception):
                        self._on_mismatch(record)

        self._total_mismatches += len(mismatches)
        self._total_reconciliations += 1
        return mismatches

    # ── Background Thread ─────────────────────────────────────────

    def start(self) -> None:
        """启动后台核对线程（daemon）.

        重复调用不会创建新线程。
        """
        if self._running:
            return
        self._running = True
        self._stop_event.clear()
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """停止后台核对线程.

        未 start 时调用安全无副作用。
        """
        if not self._running:
            return
        self._running = False
        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    def _run_loop(self) -> None:
        """后台循环：定时执行核对."""
        while not self._stop_event.is_set():
            self._stop_event.wait(timeout=self._interval_s)
            if self._stop_event.is_set():
                break
