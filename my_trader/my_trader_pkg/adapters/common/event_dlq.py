"""NautilusTrader 事件死信队列 — 从 execution.py 抽出（S-01 修复, 2026-05）.

S-01 修复：

handle_order_report / handle_trade_report 在生成 NT 事件
（generate_order_accepted / canceled / rejected / filled）时若失败，
旧实现仅打 critical 日志后 return —— 该笔事件永久丢失，策略侧无法感知，
仓位 / 资金视图与柜台脱钩.

新策略：

1. **DLQ 入队**：失败的事件描述（含 client_order_id、type、payload、retry_count）
   写入内存 deque (+ 落盘 SQLite 表 ``event_dlq``，**仅当注入 ``persist_cb``** 时);
2. **退避重试**：后台 worker 周期性扫描 DLQ，按指数退避（1s / 5s / 30s / 5min）
   重新调用 generate_*；
3. **告警**：DLQ 长度 ≥1 即触发 critical 监控指标，强制人工核对；
4. **持久化是条件式的（2026-09-17 诚实化 · 共享适配层审计 D-1）**：
   仅当 ``__init__(persist_cb=...)`` 注入了持久化回调（如 ``EventDLQStore``）时，
   才「同时写 SQLite，进程崩溃后重启可恢复」。
   **共享单例 ``get_event_dlq()`` 默认 ``persist_cb=None`` ⇒ 纯内存，进程崩溃即全部
   失败回报蒸发**（同口径声明见 ``adapters/huaxin/event_dlq_sqlite.py`` 模块 docstring：
   「``get_event_dlq()`` 单例默认 ``persist_cb=None`` —— 进程崩溃 / 重启即丢失」）。
   ``enqueue`` 在无 ``persist_cb`` 时**首次**打一条 WARNING，使「无持久化」可观测
   （防误以为已有崩溃恢复能力）。
   **是否把持久化层迁出冻结区 / 随单通道收敛接上共享单例，属待裁决项**（台账 D-1）。

本模块同时提供入队接口与重试 worker (``run_event_dlq_retry_loop``);
ExecutionClient 在 ``_connect`` 时通过 ``asyncio.create_task`` 启动 worker,
``_disconnect`` 时 cancel.

S-005 修复 (2026-05-24): 实现重试 worker.
旧实现 ``pop_due`` / ``requeue`` 全仓 0 调用 —— 失败事件 enqueue 后永不消费,
"事件不再永久丢失"承诺未兑现. 新增:
- ``enqueue`` 接受可选 ``retry_fn`` 闭包 (NT generate_order_* lambda),
  worker dispatch 时直接调用闭包, 免去 NT 类型重建 (StrategyId / Quantity 等
  Cython 对象无法从 str payload 完整还原).
- ``run_event_dlq_retry_loop``: 1s 周期 ``pop_due`` → 调 ``retry_fn`` →
  成功 ``mark_done`` + 若 event_type=="order_filled" 调
  ``client.notify_algo_on_fill_if_set`` 回灌 (S-009-followup F1 同一治理);
  失败 ``requeue`` 走指数退避; ``retry_count >= max_retries`` 不再 requeue,
  critical log + 丢弃.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from collections import deque
from collections.abc import Callable
from typing import Any

from my_trader_pkg.common.clock import clock

logger = logging.getLogger("hx.huaxin.dlq")

DEFAULT_RETRY_INTERVAL_S: float = 1.0
DEFAULT_MAX_RETRIES: int = 5


class EventDLQ:
    """事件死信队列，线程安全."""

    __slots__ = (
        "_alert_cb",
        "_lock",
        "_max_size",
        "_no_persist_warned",
        "_persist_cb",
        "_queue",
        "_total_drained",
        "_total_dropped",
        "_total_enqueued",
    )

    def __init__(
        self,
        max_size: int = 10000,
        persist_cb: Callable[[dict], None] | None = None,
        alert_cb: Callable[[dict], None] | None = None,
    ) -> None:
        self._queue: deque[dict] = deque()
        self._lock = threading.Lock()
        self._max_size = max_size
        self._total_enqueued = 0
        self._total_drained = 0
        self._total_dropped = 0
        self._persist_cb = persist_cb
        self._no_persist_warned = False  # D-1：无持久化只告警一次（热路径不可反复刷日志）
        self._alert_cb = alert_cb

    @property
    def size(self) -> int:
        with self._lock:
            return len(self._queue)

    def _sync_prometheus(self) -> None:
        """AW-4（告警接线审计 2026-09-16）：把积压/累计值同步到 Prometheus 指标。

        hx_huaxin_dlq_size / hx_huaxin_dlq_enqueued_total / hx_huaxin_dlq_drained_total
        三个指标此前零 feeder —— 共享 DLQ（含 xtquant 主通道 6 个写入口）的积压
        对 :9100/metrics 完全不可见。每次状态转移（enqueue / mark_done /
        mark_dropped）后从内部计数器做幂等绝对值同步（_Counter.set_total，
        漏调一轮也不会永久性偏低）。best-effort：registry 不可用 / 指标缺失时
        静默跳过，绝不影响交易回调路径。
        """
        try:
            import my_trader_pkg.common.metrics_server as _ms

            reg = getattr(_ms, "registry", None)
            if reg is None:
                return
            with self._lock:
                size = len(self._queue)
                enq = self._total_enqueued
                drn = self._total_drained
            reg.huaxin_dlq_size.set(float(size))
            reg.huaxin_dlq_enqueued_total.set_total(enq)
            reg.huaxin_dlq_drained_total.set_total(drn)
        except Exception:
            logger.debug("DLQ 指标同步失败（non-fatal）", exc_info=True)

    def enqueue(
        self,
        event_type: str,
        client_order_id: str,
        payload: dict,
        error: str,
        retry_fn: Callable[[], None] | None = None,
    ) -> None:
        """入队一条失败事件.

        Parameters
        ----------
        event_type / client_order_id / payload / error : 见 docstring 顶部.
        retry_fn : Optional[Callable[[], None]]
            S-005 (2026-05-24): 失败事件的重试闭包. ``_emit_nt_event_safely``
            把已构造好的 ``generate_order_*`` lambda 一并传入, retry worker
            pop_due 后直接调用闭包,免去从 str payload 还原 NT 类型对象
            (StrategyId / Quantity 等 Cython 类型无法从 str 完整重建). 闭包
            为 None 时 worker 视为"无法 retry"直接丢弃 + critical log.
        """
        entry = {
            "ts_ns": clock.wall_ns(),
            "event_type": event_type,
            "client_order_id": client_order_id,
            "payload": payload,
            "error": error,
            "retry_count": 0,
            "next_retry_ns": clock.wall_ns() + 1_000_000_000,  # +1s
            "retry_fn": retry_fn,
        }
        # S-005 PR3 (2026-05-24): 容量溢出的 dropped entry / 日志 / cb 调用从锁内挪到锁外.
        # 旧实现 (line 121-144) 在 `with self._lock:` 持锁块内同步调 _alert_cb / _persist_cb,
        # 而 PR3 接通后 _alert_cb → send_alert → 同步走多个 webhook (每个最坏 10s 超时,
        # 见 alert_notifier.py:415). 一次大爆发可让 enqueue 持锁数十秒, 所有并发 enqueue /
        # size / stats / pop_due 全部阻塞 -> 雪崩. 收集 dropped 到本地列表 + 出锁后逐个分发,
        # 保留逐条调 cb 的语义不变, 但 IO 在锁外.
        overflow_records: list[tuple[dict, int]] = []
        with self._lock:
            self._queue.append(entry)
            self._total_enqueued += 1
            # S-005 PR2 (2026-05-24): persist_cb 必须在 lock 内同步调用 ——
            # 否则 release lock 后 worker pop_due 抢走 entry, dispatch 成功 →
            # mark_done(entry) cb 看到的 entry 仍无 ``_dlq_row_id`` (主线程还
            # 没来得及 INSERT) → 走 `row_id is None and no drop/done` 分支被
            # 当作"新入队"再 INSERT 一行 pending; 主线程后续 INSERT 又来一行
            # → SQLite 残留 2 行 pending, 下次重启被误判为"假崩溃事件" + 走
            # missing_retry_fn 走 dropped, 扰乱审计闭环.
            # 把 cb 拽进 lock 内, 保证 entry 离开 lock 时已带 row_id, 代价是
            # cb 慢会延后续 enqueue/pop_due 调用; SQLite autocommit INSERT
            # 通常 <1ms, 实战可承受.
            # 修复 (audit/#275, 2026-05-28): S-005 PR3 (容量溢出 IO 挪锁外) 重构时
            # 把本 normal cb 块也误挪进 for-overflow 循环, 结果不溢出时 cb 永远不调.
            # 5 个 master 预存测试 (test_event_dlq{,_sqlite}.py) 均失败. 现还原到
            # PR2 应有位置: 锁内, append 后, 容量检查前. 见 audit/#275 后续 PR.
            if self._persist_cb is not None:
                try:
                    self._persist_cb(entry)
                except Exception:
                    logger.exception("DLQ 持久化失败（non-fatal）")
            elif not self._no_persist_warned:
                # D-1（共享适配层审计，2026-09-17）：无 persist_cb = 纯内存队列，
                # 进程崩溃/重启即全部失败回报蒸发。此前该事实**完全静默**（模块 docstring
                # 却承诺「崩溃后可恢复」）⇒ 运维会高估恢复能力。此处只在**首次** enqueue
                # 打一条 WARNING（热路径，不可反复刷日志），并置位标志。
                self._no_persist_warned = True
                logger.warning(
                    "事件 DLQ 未接持久化（persist_cb=None）：纯内存队列，进程崩溃/重启后"
                    "积压的失败回报将全部丢失。如需崩溃恢复，请在构造时注入 persist_cb"
                    "（共享单例 get_event_dlq() 默认未注入，见台账 D-1 待裁决）",
                )
            while len(self._queue) > self._max_size:
                dropped = self._queue.popleft()
                self._total_dropped += 1
                dropped["overflow_dropped"] = True
                dropped["dropped_at_ns"] = clock.wall_ns()
                # audit/#275 follow-up (PR #321 持久化主路径修好后暴露): overflow
                # 驱逐 entry 必须带 drop_reason, 否则 event_dlq_sqlite.persist_entry
                # 走 else 分支只 debug log → SQLite 行卡 status='pending', 实际已丢.
                # 重启 replay_unfinished_into_dlq 会把它当 pending 拉回 → mark_dropped(
                # "missing_retry_fn") 兜底但扰乱审计闭环 (drop_reason 错认).
                dropped["drop_reason"] = "overflow_evicted"
                # 在锁内拍 total_dropped 快照, 锁外日志才能复现"该次累计值"语义.
                overflow_records.append((dropped, self._total_dropped))

        # D-1（2026-09-17）：溢出丢弃的「去向」依 persist_cb 是否接线而定 —— 无 persist_cb 时
        # 「已持久化到外部存储」是**假声明**（事件已彻底丢失），运维会据错误文案降级核对。
        _persist_note = (
            "已持久化到外部存储"
            if self._persist_cb is not None
            else "无 persist_cb：该事件已彻底丢失（不可恢复）"
        )
        for dropped, total_snap in overflow_records:
            logger.critical(
                "DLQ 容量溢出，丢弃最旧事件（%s）: type=%s coid=%s "
                "retry_count=%d error=%s total_dropped=%d",
                _persist_note,
                dropped.get("event_type"),
                dropped.get("client_order_id"),
                dropped.get("retry_count", 0),
                str(dropped.get("error", ""))[:200],
                total_snap,
            )
            if self._persist_cb is not None:
                try:
                    self._persist_cb(dropped)
                except Exception:
                    logger.exception("DLQ 溢出事件持久化失败（non-fatal）")
            if self._alert_cb is not None:
                try:
                    self._alert_cb(dropped)
                except Exception:
                    logger.exception("DLQ 溢出事件告警回调失败（non-fatal）")

        # alert_cb 仍放 lock 外: 未来 PR3 告警通道可能走 HTTP / Kafka,
        # 不能阻塞 deque 读写. 容忍其乱序到达 —— 告警的"漏报 / 重复"远比
        # "持久化错乱 / 假崩溃事件"易处理.
        if self._alert_cb is not None:
            try:
                self._alert_cb(entry)
            except Exception:
                logger.exception("DLQ 告警回调失败（non-fatal）")

        logger.critical(
            "事件入死信队列: type=%s coid=%s error=%s queue_size=%d",
            event_type,
            client_order_id,
            error[:200],
            len(self._queue),
        )
        self._sync_prometheus()

    def pop_due(self, now_ns: int, max_items: int = 100) -> list[dict]:
        """取出到达重试时间的事件（按 FIFO）."""
        ready: list[dict] = []
        with self._lock:
            remaining: deque[dict] = deque()
            while self._queue and len(ready) < max_items:
                # 外部回放层/误用可向队列注入非 dict 条目（AC-08 保护分支）：
                # 显式 Any 表达，避免 mypy 把 isinstance 保护判为死代码。
                entry: Any = self._queue.popleft()
                if not isinstance(entry, dict):
                    # AC-08（本审计 2026-09-15）：条目级损坏（非 dict）—— 旧实现
                    # entry.get 直接 AttributeError 穿透，此刻已 pop 进 ready/
                    # remaining 局部变量的兄弟条目全部蒸发、self._queue 停在中间态
                    # （20a55607a 只修了值级损坏；SQLite 回放层/外部误用可注入）。
                    # 处置：合成毒丸条目交 dispatch 走 mark_dropped("missing_retry_fn")
                    # 正常丢弃通道——会计与告警齐备，兄弟不蒸发，队列状态完好。
                    logger.critical("DLQ 条目级损坏（非 dict），转入丢弃通道: %r", entry)
                    ready.append(
                        {
                            "ts_ns": clock.wall_ns(),
                            "event_type": "corrupt_entry",
                            "client_order_id": repr(entry)[:32],
                            "payload": {},
                            "error": "entry is not a dict (corrupt)",
                            "retry_count": 0,
                            "next_retry_ns": 0,
                            "retry_fn": None,
                        }
                    )
                    continue
                # 缺键 / None / 非数字：立即到期，交给 dispatch 丢弃或重试。
                # 旧实现 entry["next_retry_ns"] 抛 KeyError/TypeError 时，
                # 本轮已 pop 的兄弟既不回队也不在返回值里 → 回报蒸发。
                raw_ns = entry.get("next_retry_ns")
                due_ns = 0
                if raw_ns is not None:
                    try:
                        due_ns = int(raw_ns)
                    except (TypeError, ValueError, OverflowError):
                        due_ns = 0
                if due_ns <= now_ns:
                    ready.append(entry)
                else:
                    remaining.append(entry)
                    # BUG-004 修复: 不再 break, 继续遍历后续条目。DLQ 队列**不保证**按
                    # next_retry_ns 有序(requeue 以不同退避延迟 append 到队尾),break 会
                    # 让排在某个长退避未到期条目之后的已到期条目被漏取, 重试被推迟。
            # 把剩下的复位
            while self._queue:
                remaining.append(self._queue.popleft())
            self._queue = remaining
        return ready

    def requeue(self, entry: dict) -> None:
        """重试失败后重新入队（指数退避）."""
        # AC-09（本审计 2026-09-15）：非数字字符串（如 "abc"）在旧 ``or 0`` 写法
        # 下仍抛 ValueError → run loop 外层兜底把本该重试的条目误标
        # dispatch_exception 丢弃。与 alerts 层（a46bf38eb/a21432ee7）对齐的完整解析。
        retry = _safe_retry_count(entry) + 1
        # 指数退避：1s, 5s, 30s, 5min, 30min（封顶）
        backoffs_ns = (
            1_000_000_000,
            5_000_000_000,
            30_000_000_000,
            300_000_000_000,
            1_800_000_000_000,
        )
        delay = backoffs_ns[min(retry - 1, len(backoffs_ns) - 1)]
        entry["retry_count"] = retry
        entry["next_retry_ns"] = clock.wall_ns() + delay
        # R3-T5-K-RELIAB-01: persist 必须在 lock 内、append 之后同步调用，
        # 与 enqueue 同口径。漏调则崩溃重启后 SQLite 仍是旧 retry_count /
        # next_retry_ns，max_retries 与退避台阶跨进程失效。
        with self._lock:
            self._queue.append(entry)
            if self._persist_cb is not None:
                try:
                    self._persist_cb(entry)
                except Exception:
                    logger.exception("DLQ requeue 持久化失败（non-fatal）")

    def restore_unconsumed(self, entry: dict) -> None:
        """关停回灌：原样放回，不增加 retry_count、不改退避。

        ``requeue`` 表示「这次尝试失败」。cancel 打断不是失败：当前条未完成，
        本批剩余更从未派发。白扣 retry 会让从未真正 retry_fn 的条目提前
        撞上 max_retries 被丢弃。
        """
        with self._lock:
            self._queue.append(entry)
            if self._persist_cb is not None:
                try:
                    self._persist_cb(entry)
                except Exception:
                    logger.exception("DLQ restore 持久化失败（non-fatal）")

    def mark_done(self, entry: dict | None = None) -> None:
        """重试成功，维护计数; 若已注入 ``_persist_cb`` 同步标 SQLite ``status='done'``.

        S-005 PR2 (2026-05-24): ``entry`` 参数为可选, 保持向后兼容
        (旧无参 caller 仍可用). 新 caller (``_dispatch_one_entry``) 应传 entry,
        让 SQLite 持久化层能把对应行从 ``pending`` 改为 ``done`` —— 否则
        重启回放会把已成功消费的 entry 当成 pending 再次拉起.

        cb 异常吞掉不阻断 —— 与 ``mark_dropped`` 同样的"non-fatal"语义,
        DLQ 落盘失败不能反过来阻断成功路径.
        """
        with self._lock:
            self._total_drained += 1
        if entry is not None and self._persist_cb is not None:
            entry["done_at_ns"] = clock.wall_ns()
            try:
                self._persist_cb(entry)
            except Exception:
                logger.exception("DLQ mark_done 持久化失败 (non-fatal)")
        self._sync_prometheus()

    def mark_dropped(self, entry: dict, reason: str) -> None:
        """S-005 (2026-05-24): 重试达上限 / 闭包缺失等"不可恢复"路径专用.

        旧实现只有 ``mark_done`` 走成功路径, 而 retry worker 丢弃事件时
        既不增 ``_total_drained`` 也不增 ``_total_dropped`` (后者仅 enqueue
        容量溢出走), 形成会计黑洞 —— Web/Prom 看 size=0 / drained=0 / dropped=0
        无法察觉事件凭空蒸发.

        本方法:
          - 递增 ``_total_dropped`` 让指标曲线感知丢弃
          - 调 ``_persist_cb`` (若已注入) 让 PR2 SQLite 能记录 "终态-已丢弃" entry
          - 调 ``_alert_cb`` (若已注入) 让 PR3 告警通道收到"人工核对"信号
          - cb 异常吞掉不阻断
        """
        with self._lock:
            self._total_dropped += 1
        entry["drop_reason"] = reason
        entry["dropped_at_ns"] = clock.wall_ns()
        if self._persist_cb is not None:
            try:
                self._persist_cb(entry)
            except Exception:
                logger.exception("DLQ mark_dropped 持久化失败 (non-fatal)")
        if self._alert_cb is not None:
            try:
                self._alert_cb(entry)
            except Exception:
                logger.exception("DLQ mark_dropped 告警回调失败 (non-fatal)")
        self._sync_prometheus()

    def install_persist_cb(self, cb: Callable[[dict], None]) -> None:
        """S-005 PR2 (2026-05-24): 让外部 (HuaxinExecutionClient.__init__) 在
        单例创建后注入 SQLite 持久化 cb.

        - 幂等覆盖式: 重复调用以最后一次为准 (测试 fixture 用 monkeypatch 即可);
        - 与 ``__init__`` 的 ``persist_cb=`` 等价, 但单例 ``get_event_dlq()``
          创建时无法已知 cb (会导致循环 import), 故必须开放后注入路径.
        """
        self._persist_cb = cb

    def install_alert_cb(self, cb: Callable[[dict], None]) -> None:
        """与 ``install_persist_cb`` 同款, 为后续 PR3 告警通道预留接口."""
        self._alert_cb = cb

    def stats(self) -> dict:
        with self._lock:
            return {
                "size": len(self._queue),
                "enqueued_total": self._total_enqueued,
                "drained_total": self._total_drained,
                "dropped_total": self._total_dropped,
            }


_GLOBAL_DLQ: EventDLQ | None = None
_DLQ_LOCK = threading.Lock()


def get_event_dlq() -> EventDLQ:
    global _GLOBAL_DLQ
    if _GLOBAL_DLQ is None:
        with _DLQ_LOCK:
            if _GLOBAL_DLQ is None:
                # S-005 PR3 (2026-05-24): 单例首创时注入 alert_cb,
                # 把 enqueue / 容量溢出 / mark_dropped 桥接到
                # adapters.alert_notifier.send_alert. 运维通过已配置的
                # Slack / 邮件 / 钉钉等通道感知 “事件不再永久丢失” 承诺的
                # 告警面 (旧实现 alert_cb=None, DLQ 入队 / 丢弃运维无感).
                # 延迟 import 避免 alert_notifier 模块依赖链在启动早期被强制加载.
                from my_trader_pkg.adapters.common.event_dlq_alerts import dlq_alert_cb

                _GLOBAL_DLQ = EventDLQ(alert_cb=dlq_alert_cb)
    return _GLOBAL_DLQ


def reset_event_dlq_for_test() -> None:
    """测试辅助: 复位 ``get_event_dlq()`` 模块级单例, 避免跨测试 DLQ 泄漏.

    不调用 ``get_event_dlq()`` 以免意外构造尚未存在的单例; 仅置
    ``_GLOBAL_DLQ = None``, 下次生产路径再按需 lazy 创建干净实例.
    """
    global _GLOBAL_DLQ
    with _DLQ_LOCK:
        _GLOBAL_DLQ = None


def _safe_retry_count(entry: dict) -> int:
    """AC-09（本审计 2026-09-15）：retry_count 完整安全解析.

    旧 ``int(entry.get("retry_count") or 0)`` 三处只防 None；非数字字符串
    （"abc"，回放层/序列化损坏可注入）仍抛 ValueError——dispatch 成功路径的
    日志行在 mark_done 之后抛出即「已成功条目被误标丢弃 + 假 critical」双终态。
    与 alerts 层（a46bf38eb None / a21432ee7 OverflowError）解析面对齐。
    """
    raw = entry.get("retry_count", 0)
    count = 0
    try:
        count = int(raw) if raw is not None else 0
    except (TypeError, ValueError, OverflowError) as e:
        # 损坏的 retry_count（回放层/序列化注入）按 0 计, 由下方统一出口返回 ——
        # 留痕不静默（棘轮 code_debt_fail_open_returns 口径: 不在 except 内裸
        # return 确定空值; 计数语义逐位等价）。
        logger.warning("DLQ retry_count 不可解析, 按 0 计: %r: %s", raw, e)
    return count


async def _dispatch_one_entry(
    client: Any,
    entry: dict,
    dlq: EventDLQ,
    max_retries: int,
) -> bool:
    """S-005: 处理一条 DLQ entry, 返回 True=成功消费, False=已 requeue 或丢弃.

    成功 → ``mark_done`` + (order_filled 时) ``notify_algo_on_fill_if_set``.
    失败且 ``retry_count + 1 < max_retries`` → ``requeue`` 走指数退避.
    失败且达上限 → critical log + 丢弃 (不 requeue, 避免 deque 无限堆积).
    """
    event_type = entry.get("event_type", "<unknown>")
    coid = entry.get("client_order_id", "<unknown>")
    retry_fn: Callable[[], None] | None = entry.get("retry_fn")
    if retry_fn is None:
        logger.critical(
            "DLQ entry 无 retry_fn 闭包, 无法重试, 丢弃: type=%s coid=%s retry_count=%d",
            event_type,
            coid,
            _safe_retry_count(entry),
        )
        dlq.mark_dropped(entry, reason="missing_retry_fn")
        return False
    try:
        retry_fn()
    except Exception as e:
        retry_count = _safe_retry_count(entry)
        if retry_count + 1 >= max_retries:
            logger.critical(
                "DLQ 事件重试已达上限 (%d 次) 仍失败, 丢弃 + 人工核对: "
                "type=%s coid=%s last_error=%s",
                max_retries,
                event_type,
                coid,
                str(e)[:200],
                exc_info=True,
            )
            entry["last_error"] = str(e)[:500]
            dlq.mark_dropped(entry, reason="max_retries_exceeded")
            return False
        logger.warning(
            "DLQ 事件重试失败(第 %d 次), requeue 退避: type=%s coid=%s error=%s",
            retry_count + 1,
            event_type,
            coid,
            str(e)[:200],
        )
        dlq.requeue(entry)
        return False
    dlq.mark_done(entry)
    # `or 0` (24h 审计 20260825): 此处在 mark_done 之后, 若因 None 值抛
    # TypeError 会被外层兜底 requeue —— 已完成条目被重复派发
    logger.info(
        "DLQ 事件重试成功: type=%s coid=%s after %d retries",
        event_type,
        coid,
        _safe_retry_count(entry),
    )
    if event_type == "order_filled":
        # payload["quantity"] enqueue 时是 float(report.quantity) — helper 内部
        # 自己做 int(last_qty) 转换, 这里直接传 float, 不做冗余 int 化以避免
        # 双层截断 (虽然 A 股股数已是整数, 但保守起见走单转换链).
        payload = entry.get("payload", {}) or {}
        last_qty = payload.get("quantity", 0)
        trade_id = payload.get("trade_id", "")
        notify_fn = getattr(client, "notify_algo_on_fill_if_set", None)
        if notify_fn is not None:
            try:
                notify_fn(coid, last_qty, trade_id)
            except Exception as e:
                # helper 内部本就 try/except, 这里只是双保险
                logger.warning("S-005: DLQ 重试成功后 notify_algo_on_fill_if_set 抛异常: %s", e)
    return True


async def run_event_dlq_retry_loop(
    client: Any,
    *,
    interval_s: float = DEFAULT_RETRY_INTERVAL_S,
    max_retries: int = DEFAULT_MAX_RETRIES,
    max_items_per_cycle: int = 100,
) -> None:
    """S-005 (2026-05-24): DLQ 重试 worker 主循环.

    周期性 ``pop_due`` 并 dispatch entry["retry_fn"]:
      - 成功 → mark_done + (order_filled 时) notify_algo_on_fill_if_set
      - 失败 → requeue (指数退避) 直到 retry_count >= max_retries 丢弃 + critical log
      - 无 retry_fn 闭包 → 丢弃 + critical log

    退出条件:
      - ``client._dlq_retry_running`` 置 False (正常 stop)
      - asyncio task cancel (disconnect / shutdown)
    """
    dlq = get_event_dlq()
    logger.info("DLQ 重试 worker 启动: interval=%ss max_retries=%d", interval_s, max_retries)
    try:
        while getattr(client, "_dlq_retry_running", False):
            try:
                await asyncio.sleep(interval_s)
            except asyncio.CancelledError:
                break
            try:
                ready = dlq.pop_due(clock.wall_ns(), max_items=max_items_per_cycle)
            except Exception as e:
                logger.exception("DLQ pop_due 异常 (non-fatal): %s", e)
                continue
            for idx, entry in enumerate(ready):
                try:
                    # 生产 _dispatch_one_entry 体内无 await；条目间让步，
                    # 否则 CancelledError 要等到下一轮 pop_due，本批回灌成死代码。
                    await asyncio.sleep(0)
                    await _dispatch_one_entry(client, entry, dlq, max_retries)
                except asyncio.CancelledError:
                    # R3-T5-DLQ-02：CancelledError 是 BaseException。
                    # pop_due 已出队；本条 + 本批剩余必须回灌后再向外抛。
                    leftovers = [entry, *ready[idx + 1 :]]
                    for leftover in leftovers:
                        try:
                            dlq.restore_unconsumed(leftover)
                        except Exception:
                            logger.exception(
                                "DLQ cancel 回灌失败, 标记丢弃 coid=%s",
                                leftover.get("client_order_id"),
                            )
                            try:
                                dlq.mark_dropped(
                                    leftover,
                                    reason="cancelled_during_dispatch",
                                )
                            except Exception:
                                logger.exception("DLQ cancel 后 mark_dropped 仍失败")
                    raise
                except Exception as e:
                    logger.exception("DLQ dispatch entry 异常 (non-fatal): %s", e)
                    # R3-T5-K-RELIAB-03：pop_due 已出队，外层吞异常不得蒸发。
                    try:
                        dlq.requeue(entry)
                    except Exception:
                        logger.exception("DLQ dispatch 异常后 requeue 失败, 标记丢弃")
                        try:
                            dlq.mark_dropped(entry, reason="dispatch_exception")
                        except Exception:
                            logger.exception("DLQ dispatch 异常后 mark_dropped 仍失败")
    finally:
        logger.info("DLQ 重试 worker 已退出: stats=%s", dlq.stats())


__all__ = [
    "DEFAULT_MAX_RETRIES",
    "DEFAULT_RETRY_INTERVAL_S",
    "EventDLQ",
    "get_event_dlq",
    "reset_event_dlq_for_test",
    "run_event_dlq_retry_loop",
]
