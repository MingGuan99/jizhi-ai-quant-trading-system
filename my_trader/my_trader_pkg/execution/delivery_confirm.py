"""成交确认服务（rc7 SPEC §6.1/§6.4/§6.7 的离线可验证核心）。

职责边界
--------
运行在执行客户端事件循环上（由调用方 ``create_task`` 监督），对「待确认集合」
做**有界轮询复核**：入队 ≠ 已应用，rc7 中原生订单事件只经 typed router 投递给
owner Strategy，因此不能假设输出 fill 后立刻可读 cache。本服务只经注入的校验器
读取“当前节点事实”，绝不写 NT cache、绝不重发 fill、绝不把成交改成拒单。

- 校验器注入：``set_checkers(nt_order_confirmed=fn, economic_coverage_confirmed=fn,
  participants=[(name, fn), ...])``，签名 ``fn(fact, record) -> bool``。
- 阶段推进：``NT_ENQUEUED -> NT_ORDER_CONFIRMED -> ECONOMIC_COVERAGE_CONFIRMED
  -> PARTICIPANTS_CONFIRMED -> RESERVES_CONFIRMED -> COMPLETE``；每个事实每轮
  最多前进一级（有界工作），全部写经 :class:`ExecutionDeliveryRepo` 幂等落库。
- 参与者 receipt 走仓库幂等：校验器通过后登记 receipt，重复 submit/轮询不会
  重复执行参与者副作用（净副作用一次）。
- deadline（默认 2 s）只触发诊断计数/告警回调，不改变事实阶段、不重发 fill。
- 可观测：``counters`` 暴露 advance / expired / quarantined / check_errors /
  submitted；另可选 ``on_expired`` / ``on_advanced`` / ``on_diagnostic`` 回调。
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable, Sequence
from typing import Any

from my_trader_pkg.engine.execution_delivery_repo import (
    STAGES,
    ExecutionDeliveryRepo,
    FactRecord,
    TradeFact,
)

logger = logging.getLogger(__name__)

_STAGE_INDEX: dict[str, int] = {stage: index for index, stage in enumerate(STAGES)}

#: 校验器：读取当前节点事实是否已体现该阶段；返回 True 才允许推进。
StageChecker = Callable[[TradeFact, FactRecord], bool]

_ENTRY_STAGE = "NT_ENQUEUED"
_COMPLETE_STAGE = "COMPLETE"


def _validate_checker(checker: Any, *, name: str) -> StageChecker | None:
    if checker is None:
        return None
    if not callable(checker):
        raise TypeError(f"{name} 必须是可调用对象: {checker!r}")
    return checker


def _stop_requested(stop_event: Any) -> bool:
    is_set = getattr(stop_event, "is_set", None)
    if not callable(is_set):
        raise TypeError("stop_event 必须提供 is_set()（threading.Event / asyncio.Event）")
    return bool(is_set())


class DeliveryConfirmationService:
    """执行客户端 loop 上的成交确认服务（不依赖第三方库）。

    参数
    ----
    repo :
        :class:`ExecutionDeliveryRepo` 实例（耐久事实/阶段/receipt 的真相源）。
    clock :
        返回纳秒整数的单调时钟；测试注入假时钟，默认 ``time.monotonic_ns``。
    deadline_s :
        确认 deadline（秒）；超时只发诊断，不改变真实成交语义。
    poll_interval_s :
        ``run()`` 循环的复核间隔（秒）；确认仍以校验器复核结果为准，不用 sleep 当确认。
    on_expired / on_advanced / on_diagnostic :
        可选诊断回调；回调异常只记日志，不打断确认流程。
    """

    def __init__(
        self,
        repo: ExecutionDeliveryRepo,
        *,
        clock: Callable[[], int] | None = None,
        deadline_s: float = 2.0,
        poll_interval_s: float = 0.05,
        on_expired: Callable[[str, str, int], None] | None = None,
        on_advanced: Callable[[str, str], None] | None = None,
        on_diagnostic: Callable[[str, str, str], None] | None = None,
    ) -> None:
        if deadline_s <= 0:
            raise ValueError(f"deadline_s 必须为正: {deadline_s!r}")
        if poll_interval_s <= 0:
            raise ValueError(f"poll_interval_s 必须为正: {poll_interval_s!r}")
        self._repo = repo
        self._clock = clock if clock is not None else time.monotonic_ns
        self._deadline_ns = int(deadline_s * 1_000_000_000)
        self._poll_interval_s = float(poll_interval_s)
        self._on_expired = on_expired
        self._on_advanced = on_advanced
        self._on_diagnostic = on_diagnostic
        self._nt_order_confirmed: StageChecker | None = None
        self._economic_coverage_confirmed: StageChecker | None = None
        self._participants: list[tuple[str, StageChecker]] = []
        self._submitted: set[str] = set()
        self._first_seen_ns: dict[str, int] = {}
        self._expired_reported: set[str] = set()
        self._quarantined_reported: set[str] = set()
        self._counters: dict[str, int] = {
            "advance": 0,
            "expired": 0,
            "quarantined": 0,
            "check_errors": 0,
            "submitted": 0,
        }
        self._stopped = False

    # ------------------------------------------------------------------
    # 注入与外部控制
    # ------------------------------------------------------------------
    def set_checkers(
        self,
        nt_order_confirmed: StageChecker | None = None,
        economic_coverage_confirmed: StageChecker | None = None,
        participants: Sequence[tuple[str, StageChecker]] | None = None,
    ) -> None:
        """注入/替换校验器；``participants`` 顺序即 receipt 顺序。"""
        self._nt_order_confirmed = _validate_checker(nt_order_confirmed, name="nt_order_confirmed")
        self._economic_coverage_confirmed = _validate_checker(
            economic_coverage_confirmed, name="economic_coverage_confirmed"
        )
        participant_list: list[tuple[str, StageChecker]] = []
        seen_names: set[str] = set()
        for item in participants or ():
            if not isinstance(item, tuple) or len(item) != 2:
                raise TypeError(f"participants 项必须是 (name, checker) 二元组: {item!r}")
            name, checker = item
            if not isinstance(name, str) or not name.strip():
                raise ValueError(f"参与者名必须是非空字符串: {name!r}")
            if name in seen_names:
                raise ValueError(f"参与者名重复: {name!r}")
            validated = _validate_checker(checker, name=f"participants[{name}]")
            if validated is None:
                raise ValueError(f"参与者校验器不能为 None: {name!r}")
            seen_names.add(name)
            participant_list.append((name, validated))
        self._participants = participant_list

    def submit(self, fact_key: str) -> None:
        """安排一次复核（下一轮 ``run_once`` 立即处理，不用固定 sleep 当确认）。"""
        if not isinstance(fact_key, str) or not fact_key.strip():
            raise ValueError(f"fact_key 必须是非空字符串: {fact_key!r}")
        self._submitted.add(fact_key)
        self._counters["submitted"] += 1

    def stop(self) -> None:
        """请求 ``run()`` 退出；幂等。"""
        self._stopped = True

    @property
    def counters(self) -> dict[str, int]:
        """累计可观测计数（advance/expired/quarantined/check_errors/submitted）。"""
        return dict(self._counters)

    # ------------------------------------------------------------------
    # 复核
    # ------------------------------------------------------------------
    async def run_once(self, limit: int = 100) -> dict[str, int]:
        """单次有界复核；返回累计计数快照。DB 不可用向调用方抛出（fail-closed）。"""
        if limit <= 0:
            return dict(self._counters)
        candidates: list[str] = []
        seen: set[str] = set()
        for key in tuple(self._submitted):
            if key in seen:
                continue
            candidates.append(key)
            seen.add(key)
            if len(candidates) >= limit:
                break
        if len(candidates) < limit:
            for record in self._repo.pending_facts(below=_COMPLETE_STAGE, limit=limit):
                if record.fact_key in seen:
                    continue
                candidates.append(record.fact_key)
                seen.add(record.fact_key)
                if len(candidates) >= limit:
                    break
        for fact_key in candidates:
            self._review_one(fact_key)
        return dict(self._counters)

    def _review_one(self, fact_key: str) -> None:
        record = self._repo.fact(fact_key)
        if record is None:
            self._forget(fact_key)
            return
        if record.conflict:
            if fact_key not in self._quarantined_reported:
                self._quarantined_reported.add(fact_key)
                self._counters["quarantined"] += 1
                self._emit_diagnostic("quarantined", fact_key, "事实已隔离，等待人工处理")
            self._forget(fact_key)
            return
        stage = record.stage
        if stage == _COMPLETE_STAGE:
            self._forget(fact_key)
            return
        stage_index = _STAGE_INDEX.get(stage, -1)
        if stage_index < _STAGE_INDEX[_ENTRY_STAGE]:
            # 尚未输出 fill / 未入队，不属于确认集合；不触发 deadline 诊断。
            return
        now_ns = int(self._clock())
        first_seen_ns = self._first_seen_ns.setdefault(fact_key, now_ns)
        elapsed_ns = now_ns - first_seen_ns
        if elapsed_ns >= self._deadline_ns and fact_key not in self._expired_reported:
            self._expired_reported.add(fact_key)
            self._counters["expired"] += 1
            self._emit(self._on_expired, fact_key, stage, elapsed_ns)
        advanced_stage = self._try_advance(fact_key, record)
        if advanced_stage is not None:
            self._counters["advance"] += 1
            self._submitted.discard(fact_key)

    def _try_advance(self, fact_key: str, record: FactRecord) -> str | None:
        fact = self._repo.trade_fact(fact_key)
        if fact is None:
            return None
        stage = record.stage
        if stage == "NT_ENQUEUED":
            if not self._call_checker(self._nt_order_confirmed, fact, record):
                return None
            return self._mark(fact_key, "NT_ORDER_CONFIRMED")
        if stage == "NT_ORDER_CONFIRMED":
            if not self._call_checker(self._economic_coverage_confirmed, fact, record):
                return None
            return self._mark(fact_key, "ECONOMIC_COVERAGE_CONFIRMED")
        if stage == "ECONOMIC_COVERAGE_CONFIRMED":
            return self._advance_participants(fact_key, fact, record)
        if stage == "PARTICIPANTS_CONFIRMED":
            if not self._repo.fact_reserves_settled(fact_key):
                return None
            return self._mark(fact_key, "RESERVES_CONFIRMED")
        if stage == "RESERVES_CONFIRMED":
            return self._mark(fact_key, _COMPLETE_STAGE)
        return None

    def _advance_participants(
        self,
        fact_key: str,
        fact: TradeFact,
        record: FactRecord,
    ) -> str | None:
        receipts = self._repo.participant_receipts(fact_key)
        for name, checker in self._participants:
            if name in receipts:
                continue
            if not self._call_checker(checker, fact, record):
                return None
            # receipt 幂等：并发的另一轮若已先登记，本次返回 False 也不重复副作用。
            self._repo.add_participant_receipt(fact_key, name)
        return self._mark(fact_key, "PARTICIPANTS_CONFIRMED")

    def _call_checker(
        self,
        checker: StageChecker | None,
        fact: TradeFact,
        record: FactRecord,
    ) -> bool:
        if checker is None:
            return False
        try:
            return bool(checker(fact, record))
        except Exception:
            self._counters["check_errors"] += 1
            logger.exception(
                "成交确认校验器异常（不推进，保留待确认）: fact_key=%s stage=%s",
                fact.fact_key,
                record.stage,
            )
            self._emit_diagnostic("checker_error", fact.fact_key, record.stage)
        return False

    def _mark(self, fact_key: str, stage: str) -> str | None:
        if not self._repo.mark_stage(fact_key, stage):
            return None
        self._emit(self._on_advanced, fact_key, stage)
        return stage

    def _forget(self, fact_key: str) -> None:
        self._submitted.discard(fact_key)
        self._first_seen_ns.pop(fact_key, None)
        self._expired_reported.discard(fact_key)
        self._quarantined_reported.discard(fact_key)

    def _emit(self, callback: Callable[..., None] | None, *args: Any) -> None:
        if callback is None:
            return
        try:
            callback(*args)
        except Exception:
            logger.exception("成交确认服务回调异常（忽略继续）")

    def _emit_diagnostic(self, kind: str, fact_key: str, detail: str) -> None:
        self._emit(self._on_diagnostic, kind, fact_key, detail)

    # ------------------------------------------------------------------
    # 循环
    # ------------------------------------------------------------------
    async def run(self, stop_event: Any) -> None:
        """循环复核直到 ``stop_event`` 置位或 :meth:`stop` 被调用。"""
        if not callable(getattr(stop_event, "is_set", None)):
            raise TypeError("stop_event 必须提供 is_set()（threading.Event / asyncio.Event）")
        while not self._stopped and not _stop_requested(stop_event):
            await self.run_once()
            if self._stopped or _stop_requested(stop_event):
                break
            await asyncio.sleep(self._poll_interval_s)


__all__ = [
    "DeliveryConfirmationService",
    "StageChecker",
]
