"""传输观测与域隔离健康状态。"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass, field, replace
from enum import StrEnum
from time import monotonic_ns
from typing import Any

# 有界去重窗口容量：覆盖重连/claim 重放窗口（秒-分钟级）即可。行情全速
# (~10^3 事件/秒) 下约 1 分钟跨度，超限 FIFO 淘汰最老键；被淘汰键的极旧
# 重放会被放行一次（随后按新事件处理，不破坏 seq/健康状态机），远优于
# 无界集合在长跑节点上的确定性内存耗尽。
EVENT_DEDUP_LIMIT = 65_536


class BoundedEventDedup:
    """事件键有界去重：FIFO 淘汰，防长跑无界增长（内存泄漏修复）。"""

    __slots__ = ("_keys", "_limit")

    def __init__(self, limit: int = EVENT_DEDUP_LIMIT) -> None:
        self._keys: OrderedDict[tuple[str, str, str, str], None] = OrderedDict()
        self._limit = max(1, int(limit))

    def __contains__(self, key: tuple[str, str, str, str]) -> bool:
        return key in self._keys

    def add(self, key: tuple[str, str, str, str]) -> None:
        self._keys[key] = None
        if len(self._keys) > self._limit:
            self._keys.popitem(last=False)

    def __len__(self) -> int:
        return len(self._keys)


class HealthState(StrEnum):
    DISCONNECTED = "DISCONNECTED"
    CONNECTING = "CONNECTING"
    HEALTHY = "HEALTHY"
    STALE = "STALE"
    DEGRADED = "DEGRADED"
    RECOVERING = "RECOVERING"
    BLOCKED = "BLOCKED"


@dataclass(frozen=True, slots=True)
class TransportObservation:
    state: HealthState
    epoch: str = ""
    cursor: str = "0-0"
    stream_lag: int = 0
    last_event_ts_ns: int = 0
    # 本地接收时钟；事件的 emitted_ts_ns 属于桥接端 wall-clock，不能用于
    # freshness 判定。该字段只在本进程收到事件时更新，和远端时间完全隔离。
    last_event_monotonic_ns: int = 0
    last_error: str | None = None
    capabilities: frozenset[str] = frozenset()
    updated_monotonic_ns: int = field(default_factory=monotonic_ns)

    @property
    def healthy(self) -> bool:
        return self.state is HealthState.HEALTHY


class HealthMonitor:
    """单域健康状态容器；不会调用另一域或持有业务状态机。"""

    def __init__(
        self,
        *,
        domain: str,
        freshness_ns: int = 5_000_000_000,
        heartbeat_interval_ns: int = 1_000_000_000,
        recovery_timeout_ns: int = 15_000_000_000,
    ) -> None:
        self.domain = domain
        self.freshness_ns = max(1, int(freshness_ns))
        self.heartbeat_interval_ns = max(1, int(heartbeat_interval_ns))
        self.recovery_timeout_ns = max(1, int(recovery_timeout_ns))
        self._observation = TransportObservation(state=HealthState.DISCONNECTED)
        # 事件去重键必须包含域/stream/epoch/event_id；仅用 event_id 或 order_id
        # 会把不同 stream 的合法事件误判为重复。有界容器：DATA 域全速行情下
        # 每 tick 一键，无界 set 属确定性内存泄漏（每条 4 元组 + set 槽位）。
        self._event_ids = BoundedEventDedup()
        self._last_seq = 0
        self._gap_count = 0
        self._overflow_count = 0
        self._recovery_required = False
        self._last_heartbeat_monotonic_ns = 0
        self._recovery_started_monotonic_ns = 0

    @property
    def observation(self) -> TransportObservation:
        return self._observation

    @property
    def state(self) -> HealthState:
        return self._observation.state

    @property
    def last_seq(self) -> int:
        return self._last_seq

    @property
    def gap_count(self) -> int:
        return self._gap_count

    @property
    def overflow_count(self) -> int:
        return self._overflow_count

    def set_state(
        self, state: HealthState, *, reason: str | None = None, epoch: str | None = None
    ) -> TransportObservation:
        next_state = HealthState(state)
        now = monotonic_ns()
        if next_state is HealthState.RECOVERING and self._recovery_started_monotonic_ns == 0:
            self._recovery_started_monotonic_ns = now
        elif next_state is not HealthState.RECOVERING:
            self._recovery_started_monotonic_ns = 0
        # HEALTHY 只能由显式状态更新（或 mark_recovered）确认恢复；事件回调
        # 本身不能绕过 gap/epoch recovery barrier。
        if next_state is HealthState.HEALTHY:
            self._recovery_required = False
        self._observation = TransportObservation(
            state=next_state,
            epoch=self._observation.epoch if epoch is None else epoch,
            cursor=self._observation.cursor,
            stream_lag=self._observation.stream_lag,
            last_event_ts_ns=self._observation.last_event_ts_ns,
            last_event_monotonic_ns=self._observation.last_event_monotonic_ns,
            last_error=reason,
            capabilities=self._observation.capabilities,
        )
        return self._observation

    def connected(
        self, *, epoch: str | None = None, capabilities: set[str] | frozenset[str] = frozenset()
    ) -> None:
        if epoch is not None and epoch != self._observation.epoch:
            self._last_seq = 0
        self._observation = TransportObservation(
            state=HealthState.CONNECTING,
            epoch=self._observation.epoch if epoch is None else epoch,
            cursor=self._observation.cursor,
            stream_lag=0,
            last_event_ts_ns=self._observation.last_event_ts_ns,
            last_event_monotonic_ns=self._observation.last_event_monotonic_ns,
            capabilities=frozenset(capabilities),
        )
        self._last_heartbeat_monotonic_ns = monotonic_ns()

    def restore_sequence(self, *, epoch: str, seq: int, cursor: str) -> None:
        """从已交付回报恢复水位，健康状态仍由原恢复屏障控制。"""
        self._last_seq = seq
        self._observation = replace(self._observation, epoch=epoch, cursor=cursor)

    def mark_event(
        self,
        *,
        event_id: str,
        seq: int,
        epoch: str,
        emitted_ts_ns: int,
        cursor: str,
        stream: str = "",
    ) -> bool:
        event_key = (self.domain, stream, epoch, event_id)
        if event_key in self._event_ids:
            return False
        self._event_ids.add(event_key)
        epoch_changed = bool(self._observation.epoch and epoch != self._observation.epoch)
        gap = not epoch_changed and seq > self._last_seq + 1 and self._last_seq
        if gap:
            self._gap_count += 1
            self._recovery_required = True
            self.set_state(
                HealthState.RECOVERING, reason=f"sequence gap {self._last_seq}->{seq}", epoch=epoch
            )
        elif epoch_changed:
            self._recovery_required = True
            if self._recovery_started_monotonic_ns == 0:
                self._recovery_started_monotonic_ns = monotonic_ns()
        self._last_seq = seq if epoch_changed else max(self._last_seq, seq)
        previous_state = self._observation.state
        reason = self._observation.last_error
        if epoch_changed and not gap:
            reason = f"epoch changed: {self._observation.epoch}->{epoch}"
        if self._recovery_required:
            state = HealthState.RECOVERING
        elif previous_state in {
            HealthState.BLOCKED,
            HealthState.DEGRADED,
            HealthState.STALE,
        }:
            # A single event proves delivery, but it does not prove that the
            # failure condition (capability block, callback error, or freshness
            # lapse) has been repaired.  Only explicit set_state(HEALTHY) or
            # mark_recovered may clear these states.
            state = previous_state
        else:
            state = HealthState.HEALTHY
        self._observation = TransportObservation(
            state=state,
            epoch=epoch,
            cursor=cursor,
            stream_lag=self._observation.stream_lag,
            last_event_ts_ns=emitted_ts_ns,
            last_event_monotonic_ns=monotonic_ns(),
            last_error=reason if state is not HealthState.HEALTHY else None,
            capabilities=self._observation.capabilities,
        )
        return True

    def mark_gap(self, reason: str, *, epoch: str | None = None) -> None:
        self._gap_count += 1
        self._recovery_required = True
        self.set_state(HealthState.RECOVERING, reason=reason, epoch=epoch)

    def mark_recovered(
        self, *, epoch: str | None = None, cursor: str | None = None
    ) -> TransportObservation:
        """确认缺口/epoch 恢复屏障已完成并允许进入 HEALTHY。

        收到一条连续事件不足以证明回放或快照重同步完成，因此 gap 后必须由
        owner 显式调用此方法。Data/Execution 两个 monitor 各自维护该屏障。
        """
        if epoch is not None and epoch != self._observation.epoch:
            self._last_seq = 0
        self._recovery_required = False
        self._recovery_started_monotonic_ns = 0
        self._observation = TransportObservation(
            state=HealthState.HEALTHY,
            epoch=self._observation.epoch if epoch is None else epoch,
            cursor=self._observation.cursor if cursor is None else cursor,
            stream_lag=self._observation.stream_lag,
            last_event_ts_ns=self._observation.last_event_ts_ns,
            last_event_monotonic_ns=self._observation.last_event_monotonic_ns,
            last_error=None,
            capabilities=self._observation.capabilities,
        )
        return self._observation

    def heartbeat_due(self, now_ns: int | None = None) -> bool:
        """Return whether the configured heartbeat interval has elapsed."""
        now = monotonic_ns() if now_ns is None else int(now_ns)
        last = self._last_heartbeat_monotonic_ns or self._observation.updated_monotonic_ns
        return now - last >= self.heartbeat_interval_ns

    def mark_heartbeat(self, now_ns: int | None = None) -> TransportObservation:
        """Record a successful transport heartbeat without changing business health."""
        now = monotonic_ns() if now_ns is None else int(now_ns)
        self._last_heartbeat_monotonic_ns = now
        current = self._observation
        self._observation = TransportObservation(
            state=current.state,
            epoch=current.epoch,
            cursor=current.cursor,
            stream_lag=current.stream_lag,
            last_event_ts_ns=current.last_event_ts_ns,
            last_event_monotonic_ns=current.last_event_monotonic_ns,
            last_error=current.last_error,
            capabilities=current.capabilities,
            updated_monotonic_ns=now,
        )
        return self._observation

    def recovery_timed_out(self, now_ns: int | None = None) -> bool:
        """Check the recovery barrier against the configured timeout."""
        if not self._recovery_started_monotonic_ns:
            return False
        now = monotonic_ns() if now_ns is None else int(now_ns)
        if now - self._recovery_started_monotonic_ns <= self.recovery_timeout_ns:
            return False
        self.set_state(HealthState.BLOCKED, reason="recovery timeout exceeded")
        return True

    # Verb-first/compatibility aliases for callers that name the recovery barrier
    # rather than the resulting observation.
    recover = mark_recovered
    complete_recovery = mark_recovered

    def mark_overflow(self) -> None:
        self._overflow_count += 1
        self.set_state(HealthState.STALE, reason="callback queue overflow")

    def mark_error(self, error: BaseException | str, *, blocked: bool = False) -> None:
        self.set_state(HealthState.BLOCKED if blocked else HealthState.DEGRADED, reason=str(error))

    def capability_probe(
        self, capabilities: set[str] | frozenset[str], required: set[str] | frozenset[str]
    ) -> bool:
        available = frozenset(capabilities)
        missing = frozenset(required).difference(available)
        if missing:
            self._observation = TransportObservation(
                state=HealthState.BLOCKED,
                epoch=self._observation.epoch,
                cursor=self._observation.cursor,
                stream_lag=self._observation.stream_lag,
                last_event_ts_ns=self._observation.last_event_ts_ns,
                last_event_monotonic_ns=self._observation.last_event_monotonic_ns,
                last_error=f"missing capabilities: {sorted(missing)}",
                capabilities=available,
            )
            return False
        self._observation = TransportObservation(
            state=self._observation.state,
            epoch=self._observation.epoch,
            cursor=self._observation.cursor,
            stream_lag=self._observation.stream_lag,
            last_event_ts_ns=self._observation.last_event_ts_ns,
            last_event_monotonic_ns=self._observation.last_event_monotonic_ns,
            last_error=self._observation.last_error,
            capabilities=available,
        )
        return True

    def stale_if_needed(self, now_ns: int | None = None) -> bool:
        # emitted_ts_ns 是桥接端 wall-clock，只用于审计/展示；freshness 只看
        # 本地收到事件的 monotonic 时标，避免 NTP 回拨/前跳污染判定。
        now = now_ns if now_ns is not None else monotonic_ns()
        ts = self._observation.last_event_monotonic_ns
        if ts and now >= ts and now - ts > self.freshness_ns:
            # gap/epoch recovery 是更强的状态屏障，freshness 检查不得把它
            # 覆盖成 STALE 或后续事件重新覆盖成 HEALTHY。
            if not self._recovery_required:
                self.set_state(HealthState.STALE, reason="event freshness threshold exceeded")
            return True
        return False

    def metrics(self) -> dict[str, Any]:
        return {
            "domain": self.domain,
            "state": self.state.value,
            "last_seq": self._last_seq,
            "gap_count": self._gap_count,
            "overflow_count": self._overflow_count,
            "cursor": self._observation.cursor,
            "epoch": self._observation.epoch,
        }


__all__ = [name for name in globals() if not name.startswith("_")]
