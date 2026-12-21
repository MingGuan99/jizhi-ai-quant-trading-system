"""消费者阶段合同：行情包发布时间不得晚于消费者声明截止。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time
from typing import Any, Mapping

from my_trader_pkg.common.tz_utils import CN_TZ, as_cn


class PhaseContractError(ValueError):
    """阶段截止或发布时间无法核定。"""


@dataclass(frozen=True)
class PhasePublicationTiming:
    """保留原发布时区，供消费方核验同日及授权时刻。"""

    published_at: datetime
    deadline: datetime
    deadline_text: str

    def matches_manual_approval(self, approved_at: datetime, checked_at: datetime) -> bool:
        """时间证据只支持同日真实晚到，且原包在审批前已发布。"""
        if any(stamp.utcoffset() is None for stamp in (self.published_at, approved_at, checked_at)):
            return False
        day = self.deadline.date()
        try:
            same_day = all(
                as_cn(stamp).date() == day for stamp in (self.published_at, approved_at, checked_at)
            )
        except (OverflowError, ValueError):
            same_day = False
        if not same_day:
            return False
        return self.deadline < self.published_at <= approved_at <= checked_at


def read_phase_publication_timing(
    spec: Mapping[str, Any], publication: Mapping[str, Any], day: date
) -> PhasePublicationTiming | None:
    """读取同一阶段合同的原时刻，缺证与真正晚到分别表达。"""
    contract = (spec.get("runtime") or {}).get("phase_contract") or {}
    raw = contract.get("max_pack_published_at")
    if not raw:
        return None
    stamp = publication.get("published_at")
    if not isinstance(stamp, str) or not stamp:
        raise PhaseContractError("行情包收据缺 published_at，无法核阶段截止")
    try:
        published = datetime.fromisoformat(stamp)
        deadline_text = str(raw)
        deadline = datetime.combine(day, time.fromisoformat(deadline_text), CN_TZ)
    except (TypeError, ValueError) as exc:
        raise PhaseContractError("阶段截止合同不可解析") from exc
    return PhasePublicationTiming(published, deadline, deadline_text)


def phase_contract_gate(
    spec: Mapping[str, Any], publication: Mapping[str, Any], day: date
) -> str | None:
    """阶段合同：消费的行情包必须在声明时刻前发布，不能拿晚到包冒充按时。

    ``max_pack_published_at`` 是消费者自己的阶段截止（V1/Limit/Fin 三时钟的
    消费侧表达）。它只约束"这次消费的包是什么时候发布的"，不把生产者的
    ``window_end``（杀进程最晚时刻）当作产物可用时刻。
    """
    try:
        timing = read_phase_publication_timing(spec, publication, day)
    except PhaseContractError as exc:
        return str(exc)
    if timing is None:
        return None
    try:
        published = as_cn(timing.published_at)
    except (TypeError, ValueError):
        return "阶段截止合同不可解析"
    if published > timing.deadline:
        return f"行情包发布于 {published.isoformat()}，晚于阶段截止 {timing.deadline_text}"
    return None


__all__ = [
    "PhaseContractError",
    "PhasePublicationTiming",
    "phase_contract_gate",
    "read_phase_publication_timing",
]
