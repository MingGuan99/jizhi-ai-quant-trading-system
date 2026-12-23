"""股票池成员逐日序列只读读口（AUD-20261218-pool-replay-backtest-audit K-01）.

回放回测要的是「每个可用日 T 开盘前已知的成员集」，不是某天的文件。本模块按交易日逐日
调用池单日成员权威 ``pools_ui_members.load_members``（校验、补件回退与投影核对都在那里，
本模块不另写任何池文件解析），再做三件事：

1. **日期归一到可用日 T**：每个池在 ``SERIES_POLICIES`` 显式登记用日规则，不靠文件名猜。
   ``close_day``：文件日是收盘扫描日 D，服务下一交易日 T（``T = next_trading_day(D)``，
   反推 ``D = previous_trading_day(T)``）。
2. **来源等级**（2026-12-19 用户裁决 D-2/D-3，见审计报告 4.1 节）：
   ``live_snapshot`` = 生成时间早于 T 日 09:15（池契约 §7 的正常完成界限）的当日快照；
   ``backfill`` = 显式历史回补件、晚于界限的迟发件、或生成时间只能取文件修改时间的件
   （无法证明开盘前已存在）。回补等级只供研究回放，不可晋级。
   ``rule_recompute`` 预留给按规则重算的近似成员（K-06），本模块不产出。
3. **缺口日列出而不跳过**：缺失、不可读、非法、过期、降级（上游无有效结论）、业务日不符
   一律进 ``gaps`` 并带原因码，由消费方决定如何处理（回放按不可交易日处理）。

只读：不写任何池文件或库，不改变 ``load_members`` 的语义。
"""

from __future__ import annotations

import datetime as _dt
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ

GRADE_LIVE = "live_snapshot"
GRADE_BACKFILL = "backfill"
GRADE_RULE_RECOMPUTE = "rule_recompute"

#: 单次读取的自然日跨度上限：逐日读文件，防止一次请求扫多年目录。
MAX_SPAN_DAYS = 3 * 366
#: 池契约 §7（2026-11-30 用户裁决）：同一交易日产物在下一交易日 09:15 前落盘即正常产出。
PREOPEN_CUTOFF = _dt.time(9, 15)


_BAD_READ_STATUS = {
    "MISSING": "missing",
    "UNREADABLE": "unreadable",
    "INVALID": "invalid",
    "STALE": "stale",
    "DEGRADED": "degraded",
}


@dataclass(frozen=True)
class SeriesPolicy:
    pool_id: str
    use_day_rule: str
    note: str


#: 已登记可回放的池。只登记逐日落盘、文件日即收盘扫描日的初筛池；周频池（lt/mt）与
#: 核心/评审层的用日与有效期口径不同，后续单独登记，未登记的池明确返回原因，不猜。
SERIES_POLICIES: dict[str, SeriesPolicy] = {
    policy.pool_id: policy
    for policy in (
        SeriesPolicy("st.scan", "close_day", "短线初筛池：收盘扫描日 D 产出，服务下一交易日"),
        SeriesPolicy("bc.scan", "close_day", "冰川初筛池：收盘扫描日 D 产出，服务下一交易日"),
        SeriesPolicy("ms.scan", "close_day", "中短线初筛池：收盘扫描日 D 产出，服务下一交易日"),
    )
}


@dataclass(frozen=True)
class MemberDay:
    use_day: _dt.date
    source_day: _dt.date
    members: tuple[str, ...]
    source_grade: str
    generated_at: str | None
    source_path: str
    raw_sha256: str | None
    scan_id: str | None
    payload_hash: str | None
    unresolved_count: int


@dataclass(frozen=True)
class GapDay:
    use_day: _dt.date
    source_day: _dt.date
    reason: str
    detail: str | None = None


@dataclass(frozen=True)
class PoolMemberSeries:
    pool_id: str
    start: _dt.date
    end: _dt.date
    days: tuple[MemberDay, ...]
    gaps: tuple[GapDay, ...]
    unsupported_reason: str | None = None

    def summary(self) -> dict[str, Any]:
        """可回放区间、每日成员数、来源等级与缺口日的摘要（不含成员明细）。"""
        policy = SERIES_POLICIES.get(self.pool_id)
        return {
            "pool_id": self.pool_id,
            "start": self.start.isoformat(),
            "end": self.end.isoformat(),
            "unsupported_reason": self.unsupported_reason,
            "use_day_rule": policy.use_day_rule if policy else None,
            "first_use_day": self.days[0].use_day.isoformat() if self.days else None,
            "last_use_day": self.days[-1].use_day.isoformat() if self.days else None,
            "day_count": len(self.days),
            "gap_count": len(self.gaps),
            "grade_counts": dict(Counter(day.source_grade for day in self.days)),
            "daily": [
                {
                    "use_day": day.use_day.isoformat(),
                    "source_day": day.source_day.isoformat(),
                    "count": len(day.members),
                    "grade": day.source_grade,
                }
                for day in self.days
            ],
            "gaps": [
                {
                    "use_day": gap.use_day.isoformat(),
                    "source_day": gap.source_day.isoformat(),
                    "reason": gap.reason,
                }
                for gap in self.gaps
            ],
        }


Loader = Callable[..., dict[str, Any]]


def _default_loader(pool_id: str, d: _dt.date, *, cfg: Any = None) -> dict[str, Any]:
    from my_trader_pkg.intel.pools_ui_members import load_members

    return load_members(pool_id, d, cfg=cfg)


def _use_days(start: _dt.date, end: _dt.date) -> list[_dt.date]:
    from my_trader_pkg.market.trading_session import is_trading_day_strict

    out: list[_dt.date] = []
    d = start
    while d <= end:
        if is_trading_day_strict(d):
            out.append(d)
        d += _dt.timedelta(days=1)
    return out


def _parse_time(raw: Any) -> _dt.datetime | None:
    value: _dt.datetime | None = None
    if isinstance(raw, str) and raw:
        try:
            value = _dt.datetime.fromisoformat(raw)
        except ValueError:
            # 不可解析按「无法证明开盘前已存在」处理：调用方据此判回补等级，不当作实时。
            value = None
    if value is not None and (value.tzinfo is None or value.utcoffset() is None):
        value = None
    return value


def _gap_reason(meta: dict[str, Any]) -> tuple[str, str | None] | None:
    if not meta.get("exists"):
        return "missing", None
    if meta.get("load_error"):
        return "unreadable", str(meta["load_error"])
    status = meta.get("read_status")
    if isinstance(status, str) and status in _BAD_READ_STATUS:
        return _BAD_READ_STATUS[status], meta.get("note")
    if meta.get("degraded"):
        return "degraded", meta.get("note")
    if meta.get("note") == "stale":
        return "date_mismatch", None
    return None


def _grade(meta: dict[str, Any], use_day: _dt.date) -> str:
    path = str(meta.get("source_path") or "")
    if meta.get("historical_backfill") is True or ".historical" in path:
        return GRADE_BACKFILL
    if meta.get("generated_at_source") == "mtime_fallback":
        return GRADE_BACKFILL
    generated = _parse_time(meta.get("generated_at"))
    if generated is None:
        return GRADE_BACKFILL
    cutoff = _dt.datetime.combine(use_day, PREOPEN_CUTOFF, CN_TZ)
    return GRADE_LIVE if generated < cutoff else GRADE_BACKFILL


def read_member_series(
    pool_id: str,
    start: _dt.date,
    end: _dt.date,
    *,
    cfg: Any = None,
    loader: Loader | None = None,
) -> PoolMemberSeries:
    """读取 ``[start, end]`` 内每个交易日 T 开盘前已知的池成员（只读）。"""
    if start > end:
        raise ValueError("起始日晚于截止日")
    if (end - start).days > MAX_SPAN_DAYS:
        raise ValueError(f"区间超过 {MAX_SPAN_DAYS} 个自然日上限")
    policy = SERIES_POLICIES.get(pool_id)
    if policy is None:
        return PoolMemberSeries(pool_id, start, end, (), (), "pool_not_registered_for_replay")
    from my_trader_pkg.market.trading_session import previous_trading_day

    load = loader or _default_loader
    days: list[MemberDay] = []
    gaps: list[GapDay] = []
    for use_day in _use_days(start, end):
        source_day = previous_trading_day(use_day)
        result = load(pool_id, source_day, cfg=cfg)
        meta = result.get("meta") or {}
        reason = _gap_reason(meta)
        if reason is not None:
            gaps.append(GapDay(use_day, source_day, reason[0], reason[1]))
            continue
        admitted = [row for row in result.get("members") or [] if row.get("admitted") is True]
        members = sorted({row["instrument_id"] for row in admitted if row.get("instrument_id")})
        days.append(
            MemberDay(
                use_day=use_day,
                source_day=source_day,
                members=tuple(members),
                source_grade=_grade(meta, use_day),
                generated_at=meta.get("generated_at"),
                source_path=str(meta.get("source_path") or ""),
                raw_sha256=meta.get("raw_sha256"),
                scan_id=meta.get("scan_id"),
                payload_hash=meta.get("snapshot_payload_hash"),
                unresolved_count=sum(1 for row in admitted if not row.get("instrument_id")),
            )
        )
    return PoolMemberSeries(pool_id, start, end, tuple(days), tuple(gaps))
