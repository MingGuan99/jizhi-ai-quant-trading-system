"""回测请求的「股票池」标的来源（AUD-20261218-pool-replay-backtest-audit K-02a）.

主回测链原有的标的池（预置 / 行业 / 概念 / 自定义）一次性展开为静态代码清单；把股票池当
静态清单回测时九成以上成员日属于前视（审计 G-02）。本模块定义第五种来源
``{"type": "pool", "pool_id": ..., "rebalance": {...}}``，并把它解析为**逐日成员表**：

- 成员只取 K-01 权威读口 ``intel.pool_member_series.read_member_series``（可用日 T 开盘前
  已知成员、来源等级、缺口日），本模块不读任何池文件；
- 并集只用于订阅行情与装配标的，**调仓一律按逐日成员表**，禁止压扁成静态池；
- 缺口日按「无成员数据」原样保留并进告警，不沿用前一日成员；
- ``backfill`` 等级的日子在告警里标「历史回补，不可晋级」；
- 成员序列哈希覆盖每日成员、来源等级、凭据与缺口，作为数据快照与可复现清单的输入身份。

请求区间沿用回测任务的 ``start_date`` / ``end_date``；成交价假设由调用方强制为次日开盘
（T 日开盘成交）。纯函数、无 NautilusTrader 依赖，Web 进程与回测进程共用同一份校验。
"""

from __future__ import annotations

import datetime as _dt
import math
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any

POOL_UNIVERSE_TYPE = "pool"
#: 池来源的组合策略固定为池回放组合策略；请求里的 strategy_id 必须显式写成它，避免误以为
#: 所选单标的策略被逐只套用到池成员上。
POOL_REPLAY_STRATEGY_ID = "pool_replay"
#: 区间内成员并集上限：并集只用于订阅行情，超限即拒绝（不静默截断）。
MAX_POOL_UNION = 1500
NOT_TRADE_GRADE_WARNING = "历史回补，不可晋级"
VOLUME_APPROX_BLOCKER = "成交量约束按决策日 K 线近似（K-05b）"
VOLUME_APPROX_WARNING = (
    "池回放按决策日 K 线成交量 × 参与率约束成交（次日开盘成交用前一日成交量，近似），"
    "结果不是交易级成交，仅供研究参考"
)

_ALLOWED_KEYS = frozenset({"type", "pool_id", "rebalance"})
_REBALANCE_DEFAULTS: dict[str, Any] = {"weighting": "equal", "max_weight": 0.2, "cash_buffer": 0.05}


class PoolSourceRejected(ValueError):
    """池来源请求不合法或区间内无可回放成员；文案直接面向用户。"""


def is_pool_universe(universe: Any) -> bool:
    return isinstance(universe, dict) and str(universe.get("type") or "").strip() == (
        POOL_UNIVERSE_TYPE
    )


#: 池回放任务在 job 上挂成员序列段的键（下划线前缀：不进 job schema 校验面）。
MEMBER_SERIES_JOB_KEY = "_pool_member_series"


def pool_member_snapshot(job: dict[str, Any]) -> dict[str, Any]:
    """数据快照 ``pool_snapshot`` 的成员序列段；非池回放任务返回空（清单字节不变）。"""
    series = job.get(MEMBER_SERIES_JOB_KEY)
    return {"member_series": series} if isinstance(series, dict) else {}


def pool_member_pit_status(job: dict[str, Any]) -> str:
    """可复现清单 PIT 状态：池回放成员含回补 / 迟发件 ⇒ 成员面不可能 PIT，记 invalid；
    其余（含全为当日快照：只证明成员面、行情面未证）一律 unknown，不升格 verified。"""
    series = pool_member_snapshot(job).get("member_series") or {}
    return "invalid" if series.get("member_pit_status") == "invalid" else "unknown"


def _ratio(raw: Any, name: str, *, low: float, high: float, low_inclusive: bool) -> float:
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise PoolSourceRejected(f"universe.rebalance.{name} 必须是数字")
    value = float(raw)
    above_low = value >= low if low_inclusive else value > low
    if not math.isfinite(value) or not above_low or value > high:
        bound = "[" if low_inclusive else "("
        raise PoolSourceRejected(f"universe.rebalance.{name} 须在 {bound}{low}, {high}] 内")
    return value


def normalize_pool_universe(universe: Any) -> dict[str, Any]:
    """校验并补全池来源请求，返回规范形态（缺省调仓规则显式写出，进查询指纹）。"""
    from my_trader_pkg.intel.pool_member_series import SERIES_POLICIES

    if not is_pool_universe(universe):
        raise PoolSourceRejected("universe.type 必须为 pool")
    unknown = sorted(set(universe) - _ALLOWED_KEYS)
    if unknown:
        raise PoolSourceRejected(f"股票池来源不支持字段: {unknown}")
    pool_id = str(universe.get("pool_id") or "").strip()
    if pool_id not in SERIES_POLICIES:
        raise PoolSourceRejected(
            f"股票池 {pool_id!r} 未登记可回放的逐日成员序列；已登记: {sorted(SERIES_POLICIES)}"
        )
    raw = universe.get("rebalance")
    if raw is None:
        raw = {}
    if not isinstance(raw, dict):
        raise PoolSourceRejected("universe.rebalance 必须是对象")
    unknown_rules = sorted(set(raw) - set(_REBALANCE_DEFAULTS))
    if unknown_rules:
        raise PoolSourceRejected(f"调仓规则不支持字段: {unknown_rules}")
    weighting = raw.get("weighting", _REBALANCE_DEFAULTS["weighting"])
    if weighting != "equal":
        raise PoolSourceRejected("调仓规则 weighting 当前只支持 equal（等权）")
    max_weight = _ratio(
        raw.get("max_weight", _REBALANCE_DEFAULTS["max_weight"]),
        "max_weight",
        low=0.0,
        high=1.0,
        low_inclusive=False,
    )
    cash_buffer = _ratio(
        raw.get("cash_buffer", _REBALANCE_DEFAULTS["cash_buffer"]),
        "cash_buffer",
        low=0.0,
        high=0.95,
        low_inclusive=True,
    )
    return {
        "type": POOL_UNIVERSE_TYPE,
        "pool_id": pool_id,
        "rebalance": {"weighting": "equal", "max_weight": max_weight, "cash_buffer": cash_buffer},
    }


@dataclass(frozen=True)
class PoolReplayPlan:
    """一次池回放的成员输入：逐日成员表、缺口、来源等级与序列身份。"""

    pool_id: str
    start: _dt.date
    end: _dt.date
    rebalance: dict[str, Any]
    #: {可用日 T (ISO): 当日成员 (升序)}；只含有成员数据的日子（成员可为空集）。
    schedule: dict[str, tuple[str, ...]]
    #: {可用日 T (ISO): 来源等级}
    grades: dict[str, str]
    #: [{use_day, source_day, reason}]，按日期升序。
    gaps: tuple[dict[str, str], ...]
    #: 区间内成员并集（升序），只用于订阅行情与装配标的。
    union: tuple[str, ...]
    series_hash: str
    #: 每日凭据：[{use_day, source_day, grade, raw_sha256, payload_hash, scan_id}]
    credentials: tuple[dict[str, Any], ...]
    warnings: tuple[str, ...]

    @property
    def backfill_days(self) -> tuple[str, ...]:
        from my_trader_pkg.intel.pool_member_series import GRADE_LIVE

        return tuple(day for day, grade in sorted(self.grades.items()) if grade != GRADE_LIVE)

    @property
    def member_pit_status(self) -> str:
        """成员面 PIT：含回补/重算日即 invalid；全为当日快照只能说明成员面可得，
        行情面仍未证明，故整体不升格 verified，记 unknown。"""
        return "invalid" if self.backfill_days else "unknown"

    def timeline(self) -> list[dict[str, Any]]:
        """逐日成员时间线（含缺口日），供结果展示。"""
        rows: list[dict[str, Any]] = [
            {
                "use_day": day,
                "members": list(members),
                "count": len(members),
                "grade": self.grades[day],
                "gap_reason": None,
            }
            for day, members in self.schedule.items()
        ]
        rows.extend(
            {
                "use_day": gap["use_day"],
                "members": [],
                "count": 0,
                "grade": None,
                "gap_reason": gap["reason"],
            }
            for gap in self.gaps
        )
        return sorted(rows, key=lambda row: row["use_day"])

    def snapshot_block(self) -> dict[str, Any]:
        """数据快照里的成员序列段（不含成员明细，明细由序列哈希锚定）。"""
        return {
            "pool_id": self.pool_id,
            "start": self.start.isoformat(),
            "end": self.end.isoformat(),
            "rebalance": dict(self.rebalance),
            "series_hash": self.series_hash,
            "union_size": len(self.union),
            "member_day_count": len(self.schedule),
            "grade_counts": dict(sorted(Counter(self.grades.values()).items())),
            "backfill_days": list(self.backfill_days),
            "gap_days": [dict(gap) for gap in self.gaps],
            "member_pit_status": self.member_pit_status,
            "credentials": [dict(row) for row in self.credentials],
        }


def _parse_day(raw: Any, name: str) -> _dt.date:
    text = str(raw or "").strip()[:10]
    try:
        return _dt.date.fromisoformat(text)
    except ValueError as exc:
        raise PoolSourceRejected(f"股票池回放须给出 {name}（YYYY-MM-DD）") from exc


def resolve_pool_replay(
    universe: Any,
    start_date: Any,
    end_date: Any,
    *,
    cfg: Any = None,
    loader: Callable[..., dict[str, Any]] | None = None,
) -> PoolReplayPlan:
    """池来源 → 逐日成员表（只读，经 K-01 读口）。"""
    from my_trader_pkg.adapters.backtest_reproducibility import stable_hash
    from my_trader_pkg.intel.pool_member_series import read_member_series

    spec = normalize_pool_universe(universe)
    start = _parse_day(start_date, "start_date")
    end = _parse_day(end_date, "end_date")
    try:
        series = read_member_series(spec["pool_id"], start, end, cfg=cfg, loader=loader)
    except ValueError as exc:
        raise PoolSourceRejected(f"股票池成员序列读取被拒: {exc}") from exc
    if series.unsupported_reason:
        raise PoolSourceRejected(f"股票池 {spec['pool_id']} 不可回放: {series.unsupported_reason}")
    if not series.days:
        raise PoolSourceRejected(
            f"股票池 {spec['pool_id']} 在 {start}~{end} 没有任何成员数据日"
            f"（缺口 {len(series.gaps)} 日）"
        )
    schedule = {day.use_day.isoformat(): day.members for day in series.days}
    grades = {day.use_day.isoformat(): day.source_grade for day in series.days}
    union = tuple(sorted({code for members in schedule.values() for code in members}))
    if not union:
        raise PoolSourceRejected(f"股票池 {spec['pool_id']} 在 {start}~{end} 每日成员均为空")
    if len(union) > MAX_POOL_UNION:
        raise PoolSourceRejected(
            f"股票池 {spec['pool_id']} 区间成员并集 {len(union)} 只，超过上限 {MAX_POOL_UNION}，"
            "请缩短区间"
        )
    gaps = tuple(
        {
            "use_day": gap.use_day.isoformat(),
            "source_day": gap.source_day.isoformat(),
            "reason": gap.reason,
        }
        for gap in series.gaps
    )
    credentials = tuple(
        {
            "use_day": day.use_day.isoformat(),
            "source_day": day.source_day.isoformat(),
            "grade": day.source_grade,
            "raw_sha256": day.raw_sha256,
            "payload_hash": day.payload_hash,
            "scan_id": day.scan_id,
        }
        for day in series.days
    )
    series_hash = stable_hash(
        {
            "pool_id": spec["pool_id"],
            "days": [
                {**row, "members": list(day.members)}
                for row, day in zip(credentials, series.days, strict=True)
            ],
            "gaps": list(gaps),
        }
    )
    plan_warnings = [VOLUME_APPROX_WARNING]
    if gaps:
        listed = "、".join(f"{gap['use_day']}({gap['reason']})" for gap in gaps)
        plan_warnings.append(
            f"股票池 {spec['pool_id']} 有 {len(gaps)} 个缺口日按「无成员数据」处理、"
            f"当日不调仓（不沿用前一日成员）：{listed}"
        )
    plan = PoolReplayPlan(
        pool_id=spec["pool_id"],
        start=start,
        end=end,
        rebalance=spec["rebalance"],
        schedule=schedule,
        grades=grades,
        gaps=gaps,
        union=union,
        series_hash=series_hash,
        credentials=credentials,
        warnings=(),
    )
    if plan.backfill_days:
        plan_warnings.append(
            f"{NOT_TRADE_GRADE_WARNING}：{len(plan.backfill_days)} 个成员日为历史回补或迟发件"
            f"（{'、'.join(plan.backfill_days)}），结论不可用于晋级"
        )
    return replace(plan, warnings=tuple(plan_warnings))
