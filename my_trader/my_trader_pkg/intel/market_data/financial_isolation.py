"""财务单票隔离：阈值配置、坏行分类与降级留痕（BC-11 / LM-05）。

生产侧（``financial_inputs``）与消费侧（``pool_file_inputs``）共用同一份政策：
个别票的财务行坏只隔离该票并留痕，被隔离票占比严格超过阈值才整体拒绝。
隔离票的财务一律按“未知”处理（不进入因子，不填零），遵守 upstream_parse_zero_guard。
"""

from __future__ import annotations

import calendar
import datetime as dt
import math
import tomllib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .errors import MarketInputError

#: <my_trader>/configs/intel/financial_isolation.toml（与 financial_lag.toml 同款路径惯例）。
DEFAULT_POLICY_PATH = (
    Path(__file__).resolve().parents[3] / "configs" / "intel" / "financial_isolation.toml"
)

REASON_STRUCTURE = "structure_invalid"
REASON_DATE_FORMAT = "date_format_invalid"
REASON_REPORT_AFTER_ANNOUNCEMENT = "report_after_announcement"
REASON_ANNOUNCEMENT_AFTER_BUSINESS_DAY = "announcement_after_business_day"
REASON_DUPLICATE_IDENTITY = "duplicate_identity"
REASON_IDENTITY_CONFLICT = "identity_conflict"
REASON_VALUE_INVALID = "value_invalid"

_REASON_TEXT = {
    REASON_STRUCTURE: "财务记录结构非法",
    REASON_DATE_FORMAT: "财务日期必须为 YYYYMMDD",
    REASON_REPORT_AFTER_ANNOUNCEMENT: "报告期晚于披露日",
    REASON_ANNOUNCEMENT_AFTER_BUSINESS_DAY: "披露日晚于业务日（前视）",
    REASON_DUPLICATE_IDENTITY: "披露身份（披露日, 报告期）重复",
    REASON_IDENTITY_CONFLICT: "同披露身份值不一致",
    REASON_VALUE_INVALID: "财务数值非法",
}


class FinancialIsolationPolicyError(MarketInputError):
    """隔离阈值配置缺失或非法（fail-closed：不猜默认值）。"""


@dataclass(frozen=True)
class IsolationPolicy:
    max_isolated_ratio: float
    detail_cap: int


def load_isolation_policy(path: Path | str | None = None) -> IsolationPolicy:
    """读 ``configs/intel/financial_isolation.toml``；缺失、不可解析或取值非法一律抛错。"""
    target = Path(path) if path is not None else DEFAULT_POLICY_PATH
    try:
        with target.open("rb") as stream:
            raw = tomllib.load(stream)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise FinancialIsolationPolicyError(f"财务隔离阈值配置不可读: {target}: {exc}") from exc
    ratio = raw.get("max_isolated_ratio")
    cap = raw.get("detail_cap")
    if (
        raw.get("schema_version") != 1
        or isinstance(ratio, bool)
        or not isinstance(ratio, (int, float))
        or not math.isfinite(ratio)
        or not 0 <= ratio < 1
        or type(cap) is not int
        or cap < 1
    ):
        raise FinancialIsolationPolicyError(f"财务隔离阈值配置非法: {target}")
    return IsolationPolicy(float(ratio), cap)


def describe_by_reason(by_reason: Mapping[str, int]) -> str:
    """按原因分类的人读文案（心跳消息、拒绝消息共用）。"""
    return "、".join(
        f"{_REASON_TEXT.get(reason, reason)} {count} 只" for reason, count in by_reason.items()
    )


@dataclass
class IsolationLog:
    """一次财务装载内被隔离的票；同票多次只记首因，保证 isolated_n 按票计。"""

    items: dict[str, dict[str, str]] = field(default_factory=dict)

    def add(self, symbol: str, table: str, reason: str, detail: str) -> None:
        self.items.setdefault(
            symbol, {"symbol": symbol, "table": table, "reason": reason, "detail": detail}
        )

    def __len__(self) -> int:
        return len(self.items)

    def summary(self, total_n: int, policy: IsolationPolicy | None = None) -> dict[str, Any]:
        active = policy or load_isolation_policy()
        by_reason: dict[str, int] = {}
        for item in self.items.values():
            by_reason[item["reason"]] = by_reason.get(item["reason"], 0) + 1
        details = list(self.items.values())
        return {
            "isolated_n": len(self.items),
            "total_n": total_n,
            "max_isolated_ratio": active.max_isolated_ratio,
            "by_reason": dict(sorted(by_reason.items())),
            "details": details[: active.detail_cap],
            "details_truncated": len(details) > active.detail_cap,
        }

    def enforce(self, total_n: int, *, scope: str, policy: IsolationPolicy | None = None) -> None:
        """被隔离票占比严格超过阈值才整体拒绝；消息按原因分类并带首例。"""
        active = policy or load_isolation_policy()
        if not self.items or total_n <= 0 or len(self.items) / total_n <= active.max_isolated_ratio:
            return
        summary = self.summary(total_n, active)
        reasons = describe_by_reason(summary["by_reason"])
        first = next(iter(self.items.values()))
        raise MarketInputError(
            f"{scope} 财务坏票 {len(self.items)}/{total_n} 超阈值 "
            f"{active.max_isolated_ratio:.1%}（{reasons}）；首例 {first['symbol']} "
            f"{first['table']}: {first['detail']}"
        )


def _parse_day(value: Any) -> dt.date | None:
    if not isinstance(value, str) or len(value) != 8 or not value.isdecimal():
        return None
    year, month, day = int(value[:4]), int(value[4:6]), int(value[6:])
    if year < 1 or not 1 <= month <= 12 or not 1 <= day <= calendar.monthrange(year, month)[1]:
        return None  # 非法日历日由调用方归类为 date_format_invalid，不当有效日期
    return dt.date(year, month, day)


def first_financial_defect(
    item: Mapping[str, Any], day: dt.date, fields: Mapping[str, Iterable[str]]
) -> tuple[str, str, str] | None:
    """消费侧单票校验：返回首个缺陷 (表, 分类, 明细)，无缺陷为 None。

    ``fields`` 为 ``{表名: 数值字段}``。三类披露错误（报告期晚于披露、披露晚于业务日、
    重复）各自分类，不再合成一句。
    """
    for table, numbers in fields.items():
        rows = item.get(table, [])
        if not isinstance(rows, list):
            return table, REASON_STRUCTURE, f"financial.{table} 必须为行数组"
        seen: set[tuple[dt.date, dt.date]] = set()
        for row in rows:
            if not isinstance(row, dict):
                return table, REASON_STRUCTURE, "财务记录必须为对象"
            ann, report = _parse_day(row.get("ann_time")), _parse_day(row.get("timetag"))
            if ann is None or report is None:
                return (
                    table,
                    REASON_DATE_FORMAT,
                    f"ann_time={row.get('ann_time')!r} timetag={row.get('timetag')!r}",
                )
            label = f"披露日 {ann.isoformat()} 报告期 {report.isoformat()}"
            if report > ann:
                return table, REASON_REPORT_AFTER_ANNOUNCEMENT, label
            if ann > day:
                return table, REASON_ANNOUNCEMENT_AFTER_BUSINESS_DAY, f"{label} 业务日 {day}"
            if (ann, report) in seen:
                return table, REASON_DUPLICATE_IDENTITY, label
            seen.add((ann, report))
            for name in numbers:
                value = row.get(name)
                if value is not None and (
                    isinstance(value, bool)
                    or not isinstance(value, (int, float))
                    or not math.isfinite(value)
                ):
                    return table, REASON_VALUE_INVALID, f"{name}={value!r}"
    return None
