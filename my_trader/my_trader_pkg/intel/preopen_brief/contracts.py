"""盘前简报归档与 Web 共用的结构化契约。"""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime, time
from math import isclose
from typing import Annotated, Any, Literal, Self
from urllib.parse import urlsplit

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    FiniteFloat,
    field_validator,
    model_validator,
)

from my_trader_pkg.common.tz_utils import CN_TZ

from .auction_review import AuctionReview

CUTOFF = time(6, 40)
START = time(6, 41)
LAST_START = time(6, 45)
MODEL_DEADLINE = time(6, 55)
PUBLICATION_DEADLINE = time(7)
OPEN_LABEL_START = time(9, 44)
OPEN_LABEL_END = time(9, 45)
OPEN_RANK_SHARE = 0.20
OPEN_THEME_COVERAGE = 0.80
THEME_MIN_MEMBERS = 5
THEME_MEMBER_COVERAGE = 0.80
THEME_UP_BREADTH = 0.50
MARKET_DIRECTION_THRESHOLD = 0.01
REQUIRED_SECTIONS = (
    "market",
    "events",
    "themes",
    "forecasts",
    "opening_watch",
    "market_indicators",
    "narrative",
)
ReportStatus = Literal[
    "ready",
    "facts_only",
    "pending",
    "unavailable",
    "non_trading_day",
    "calendar_unknown",
]
Availability = Literal["available", "partial", "missing", "confirmed_empty"]
ProbabilityStatus = Literal["insufficient_data", "not_validated", "stale", "calibrated"]
ForecastTarget = Literal[
    "opening_structure", "theme_continuation", "theme_promotion", "market_direction"
]
FORECAST_OUTCOMES = {
    "opening_structure": frozenset({"continuation", "rotation", "weak"}),
    "theme_continuation": frozenset({"occurs"}),
    "theme_promotion": frozenset({"occurs"}),
    "market_direction": frozenset({"up", "flat", "down"}),
}
ReasonCode = Literal["deadline_missed", "sources_missing", "storage_error"]


def market_direction_outcome(change: float) -> str:
    """按已冻结的三日收益口径划分，消除阈值处的浮点误差。"""
    if change > MARKET_DIRECTION_THRESHOLD + 1e-12:
        return "up"
    if change < -MARKET_DIRECTION_THRESHOLD - 1e-12:
        return "down"
    return "flat"


def forecast_decision_rule(target: str, outcome: str) -> str:
    """把离线标签规则转成当期报告可读的判定条件。"""
    if target == "market_direction":
        threshold = f"{MARKET_DIRECTION_THRESHOLD:.0%}"
        condition = {
            "up": f"涨幅超过 {threshold}",
            "flat": f"涨跌幅在 −{threshold} 至 +{threshold}（含边界）",
            "down": f"跌幅超过 {threshold}",
        }[outcome]
        return f"第三个交易日上证综指收盘较前收盘基准{condition}。三个交易日均须有有效收盘。"
    members = f"成员至少 {THEME_MIN_MEMBERS} 只、覆盖至少 {THEME_MEMBER_COVERAGE:.0%}"
    if target == "opening_structure":
        condition = {
            "continuation": "至少一条已确认主线达标。",
            "rotation": "已确认主线均未达标，至少一条其他题材达标。",
            "weak": "当前主线及其他题材均未达标。",
        }[outcome]
        window = f"{OPEN_LABEL_START:%H:%M}–{OPEN_LABEL_END:%H:%M}"
        return (
            f"按 {window} 分钟线，题材相对昨收的等权收益排前 {OPEN_RANK_SHARE:.0%}"
            f"（名额向上取整），上涨成员超过 {THEME_UP_BREADTH:.0%} 即达标。"
            f"{members}，全部当前主线及至少 {OPEN_THEME_COVERAGE:.0%} 的冻结题材须可判定。"
            + condition
        )
    window = "当日收盘" if target == "theme_continuation" else "未来三个交易日内至少一次收盘"
    return (
        f"{window}为 S 级，同期最近三个交易日至少两天为 S 或 A 级，"
        f"{members}且上涨成员超过 {THEME_UP_BREADTH:.0%}。"
    )


@dataclass(slots=True)
class EvidenceBundle:
    """经时点核对的市场事实与分析输入。"""

    trading_date: date
    reference_date: date
    cutoff_at: datetime
    sources: list[dict[str, Any]]
    evidence: list[dict[str, Any]]
    market: dict[str, Any]
    events: dict[str, Any]
    inputs: dict[str, Any]


def section(
    status: Availability,
    items: Iterable[dict[str, Any]] = (),
    reason_code: str | None = None,
) -> dict[str, Any]:
    return {"status": status, "reason_code": reason_code, "items": list(items)}


def report_shell(
    trading_date: date,
    status: ReportStatus,
    *,
    reference_date: date | None = None,
    cutoff_at: datetime | None = None,
    reason_code: ReasonCode | None = None,
) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "status": status,
        "trading_date": trading_date,
        "reference_date": reference_date,
        "cutoff_at": cutoff_at,
        "generated_at": None,
        "report_id": None,
        "model": None,
        "sections": {
            name: section("missing", reason_code="not_applicable") for name in REQUIRED_SECTIONS
        },
        "sources": [],
        "evidence": [],
        "reason_code": reason_code,
    }


class _Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class Source(_Contract):
    source_id: str
    label: str
    status: Availability
    business_date: date | None
    coverage_start: AwareDatetime | None
    coverage_end: AwareDatetime | None
    observed_at: AwareDatetime | None
    reason_code: str | None


class Fact(_Contract):
    fact_id: str
    label: str
    value: FiniteFloat | str | None
    unit: str
    basis: str


class Evidence(_Contract):
    evidence_id: str
    source_id: str
    record_id: str
    business_date: date | None
    observed_at: AwareDatetime
    available_at: AwareDatetime
    url: str | None
    facts: list[Fact]

    @field_validator("url")
    @classmethod
    def _https_url(cls, url: str | None) -> str | None:
        if url is None:
            return None
        parts = urlsplit(url)
        if parts.scheme != "https" or not parts.hostname or parts.username is not None:
            raise ValueError("证据地址必须为无凭证的 HTTPS 地址")
        return url


class MarketItem(_Contract):
    metric_key: str
    evidence_ids: list[str]
    fact_refs: list[str]


class EventItem(_Contract):
    event_id: str
    title: str
    doc_type: str
    published_at: AwareDatetime
    source_id: str
    evidence_ids: list[str]


class ThemeItem(_Contract):
    theme_id: str
    label: str
    role: Literal["mainline", "secondary", "rotation", "fading", "new_catalyst", "unverified"]
    rank: Annotated[int, Field(gt=0)] | None
    comparable_days: Annotated[int, Field(ge=0, le=5)] | list[date]
    evidence_ids: list[str]


class Probability(_Contract):
    status: ProbabilityStatus
    value: Annotated[FiniteFloat, Field(ge=0, le=1)] | None
    reason_code: str | None
    sample_days: Annotated[int, Field(ge=0)] | None
    artifact_version: str | None

    @model_validator(mode="after")
    def _calibrated_value(self) -> Self:
        if self.status != "calibrated" and self.value is not None:
            raise ValueError("未校准概率必须为空")
        if self.status == "calibrated" and (
            self.value is None or (self.sample_days or 0) < 120 or not self.artifact_version
        ):
            raise ValueError("缺少校准数值或样本收据")
        return self


class ForecastItem(_Contract):
    forecast_id: str
    target: ForecastTarget
    theme_id: str | None
    from_date: date
    until_date: date
    outcome_key: str
    decision_rule: str | None = None
    probability: Probability
    supports: list[str]
    counters: list[str]
    evidence_ids: list[str]

    @model_validator(mode="after")
    def _forecast_identity(self) -> Self:
        if (
            self.outcome_key not in FORECAST_OUTCOMES[self.target]
            or self.from_date > self.until_date
        ):
            raise ValueError("预测结果身份与日期不匹配")
        themed = self.target in {"theme_continuation", "theme_promotion"}
        if themed != bool(self.theme_id):
            raise ValueError("预测目标与题材身份不一致")
        expected = forecast_decision_rule(self.target, self.outcome_key)
        if self.decision_rule not in {None, expected}:
            raise ValueError("预测判定条件与目标不一致")
        self.decision_rule = expected
        return self


class WatchWindow(_Contract):
    start: AwareDatetime
    end: AwareDatetime


class Condition(_Contract):
    metric_key: str
    operator: Literal["gt", "lt", "gte", "lte", "eq"]
    threshold: FiniteFloat
    unit: str


class WatchItem(_Contract):
    watch_id: str
    window: WatchWindow
    metric_key: str
    reference_ids: list[str]
    confirm_if: Condition
    falsify_if: Condition
    evidence_ids: list[str]


class IndicatorItem(_Contract):
    reference_id: str
    security_id: str | None
    roles: list[str]
    theme_ids: list[str]
    selection_reason: str
    watch_ids: list[str]
    evidence_ids: list[str]


class NarrativeItem(_Contract):
    kind: Literal["summary", "driver", "scenario", "watchpoint", "risk"]
    text: Annotated[str, Field(min_length=1, max_length=500)]
    evidence_ids: Annotated[list[str], Field(min_length=1)]
    fact_refs: list[str] = Field(default_factory=list)
    theme_refs: list[str] = Field(default_factory=list)
    scenario_refs: list[str] = Field(default_factory=list)
    watch_refs: list[str] = Field(default_factory=list)


class Section[Item: _Contract](_Contract):
    status: Availability
    reason_code: str | None
    items: list[Item]


class Sections(_Contract):
    market: Section[MarketItem]
    events: Section[EventItem]
    themes: Section[ThemeItem]
    forecasts: Section[ForecastItem]
    opening_watch: Section[WatchItem]
    market_indicators: Section[IndicatorItem]
    narrative: Section[NarrativeItem]


def _check_refs(values: Iterable[str], allowed: set[str]) -> None:
    if not set(values).issubset(allowed):
        raise ValueError("报告含不存在的引用")


def _unique_ids(values: Iterable[str]) -> set[str]:
    ids = list(values)
    if len(ids) != len(set(ids)):
        raise ValueError("报告含重复身份")
    return set(ids)


class Report(_Contract):
    schema_version: Literal[1]
    status: ReportStatus
    trading_date: date
    reference_date: date | None
    cutoff_at: AwareDatetime | None
    generated_at: AwareDatetime | None
    report_id: str | None
    model: str | None
    sections: Sections
    sources: list[Source]
    evidence: list[Evidence]
    reason_code: ReasonCode | None
    auction_review: AuctionReview | None = None

    @model_validator(mode="after")
    def _verify_report(self) -> Self:
        self._verify_clock()
        self._verify_probabilities()
        evidence = _unique_ids(item.evidence_id for item in self.evidence)
        source_ids = _unique_ids(item.source_id for item in self.sources)
        _unique_ids(fact.fact_id for item in self.evidence for fact in item.facts)
        facts_by_evidence = {
            item.evidence_id: [fact.fact_id for fact in item.facts] for item in self.evidence
        }
        themes = _unique_ids(item.theme_id for item in self.sections.themes.items)
        forecasts = _unique_ids(item.forecast_id for item in self.sections.forecasts.items)
        watches = _unique_ids(item.watch_id for item in self.sections.opening_watch.items)
        indicators = _unique_ids(
            item.reference_id for item in self.sections.market_indicators.items
        )
        for _, subsection in self.sections:
            for item in subsection.items:
                _check_refs(item.evidence_ids, evidence)
        _check_refs((item.source_id for item in self.evidence), source_ids)
        _check_refs((item.source_id for item in self.sections.events.items), source_ids)
        fact_linked: list[MarketItem | NarrativeItem] = [
            *self.sections.market.items,
            *self.sections.narrative.items,
        ]
        for item in fact_linked:
            _check_refs(
                item.fact_refs,
                {fact for eid in item.evidence_ids for fact in facts_by_evidence[eid]},
            )
        for item in self.sections.forecasts.items:
            _check_refs((*item.supports, *item.counters), evidence)
            if item.theme_id is not None:
                _check_refs((item.theme_id,), themes)
        for item in self.sections.narrative.items:
            _check_refs(item.theme_refs, themes)
            _check_refs(item.scenario_refs, forecasts)
            _check_refs(item.watch_refs, watches)
        for item in self.sections.opening_watch.items:
            _check_refs(item.reference_ids, indicators)
        for item in self.sections.market_indicators.items:
            _check_refs(item.watch_ids, watches)
            _check_refs(item.theme_ids, themes)
        return self

    def _verify_probabilities(self) -> None:
        for target in ("opening_structure", "market_direction"):
            group = [item for item in self.sections.forecasts.items if item.target == target]
            if not any(item.probability.status == "calibrated" for item in group):
                continue
            if len(group) != 3 or {item.outcome_key for item in group} != FORECAST_OUTCOMES[target]:
                raise ValueError("情景概率缺少完整结果")
            if any(item.probability.value is None for item in group) or not isclose(
                sum(item.probability.value or 0.0 for item in group), 1.0, abs_tol=1e-9
            ):
                raise ValueError("互斥情景概率合计必须为一")

    def _verify_clock(self) -> None:
        cutoff = datetime.combine(self.trading_date, CUTOFF, CN_TZ)
        deadline = datetime.combine(self.trading_date, PUBLICATION_DEADLINE, CN_TZ)
        if self.cutoff_at is not None and self.cutoff_at != cutoff:
            raise ValueError("报告的冻结时点不一致")
        if self.reference_date is not None and self.reference_date >= self.trading_date:
            raise ValueError("来源日必须早于目标交易日")
        if self.status in {"ready", "facts_only"}:
            if (
                not self.report_id
                or self.generated_at is None
                or self.reference_date is None
                or self.cutoff_at is None
                or not cutoff <= self.generated_at < deadline
            ):
                raise ValueError("缺少有效的出刊身份或时间")
            has_narrative = bool(self.sections.narrative.items)
            if (self.status == "ready") != (bool(self.model) and has_narrative):
                raise ValueError("报告状态与模型解读不一致")
            if self.status == "facts_only" and (self.model or has_narrative):
                raise ValueError("事实版没有模型解读")
        if any(item.observed_at > cutoff or item.available_at > cutoff for item in self.evidence):
            raise ValueError("证据晚于冻结时点")
