"""历史股票池比较的封存合同与隔离实验入口。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StringConstraints,
    field_validator,
    model_validator,
)

from my_trader_pkg.common.atomic_io import atomic_write_file
from my_trader_pkg.common.tz_utils import CN_TZ as BEIJING
from my_trader_pkg.research import platform_experiment

MAX_INPUT_BYTES = 64 * 1024 * 1024
Arm = Literal["baseline", "variant"]
Mode = Literal["strict_pit", "retrospective"]
DayState = Literal[
    "not_due",
    "valid_nonempty",
    "valid_empty",
    "missing_input",
    "late_input",
    "ineligible",
    "failed",
    "cancelled",
]
VALID_STATES = frozenset({"valid_nonempty", "valid_empty"})
Identifier = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_-]{0,63}$")]
SecurityCode = Annotated[str, StringConstraints(pattern=r"^[0-9]{6}$")]
Origin = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=512)]
Sha256 = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]

# 固定版本中除成长权重外所有参数相同。容量为共用封存场景约束，一并进入每臂规则摘要。
_RULE_WEIGHTS = {"lt-primary-growth30": 30.0, "lt-primary-growth5": 5.0}
_STRATEGY_IDS = frozenset({"pool-next-open", "fixture-next-open"})
_EXECUTION_IDS = frozenset({"pool-default-execution", "fixture-same-capital-fees"})
_PATH_ADJ = (
    ("growth_boom", 10.0, 0.0, 0.0, -5.0, -5.0),
    ("tech_cycle", 10.0, 0.0, 0.0, -5.0, -5.0),
    ("turnaround", 5.0, -5.0, 0.0, 0.0, 0.0),
    ("policy", 0.0, 0.0, 10.0, -5.0, -5.0),
    ("cycle_price", -10.0, 5.0, 0.0, 5.0, 0.0),
    ("supply_clear", -10.0, 5.0, 0.0, 5.0, 0.0),
)


class Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)


class PoolComparisonRequest(Contract):
    lane: Literal["lt", "st", "ms", "mt", "bc", "mc"]
    layer: Identifier
    baseline_rule_id: Identifier
    variant_rule_id: Identifier
    start_date: date
    end_date: date
    decision_time: time
    timezone: Literal["Asia/Shanghai"]
    mode: Mode
    input_id: Identifier
    strategy_id: Identifier
    execution_config_id: Identifier

    @field_validator("start_date", "end_date", mode="before")
    @classmethod
    def _date_shape(cls, value: Any) -> Any:
        if isinstance(value, date) and not isinstance(value, datetime):
            return value
        if (
            isinstance(value, str)
            and len(value) == 10
            and date.fromisoformat(value).isoformat() == value
        ):
            return value
        raise ValueError("日期必须为 YYYY-MM-DD")

    @field_validator("decision_time", mode="before")
    @classmethod
    def _time_shape(cls, value: Any) -> Any:
        if isinstance(value, time) and value.tzinfo is None and value.microsecond == 0:
            return value
        if (
            isinstance(value, str)
            and len(value) == 8
            and time.fromisoformat(value).isoformat() == value
        ):
            return value
        raise ValueError("决策时间必须为 HH:MM:SS，由 timezone 确定时区")

    @model_validator(mode="after")
    def _bounds(self) -> PoolComparisonRequest:
        if not 0 <= (self.end_date - self.start_date).days <= 366:
            raise ValueError("重算日期区间须在 367 个自然日内且开始不晚于结束")
        if self.strategy_id not in _STRATEGY_IDS or self.execution_config_id not in _EXECUTION_IDS:
            raise ValueError("策略或执行配置未登记")
        if (self.lane, self.layer) == ("lt", "primary") and {
            self.baseline_rule_id,
            self.variant_rule_id,
        } - _RULE_WEIGHTS.keys():
            raise ValueError("LT 初筛规则版本未登记")
        return self

    def decision_at(self, day: date) -> datetime:
        return datetime.combine(day, self.decision_time, tzinfo=BEIJING)


class Capacity(Contract):
    soft: Annotated[int, Field(strict=True, ge=1, le=5000)]
    hard: Annotated[int, Field(strict=True, ge=1, le=5000)]

    @model_validator(mode="after")
    def _ordered(self) -> Capacity:
        if self.soft > self.hard:
            raise ValueError("软上限超过硬上限")
        return self


FactorValue = Annotated[float, Field(strict=True, ge=0, le=1)] | None


class FactorDimensions(Contract):
    growth: FactorValue
    quality: FactorValue
    industry: FactorValue
    valuation: FactorValue
    position: FactorValue


class FactorPack(Contract):
    dims: FactorDimensions
    path_type: Identifier
    price: Annotated[float, Field(strict=True, gt=0)] | None
    sector_ids: list[Identifier]
    fin_provenance: dict[str, Any] | None = None

    def for_lt_writer(self) -> dict[str, Any]:
        return {
            "dims": self.dims.model_dump(),
            "path_type": self.path_type,
            "factors": {"pf": {"price": self.price}},
            "sector_ids": self.sector_ids,
            "fin_provenance": self.fin_provenance,
        }


class Candidate(Contract):
    code: SecurityCode
    name: Origin
    venue: Literal["SH", "SZ", "BJ"]
    listed_on: date
    delisted_on: date | None = None
    eligible: StrictBool
    exclusion_reason: Origin | None = None
    available_at: AwareDatetime
    origin: Origin
    adv_20d: Annotated[float, Field(strict=True, ge=0)] | None = None
    factors: FactorPack | None

    @model_validator(mode="after")
    def _evidence(self) -> Candidate:
        if self.delisted_on is not None and self.delisted_on < self.listed_on:
            raise ValueError("退市日期早于上市日期")
        if not self.eligible and self.exclusion_reason is None:
            raise ValueError("资格排除必须有依据")
        return self

    def exclusion(self, day: date) -> str | None:
        if self.listed_on > day:
            return "not_listed"
        if self.delisted_on is not None and self.delisted_on <= day:
            return "delisted"
        return None if self.eligible else self.exclusion_reason


class DecisionDay(Contract):
    complete: StrictBool
    origin: Origin
    available_at: AwareDatetime
    candidates: Annotated[list[Candidate], Field(max_length=10000)]

    @model_validator(mode="after")
    def _unique(self) -> DecisionDay:
        if len({c.code for c in self.candidates}) != len(self.candidates):
            raise ValueError("候选域含重复证券代码")
        return self


class ExecutionMarket(Contract):
    version: Identifier
    adjustment: Literal["none", "forward", "backward"]
    signal_id: Identifier
    payload: dict[str, Any] = Field(default_factory=dict)


class ChartPublicationBinding(Contract):
    """同一正式日线发布的身份，路径由服务端运行状态解析。"""

    business_day: date
    publication_sha256: Sha256
    pack_sha256: Sha256
    manifest_sha256: Sha256


class FrozenPoolInput(Contract):
    schema_version: Literal[1]
    source: Literal["synthetic", "captured"]
    origin: Origin
    trade_dates: Annotated[list[date], Field(min_length=1, max_length=400)]
    publication_days: Annotated[list[date], Field(max_length=400)]
    primary_capacity: Capacity
    decision_inputs: dict[date, DecisionDay]
    execution_market: ExecutionMarket
    # 老封包未登记图表授权时保留其规范字节和摘要。
    chart_publications: dict[date, ChartPublicationBinding] = Field(
        default_factory=dict,
        exclude_if=lambda bindings: not bindings,
    )

    @model_validator(mode="after")
    def _calendar(self) -> FrozenPoolInput:
        if self.trade_dates != sorted(set(self.trade_dates)):
            raise ValueError("交易日历必须有序且无重复")
        if self.publication_days != sorted(set(self.publication_days)):
            raise ValueError("发布日历必须有序且无重复")
        published = set(self.publication_days)
        if published - set(self.trade_dates) or self.decision_inputs.keys() - published:
            raise ValueError("发布日或决策数据不在对应的封存日历内")
        if self.chart_publications.keys() - set(self.trade_dates):
            raise ValueError("图表授权日期不在封存交易日历内")
        return self

    def canonical(self) -> bytes:
        return platform_experiment.encoded(self.model_dump(mode="json"))

    @property
    def sha256(self) -> str:
        return platform_experiment.digest(self.canonical())

    @classmethod
    def from_path(cls, path: Path, expected_sha: str | None = None) -> FrozenPoolInput:
        with path.open("rb") as stream:
            content = stream.read(MAX_INPUT_BYTES + 1)
        if len(content) > MAX_INPUT_BYTES:
            raise ValueError("封存输入超过计算预算")
        if expected_sha is not None and platform_experiment.digest(content) != expected_sha:
            raise ValueError("封存输入摘要不匹配，请重新预检")
        return cls.model_validate(platform_experiment.decode_json(content))


def rule_registry() -> dict[str, list[str]]:
    return {
        "rule_ids": list(_RULE_WEIGHTS),
        "strategy_ids": sorted(_STRATEGY_IDS),
        "execution_config_ids": sorted(_EXECUTION_IDS),
    }


def rule_version(rule_id: str, capacity: Capacity) -> dict[str, Any]:
    parameters = {
        "lt_w_growth": _RULE_WEIGHTS[rule_id],
        "lt_w_quality": 25.0,
        "lt_w_industry": 25.0,
        "lt_w_valuation": 15.0,
        "lt_w_position": 5.0,
        "lt_path_adj": _PATH_ADJ,
        "lt_primary_soft_cap": capacity.soft,
        "lt_primary_hard_cap": capacity.hard,
    }
    return {
        "id": rule_id,
        "parameters": parameters,
        "sha256": platform_experiment.digest(platform_experiment.encoded(parameters)),
    }


def validate_run(request: PoolComparisonRequest, inputs: FrozenPoolInput) -> None:
    if (request.lane, request.layer) != ("lt", "primary"):
        raise ValueError("该泳道和层的全域重算建设中")
    if request.strategy_id != inputs.execution_market.signal_id:
        raise ValueError("策略登记与封存信号不匹配")
    if inputs.source != "synthetic" and (
        request.strategy_id == "fixture-next-open"
        or request.execution_config_id == "fixture-same-capital-fees"
    ):
        raise ValueError("夹具策略和资金配置只允许合成输入")
    if request.decision_at(request.end_date) > datetime.now(BEIJING):
        raise ValueError("历史比较不能申请未来日期")


@dataclass(frozen=True)
class ArmResult:
    directory: Path
    data: dict[str, Any]
    report: dict[str, Any]

    @property
    def series_db(self) -> Path:
        return self.directory / "lt-primary" / "pool-series.sqlite"

    @property
    def index_path(self) -> Path:
        return self.directory / "lt-primary" / "result.json"


def run_pool_arm(
    request: PoolComparisonRequest,
    inputs: FrozenPoolInput,
    arm: Arm,
    output: Path,
) -> ArmResult:
    """将同一份独立输入与一臂参数送进平台实验，生成账本及关闭后的序列库。"""
    validate_run(request, inputs)
    rule_id = request.baseline_rule_id if arm == "baseline" else request.variant_rule_id
    output.mkdir(parents=True, exist_ok=False)
    content = inputs.canonical()
    input_sha = platform_experiment.digest(content)
    atomic_write_file(output / "frozen.json", lambda path: path.write_bytes(content), durable=True)
    as_of = datetime.now(UTC).isoformat()
    manifest = {
        "schema": 1,
        "as_of": as_of,
        "inputs": {
            "frozen": {
                "kind": inputs.source,
                "origin": inputs.origin,
                "path": "frozen.json",
                "sha256": input_sha,
                "available_at": as_of,
            },
        },
        "stages": [
            {
                "id": "lt-primary",
                "adapter": "lt_primary",
                "inputs": {"frozen": "input:frozen"},
                "config": {"request": request.model_dump(mode="json"), "rule_id": rule_id},
            }
        ],
    }
    manifest_path = output / "manifest.json"
    atomic_write_file(
        manifest_path,
        lambda path: path.write_bytes(platform_experiment.encoded(manifest)),
        durable=True,
    )
    report_path = platform_experiment.run(manifest_path, output)
    report = platform_experiment.read_json(report_path)
    if report["status"] != "succeeded":
        raise RuntimeError(
            report.get("error") or report["stages"]["lt-primary"].get("error") or "LT 双版实验失败"
        )
    run = ArmResult(report_path.parent, {}, report)
    data = platform_experiment.read_json(run.index_path)
    return ArmResult(run.directory, data, report)
