"""财务输入的显式滞后沿用（pool_contract C2 显式 as-of；2026-11-24 UP-02/LM-01/LM-02）。

财务是季频数据，补件一天未刷新不改变绝大多数个股的最新已披露报表。lt/mt 在当日
pack 不含 ``financial`` 时，只允许沿用**已封存补件 run** 中最近一份通过质量的财务
数据集，并必须显式声明 ``financial_as_of`` 与滞后交易日数；超过上限即阻断。

上限（2026-11-24 用户裁决）：平时 ≤ 5 个交易日；定期报告披露高峰收紧为 ≤ 2 个交易日。
高峰按法定截止日窗口判定（2026-11-24 用户采纳）：池业务日落在任一截止日
（04-30 / 08-31 / 10-31）的 [截止日前 N 个自然日, 截止日后 M 个交易日] 内即为高峰。
截止日、窗口参数与上限数值唯一权威为 ``configs/intel/financial_lag.toml``（随 stock_pools
发行件进包），缺失或非法即 fail-closed。交易日按项目交易日历（``trading_session``）计：
窗口后段经 ``next_trading_day`` 前进，滞后回溯经 ``previous_trading_day`` 逐日回溯。

本模块只读：复用 :func:`supplemental_receipts.read_supplemental_inputs` 逐项复核原件、
manifest、质量运行与采集收据，不重跑采集、不签发新判定，也不写任何状态。非生产包
（``purpose != production``）不走滞后路径：历史回补的 lt 财务必需、mt 财务可选；
shadow / measurement / test 包缺财务时只出 :func:`absent_financial_evidence` 降级声明。
"""

from __future__ import annotations

import datetime as dt
import tomllib
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ

from .errors import MarketInputError

#: <my_trader>/configs/intel/financial_lag.toml（与 bc_params.toml 同款路径惯例）。
DEFAULT_POLICY_PATH = (
    Path(__file__).resolve().parents[3] / "configs" / "intel" / "financial_lag.toml"
)

SOURCE_PACK = "market_input_pack"
SOURCE_SEALED_SUPPLEMENT = "sealed_supplement"
SOURCE_ABSENT = "absent"


class FinancialLagExceeded(MarketInputError):
    """当日财务缺失，补件窗口已查空或无法开始复核。"""

    def __init__(
        self,
        message: str,
        *,
        max_lag_trading_days: int | None = None,
        lag_trading_days: int | None = None,
        window_checked: bool = True,
    ) -> None:
        super().__init__(message)
        self.max_lag_trading_days = max_lag_trading_days
        self.lag_trading_days = lag_trading_days
        self.window_checked = window_checked

    def diagnostic_stats(self) -> dict[str, str | int | bool | None]:
        return {
            "reason_code": (
                "FINANCIAL_LAG_EXCEEDED"
                if self.window_checked
                else "FINANCIAL_SUPPLEMENT_ROOT_UNAVAILABLE"
            ),
            "financial_lag_exceeded": self.window_checked,
            "lag_trading_days": self.lag_trading_days,
            "max_lag_trading_days": self.max_lag_trading_days,
        }


class FinancialLagPolicyError(MarketInputError):
    """滞后上限配置缺失或非法（fail-closed：不猜默认值）。"""


#: 配置键全集：多一个（含旧口径 ``peak_months``）或少一个都按非法处理，不并存两套判据。
_POLICY_KEYS = frozenset(
    {
        "schema_version",
        "max_lag_trading_days",
        "peak_max_lag_trading_days",
        "peak_deadlines",
        "peak_window_calendar_days_before",
        "peak_window_trading_days_after",
    }
)
_MAX_DAYS_BEFORE = 60
_MAX_TRADING_DAYS_AFTER = 20


@dataclass(frozen=True)
class FinancialLagPolicy:
    max_lag_trading_days: int
    peak_max_lag_trading_days: int
    #: 法定截止日 (月, 日)，升序去重；每年同一组。
    peak_deadlines: tuple[tuple[int, int], ...]
    peak_window_calendar_days_before: int
    peak_window_trading_days_after: int


def _bounded_int(value: object, upper: int) -> int | None:
    """``0 <= value <= upper`` 的整数（排除 bool）原样返回，否则 ``None``。"""
    if type(value) is int and 0 <= value <= upper:
        return value
    return None


def _parse_deadlines(value: object) -> tuple[tuple[int, int], ...]:
    """``["MM-DD", ...]`` → 升序 (月, 日)；格式错、重复、空表或闰日一律抛 ``ValueError``。"""
    if not isinstance(value, list) or not value:
        raise ValueError("peak_deadlines 必须是非空列表")
    parsed: list[tuple[int, int]] = []
    for item in value:
        if not isinstance(item, str) or len(item) != 5 or item[2] != "-":
            raise ValueError(f"截止日须为 MM-DD: {item!r}")
        # 平年校验（非法月日由 date 抛 ValueError）：02-29 不是每年都有，不能作为法定截止日。
        stamp = dt.date(2001, int(item[:2]), int(item[3:]))
        if f"{stamp:%m-%d}" != item:
            raise ValueError(f"截止日须为 MM-DD: {item!r}")
        parsed.append((stamp.month, stamp.day))
    if len(set(parsed)) != len(parsed):
        raise ValueError("peak_deadlines 有重复")
    return tuple(sorted(parsed))


def load_lag_policy(path: Path | str | None = None) -> FinancialLagPolicy:
    """读 ``configs/intel/financial_lag.toml``；缺失、不可解析或取值非法一律抛错。"""
    target = Path(path) if path is not None else DEFAULT_POLICY_PATH
    try:
        with target.open("rb") as stream:
            raw = tomllib.load(stream)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise FinancialLagPolicyError(f"财务滞后上限配置不可读: {target}: {exc}") from exc
    normal = raw.get("max_lag_trading_days")
    peak = raw.get("peak_max_lag_trading_days")
    schema = raw.get("schema_version")
    try:
        deadlines = _parse_deadlines(raw.get("peak_deadlines"))
    except ValueError as exc:
        raise FinancialLagPolicyError(f"财务滞后上限配置非法: {target}: {exc}") from exc
    before = _bounded_int(raw.get("peak_window_calendar_days_before"), _MAX_DAYS_BEFORE)
    after = _bounded_int(raw.get("peak_window_trading_days_after"), _MAX_TRADING_DAYS_AFTER)
    if (
        set(raw) != _POLICY_KEYS
        or type(schema) is not int
        or schema != 2
        or type(normal) is not int
        or type(peak) is not int
        or not 0 <= peak <= normal
        or before is None
        or after is None
    ):
        raise FinancialLagPolicyError(f"财务滞后上限配置非法: {target}")
    return FinancialLagPolicy(normal, peak, deadlines, before, after)


def _in_disclosure_peak(business_day: dt.date, policy: FinancialLagPolicy) -> bool:
    """业务日是否落在任一截止日的 [前 N 个自然日, 后 M 个交易日] 窗口内（两端含）。"""
    from my_trader_pkg.market.trading_session import is_trading_day, next_trading_day

    latest_deadline: dt.date | None = None
    first_year = max(dt.MINYEAR, business_day.year - 1)
    last_year = min(dt.MAXYEAR, business_day.year + 1)
    for year in range(first_year, last_year + 1):
        for month, day in policy.peak_deadlines:
            deadline = dt.date(year, month, day)
            days_to_deadline = (deadline - business_day).days
            if 0 <= days_to_deadline <= policy.peak_window_calendar_days_before:
                return True
            if days_to_deadline < 0 and (latest_deadline is None or deadline > latest_deadline):
                latest_deadline = deadline

    # 每个截止日使用同样的交易日数，最近已过的截止日给出最晚的窗口终点。
    if latest_deadline is None:
        return False
    end = latest_deadline
    for _ in range(policy.peak_window_trading_days_after):
        # 搜到业务日即可。导航没有命中时可能返回休市日或原起点，这两种候选均不计数。
        next_day = next_trading_day(end, max_days=(business_day - end).days)
        if not end < next_day < business_day or not is_trading_day(next_day):
            return True
        end = next_day
    return False


def financial_lag_cap(business_day: dt.date, policy: FinancialLagPolicy | None = None) -> int:
    """池业务日允许的最大财务滞后交易日数（落在披露高峰窗口内取高峰上限）。"""
    active = policy or load_lag_policy()
    if _in_disclosure_peak(business_day, active):
        return active.peak_max_lag_trading_days
    return active.max_lag_trading_days


def same_day_evidence(
    business_day: dt.date,
    policy: FinancialLagPolicy | None = None,
    *,
    pool_business_day: dt.date | None = None,
) -> dict[str, Any]:
    """当日 pack 自带财务时的显式 as-of 声明（滞后 0，非降级）。"""
    return {
        "financial_as_of": business_day.isoformat(),
        "lag_trading_days": 0,
        "max_lag_trading_days": financial_lag_cap(pool_business_day or business_day, policy),
        "source": SOURCE_PACK,
        "degraded": False,
        "note": "",
    }


def absent_financial_evidence(purpose: str) -> dict[str, Any]:
    """非生产包（shadow/measurement/test）缺当日财务的显式声明（2026-11-24 B2）。

    这类包不走滞后沿用（那是 production 专属路径），财务因子按缺测走原算法；但缺失
    必须进 meta/消息并标降级，不得与「当日 pack 自带财务」同样安静。
    """
    return {
        "financial_as_of": None,
        "lag_trading_days": None,
        "max_lag_trading_days": None,
        "source": SOURCE_ABSENT,
        "purpose": purpose,
        "degraded": True,
        "note": (
            f"财务缺失：{purpose} 用途输入包不含当日 financial，非生产不沿用封存补件，本快照降级"
        ),
    }


@dataclass(frozen=True)
class LaggedFinancial:
    rows: list[dict[str, Any]]
    evidence: dict[str, Any] = field(default_factory=dict)


def _default_previous_day(day: dt.date) -> dt.date:
    from my_trader_pkg.market.trading_session import previous_trading_day

    return previous_trading_day(day)


def _default_home() -> Path:
    from .daily_inputs import _state_home

    return _state_home()


def resolve_lagged_financial(
    business_day: dt.date,
    *,
    pool_business_day: dt.date | None = None,
    home: Path | None = None,
    now: dt.datetime | None = None,
    previous_day: Callable[[dt.date], dt.date] | None = None,
    policy: FinancialLagPolicy | None = None,
) -> LaggedFinancial:
    """从已封存补件中取上限内最近一份通过质量的财务数据集；找不到即抛 :class:`FinancialLagExceeded`。

    补件从行情包业务日回溯；存在独立池业务日时，用该日确定披露高峰上限。
    滞后 0 也算降级：同日补件已封存却未进入当日 pack（构建段越窗），属于未发布的
    原件，消费方仍须声明来源。
    """
    from .pack import file_sha256
    from .supplemental_receipts import _sealed_receipts, read_supplemental_inputs

    cap = financial_lag_cap(pool_business_day or business_day, policy)
    step = previous_day or _default_previous_day
    try:
        root = Path(home) if home is not None else _default_home()
    except ValueError as exc:
        raise FinancialLagExceeded(
            f"financial 当日缺失且无法定位补件封存根，滞后上限 {cap}：{exc}",
            max_lag_trading_days=cap,
            window_checked=False,
        ) from exc
    current = now or dt.datetime.now(dt.UTC)
    if current.tzinfo is None:
        raise MarketInputError("resolve_lagged_financial 的 now 必须带时区")
    rejected: list[str] = []
    day = business_day
    for lag in range(cap + 1):
        midnight = dt.datetime.combine(day, dt.time(), CN_TZ)
        # 质量原件在 ``day`` 当日封存，消费窗口覆盖到当前时刻；不重签任何判定。
        window = max(300.0, (current - midnight).total_seconds() + 60.0)
        for path, receipt in _sealed_receipts(root, day):
            statuses = receipt.get("statuses")
            datasets = receipt.get("datasets")
            status = statuses.get("financial") if isinstance(statuses, Mapping) else None
            if (
                not isinstance(datasets, Mapping)
                or "financial" not in datasets
                or not isinstance(status, Mapping)
                or status.get("status") != "PASS"
            ):
                continue
            reference = {"path": str(path), "sha256": file_sha256(path)}
            try:
                specs = read_supplemental_inputs(
                    reference,
                    business_day=day,
                    snapshot_sha256=str(receipt.get("daily_snapshot_sha256") or ""),
                    quality_window_s=window,
                )
                payload = specs["financial"]["payload"]
                if not isinstance(payload, list) or not all(
                    isinstance(row, dict) for row in payload
                ):
                    raise ValueError("财务补件原件必须是行数组")
            except (OSError, ValueError, KeyError, TypeError) as exc:
                rejected.append(f"{day.isoformat()}:{path.parent.name}:{exc}")
                continue
            return LaggedFinancial(
                rows=[dict(row) for row in payload],
                evidence={
                    "financial_as_of": day.isoformat(),
                    "lag_trading_days": lag,
                    "max_lag_trading_days": cap,
                    "source": SOURCE_SEALED_SUPPLEMENT,
                    "degraded": True,
                    # 泳道结果消息直接引用，避免各泳道各写一份文案。
                    "note": (
                        f"财务沿用已封存补件 {day.isoformat()}（滞后 {lag} 个交易日，"
                        f"上限 {cap}），本快照降级"
                    ),
                    "supplemental_receipt": reference,
                    "producer_run_id": receipt.get("producer_run_id"),
                    "rejected_candidates": rejected,
                },
            )
        if lag < cap:
            day = step(day)
    detail = f"；复核失败: {' | '.join(rejected)[:400]}" if rejected else ""
    raise FinancialLagExceeded(
        f"财务滞后超限：financial 当日缺失，且 {business_day.isoformat()} 往前 {cap} 个交易日内"
        f"（最早 {day.isoformat()}）没有通过复核的已封存财务补件，超出滞后上限 {cap}{detail}",
        max_lag_trading_days=cap,
    )


__all__ = [
    "DEFAULT_POLICY_PATH",
    "FinancialLagExceeded",
    "FinancialLagPolicy",
    "FinancialLagPolicyError",
    "LaggedFinancial",
    "SOURCE_ABSENT",
    "SOURCE_PACK",
    "SOURCE_SEALED_SUPPLEMENT",
    "absent_financial_evidence",
    "financial_lag_cap",
    "load_lag_policy",
    "resolve_lagged_financial",
    "same_day_evidence",
]
