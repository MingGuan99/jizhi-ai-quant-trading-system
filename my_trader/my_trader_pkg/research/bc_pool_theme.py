"""bc PIT 回放的题材只读上下文。

这里仅负责从 ``zt_pool`` 装载每日快照，并把生产侧的题材判据装配到回放。
行业归属、位次和首日判定分别委托给 ``intel.bc.theme``；本模块不读取
``concept_members``，也不创建会迁移 schema 的 ``IntelStore`` 连接。
"""

from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

from my_trader_pkg.intel import store as intel_store
from my_trader_pkg.intel.bc import theme as bc_theme
from my_trader_pkg.market.trading_session import previous_trading_day

THEME_STATUSES = ("covered", "missing", "empty", "read_error")


def _as_date(value: str | _dt.date) -> _dt.date:
    if isinstance(value, _dt.datetime):
        return value.date()
    if isinstance(value, _dt.date):
        return value
    raw = str(value)
    if len(raw) == 8 and raw.isdigit():
        return _dt.date.fromisoformat(f"{raw[:4]}-{raw[4:6]}-{raw[6:]}")
    return _dt.date.fromisoformat(raw[:10])


def _day_key(value: str | _dt.date) -> str:
    return _as_date(value).isoformat()


@dataclass(frozen=True)
class ThemeDayValue:
    """某日某候选的三项题材输入及其来源。"""

    industry: str = ""
    theme_alive: bool = False
    theme_rank: int | None = None
    #: 纯判据三态（``None`` = 不可判）；是否适用于该候选由 ``bc_theme.theme_first_day``
    #: 按「只约束当日涨停票」在回放装配处再判（与生产同一入口）。
    theme_first_day: bool | None = None
    theme_source: str = "missing"


@dataclass(frozen=True)
class ThemeDay:
    """当日题材上下文；``values`` 的键是裸六位证券码。"""

    day: str
    source_status: str
    current_rows: tuple[dict[str, Any], ...]
    previous_rows: tuple[dict[str, Any], ...]
    values: dict[str, ThemeDayValue] = field(default_factory=dict)
    #: 与当日行业同一来源（回放均取 ``zt_pool``）的前一交易日行业集合；``None`` = 不可判
    prev_industries: frozenset[str] | None = None

    def for_code(self, code: str) -> ThemeDayValue:
        return self.values.get(code, ThemeDayValue(theme_source=self.source_status))


class ThemeContext:
    """缓存回放窗口的 ``zt_pool`` 行和四态覆盖统计。"""

    def __init__(
        self,
        db_path: Path | str,
        rows_by_day: dict[str, list[dict[str, Any]]],
        status_by_day: dict[str, str],
        window_days: Iterable[str | _dt.date] | None = None,
    ) -> None:
        self.db_path = Path(db_path)
        self._rows_by_day = rows_by_day
        self._status_by_day = status_by_day
        # ``rows_by_day`` 还包含首日判据所需的 D-1 预加载行；覆盖统计只对
        # 回放目标日计数，避免把辅助日期误报为目标窗口覆盖。
        scope = (
            {_day_key(day) for day in window_days}
            if window_days is not None
            else set(status_by_day)
        )
        self.coverage_dates = sorted(day for day in scope if status_by_day.get(day) == "covered")
        self.fallback_dates = sorted(day for day in scope if status_by_day.get(day) != "covered")
        self.read_error_dates = sorted(
            day for day in scope if status_by_day.get(day) == "read_error"
        )
        self.coverage_rows = sum(len(rows_by_day.get(day, ())) for day in self.coverage_dates)
        self.unique_codes = sorted(
            {
                str(row.get("code"))
                for day in self.coverage_dates
                for row in rows_by_day.get(day, ())
                if row.get("code")
            }
        )

    @property
    def source_status(self) -> dict[str, str]:
        """每日来源状态映射（返回副本，避免回放改写统计）。"""

        return dict(self._status_by_day)

    def rows_for_day(self, day: str | _dt.date) -> tuple[dict[str, Any], ...]:
        """返回缓存的当日官方行（供回放建立位次域）。"""

        return tuple(self._rows_by_day.get(_day_key(day), ()))

    def row_count_for_day(self, day: str | _dt.date) -> int:
        """返回当日有效官方行数。"""

        return len(self.rows_for_day(day))

    def unique_codes_for_days(self, days: Iterable[str | _dt.date]) -> set[str]:
        """返回指定日期集合中的唯一官方代码（只读统计面）。"""

        return {
            str(row.get("code"))
            for day in days
            for row in self.rows_for_day(day)
            if row.get("code")
        }

    def for_day(
        self,
        day: str | _dt.date,
        pos: int = 0,
        candidate_codes: Iterable[str] = (),
        prev_height: dict[str, int] | None = None,
    ) -> ThemeDay:
        del pos  # 保留接口参数，调用方可直接传入回放日历位置。
        day_date = _as_date(day)
        key = day_date.isoformat()
        status = self._status_by_day.get(key, "missing")
        current_rows = tuple(self._rows_by_day.get(key, ()))
        previous_key = previous_trading_day(day_date).isoformat()
        previous_rows = tuple(self._rows_by_day.get(previous_key, ()))
        current_by_code = {str(row.get("code")): row for row in current_rows if row.get("code")}
        previous_by_code = {str(row.get("code")): row for row in previous_rows if row.get("code")}
        domain = set(current_by_code) | {str(code) for code in candidate_codes}
        heights = {str(code): int(value or 0) for code, value in (prev_height or {}).items()}

        def industry_of(code: str) -> str:
            return bc_theme.industry_of(code, current_by_code, previous_by_code)

        ranks = bc_theme.theme_rank_map(domain, heights, industry_of)
        # 前一日集合与当日行业同一来源（均为回放库 zt_pool），前一日未覆盖即不可判。
        prev_industries = bc_theme.prev_industry_set(
            previous_rows,
            None,
            prev_known=self._status_by_day.get(previous_key) == "covered",
        )
        values: dict[str, ThemeDayValue] = {}
        for code in domain:
            industry = industry_of(code) if status == "covered" else ""
            alive = (bool(industry) or code in current_by_code) if status == "covered" else False
            # 生产唯一判据（纯函数，不可判为 None，不折回 False）。
            first_day = bc_theme.theme_first_day(industry, prev_industries)
            values[code] = ThemeDayValue(
                industry=industry,
                theme_alive=alive,
                theme_rank=ranks.get(code) if status == "covered" else None,
                theme_first_day=first_day,
                theme_source=status,
            )
        return ThemeDay(
            day=key,
            source_status=status,
            current_rows=current_rows,
            previous_rows=previous_rows,
            values=values,
            prev_industries=prev_industries,
        )


def load_theme_context(
    db_path: Path | str, calendar_days: Iterable[str | _dt.date]
) -> ThemeContext:
    """只读装载窗口内及其前一交易日的 ``zt_pool`` 行。

    ``missing`` 表示数据库中没有该日期的文档，``empty`` 表示有文档但解析后无
    有效行，``read_error`` 表示数据库读取失败。四态不折叠为布尔值，供 summary
    统计和产物逐行回落留痕。
    """

    days = sorted({_as_date(day) for day in calendar_days})
    if not days:
        return ThemeContext(db_path, {}, {}, window_days=())
    keys = {day.isoformat() for day in days}
    # 首日判据会读取 previous_trading_day；预先加载该日期以免候选循环重复 SQL。
    keys.update(previous_trading_day(day).isoformat() for day in days)
    statuses: dict[str, str] = {}
    rows_by_day: dict[str, list[dict[str, Any]]] = {}
    try:
        available_rows = intel_store.read_only_rows(
            db_path,
            "SELECT DISTINCT publish_date FROM documents WHERE doc_type='zt_pool' "
            "AND publish_date >= ? AND publish_date <= ?",
            (min(keys), max(keys)),
        )
        available: set[str] | None = {str(row["publish_date"])[:10] for row in available_rows}
    except Exception:
        # 日期索引读取失败不应掩盖某些日期仍可读取的事实；逐日读取会给出独立状态。
        available = None
    for key in sorted(keys):
        try:
            rows = intel_store.read_zt_pool_rows(db_path, _as_date(key))
            rows_by_day[key] = list(rows)
            statuses[key] = (
                "covered"
                if rows
                else ("empty" if available is not None and key in available else "missing")
            )
        except Exception:
            statuses[key] = "read_error"
            rows_by_day[key] = []
    return ThemeContext(db_path, rows_by_day, statuses, window_days=days)


__all__ = ["THEME_STATUSES", "ThemeContext", "ThemeDay", "ThemeDayValue", "load_theme_context"]
