"""情报截止时刻：股票池读取新闻、公告与情报的统一上界（SCH-N28-f0）.

用户说明（2026-11-27 约 23:20）与总控定稿（2026-11-28 09:06）：正常生产各池使用的情报
截止 = 本次实际运行开始时刻，上限为业务日 D 之后首个交易日 09:15；事后补评沿用 D 日
既有 as_of。两条路径共用本类型与同一可见性判据，不各写一套。

可见性判据（方案 §16，撤回「日期型按 23:59:59 处理」）：一条情报在截止时刻可用，当且仅当

- ``publish_date <= until.date()``；
- production 模式下入库时刻 ``ingested_at <= until``（入库即可见，杜绝前视）；replay 模式
  入库时刻不参与（补评时入库可能晚于 D）；
- ``published_at`` 带时分时另须 ``<= until``；仅有日期时只比日期，不猜发布时分。

任何字段缺失、naive 时刻或格式不可解析一律判 :attr:`Visibility.UNKNOWN`，读取侧按不可见
处理（失败闭合）。会话截止与严格交易日历委托 :mod:`my_trader_pkg.common.next_session`，
本模块不另写交易日历；纯函数、无 IO。
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime
from enum import StrEnum

from my_trader_pkg.common.next_session import TradingDay, session_window
from my_trader_pkg.common.tz_utils import CN_TZ

_DATE_ONLY = re.compile(r"\d{4}-\d{2}-\d{2}")


class CutoffMode(StrEnum):
    """截止口径：正常生产或事后补评回放。"""

    PRODUCTION = "production"
    REPLAY = "replay"


class Visibility(StrEnum):
    """单条情报在截止时刻的可见性；只有 ``VISIBLE`` 可被读取。"""

    VISIBLE = "visible"
    NOT_YET = "not_yet"
    UNKNOWN = "unknown"


class _Undeterminable(ValueError):
    """字段不可判定；只在本模块内转成 :attr:`Visibility.UNKNOWN`。"""


def _require_aware(value: datetime, label: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{label}必须带时区")
    return value.astimezone(CN_TZ)


def _parse_date(value: object) -> date:
    if isinstance(value, datetime):
        raise _Undeterminable("publish_date 不得为时刻")
    if isinstance(value, date):
        return value
    if isinstance(value, str) and _DATE_ONLY.fullmatch(value):
        try:
            return date.fromisoformat(value)
        except ValueError as exc:
            raise _Undeterminable(f"publish_date 不可解析: {value!r}") from exc
    raise _Undeterminable(f"publish_date 不可解析: {value!r}")


def _parse_stamp(value: object, label: str) -> datetime:
    if isinstance(value, datetime):
        moment = value
    elif isinstance(value, str) and "T" in value:
        try:
            moment = datetime.fromisoformat(value)
        except ValueError as exc:
            raise _Undeterminable(f"{label} 不可解析: {value!r}") from exc
    else:
        raise _Undeterminable(f"{label} 不可解析: {value!r}")
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise _Undeterminable(f"{label} 为 naive 时刻: {value!r}")
    return moment.astimezone(CN_TZ)


@dataclass(frozen=True)
class IntelCutoff:
    """情报截止：``until`` 为北京时间带时区时刻，``mode`` 决定入库时刻是否参与判定。"""

    until: datetime
    mode: CutoffMode

    def __post_init__(self) -> None:
        object.__setattr__(self, "mode", CutoffMode(self.mode))
        object.__setattr__(self, "until", _require_aware(self.until, "截止时刻"))

    @classmethod
    def production(
        cls,
        business_day: date,
        run_started_at: datetime,
        *,
        trading_day: TradingDay | None = None,
    ) -> IntelCutoff:
        """正常生产：截止 = 运行开始时刻，晚于 D 之后首个交易日 09:15 时按 09:15 截。

        D 须为严格交易日，日历不可核时 ``session_window`` 抛 ``CalendarUnknown``。
        """
        started = _require_aware(run_started_at, "运行开始时刻")
        if started.date() < business_day:
            raise ValueError(f"运行开始时刻 {started.isoformat()} 早于业务日 {business_day}")
        window = session_window(business_day, trading_day=trading_day)
        return cls(until=min(started, window.cutoff), mode=CutoffMode.PRODUCTION)

    @classmethod
    def replay(cls, business_day: date, as_of: datetime) -> IntelCutoff:
        """事后补评：截止 = D 日既有 as_of，不得越出 D 当天。"""
        moment = _require_aware(as_of, "补评 as_of ")
        if moment.date() != business_day:
            raise ValueError(f"补评 as_of 须落在业务日当天: {moment.isoformat()} vs {business_day}")
        return cls(until=moment, mode=CutoffMode.REPLAY)

    @property
    def date_upper(self) -> date:
        """按日期过滤时的上界（含）：``until`` 的北京日期。"""
        return self.until.date()

    def visibility(
        self,
        *,
        publish_date: object,
        ingested_at: object = None,
        published_at: object = None,
    ) -> Visibility:
        """判定单条情报在本截止时刻是否可见；不可判定返回 ``UNKNOWN``。"""
        try:
            published_day = _parse_date(publish_date)
            ingested = (
                _parse_stamp(ingested_at, "ingested_at")
                if self.mode is CutoffMode.PRODUCTION
                else None
            )
            stamp = (
                None
                if published_at in (None, "") or _is_date_only(published_at)
                else _parse_stamp(published_at, "published_at")
            )
            stamp_day = _parse_date(published_at) if _is_date_only(published_at) else None
        except _Undeterminable:
            return Visibility.UNKNOWN
        if published_day > self.date_upper:
            return Visibility.NOT_YET
        if stamp_day is not None and stamp_day > self.date_upper:
            return Visibility.NOT_YET
        if stamp is not None and stamp > self.until:
            return Visibility.NOT_YET
        if ingested is not None and ingested > self.until:
            return Visibility.NOT_YET
        return Visibility.VISIBLE

    def is_visible(
        self,
        *,
        publish_date: object,
        ingested_at: object = None,
        published_at: object = None,
    ) -> bool:
        """``visibility`` 的布尔形式；``UNKNOWN`` 与 ``NOT_YET`` 一律为 False。"""
        seen = self.visibility(
            publish_date=publish_date, ingested_at=ingested_at, published_at=published_at
        )
        return seen is Visibility.VISIBLE

    def to_metadata(self) -> dict[str, str]:
        """产物元数据：记录实际截止时刻与口径。"""
        return {"until": self.until.isoformat(), "mode": self.mode.value}


def _is_date_only(value: object) -> bool:
    if isinstance(value, datetime):
        return False
    if isinstance(value, date):
        return True
    return isinstance(value, str) and _DATE_ONLY.fullmatch(value) is not None
