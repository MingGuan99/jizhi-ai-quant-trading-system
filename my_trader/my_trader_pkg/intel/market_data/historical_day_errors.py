"""历史日全市场包的失败类型与冻结错误码（2026-11-19）。

单独成模块的理由：入口（``historical_day_pack``）与取数视图
（``historical_day_capture``）互相引用同一异常类型；把异常与错误码放在叶子模块，
两边都只向下依赖，避免循环导入。

错误码是**诊断契约**：缺什么就点名什么，禁止只给一句「封包失败」。
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

#: 用途被拒（只允许 ``backfill``；也覆盖缺 operator/reason 的留痕缺失）。
ERR_PURPOSE_FORBIDDEN = "HISTDAY_PURPOSE_FORBIDDEN"
#: 目标日不是真实交易日。
ERR_DATE_NOT_TRADING = "HISTDAY_DATE_NOT_TRADING"
#: 目标日不早于真实观测日（同一自然日只走当日生产身份）。
ERR_DATE_NOT_HISTORICAL = "HISTDAY_DATE_NOT_HISTORICAL"
#: SDK 沪深A股清单为空或重复。
ERR_SCOPE_EMPTY = "HISTDAY_SCOPE_EMPTY"
#: 官方交易日历不以目标业务日收束。
ERR_CALENDAR_MISSING = "HISTDAY_CALENDAR_MISSING"
#: 官方日历深度不足，未覆盖全部标的 ``OpenDate``（封包即拒，不留到消费端
#: 被判 ``detail_missing``；历史日包必须能证明上市年龄）。
ERR_CALENDAR_INSUFFICIENT = "HISTDAY_CALENDAR_INSUFFICIENT"
#: 全市场日线一帧都没有（拒绝封空包）。
ERR_CAPTURE_EMPTY = "HISTDAY_CAPTURE_EMPTY"
#: 日线回看窗口参数非法（非正整数；不允许静默落回浅窗口）。
ERR_DAILY_WINDOW_INVALID = "HISTDAY_DAILY_WINDOW_INVALID"
#: 缺任一 required 数据集（``details.missing`` 逐项列出）。
ERR_REQUIRED_DATASET_MISSING = "HISTDAY_REQUIRED_DATASET_MISSING"
#: 同日已有非 backfill 身份的包，拒绝覆盖。
ERR_STABLE_PURPOSE_CONFLICT = "HISTDAY_STABLE_PURPOSE_CONFLICT"
#: 索引不可读/输出根非法（拒绝在可疑状态下覆盖）。
ERR_INDEX_UNREADABLE = "HISTDAY_INDEX_UNREADABLE"
#: 公告回放心跳不可用或身份不符（证据位，不代采）。
ERR_DOCUMENTS_REPLAY_INVALID = "HISTDAY_DOCUMENTS_REPLAY_INVALID"


class HistoricalDayPackError(RuntimeError):
    """历史日全市场包不可封存（显式失败，不写空包/不写生产）。"""

    def __init__(
        self, code: str, message: str, *, details: Mapping[str, Any] | None = None
    ) -> None:
        super().__init__(message)
        self.code = code
        self.details: dict[str, Any] = dict(details or {})


__all__ = [
    "ERR_CALENDAR_INSUFFICIENT",
    "ERR_CALENDAR_MISSING",
    "ERR_CAPTURE_EMPTY",
    "ERR_DAILY_WINDOW_INVALID",
    "ERR_DATE_NOT_HISTORICAL",
    "ERR_DATE_NOT_TRADING",
    "ERR_DOCUMENTS_REPLAY_INVALID",
    "ERR_INDEX_UNREADABLE",
    "ERR_PURPOSE_FORBIDDEN",
    "ERR_REQUIRED_DATASET_MISSING",
    "ERR_SCOPE_EMPTY",
    "ERR_STABLE_PURPOSE_CONFLICT",
    "HistoricalDayPackError",
]
