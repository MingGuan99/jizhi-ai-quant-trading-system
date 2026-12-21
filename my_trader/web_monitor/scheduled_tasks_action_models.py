"""计划任务页「派发行为按钮」的请求与响应模型（W4b）。"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, field_validator

from my_trader_pkg.common.operator_hold import REASON_MAX_CHARS


def _clean_reason(value: Any) -> str:
    text = value.strip() if isinstance(value, str) else ""
    if not text:
        raise ValueError("reason 不能为空")
    if len(text) > REASON_MAX_CHARS:
        raise ValueError(f"reason 超过 {REASON_MAX_CHARS} 字")
    return text


class _ReasonBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason: str

    @field_validator("reason", mode="before")
    @classmethod
    def _reason(cls, value: Any) -> str:
        return _clean_reason(value)


class _ExpiryBody(_ReasonBody):
    #: 带时区；不给则取 SPEC §11 的默认值，超过上限返回 422。
    expires_at: datetime | None = None

    @field_validator("expires_at")
    @classmethod
    def _aware(cls, value: datetime | None) -> datetime | None:
        if value is not None and value.tzinfo is None:
            raise ValueError("expires_at 必须带时区")
        return value


class PauseRequest(_ExpiryBody):
    pause_range: Literal["scheduled_only", "all"] = "scheduled_only"


class DisableRequest(_ExpiryBody):
    pass


class ReleaseRequest(_ReasonBody):
    """恢复派发 / 启用任务 / 按清单恢复启用：只需原因。

    ``hold_id`` 可选：前端从登记列表或刚提交的响应里带入，把「撤销」绑定到当时看到的
    那一条登记；登记已被替换时不释放新登记。不带时按当前有效登记释放（手工操作面板）。
    """

    hold_id: str | None = None

    @field_validator("hold_id")
    @classmethod
    def _hold_id(cls, value: str | None) -> str | None:
        if value is not None and not re.fullmatch(r"[A-Za-z0-9_.\-]{1,64}", value):
            raise ValueError("hold_id 不合法")
        return value


class HoldOut(BaseModel):
    hold_id: str
    scope: Literal["dispatcher", "task"]
    pause_range: Literal["scheduled_only", "all"] | None = None
    task: str | None = None
    operator: str
    web_user: str | None = None
    reason: str
    created_at: str
    expires_at: str
    released_at: str | None = None
    released_by: str | None = None


class HoldPlacedOut(BaseModel):
    hold: HoldOut
    #: 请求未给 ``expires_at`` 时为真，表示用了默认到期时刻。
    expiry_defaulted: bool


class HoldReleasedOut(BaseModel):
    hold: HoldOut


class HoldsOut(BaseModel):
    observed_at: str
    #: 登记文件是否读得出；为假时 ``dispatcher`` 与 ``tasks`` 为空并不代表没有登记。
    readable: bool
    error: str | None = None
    unreadable_since: str | None = None
    dispatcher: HoldOut | None = None
    tasks: list[HoldOut]
    history_readable: bool
    #: 最近 50 条历史（新 → 旧）。
    history: list[dict[str, Any]]


class RestoreEnabledOut(BaseModel):
    task: str
    physical_name: str
    before: Literal["disabled"]
    #: 执行后立即重查的物理态。
    after: Literal["enabled", "disabled", "missing", "unknown"]
