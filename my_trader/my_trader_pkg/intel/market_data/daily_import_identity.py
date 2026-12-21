"""同日导入身份核验：日线引用与业务日、阶段 run_id 的严格一致性检查。

从 daily_inputs 拆出，保持原函数行为与错误文本不变；引用方仍从
daily_inputs 导入，拆分只降低单文件行数。
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ


def _require_same_day_import_identity(
    stage: Mapping[str, Any],
    evidence: Mapping[str, Any],
    business_day: dt.date,
) -> dt.datetime:
    """核同日导入身份，按因报错并回带全部身份字段。

    接受集合与原先的组合判定完全一致：cutoff 等于业务日、观测的 CN 日期等于
    业务日、阶段 run_id 等于 producer_run_id、阶段状态为 IMPORTED，四者全中才
    放行。补录（观测晚于业务日）与旧观测（早于业务日）分别报错，禁止互相顶替。
    """
    source_cutoff = evidence["source_cutoff"]
    observed_raw = evidence["source_observed_at"]
    producer_run_id = evidence["producer_run_id"]
    stage_run_id = stage.get("run_id")
    stage_status = stage.get("status")
    observed = dt.datetime.fromisoformat(observed_raw)
    aware = observed.tzinfo is not None and observed.utcoffset() is not None
    observed_day = observed.astimezone(CN_TZ).date() if aware else None
    detail = (
        f"business_day={business_day.isoformat()}"
        f"; source_cutoff={source_cutoff}"
        f"; source_observed_at={observed_raw}"
        f"; observed_day={observed_day.isoformat() if observed_day else None}"
        f"; stage_run_id={stage_run_id}"
        f"; producer_run_id={producer_run_id}"
        f"; stage_status={stage_status}"
    )
    if observed_day is None:
        raise ValueError(f"日线引用 source_observed_at 必须带时区; {detail}")
    if source_cutoff != business_day.isoformat():
        raise ValueError(f"日线引用不是本业务日数据; {detail}")
    if observed_day != business_day:
        if observed_day < business_day:
            raise ValueError(f"日线引用是业务日之前的旧观测，禁止盖当日戳; {detail}")
        raise ValueError(f"日线引用晚于本业务日，属补录，不能作为当日生产导入身份; {detail}")
    if stage_run_id != producer_run_id:
        raise ValueError(f"run_id 与阶段不一致; {detail}")
    if stage_status != "IMPORTED":
        raise ValueError(f"阶段状态不是 IMPORTED; {detail}")
    return observed


def _require_observation_not_future(
    observed: dt.datetime, *, now: dt.datetime | None = None
) -> None:
    """拒绝未来观测时点；now 缺省取当前 UTC 时钟，便于固定时钟复算。"""
    current = dt.datetime.now(dt.UTC) if now is None else now
    if observed > current:
        raise ValueError(
            f"日线源观测时点在未来; source_observed_at={observed.isoformat()}"
            f"; now={current.isoformat()}"
        )
