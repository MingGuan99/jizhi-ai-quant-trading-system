"""股票池逐日成员序列摘要只读路由（AUD-20261218-pool-replay-backtest-audit K-04a）。

单独成模块（pools.py 已近行数阈），路由仍挂在既有 ``pools_router`` 上，与其余
``/api/pools/*`` 只读接口同鉴权；由 ``web_monitor.routers`` 包导入完成注册。
放在股票池路由而非回测路由旁：数据是池自身的逐日成员（K-01 读口），回测向导与
池页「回测此池」按钮都只读它判断可回放区间，不涉及回测任务。
"""

from __future__ import annotations

import asyncio
import re
from datetime import date
from typing import Any

from fastapi import Depends, HTTPException, Query

from web_monitor.auth import User, get_current_user
from web_monitor.routers.pools import _http, pools_router

_POOL_RE = re.compile(r"^[a-z][a-z0-9_]*(\.[a-z0-9_]+)+$")
_DAY_RE = re.compile(r"^\d{4}-?\d{2}-?\d{2}$")


def _day(raw: str, name: str) -> date:
    text = raw.strip()
    parsed: date | None = None
    if _DAY_RE.fullmatch(text):
        try:
            parsed = date.fromisoformat(text)
        except ValueError:
            parsed = None
    if parsed is None:
        raise HTTPException(status_code=400, detail=f"{name} 须为 YYYY-MM-DD 日期")
    return parsed


@pools_router.get("/api/pools/member-series", response_model=dict[str, Any])
async def pools_member_series(
    pool: str = Query(default=""),
    start: str = Query(default=""),
    end: str = Query(default=""),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """股票池逐日成员序列摘要（只读）。

    返回 K-01 读口 ``read_member_series(...).summary()``：可回放区间、每日成员数、来源等级
    与缺口日，另附已登记可回放的池清单供回测向导选池。未登记的池返回 200 且
    ``unsupported_reason`` 有值（界面据此禁用并说明原因）；参数非法返回 400。
    """
    from my_trader_pkg.intel.pool_member_series import (
        MAX_SPAN_DAYS,
        SERIES_POLICIES,
        read_member_series,
    )
    from my_trader_pkg.intel.pools_ui import PoolUiError

    pool_id = pool.strip()
    if not pool_id:
        raise HTTPException(status_code=400, detail="pool 为必填字段")
    if len(pool_id) > 64 or not _POOL_RE.fullmatch(pool_id):
        raise HTTPException(status_code=400, detail="pool 格式非法")
    start_day = _day(start, "start")
    end_day = _day(end, "end")
    if start_day > end_day:
        raise HTTPException(status_code=400, detail="start 不能晚于 end")
    if (end_day - start_day).days > MAX_SPAN_DAYS:
        raise HTTPException(status_code=400, detail=f"区间超过 {MAX_SPAN_DAYS} 个自然日上限")
    try:
        # 逐交易日读池日文件：卸载到线程，不阻塞事件循环。
        series = await asyncio.to_thread(read_member_series, pool_id, start_day, end_day)
    except PoolUiError as exc:
        raise _http(exc) from exc
    return {
        **series.summary(),
        "replayable_pools": [
            {"pool_id": policy.pool_id, "note": policy.note}
            for policy in sorted(SERIES_POLICIES.values(), key=lambda item: item.pool_id)
        ],
    }
