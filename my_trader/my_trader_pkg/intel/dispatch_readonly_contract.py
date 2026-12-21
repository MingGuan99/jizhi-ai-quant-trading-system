"""调度只读产物合同：上游「最近一次成功发布」的会话窗口判定。

SCH-N32 自 ``project_dispatch_evidence`` 按职责拆出：只读心跳、宇宙与池发布状态，
不做派发、不写库、不碰执行与资金。
"""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Mapping

from my_trader_pkg.common.next_session import (
    next_trading_day_strict,
    previous_trading_day_strict,
    resolve_business_day,
)
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.source_registry import read_recorded_heartbeat
from my_trader_pkg.intel.store import read_only_rows, read_universe_summary

#: 「最近一次成功发布」只读产物合同（SCH-N32）：生产者 → 回看严格交易日数（含收盘日 D）。
#: 日频上游只认 D（及写侧预生成的次一交易日）；mt_scan 是周批，6 个交易日覆盖
#: 「月首恰逢周五、当日 mt_scan 未发布」时的上周五。窗口由 ``common.next_session`` 推出。
LATEST_SUCCESS_SESSIONS = {"market_data_sync": 1, "universe": 1, "mt_scan": 6}


class ReadonlyContractBlocked(ValueError):
    """上游最近一次运行失败、从无成功发布或发布已出窗口：失败闭合，不放行派发。"""


def _latest_mt_publication(db_path: Path, newest: date) -> date | None:
    from my_trader_pkg.intel.mt import publication

    if not db_path.exists():
        return None
    rows = SimpleNamespace(query_rows=lambda sql, args: read_only_rows(db_path, sql, args))
    days = publication.list_active_dates(rows, pool=publication.POOL_MT, before=newest, limit=1)
    return date.fromisoformat(days[0]) if days else None


def latest_success_product(
    cfg: IntelConfig,
    producer: str,
    now: datetime,
    *,
    trading_day: Callable[[date], bool] | None = None,
    read_heartbeat: Callable[[Path, str], Mapping[str, Any] | None] = read_recorded_heartbeat,
    read_summary: Callable[[Path, date], Mapping[str, Any]] = read_universe_summary,
) -> dict[str, Any]:
    """上游最近一次运行须成功且最近一次成功发布落在会话窗口内，否则抛 ReadonlyContractBlocked。

    ``read_heartbeat`` / ``read_summary`` 由调用方按既有模块属性解析，保持既有
    monkeypatch 面（``project_dispatch_evidence.read_recorded_heartbeat`` 等）不变。
    """
    closed = resolve_business_day(now, trading_day=trading_day)
    if closed is None:
        raise ReadonlyContractBlocked(f"{producer}: 当前时刻不在任何盘后会话窗口内")
    oldest = closed
    for _ in range(LATEST_SUCCESS_SESSIONS[producer] - 1):
        oldest = previous_trading_day_strict(oldest, trading_day=trading_day)
    newest = next_trading_day_strict(closed, trading_day=trading_day)
    heartbeat = read_heartbeat(cfg.data_dir, producer)
    if heartbeat is None:
        raise ReadonlyContractBlocked(f"{producer}: 无任何运行记录")
    if heartbeat.get("ok") is not True or heartbeat.get("degraded") is True:
        raise ReadonlyContractBlocked(f"{producer}: 最近一次运行失败或降级")
    published: date | None = None
    if producer == "mt_scan":
        published = _latest_mt_publication(cfg.db_path, newest)
    elif producer == "market_data_sync":
        receipt = heartbeat.get("market_input")
        if (
            isinstance(receipt, Mapping)
            and receipt.get("status") == "PASS"
            and receipt.get("rc") == 0
        ):
            published = date.fromisoformat(str(receipt.get("business_day")))
    else:
        probe = newest
        while published is None and probe >= oldest:
            summary = read_summary(cfg.db_path, probe)
            if summary.get("available") is True and summary.get("degraded") is False:
                published = probe
            probe = previous_trading_day_strict(probe, trading_day=trading_day)
    if published is None:
        raise ReadonlyContractBlocked(f"{producer}: 无已成功发布")
    if not oldest <= published <= newest:
        raise ReadonlyContractBlocked(
            f"{producer}: 最近成功发布 {published} 不在窗口 [{oldest}, {newest}] 内"
        )
    return {
        "published_day": published.isoformat(),
        "window": [oldest.isoformat(), newest.isoformat()],
        "heartbeat_ts": heartbeat.get("ts"),
    }
