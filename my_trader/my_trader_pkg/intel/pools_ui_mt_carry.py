"""中线 mt.scan 周批读面：预期发布键缺失时沿用上一期有效发布（2026-12-18 全链路审计）。

自 ``pools_ui_registry._read_mt_preopen`` 拆出，唯一调用方即该函数。
"""

from __future__ import annotations

import logging
import sqlite3
from datetime import date, datetime, timedelta
from typing import TYPE_CHECKING, Any

from my_trader_pkg.intel.pool_read_contract import PoolReadStatus

if TYPE_CHECKING:
    from my_trader_pkg.intel.config import IntelConfig

logger = logging.getLogger(__name__)


def carry_mt_previous(
    cfg: IntelConfig, pool_day: date, as_of: datetime, missing: dict[str, Any]
) -> tuple[list[Any], dict[str, Any]]:
    """本周预期发布键缺失（漏跑/扣发）时沿用最近一期有效发布，显式标沿用并封执行。

    mt 是周批：单次漏跑会让整周读面空白，把「失败」显示成「空结论」，违背
    ``pool_write_retract_guard``「失败不当空结论」。只接受 active pointer 指向且
    产物可核验的发布；年龄上限复用 ``mt_core_score_max_age_days``（评分陈旧判据同源），
    超限仍如实报缺失。沿用件只供观察，``execution_blocked`` 恒真。
    """
    from my_trader_pkg.intel.mt import publication
    from my_trader_pkg.intel.pools_ui_registry import _published_time, _verify_dated_projection
    from my_trader_pkg.intel.store import IntelStore

    max_age = int(cfg.mt_core_score_max_age_days)
    oldest = pool_day - timedelta(days=max_age)
    published: Any = None
    try:
        with IntelStore.open_read_only(cfg.db_path) as store:
            store._conn.execute("BEGIN")
            for raw_day in publication.list_active_dates(
                store, pool=publication.POOL_MT, before=pool_day - timedelta(days=1), limit=1
            ):
                source_day = date.fromisoformat(raw_day)
                if source_day < oldest:
                    break
                published = publication.read_active(
                    store, pool=publication.POOL_MT, biz_date=source_day
                )
    except (FileNotFoundError, publication.PublicationError, sqlite3.Error, OSError) as exc:
        logger.debug("中线池沿用上一期发布不可读，按缺失呈现: %s", exc)
        return [], missing
    if published is None:
        return [], missing
    published_at = _published_time(published.published_at)
    if published_at is None or published_at > as_of:
        return [], missing
    source_day = date.fromisoformat(published.biz_date)
    meta = {
        **missing,
        "exists": True,
        "payload": published.artifact,
        "source_path": str(published.artifact_path),
        "raw_sha256": published.artifact_sha256,
        "generated_at": published.artifact.get("generated_at"),
    }
    if not _verify_dated_projection(meta, source_day, as_of):
        return [], missing
    reason = (
        f"预期发布 {pool_day.isoformat()} 未产出（周批漏跑或扣发），"
        f"沿用 {source_day.isoformat()} 有效发布"
    )
    meta.update(
        expected_source_biz_date=pool_day.isoformat(),
        snapshot_id=published.run_id,
        snapshot_as_of=published_at.isoformat(),
        source_generation=published.generation,
        degraded=True,
        read_status=PoolReadStatus.DEGRADED.value,
        execution_blocked=True,
        promotion_eligible=False,
        carried_forward=True,
        carry_reason="expected_publication_missing",
        carry_source_date=source_day.isoformat(),
        carried_from=source_day.isoformat(),
        # 与 ms.scan 沿用同口径：沿用本身不得显示为准时。
        sla_state="逾期",
        note="mt_scan_carried_forward",
        degrade_reasons=[reason],
    )
    return published.artifact["entries"], meta


__all__ = ["carry_mt_previous"]
