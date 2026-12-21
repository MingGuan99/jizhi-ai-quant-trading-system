"""lt_core / mt_core 共用: 评分陈旧闸与「库写 + 快照文件」同一事务边界.

评分陈旧闸 (股票池审计 20261124 LM-04)
======================================
核心池批取「≤ 业务日的最近一期评分」与评分里的价格做准入。上游评分批停产时,
最近一期可能是几个月前的旧评分 (探针实证 104 天前的评分仍 ``entered=1``)。
评分年龄 = 业务日 − 评分业务日 (自然日), 超过泳道配置的上限即拒绝,
理由码 ``stale_score``; 上限按各泳道核心池再平衡周期设定 (见 ``IntelConfig``
``lt_core_score_max_age_days`` / ``mt_core_score_max_age_days``)。

同一事务边界 (LM-06)
====================
核心池批原先先逐条改库 (各写入口自带 commit), 再写快照文件: 文件写失败时库已改、
文件没有, 两者不一致。现统一为: ``BEGIN IMMEDIATE`` 内先做全部库写 (写入口
``_commit=False``), 再选槽并原子写快照文件, 最后提交:

- 库写或文件写失败 → 事务回滚, 库零改动, 文件未产生;
- 文件已写、提交失败 → 补偿: 删除本轮新写的版本 (原槽有内容则还原原字节),
  库同样零改动; 补偿本身失败抛 ``SnapshotCompensationError`` 供调用方显式降级。
"""

from __future__ import annotations

import datetime as _dt
import logging
from pathlib import Path
from typing import Any, Callable

logger = logging.getLogger("intel.pool_core_commit")

#: 核心池准入拒绝码: 最近一期评分超过泳道年龄上限
STALE_SCORE = "stale_score"


class SnapshotCompensationError(RuntimeError):
    """提交失败后无法撤回本轮已写的快照文件 (库已回滚, 文件可能残留)."""


def score_biz_date(score: dict[str, Any] | None) -> _dt.date | None:
    """评分行的业务日 (``biz_date`` 前 10 位 ISO 日期); 缺失 / 非法 → None."""
    raw = str((score or {}).get("biz_date") or "")[:10]
    try:
        day: _dt.date | None = _dt.date.fromisoformat(raw)
    except ValueError:
        day = None
    return day


def score_is_stale(score: dict[str, Any] | None, biz_date: _dt.date, max_age_days: int) -> bool:
    """评分业务日不可知, 或早于 ``biz_date - max_age_days`` → 陈旧 (fail-closed)."""
    day = score_biz_date(score)
    return day is None or (biz_date - day).days > int(max_age_days)


def retained_core_entry(code: str, source: str, reason: str) -> dict[str, Any]:
    """保留既有成员资格，显式冻结开仓建议，等待新证据后重评."""
    return {
        "code": code,
        "reviews": {source: {"retained": True, "input_error": reason}},
        "final": {
            "admitted": True,
            "needs_review": True,
            "position_cap": "0%",
            "notes": "保留既有核心成员，等待新评分或行情复核",
        },
    }


def _restore(path: Path, previous: bytes | None) -> None:
    from my_trader_pkg.common.atomic_io import atomic_write_file

    if previous is None:
        path.unlink(missing_ok=True)
    else:
        atomic_write_file(path, lambda tmp: tmp.write_bytes(previous))


def commit_with_snapshot(
    st: Any,
    canonical: Path,
    payload: dict[str, Any],
    *,
    source: str,
    conclusion_valid: bool,
    db_writes: Callable[[], None],
) -> tuple[Path, dict[str, Any]]:
    """``db_writes`` (写入口须 ``_commit=False``) 与快照发布在同一事务边界内完成."""
    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.intel.pool_snapshot_immutability import prepare_published_snapshot

    written: tuple[Path, bytes | None] | None = None
    try:
        with st._immediate_tx():
            db_writes()
            path, published = prepare_published_snapshot(
                canonical,
                payload,
                source=source,
                as_of=_dt.datetime.now(tz=_dt.UTC),
                conclusion_valid=conclusion_valid,
            )
            try:
                previous: bytes | None = path.read_bytes()
            except FileNotFoundError:
                previous = None
            atomic_write_json(path, published)
            written = (path, previous)
    except Exception as exc:
        if written is not None:
            try:
                _restore(*written)
            except OSError as restore_error:
                logger.error("%s 提交失败且快照补偿失败: %s", source, restore_error)
                raise SnapshotCompensationError(
                    f"{source} 库已回滚, 但快照 {written[0]} 撤回失败: {restore_error}"
                ) from exc
        raise
    return path, published


__all__ = [
    "STALE_SCORE",
    "SnapshotCompensationError",
    "commit_with_snapshot",
    "retained_core_entry",
    "score_biz_date",
    "score_is_stale",
]
