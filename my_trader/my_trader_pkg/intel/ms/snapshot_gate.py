"""可投域快照血缘闸 (A1-02): 回补/研究截面不得进入日常 ms 产出链."""

from __future__ import annotations

from typing import Any


def snapshot_lineage(metadata: dict[str, Any] | None) -> dict[str, Any]:
    """快照血缘三元组: 顶层优先, 回退 ``metadata["backfill"]``."""
    document = metadata if isinstance(metadata, dict) else {}
    raw_backfill = document.get("backfill")
    backfill = raw_backfill if isinstance(raw_backfill, dict) else {}

    def _pick(key: str) -> Any:
        return document.get(key, backfill.get(key))

    return {
        "run_kind": _pick("run_kind"),
        "execution_blocked": _pick("execution_blocked"),
        "promotion_eligible": _pick("promotion_eligible"),
    }


def snapshot_consumption_block(metadata: dict[str, Any] | None) -> str | None:
    """快照不可被日常批消费的原因; 可消费返回 ``None``.

    ``run_kind=backfill`` / ``execution_blocked=True`` / ``promotion_eligible=False``
    的截面仅供研究; ``gap_recovery`` 显式声明可执行, 不受拦截。metadata 缺失
    (老库/测试直插行) 不阻断。
    """
    lineage = snapshot_lineage(metadata)
    if str(lineage["run_kind"] or "") == "backfill":
        return f"run_kind={lineage['run_kind']}"
    if lineage["execution_blocked"] is True:
        return "execution_blocked=true"
    if lineage["promotion_eligible"] is False:
        return "promotion_eligible=false"
    return None


__all__ = ["snapshot_consumption_block", "snapshot_lineage"]
