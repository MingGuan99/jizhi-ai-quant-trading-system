"""st.core / mt.core 页面成员：以匹配的发布快照为准，常驻表只作旁证。

RD-N04：常驻表里的核心行不等于已发布成员。发布缺失或不可用时发布视图为空并标
``MISSING`` 等读池状态，常驻代码另记 ``resident_observation``；有效空发布必须清空发布视图。
只读：不写库、不写文件。
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from typing import Any

from my_trader_pkg.intel.pool_universe_provider import load_universe
from my_trader_pkg.intel.pools_ui_reason import core_entry_reason_fields
from my_trader_pkg.intel.st.ui_projection import project_review_failure

Rows = list[dict[str, Any]]
_FAILED = {"INVALID", "UNREADABLE", "DEGRADED"}
#: mt_core 是月频发布（每月 1 日），有效期按「一个月 + 缓冲」取 45 天：
#: 期内取最新有效发布，过期即如实 MISSING（不把陈旧成员冒充当期）。
_MT_CORE_VALIDITY_DAYS = 45


def _publication_missing(
    source: str,
    rows: Rows,
    meta: dict[str, Any],
    status: str,
    *,
    note: str = "core_publication_missing",
) -> tuple[Rows, dict[str, Any]]:
    """发布证据缺失：mt 清空发布视图；st 仅保留常驻观察行并封死可执行暗示。"""
    meta.update(
        # 常驻表为空时列表本就为空（诚实空态）；库缺失不冒充空态，有常驻行却无
        # 发布时发布视图被清空，也不能冒充「有效空结论」。
        empty=not rows and meta.get("exists") is not False,
        degraded=status != "MISSING",
        read_status=status,
        note=note,
        resident_observation=[row["code"] for row in rows],
        execution_blocked=True,
    )
    if source == "mt_core":
        return [], meta
    meta["member_source"] = "resident_table"
    for row in rows:
        row.update(observe_only=True, research_only=True, execution_blocked=True)
        row["member_source"] = "resident_table"
    return rows, meta


def project_core_rows(
    source: str,
    day: Any,
    cfg: Any,
    cutoff: datetime,
    rows: Rows,
    meta: dict[str, Any],
    member_base: Callable[..., dict[str, Any]],
    observe_only_fields: Callable[[Any], dict[str, Any]],
) -> tuple[Rows, dict[str, Any]]:
    """用 ``load_universe`` 的发布结果替换常驻核心行；库缺失等已有失败态原样保留。"""
    # 2026-12-03 裁决（用户授权）：核心池读取选择必须跟随**发布节奏**。
    # ``as_of`` 只匹配 ``<source>_<当日>.json``，而 ``mt_core`` 是**月频**发布
    # （scheduled_tasks.toml: mt_core monthly day=1）⇒ 每月除 1 日外一律 MISSING，
    # 客户侧看到「中线核心池缺失」；12-01 的有效发布（VALID_EMPTY）被永久忽略。
    # 现与 ``lt_core`` 同口径：取 ≤ as_of 的最新有效发布，并要求显式有效期，
    # 过期即不选（不让陈旧成员冒充当期）。``st_core`` 仍为日频 ``as_of``。
    if source == "mt_core":
        signed = load_universe(
            source,
            day,
            as_of=cutoff,
            selection="latest_not_after_as_of",
            validity_days=_MT_CORE_VALIDITY_DAYS,
            data_dir=cfg.data_dir,
        )
    else:
        signed = load_universe(source, day, as_of=cutoff, selection="as_of", data_dir=cfg.data_dir)
    existing = {row["code"]: row for row in rows}
    status = signed.status.value
    # st_core 的二签来源是核心成员资格的一部分：发布有效但未签署时不得当准入成员。
    unsigned = (
        source == "st_core" and signed.usable and not signed.payload.get("second_sign_source")
    )
    if signed.usable and (source == "mt_core" or signed.payload.get("second_sign_source")):
        suggest = {"suggest_only": True}
        if source == "st_core":
            suggest["shadow"] = signed.payload.get("meta", {}).get("shadow")
        rows = [
            member_base(
                entry["code"],
                {
                    **existing.get(entry["code"], {}),
                    **entry["final"],
                    **({"entered_ts": entry["entered_ts"]} if entry.get("entered_ts") else {}),
                    **(entry.get("reviews", {}).get(source, {}) if source == "st_core" else {}),
                    **core_entry_reason_fields(entry, source),
                    **(
                        {"second_signature": entry.get("reviews", {}).get("st_second_sign")}
                        if source == "st_core"
                        else {}
                    ),
                    **observe_only_fields(True),
                    **suggest,
                },
            )
            for entry in signed.entries
        ]
        meta.update(
            exists=True,
            empty=not rows,
            degraded=False,
            read_status=status,
            source_path=str(signed.path),
            generated_at=signed.payload.get("generated_at"),
            snapshot_id=signed.provenance["snapshot_id"],
        )
        if source == "st_core":
            meta["second_sign_source"] = signed.payload["second_sign_source"]
        return rows, meta
    if source == "st_core" and status in _FAILED:
        rows, meta = project_review_failure(
            signed, rows, meta, cfg, member_base, observe_only_fields, as_of=cutoff
        )
        # 七态读契约：失败投影同样必须声明读状态，不能只留 degraded。
        meta.setdefault("read_status", status)
        return rows, meta
    if status not in {"VALID_NONEMPTY", "VALID_EMPTY"} or unsigned:
        # 非有效发布（STALE/坏文件）或 st_core 未二签：常驻表只作旁证，
        # 不放进核心成员，也不清空常驻观察（mt 仍按发布缺失清空视图）。
        return _publication_missing(
            source,
            rows,
            meta,
            status,
            note="core_publication_unsigned" if unsigned else "core_publication_missing",
        )
    return rows, meta
