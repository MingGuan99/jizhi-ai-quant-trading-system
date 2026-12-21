"""封存简报的独立竞价复核；只读取当日已封盘快照，不改写终稿。"""

from __future__ import annotations

import logging
import re
from datetime import date, datetime, time
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, FiniteFloat

from my_trader_pkg.common.num_utils import to_finite_float
from my_trader_pkg.common.tz_utils import CN_TZ, as_cn, parse_iso_cn

if TYPE_CHECKING:
    from my_trader_pkg.intel.config import IntelConfig

    from .contracts import Report

logger = logging.getLogger(__name__)
AuctionResult = Literal["continuation", "divergence", "fading"]
CORE_ROLES = frozenset({"emotion_height", "emotion_promotion"})
THEME_ROLES = frozenset({"theme_leader", "theme_capacity"})
COVERAGE_MIN = 0.8


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class AuctionTrack(_Model):
    reference_id: str
    security_id: str
    roles: list[str]
    theme_ids: list[str]
    status: Literal["pending", "available", "missing", "rejected"] = "pending"
    reason_code: str | None = None
    source_at: AwareDatetime | None = None
    captured_at: AwareDatetime | None = None
    price: FiniteFloat | None = None
    pre_close: FiniteFloat | None = None
    change_ratio: FiniteFloat | None = None
    volume: FiniteFloat | None = None
    amount: FiniteFloat | None = None
    imbalance: FiniteFloat | None = None


class AuctionRule(_Model):
    result: AuctionResult
    condition: str
    action: str
    matched: bool | None = None


class AuctionReview(_Model):
    status: Literal["pending", "insufficient_data", "ready"]
    result: AuctionResult | None = None
    trading_date: date
    target_at: AwareDatetime
    evaluated_at: AwareDatetime
    reason_codes: list[str] = Field(default_factory=list)
    tracks: list[AuctionTrack] = Field(default_factory=list)
    metrics: dict[str, FiniteFloat | int | None] = Field(default_factory=dict)
    rules: list[AuctionRule] = Field(default_factory=list)
    actions: list[str] = Field(default_factory=list)


def _rules() -> list[AuctionRule]:
    coverage = "情绪高标/晋级及已确认主线组均至少一只、各组有效覆盖不低于80%，全部高标及主线龙头有效且每条主线有代表，两组合计至少两只不同有效证券；各组按证券去重，兼角色可重叠，不代表独立样本；"
    return [
        AuctionRule(
            result="continuation",
            condition=coverage
            + "主线正开比例≥60%、情绪正开比例≥50%，两组竞价涨幅均值均≥0%。仅判股票竞价结构，指数另行待核。",
            action="09:30–09:45观察主线承接、高标晋级及成交扩散，复核指数同步表现；竞价判断与日内标签不同口径。",
        ),
        AuctionRule(
            result="divergence",
            condition=coverage + "延续和退潮均不成立，归为分歧；不以缺失行情替代分歧。",
            action="09:30–09:45复核主线龙头与容量的成交及扩散是否分化；竞价判断与日内标签不同口径。",
        ),
        AuctionRule(
            result="fading",
            condition=coverage + "主线及情绪负开比例均≥60%，且两组竞价涨幅均值均≤−2%。",
            action="09:30–09:45观察弱势及成交扩散，复核主线与高标修复事实；竞价判断与日内标签不同口径。",
        ),
    ]


def _snapshot(cfg: IntelConfig, day: date) -> tuple[dict[str, dict[str, Any]], str | None]:
    """读取股票产物，身份必须是完整 sym；不得裸码碰撞到指数。"""
    directory = getattr(cfg, "auction_full_dir", None)
    if directory is None:
        return {}, "auction_snapshot_missing"
    path = Path(directory) / f"{day:%Y%m%d}.parquet"
    try:
        if not path.is_file():
            return {}, "auction_snapshot_missing"
        import pandas as pd

        records = pd.read_parquet(path).to_dict(orient="records")
    except Exception as exc:
        logger.warning("竞价复核快照不可读，业务日=%s，类别=%s", day, type(exc).__name__)
        return {}, "auction_snapshot_unreadable"
    rows: dict[str, dict[str, Any]] = {}
    duplicates: set[str] = set()
    for record in records:
        sid = record.get("sym")
        if not isinstance(sid, str) or re.fullmatch(r"\d{6}\.(SH|SZ|BJ)", sid) is None:
            continue
        if sid in rows:
            duplicates.add(sid)
        rows[sid] = record
    for sid in duplicates:
        rows[sid] = {"rejection": "duplicate_security"}
    return rows, None


def _populate(track: AuctionTrack, row: dict[str, Any], day: date, current: datetime) -> None:
    source = parse_iso_cn(str(row.get("tick_timetag", "")))
    captured = parse_iso_cn(str(row.get("ts", "")))
    price, previous, volume, amount = (
        to_finite_float(row.get(key)) for key in ("last_price", "last_close", "volume", "amount")
    )
    reason = row.get("rejection")
    if reason:
        pass
    elif source is None or captured is None or source.date() != day or captured.date() != day:
        reason = "source_date_mismatch"
    elif source.time() != time(9, 25):
        reason = "not_final_auction_time"
    elif not time(9, 25, 3) <= captured.time() <= time(9, 25, 5) or captured > current:
        reason = "invalid_capture_time"
    elif row.get("auction_status") != "final":
        reason = "auction_not_final"
    elif str(row.get("code")) != track.security_id.split(".")[0]:
        reason = "security_identity_mismatch"
    # 本机QMT的09:25历史原始快照使用3/4，当前官方字段表使用12/13。
    # 两种已证实编码均须与final、同日目标秒、捕获窗及正成交共同成立；
    # 不据状态码补造final；7等未确认编码、17/20停牌及45虚拟仍拒收。
    elif to_finite_float(row.get("stock_status")) not in {3.0, 4.0, 12.0, 13.0}:
        reason = "invalid_security_status"
    elif any(value is None or value <= 0 for value in (price, previous, volume, amount)):
        reason = "no_auction_trade"
    if reason:
        track.status, track.reason_code = "rejected", str(reason)
        return
    track.status = "available"
    track.source_at, track.captured_at = source, captured
    track.price, track.pre_close, track.volume, track.amount = price, previous, volume, amount
    if price is not None and previous is not None:
        track.change_ratio = price / previous - 1.0
    bid, ask = to_finite_float(row.get("bid1_vol")), to_finite_float(row.get("ask1_vol"))
    if bid is not None and ask is not None and bid >= 0 and ask >= 0 and bid + ask > 0:
        track.imbalance = bid / (bid + ask)


def build_auction_review(cfg: IntelConfig, report: Report, current: datetime) -> AuctionReview:
    """从终稿冻结引用构造观察计划或复核，不调用模型、调度或交易接口。"""
    current = as_cn(current)
    day = report.trading_date
    target = datetime.combine(day, time(9, 25), CN_TZ)
    mainlines = {item.theme_id for item in report.sections.themes.items if item.role == "mainline"}
    by_security: dict[str, AuctionTrack] = {}
    for item in report.sections.market_indicators.items:
        roles = set(item.roles)
        themes = set(item.theme_ids) & mainlines
        if item.security_id and (
            "index_style" in roles or roles & CORE_ROLES or (themes and roles & THEME_ROLES)
        ):
            existing = by_security.get(item.security_id)
            if existing is None:
                by_security[item.security_id] = AuctionTrack(
                    reference_id=item.reference_id,
                    security_id=item.security_id,
                    roles=list(item.roles),
                    theme_ids=sorted(themes),
                )
            else:
                existing.roles = sorted(set(existing.roles) | roles)
                existing.theme_ids = sorted(set(existing.theme_ids) | themes)
    tracks = list(by_security.values())
    review = AuctionReview(
        status="pending",
        trading_date=day,
        target_at=target,
        evaluated_at=current,
        tracks=tracks,
        rules=_rules(),
        actions=["09:25后仅复核同日已封盘快照；当前为冻结观察计划。"],
    )
    if current < target:
        return review
    rows, source_error = _snapshot(cfg, day)
    for track in tracks:
        if "index_style" in track.roles:
            track.status, track.reason_code = "missing", "index_auction_unavailable"
        elif track.security_id not in rows:
            track.status, track.reason_code = "missing", source_error or "security_not_covered"
        else:
            _populate(track, rows[track.security_id], day, current)
    groups = {
        "emotion": [t for t in tracks if set(t.roles) & CORE_ROLES],
        "mainline": [t for t in tracks if t.theme_ids and set(t.roles) & THEME_ROLES],
        "index": [t for t in tracks if "index_style" in t.roles],
        "stock": [t for t in tracks if "index_style" not in t.roles],
    }
    changes: dict[str, list[float]] = {}
    for name, group in groups.items():
        values = [
            t.change_ratio for t in group if t.status == "available" and t.change_ratio is not None
        ]
        changes[name] = values
        review.metrics.update(
            {
                name + "_expected": len(group),
                name + "_available": len(values),
                name + "_coverage": len(values) / len(group) if group else 0.0,
                name + "_positive_ratio": sum(v > 0 for v in values) / len(values)
                if values
                else None,
                name + "_negative_ratio": sum(v < 0 for v in values) / len(values)
                if values
                else None,
                name + "_mean_change": sum(values) / len(values) if values else None,
            }
        )
    review.reason_codes = sorted({t.reason_code for t in tracks if t.reason_code})
    if source_error:
        review.reason_codes = sorted(set(review.reason_codes) | {source_error})
    complete = all(
        groups[name] and len(changes[name]) / len(groups[name]) >= COVERAGE_MIN
        for name in ("mainline", "emotion")
    )
    core_available = {
        t.security_id
        for name in ("mainline", "emotion")
        for t in groups[name]
        if t.status == "available"
    }
    review.metrics["core_unique_available"] = len(core_available)
    complete = complete and len(core_available) >= 2
    complete = (
        complete
        and all(
            t.status == "available"
            for t in tracks
            if "emotion_height" in t.roles or (t.theme_ids and "theme_leader" in t.roles)
        )
        and all(
            any(t.status == "available" and theme in t.theme_ids for t in groups["mainline"])
            for theme in mainlines
        )
    )
    if not complete:
        review.status = "insufficient_data"
        review.reason_codes = sorted(set(review.reason_codes) | {"core_coverage_insufficient"})
        review.actions = [
            "关键覆盖不足，保持待核；09:30–09:45复核来源、冻结标的的成交与扩散。竞价判断与日内标签不同口径。"
        ]
        return review
    continuation = all(
        sum(values) >= -1e-12 for values in (changes["mainline"], changes["emotion"])
    ) and (
        sum(v > 0 for v in changes["mainline"]) / len(changes["mainline"]) >= 0.6
        and sum(v > 0 for v in changes["emotion"]) / len(changes["emotion"]) >= 0.5
    )
    fading = all(
        sum(v < 0 for v in values) / len(values) >= 0.6
        and sum(values) / len(values) <= -0.02 + 1e-12
        for values in (changes["mainline"], changes["emotion"])
    )
    review.status = "ready"
    review.result = "continuation" if continuation else "fading" if fading else "divergence"
    for rule in review.rules:
        rule.matched = rule.result == review.result
    review.actions = [rule.action for rule in review.rules if rule.matched]
    return review
