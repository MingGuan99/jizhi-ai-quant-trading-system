"""盘前简报的只读、截止时点证据装配。"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import re
import sqlite3
from collections.abc import Mapping
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from my_trader_pkg.common.tz_utils import CN_TZ, parse_iso_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.store import IntelStore, read_only_rows, read_published_intensity_day
from my_trader_pkg.intel.source_registry import SOURCES
from .calendar import CalendarUnavailable, classify_day, previous_sessions
from .contracts import EvidenceBundle, section

logger = logging.getLogger(__name__)


def _stamp(value: Any) -> datetime | None:
    # 仅日期及 naive 不证明当时已可用；parse_iso_cn 的补时区能力在这里不得使用。
    if not isinstance(value, str) or not re.search(
        r"T\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)$", value
    ):
        return None
    return parse_iso_cn(value)


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    # 来源只有 JSON/SQLite 标量；先验证数值语法，不调用未知对象的 __float__。
    if isinstance(value, int) and value.bit_length() > 1024:
        return None
    raw = str(value).strip()
    if re.fullmatch(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?", raw) is None:
        return None
    result = float(raw)
    return result if math.isfinite(result) else None


def _https(value: Any) -> str | None:
    # 只接受明确的 HTTPS DNS/IP 主机；用户信息、IPv6/异常括号与控制字符均拒绝。
    if (
        not isinstance(value, str)
        or re.fullmatch(
            r"https://(?:[A-Za-z0-9-]+\.)+[A-Za-z0-9-]+(?::[0-9]{1,5})?(?:[/?#][^\s]*)?",
            value,
        )
        is None
    ):
        return None
    return value


def _source(
    sid: str,
    label: str,
    day: date,
    status: str = "missing",
    reason: str | None = "missing_source",
    observed: str | None = None,
) -> dict[str, Any]:
    return dict(
        source_id=sid,
        label=label,
        status=status,
        business_date=day.isoformat(),
        coverage_start=None,
        coverage_end=None,
        observed_at=observed,
        reason_code=reason,
    )


def _evidence(
    sid: str,
    record: str,
    day: str,
    observed: str,
    available: str,
    facts: list[tuple[str, Any, str, str]],
    url: str | None = None,
) -> dict[str, Any]:
    identity = json.dumps(
        [sid, record, day, observed, available, facts],
        ensure_ascii=False,
        sort_keys=True,
        allow_nan=False,
    )
    eid = "ev-" + hashlib.sha256(identity.encode()).hexdigest()[:24]
    return dict(
        evidence_id=eid,
        source_id=sid,
        record_id=record,
        business_date=day,
        observed_at=observed,
        available_at=available,
        url=_https(url),
        facts=[
            dict(fact_id=f"{eid}.{key}", label=key, value=value, unit=unit, basis=basis)
            for key, value, unit, basis in facts
        ],
    )


def _events(cfg: Any, bundle: EvidenceBundle) -> None:
    start = datetime.combine(bundle.reference_date, time(15), CN_TZ)
    try:
        rows = [
            dict(row)
            for row in read_only_rows(
                cfg.db_path,
                "SELECT doc_id,source_id,doc_type,title,url,published_at,ingested_at,cluster_id,symbols,authority FROM documents WHERE publish_date BETWEEN ? AND ?",
                (bundle.reference_date.isoformat(), bundle.trading_date.isoformat()),
            )
        ]
    except (sqlite3.Error, OSError):
        bundle.events = section("missing", reason_code="missing_source")
        bundle.sources.append(_source("documents", "隔夜政策与公告", bundle.trading_date))
        return
    candidates = []
    for row in rows:
        sid, kind = row["source_id"], row["doc_type"]
        if (
            sid not in SOURCES
            or kind not in {"policy", "flash", "announcement"}
            or (kind == "announcement" and sid != "cninfo")
        ):
            continue
        published, ingested = _stamp(row["published_at"]), _stamp(row["ingested_at"])
        if (
            published is None
            or ingested is None
            or not start < published <= bundle.cutoff_at
            or not published <= ingested <= bundle.cutoff_at
        ):
            continue
        candidates.append((row, published, ingested))
    candidates.sort(
        key=lambda item: (
            0 if item[0]["source_id"] == "cninfo" else 1,
            -(_number(item[0]["authority"]) or 0),
            -item[1].timestamp(),
            item[0]["doc_id"],
        )
    )
    seen: set[str] = set()
    items: list[dict[str, Any]] = []
    approved = set(getattr(cfg, "preopen_brief_outbound_sources", ()))
    source_ids: set[str] = {"cninfo", "cctv_roll"}
    for row, published, ingested in candidates:
        # 已入库事件簇优先；跨源同标题只做完全相同的保守合并。
        key = row["cluster_id"] or re.sub(r"\s+", "", row["title"])
        if not key or key in seen:
            continue
        seen.add(key)
        sid = row["source_id"]
        source_ids.add(sid)
        ev = _evidence(
            sid,
            row["doc_id"],
            published.date().isoformat(),
            published.isoformat(),
            ingested.isoformat(),
            [("title", row["title"], "文本", "原始标题；快讯尚未独立确认")],
            row["url"],
        )
        bundle.evidence.append(ev)
        eid = ev["evidence_id"]
        items.append(
            dict(
                event_id=row["doc_id"],
                title=row["title"],
                doc_type=row["doc_type"],
                published_at=published.isoformat(),
                source_id=sid,
                evidence_ids=[eid],
            )
        )
        official_cctv = (
            sid == "cctv_roll"
            and ev["url"] is not None
            and (urlsplit(ev["url"]).hostname or "").lower()
            in {"news.cctv.com", "tv.cctv.com", "www.cctv.com"}
        )
        if sid in approved and (sid != "cctv_roll" or official_cctv):
            bundle.inputs["outbound_evidence_ids"].append(eid)
        # 证券字段未经公开行情过滤，不能直接成为风向标。
    bundle.events = section("partial" if items else "missing", items, "incomplete_coverage")
    for sid in sorted(source_ids):
        present = any(item["source_id"] == sid for item in items)
        bundle.sources.append(
            _source(
                sid,
                sid,
                bundle.trading_date,
                "partial" if present else "missing",
                "incomplete_coverage",
            )
        )


def _market_state_root(cfg: Any) -> Path:
    injected = getattr(cfg, "preopen_brief_market_state_dir", None)
    if injected is not None:
        return Path(injected)
    from my_trader_pkg.env_utils import env_str_raw
    from my_trader_pkg.common.runtime_paths import runtime_data_dirs

    configured = env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR", "")
    return Path(configured) if configured else runtime_data_dirs()["lakehouse"]


def _input_observed_at(item: Mapping[str, Any]) -> datetime | None | Unknown:
    declared = item.get("source_observed_at") or item.get("capability_evidence", {}).get(
        "source_observed_at"
    )
    if declared is not None:
        return _stamp(declared)
    # 正式 stock_daily 把观测时间保存在原 manifest，不以发布/文件 mtime 代替。
    reference = item.get("provenance", {}).get("manifest_ref")
    if not isinstance(reference, dict):
        return None
    try:
        raw = Path(reference["path"]).read_bytes()
        if hashlib.sha256(raw).hexdigest() != reference["sha256"]:
            return Unknown("行情来源清单摘要不匹配")
        return _stamp(json.loads(raw).get("source_observed_at"))
    except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
        logger.warning("行情来源清单不可读，类别=%s", type(exc).__name__)
        return Unknown("行情来源清单不可读")


def _optional_rows(
    resolution: Any, pack: Any, name: str, cutoff: datetime
) -> tuple[list[dict[str, Any]], datetime | None]:
    if name not in pack.payload["datasets"] and name not in pack.payload.get("artifacts", {}):
        return [], None
    item = resolution.input_item(name)
    quality = item.get("provenance", {}).get("quality_status", item.get("quality_status"))
    if quality not in {"PASS", "PROVEN", "OK", "HEALTHY", "READY"}:
        return [], None
    observed = _input_observed_at(item)
    if observed is None or is_unknown(observed) or observed > cutoff:
        return [], None
    try:
        return resolution.read_json_rows(name), observed
    except (OSError, ValueError, TypeError, KeyError):
        return [], None


def _stock_quotes(
    resolution: Any, pack: Any, published: datetime, bundle: EvidenceBundle
) -> dict[str, dict[str, Any]]:
    rows, observed = _optional_rows(resolution, pack, "stock_daily", published)
    securities: dict[str, dict[str, Any]] = {}
    if observed is None:
        bundle.sources.append(_source("stock_daily", "授权个股日线", bundle.reference_date))
        return securities
    for row in rows:
        raw_day = str(row.get("date", "")).replace("-", "")
        day = next(
            (day for day in bundle.inputs["sessions"] if day.replace("-", "") == raw_day), None
        )
        if day is None:
            continue
        symbol = row.get("symbol")
        close, previous, amount = (
            _number(row.get("close")),
            _number(row.get("preClose")),
            _number(row.get("amount")),
        )
        if not isinstance(symbol, str):
            continue
        eligible = row.get("suspendFlag") == 0 and previous is not None and previous > 0
        ratio = (
            close / previous - 1
            if eligible and previous is not None and close is not None and close > 0
            else None
        )
        ev = _evidence(
            "stock_daily",
            f"{pack.pack_sha256}:{day}:{symbol}",
            day,
            observed.isoformat(),
            published.isoformat(),
            [
                ("return_ratio", ratio, "比率", "收盘/可比昨收-1"),
                ("amount", amount, "元", "日线成交额"),
            ],
        )
        bundle.evidence.append(ev)
        securities[f"{day}:{symbol}"] = dict(
            security_id=symbol,
            date=day,
            close=close,
            observed_at=observed.isoformat(),
            available_at=published.isoformat(),
            return_ratio=ratio,
            amount=amount,
            board_height=None,
            negative=False,
            eligible=eligible,
            evidence_ids=[ev["evidence_id"]],
        )
    bundle.inputs["securities"] = [
        row
        for row in securities.values()
        if row["date"] == bundle.reference_date.isoformat()
        and row["eligible"]
        and row["return_ratio"] is not None
    ]
    bundle.sources.append(
        _source(
            "stock_daily",
            "授权个股日线",
            bundle.reference_date,
            "partial" if securities else "missing",
            "incomplete_coverage",
            observed.isoformat(),
        )
    )
    return securities


def derive_breadth(
    securities: dict[str, dict[str, Any]], bundle: EvidenceBundle
) -> list[dict[str, Any]]:
    """复用广度权威计算已覆盖证券；永不把局部样本写成全市场。"""
    from types import SimpleNamespace
    from my_trader_pkg.intel.market_breadth import build_breadth_rows

    histories: dict[str, list[Any]] = {}
    for quote in securities.values():
        close = _number(quote.get("close"))
        if close is not None and close > 0:
            histories.setdefault(quote["security_id"], []).append(
                SimpleNamespace(biz_date=quote["date"], close=close, amount=quote["amount"])
            )
    for history in histories.values():
        history.sort(key=lambda row: row.biz_date)
    rows = build_breadth_rows(histories, bundle.reference_date)
    current = [
        quote for quote in securities.values() if quote["date"] == bundle.reference_date.isoformat()
    ]
    if not rows or not current:
        return []
    observed = max(quote["observed_at"] for quote in current)
    available = max(quote["available_at"] for quote in current)
    parent = hashlib.sha256(
        json.dumps(
            sorted(eid for quote in current for eid in quote["evidence_ids"]), allow_nan=False
        ).encode()
    ).hexdigest()
    amounts = [
        row["amount"] for row in rows if _number(row["amount"]) is not None and row["amount"] >= 0
    ]
    ratios = [
        quote["return_ratio"] for quote in current if _number(quote["return_ratio"]) is not None
    ]
    facts = [
        ("covered_count", len(rows), "只", "已覆盖证券；不是全市场覆盖声明"),
        ("comparable_count", len(ratios), "只", "可比昨收且有有效收盘的已覆盖证券"),
        ("up_count", sum(value > 0 for value in ratios), "只", "已覆盖可比样本"),
        ("down_count", sum(value < 0 for value in ratios), "只", "已覆盖可比样本"),
    ]
    if amounts:
        facts.append(
            ("amount", sum(amounts), "元", f"已覆盖{len(amounts)}只证券的有效成交额；不代表全市场")
        )
    high = [row["is_new_high_20"] for row in rows if row["is_new_high_20"] is not None]
    if high:
        facts.append(
            (
                "new_high_20",
                sum(high),
                "只",
                f"仅{len(high)}只证券具有21根实际柱；复用build_breadth_rows",
            )
        )
    ev = _evidence(
        "market_breadth", parent, bundle.reference_date.isoformat(), observed, available, facts
    )
    bundle.evidence.append(ev)
    bundle.sources.append(
        _source(
            "market_breadth",
            "已覆盖证券广度与成交额",
            bundle.reference_date,
            "partial",
            "incomplete_coverage",
            observed,
        )
    )
    metrics = ["covered_stock_amount"] if amounts else []
    metrics.append("covered_stock_breadth")
    return [
        dict(
            metric_key=key,
            evidence_ids=[ev["evidence_id"]],
            fact_refs=[fact["fact_id"] for fact in ev["facts"]],
        )
        for key in metrics
    ]


def read_market_state(cfg: Any, bundle: EvidenceBundle) -> None:
    """只读真实生成时点合格的 D 快照，原样保留影子期注记。"""
    from my_trader_pkg.intel.market_state.store import read_state

    try:
        state = read_state(cfg, bundle.reference_date)
    except (OSError, ValueError, TypeError, AttributeError):
        state = None
    observed = _stamp(state.get("generated_at")) if isinstance(state, dict) else None
    if state is None or observed is None or observed > bundle.cutoff_at:
        bundle.sources.append(
            _source(
                "market_state",
                "前日市场状态",
                bundle.reference_date,
                reason="invalid_time" if state else "missing_source",
            )
        )
        return
    faces = state.get("faces")
    if not isinstance(faces, dict):
        bundle.sources.append(
            _source(
                "market_state", "前日市场状态", bundle.reference_date, reason="incomplete_coverage"
            )
        )
        return
    facts = [
        (str(key), face["stage"], "状态", "市场状态原始截面；" + str(face.get("note") or ""))
        for key, face in faces.items()
        if isinstance(face, dict)
        and face.get("date") == bundle.reference_date.isoformat()
        and face.get("status") == "ok"
        and isinstance(face.get("stage"), str)
    ]
    if not facts:
        bundle.sources.append(
            _source(
                "market_state", "前日市场状态", bundle.reference_date, reason="incomplete_coverage"
            )
        )
        return
    ev = _evidence(
        "market_state",
        bundle.reference_date.isoformat(),
        bundle.reference_date.isoformat(),
        observed.isoformat(),
        observed.isoformat(),
        facts,
    )
    bundle.evidence.append(ev)
    bundle.sources.append(
        _source(
            "market_state",
            "前日市场状态",
            bundle.reference_date,
            "partial",
            "incomplete_coverage",
            observed.isoformat(),
        )
    )
    bundle.market["items"].append(
        dict(
            metric_key="market_state",
            evidence_ids=[ev["evidence_id"]],
            fact_refs=[fact["fact_id"] for fact in ev["facts"]],
        )
    )
    bundle.market.update(status="partial", reason_code="incomplete_coverage")


def _emotion_rows(
    resolution: Any,
    pack: Any,
    published: datetime,
    bundle: EvidenceBundle,
    securities: dict[str, dict[str, Any]],
) -> None:
    rows, observed = _optional_rows(resolution, pack, "limit_pool", published)
    if observed is None:
        return
    accepted = 0
    for row in rows:
        if row.get("record_type") != "event" or str(row.get("date", "")).replace(
            "-", ""
        ) != bundle.reference_date.strftime("%Y%m%d"):
            continue
        symbol = row.get("symbol")
        quote = securities.get(f"{bundle.reference_date.isoformat()}:{symbol}")
        if not quote or not quote["eligible"] or quote["return_ratio"] is None:
            continue
        board = row.get("board_count")
        height = (
            board
            if type(board) is int and board >= 1 and row.get("board_count_status") == "KNOWN"
            else None
        )
        breaks = _number(row.get("break_times"))
        negative = breaks is not None and breaks > 0
        if height is None and not negative:
            continue
        ev = _evidence(
            "limit_pool",
            f"{pack.pack_sha256}:{symbol}",
            bundle.reference_date.isoformat(),
            observed.isoformat(),
            published.isoformat(),
            [
                ("board_height", height, "板", "授权涨停生态权威连板数；未知不推断"),
                ("break_times", breaks, "次", "涨停池内炸板；不冒充全市场炸板"),
            ],
        )
        bundle.evidence.append(ev)
        quote["board_height"], quote["negative"] = height, negative
        quote["evidence_ids"].append(ev["evidence_id"])
        bundle.inputs.setdefault("auction_samples", []).append(
            dict(security_id=symbol, evidence_ids=list(quote["evidence_ids"]))
        )
        accepted += 1
    bundle.sources.append(
        _source(
            "limit_pool",
            "授权涨停生态",
            bundle.reference_date,
            "partial" if accepted else "missing",
            "incomplete_coverage",
            observed.isoformat(),
        )
    )


def _market(cfg: Any, bundle: EvidenceBundle) -> dict[str, dict[str, Any]]:
    from my_trader_pkg.intel.market_data.caller import iter_authorized_publications
    from my_trader_pkg.intel.market_data.pack import MarketInputPack
    from my_trader_pkg.intel.market_data.lane_resolver import resolve_lane_input
    from my_trader_pkg.intel.market_data.errors import MarketInputError

    sid = "index_daily"
    securities: dict[str, dict[str, Any]] = {}
    try:
        for _, receipt, _ in iter_authorized_publications(
            _market_state_root(cfg), business_day=bundle.reference_date, allow_historical=True
        ):
            published = _stamp(receipt.get("timestamp"))
            if (
                published is None
                or published > bundle.cutoff_at
                or "preopen_brief" not in receipt["executable_set"]
            ):
                continue
            digest = receipt.get("new_pack_sha256") or receipt.get("pack_sha256")
            pack = MarketInputPack.read(
                receipt["target_path"], expected_sha256=digest, verify_references=True
            )
            created = _stamp(pack.payload["created_at"])
            if (
                pack.payload["purpose"] != "production"
                or created is None
                or created > published
                or published.astimezone(CN_TZ).date() != bundle.reference_date
            ):
                continue
            # 只读原收盘快照：在原发布时点核有效期，不续期交易授权。
            # 周末/节假日后的报告仍由 reference_date 和 cutoff 双重限界。
            resolution = resolve_lane_input(
                pack,
                "preopen_brief",
                expected_sha256=digest,
                now=published,
                expected_business_day=bundle.reference_date,
                expected_cutoff_id="afterclose",
            )
            item = resolution.input_item(sid)
            observed = _input_observed_at(item)
            if observed is None or is_unknown(observed) or observed > published:
                continue
            rows = resolution.read_json_rows(sid)
            items = []
            for row in rows:
                if str(row.get("date", "")).replace("-", "") != bundle.reference_date.strftime(
                    "%Y%m%d"
                ):
                    continue
                close, previous = _number(row.get("close")), _number(row.get("preClose"))
                if (
                    close is None
                    or close <= 0
                    or previous is None
                    or previous <= 0
                    or row.get("suspendFlag") != 0
                ):
                    continue
                symbol = row.get("symbol")
                if not isinstance(symbol, str):
                    continue
                ev = _evidence(
                    sid,
                    f"{pack.pack_sha256}:{symbol}",
                    bundle.reference_date.isoformat(),
                    observed.isoformat(),
                    published.isoformat(),
                    [
                        ("close", close, "点", "不复权日线收盘"),
                        ("return_ratio", close / previous - 1, "比率", "收盘/可比昨收-1"),
                    ],
                )
                bundle.evidence.append(ev)
                eid = ev["evidence_id"]
                items.append(
                    dict(
                        metric_key="index_close",
                        evidence_ids=[eid],
                        fact_refs=[fact["fact_id"] for fact in ev["facts"]],
                    )
                )
                bundle.inputs["indices"].append(dict(security_id=symbol, evidence_ids=[eid]))
                if "index_daily" in set(getattr(cfg, "preopen_brief_outbound_sources", ())):
                    bundle.inputs["outbound_evidence_ids"].append(eid)
            securities = _stock_quotes(resolution, pack, published, bundle)
            items.extend(derive_breadth(securities, bundle))
            _emotion_rows(resolution, pack, published, bundle, securities)
            if items:
                bundle.market = section("partial", items, "incomplete_coverage")
                bundle.sources.append(
                    _source(
                        sid,
                        "指数日线",
                        bundle.reference_date,
                        "available",
                        None,
                        observed.isoformat(),
                    )
                )
                break
    except (OSError, ValueError, TypeError, KeyError, MarketInputError) as exc:
        logger.warning(
            "盘前行情授权证据不可用（%s）：%s", bundle.reference_date, type(exc).__name__
        )
    if not bundle.market["items"]:
        bundle.sources.append(_source(sid, "指数日线授权包", bundle.reference_date))
    # 广度表没有可用时点或覆盖收据，不能仅靠业务日推定盘前已可用。
    if not any(source["source_id"] == "market_breadth" for source in bundle.sources):
        bundle.sources.append(
            _source(
                "market_breadth",
                "前日全市场广度",
                bundle.reference_date,
                reason="incomplete_coverage",
            )
        )
    return securities


def _themes(cfg: Any, bundle: EvidenceBundle, securities: dict[str, dict[str, Any]]) -> None:
    sid = "theme_intensity"
    valid = 0
    for day in bundle.inputs["sessions"]:
        try:
            rows, lineage_row = read_published_intensity_day(cfg.db_path, day)
            if not rows or lineage_row is None:
                continue
            written = _stamp(lineage_row.get("written_at"))
            if (
                lineage_row.get("run_kind") != "scheduled"
                or lineage_row.get("pit_approximations")
                or written is None
                or written > bundle.cutoff_at
            ):
                continue
            # 每份强度与血缘都必须证明当时已经可得，不能只筛掉晚到的部分行。
            snapshots = [_stamp(row["snapshot_at"]) for row in rows]
            if not rows or any(
                snapshot is None or snapshot > bundle.cutoff_at for snapshot in snapshots
            ):
                continue
            st = IntelStore.open_read_only(cfg.db_path)
            try:
                roster = st.chain_map_snapshot_asof(date.fromisoformat(day))
            finally:
                st.close()
            if roster is None:
                continue
            roster_digest = hashlib.sha256(
                json.dumps(roster, sort_keys=True, ensure_ascii=False, allow_nan=False).encode()
            ).hexdigest()
            names = {
                theme["theme_id"]: theme.get("name", theme["theme_id"])
                for theme in roster["themes"]
            }
            for row in rows:
                tid = row["theme_id"]
                if (
                    tid not in names
                    or row["grade"] not in {"S", "A", "B", "C"}
                    or _number(row["composite"]) is None
                ):
                    continue
                observed = _stamp(row["snapshot_at"])
                if observed is None:
                    continue
                ev = _evidence(
                    sid,
                    f"{day}:{tid}",
                    day,
                    observed.isoformat(),
                    max(observed, written).isoformat(),
                    [
                        (key, _number(row[key]), "评分", "题材强度原始截面")
                        for key in ("heat", "fund_flow", "trend", "purity", "composite")
                    ]
                    + [("roster_sha256", roster_digest, "摘要", "当时可确认的历史成员切片")],
                )
                bundle.evidence.append(ev)
                eid = ev["evidence_id"]
                bundle.inputs["themes"].append(
                    dict(
                        date=day,
                        theme_id=tid,
                        label=names[tid],
                        grade=row["grade"],
                        composite=float(row["composite"]),
                        evidence_ids=[eid],
                    )
                )
                for node in roster["members"].get(tid, []):
                    symbol = node.get("code")
                    # 缺行情保留分母；不从当前成员或外部行情补齐历史。
                    if isinstance(symbol, str):
                        quote = securities.get(f"{day}:{symbol}", {})
                        if not quote:
                            matches = [
                                value
                                for key, value in securities.items()
                                if key.startswith(f"{day}:")
                                and value["security_id"].split(".")[0] == symbol
                            ]
                            quote = matches[0] if len(matches) == 1 else {}
                        if quote:
                            symbol = quote["security_id"]
                        bundle.inputs["members"].append(
                            dict(
                                date=day,
                                theme_id=tid,
                                security_id=symbol,
                                return_ratio=quote.get("return_ratio"),
                                amount=quote.get("amount"),
                                eligible=quote.get("eligible", True),
                                evidence_ids=[eid, *quote.get("evidence_ids", [])],
                            )
                        )
            valid += 1
        except (sqlite3.Error, OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
            logger.warning("盘前题材截面不可用（%s）：%s", day, type(exc).__name__)
            continue
    bundle.sources.append(
        _source(
            sid,
            "题材强度与历史成员",
            bundle.reference_date,
            "partial" if valid else "missing",
            "incomplete_coverage" if valid else "invalid_time",
        )
    )


def _monthly_slot_day(trading_date: date) -> date:
    """mt_core 月批排程为每月 1 日 18:45（`register_intel_scheduled_tasks._MONTHLY_BATCHES`），
    晚于 06:40 截止；T 可见的唯一月窗 = T 之前最近一个 1 日，不再向更早月份回退。"""
    first = trading_date.replace(day=1)
    return first if first < trading_date else (first - timedelta(days=1)).replace(day=1)


def _pool_snapshots(cfg: Any, bundle: EvidenceBundle) -> None:
    """按各池合同映射来源日（pool_contract §7）后消费已发布快照，只归档汇总和可核版本。

    T 日 06:40 截止时 T 日 high_pool（09:25）与 st_core（08:30）尚未产出，读 D 日
    （上一交易日）发布；mt_core 读最近月窗；lt_core 复用 provider 的季度有效期选择。
    来源业务日如实记在 business_date，不改写为 T。
    """
    from my_trader_pkg.intel.pool_universe_provider import load_universe

    day = bundle.trading_date
    previous = bundle.reference_date
    validity = getattr(cfg, "lt_core_validity_days", None)
    for source, label, source_day in (
        ("high_pool", "隔夜利好池", previous),
        ("st_core", "短线池", previous),
        ("mt_core", "中线池", _monthly_slot_day(day)),
        ("lt_core", "长线池", None),
    ):
        source_id = f"pool_{source}"
        if source_day is None:
            if type(validity) is not int:
                # 有效期不可证明即不读，绝不按无期限旧文件补位。
                bundle.sources.append(_source(source_id, label, day))
                continue
            result = load_universe(
                source,
                day,
                as_of=bundle.cutoff_at,
                selection="latest_not_after_as_of",
                validity_days=validity,
                data_dir=cfg.data_dir,
            )
        else:
            result = load_universe(
                source, source_day, as_of=bundle.cutoff_at, selection="as_of", data_dir=cfg.data_dir
            )
        provenance = result.provenance
        published = _stamp(provenance.get("as_of"))
        requested = source_day or day
        if (
            not result.usable
            or (source_day is not None and provenance.get("biz_date") != source_day.isoformat())
            or published is None
            or published > bundle.cutoff_at
        ):
            bundle.sources.append(_source(source_id, label, requested))
            continue
        observed = published.isoformat()
        stamp = date.fromisoformat(provenance["biz_date"])
        bundle.sources.append(_source(source_id, label, stamp, "available", None, observed))
        bundle.evidence.append(
            _evidence(
                source_id,
                provenance["payload_hash"],
                stamp.isoformat(),
                observed,
                observed,
                [
                    ("槽位序号", provenance["snapshot_order"], "序号", label),
                    ("入选数", result.selected_count, "只", label),
                ],
            )
        )


def collect_evidence(cfg: Any, trading_date: date, cutoff_at: datetime) -> EvidenceBundle:
    """读取已授权事实；任一来源失败独立降级，永不迁移/建库/采集。"""
    if (
        cutoff_at.tzinfo is None
        or cutoff_at.utcoffset() is None
        or cutoff_at.astimezone(CN_TZ).date() != trading_date
    ):
        raise ValueError("截止时点必须带时区且属于目标业务日")
    if classify_day(trading_date) != "trading":
        raise CalendarUnavailable("目标日未获交易日历确认")
    sessions = previous_sessions(trading_date, 5)
    if not sessions:
        raise CalendarUnavailable("缺少前收盘交易日")
    inputs: dict[str, Any] = dict(
        sessions=[day.isoformat() for day in sessions],
        themes=[],
        members=[],
        securities=[],
        theme_catalysts={},
        indices=[],
        event_securities=[],
        outbound_evidence_ids=[],
    )
    bundle = EvidenceBundle(
        trading_date,
        sessions[-1],
        cutoff_at,
        [],
        [],
        section("missing", reason_code="missing_source"),
        section("missing", reason_code="missing_source"),
        inputs,
    )
    _events(cfg, bundle)
    securities = _market(cfg, bundle)
    _themes(cfg, bundle, securities)
    read_market_state(cfg, bundle)
    _pool_snapshots(cfg, bundle)
    bundle.sources.append(
        _source(
            "open_turnover_history",
            "近五日开盘同窗成交额",
            bundle.reference_date,
            reason="incomplete_coverage",
        )
    )
    if bundle.events["items"]:
        from .attribution import bind_event_attribution

        bind_event_attribution(cfg.db_path, bundle)
    return bundle
