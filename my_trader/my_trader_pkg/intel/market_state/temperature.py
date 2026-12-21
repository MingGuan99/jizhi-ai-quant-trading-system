"""市场状态只读动量指标：复用已授权日线和 M4 的 20 日计算口径。"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import math
import re
from collections import defaultdict
from collections.abc import Callable, Mapping
from contextlib import suppress
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_file
from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.intel.market_data import MarketInputError, resolve_lane_input
from my_trader_pkg.intel.market_data.caller import iter_authorized_publications
from my_trader_pkg.intel.market_data.provider import validate_production_input_source
from my_trader_pkg.intel.market_data_sync import INDEX_DAILY_NAMES
from my_trader_pkg.intel.market_state.board import board_readings
from my_trader_pkg.intel.market_state.layers import stock_temp_z
from my_trader_pkg.intel.market_state.stock import read_day_features
from my_trader_pkg.intel.market_state.stock_window import (
    history_rows,
    open_stock_history,
    same_signed_observations,
)
from my_trader_pkg.market.data_quality import QualityRunStore

logger = logging.getLogger("intel.market_state.temperature")

_WINDOW = 250
_REFERENCE_NAME = re.compile(r"momentum-\d{8}-[0-9a-f]{16}\.json")
_SECURITY_ID = re.compile(r"[0-9]{6}\.(SH|SZ)")
_METRIC_VERSION = "momentum_20d_z_v1"
FORMAL_MOMENTUM_CUTOFF = dt.time(16, 45, tzinfo=CN_TZ)
_MIN_HISTORY_SAMPLES = 60
_RETURN_PERIOD = 20
_MIN_WINDOW_BARS = _RETURN_PERIOD + _MIN_HISTORY_SAMPLES + 1


def load_temperature_market_input(
    biz_date: dt.date,
    cutoff: dt.datetime,
    *,
    required_pack_sha256: str | None = None,
    published_after: dt.datetime | None = None,
    accept_publication: Callable[[Mapping[str, Any]], Mapping[str, Any] | None] | None = None,
    excluded_pack_sha256: frozenset[str] = frozenset(),
    load_stock_history: bool = True,
) -> dict[str, Any]:
    """读取已授权生产包，显式研究调用可约束固定包和授权时间下界。"""
    state = Path(env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR").strip())
    if not state.is_absolute() or state.resolve() != state:
        raise MarketInputError("缺少可信的行情发布状态目录")
    for _, publication, receipt_sha in iter_authorized_publications(state, business_day=biz_date):
        published = dt.datetime.fromisoformat(publication["timestamp"])
        if published.tzinfo is None or published.astimezone(CN_TZ).date() != biz_date:
            raise MarketInputError("行情发布收据时点与业务日不符")
        pack_sha256 = publication.get("new_pack_sha256") or publication["pack_sha256"]
        if (
            published <= cutoff
            and (published_after is None or published > published_after)
            and (required_pack_sha256 is None or pack_sha256 == required_pack_sha256)
            and pack_sha256 not in excluded_pack_sha256
            and "thermometer" in publication["executable_set"]
        ):
            producer = accept_publication(publication) if accept_publication else None
            if accept_publication is not None and producer is None:
                continue
            publication_receipt_sha256 = receipt_sha
            break
    else:
        if required_pack_sha256 is not None:
            raise MarketInputError("未找到指定业务日与时段内获授权的固定行情包")
        raise MarketInputError("业务截点前无已授权盘后行情包")
    resolution = resolve_lane_input(
        publication["target_path"],
        "thermometer",
        expected_sha256=pack_sha256,
        expected_business_day=biz_date,
        expected_cutoff_id="afterclose",
        now=cutoff,
    )
    pack = resolution.pack
    payload = pack.payload
    if payload["purpose"] != "production":
        raise MarketInputError("正式快照只采用生产行情包")
    if any(dt.datetime.fromisoformat(payload[key]) > published for key in ("created_at", "as_of")):
        raise MarketInputError("行情包生成或观测时点晚于授权发布")
    pack.validate_quality_for_batch(
        "thermometer",
        quality_store=QualityRunStore(state / "market-input-quality"),
        verify_references=True,
        daily_snapshot_cadence=True,
        now=published,  # 质量截面与原授权同日，包有效期仍按调用时点复核。
    )
    datasets = payload["datasets"]
    if "index_daily" in datasets:
        validate_production_input_source(datasets["index_daily"], dataset=True)
    names = {}
    if "instrument_detail" in datasets and "st_scan" in publication["executable_set"]:
        names = _read_stock_names(resolution, state, published)
    scope = payload["expected_scope"]["symbols"]
    if not isinstance(scope, list) or not all(
        isinstance(symbol, str) and _SECURITY_ID.fullmatch(symbol) for symbol in scope
    ):
        raise MarketInputError("行情包缺少有效沪深可投域")
    sources = {
        name: {
            "provider_id": item["provider_id"],
            "producer_run_id": item["producer_run_id"],
            "quality_receipt_id": item["quality_receipt_id"],
            "manifest_sha256": item["manifest_hash"],
            "data_sha256": datasets[name]["reference"]["sha256"],
        }
        for name, item in resolution.evidence["inputs"].items()
        if name in {"stock_daily", "index_daily", "calendar"} and name in datasets
    }
    calendar = resolution.read_json_rows("calendar")
    history = {"status": "unavailable", "reason": "no_pinned_stock_snapshot"}
    stock_history_frames: dict[str, Any] = {}
    stock_history_overlap_start = None
    if load_stock_history and datasets["stock_daily"].get("capability_evidence", {}).get(
        "daily_snapshot_ref"
    ):
        try:
            stock_history_frames, stock_history_overlap_start, history = open_stock_history(
                payload,
                biz_date,
                published,
                state,
                _calendar_windows(calendar, biz_date),
                _WINDOW,
            )
        except Exception as exc:
            logger.warning("个股长窗复验失败，保留已签短窗: %s", exc)
            history = {"status": "rejected", "reason": "pinned_snapshot_unverified"}
    return {
        "source": {
            "pack_id": payload["pack_id"],
            "pack_sha256": resolution.pack_sha256,
            "pack_as_of": payload["as_of"],
            "published_at": publication["timestamp"],
            "datasets": sources,
            "stock_history": history,
            "publication_receipt_sha256": publication_receipt_sha256,
            **({"producer": dict(producer)} if producer is not None else {}),
        },
        "stocks": resolution.read_json_rows("stock_daily"),
        "indexes": resolution.read_json_rows("index_daily") if "index_daily" in datasets else [],
        "calendar": calendar,
        "stock_scope": scope,
        "stock_names": names,
        "stock_history_frames": stock_history_frames,
        "stock_history_overlap_start": stock_history_overlap_start,
    }


def _read_stock_names(resolution: Any, state: Path, cutoff: dt.datetime) -> dict[str, str]:
    """使用同包、以独立质量闸验证过的证券元信息补充简称。"""
    rows: list[dict[str, Any]] = []
    try:
        resolution.pack.validate_quality_for_batch(
            "st_scan",
            quality_store=QualityRunStore(state / "market-input-quality"),
            verify_references=True,
            daily_snapshot_cadence=True,
            now=cutoff,
        )
        rows = resolution.read_json_rows("instrument_detail")
    except MarketInputError as exc:
        logger.warning("证券元信息未通过质量校验，仅省略简称: %s", exc)
    return {
        row["symbol"]: row["name"]
        for row in rows
        if isinstance(row.get("symbol"), str) and isinstance(row.get("name"), str)
    }


def _group(rows: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        grouped[str(row.get("symbol"))].append(row)
    return grouped


def _calendar_windows(rows: list[dict[str, Any]], day: dt.date) -> dict[str, list[dt.date]]:
    windows: dict[str, list[dt.date]] = {"SH": [], "SZ": []}
    for row in rows:
        if row["is_open"] is True and row["market"] in windows:
            value = dt.date.fromisoformat(row["date"])
            if value <= day:
                windows[row["market"]].append(value)
    for exchange, days in windows.items():
        if not days or days[-1] != day or days != sorted(set(days)):
            raise MarketInputError(f"{exchange} 当日官方日历缺失、重复或错序")
    return windows


def _bar_date(row: Mapping[str, Any]) -> dt.date:
    day = dt.date.fromisoformat(row["date"])
    stamp = row["time"]
    if not isinstance(stamp, (int, float)) or isinstance(stamp, bool):
        raise ValueError("日柱缺少有效毫秒时间戳")
    if dt.datetime.fromtimestamp(stamp / 1000, CN_TZ).date() != day:
        raise ValueError("日柱日期与时间戳不符")
    return day


def _trading_bars(
    rows: list[dict[str, Any]],
    sessions: list[dt.date],
) -> tuple[dict[dt.date, dict[str, Any]], str | None]:
    accepted: dict[dt.date, dict[str, Any]] = {}
    seen: set[dt.date] = set()
    trading_days = set(sessions)
    for row in rows:
        try:
            day = _bar_date(row)
        except (KeyError, TypeError, ValueError, OverflowError, OSError):
            return accepted, "invalid_bar_date"
        if day > sessions[-1]:
            return accepted, "future_bar"
        if day not in trading_days or day in seen:
            return accepted, "duplicate_or_off_calendar_bar"
        seen.add(day)
        close, volume, suspended = row.get("close"), row.get("volume"), row.get("suspendFlag")
        if suspended not in (-1, 0, 1):
            return accepted, "invalid_suspend_flag"
        if suspended != 0 or volume == 0:
            continue
        if not isinstance(close, (int, float)) or not math.isfinite(close) or close <= 0:
            return accepted, "invalid_close"
        if not isinstance(volume, (int, float)) or not math.isfinite(volume) or volume < 0:
            return accepted, "invalid_volume"
        accepted[day] = row
    return accepted, None


def _read_security(
    symbol: str,
    kind: str,
    bars: dict[dt.date, dict[str, Any]],
    reason: str | None,
    sessions: list[dt.date],
    name: str | None,
) -> dict[str, Any]:
    last = max(bars, default=None)
    result = {
        "kind": kind,
        "qualified_id": symbol,
        "name": name,
        "metric_version": _METRIC_VERSION,
        "metric_unit": "z",
        "last_bar_date": last.isoformat() if last else None,
        "status": "insufficient",
        "z": None,
        "ret20": None,
        "n": 0,
        "bars_n": 0,
        "has_target_bar": last == sessions[-1] and reason is None,
    }
    if reason:
        return {**result, "reason": reason}
    if last != sessions[-1]:
        return {**result, "reason": "missing_target_bar"}
    dates = sorted(bars)[-_WINDOW:]
    expected = [day for day in sessions[-_WINDOW:] if day >= dates[0]]
    if dates != expected:
        if kind == "index":
            return {**result, "bars_n": len(dates), "reason": "missing_trading_bar"}
        suffix = []
        for day in reversed(expected):
            if day not in bars:
                break
            suffix.append(day)
        dates = list(reversed(suffix))
        result["history_truncated_by_gap"] = True
        if len(dates) < _MIN_WINDOW_BARS:
            return {
                **result,
                "bars_n": len(dates),
                "n": max(0, len(dates) - _RETURN_PERIOD - 1),
                "reason": "missing_trading_bar",
            }
    result["bars_n"] = len(dates)
    sample_n = max(0, len(dates) - _RETURN_PERIOD - 1)
    result["n"] = sample_n
    stats = stock_temp_z([bars[day]["close"] for day in dates], window=_WINDOW)
    if stats["status"] == "ok":
        return {**result, **stats, "reason": None}
    reason = "sample_below_minimum" if sample_n < _MIN_HISTORY_SAMPLES else "zero_variance"
    return {**result, "reason": reason}


def publish_momentum_readings(
    cfg: Any,
    biz_date: dt.date,
    market: Mapping[str, Any],
    cutoff: dt.datetime,
    *,
    clock: Callable[[], dt.datetime] = now_cn,
    available_at: dt.datetime | None = None,
    dimensions: frozenset[str] | None = None,
) -> dict[str, Any]:
    windows = _calendar_windows(market["calendar"], biz_date)
    stock_rows = _group(market["stocks"])
    index_rows = _group(market["indexes"])
    use_stocks = dimensions is None or "stock" in dimensions
    board_ids = (
        None
        if dimensions is None
        else {
            dimension.split(":", 1)[1] for dimension in dimensions if dimension.startswith("board:")
        }
    )
    features = (read_day_features(cfg, biz_date) or {}).get("rows") or {} if use_stocks else {}
    stock_names = market.get("stock_names") or {}
    history = market.get("stock_history_frames") or {}
    overlap_start = market.get("stock_history_overlap_start")
    metadata = {
        "source_date": biz_date.isoformat(),
        "source": market["source"],
        "cutoff": cutoff.isoformat(),
        "metric_version": _METRIC_VERSION,
    }
    stocks = {}
    stock_bars = {}
    stock_scope = market["stock_scope"] if use_stocks or board_ids else ()
    for symbol in sorted(set(stock_scope)):
        sessions = windows[symbol[-2:]]
        short_rows = stock_rows.get(symbol, [])
        bars, reason = _trading_bars(short_rows, sessions)
        stock_bars[symbol] = bars if reason is None else {}
        if not use_stocks:
            continue
        provenance = "signed_stock_daily"
        if (long_frame := history.get(symbol)) is not None and overlap_start and reason is None:
            projected = history_rows(long_frame)
            long_bars, issue = _trading_bars(projected, sessions)
            if issue:
                reason = issue
            elif not same_signed_observations(short_rows, projected, overlap_start):
                reason = "history_overlap_mismatch"
            else:
                bars = long_bars
                provenance = "authorized_iceberg_snapshot"
        stocks[symbol] = {
            **_read_security(symbol, "stock", bars, reason, sessions, stock_names.get(symbol)),
            "history_source": provenance,
            "signed_target_bar": biz_date in stock_bars[symbol],
            "features": features.get(symbol[:6]),
        }
    boards = board_readings(stock_bars, stock_names, windows, metadata, selected=board_ids)
    indexes = {
        symbol: {
            **_read_security(
                symbol,
                "index",
                *_trading_bars(index_rows.get(symbol, []), windows[symbol[-2:]]),
                windows[symbol[-2:]],
                name,
            ),
            "source_date": metadata["source_date"],
        }
        for symbol, name in INDEX_DAILY_NAMES.items()
        if dimensions is None or f"index:{symbol}" in dimensions
    }
    raw = json.dumps(
        {**metadata, "stock": stocks, "index": indexes, "board": boards},
        ensure_ascii=False,
        sort_keys=True,
        allow_nan=False,
    ).encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    filename = f"momentum-{biz_date:%Y%m%d}-{digest[:16]}.json"
    path = Path(cfg.market_state_dir) / "layers" / filename
    # 同摘要的并发发布复用既有原件，下方复核实际字节。
    with suppress(FileExistsError):
        atomic_write_file(path, lambda temp: temp.write_bytes(raw), durable=True, overwrite=False)
    if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
        raise MarketInputError("动量明细原件摘要不符")
    # 首次可读时间属于发布回执，计算原件的字节在盖戳之前已经持久化且复核。
    published_at = (available_at or clock()).isoformat()
    index_count = sum(row["status"] == "ok" for row in indexes.values())
    stock_count = sum(row["status"] == "ok" for row in stocks.values())
    return {
        **metadata,
        "available_at": published_at,
        "status": "ok" if stock_count + index_count else "insufficient",
        "index": {
            "status": "ok" if index_count else "insufficient",
            "expected_n": len(indexes),
            "valid_n": index_count,
            "readings": [{**row, "available_at": published_at} for row in indexes.values()],
        },
        "stock": {
            "status": "ok" if stock_count else "insufficient",
            "expected_n": len(stocks),
            "target_bar_n": sum(biz_date in bars for bars in stock_bars.values()),
            "min_contiguous_bars": _MIN_WINDOW_BARS,
            "requested_bars": _WINDOW,
            "history_eligible_n": sum(
                row["bars_n"] >= _MIN_WINDOW_BARS and row["reason"] in (None, "zero_variance")
                for row in stocks.values()
            ),
            "valid_n": stock_count,
            "feature_only_n": sum(
                bool(row["features"]) and row["status"] != "ok" for row in stocks.values()
            ),
        },
        "boards": {key: {**row, "available_at": published_at} for key, row in boards.items()},
        "detail": {"filename": filename, "sha256": digest},
    }


def read_momentum_payload(state_dir: Path, snapshot: Mapping[str, Any]) -> dict[str, Any] | None:
    """复核日快照和明细原件的摘要、来源、截点及业务日绑定。"""
    layers = snapshot.get("layers")
    if layers is None:
        return None
    if not isinstance(layers, Mapping):
        raise MarketInputError("市场状态分层结构非法")
    summary = layers.get("momentum", {})
    if not isinstance(summary, Mapping):
        raise MarketInputError("动量摘要结构非法")
    reference = summary.get("detail")
    if reference is None and summary.get("status") != "ok":
        if any(key in summary for key in ("stock", "index", "boards")):
            raise MarketInputError("无封存明细不得宣告动量维度")
        return None
    if not isinstance(reference, Mapping):
        raise MarketInputError("动量明细引用缺失或非法")
    filename = reference.get("filename")
    if not isinstance(filename, str) or not _REFERENCE_NAME.fullmatch(filename):
        raise MarketInputError("动量明细引用非法")
    raw = (state_dir / "layers" / filename).read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    if digest != reference.get("sha256"):
        raise MarketInputError("动量明细原件摘要不符")
    payload = json.loads(raw)
    source_date = snapshot.get("date")
    if (
        not isinstance(payload, dict)
        or not isinstance(source_date, str)
        or payload.get("source_date") != source_date
        or summary.get("source_date") != source_date
        or filename != f"momentum-{source_date.replace('-', '')}-{digest[:16]}.json"
    ):
        raise MarketInputError("动量明细原件业务日不符")
    if any(payload.get(key) != summary.get(key) for key in ("source", "cutoff", "metric_version")):
        raise MarketInputError("动量明细原件来源、截点或版本绑定不符")
    if not isinstance(payload.get("source"), dict) or not all(
        isinstance(payload.get(kind), dict) for kind in ("stock", "index", "board")
    ):
        raise MarketInputError("动量明细原件内容缺失")
    available_at = summary.get("available_at")
    if (
        not isinstance(available_at, str)
        or not isinstance(payload.get("cutoff"), str)
        or payload.get("available_at", available_at) != available_at
    ):
        raise MarketInputError("动量明细原件可得时间绑定不符")
    available = dt.datetime.fromisoformat(available_at)
    cutoff = dt.datetime.fromisoformat(payload["cutoff"])
    if available.utcoffset() is None or cutoff.utcoffset() is None or available < cutoff:
        raise MarketInputError("动量明细原件可得时间早于截点或缺时区")
    if snapshot.get("momentum_input_cutoff", summary["cutoff"]) != summary["cutoff"]:
        raise MarketInputError("动量明细原件与正式快照截点不符")
    index_summary = summary.get("index")
    if not isinstance(index_summary, Mapping) or not isinstance(
        index_summary.get("readings"), list
    ):
        raise MarketInputError("动量指数摘要结构非法")
    expected_indexes = {
        key: {**row, "available_at": available_at} for key, row in payload["index"].items()
    }
    expected_boards = {
        key: {**row, "available_at": available_at} for key, row in payload["board"].items()
    }
    if (
        len(index_summary["readings"]) != len(expected_indexes)
        or {row["qualified_id"]: row for row in index_summary["readings"]} != expected_indexes
        or summary.get("boards") != expected_boards
    ):
        raise MarketInputError("动量摘要与封存指数或板块读数不符")
    indexes = payload["index"]
    stocks = payload["stock"]
    index_count = sum(row["status"] == "ok" for row in indexes.values())
    stock_count = sum(row["status"] == "ok" for row in stocks.values())
    expected_stock = {
        "status": "ok" if stock_count else "insufficient",
        "expected_n": len(stocks),
        "target_bar_n": sum(bool(row["signed_target_bar"]) for row in stocks.values()),
        "min_contiguous_bars": _MIN_WINDOW_BARS,
        "requested_bars": _WINDOW,
        "history_eligible_n": sum(
            row["bars_n"] >= _MIN_WINDOW_BARS and row["reason"] in (None, "zero_variance")
            for row in stocks.values()
        ),
        "valid_n": stock_count,
        "feature_only_n": sum(
            bool(row["features"]) and row["status"] != "ok" for row in stocks.values()
        ),
    }
    if (
        summary.get("stock") != expected_stock
        or index_summary.get("valid_n") != index_count
        or index_summary.get("expected_n") != len(indexes)
        or index_summary.get("status") != ("ok" if index_count else "insufficient")
        or summary.get("status") != ("ok" if stock_count + index_count else "insufficient")
    ):
        raise MarketInputError("动量覆盖摘要与封存明细不符")
    return {**payload, "available_at": available_at}


def verified_momentum_summary(
    state_dir: Path, snapshot: Mapping[str, Any]
) -> dict[str, Any] | None:
    """保留明确的缺数结论。已宣告的明细损坏时，隐去未经核验的数值。"""
    layers = snapshot.get("layers")
    if "layers" not in snapshot or (isinstance(layers, Mapping) and "momentum" not in layers):
        return None
    summary = layers.get("momentum") if isinstance(layers, Mapping) else None
    try:
        if not isinstance(layers, Mapping):
            raise MarketInputError("市场状态层结构非法")
        if not isinstance(summary, dict):
            raise MarketInputError("动量摘要结构非法")
        read_momentum_payload(state_dir, snapshot)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return {
            "status": "unreadable",
            "source_date": snapshot["date"],
            "available_at": None,
            "cutoff": summary.get("cutoff") if isinstance(summary, dict) else None,
            "reason": "sealed_detail_invalid",
            "detail_reason": str(exc),
        }
    return summary


def read_momentum_detail(
    state_dir: Path,
    snapshot: Mapping[str, Any],
    kind: str,
    qualified_id: str,
) -> dict[str, Any] | None:
    payload = read_momentum_payload(state_dir, snapshot)
    if payload is None:
        return None
    reading = payload.get(kind, {}).get(qualified_id)
    if reading is None:
        return None
    if (
        not isinstance(reading, dict)
        or reading.get("kind") != kind
        or reading.get("qualified_id") != qualified_id
    ):
        raise MarketInputError("动量明细原件证券身份不符")
    return {
        **reading,
        **{key: payload[key] for key in ("source", "source_date", "available_at", "cutoff")},
    }
