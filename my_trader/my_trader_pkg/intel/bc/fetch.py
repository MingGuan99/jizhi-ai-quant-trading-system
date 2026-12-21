"""bc 泳道取数原语（分片取帧、指数交易日历、基率封存补件）。

职责:
- ``fetch_1d_frames``: xtquant 1d 分片批量取，返回有效帧及分片覆盖证据；
- ``build_index_calendar``: 上证指数 1d 双候选诚实探测 → ``(交易日升序, 指数收盘价)``。
- ``load_break_counts``: 基率研究只读校验同日封存涨停池的盘口观测。

**不是跨泳道权威** —— 涨停 / 跌停 / 炸板 / 连板判定权威仍在 ``intel.board_series_common``
（本模块不含任何判定逻辑）；复权口径由调用方给（``dividend_type``），缺日不填补。
``INDEX_CANDIDATES`` 也只是 bc lane 取数面口径，非全仓指数代码权威源。

口径（2026-09-13 由 ``baserate`` / ``baserate_stage`` 两份同语义的 ``_fetch`` 与
``_build_calendar`` 收敛，行为逐字节等价）:
- 分片 ``_BATCH``；``fill_data=False``（禁向后填充：缺日即缺行，不伪造）；
- 单批异常留痕，保留其余分片；成功空响应、部分覆盖和读取故障可区分；
- 指数双候选依次探测，收盘价和交易日均有效才接受该候选；
  皆不可用 → ``RuntimeError``（与既有实现同语义，绝不返回空日历冒充成功）。

``logger`` 可注入（默认本模块 logger）: 搬运前两份实现的 logger 名不同
（``baserate_stage`` 以及已迁 ``examples/research/`` 的 P0 工具 ``baserate.py``），注入以保持既有日志留痕不变。
"""

from __future__ import annotations

import datetime as dt
import logging
import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import numpy as np
import pandas as pd

from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
from my_trader_pkg.intel.bc.baserate_stage_stats import _as_date
from my_trader_pkg.market.xtdata_bar_dates import daily_trade_date_keys

__all__ = [
    "DailyFrames",
    "INDEX_CANDIDATES",
    "build_index_calendar",
    "fetch_1d_frames",
    "load_break_counts",
]

_logger = logging.getLogger("intel.bc.fetch")

#: 指数候选（双候选诚实探测；bc lane 取数面口径，非跨泳道权威）
INDEX_CANDIDATES: tuple[str, ...] = ("1.000001", "000001.SH")

_BATCH = 500  # 分片大小（全市场批量取数的单批标的数）
_PROGRESS_EVERY = 4  # 进度留痕间隔（按「片」计；跳过首片）
_INDEX_MIN_DAYS = 2  # 指数帧最小长度（不足视为该候选不可用）
_INDEX_FIELDS = ("close",)

#: 进度回调: ``progress(done, total)``（已取标的数, 标的总数）
ProgressFn = Callable[[int, int], None]
ShardFault = Literal["request_failed", "invalid_response", "invalid_frame"]


@dataclass(frozen=True)
class DailyShard:
    """按原请求切片记录标的覆盖，故障码可供聚合和日志使用。"""

    requested: int
    missing_symbols: tuple[str, ...]
    fault_codes: tuple[ShardFault, ...]


@dataclass(frozen=True)
class DailyFrames:
    frames: dict[str, pd.DataFrame]
    shards: tuple[DailyShard, ...]

    @property
    def requested(self) -> int:
        return sum(shard.requested for shard in self.shards)

    @property
    def status(self) -> Literal["complete", "partial", "empty", "failed"]:
        if self.frames:
            return "partial" if any(shard.missing_symbols for shard in self.shards) else "complete"
        return "failed" if any(shard.fault_codes for shard in self.shards) else "empty"


def _panel_days(frame: pd.DataFrame, symbol: str) -> list[str]:
    days = daily_trade_date_keys(frame, context=f"冰川基率日线 {symbol}")
    if len(days) != len(set(days)):
        raise ValueError(f"{symbol} 日线存在重复交易日")
    return days


def _validate_requested_fields(frame: pd.DataFrame, fields: Sequence[str]) -> None:
    """先在分片内验证消费方所需列，合法缺失单元格留给各统计口径。"""
    for field in fields:
        if field not in frame.columns:
            raise ValueError(f"日线缺少请求列 {field}")
        series = frame[field]
        if field != "time" and not pd.api.types.is_numeric_dtype(series):
            np.asarray(series.to_numpy(), dtype="float64")


def _normalize_shard(
    response: Mapping[str, Any],
    symbols: Sequence[str],
    fields: Sequence[str],
    out: dict[str, pd.DataFrame],
    log: logging.Logger,
) -> DailyShard:
    missing: list[str] = []
    invalid = False
    for symbol in symbols:
        frame = response.get(symbol)
        if frame is not None:
            try:
                if not isinstance(frame, pd.DataFrame) or not frame.columns.is_unique:
                    raise ValueError("日线响应形状非法")
                if len(frame):
                    days = _panel_days(frame, symbol)
                    _validate_requested_fields(frame, fields)
                    normalized = frame.set_axis(days)
                    if fields and "time" not in fields:
                        normalized = normalized.drop(columns="time")
                    out[symbol] = normalized
                    continue
            except (OverflowError, TypeError, ValueError) as exc:
                invalid = True
                log.warning("忽略非法日线帧 %s: %s", symbol, exc)
        missing.append(symbol)
    return DailyShard(len(symbols), tuple(missing), ("invalid_frame",) if invalid else ())


def fetch_1d_frames(
    xtdata: Any,
    syms: list[str],
    start_ymd: str,
    end_ymd: str,
    *,
    fields: Sequence[str],
    dividend_type: str,
    batch: int = _BATCH,
    progress: ProgressFn | None = None,
    logger: logging.Logger | None = None,
    diag: dict[str, int] | None = None,
) -> DailyFrames:
    """分片批量读取未填充日线，返回已观测帧、缺失标的及分片故障码。

    ``progress`` 每取满 ``batch * _PROGRESS_EVERY`` 个标的回调一次（跳过首片；被异常
    跳过的批次不回调，与既有实现同节奏），供调用方按自己的 logger 名记进度。
    """
    log = logger if logger is not None else _logger
    out: dict[str, pd.DataFrame] = {}
    shards: list[DailyShard] = []
    query_fields = [*fields, "time"] if fields and "time" not in fields else list(fields)
    for i in range(0, len(syms), batch):
        symbols = syms[i : i + batch]
        try:
            part = xtdata.get_market_data_ex(
                query_fields,
                symbols,
                period="1d",
                start_time=start_ymd,
                end_time=end_ymd,
                dividend_type=dividend_type,
                fill_data=False,
            )
        except Exception as e:  # 单批异常不静默：留痕后跳过（诚实降级）
            log.warning("取数失败 batch=%d dividend=%s: %r", i, dividend_type, e)
            shards.append(DailyShard(len(symbols), tuple(symbols), ("request_failed",)))
            continue
        if not isinstance(part, Mapping):
            log.warning("日线分片返回形状非法 batch=%d dividend=%s", i, dividend_type)
            shards.append(DailyShard(len(symbols), tuple(symbols), ("invalid_response",)))
            continue
        shards.append(_normalize_shard(part, symbols, fields, out, log))
        if progress is not None and i and i % (batch * _PROGRESS_EVERY) == 0:
            progress(i, len(syms))
    result = DailyFrames(out, tuple(shards))
    if diag is not None:
        prefix = f"daily_{dividend_type}_"
        diag[prefix + "requested"] = result.requested
        diag[prefix + "covered"] = result.requested - sum(len(s.missing_symbols) for s in shards)
        for fault in ("request_failed", "invalid_response", "invalid_frame"):
            diag[prefix + fault + "_shards"] = sum(fault in s.fault_codes for s in shards)
    faults = sorted({fault for shard in shards for fault in shard.fault_codes})
    log.info(
        "日线覆盖 %s: %d/%d (%s)，故障码 %s",
        dividend_type,
        len(out),
        result.requested,
        result.status,
        faults,
    )
    return result


def build_index_calendar(
    xtdata: Any, start_ymd: str, end_ymd: str, *, logger: logging.Logger | None = None
) -> tuple[list[str], Any]:
    """上证指数 1d 双候选探测 → ``(交易日升序 YYYYMMDD, 指数收盘价 ndarray 同序)``。

    候选（``INDEX_CANDIDATES``）依次探测，首个可用者留痕并返回；皆不可用 →
    ``RuntimeError``。日期按 UTC 毫秒 ``time`` 归为中国交易日。
    """
    log = logger if logger is not None else _logger
    for idx_code in INDEX_CANDIDATES:
        try:
            raw = xtdata.get_market_data_ex(
                [*_INDEX_FIELDS, "time"],
                [idx_code],
                period="1d",
                start_time=start_ymd,
                end_time=end_ymd,
                dividend_type="none",
                fill_data=False,
            )
        except Exception as e:
            log.debug("指数候选 %s 失败: %r", idx_code, e)
            continue
        frame = raw.get(idx_code) if isinstance(raw, Mapping) else None
        if not isinstance(frame, pd.DataFrame) or len(frame) < _INDEX_MIN_DAYS:
            continue
        try:
            days, close = _index_panel(frame, idx_code)
        except (OverflowError, TypeError, ValueError) as exc:
            log.debug("指数候选 %s 不可用: %s", idx_code, exc)
            continue
        log.info("交易日历取自 %s: %d 个交易日", idx_code, len(days))
        return days, close
    raise RuntimeError("全局交易日历不可得（上证指数 1d 双候选均失败）")


def _index_panel(frame: pd.DataFrame, symbol: str) -> tuple[list[str], Any]:
    """指数帧 → 一组去歧义的交易日及同序有效收盘价。"""
    if "close" not in frame.columns or not frame.columns.is_unique:
        raise ValueError("缺收盘价或日线列名重复")
    days_raw = _panel_days(frame, symbol)
    close = np.asarray(frame["close"].to_numpy(), dtype="float64")
    if not (np.isfinite(close) & (close > 0)).all():
        raise ValueError("收盘价非法")
    order = np.argsort(np.asarray(days_raw))
    return [days_raw[i] for i in order], close[order]


def _observed_break_counts(rows: Any, day: str, observed_at: str) -> dict[str, int | None]:
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise ValueError("封存涨停池原件须为 JSON 对象行数组")
    counts: dict[str, int | None] = {}
    for row in rows:
        if (
            row.get("record_type") != "event"
            or row.get("biz_date") != day
            or row.get("date", day) != day
        ):
            continue
        code, value = row.get("code"), row.get("break_times")
        if not isinstance(code, str) or len(code) != 6 or not code.isascii() or not code.isdigit():
            continue
        symbol = route_plain_to_xt_symbol(code)
        observed = (
            symbol is not None
            and row.get("symbol") == symbol
            and row.get("provider") == "zt_pool"
            and row.get("source_observed_at") == observed_at
            and type(value) is int
            and value >= 0
        )
        try:
            counts[code] = (
                value if observed and code not in counts and math.isfinite(value) else None
            )
        except OverflowError:
            counts[code] = None
    return counts


def _verify_break_quality(
    quality_root: Path, quality: dict[str, Any], observed: dt.datetime, available: dt.datetime
) -> None:
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.market_data.supplemental_receipts import _read_ref
    from my_trader_pkg.market.data_quality import QualityRunStore

    run_id = quality.get("run_id")
    if not isinstance(run_id, str) or re.fullmatch(r"[0-9a-f]{32}", run_id) is None:
        raise ValueError("炸板观测质量 run_id 无效")
    if not quality_root.is_absolute():
        raise ValueError("炸板观测质量收据根必须是绝对路径")
    root = quality_root.resolve()
    path = (root / f"{run_id}.json").resolve()
    if not path.is_relative_to(root):
        raise ValueError("炸板观测质量收据越出调用方指定的目录")
    envelope = _read_ref({"path": str(path), "sha256": quality.get("receipt_sha256")})
    try:
        # require 用重放墙钟复核结构和质量，原观察及可用时点限定该 run 的实际生成时段。
        checked = QualityRunStore(root).require(
            run_id,
            dataset_hash=quality["dataset_hash"],
            max_age_seconds=(now_cn() - observed).total_seconds() + 300,
        )
    except RuntimeError as exc:
        raise ValueError(f"炸板观测原始质量收据未通过: {exc}") from exc
    if (
        not isinstance(envelope, dict)
        or checked != envelope.get("payload")
        or checked["status"] != "PASS"
        or not (observed.timestamp() <= checked["created_at"] <= available.timestamp())
    ):
        raise ValueError("炸板观测质量原件未绑定原观察和可用截面")


def load_break_counts(
    packs: Sequence[tuple[str, Path, str, Path]], calendar: Sequence[str], diag: dict[str, int]
) -> dict[int, dict[str, int | None]]:
    """读取显式封存补件，按交易日、盘中数据来源和观测/可用时点核验次数。"""
    if not packs:
        return {}
    from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
    from my_trader_pkg.intel.common.historical_pack import (
        HistoricalBackfillError,
        verify_sealed_backfill_manifest,
    )
    from my_trader_pkg.intel.market_data.lane_resolver import JSON_ROWS_ADAPTER
    from my_trader_pkg.intel.market_data.pack import _parse_rfc3339, validate_pack
    from my_trader_pkg.intel.market_data.supplemental_receipts import _read_ref
    from my_trader_pkg.market.trading_session import SessionPhase, current_phase

    positions = {day: pos for pos, day in enumerate(calendar)}
    seen: set[str] = set()
    result: dict[int, dict[str, int | None]] = {}
    for day, path, digest, quality_root in packs:
        if day in seen or day not in positions or not digest:
            raise ValueError(f"炸板次数封存包须给出唯一窗口内交易日及摘要: {day}")
        seen.add(day)
        biz_day = _as_date(day)
        day_iso = biz_day.isoformat()
        try:
            payload, _, _ = verify_sealed_backfill_manifest(path, biz_day, expected_sha=digest)
            datasets = payload.get("datasets")
            if not isinstance(datasets, dict):
                raise ValueError("封存清单缺少数据集清单")
            item = datasets.get("limit_pool")
            evidence = item.get("capability_evidence") if isinstance(item, dict) else None
            if (
                not isinstance(item, dict)
                or not isinstance(evidence, dict)
                or item.get("legacy_adapter") != JSON_ROWS_ADAPTER
                or item.get("latest_data_day") != day_iso
                or evidence.get("intraday_metrics") != "KNOWN"
                or evidence.get("provider") != "zt_pool"
            ):
                diag["break_evidence_unavailable_days"] += 1
                continue
            provenance = item.get("provenance")
            quality = provenance.get("quality_evidence") if isinstance(provenance, dict) else None
            if (
                payload.get("cutoff_id") != "afterclose"
                or not isinstance(provenance, dict)
                or provenance.get("quality_status") != "PASS"
                or not isinstance(quality, dict)
                or quality.get("status") != "PASS"
            ):
                raise ValueError("炸板观测缺少通过的正式采集及质量收据")
            # 质量原件只从调用方指定目录取，包内附带的质量路径不进入读侧校验。
            quality = {
                name: value
                for name, value in quality.items()
                if name not in ("receipt", "receipt_ref")
            }
            checked_item = {**item, "provenance": {**provenance, "quality_evidence": quality}}
            validate_pack(
                {**payload, "datasets": {"limit_pool": checked_item}, "artifacts": {}},
                verify_references=True,
            )
            manifest = _read_ref(provenance["manifest_ref"])
            observed_text = evidence.get("source_observed_at")
            reference = item.get("reference")
            if not isinstance(reference, dict) or not isinstance(observed_text, str):
                raise ValueError("炸板观测缺少有效封存引用或观测时点")
            observed = _parse_rfc3339(observed_text, "limit_pool.source_observed_at").astimezone(
                CN_TZ
            )
            available = _parse_rfc3339(
                manifest.get("available_at"), "limit_pool.manifest.available_at"
            ).astimezone(CN_TZ)
            as_of = _parse_rfc3339(payload.get("as_of"), "pack.as_of")
            if (
                observed.date() != biz_day
                or available.date() != biz_day
                or current_phase(observed) not in (SessionPhase.AFTER_HOURS, SessionPhase.CLOSED)
                or observed
                != _parse_rfc3339(manifest.get("source_observed_at"), "manifest.source_observed_at")
                or available
                != _parse_rfc3339(
                    payload["expected_scope"].get("historical_available_at"),
                    "historical_available_at",
                )
                or not (observed <= available <= as_of <= now_cn())
            ):
                raise ValueError("炸板观测/可用须绑定同日收盘截面及封存时点")
            _verify_break_quality(quality_root, quality, observed, available)
            rows = _read_ref(reference)
            result[positions[day]] = _observed_break_counts(rows, day_iso, observed_text)
        except (OSError, ValueError, HistoricalBackfillError) as exc:
            _logger.warning("炸板次数封存包 %s 不可核，保留未知: %s", day, exc)
            diag["break_evidence_invalid_days"] += 1
    return result
