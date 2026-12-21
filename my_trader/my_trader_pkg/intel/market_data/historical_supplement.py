"""显式历史补件：为既有 ``historical_backfill`` pack 封存 index/financial/limit。

与当日补件（``supplemental_inputs``）的差别只在时点语义，不在数据真实性：

- 业务日早于真实观察日，必须显式携带 ``historical_backfill`` 与带时区的
  ``historical_available_at``；禁止把旧业务日改写成当日采集；
- ``index_daily`` / ``financial`` 由当前 SDK 只读采集（观察时点 = 真实运行时刻），
  财务只拉取一次原始四表，再按每个业务日的披露日窗口投影，避免逐日重拉；
- ``limit_pool`` 从 pack 自带的固定 ``stock_daily`` 原件纯推导，不触 SDK；
  其来源观察时点仍是 pack 的固定快照时点，另记 ``derived_at``；
- 只新增独立补件收据与原件，不修改既有 pack、不切换生产、不推进日线水位；
- 收据沿用 ``SEALED_SUPPLEMENTAL`` 结构，``daily_snapshot_sha256`` 绑定 pack 的
  ``stock_daily`` 原件，因此既有 ``read_supplemental_inputs`` 可直接复核。

用法::

    python -m my_trader_pkg.intel.market_data.historical_supplement \
        --state-root D:\\mynautilustrader-state --end 20261113 --days 30

``index_daily`` 依赖 QMT 本地已下载的 274 根指数窗口；本地/服务端缺失的业务日
按 ``BLOCKED`` 如实记录，不下载、不补零、不延长窗口。

**宿主时区（2026-11-16 实机核验）**：xtdata 的 1d 日期标签按宿主本地时区渲染。
本机 OS 时区为 America/Chicago 时，CN 交易日整体前移一天（2026-11-13 的真实柱
被标成 ``20261112``）。``index_daily`` 历史模式因此**不读索引标签**，而是按官方
``time`` 毫秒字段在 ``CN_TZ`` 复原业务日（``index_inputs._historical_trade_index``），
再与 pack 官方日历严格对齐；不靠进程 TZ，也不在读数后平移标签。非历史采集面
仍建议在非中国标准时区 Windows 宿主上以 ``TZ=CST-8`` 启动（MSVCRT 的 POSIX
时区写法，实测标签恢复正确），避免其他 SDK 消费面误读标签。
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.bc.market_loader import jgjj_pit_rows
from my_trader_pkg.intel.lt import factors
from my_trader_pkg.lakehouse.daily_history import VALUES
from my_trader_pkg.market.data_quality import QualityRunStore
from my_trader_pkg.market.trading_session import is_trading_day_strict, previous_trading_day
from my_trader_pkg.research.dataset_manifest import build_manifest

from .collection_snapshot import build_collection_snapshot
from .daily_inputs import _quality, _write_new
from .financial_inputs import build_financial_inputs
from .index_inputs import IndexHistoryUnavailable, build_index_inputs
from .limit_inputs import build_limit_inputs
from .pack import MarketInputError, MarketInputPack, file_sha256
from .supplemental_inputs import PROVIDER_PROFILE, read_supplemental_inputs

SUPPLEMENT_ROOT = "market-input-supplement-history"
RUN_PREFIX = "historical-supplement"
DATASETS = ("index_daily", "financial", "limit_pool")


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _read_checked(reference: Mapping[str, Any], *, label: str) -> bytes:
    path = Path(str(reference.get("path", "")))
    if not path.is_absolute() or not path.is_file():
        raise ValueError(f"历史补件{label}引用不存在: {path}")
    raw = path.read_bytes()
    if _sha256(raw) != reference.get("sha256"):
        raise ValueError(f"历史补件{label}引用 SHA 不匹配: {path}")
    return raw


def _parse_aware(value: Any, *, label: str) -> dt.datetime:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"历史补件{label}缺失")
    parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"历史补件{label}必须带时区")
    return parsed


def _pack_identity(path: Path, *, now: dt.datetime) -> tuple[dict[str, Any] | None, str]:
    """只读 pack 身份/有效期；不加载行情原件。失败返回原因，供逐日诊断。"""
    try:
        raw = path.read_bytes()
        pack = json.loads(raw)
    except (OSError, ValueError) as exc:
        return None, f"pack 不可读: {exc}"
    scope = pack.get("expected_scope")
    if not isinstance(scope, Mapping):
        return None, "pack 缺少 expected_scope"
    business_day = pack.get("business_day")
    if (
        pack.get("schema_version") != 1
        or pack.get("purpose") != "backfill"
        or scope.get("historical_backfill") is not True
        or scope.get("execution_blocked") is not True
        or scope.get("promotion_eligible") is not False
        or scope.get("run_kind") != "backfill"
        or scope.get("target_cutoff") != business_day
    ):
        return None, "pack 不是显式历史回补合同"
    try:
        created = _parse_aware(pack.get("created_at"), label="created_at")
        expires = _parse_aware(pack.get("expires_at"), label="expires_at")
    except ValueError as exc:
        return None, str(exc)
    if expires <= now:
        return None, "pack 已过有效期"
    if created > now:
        return None, "pack 创建时点在未来"
    return (
        {
            "path": path,
            "business_day": dt.date.fromisoformat(business_day),
            "as_of": pack.get("as_of"),
            "created_at": created,
            "expires_at": expires,
            "file_sha256": _sha256(raw),
        },
        "",
    )


def _pack_members(path: Path) -> list[str]:
    """只读 pack 的官方成员清单，避免为收集符号集构建整份日线帧。"""
    pack = json.loads(path.read_text(encoding="utf-8"))
    dataset = (pack.get("datasets") or {}).get("sector_members") or {}
    reference = dataset.get("reference") or (dataset.get("provenance") or {}).get("reference")
    raw = _read_checked(reference or {}, label="sector_members")
    members = json.loads(raw)
    if not isinstance(members, list) or not members:
        raise ValueError("历史 pack 官方成员清单为空")
    return [str(item["symbol"]) for item in members]


def _verify_index_digest(path: Path, entry: Mapping[str, Any]) -> str:
    """按索引 ``pack_sha256``（规范载荷摘要）核验 pack；缺证/不符/不合法一律拒绝。"""
    declared = str(entry.get("pack_sha256") or "").strip()
    if not declared:
        raise ValueError("索引项缺少 pack_sha256，拒绝来历未知的 pack")
    try:
        MarketInputPack.read(path, expected_sha256=declared)
    except MarketInputError as exc:
        raise ValueError(f"pack 与索引记录摘要不符或不合法: {exc}") from exc
    return declared.lower()


def discover_historical_packs(
    home: Path, *, end: dt.date, days: int, now: dt.datetime | None = None
) -> list[dict[str, Any]]:
    """按官方日历从 ``end`` 向前选每天最新且仍在有效期内的是历史回补 pack。"""
    if days <= 0:
        raise ValueError("days 必须为正整数")
    if not is_trading_day_strict(end):
        raise ValueError(f"{end.isoformat()} 不是真实交易日")
    clock = now or dt.datetime.now(CN_TZ)
    wanted: list[dt.date] = []
    day = end
    for _ in range(days):
        wanted.append(day)
        day = previous_trading_day(day)
    wanted.reverse()
    index_path = home / "universe-backfill" / "historical-backfill-index.json"
    if not index_path.is_file():
        raise ValueError(f"缺少历史回补索引: {index_path}")
    document = json.loads(index_path.read_text(encoding="utf-8"))
    entries = [entry for entry in document.get("days") or [] if isinstance(entry, Mapping)]
    selected: list[dict[str, Any]] = []
    for wanted_day in wanted:
        candidates = [
            entry
            for entry in entries
            if entry.get("business_day") == wanted_day.isoformat()
            and entry.get("status") == "SEALED_BACKFILL"
        ]
        valid: list[dict[str, Any]] = []
        rejected: list[str] = []
        for entry in candidates:
            raw_path = entry.get("pack_path")
            if not isinstance(raw_path, str) or not raw_path:
                rejected.append("索引项缺少 pack_path")
                continue
            identity, reason = _pack_identity(Path(raw_path), now=clock)
            if identity is None:
                rejected.append(f"{raw_path}: {reason}")
                continue
            if identity["business_day"] != wanted_day:
                rejected.append(f"{raw_path}: 业务日冲突")
                continue
            try:
                identity["index_sha256"] = _verify_index_digest(Path(raw_path), entry)
            except ValueError as exc:
                rejected.append(f"{raw_path}: {exc}")
                continue
            valid.append(identity)
        if not valid:
            detail = "; ".join(rejected) or "索引无该日条目"
            raise ValueError(f"{wanted_day.isoformat()} 缺少有效历史回补 pack: {detail}")
        valid.sort(key=lambda item: (item["created_at"], item["path"].name), reverse=True)
        selected.append(valid[0])
    return selected


def _calendar_dates(rows: Sequence[Any]) -> dict[str, dict[str, list[str]]]:
    """把 pack 官方日历投影为只含开盘日的市场日历。

    pack 的 ``calendar`` 原件同时带 ``is_open`` 标记；只有开盘日才进入交易窗口
    与涨停池算法。跳过休市行后仍须非空、无重复且有序，否则拒绝该 pack。
    """
    calendars: dict[str, dict[str, list[str]]] = {"SH": {"dates": []}, "SZ": {"dates": []}}
    for row in rows:
        if not isinstance(row, Mapping):
            raise ValueError("历史 pack 日历行形态非法")
        market = str(row.get("market"))
        if market not in calendars:
            raise ValueError("历史 pack 日历市场非法")
        if not bool(row.get("is_open", True)):
            continue
        calendars[market]["dates"].append(str(row.get("date")))
    for value in calendars.values():
        value["dates"].sort()
        if not value["dates"] or value["dates"] != sorted(set(value["dates"])):
            raise ValueError("历史 pack 日历为空、重复或无序")
    return calendars


class HistoricalPack:
    """只读固定历史 pack 视图：绑定 stock_daily/calendar/sector 与来源元信息。"""

    def __init__(self, path: Path, *, now: dt.datetime | None = None) -> None:
        import pandas as pd

        clock = now or dt.datetime.now(CN_TZ)
        identity, reason = _pack_identity(path, now=clock)
        if identity is None:
            raise ValueError(reason)
        raw = path.read_bytes()
        pack = json.loads(raw)
        scope = pack["expected_scope"]
        self.path = path
        self.pack = pack
        self.pack_id = str(pack.get("pack_id") or path.parent.name)
        self.file_sha256 = _sha256(raw)
        self.business_day = dt.date.fromisoformat(str(pack["business_day"]))
        self.expires_at = identity["expires_at"]
        self.scope = scope
        datasets = pack.get("datasets")
        required = {"stock_daily", "calendar", "sector_members"}
        if not isinstance(datasets, Mapping) or not required <= set(datasets):
            raise ValueError("历史 pack 缺少固定日线/日历/成员原件")
        refs: dict[str, dict[str, Any]] = {}
        for name in ("stock_daily", "calendar", "sector_members"):
            dataset = datasets[name]
            reference = dataset.get("reference") or (dataset.get("provenance") or {}).get(
                "reference"
            )
            if not isinstance(reference, Mapping):
                raise ValueError(f"历史 pack {name} 缺少原件引用")
            _read_checked(reference, label=name)
            refs[name] = dict(reference)
        self.stock_daily_reference = refs["stock_daily"]
        self.calendar_reference = refs["calendar"]
        self.security_master_reference = refs["sector_members"]
        self.stock_daily_sha256 = str(refs["stock_daily"]["sha256"])
        self.calendar_sha256 = str(refs["calendar"]["sha256"])
        self.security_master_sha256 = str(refs["sector_members"]["sha256"])
        rows = json.loads(Path(refs["stock_daily"]["path"]).read_text(encoding="utf-8"))
        if not isinstance(rows, list) or not rows:
            raise ValueError("历史 pack 日线载荷为空")
        grouped: dict[str, list[Mapping[str, Any]]] = {}
        for row in rows:
            if not isinstance(row, Mapping):
                raise ValueError("历史 pack 日线行形态非法")
            grouped.setdefault(str(row.get("symbol")), []).append(row)
        self.frames: dict[str, Any] = {}
        for symbol, items in grouped.items():
            items = sorted(items, key=lambda item: str(item.get("date")))
            index = pd.to_datetime([str(item["date"]) for item in items], format="%Y%m%d")
            frame = pd.DataFrame(
                [{field: item[field] for field in VALUES} for item in items], index=index
            )
            if not frame.index.is_monotonic_increasing or frame.index.has_duplicates:
                raise ValueError(f"历史 pack {symbol} 日线乱序或重复")
            self.frames[symbol] = frame
        members = json.loads(Path(refs["sector_members"]["path"]).read_text(encoding="utf-8"))
        if not isinstance(members, list) or not members:
            raise ValueError("历史 pack 官方成员清单为空")
        self.codes = [str(item["symbol"]) for item in members]
        if len(set(self.codes)) != len(self.codes):
            raise ValueError("历史 pack 官方成员清单重复")
        calendar_rows = json.loads(Path(refs["calendar"]["path"]).read_text(encoding="utf-8"))
        if not isinstance(calendar_rows, list):
            raise ValueError("历史 pack 日历载荷形态非法")
        self.calendars = _calendar_dates(calendar_rows)
        source_reference = scope.get("source_reference")
        if not isinstance(source_reference, Mapping):
            raise ValueError("历史 pack 缺少来源快照引用")
        reference = json.loads(_read_checked(source_reference, label="来源快照"))
        metadata_ref = reference.get("metadata")
        if not isinstance(metadata_ref, Mapping):
            raise ValueError("历史 pack 来源快照缺少元信息引用")
        metadata = json.loads(_read_checked(metadata_ref, label="来源元信息"))
        self.details = metadata.get("data")
        if not isinstance(self.details, Mapping):
            raise ValueError("历史 pack 来源元信息形态非法")
        observed = _parse_aware(scope.get("source_observed_at"), label="source_observed_at")
        available = _parse_aware(
            scope.get("historical_available_at") or scope.get("source_observed_at"),
            label="historical_available_at",
        )
        captured = _parse_aware(metadata.get("captured_at"), label="metadata_captured_at")
        if (
            observed.astimezone(CN_TZ).date() <= self.business_day
            or available > observed
            or available.astimezone(CN_TZ).date() < self.business_day
            or captured > observed
            or captured.astimezone(CN_TZ).date() != observed.astimezone(CN_TZ).date()
        ):
            raise ValueError("历史 pack 固定快照时点/可用时点冲突")
        cutoff = scope.get("auxiliary_snapshot_cutoff")
        try:
            cutoff_day = dt.date.fromisoformat(str(cutoff))
        except (TypeError, ValueError):
            cutoff_day = None
        if cutoff_day is None or cutoff_day < self.business_day:
            raise ValueError("历史 pack 辅助快照截止日不覆盖业务日")
        self.source_observed_at = observed.isoformat()
        self.historical_available_at = available.isoformat()
        self.source_cutoff = cutoff_day
        self.metadata_captured_at = captured.isoformat()
        self.today = self.business_day
        self.evidence = {
            "input_path": str(self.stock_daily_reference["path"]),
            "input_sha256": self.stock_daily_sha256,
            "snapshot_id": scope.get("snapshot_id"),
            "source_observed_at": self.source_observed_at,
            "source_cutoff": self.source_cutoff.isoformat(),
            "producer_run_id": self.pack_id,
            "metadata_captured_at": self.metadata_captured_at,
            "membership": "UNKNOWN",
        }

    def get_stock_list_in_sector(self, sector: str) -> list[str]:
        if sector != "沪深A股":
            raise ValueError("历史 pack 只声明沪深A股清单")
        return list(self.codes)

    def get_instrument_detail(self, symbol: str) -> dict[str, Any]:
        return dict(self.details.get(symbol) or {})

    def get_market_data_ex(
        self,
        field_list: list[str],
        stock_list: list[str],
        period: str = "1d",
        start_time: str = "",
        end_time: str = "",
        count: int = -1,
        dividend_type: str = "none",
        fill_data: bool = False,
    ) -> dict[str, Any]:
        if period != "1d" or dividend_type != "none" or fill_data is not False:
            raise ValueError("历史 pack 只允许真实不复权日线")
        fields = list(field_list or VALUES)
        if set(fields) - set(VALUES) or type(count) is not int or count < -1:
            raise ValueError("历史 pack 日线字段或 count 非法")
        end = dt.date.fromisoformat(end_time) if end_time else self.business_day
        start = dt.date.fromisoformat(start_time) if start_time else None
        if end > self.business_day or (start is not None and start > end):
            raise ValueError("历史 pack 查询越过业务日或窗口冲突")
        lower = start.isoformat().replace("-", "") if start is not None else None
        upper = end.strftime("%Y%m%d")
        output: dict[str, Any] = {}
        for symbol in stock_list:
            frame = self.frames.get(symbol)
            if frame is None:
                continue
            keys = [value.strftime("%Y%m%d") for value in frame.index]
            mask = [(lower is None or key >= lower) and key <= upper for key in keys]
            selected = frame.loc[mask, fields]
            output[symbol] = selected.tail(count).copy() if count > 0 else selected.copy()
        return output


def _financial_source(capture: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "provider_id": PROVIDER_PROFILE["provider_id"],
        "source_kind": "miniquote_xtdata_history",
        "producer_run_id": str(capture["producer_run_id"]),
        "source_observed_at": str(capture["observed_at"]),
        "source_reference": dict(capture["raw_reference"]),
    }


def capture_financial_raw(
    xtdata: Any,
    symbols: Sequence[str],
    *,
    start: dt.date,
    end: dt.date,
    output_root: Path,
    observed_at: dt.datetime,
) -> dict[str, Any]:
    """一次拉取四表原始披露面；原始表另存一次，供全部业务日共用并复核。"""
    if not symbols or len(set(symbols)) != len(symbols):
        raise ValueError("财务补件证券集合为空或重复")
    output = _output(output_root, "financial-capture")
    raw: dict[str, Any] = {}
    for offset in range(0, len(symbols), factors._BATCH):
        batch = list(symbols[offset : offset + factors._BATCH])
        result = xtdata.get_financial_data(
            batch,
            table_list=list(factors._FIN_TABLES),
            start_time=start.strftime("%Y%m%d"),
            end_time=end.strftime("%Y%m%d"),
            report_type="announce_time",
        )
        if not isinstance(result, dict):
            raise ValueError("财务 SDK 返回不是官方证券/表映射")
        raw.update(result)
    raw_reference = _write_new(
        output / "financial-raw.json",
        {
            symbol: {
                table: frame.astype(object).where(frame.notna(), None).to_dict("split")
                for table, frame in tables.items()
                if frame is not None
            }
            for symbol, tables in raw.items()
        },
    )
    source_reference = _write_new(
        output / "source.json",
        {
            "provider_profile": dict(PROVIDER_PROFILE),
            "source_kind": "miniquote_xtdata_history",
            "source_observed_at": observed_at.isoformat(),
            "start": start.isoformat(),
            "end": end.isoformat(),
            "symbols_n": len(symbols),
            "raw_reference": raw_reference,
        },
    )
    return {
        "raw": raw,
        "raw_reference": raw_reference,
        "source_reference": source_reference,
        "observed_at": observed_at.isoformat(),
        "producer_run_id": output.name,
        "start": start,
        "end": end,
    }


def prepare_financial_projection(
    raw: Mapping[str, Any],
    symbols: Sequence[str],
    *,
    start: dt.date,
    end: dt.date,
) -> dict[str, Any]:
    """把一次原始披露面投影成逐日可过滤的 LT 四表行与公积金原语行。"""
    history: dict[str, list[dict[str, Any]]] = {}
    factors._store_financial(
        raw, {str(symbol).split(".")[0] for symbol in symbols}, history, as_of=None
    )
    cached = SimpleNamespace(
        get_financial_data=lambda codes, **kwargs: {
            symbol: raw[symbol] for symbol in codes if symbol in raw
        }
    )
    capital = jgjj_pit_rows(cached, list(symbols), start.strftime("%Y%m%d"), end.strftime("%Y%m%d"))
    return {"history": history, "capital": capital}


def project_financial_inputs(
    prepared: Mapping[str, Any],
    business_day: dt.date,
    *,
    symbols: Sequence[str],
    capture: Mapping[str, Any],
    observed_at: dt.datetime,
) -> dict[str, dict[str, Any]]:
    """按业务日披露日窗口过滤（与当日采集的 start/end 语义一致），不重读 SDK。"""
    start = (business_day - dt.timedelta(days=factors.days_in_years(4))).strftime("%Y%m%d")
    end = business_day.strftime("%Y%m%d")
    history = {
        code: [row for row in rows if start <= str(row.get("ann_time", "")) <= end]
        for code, rows in prepared["history"].items()
    }
    capital = {
        code: [item for item in rows if start <= str(item[0]) <= end and str(item[1]) <= end]
        for code, rows in prepared["capital"].items()
    }
    evidence = {
        **_financial_source(capture),
        "snapshot_business_day": business_day.isoformat(),
        "historical_backfill": True,
        "historical_available_at": observed_at.isoformat(),
    }
    spec = build_financial_inputs(
        list(symbols),
        business_day,
        financial_loader=lambda codes, *, as_of: history,
        jgjj_loader=lambda codes, *, as_of: capital,
        source_evidence=evidence,
    )
    spec["financial"]["lineage_parent_ids"] = [str(capture["raw_reference"]["sha256"])]
    return spec


def _index_spec(
    xtdata: Any,
    pack: HistoricalPack,
    *,
    observed_at: dt.datetime,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    from my_trader_pkg.intel.market_data_sync import _INDEX_SYMBOLS

    try:
        specs = build_index_inputs(
            xtdata,
            pack.business_day,
            symbols=_INDEX_SYMBOLS,
            provider_profile=PROVIDER_PROFILE,
            observed_at=observed_at,
            calendars=pack.calendars,
            bars_per_symbol=274,
            historical_available_at=observed_at,
        )
    except IndexHistoryUnavailable as exc:
        return {}, {
            "status": "BLOCKED",
            "error": str(exc),
            "missing_start": exc.start,
            "missing_end": exc.end,
        }
    except (ValueError, TypeError, KeyError, OverflowError, OSError) as exc:
        return {}, {"status": "BLOCKED", "error": str(exc)}
    return specs, {"status": "CAPTURED_NOT_QUALIFIED"}


def _limit_spec(pack: HistoricalPack) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    try:
        specs = build_limit_inputs(
            pack,
            pack.business_day,
            historical_available_at=dt.datetime.fromisoformat(pack.historical_available_at),
        )
    except (ValueError, TypeError, KeyError, OverflowError, OSError) as exc:
        return {}, {"status": "BLOCKED", "error": str(exc)}
    return specs, {"status": "CAPTURED_NOT_QUALIFIED"}


def seal_historical_datasets(
    pack: HistoricalPack,
    specs: Mapping[str, Mapping[str, Any]],
    *,
    output_root: Path,
    observed_at: dt.datetime,
    statuses: dict[str, Any],
    capture_evidence: Mapping[str, Any],
    producer_run_id: str | None = None,
    as_of: dt.datetime | None = None,
    collection_root: Path | None = None,
) -> dict[str, Any]:
    """逐份实检后封存；不写生产包、不改 pack、不覆盖其他采集事实。

    ``producer_run_id`` 让调用方把手上的**封包 run 身份**贯穿到 collection
    receipt/manifest（历史日全市场包要求 6 份数据集同属一个 run）；缺省仍取本次
    封存输出目录名，既有补件调用方行为不变。``as_of`` 同样是调用方身份位：
    pack 的 ``as_of`` 必须与每份 collection receipt 逐字一致，故由上层传入同一值；
    缺省取本函数执行时刻。

    ``collection_root`` 是采集快照/收据的落点：缺省 ``<output>/collection``（补件
    产物自带的采集根）；历史日全市场包直接传 run 目录，使快照落在
    ``<run>/snapshots`` 而不是 ``<run>/supplement-history-<hex>/collection/snapshots``，
    在 Windows MAX_PATH 下少两层目录（门禁长 TEMP 下最深路径实测 293 → 244 字符）。
    """
    output = _output(output_root, "supplement-history")
    collection_dir = output / "collection" if collection_root is None else Path(collection_root)
    run_id = producer_run_id or output.name
    store = QualityRunStore(output / "quality")
    as_of_text = (as_of or dt.datetime.now(CN_TZ)).isoformat()
    datasets: dict[str, Any] = {}
    for name, spec in specs.items():
        payload = spec["payload"]
        quality = _quality(store, payload, spec["checks"], require_pass=False)
        statuses[name] = {"status": quality["status"], "quality_run_id": quality["run_id"]}
        if quality["status"] != "PASS":
            continue
        reference = _write_new(output / f"{name}.json", payload)
        manifest = build_manifest(
            schema_version=2,
            dataset_id=name,
            dataset_version=reference["sha256"],
            source_id="miniquote_xtdata_history",
            capture_run_id=run_id,
            source_service_version="historical-supplemental-inputs-v1",
            source_observed_at=spec["source_observed_at"],
            available_at=as_of_text,
            as_of=as_of_text,
            calendar_version=pack.calendar_sha256,
            security_master_version=pack.security_master_sha256,
            adjustment_policy="none",
            partitions=[
                {"path": f"{name}.json", "rows": len(payload), "sha256": reference["sha256"]}
            ],
            quality_state="valid",
            lineage_parent_ids=[
                pack.stock_daily_sha256,
                *[str(item) for item in spec.get("lineage_parent_ids") or []],
            ],
            quality_report_ref=quality["run_id"],
            pit_status="unknown",
        )
        collection = build_collection_snapshot(
            collection_dir,
            artifact_type=name,
            artifact_schema_version=1,
            producer_id="miniquote_xtdata_history",
            producer_run_id=run_id,
            business_day=pack.business_day,
            as_of=as_of_text,
            cutoff_id="afterclose",
            source_kind="miniquote_xtdata_history",
            payload=payload,
            quality_store=store,
            quality_run_id=quality["run_id"],
            bridge={
                "historical_backfill": True,
                "pack_path": str(pack.path),
                "pack_sha256": pack.file_sha256,
                "source_observed_at": spec["source_observed_at"],
                "historical_available_at": spec.get(
                    "historical_available_at", pack.historical_available_at
                ),
            },
        )
        datasets[name] = {
            **{key: value for key, value in spec.items() if key != "payload"},
            "reference": reference,
            "manifest_ref": _write_new(output / f"{name}-manifest.json", manifest.to_mapping()),
            "quality_run_id": quality["run_id"],
            "collection_receipt": collection,
        }
    receipt = {
        "business_day": pack.business_day.isoformat(),
        "status": "SEALED_SUPPLEMENTAL",
        "historical_backfill": True,
        "historical_available_at": observed_at.isoformat(),
        "run_kind": "backfill",
        "execution_blocked": True,
        "promotion_eligible": False,
        "expires_at": pack.expires_at.isoformat(),
        "daily_snapshot_sha256": pack.stock_daily_sha256,
        "producer_run_id": run_id,
        "quality_store": str(output / "quality"),
        "pack_reference": {
            "path": str(pack.path),
            "file_sha256": pack.file_sha256,
            "source_observed_at": pack.source_observed_at,
            "historical_available_at": pack.historical_available_at,
        },
        "capture": dict(capture_evidence),
        "datasets": datasets,
        "statuses": statuses,
        "pack_status": "NOT_PUBLISHED",
        "preserve_previous": True,
        "executable_set": [],
    }
    return {**receipt, "reference": _write_new(output / "supplemental-receipt.json", receipt)}


def _output(root: Path, prefix: str) -> Path:
    if not root.is_absolute():
        raise ValueError("历史补件输出目录必须是绝对路径")
    # 后缀只取 8 位 hex（32bit），与 supplemental_inputs._output 同口径：目录名会作为
    # producer_run_id 再拼进采集快照文件名（``<type>-<stamp>-<run>.json``），位宽在这条
    # 路径上放大两次；文件名之上还要再叠 atomic_write_json 的 ``.tmp.<pid>.<tid>``。
    # 门禁长 TEMP（55 字符）+ pytest 临时目录下实测：32 位 291 字符、12 位 251 字符，
    # 32 位已越过 MAX_PATH=260；8 位压到 243 字符，与另一处 _output 保持同一口径。
    result = root / f"{prefix}-{uuid4().hex[:8]}"
    result.mkdir(parents=True, exist_ok=False)
    return result


def _reader_check(pack: HistoricalPack, sealed: Mapping[str, Any]) -> dict[str, Any]:
    """封存后立即用生产读回器复核；读回失败是封存缺陷，如实记 BLOCKED。

    质量/采集快照的消费闸默认只认 300 秒内的产物，所以复核必须在同一进程、
    封存后立即执行；不在事后补一个放松新鲜度的旁路读取器。
    """
    if not sealed["datasets"]:
        return {"status": "SKIPPED_NO_DATASETS"}
    try:
        specs = read_supplemental_inputs(
            sealed["reference"],
            business_day=pack.business_day,
            snapshot_sha256=pack.stock_daily_sha256,
        )
    except (OSError, ValueError, TypeError, KeyError, RuntimeError, AttributeError) as exc:
        return {"status": "BLOCKED", "error": f"{type(exc).__name__}: {exc}"}
    return {
        "status": "PASS",
        "datasets": {name: len(spec["payload"]) for name, spec in specs.items()},
    }


def run_historical_supplement(
    packs: Sequence[Mapping[str, Any]],
    *,
    xtdata: Any,
    output_root: Path,
    datasets: Sequence[str] = DATASETS,
    observed_at: dt.datetime | None = None,
    progress: Any = None,
) -> dict[str, Any]:
    """逐日封存历史补件；单个数据集 BLOCKED 不伪造其余数据集结论。"""
    wanted = set(datasets)
    if not wanted or wanted - set(DATASETS):
        raise ValueError("只允许 index_daily/financial/limit_pool 历史补件")
    if not packs:
        raise ValueError("历史补件 pack 列表为空")
    observed = observed_at or dt.datetime.now(CN_TZ)
    if observed.tzinfo is None or observed.utcoffset() is None:
        raise ValueError("历史补件观察时点必须带时区")
    log = progress or (lambda message: None)
    for item in packs:
        if item.get("index_sha256") is not None:  # 发现后可能被换包：采集前再核
            _verify_index_digest(Path(item["path"]), {"pack_sha256": item["index_sha256"]})
    run_root = (
        output_root / f"{RUN_PREFIX}-{observed.astimezone(CN_TZ):%Y%m%d-%H%M%S}-{uuid4().hex[:12]}"
    )
    run_root.mkdir(parents=True, exist_ok=False)
    financial_capture: dict[str, Any] | None = None
    financial_prepared: dict[str, Any] | None = None
    if "financial" in wanted:
        symbols_union: list[str] = []
        seen: set[str] = set()
        for item in packs:
            for symbol in _pack_members(Path(item["path"])):
                if symbol not in seen:
                    seen.add(symbol)
                    symbols_union.append(symbol)
        first_day = min(item["business_day"] for item in packs)
        last_day = max(item["business_day"] for item in packs)
        log(f"财务原始四表一次拉取: {len(symbols_union)} 码 {first_day}..{last_day}")
        financial_capture = capture_financial_raw(
            xtdata,
            symbols_union,
            start=first_day - dt.timedelta(days=factors.days_in_years(4)),
            end=last_day,
            output_root=run_root / "captures",
            observed_at=observed,
        )
        raw = financial_capture.pop("raw")
        financial_prepared = prepare_financial_projection(
            raw,
            symbols_union,
            start=financial_capture["start"],
            end=financial_capture["end"],
        )
        del raw
    days: list[dict[str, Any]] = []
    for item in packs:
        started = dt.datetime.now(CN_TZ)
        pack = HistoricalPack(Path(item["path"]), now=observed)
        specs: dict[str, dict[str, Any]] = {}
        statuses: dict[str, Any] = {}
        capture_evidence: dict[str, Any] = {
            "index_daily": {"source_observed_at": observed.isoformat()},
            "financial": (
                {
                    "source_observed_at": observed.isoformat(),
                    "raw_reference": dict(financial_capture["raw_reference"]),
                }
                if financial_capture is not None
                else {}
            ),
            "limit_pool": {
                "source_observed_at": pack.source_observed_at,
                "historical_available_at": pack.historical_available_at,
                "source_mode": "fixed_historical_pack",
            },
        }
        if "index_daily" in wanted:
            result, status = _index_spec(xtdata, pack, observed_at=observed)
            specs.update(result)
            statuses["index_daily"] = status
        if "financial" in wanted:
            try:
                if financial_prepared is None or financial_capture is None:
                    raise ValueError("财务原始披露面尚未就绪")
                specs.update(
                    project_financial_inputs(
                        financial_prepared,
                        pack.business_day,
                        symbols=pack.codes,
                        capture=financial_capture,
                        observed_at=observed,
                    )
                )
                statuses["financial"] = {"status": "CAPTURED_NOT_QUALIFIED"}
            except (ValueError, TypeError, KeyError, OverflowError, OSError) as exc:
                statuses["financial"] = {"status": "BLOCKED", "error": str(exc)}
        if "limit_pool" in wanted:
            result, status = _limit_spec(pack)
            specs.update(result)
            statuses["limit_pool"] = status
        sealed = seal_historical_datasets(
            pack,
            specs,
            output_root=run_root / "days",
            observed_at=observed,
            statuses=statuses,
            capture_evidence=capture_evidence,
        )
        reader_check = _reader_check(pack, sealed)
        elapsed = (dt.datetime.now(CN_TZ) - started).total_seconds()
        entry = {
            "business_day": pack.business_day.isoformat(),
            "pack_path": str(pack.path),
            "pack_sha256": pack.file_sha256,
            "pack_expires_at": pack.expires_at.isoformat(),
            "receipt_path": sealed["reference"]["path"],
            "receipt_sha256": sealed["reference"]["sha256"],
            "datasets": sorted(sealed["datasets"]),
            "statuses": statuses,
            "reader_check": reader_check,
            "elapsed_s": round(elapsed, 3),
        }
        days.append(entry)
        log(json.dumps(entry, ensure_ascii=False, allow_nan=False))
    index_path = run_root / "historical-supplement-index.json"
    atomic_write_json(
        index_path,
        {
            "generated_at": dt.datetime.now(CN_TZ).isoformat(),
            "observed_at": observed.isoformat(),
            "historical_backfill": True,
            "datasets": sorted(wanted),
            "days": days,
            "verified_days": sum(1 for day in days if day["reader_check"]["status"] == "PASS"),
            "financial_raw": (
                dict(financial_capture["raw_reference"]) if financial_capture is not None else None
            ),
        },
    )
    blocked = [
        {"business_day": day["business_day"], "dataset": name, "status": value}
        for day in days
        for name, value in day["statuses"].items()
        if value.get("status") == "BLOCKED"
    ]
    blocked.extend(
        {
            "business_day": day["business_day"],
            "dataset": "supplement_reader",
            "status": day["reader_check"],
        }
        for day in days
        if day["reader_check"]["status"] == "BLOCKED"
    )
    return {
        "status": "SEALED_SUPPLEMENTAL",
        "historical_backfill": True,
        "run_root": str(run_root),
        "index_path": str(index_path),
        "days": days,
        "verified_days": sum(1 for day in days if day["reader_check"]["status"] == "PASS"),
        "blocked": blocked,
    }


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.intel.xtquant_entry import prepare_xtquant_entry

    prepare_xtquant_entry()  # 首次触达 xtquant 前修补连接配置（审计 20261120 H3）
    parser = argparse.ArgumentParser(description="显式历史 index/financial/limit 补件封存")
    parser.add_argument("--state-root", required=True, type=Path)
    parser.add_argument("--end", required=True, help="YYYYMMDD")
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--output-root", type=Path, default=None)
    parser.add_argument(
        "--datasets",
        default=",".join(DATASETS),
        help="逗号分隔: index_daily,financial,limit_pool",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--timeout-s", type=int, default=3600)
    args = parser.parse_args(argv)
    try:
        end = dt.datetime.strptime(args.end, "%Y%m%d").replace(tzinfo=CN_TZ).date()
    except ValueError:
        parser.error("--end 必须为 YYYYMMDD")
    if args.days <= 0:
        parser.error("--days 必须为正整数")
    datasets = tuple(item.strip() for item in args.datasets.split(",") if item.strip())
    if set(datasets) - set(DATASETS):
        parser.error("--datasets 只允许 index_daily,financial,limit_pool")
    state_root = args.state_root.resolve()
    home = state_root / "data" / "lakehouse"
    now = dt.datetime.now(CN_TZ)
    try:
        packs = discover_historical_packs(home, end=end, days=args.days, now=now)
    except ValueError as exc:
        print(
            json.dumps(
                {"status": "BLOCKED", "error": str(exc)},
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return 2
    if args.dry_run:
        print(
            json.dumps(
                {
                    "dry_run": True,
                    "end": end.isoformat(),
                    "days": args.days,
                    "datasets": list(datasets),
                    "packs": [
                        {
                            "business_day": item["business_day"].isoformat(),
                            "path": str(item["path"]),
                            "expires_at": item["expires_at"].isoformat(),
                        }
                        for item in packs
                    ],
                },
                ensure_ascii=False,
                allow_nan=False,
                indent=2,
            )
        )
        return 0
    output_root = args.output_root or (home / SUPPLEMENT_ROOT)
    if not output_root.is_absolute():
        parser.error("--output-root 必须是绝对路径")
    from my_trader_pkg.intel.market_data_sync import _arm_faulthandler

    import xtquant.xtdata as xtdata

    armed = _arm_faulthandler(args.timeout_s)
    try:
        result = run_historical_supplement(
            packs,
            xtdata=xtdata,
            output_root=output_root,
            datasets=datasets,
            observed_at=now,
            progress=lambda message: print(message, flush=True),
        )
    finally:
        if armed:
            import faulthandler

            faulthandler.cancel_dump_traceback_later()
    print(
        json.dumps(
            {
                "status": result["status"],
                "run_root": result["run_root"],
                "index": result["index_path"],
                "verified_days": result["verified_days"],
                "blocked": result["blocked"],
            },
            ensure_ascii=False,
            allow_nan=False,
        )
    )
    return 0 if not result["blocked"] else 2


__all__ = [
    "DATASETS",
    "HistoricalPack",
    "capture_financial_raw",
    "discover_historical_packs",
    "main",
    "prepare_financial_projection",
    "project_financial_inputs",
    "run_historical_supplement",
    "seal_historical_datasets",
]


if __name__ == "__main__":
    sys.exit(main())
