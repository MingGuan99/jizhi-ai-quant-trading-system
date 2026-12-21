"""从固定日线快照实检并生成生产包配置；不采集、不推进导入水位。"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import math
import os
import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.intel.config import UNIVERSE_DETAIL_COVERAGE_FLOOR
from my_trader_pkg.intel.lakehouse_market import daily_market_inputs, daily_market_inputs_from_state
from my_trader_pkg.intel.tradability import _name_is_banned
from my_trader_pkg.lakehouse.daily_history import VALUES, normalize
from my_trader_pkg.market.data_quality import QualityRunStore, ValidationResult
from my_trader_pkg.market.trading_session import carry_over_deadline, is_trading_day_strict
from my_trader_pkg.research.dataset_manifest import build_manifest

from .daily_import_identity import (
    _require_observation_not_future,
    _require_same_day_import_identity,
)
from .deep_window import seal_deep_window_ref
from .infra_errors import (
    INFRASTRUCTURE,
    infrastructure_failure,
    is_infrastructure_error,
)
from .pack import file_sha256
from .publication import (
    publication_call_identity,
    read_current_pack_publication,
    record_publication_failure,
)
from .publication_projection import publication_state
from .roster_disclosure import disclose_roster_diff, load_authorized_roster

logger = logging.getLogger(__name__)


def _state_home() -> Path:
    raw = env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR").strip()
    if not raw or not Path(raw).is_absolute():
        raise ValueError("MT_LAKEHOUSE_DAILY_STATE_DIR 必须显式指定绝对目录")
    return Path(raw).resolve()


def _write_new(path: Path, payload: Any) -> dict[str, str]:
    """每次尝试使用独立目录，禁止覆盖已经发布的分区及 manifest。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, allow_nan=False).encode("utf-8")
    with path.open("xb") as stream:
        stream.write(raw)
        stream.flush()
        os.fsync(stream.fileno())
    return {"path": str(path), "sha256": file_sha256(path)}


def _quality(
    store: QualityRunStore, payload: Any, checks: Mapping[str, bool], *, require_pass: bool = True
) -> dict[str, Any]:
    errors = [name for name, passed in checks.items() if not passed]
    total = len(checks)
    report = ValidationResult(
        passed=not errors,
        total_checks=total,
        passed_checks=total - len(errors),
        failed_checks=len(errors),
        errors=errors,
        quality_score=100.0 * (total - len(errors)) / total if total else 0.0,
    )
    receipt = store.publish(report, dataset_hash=store.data_hash(payload))
    if require_pass and receipt["status"] != "PASS":
        raise ValueError(f"真实行情输入实检失败: {errors}; quality_run_id={receipt['run_id']}")
    return receipt


def _auxiliary_checks(
    name: str, spec: Mapping[str, Any], market: Any, business_day: dt.date
) -> dict[str, bool]:
    """独立核对辅助投影与原件；质量通过仅表示原始资料正确，不决定可交易。"""
    rows = spec.get("payload")
    if not isinstance(rows, list) or not rows or any(not isinstance(row, Mapping) for row in rows):
        return {"nonempty_object_rows": False}
    from .daily_aux_inputs import (
        SHARE_CAPITAL_FIELDS,
        membership_coverage_checks,
        share_capital_checks,
    )

    expected = set(market.get_stock_list_in_sector("沪深A股"))
    coverage = spec.get("coverage")
    capability = spec.get("capability_evidence")
    evidence = market.evidence
    checks = {
        **membership_coverage_checks(expected, rows, coverage),
        "same_day": spec.get("latest_data_day") == business_day.isoformat(),
        "fixed_source_identity_and_time": isinstance(capability, Mapping)
        and capability.get("capability") == name
        and capability.get("source_reference_sha256") == evidence["input_sha256"]
        and capability.get("producer_run_id") == evidence["producer_run_id"]
        and capability.get("source_observed_at") == evidence["source_observed_at"]
        and capability.get("metadata_captured_at") == evidence["metadata_captured_at"],
    }
    if name == "sector_members":
        checks["official_universe_only"] = all(
            row.get("sector") == "沪深A股"
            and row.get("membership_scope") == "official_a_share_universe"
            and not ({"industry", "theme", "concept"} & set(row))
            for row in rows
        )
        return checks
    originals_match = True
    fields_valid = True
    listing_known = 0
    for row in rows:
        original = market.get_instrument_detail(str(row.get("symbol", "")))
        originals_match &= bool(original) and all(
            row.get(key) == value for key, value in original.items()
        )
        name_value, tick = row.get("InstrumentName"), row.get("PriceTick")
        fields_valid &= (
            isinstance(name_value, str)
            and bool(name_value.strip())
            and not isinstance(tick, bool)
            and isinstance(tick, (int, float))
            and math.isfinite(tick)
            and tick > 0
            and type(row.get("InstrumentStatus")) is int
            and type(row.get("IsTrading")) is bool
            and row.get("name") == name_value.strip()
            and row.get("is_st") == _name_is_banned(name_value.strip())
            and row.get("st") == _name_is_banned(name_value.strip())
            and "tradable" not in row
            and "is_suspended" not in row
        )
        opened = original.get("OpenDate")
        # 股本缺失（值为 None）按字段顺序追加在上市日缺失之后；取值合法性由
        # share_capital_checks 独立核对，这里只核缺失清单与行面一致。
        share_missing = [field for field in SHARE_CAPITAL_FIELDS if row.get(field) is None]
        if opened in (None, ""):
            fields_valid &= (
                row.get("list_date") is None
                and row.get("listed_date") is None
                and row.get("metadata_missing") == ["OpenDate", *share_missing]
            )
        else:
            try:
                parsed = dt.date.fromisoformat(opened)
                fields_valid &= (
                    isinstance(opened, str)
                    and len(opened) == 8
                    and row.get("list_date") == opened
                    and row.get("listed_date") == parsed.isoformat()
                    and row.get("metadata_missing") == share_missing
                )
                listing_known += 1
            except (ValueError, TypeError):
                fields_valid = False
    checks["original_fields_preserved"] = bool(originals_match)
    checks.update(
        share_capital_checks(
            rows,
            coverage,
            business_day=business_day.isoformat(),
            captured_day=dt.datetime.fromisoformat(evidence["metadata_captured_at"])
            .astimezone(CN_TZ)
            .date()
            .isoformat(),
        )
    )
    checks["official_fields_and_unknowns_valid"] = bool(fields_valid)
    checks["listing_coverage_truthful"] = (
        isinstance(coverage, Mapping)
        and type(coverage.get("listing_date_known_n")) is int
        and coverage.get("listing_date_known_n") == listing_known
    )
    checks["listing_metadata_readiness"] = (
        listing_known / len(rows) >= UNIVERSE_DETAIL_COVERAGE_FLOOR
    )
    return checks


def _auxiliary_inputs(
    market: Any, business_day: dt.date, store: QualityRunStore
) -> tuple[dict[str, Any], dict[str, Any]]:
    """不可用辅助项保留拒绝证据，已验证的独立泳道仍可发布。"""
    from .daily_aux_inputs import build_daily_aux_inputs

    names = ("sector_members", "instrument_detail")
    available: dict[str, Any] = {}
    statuses: dict[str, Any] = {}
    for name in names:
        try:
            projected = build_daily_aux_inputs(market, business_day, dataset=name)
            if not isinstance(projected, Mapping):
                raise ValueError("辅助输入投影必须返回 dataset mapping")
            error = ""
        except (ValueError, TypeError, KeyError) as exc:
            projected, error = {}, str(exc)
        spec = projected.get(name)
        if isinstance(spec, Mapping):
            checks = _auxiliary_checks(name, spec, market, business_day)
            payload = spec.get("payload")
        else:
            checks, payload = (
                {"auxiliary_projection_available": False},
                {"dataset": name, "source_reference_sha256": market.evidence["input_sha256"]},
            )
        try:
            quality = _quality(store, payload, checks, require_pass=False)
        except (ValueError, TypeError) as exc:
            error = str(exc)
            quality = _quality(
                store,
                {"dataset": name, "source_reference_sha256": market.evidence["input_sha256"]},
                {"json_finite_payload": False},
                require_pass=False,
            )
        statuses[name] = {
            "status": quality["status"],
            "quality_run_id": quality["run_id"],
            "error": error or ", ".join(quality["report"]["errors"]),
        }
        if quality["status"] == "PASS":
            if not isinstance(spec, Mapping):
                raise ValueError("辅助输入质量通过但缺少原件映射")
            available[name] = {**spec, "quality": quality, "checks": checks}
    return available, statuses


def seal_official_auxiliary_capture(
    capture_dir: Path, output_root: Path, business_day: dt.date
) -> dict[str, Any]:
    """独立封存官方辅助资料；不导入日线、不修改 capture、不发布行情包。

    新来源清单明确绑定本次读到的原件字节，不能冒充历史 capture 已有的
    hash 或 IMPORTED 收据。即使日线或日历不可用，辅助资料仍可单独留证。
    """

    from .collection_snapshot import build_collection_snapshot

    if not capture_dir.is_absolute() or not output_root.is_absolute():
        raise ValueError("官方辅助封存必须显式提供绝对输入和输出目录")
    source_home, output_home = capture_dir.resolve(), output_root.resolve()
    if output_home.is_relative_to(source_home):
        raise ValueError("辅助输出不得写入原 capture")
    refs: dict[str, dict[str, str]] = {}
    documents = {}
    for name, filename in (
        ("official_stock_list", "official-universe.json"),
        ("metadata", "official-metadata.json"),
        ("official_calendar", "official-calendars.json"),
    ):
        path = source_home / filename
        if name == "official_calendar" and not path.is_file():
            continue
        raw = path.read_bytes()
        refs[name] = {"path": str(path), "sha256": hashlib.sha256(raw).hexdigest()}
        if name != "official_calendar":
            documents[name] = json.loads(raw)
    stocks, metadata = documents["official_stock_list"], documents["metadata"]
    symbols = stocks.get("primary")
    if (
        stocks.get("primary_sector") != "沪深A股"
        or not isinstance(symbols, list)
        or not symbols
        or len(set(symbols)) != len(symbols)
        or any(
            not isinstance(symbol, str) or re.fullmatch(r"[0-9]{6}\.(SH|SZ)", symbol) is None
            for symbol in symbols
        )
        or not isinstance(metadata.get("data"), dict)
    ):
        raise ValueError("官方沪深集合或元信息结构非法")
    times = [dt.datetime.fromisoformat(doc["captured_at"]) for doc in (stocks, metadata)]
    now = dt.datetime.now(dt.UTC)
    if any(
        stamp.tzinfo is None or stamp.astimezone(CN_TZ).date() != business_day or stamp > now
        for stamp in times
    ):
        raise ValueError("官方辅助原件不是同日带时区的真实观测")
    # 运行目录名会作为 producer_run_id 再拼进采集快照文件名
    # （``<type>-<stamp>-<run>.json``），位宽在这条路径上放大两次；文件名之上
    # 还要再叠 atomic_write_json 的临时名与 ``.publish.lock``。门禁深临时根
    # （``.gate-tmp/run-.../pytest-of-admin/pytest-NN``）实测：32 位 uuid4.hex 令
    # 锁文件路径 288 字符，越过 Windows MAX_PATH=260，封存以
    # [Errno 2] FileNotFoundError 中断；8 位压到 240 字符。与
    # supplemental_inputs._output / historical_supplement._output 同一口径，
    # 唯一性由 exist_ok=False / overwrite=False 兜底，不依赖位宽。
    run_id = f"official-aux-{business_day:%Y%m%d}-{uuid4().hex[:8]}"
    output = output_home / run_id
    source = _write_new(
        output / "source-reference.json",
        {
            "schema_version": 1,
            "binding_kind": "official_auxiliary_capture",
            "bound_at": now.isoformat(),
            "business_day": business_day.isoformat(),
            "capture_dir": str(source_home),
            "original_refs": refs,
            "daily_import_status": "NOT_ASSERTED",
        },
    )
    evidence = {
        "source_cutoff": business_day.isoformat(),
        "source_observed_at": max(times).isoformat(),
        "metadata_captured_at": times[1].isoformat(),
        "producer_run_id": run_id,
        "input_sha256": source["sha256"],
    }
    market = SimpleNamespace(
        today=business_day,
        evidence=evidence,
        get_stock_list_in_sector=lambda sector: list(symbols) if sector == "沪深A股" else [],
        get_instrument_detail=lambda symbol: dict(metadata["data"].get(symbol) or {}),
    )
    store = QualityRunStore(output / "quality")
    auxiliary, statuses = _auxiliary_inputs(market, business_day, store)
    datasets = {}
    for name, spec in auxiliary.items():
        payload, quality = spec["payload"], spec["quality"]
        reference = _write_new(output / f"{name}.json", payload)
        manifest = build_manifest(
            schema_version=2,
            dataset_id=name,
            dataset_version=reference["sha256"],
            source_id="miniquote_xtdata_history",
            capture_run_id=run_id,
            source_service_version="official-auxiliary-v1",
            source_observed_at=evidence["source_observed_at"],
            available_at=now.isoformat(),
            as_of=now.isoformat(),
            calendar_version=refs.get("official_calendar", {}).get("sha256", "UNKNOWN"),
            security_master_version=refs["official_stock_list"]["sha256"],
            adjustment_policy="none",
            partitions=[
                {"path": f"{name}.json", "rows": len(payload), "sha256": reference["sha256"]}
            ],
            quality_state="valid",
            lineage_parent_ids=[source["sha256"]],
            quality_report_ref=quality["run_id"],
            pit_status="unknown",
        )
        collection = build_collection_snapshot(
            output / "collection",
            artifact_type=name,
            artifact_schema_version=1,
            producer_id="miniquote_xtdata_history",
            producer_run_id=run_id,
            business_day=business_day,
            as_of=now.isoformat(),
            cutoff_id="afterclose",
            source_kind="miniquote_xtdata_history",
            payload=payload,
            quality_store=store,
            quality_run_id=quality["run_id"],
            bridge={"official_auxiliary_source": source},
        )
        datasets[name] = {
            "reference": reference,
            "manifest_ref": _write_new(output / f"{name}-manifest.json", manifest.to_mapping()),
            "quality_run_id": quality["run_id"],
            "collection_receipt": collection,
            "coverage": spec["coverage"],
            "capability_evidence": spec["capability_evidence"],
        }
    result = {
        "status": "SEALED_AUXILIARY",
        "business_day": business_day.isoformat(),
        "producer_run_id": run_id,
        "source_reference": source,
        "datasets": datasets,
        "statuses": statuses,
        "pack_status": "BLOCKED",
        "preserve_previous": True,
        "executable_set": [],
    }
    receipt = _write_new(output / "auxiliary-receipt.json", result)
    return {**result, "receipt": receipt}


def _window(
    market: Any,
    business_day: dt.date,
    *,
    history_bars: int = 22,
    window_start: dt.date | None = None,
    authorized_roster: Mapping[str, Any] | None = None,
) -> tuple[Any, dict[str, Any], list[dict[str, Any]]]:
    """请求真实最近 ``history_bars`` 根；缺失股票仍保留在覆盖率分母。

    默认 22 根 = 涨停池/当日截面口径；历史日包显式传 ``history_bars=-1`` +
    ``window_start`` 取全深窗口；``history_22_*`` 覆盖率口径仍固定按 22 根判定。
    """
    import pandas as pd
    from my_trader_pkg.intel.market_data_sync import feed_freshness

    if isinstance(history_bars, bool) or history_bars == 0 or history_bars < -1:
        raise ValueError("history_bars 必须为 -1（取全窗口）或正整数")
    symbols = market.get_stock_list_in_sector("沪深A股")
    stamp = business_day.strftime("%Y%m%d")
    window_starts = []
    for exchange in ("SH", "SZ"):
        days = [day for day in market.calendars[exchange]["dates"] if day <= stamp]
        if len(days) < max(22, history_bars):
            raise ValueError(f"{exchange} 官方日历不足 {max(22, history_bars)} 个真实交易日")
        if history_bars > 0:
            window_starts.append(dt.date.fromisoformat(days[-history_bars]))
    request_count = history_bars if history_bars > 0 else -1
    if history_bars > 0:
        request_start = min(window_starts)
    elif window_start is not None:
        request_start = window_start
    else:
        raise ValueError("history_bars=-1 时必须给 window_start")
    frames = market.get_market_data_ex(
        list(VALUES),
        symbols,
        period="1d",
        start_time=request_start.isoformat(),
        end_time=business_day.isoformat(),
        count=request_count,
        dividend_type="none",
        fill_data=False,
    )
    stock_rows = []
    counts: dict[str, int] = {}
    sufficient = 0
    calendar_rows: list[dict[str, Any]] = []
    calendars: dict[str, set[str]] = {}
    for exchange in ("SH", "SZ"):
        days = market.calendars[exchange]["dates"]
        calendars[exchange] = set(days)
        calendar_rows.extend(
            {"market": exchange, "date": day, "is_open": True}
            for day in days
            if day <= business_day.strftime("%Y%m%d")
        )
    on_calendar = True
    ohlc = True
    for symbol in symbols:
        frame = frames.get(symbol)
        if frame is None or frame.empty:
            continue
        data = frame.copy()
        data["stock_code"] = symbol
        data["business_date"] = data.index.strftime("%Y%m%d")
        stamp = str(data.business_date.iloc[-1])
        counts[stamp] = counts.get(stamp, 0) + 1
        sufficient += int(len(data) >= 22)
        on_calendar &= set(data.business_date).issubset(
            calendars.get(symbol.rsplit(".", 1)[1], set())
        )
        ohlc &= bool(
            (
                (data.low <= data.open)
                & (data.open <= data.high)
                & (data.low <= data.close)
                & (data.close <= data.high)
            ).all()
        )
        stock_rows.append(data)
    combined = pd.concat(stock_rows, ignore_index=True) if stock_rows else pd.DataFrame()
    coverage = feed_freshness(
        counts, business_day.strftime("%Y%m%d"), expected_n=len(symbols), min_coverage=0.95
    )
    coverage.update(
        expected_n=len(symbols),
        history_22_n=sufficient,
        history_22_coverage=sufficient / len(symbols) if symbols else 0.0,
        roster_diff=disclose_roster_diff(symbols, authorized_roster, market, business_day),
        history_bars=history_bars,
        history_window_start=request_start.isoformat(),
    )
    coverage["checks"] = {
        "nonempty": not combined.empty,
        "same_day_freshness": coverage["ok"],
        "history_22_coverage": bool(symbols) and sufficient / len(symbols) >= 0.95,
        "official_calendar_membership": bool(on_calendar),
        "trading_day_semantics": not combined.empty
        and all(
            is_trading_day_strict(dt.date.fromisoformat(value))
            for value in set(combined.business_date)
        ),
        "ohlc_relationship": bool(ohlc),
    }
    return combined, coverage, calendar_rows


def build_daily_pack_config(
    stage: Mapping[str, Any],
    business_day: dt.date,
    *,
    supplemental_reference: Mapping[str, Any] | None = None,
    supplemental_datasets: Sequence[str] | None = None,
    supplemental_quality_window_s: float | None = None,
) -> dict[str, Any]:
    """只以同日原导入引用实检；NOT_PROVEN 导入质量不直接升级为通过。

    ``supplemental_datasets`` 限定只并入这些补件数据集：合入缺口时用来保证**已授权
    原件不被换版**（只需要补的那一件，不重写首版已批准的数据集）。
    ``supplemental_quality_window_s`` 供迟到合入放宽消费侧质量有效期；不给时仍用
    ``read_supplemental_inputs`` 的默认 300 秒，采集后立刻发布的路径行为不变。
    """
    home = _state_home()
    market = daily_market_inputs(
        stage.get("daily_market_input", ""),
        stage.get("daily_market_sha256", ""),
        today=business_day,
    )
    evidence = market.evidence
    observed = _require_same_day_import_identity(stage, evidence, business_day)
    now = dt.datetime.now(dt.UTC)
    _require_observation_not_future(observed, now=now)
    as_of = now.isoformat()
    reference_bytes = Path(evidence["input_path"]).read_bytes()
    if hashlib.sha256(reference_bytes).hexdigest() != evidence["input_sha256"]:
        raise ValueError("日线原引用读取期间变化")
    source_ref = json.loads(reference_bytes)
    run_id = f"{evidence['producer_run_id']}-{uuid4().hex}"
    output = home / "market-input-pack-runs" / run_id
    store = QualityRunStore(home / "market-input-quality")

    def seal_dataset(
        name: str,
        payload: Any,
        quality: Mapping[str, Any],
        as_of: str,
        *,
        source_observed_at: str | None = None,
        lineage_parent_ids: list[str] | None = None,
    ):
        reference = _write_new(output / f"{name}.json", payload)
        manifest = build_manifest(
            schema_version=2,
            dataset_id=name,
            dataset_version=reference["sha256"],
            source_id="miniquote_xtdata_history",
            capture_run_id=run_id,
            source_service_version="daily.schema-version=1",
            source_observed_at=source_observed_at or observed.isoformat(),
            available_at=as_of,
            as_of=as_of,
            calendar_version=source_ref["official_calendar"]["sha256"],
            security_master_version=source_ref["official_stock_list"]["sha256"],
            adjustment_policy="none",
            partitions=[
                {"path": f"{name}.json", "rows": len(payload), "sha256": reference["sha256"]}
            ],
            quality_state="valid",
            lineage_parent_ids=lineage_parent_ids or [evidence["input_sha256"]],
            quality_report_ref=quality["run_id"],
            pit_status="unknown",
        )
        manifest_ref = _write_new(output / f"{name}-manifest.json", manifest.to_mapping())
        return reference, manifest_ref

    # 辅助资料先独立实检并封存；日线失败时也可追溯，不代表泳道可执行。
    auxiliary, auxiliary_status = _auxiliary_inputs(market, business_day, store)
    auxiliary_refs: dict[str, dict[str, Any]] = {}
    auxiliary_as_of = dt.datetime.now(dt.UTC).isoformat()
    for name, spec in auxiliary.items():
        reference, manifest_ref = seal_dataset(
            name, spec["payload"], spec["quality"], auxiliary_as_of
        )
        auxiliary_refs[name] = {
            "reference": reference,
            "manifest_ref": manifest_ref,
            "quality_run_id": spec["quality"]["run_id"],
        }
    _write_new(
        output / "auxiliary-receipt.json",
        {
            "business_day": business_day.isoformat(),
            "producer_run_id": evidence["producer_run_id"],
            "source_reference_sha256": evidence["input_sha256"],
            "datasets": auxiliary_refs,
            "statuses": auxiliary_status,
        },
    )
    authorized = load_authorized_roster(home / "market-input-pack-switch.json", now)
    frame, coverage, calendar = _window(market, business_day, authorized_roster=authorized)
    checks = coverage.pop("checks")
    try:
        normalized = normalize(frame, symbols=set(market.codes), cutoff=business_day)
        checks["raw_fields_finite_time_and_unique"] = normalized is not None
    except (ValueError, TypeError, KeyError) as exc:
        checks[f"raw_fields_finite_time_and_unique:{exc}"] = False
    # JSON 转换之前保持真实数值校验；NaN/Infinity 不得被转成 null 后获得通过。
    safe_payload = []
    if all(checks.values()):
        safe_payload = [
            {
                "symbol": row["stock_code"],
                "date": row["business_date"],
                **{field: row[field] for field in VALUES},
            }
            for row in frame.to_dict("records")
        ]
    stock_quality = _quality(
        store,
        safe_payload
        if all(checks.values())
        else {
            "source_reference_sha256": evidence["input_sha256"],
            "checks": checks,
        },
        checks,
    )
    stamp = business_day.strftime("%Y%m%d")
    calendar_checks = {
        "nonempty": bool(calendar),
        "unique_market_day": len({(row["market"], row["date"]) for row in calendar})
        == len(calendar),
        "same_business_day": all(
            any(row["market"] == ex and row["date"] == stamp for row in calendar)
            for ex in ("SH", "SZ")
        ),
        "ordered_valid_dates": all(
            [row["date"] for row in calendar if row["market"] == ex]
            == sorted(
                {
                    dt.datetime.strptime(row["date"], "%Y%m%d")
                    .replace(tzinfo=CN_TZ)
                    .strftime("%Y%m%d")
                    for row in calendar
                    if row["market"] == ex
                }
            )
            for ex in ("SH", "SZ")
        ),
    }
    calendar_quality = _quality(store, calendar, calendar_checks)
    inputs = {
        "stock_daily": {
            "payload": safe_payload,
            "quality": stock_quality,
            "checks": checks,
            "coverage": coverage,
            "latest_data_day": business_day.isoformat(),
        },
        "calendar": {
            "payload": calendar,
            "quality": calendar_quality,
            "checks": calendar_checks,
            "coverage": {"markets": ["SH", "SZ"], "rows": len(calendar), "business_day": stamp},
            "latest_data_day": business_day.isoformat(),
        },
        **auxiliary,
    }
    excluded_inputs: dict[str, Any] = {}
    if supplemental_reference is not None:
        from .supplemental_inputs import SUPPLEMENT_DATASETS, read_supplemental_inputs

        specs = read_supplemental_inputs(
            supplemental_reference,
            business_day=business_day,
            snapshot_sha256=evidence["input_sha256"],
            quality_store=store,
            excluded_inputs=excluded_inputs,
            **(
                {"quality_window_s": supplemental_quality_window_s}
                if supplemental_quality_window_s is not None
                else {}
            ),
        )
        if supplemental_datasets is not None:
            wanted = set(supplemental_datasets)
            specs = {name: spec for name, spec in specs.items() if name in wanted}
            excluded_inputs = {k: v for k, v in excluded_inputs.items() if k in wanted}
        if supplemental_quality_window_s is not None:
            # 迟到合入：封存质量的有效期要一路带到 collection 快照校验，否则发布侧
            # 仍按 300 秒拒绝已封存一小时内的补件（2026-11-20 现场复算）。
            for spec in specs.values():
                spec["collection_quality_window_s"] = float(supplemental_quality_window_s)
        inputs.update(specs)
    as_of = dt.datetime.now(dt.UTC).isoformat()
    datasets = {}
    for name, spec in inputs.items():
        payload, quality = spec["payload"], spec["quality"]
        if name in auxiliary_refs:
            reference = auxiliary_refs[name]["reference"]
            manifest_ref = auxiliary_refs[name]["manifest_ref"]
        else:
            reference, manifest_ref = seal_dataset(
                name,
                payload,
                quality,
                as_of,
                source_observed_at=spec.get("source_observed_at"),
                lineage_parent_ids=[evidence["input_sha256"], supplemental_reference["sha256"]]
                if supplemental_reference and name in SUPPLEMENT_DATASETS
                else None,
            )
        datasets[name] = {
            "payload": payload,
            "quality_run_id": quality["run_id"],
            **({"quality_store": spec["quality_store"]} if "quality_store" in spec else {}),
            # 迟到合入的封存质量窗口：发布侧建 collection 快照时按同一窗口复核。
            **(
                {"collection_quality_window_s": spec["collection_quality_window_s"]}
                if "collection_quality_window_s" in spec
                else {}
            ),
            "reference": reference,
            "manifest_ref": manifest_ref,
            "legacy_adapter": "json_rows_v1",
            "price_basis": "none",
            "fill_data": False,
            "coverage": dict(spec["coverage"]),
            "latest_data_day": spec["latest_data_day"],
            "capability_evidence": {
                **dict(spec.get("capability_evidence") or {}),
                "capability": name,
                "source_reference_sha256": evidence["input_sha256"],
                "source_sha256": evidence["source_sha256"],
                "producer_run_id": evidence["producer_run_id"],
                "snapshot_id": evidence["snapshot_id"],
                **(
                    {
                        "daily_snapshot_ref": {
                            "path": evidence["input_path"],
                            "sha256": evidence["input_sha256"],
                        },
                        "daily_snapshot_window_quality": "REQUEST_SCOPED_REVALIDATION_REQUIRED",
                    }
                    if name == "stock_daily"
                    else {}
                ),
                "quality_run_id": quality["run_id"],
                "checks": spec["checks"],
                "import_quality_status": evidence["quality_status"],
                "auxiliary_status": auxiliary_status,
            },
        }
    datasets["stock_daily"]["capability_evidence"]["deep_window_ref"] = seal_deep_window_ref(
        _write_new, market, business_day, output, producer_run_id=run_id, observed_at=observed
    )
    profile = {
        "provider_id": "miniquote_xtdata_history",
        "source_kind": "miniquote_xtdata_history",
        "fill_data": False,
        "price_basis": "none",
        "capabilities": sorted(datasets),
        "fields": sorted(
            {field for spec in datasets.values() for row in spec["payload"] for field in row}
        ),
        "time_window": {
            "business_day": business_day.isoformat(),
            "bars_per_symbol": 22,
            "source_observed_at": observed.isoformat(),
        },
        "coverage": coverage,
        "quality_receipt": {name: spec["quality_run_id"] for name, spec in datasets.items()},
        "business_hash": store.data_hash(
            {name: spec["payload"] for name, spec in datasets.items()}
        ),
    }
    return {
        "datasets": datasets,
        **({"excluded_inputs": excluded_inputs} if excluded_inputs else {}),
        "quality_store": store,
        "provider_profile": profile,
        "switch_profile": profile,
        "producer_run_id": run_id,
        "as_of": as_of,
        "collection_root": home / "market-collection",
        "cutoff_id": "afterclose",
        "target_path": output / "market-input-pack.json",
        "receipt_path": home / "market-input-pack-switch.json",
        "heartbeat_path": home / "market-input-pack-heartbeat.json",
        "pack_metadata": {
            "pack_id": run_id,
            "purpose": "production",
            "created_at": as_of,
            "expires_at": carry_over_deadline(business_day).isoformat(),
            "producer_release": f"source-manifest:{evidence['source_sha256']}",
            "expected_scope": {
                "sector": "沪深A股",
                "symbols": market.codes,
                "source_reference_sha256": evidence["input_sha256"],
            },
        },
    }


def publish_daily_pack(
    stage: Mapping[str, Any],
    business_day: dt.date,
    *,
    config: Mapping[str, Any] | None = None,
    supplemental_reference: Mapping[str, Any] | None = None,
    supplemental_phase: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """盘后编排；无缺口只恢复同日成功原引用，不造导入也不改水位。

    ``config`` 由调用方显式给出时按原样使用；否则以 ``supplemental_reference``
    重建包配置，保证补件（index_daily/financial/limit_pool）在两条入口路径都不丢。
    自己组装配置时，若某泳道 required 数据集只在补件 run 而未进主包，先尝试合入；合不上则显式阻断
    并写进 ``blocked_batches`` / ``missing_required_datasets``，不得静默消失（2026-11-20 直接原因）。
    """
    from .producer_runtime import (
        _historical_publication_block,
        publish_market_input_pack_from_stage,
    )

    # 在读取快照、构建质量包和异常收据写入之前阻断生产历史发布。
    blocked = _historical_publication_block(stage, config or {})
    if blocked is not None:
        return blocked
    supplemental_evidence = (
        {"supplemental_phase": dict(supplemental_phase)} if supplemental_phase is not None else {}
    )
    try:
        original = dict(stage)
        if stage.get("status") == "SKIPPED_NO_GAPS":
            market = daily_market_inputs_from_state(str(_state_home()), today=business_day)
            original = json.loads(
                Path(market.evidence["import_receipt"]["path"]).read_text(encoding="utf-8")
            )
            original.update(
                daily_market_input=market.evidence["input_path"],
                daily_market_sha256=market.evidence["input_sha256"],
            )
        options = (
            config
            if config is not None
            else build_daily_pack_config(
                original, business_day, supplemental_reference=supplemental_reference
            )
        )
        # 显式 config/补件引用代表调用方已决定包构成，这里只补缺口证据、不重建。
        from .financial_supplement import merge_sealed_supplement, unmerged_supplement

        gap = (
            unmerged_supplement(options, business_day)
            if config is None and supplemental_reference is None
            else None
        )
        merge: dict[str, Any] | None = None
        if gap is not None:
            options, merge = merge_sealed_supplement(options, original, business_day, gap)
        publication_config = {**options, **supplemental_evidence}
        if gap is not None and merge is not None:
            publication_config["supplement_gap"] = {**gap, **merge}
        return publish_market_input_pack_from_stage(
            original,
            business_day,
            config=publication_config,
        )
    except Exception as exc:
        infra = (
            infrastructure_failure(exc, operation="daily_pack")
            if is_infrastructure_error(exc)
            else None
        )
        blocked = {
            "status": "BLOCKED",
            "rc": 2,
            "preserve_previous": True,
            "executable_set": [],
            "error": str(exc),
            "business_day": business_day.isoformat(),
            **(
                {
                    "error": infra["error"],
                    "error_kind": INFRASTRUCTURE,
                    "infra_error": infra["infra_error"],
                }
                if infra is not None
                else {}
            ),
        }
        try:
            home = _state_home()
        except ValueError:
            return blocked
        return record_publication_failure(
            home / "market-input-pack-switch.json",
            home / "market-input-pack-heartbeat.json",
            business_day=business_day.isoformat(),
            error=str(exc),
            now=dt.datetime.now(dt.UTC),
            metadata={
                **publication_call_identity(str(stage.get("run_id", ""))),
                **supplemental_evidence,
            },
            exception=exc,
            operation="daily_pack",
        )


def record_daily_pack_result(
    result: dict[str, Any],
    stage: Mapping[str, Any],
    business_day: dt.date,
    *,
    config: Mapping[str, Any] | None = None,
    supplemental_reference: Mapping[str, Any] | None = None,
    supplemental_phase: Mapping[str, Any] | None = None,
) -> None:
    """共享日线阶段结果与包发布结果保持独立，分钟线失败不抹去日线证据。"""
    result["stats"]["private_daily"] = stage
    if stage.get("status") not in {"IMPORTED", "SKIPPED_NO_GAPS"}:
        result["degraded"] = True
        result["message"] += f"; 私有日线阶段失败: {stage.get('error')}"
    pack = publish_daily_pack(
        stage,
        business_day,
        config=config,
        supplemental_reference=supplemental_reference,
        supplemental_phase=supplemental_phase,
    )
    result["stats"]["market_input_pack"] = pack
    # 同调用发布收据经既有心跳白名单透传；旧包/失败仍保留失败身份，不能冒充成功。
    result["stats"]["market_input"] = dict(pack)
    if pack.get("status") != "PASS":
        result["degraded"] = True
        result["message"] += f"; MarketInputPack producer 阻断: {pack.get('error', 'BLOCKED')}"
        # 基础设施错误必须自带机器可读判据进批心跳：只留 message 里的自然语言，
        # watchdog 就只能看到 degraded=true（「批次降级」），路径故障继续被读成
        # 业务缩水。业务拒绝不带这两个键，心跳形状不变。
        infra = pack.get("infra_error")
        if pack.get("error_kind") == INFRASTRUCTURE or isinstance(infra, Mapping):
            result["stats"]["market_input_pack_infra_error"] = True
            result["stats"]["market_input_pack_error"] = (
                dict(infra)
                if isinstance(infra, Mapping)
                else {"message": str(pack.get("error", ""))}
            )
        return
    # PASS 不等于无缩水，但**不得把成功同步变成失败重跑**（2026-11-16 P1-1 回归）：
    # 批结果 degraded 会被 run_batch 映射成 rc=1 ⇒ task_runner 记 failed ⇒ 16:05
    # 整批重跑；而包本身已按 PASS/rc=0 发布了可执行泳道。故缩水改用独立 stats 键
    # 表达（rc 仍 0、批心跳 degraded=false），发布收据/包心跳自身仍保留
    # degraded=true，消费侧按可执行集合自行裁剪。
    # 降级判据与字段归一的**唯一实现**是 ``publication_projection.publication_state``（同一
    # 函数服务发布回执 / 调度调用 / 批统计），此处只做映射，不写第二份归一。
    # ``degraded_batches`` 里有名字只说明「这些泳道本轮没有可执行依据」，分批采集的
    # 包天然如此 ⇒ 降级只认 ``degraded``（显式声明或 ``excluded_inputs`` 非空），
    # 否则每个正常包都会置位、watchdog 天天报降级（2026-11-16 回归）。
    state = publication_state(pack)
    if not state["degraded"]:
        return
    executable_set = state["executable_set"]
    degraded_batches = state["degraded_batches"]
    missing_inputs = sorted(state["excluded_inputs"])
    result["stats"]["market_input_pack_degraded"] = True
    # sync 批的 ``executable_set`` 是**包级**可执行泳道集；lane 批里同名字段
    # 表示「本次单批是否被执行」。两者都由发布侧同一字段派生，不另设键名。
    result["stats"]["executable_set"] = executable_set
    result["stats"]["degraded_batches"] = degraded_batches
    result["message"] += (
        f"; MarketInputPack 降级发布: 可执行 {','.join(executable_set) or '-'}; "
        f"不可执行批次 {','.join(degraded_batches) or '-'}; "
        f"缺失输入 {','.join(missing_inputs) or '-'}"
    )


def _recover_manual_first_publication(
    attempt: Mapping[str, Any], business_day: dt.date, now: dt.datetime
) -> Mapping[str, Any] | None:
    """仅恢复本次失败时已核验且仍生效的同日人工首版。"""
    if (
        attempt.get("project_invocation_id") is not None
        or attempt.get("previous_publication_verified") is not True
    ):
        return None
    from .caller import PUBLICATION_RECEIPT

    current = read_current_pack_publication(
        _state_home() / PUBLICATION_RECEIPT,
        business_day=business_day.isoformat(),
        now=now,
    )
    if (
        current is None
        or current.get("project_invocation_id") is not None
        or current.get("new_pack_sha256") != attempt.get("previous_pack_sha256")
    ):
        return None
    return current


__all__ = [
    "build_daily_pack_config",
    "publish_daily_pack",
    "record_daily_pack_result",
    "seal_official_auxiliary_capture",
]
