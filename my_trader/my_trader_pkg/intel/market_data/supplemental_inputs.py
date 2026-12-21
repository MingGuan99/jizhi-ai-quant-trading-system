"""补件采集、独立封存与生产包接线；不下载、不推进日线水位。"""

from __future__ import annotations

import datetime as dt
import faulthandler
import json
import logging
import math
import os
import subprocess
import sys
import tempfile
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.lakehouse_market import daily_market_inputs, daily_market_inputs_from_state
from my_trader_pkg.market.data_quality import QualityRunStore
from my_trader_pkg.research.dataset_manifest import build_manifest

from .collection_snapshot import build_collection_snapshot
from .daily_inputs import (
    _quality,
    _state_home,
    _write_new,
    record_daily_pack_result,
)
from .financial_inputs import build_financial_inputs
from .index_inputs import build_index_inputs
from .limit_inputs import INDUSTRY_DATASET
from .pack import MarketInputPack, file_sha256
from .provider import validate_provider_binding
from .supplemental_industry import build_industry_specs, build_limit_specs
from .supplemental_industry import capture_sw1_industry, merge_failed_sectors

# 读侧重核（原件、质量运行与 manifest/collection 绑定）已拆至 supplemental_receipts；
# 这里保持同名再导出，外部导入面（phase_proof / phase_resume / daily_inputs /
# historical_supplement / tests）不变。
from .supplemental_receipts import (
    SEAL_ROOT,
    SUPPLEMENT_DATASETS,
    _import_quality_run,
    _read_ref,
    _supplement_day_root,
    read_supplemental_inputs,
    sealed_supplement_gap,
)

logger = logging.getLogger(__name__)

# 生产包补件接线的固定口径：历史主源必须显式 fill_data=False（见 validate_provider_binding）。
PROVIDER_PROFILE: dict[str, Any] = {
    "provider_id": "miniquote_xtdata_history",
    "source_kind": "miniquote_xtdata_history",
    "fill_data": False,
    "price_basis": "none",
}
# 采集/封存各自独立子目录；封存根不得落在原导入或 capture 目录内（由封存实现自检）。
CAPTURE_ROOT = "market-input-supplement-capture"
# 补件 SDK 读取硬限（秒）：沿用行情同步模块的 faulthandler 有界兜底范式。
SUPPLEMENTAL_TIMEOUT_S = 900
_FINANCIAL_TREE_CLEANUP_S = 5.0
# 财务补件两段预算（2026-11-24 UP-01）：「采集+封存」与「构建+发布」分段。
# 11-23 现场：封存后整包重建约 155 秒，人工预算只剩约 5 秒 ⇒ 构建完成即越窗 MISSED。
# 人工批复预算 = 采集硬限 + 回收 + 构建段预留；构建段开工前剩余须 ≥ 下限，否则不开工。
FINANCIAL_BUILD_RESERVE_S = 300.0
FINANCIAL_BUILD_MIN_S = 180.0
_IMPORTED_STATUSES = frozenset({"IMPORTED", "SKIPPED_NO_GAPS"})


class _FinancialWindowExpired(TimeoutError):
    """本调用的财务补件窗口已关闭。"""


def _market(stage: Mapping[str, Any], day: dt.date) -> Any:
    market = daily_market_inputs(
        stage.get("daily_market_input", ""), stage.get("daily_market_sha256", ""), today=day
    )
    evidence = market.evidence
    if (
        stage.get("status") != "IMPORTED"
        or stage.get("run_id") != evidence["producer_run_id"]
        or evidence["source_cutoff"] != day.isoformat()
    ):
        raise ValueError("补件必须绑定同日成功导入的固定快照")
    return market


def _output(root: Path, prefix: str | None) -> Path:
    if not root.is_absolute():
        raise ValueError("补件输出目录必须是绝对路径")
    # 后缀只取 8 位 hex（32bit），与 historical_supplement._output 同口径：目录名会作为
    # producer_run_id 再拼进采集快照文件名（``<type>-<stamp>-<run>.json``），位宽在这条
    # 路径上放大两次；文件名之上还要再叠 atomic_write_json 的 ``.tmp.<pid>.<tid>``。
    # 门禁长 TEMP（55 字符）+ pytest 临时目录 + 生产根 ``market-input-supplement-runs``
    # 下实测：32 位 301 字符、12 位 261 字符，均越过 MAX_PATH=260；8 位压到 253 字符。
    # 唯一性由 exist_ok=False 与 overwrite=False 兜底，不依赖位宽。
    suffix = uuid4().hex[:8]
    result = root / (f"{prefix}-{suffix}" if prefix else suffix)
    result.mkdir(parents=True, exist_ok=False)
    return result


def _seal_output(root: Path, business_day: dt.date) -> tuple[Path, str]:
    """封存目录与 run 身份：按业务日归档到 ``d/YYYYMMDD/<8hex>``（UP-N06）。

    日期、短目录和分隔符共 19 字符，沿用原平铺 ``supplement-<8hex>`` 的路径预算；
    run 身份含业务日，跨日出现相同随机后缀也不会混淆。旧平铺目录仍由读取端回退发现。
    """
    day_root = _supplement_day_root(root, business_day)
    output = _output(day_root, None)
    return output, f"{day_root.name}-{output.name}"


def _collection_cross_day(business_day: dt.date, observed: dt.datetime) -> bool:
    """补件可跨北京零点: 只允许业务日本日或次日凌晨, 更早/更晚一律拒绝.

    跨日采集是**晚到补件**, 必须按历史可得时点显式标注, 不能伪装成当日截面。
    """
    lag_days = (observed.astimezone(CN_TZ).date() - business_day).days
    if lag_days < 0:
        raise ValueError("补件采集时间早于业务日；禁止给旧资料盖当日戳")
    if lag_days > 1:
        raise ValueError("补件采集时间晚于业务日次日；禁止给旧资料盖当日戳")
    return lag_days == 1


def capture_sdk_supplemental_inputs(
    xtdata: Any,
    business_day: dt.date,
    *,
    symbols: Sequence[str],
    calendars: Mapping[str, Any],
    provider_profile: Mapping[str, Any],
    output_root: Path,
    datasets: Sequence[str] = ("index_daily", "financial"),
    index_bars: int = 274,
    check_financial_budget: Callable[[], None] | None = None,
    industry_by_code: Mapping[str, str] | None = None,
    failed_sectors: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """唯一 writer 显式注入已连接 SDK；只读并封存本次返回，不隐式连源或补数。

    来源证据如实记录显式 provider 配置、SDK 文件及本进程，本入口不声称完成
    OS 端点归属验证。财务读取复用 LT 四表解析与 BC 公积金 PIT 原语，原始表
    另存以供复核。调用者须在外层设置有界超时；指数缺窗异常携带 start/end。
    """
    _, source_kind, _, profile = validate_provider_binding(provider_profile)
    if source_kind != "miniquote_xtdata_history":
        raise ValueError("补件只读采集仅允许已选定 MiniQuote 历史主源")
    wanted = set(datasets)
    if not wanted or wanted - {"index_daily", "financial"}:
        raise ValueError("只允许显式采集指数日线和财务补件")
    if not symbols or len(set(symbols)) != len(symbols):
        raise ValueError("补件证券集合为空或重复")
    industry = dict(industry_by_code or {})
    if industry and (
        any(
            not isinstance(key, str) or not isinstance(value, str) or not value
            for key, value in industry.items()
        )
        or not set(industry).issubset(symbols)
    ):
        raise ValueError("补件行业归属必须是非空行业名且证券不越界")
    observed = dt.datetime.now(CN_TZ)
    cross_day = _collection_cross_day(business_day, observed)
    output = _output(output_root, "sdk-supplement")
    sdk_path = Path(str(xtdata.__file__ if hasattr(xtdata, "__file__") else ""))
    source = _write_new(
        output / "source.json",
        {
            "provider_profile": profile,
            "source_kind": source_kind,
            "source_observed_at": observed.isoformat(),
            "business_day": business_day.isoformat(),
            "collection_cross_day": cross_day,
            "collection_lag_days": 1 if cross_day else 0,
            "client_pid": os.getpid(),
            "sdk_file": str(sdk_path),
            "sdk_sha256": file_sha256(sdk_path) if sdk_path.is_file() else None,
            "endpoint_identity": "NOT_ASSERTED",
            "symbols": list(symbols),
        },
    )
    specs: dict[str, Any] = {}
    statuses: dict[str, Any] = {}
    if "index_daily" in wanted:
        from my_trader_pkg.intel.market_data_sync import _INDEX_SYMBOLS

        try:
            specs.update(
                build_index_inputs(
                    xtdata,
                    business_day,
                    symbols=_INDEX_SYMBOLS,
                    provider_profile=profile,
                    observed_at=observed,
                    calendars=calendars,
                    bars_per_symbol=index_bars,
                    historical_available_at=observed if cross_day else None,
                )
            )
        except Exception as exc:
            statuses["index_daily"] = {
                "status": "BLOCKED",
                "error": str(exc),
                "missing_start": getattr(exc, "start", None),
                "missing_end": getattr(exc, "end", None),
            }
    if "financial" in wanted:
        from my_trader_pkg.intel.bc.market_loader import jgjj_pit_rows
        from my_trader_pkg.intel.lt import factors

        try:
            start = (business_day - dt.timedelta(days=factors.days_in_years(4))).strftime("%Y%m%d")
            end = business_day.strftime("%Y%m%d")
            raw: dict[str, Any] = {}
            for offset in range(0, len(symbols), factors._BATCH):
                if check_financial_budget is not None:
                    check_financial_budget()
                result = xtdata.get_financial_data(
                    list(symbols[offset : offset + factors._BATCH]),
                    table_list=list(factors._FIN_TABLES),
                    start_time=start,
                    end_time=end,
                    report_type="announce_time",
                )
                if not isinstance(result, dict):
                    raise ValueError("财务 SDK 返回不是官方证券/表映射")
                raw.update(result)
            if check_financial_budget is not None:
                check_financial_budget()
            # 原始官方表另存；JSON null 保留缺值，不变成零。
            raw_ref = _write_new(
                output / "financial-raw.json",
                {
                    sym: {
                        table: frame.astype(object).where(frame.notna(), None).to_dict("split")
                        for table, frame in tables.items()
                        if frame is not None
                    }
                    for sym, tables in raw.items()
                },
            )
            history: dict[str, list[dict[str, Any]]] = {}
            factors._store_financial(
                raw, {s.split(".")[0] for s in symbols}, history, as_of=business_day
            )
            # BC 原语只读同次原始表，避免第二次 SDK 查询得到另一截面。
            cached = SimpleNamespace(
                get_financial_data=lambda codes, **kwargs: {
                    sym: raw[sym] for sym in codes if sym in raw
                }
            )
            capital = jgjj_pit_rows(cached, list(symbols), start, end)
            specs.update(
                build_financial_inputs(
                    list(symbols),
                    business_day,
                    financial_loader=lambda codes, *, as_of: history,
                    jgjj_loader=lambda codes, *, as_of: capital,
                    source_evidence={
                        "provider_id": profile["provider_id"],
                        "source_kind": source_kind,
                        "producer_run_id": output.name,
                        "source_observed_at": observed.isoformat(),
                        "snapshot_business_day": business_day.isoformat(),
                        "source_reference": raw_ref,
                        **(
                            {
                                "historical_backfill": True,
                                "historical_available_at": observed.isoformat(),
                            }
                            if cross_day
                            else {}
                        ),
                    },
                )
            )
        except _FinancialWindowExpired:
            raise
        except Exception as exc:
            statuses["financial"] = {"status": "BLOCKED", "error": str(exc)}
    for name, spec in specs.items():
        spec["capability_evidence"]["capture_source_reference"] = source
        statuses[name] = {"status": "CAPTURED_NOT_QUALIFIED"}
    fs = dict(failed_sectors or {})
    return _write_new(
        output / "captured-inputs.json",
        {
            "business_day": business_day.isoformat(),
            "collection_cross_day": cross_day,
            "source_reference": source,
            "source_observed_at": observed.isoformat(),
            "datasets": specs,
            "statuses": statuses,
            # 显式传入（含空映射 = 已尝试但结果未知）才落键；未尝试的财务续采不带该键。
            **({"industry_by_code": industry} if industry_by_code is not None else {}),
            **({"failed_sectors": fs} if industry_by_code is not None else {}),
        },
    )


def seal_supplemental_inputs(
    stage: Mapping[str, Any],
    business_day: dt.date,
    *,
    output_root: Path,
    captured_reference: Mapping[str, Any] | None = None,
    captured_references: Sequence[Mapping[str, Any]] | None = None,
    invocation_id: str | None = None,
    parent_pack_sha256: str | None = None,
) -> dict[str, Any]:
    """逐份原件实检并封存补件；同数据集重复声明拒绝，不覆盖另一采集事实。"""
    if captured_reference is not None and captured_references is not None:
        raise ValueError("单份与多份 capture 引用参数不能同时指定")
    references = list(captured_references or [])
    if captured_reference is not None:
        references = [captured_reference]
    market = _market(stage, business_day)
    original = Path(market.evidence["input_path"]).resolve()
    protected = (original.parent, Path(market.evidence["source_manifest"]).resolve().parent)
    if any(output_root.resolve().is_relative_to(directory) for directory in protected):
        raise ValueError("补件不得写入原导入或 capture 目录")
    output, producer_run_id = _seal_output(output_root, business_day)
    store = QualityRunStore(output / "quality")
    observed = market.evidence["source_observed_at"]
    specs: dict[str, Any] = {}
    statuses: dict[str, Any] = {}
    captures = []
    capture_statuses = []
    claimed: set[str] = set()
    source_by_dataset: dict[str, Mapping[str, Any]] = {}
    industry_by_code: dict[str, str] | None = None
    industry_failures: dict[str, str] = {}
    industry_observed_at = ""
    # 先核全部原引用及冲突，再做昂贵的财务原表投影；失败不能以列表顺序覆盖。
    for capture_reference in references:
        captured = _read_ref(capture_reference)
        source = _read_ref(captured["source_reference"])
        clock = dt.datetime.fromisoformat(captured["source_observed_at"])
        clock_day = clock.astimezone(CN_TZ).date()
        cross_day = clock_day != business_day
        if (
            captured["business_day"] != business_day.isoformat()
            or source["business_day"] != business_day.isoformat()
            or clock.tzinfo is None
            or (clock_day - business_day).days not in (0, 1)
            or bool(source.get("collection_cross_day")) != cross_day
            or bool(captured.get("collection_cross_day")) != cross_day
            or clock > dt.datetime.now(dt.UTC)
            or source["source_observed_at"] != captured["source_observed_at"]
            or source["source_kind"] != "miniquote_xtdata_history"
            or source["symbols"] != market.codes
        ):
            raise ValueError("SDK 补件来源、业务日或股票集合与导入不一致")
        if set(captured["datasets"]) - {"index_daily", "financial"}:
            raise ValueError("SDK 补件声明了未允许的数据集")
        repeated = claimed.intersection(captured["datasets"])
        if repeated:
            raise ValueError(f"多份 capture 重复声明数据集，禁止覆盖: {sorted(repeated)}")
        raw_industry = captured.get("industry_by_code")
        if raw_industry is not None:
            if not isinstance(raw_industry, dict) or any(
                not isinstance(key, str) or not isinstance(value, str) or not value
                for key, value in raw_industry.items()
            ):
                raise ValueError("SDK 补件行业归属非法")
            if not set(raw_industry).issubset(market.codes):
                raise ValueError("SDK 补件行业归属证券越界")
            industry_failures = merge_failed_sectors(
                captured.get("failed_sectors"), industry_failures
            )
            if industry_by_code is None:
                industry_by_code = dict(raw_industry)
                # 跨北京零点的晚到补件按历史输入处理：不封存当前行业映射（历史包不带当前行业）。
                if not cross_day:
                    industry_observed_at = str(captured["source_observed_at"])
                    source_by_dataset[INDUSTRY_DATASET] = capture_reference
            elif industry_by_code != raw_industry:
                raise ValueError("SDK 补件行业归属不一致")
        claimed.update(captured["datasets"])
        captures.append((capture_reference, captured, source))
        capture_statuses.append(
            {"reference": dict(capture_reference), "statuses": captured["statuses"]}
        )
    for capture_reference, captured, source in captures:
        statuses.update(captured["statuses"])
        # 重新读原件、重跑真实校验后才可签发新质量；不能复用旧 checks 盖新时间。
        for name, captured_spec in captured["datasets"].items():
            try:
                checked = _recheck_sdk_input(name, captured_spec, source, market, business_day)
                checked[name]["capability_evidence"]["captured_reference"] = dict(capture_reference)
                source_by_dataset[name] = capture_reference
                specs.update(checked)
            except Exception as exc:
                failed = _quality(
                    store,
                    {"captured_reference": dict(capture_reference), "dataset": name},
                    {"original_data_revalidation": False},
                    require_pass=False,
                )
                statuses[name] = {
                    "status": "BLOCKED",
                    "error": str(exc),
                    "quality_run_id": failed["run_id"],
                }
    # 跨日补件不封存当前行业：涨停行与 industry_sw1 用同一判定，不能一边带行业一边判 MISSING。
    sealed_industry = industry_by_code if industry_observed_at else None
    sealed_failures = industry_failures if industry_observed_at else None
    try:
        specs.update(build_limit_specs(market, business_day, sealed_industry, sealed_failures))
    except Exception as exc:
        quality = _quality(
            store,
            {"input_sha256": market.evidence["input_sha256"]},
            {"limit_window": False},
            require_pass=False,
        )
        statuses["limit_pool"] = {
            "status": "BLOCKED",
            "error": str(exc),
            "quality_run_id": quality["run_id"],
        }
    if sealed_industry is not None:
        # 全市场申万一级映射独立封存（R1）；与涨停行业同一份采集，失败只让本数据集缺席。
        try:
            specs.update(
                build_industry_specs(
                    market, business_day, sealed_industry, industry_observed_at, sealed_failures
                )
            )
        except ValueError as exc:
            statuses[INDUSTRY_DATASET] = {"status": "BLOCKED", "error": str(exc)}
    source_ref = _read_ref({"path": str(original), "sha256": market.evidence["input_sha256"]})
    as_of = dt.datetime.now(dt.UTC).isoformat()
    datasets = {}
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
            capture_run_id=producer_run_id,
            source_service_version="supplemental-inputs-v1",
            source_observed_at=spec.get("source_observed_at", observed),
            available_at=as_of,
            as_of=as_of,
            calendar_version=source_ref["official_calendar"]["sha256"],
            security_master_version=source_ref["official_stock_list"]["sha256"],
            adjustment_policy="none",
            partitions=[
                {"path": f"{name}.json", "rows": len(payload), "sha256": reference["sha256"]}
            ],
            quality_state="valid",
            quality_report_ref=quality["run_id"],
            lineage_parent_ids=[
                market.evidence["input_sha256"],
                *([source_by_dataset[name]["sha256"]] if name in source_by_dataset else []),
            ],
            pit_status="unknown",
        )
        collection = build_collection_snapshot(
            output / "collection",
            artifact_type=name,
            artifact_schema_version=1,
            producer_id="miniquote_xtdata_history",
            producer_run_id=producer_run_id,
            business_day=business_day,
            as_of=as_of,
            cutoff_id="afterclose",
            source_kind="miniquote_xtdata_history",
            payload=payload,
            quality_store=store,
            quality_run_id=quality["run_id"],
            bridge={"daily_snapshot_sha256": market.evidence["input_sha256"]},
        )
        datasets[name] = {
            **{key: value for key, value in spec.items() if key != "payload"},
            "reference": reference,
            "manifest_ref": _write_new(output / f"{name}-manifest.json", manifest.to_mapping()),
            "quality_run_id": quality["run_id"],
            "collection_receipt": collection,
        }
    receipt = {
        "business_day": business_day.isoformat(),
        "status": "SEALED_SUPPLEMENTAL",
        "daily_snapshot_sha256": market.evidence["input_sha256"],
        "producer_run_id": producer_run_id,
        "quality_store": str(output / "quality"),
        "capture_statuses": capture_statuses,
        "datasets": datasets,
        "statuses": statuses,
        "pack_status": "NOT_PUBLISHED",
        "preserve_previous": True,
        "executable_set": [],
    }
    if invocation_id is not None or parent_pack_sha256 is not None:
        receipt["phase_identity"] = {
            "invocation_id": invocation_id,
            "daily_stage_run_id": market.evidence["producer_run_id"],
            "daily_snapshot": {"path": str(original), "sha256": market.evidence["input_sha256"]},
            "parent_pack_sha256": parent_pack_sha256,
        }
    return {**receipt, "reference": _write_new(output / "supplemental-receipt.json", receipt)}


def _recheck_sdk_input(
    name: str, spec: Mapping[str, Any], source: Mapping[str, Any], market: Any, day: dt.date
) -> dict[str, Any]:
    """从不可变原件重算投影及内容检查，不触 SDK，不延长原观察时点。"""
    import pandas as pd

    clock = dt.datetime.fromisoformat(source["source_observed_at"])
    if spec["source_observed_at"] != clock.isoformat():
        raise ValueError("补件观察时点与采集原件不一致")
    if name == "index_daily":
        from my_trader_pkg.intel.market_data_sync import _INDEX_SYMBOLS

        frame = pd.DataFrame(spec["payload"])
        groups = {
            symbol: rows.set_index("date").drop(columns="symbol")
            for symbol, rows in frame.groupby("symbol")
        }
        frozen = SimpleNamespace(
            get_market_data_ex=lambda fields, codes, **kwargs: {
                sym: groups[sym].copy() for sym in codes if sym in groups
            }
        )
        evidence = spec.get("capability_evidence") or {}
        historical_raw = evidence.get("historical_available_at")
        historical = (
            dt.datetime.fromisoformat(str(historical_raw).replace("Z", "+00:00"))
            if historical_raw
            else None
        )
        return build_index_inputs(
            frozen,
            day,
            symbols=_INDEX_SYMBOLS,
            provider_profile=source["provider_profile"],
            observed_at=clock,
            calendars=market.calendars,
            bars_per_symbol=spec["coverage"]["bars_per_symbol"],
            historical_available_at=historical,
        )
    from my_trader_pkg.intel.bc.market_loader import jgjj_pit_rows
    from my_trader_pkg.intel.lt import factors

    evidence = spec["capability_evidence"]
    raw_json = _read_ref(evidence["source_reference"])
    raw = {
        sym: {table: pd.DataFrame(**split) for table, split in tables.items()}
        for sym, tables in raw_json.items()
    }
    history: dict[str, list[dict[str, Any]]] = {}
    factors._store_financial(raw, {s.split(".")[0] for s in market.codes}, history, as_of=day)
    cached = SimpleNamespace(
        get_financial_data=lambda codes, **kwargs: {sym: raw[sym] for sym in codes if sym in raw}
    )
    start = (day - dt.timedelta(days=factors.days_in_years(4))).strftime("%Y%m%d")
    capital = jgjj_pit_rows(cached, market.codes, start, day.strftime("%Y%m%d"))
    return build_financial_inputs(
        market.codes,
        day,
        financial_loader=lambda codes, *, as_of: history,
        jgjj_loader=lambda codes, *, as_of: capital,
        source_evidence=evidence,
    )


def _skipped_report(status: str, error: str) -> dict[str, Any]:
    return {
        "status": status,
        "reference": None,
        "datasets": [],
        "capture": None,
        "capture_statuses": {},
        "sealed_statuses": {},
        "error": error,
    }


def imported_stage(stage: Mapping[str, Any], business_day: dt.date) -> Mapping[str, Any]:
    """补件只认同日成功导入原件；无缺口阶段本身不带原件引用，按日线水位复原。"""
    if stage.get("status") != "SKIPPED_NO_GAPS":
        return stage
    market = daily_market_inputs_from_state(str(_state_home()), today=business_day)
    original = json.loads(
        Path(market.evidence["import_receipt"]["path"]).read_text(encoding="utf-8")
    )
    original.update(
        daily_market_input=market.evidence["input_path"],
        daily_market_sha256=market.evidence["input_sha256"],
    )
    return original


def capture_supplemental_inputs(
    xtdata: Any,
    stage: Mapping[str, Any],
    business_day: dt.date,
    *,
    datasets: Sequence[str] = ("index_daily", "financial"),
    invocation_id: str | None = None,
) -> dict[str, Any]:
    """只读采集并封存 index_daily / financial / limit_pool；失败收敛为 BLOCKED 报告。

    不另写取数：SDK 只读采集复用 :func:`capture_sdk_supplemental_inputs`；涨停池由
    :func:`seal_supplemental_inputs` 内既有的 ``build_limit_inputs`` 从同一固定日线
    原件封存。``reference`` 仅在封存成功时给出，调用方据此并入生产包。
    """
    from my_trader_pkg.intel.market_data_sync import _arm_faulthandler

    report = _skipped_report("BLOCKED", "")
    report["requested_datasets"] = sorted({"limit_pool", *datasets})
    started = clock.perf_sec()
    armed = _arm_faulthandler(SUPPLEMENTAL_TIMEOUT_S)
    try:
        home = _state_home()
        imported = imported_stage(stage, business_day)
        market = daily_market_inputs(
            imported.get("daily_market_input", ""),
            imported.get("daily_market_sha256", ""),
            today=business_day,
        )
        # 证券集合必须与导入原件逐码一致（封存侧按该身份复核），不得另用 SDK 清单。
        # 结果未知（RPC 超时）记空映射：封存为 industry_sw1=UNAVAILABLE，不冒充「没采」。
        industry_by_code, failed_sectors = capture_sw1_industry(market, xtdata)
        captured = capture_sdk_supplemental_inputs(
            xtdata,
            business_day,
            symbols=list(market.codes),
            calendars=market.calendars,
            provider_profile=PROVIDER_PROFILE,
            output_root=home / CAPTURE_ROOT,
            datasets=datasets,
            industry_by_code=industry_by_code,
            failed_sectors=failed_sectors,
        )
        document = json.loads(Path(captured["path"]).read_text(encoding="utf-8"))
        report["capture"], report["capture_statuses"] = captured, document.get("statuses", {})
        # P-1: 跨北京零点的晚到补件按历史可得时点标注，调用方须据此降级为历史输入。
        report["collection_cross_day"] = bool(document.get("collection_cross_day"))
        if report["collection_cross_day"]:
            report["historical_backfill"] = True
        # 同一次采集同时封存涨停池；单个数据集 BLOCKED 只让该数据集缺席。
        sealed = seal_supplemental_inputs(
            imported,
            business_day,
            output_root=home / SEAL_ROOT,
            captured_reference=captured,
            invocation_id=invocation_id,
        )
    except Exception as exc:
        report["error"] = str(exc)
        logger.warning("行情补件采集/封存失败，主包按缺失补件降级: %s", exc)
        return report
    finally:
        if armed:
            faulthandler.cancel_dump_traceback_later()
        report["elapsed_s"] = round(clock.perf_sec() - started, 3)
    report.update(
        status="SEALED",
        reference=sealed["reference"],
        datasets=sorted(sealed.get("datasets") or {}),
        sealed_statuses=dict(sealed.get("statuses") or {}),
    )
    return report


def _current_first_pack(approved: Mapping[str, Any], day: dt.date, home: Path) -> Mapping[str, Any]:
    """只读核同一个已生效的发布收据和原包字节。"""
    from .caller import PUBLICATION_RECEIPT

    current = json.loads((home / PUBLICATION_RECEIPT).read_bytes())
    keys = (
        "status",
        "rc",
        "business_day",
        "cutoff_id",
        "target_path",
        "new_pack_sha256",
        "producer_run_id",
        "project_invocation_id",
        "supplemental_phase",
    )
    if (
        any(current.get(key) != approved.get(key) for key in keys)
        or approved.get("status") != "PASS"
        or approved.get("rc") != 0
        or approved.get("business_day") != day.isoformat()
        or approved.get("cutoff_id") != "afterclose"
    ):
        raise ValueError("财务补件要求当前同日盘后批准的首版")
    target = Path(approved["target_path"])
    digest = approved["new_pack_sha256"]
    if not target.is_absolute() or not isinstance(digest, str) or not digest:
        raise ValueError("财务补件首版缺少固定包引用")
    return MarketInputPack.read(target, expected_sha256=digest).payload


def capture_financial_supplement(
    xtdata: Any,
    stage: Mapping[str, Any],
    business_day: dt.date,
    *,
    invocation_id: str | None,
    first_publication: Mapping[str, Any],
    remaining_seconds: Callable[[], float],
    first_reference: Mapping[str, Any] | None = None,
    first_invocation_id: str | None = None,
) -> dict[str, Any]:
    """用首版原件续封财务补件，供同一发布入口按父包摘要提交。

    调用方按原调度截止或人工当日预算提供剩余秒数。原生 SDK 若堵在单次调用内，须由
    调用方在独立进程监督退出，本函数在批次、封存和交接边界拒绝超窗结果。
    """
    from .phase_proof import first_financial_sources

    report = _skipped_report("BLOCKED", "")
    started = clock.perf_sec()
    try:
        budget = remaining_seconds()
        if not math.isfinite(budget) or budget <= 0:
            raise _FinancialWindowExpired("财务补件预算不足")
        deadline = started + min(budget, SUPPLEMENTAL_TIMEOUT_S)

        def check_budget() -> None:
            left = remaining_seconds()
            if not math.isfinite(left) or left <= 0 or clock.perf_sec() >= deadline:
                raise _FinancialWindowExpired("财务补件预算已用尽")

        home = _state_home()
        imported = imported_stage(stage, business_day)
        market = _market(imported, business_day)
        first_pack = _current_first_pack(first_publication, business_day, home)
        first_captures, accepted = first_financial_sources(
            first_pack,
            first_publication,
            market,
            business_day,
            first_invocation_id or invocation_id,
            first_reference,
        )
        check_budget()
        captured = capture_sdk_supplemental_inputs(
            xtdata,
            business_day,
            symbols=list(market.codes),
            calendars=market.calendars,
            provider_profile=PROVIDER_PROFILE,
            output_root=home / CAPTURE_ROOT,
            datasets=("financial",),
            check_financial_budget=check_budget,
        )
        statuses = _read_ref(captured)["statuses"]
        report.update(capture=captured, capture_statuses=statuses)
        if statuses["financial"]["status"] != "CAPTURED_NOT_QUALIFIED":
            raise ValueError(statuses["financial"]["error"])
        check_budget()
        parent = first_publication["new_pack_sha256"]
        sealed = seal_supplemental_inputs(
            imported,
            business_day,
            output_root=home / SEAL_ROOT,
            captured_references=[*first_captures, captured],
            invocation_id=invocation_id,
            parent_pack_sha256=parent,
        )
        report["sealed_statuses"] = sealed["statuses"]
        datasets = sealed["datasets"]
        if "financial" not in datasets:
            raise ValueError("财务补件未通过封存质量")
        for name, digest in accepted.items():
            if datasets.get(name, {}).get("reference", {}).get("sha256") != digest:
                raise ValueError(f"财务补件改变首版已批准的数据集: {name}")
        _current_first_pack(first_publication, business_day, home)
        check_budget()
        report.update(
            status="SEALED",
            reference=sealed["reference"],
            datasets=sorted(datasets),
            parent_pack_sha256=parent,
        )
    except _FinancialWindowExpired as exc:
        report.update(status="MISSED", error=str(exc))
    except Exception as exc:
        report["error"] = str(exc)
        logger.warning("财务补件未形成后续版本: %s", exc)
    finally:
        report["elapsed_s"] = round(clock.perf_sec() - started, 3)
    return report


def _run_financial_capture_request(request_path: str, result_path: str) -> None:
    """子进程只采集和封存，未获发布权。"""
    request = json.loads(Path(request_path).read_bytes())
    deadline = dt.datetime.fromisoformat(request["deadline"])

    def remaining_seconds() -> float:
        return (deadline - dt.datetime.now(dt.UTC)).total_seconds()

    if remaining_seconds() <= 0:
        result = _skipped_report("MISSED", "财务工序启动前窗口已关闭")
    else:
        # 本函数跑在独立子进程里：run_batch 入口那次 ensure_xtdata_ini() 只改父进程内存里的
        # xtdatacenter 配置指针，子进程不继承。中文安装路径下连接前须在本进程再修补一次，
        # 否则财务补件一律「无法连接xtquant服务」（2026-11-19 对照实验根因）。
        from my_trader_pkg.adapters.xtquant import ensure_xtdata_ini

        ensure_xtdata_ini()
        from xtquant import xtdata

        result = capture_financial_supplement(
            xtdata,
            request["stage"],
            dt.date.fromisoformat(request["business_day"]),
            invocation_id=request["invocation_id"],
            first_publication=request["first_publication"],
            remaining_seconds=remaining_seconds,
            first_reference=request["first_reference"],
            first_invocation_id=request.get("first_invocation_id"),
        )
    _write_new(Path(result_path), result)


def _manual_financial_deadline(now: dt.datetime, business_day: dt.date) -> dt.datetime:
    """人工批复：采集硬限 + 回收 + 「构建+发布」段预留，截止不越过北京时间业务日。"""
    day_end = dt.datetime.combine(business_day + dt.timedelta(days=1), dt.time(), CN_TZ)
    return min(
        day_end,
        now
        + dt.timedelta(
            seconds=SUPPLEMENTAL_TIMEOUT_S + _FINANCIAL_TREE_CLEANUP_S + FINANCIAL_BUILD_RESERVE_S
        ),
    )


def capture_financial_supervised(
    stage: Mapping[str, Any],
    business_day: dt.date,
    *,
    invocation_id: str | None,
    first_publication: Mapping[str, Any],
    execution_deadline: dt.datetime,
    first_reference: Mapping[str, Any],
    first_invocation_id: str | None = None,
) -> dict[str, Any]:
    """只在已归属整树下启动原生 SDK，回收不明时拒绝使用子进程结果。"""
    from my_trader_pkg.common.proc_util import run_with_tree_timeout

    began = dt.datetime.now(dt.UTC)
    # 采集段不为构建段压缩（UP-01）：调度续办窗口只有 900 秒，采集实测 660–880 秒；压缩
    # 采集会连封存都做不成。封存件可供同日续办复用与 lt/mt 显式滞后路径，故「先封存」优先，
    # 构建段是否开工由 finish_financial_supplement 在构建前按剩余时间判定。
    capture_deadline = min(
        execution_deadline - dt.timedelta(seconds=_FINANCIAL_TREE_CLEANUP_S),
        began + dt.timedelta(seconds=SUPPLEMENTAL_TIMEOUT_S),
    )
    tree: dict[str, object] = {"status": "NOT_STARTED"}
    if capture_deadline <= began:
        return {
            **_skipped_report("MISSED", "财务补件预算不足以安全启动并回收子进程"),
            "not_started": True,
        }
    try:
        with tempfile.TemporaryDirectory(prefix="financial-stage-", dir=_state_home()) as directory:
            request_path = Path(directory) / "request.json"
            result_path = Path(directory) / "result.json"
            _write_new(
                request_path,
                {
                    "stage": dict(stage),
                    "business_day": business_day.isoformat(),
                    "invocation_id": invocation_id,
                    "first_invocation_id": first_invocation_id,
                    "first_publication": dict(first_publication),
                    "first_reference": dict(first_reference),
                    "deadline": capture_deadline.isoformat(),
                },
            )
            timeout = (capture_deadline - dt.datetime.now(dt.UTC)).total_seconds()
            if timeout <= 0:
                return {**_skipped_report("MISSED", "财务补件启动预算不足"), "not_started": True}
            process = run_with_tree_timeout(
                [
                    sys.executable,
                    "-c",
                    (
                        "import sys; from my_trader_pkg.intel.market_data.supplemental_inputs "
                        "import _run_financial_capture_request; _run_financial_capture_request(*sys.argv[1:])"
                    ),
                    str(request_path),
                    str(result_path),
                ],
                timeout=timeout,
                timeout_grace_s=_FINANCIAL_TREE_CLEANUP_S,
                kill_on_normal_exit=True,
                tree_evidence=tree,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
            if tree.get("status") != "DRAINED" or tree.get("tree_drained") is not True:
                result = _skipped_report("UNKNOWN", "财务补件子树未证实退出")
            elif process.returncode != 0:
                result = _skipped_report("BLOCKED", f"财务补件子进程退出码 {process.returncode}")
            else:
                result = json.loads(result_path.read_bytes())
                if not isinstance(result, dict) or not isinstance(result.get("status"), str):
                    raise ValueError("财务补件子进程结果格式无效")
    except subprocess.TimeoutExpired:
        status = "MISSED" if tree.get("tree_drained") is True else "UNKNOWN"
        result = _skipped_report(status, "财务补件子进程超时")
    except (OSError, RuntimeError, ValueError, TypeError) as exc:
        status = "UNKNOWN" if tree.get("status") == "UNKNOWN" else "BLOCKED"
        result = _skipped_report(status, str(exc))
    result["tree_evidence"] = tree
    return result


def attach(
    result: dict[str, Any],
    stage: Mapping[str, Any],
    business_day: dt.date,
    xtdata: Any,
    injected: bool,
    config: Mapping[str, Any] | None,
    *,
    datasets: Sequence[str] = ("index_daily", "financial"),
    invocation_id: str | None = None,
    financial_after_minutes: bool = False,
) -> dict[str, Any]:
    """按「真 SDK + 同日成功导入 + 自建包配置」决定采集或如实降级，并发布生产包。

    补件只接在这三条前提同时成立时：外部 ``config`` 自带走线，注入桩与失败阶段
    不得用假 SDK 或空原件冒充真实补件。状态写入 ``stats.market_input_supplement``
    供机械追溯，任何失败都不阻断主包。
    """
    if config is not None:
        report = _skipped_report(
            "SKIPPED_EXTERNAL_CONFIG", "调用方已提供完整包配置，补件引用无处并入"
        )
    elif stage.get("status") not in _IMPORTED_STATUSES:
        report = _skipped_report(
            "SKIPPED_STAGE_UNAVAILABLE", "私有日线阶段未成功导入，无可绑定的补件原件"
        )
    elif injected:
        report = _skipped_report("SKIPPED_INJECTED_XTDATA", "注入 xtdata 桩，未触发真实补件采集")
    else:
        report = capture_supplemental_inputs(
            xtdata, stage, business_day, datasets=datasets, invocation_id=invocation_id
        )
        if (
            financial_after_minutes
            and invocation_id
            and "financial" not in report.get("requested_datasets", ())
            and report.get("status") == "SEALED"
            and report.get("reference")
        ):
            report["financial_plan"] = "AFTER_MINUTES"
    report.setdefault("requested_datasets", [])
    result.setdefault("stats", {})["market_input_supplement"] = report
    record_daily_pack_result(
        result,
        stage,
        business_day,
        config=config,
        supplemental_reference=report["reference"],
        supplemental_phase=report,
    )
    return report


__all__ = [
    "CAPTURE_ROOT",
    "SEAL_ROOT",
    "SUPPLEMENT_DATASETS",
    "attach",
    "capture_financial_supplement",
    "capture_sdk_supplemental_inputs",
    "capture_supplemental_inputs",
    "capture_financial_supervised",
    "imported_stage",
    "read_supplemental_inputs",
    "seal_supplemental_inputs",
    "sealed_supplement_gap",
]
