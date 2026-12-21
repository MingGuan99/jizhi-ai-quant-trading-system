"""MS/LT/MT 消费方输入就绪的只读证据。

本模块只回答“本次消费方在决策时刻是否握有可消费的真实输入物料”，
不写质量、不启动任务、不占用资源锁。三态语义：

- READY：必需物料已由权威只读入口验证，可在当前决策时刻消费；
- BLOCKED：物料存在但与业务日/来源/质量/可见性合同矛盾，或生产方已
  宣告完成而物料缺失；
- UNKNOWN：物料或完成证据尚未出现，既不能判定成功，也不能当成失败重试。

调用方（调度就绪分支）负责把三态映射为 ready/waiting/blocked；本模块不替代
调度窗口、资源锁或执行证明。计划任务的生产 pack 由 caller 的
resolve_scheduled_input 保证 purpose=production；本模块记录 purpose 并对
非 production/test 的包 fail-closed，便于只读排查与负向测试。
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import math
import sqlite3
from collections import Counter
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ, as_cn
from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.market_data.caller import scheduled_mt_pool_day
from my_trader_pkg.intel.market_data.errors import MarketInputError
from my_trader_pkg.intel.market_data.pack import MarketInputPack
from my_trader_pkg.intel.market_data.registry import get_batch_requirement
from my_trader_pkg.intel.market_data_sync import feed_freshness
from my_trader_pkg.intel.source_registry import read_recorded_heartbeat
from my_trader_pkg.intel.store import IntelStore, read_only_rows
from my_trader_pkg.intel.thermometer import read_thermo
from my_trader_pkg.market.data_quality import QualityRunStore

READY = "READY"
BLOCKED = "BLOCKED"
UNKNOWN = "UNKNOWN"

CONSUMER_BATCHES: dict[str, str] = {
    "ms_scan": "MS",
    "lt_scan": "LT",
    "mt_scan": "MT",
}
# 可选数据集被本消费方真实读取时才纳入逐行复核；未读取的可选件仍走 pack 质量闸。
CONSUMER_OPTIONAL_CONSUMED: dict[str, frozenset[str]] = {
    "MS": frozenset({"financial", "index_daily"}),
    "LT": frozenset({"financial"}),
    "MT": frozenset({"financial"}),
}
CONSUMER_MATERIALS: dict[str, tuple[str, ...]] = {
    "MS": ("pack", "universe", "thermometer", "zt_pool", "market_rows"),
    "LT": ("pack", "universe", "market_rows"),
    "MT": ("pack", "universe", "lhb", "market_rows"),
}
logger = logging.getLogger("intel.project_consumer_inputs")

_QUALITY_STATE_ENV = "MT_LAKEHOUSE_DAILY_STATE_DIR"
_LHB_SEAT_TABLES: tuple[str, ...] = ("lhb_seats", "lhb")


class ConsumerInputContractError(ValueError):
    """消费方输入合同缺失或不受支持；调用方应映射为 waiting/blocked。"""


def _entry(name: str, status: str, reason: str = "", **evidence: Any) -> dict[str, Any]:
    return {"name": name, "status": status, "reason": reason, "evidence": evidence}


def _aware(value: Any) -> dt.datetime | None:
    """把带时区的 ISO/RFC3339 字符串或 datetime 归一为 aware datetime。"""
    if isinstance(value, dt.datetime):
        return value if value.tzinfo is not None and value.utcoffset() is not None else None
    if not isinstance(value, str):
        return None
    parsed: dt.datetime | None = None
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        parsed = None
    if parsed is None or parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed


def _row_day(value: Any) -> dt.date | None:
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    if not isinstance(value, str):
        return None
    text = value.strip()
    parsed: dt.date | None = None
    try:
        if len(text) == 8 and text.isdigit():
            parsed = dt.date(int(text[:4]), int(text[4:6]), int(text[6:]))
        else:
            parsed = dt.date.fromisoformat(text[:10])
    except ValueError:
        parsed = None
    return parsed


def _heartbeat(cfg: IntelConfig, batch: str) -> Mapping[str, Any] | None:
    payload: Mapping[str, Any] | None = None
    try:
        payload = read_recorded_heartbeat(cfg.data_dir, batch)
    except (OSError, TypeError, ValueError):
        payload = None
    return payload if isinstance(payload, Mapping) else None


def _quality_store() -> QualityRunStore:
    state = env_str_raw(_QUALITY_STATE_ENV).strip()
    if not state or not Path(state).is_absolute():
        raise ConsumerInputContractError(
            f"{_QUALITY_STATE_ENV} 必须显式配置绝对路径，质量收据根由部署绑定"
        )
    return QualityRunStore(Path(state) / "market-input-quality")


def _open_store(cfg: IntelConfig) -> tuple[IntelStore | None, str]:
    try:
        return IntelStore.open_read_only(cfg.db_path), ""
    except (OSError, sqlite3.Error, ValueError) as exc:
        return None, str(exc)


def _universe_material(
    store: IntelStore | None, day: dt.date, now: dt.datetime
) -> tuple[dict[str, Any], list[str]]:
    if store is None:
        return _entry("universe", UNKNOWN, "intel 库不可读，无法确认同日可投域"), []
    try:
        rows = store.universe_rows(day)
    except (OSError, sqlite3.Error, ValueError) as exc:
        return _entry("universe", UNKNOWN, f"可投域读取失败: {exc}"), []
    if not rows:
        try:
            dates = store.universe_dates(limit=1)
        except (OSError, sqlite3.Error, ValueError):
            dates = []
        if dates and dates[-1] != day:
            return (
                _entry(
                    "universe",
                    BLOCKED,
                    f"可投域快照错日: latest={dates[-1]}, expected={day}",
                ),
                [],
            )
        return _entry("universe", UNKNOWN, "当日可投域快照尚未出现"), []
    try:
        summary = store.universe_summary(day)
    except (OSError, sqlite3.Error, ValueError) as exc:
        return _entry("universe", BLOCKED, f"可投域快照元数据不可消费: {exc}"), []
    if summary.get("available") is not True:
        return _entry("universe", BLOCKED, "可投域摘要声明不可用"), []
    if summary.get("degraded") is not False:
        return _entry("universe", BLOCKED, "可投域详情覆盖降级，质量未通过"), []
    if summary.get("calendar_degraded") is not False:
        return _entry("universe", BLOCKED, "可投域批级日历未确认"), []
    total = summary.get("total")
    investable = summary.get("investable_n")
    if type(total) is not int or total <= 0:
        return _entry("universe", BLOCKED, "可投域为空，不能当合法截面"), []
    if type(investable) is not int or investable <= 0:
        return _entry("universe", BLOCKED, "可投域无可投标的"), []
    snapshot_at = _aware(summary.get("snapshot_at"))
    if snapshot_at is None:
        return _entry("universe", BLOCKED, "可投域快照生成时刻缺失或缺少时区"), []
    if snapshot_at > now:
        return _entry("universe", BLOCKED, "可投域快照生成时刻晚于决策时刻"), []
    codes = [str(row["code"]) for row in rows if row.get("in_investable")]
    if not codes:
        return _entry("universe", BLOCKED, "可投域无可投标的"), []
    evidence = {
        "biz_date": summary.get("biz_date"),
        "total": total,
        "investable_n": investable,
        "coverage": summary.get("coverage"),
        "degraded": summary.get("degraded"),
        "calendar_confirmed": summary.get("calendar_confirmed"),
        "snapshot_at": snapshot_at.isoformat(),
        "codes": codes,
    }
    return _entry("universe", READY, "同日可投域质量通过", **evidence), codes


def _thermometer_material(cfg: IntelConfig, day: dt.date, now: dt.datetime) -> dict[str, Any]:
    payload = read_thermo(cfg, day)
    path = cfg.thermo_dir / f"thermo_{day.strftime('%Y%m%d')}.json"
    if payload is not None:
        if payload.get("ok") is not True:
            return _entry("thermometer", BLOCKED, "当日温度计读数 ok=false")
        if payload.get("date") != day.isoformat():
            return _entry("thermometer", BLOCKED, "当日温度计读数日期不符")
        try:
            available = dt.datetime.fromtimestamp(path.stat().st_mtime, CN_TZ)
        except OSError as exc:
            return _entry("thermometer", BLOCKED, f"温度计读数不可 stat: {exc}")
        if available > now:
            return _entry("thermometer", BLOCKED, "温度计读数可见时刻晚于决策时刻")
        return _entry(
            "thermometer",
            READY,
            "当日温度计读数可用",
            date=payload.get("date"),
            stage=payload.get("stage"),
            score=payload.get("score"),
            available_at=available.isoformat(),
        )
    if path.exists():
        return _entry("thermometer", BLOCKED, "当日温度计文件存在但损坏或日期不符")
    candidates = sorted(cfg.thermo_dir.glob("thermo_*.json")) if cfg.thermo_dir.is_dir() else []
    for candidate in reversed(candidates):
        try:
            other = json.loads(candidate.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            logger.debug("温度计候选文件不可读，忽略: %s (%s)", candidate, exc)
            continue
        if not isinstance(other, Mapping):
            continue
        content_day = _row_day(other.get("date"))
        named_day = _row_day(candidate.stem.removeprefix("thermo_"))
        if named_day == day and content_day not in (None, day):
            # 文件名就是当日却写着别的业务日：这是错日产物，不是“尚未出现”。
            return _entry("thermometer", BLOCKED, f"同日温度计文件内容错日: {other.get('date')}")
        if content_day is not None and content_day > day:
            return _entry("thermometer", BLOCKED, f"温度计读数错日: {other.get('date')}")
        # 上一业务日的残留读数只是尚未被当日批替换，按“尚未出现”继续等心跳。
    heartbeat = _heartbeat(cfg, "thermometer")
    if heartbeat is not None and heartbeat.get("date") == day.isoformat():
        if heartbeat.get("ok") is True and heartbeat.get("degraded") is False:
            return _entry("thermometer", BLOCKED, "温度计心跳成功但当日读数缺失")
        return _entry("thermometer", BLOCKED, "温度计批未成功，读数缺失")
    return _entry("thermometer", UNKNOWN, "当日温度计读数尚未出现")


def _document_visibility(
    db_path: Path, doc_type: str, day: dt.date
) -> tuple[list[Any] | None, str]:
    try:
        rows = read_only_rows(
            db_path,
            "SELECT doc_id, ingested_at, published_at FROM documents "
            "WHERE doc_type=? AND publish_date=? ORDER BY doc_id",
            (doc_type, day.isoformat()),
        )
    except (OSError, sqlite3.Error) as exc:
        return None, str(exc)
    return list(rows), ""


def _lhb_seat_evidence(db_path: Path, day: dt.date) -> dict[str, Any]:
    try:
        tables = read_only_rows(
            db_path,
            "SELECT name FROM sqlite_master WHERE type='table' AND name IN ('lhb_seats','lhb')",
            (),
        )
    except (OSError, sqlite3.Error) as exc:
        return {"status": UNKNOWN, "reason": f"席位表探测失败: {exc}"}
    names = {str(row["name"]) for row in tables}
    table = next((name for name in _LHB_SEAT_TABLES if name in names), None)
    if table is None:
        return {"status": "ABSENT", "reason": "lhb 席位表未落地"}
    try:
        rows = read_only_rows(
            db_path,
            f"SELECT biz_date, seat_name, net_amt FROM {table} WHERE biz_date=?",  # nosec B608
            (day.isoformat(),),
        )
    except (OSError, sqlite3.Error) as exc:
        return {"status": UNKNOWN, "reason": f"席位行读取失败: {exc}"}
    for row in rows:
        if _row_day(row["biz_date"]) != day:
            return {"status": BLOCKED, "reason": "席位行业务日不符"}
        try:
            value = float(row["net_amt"])
        except (TypeError, ValueError):
            return {"status": BLOCKED, "reason": "席位净额非数值"}
        if not math.isfinite(value):
            return {"status": BLOCKED, "reason": "席位净额非有限值"}
        if not str(row["seat_name"] or "").strip():
            return {"status": BLOCKED, "reason": "席位名称为空"}
    return {"status": READY if rows else "EMPTY", "table": table, "rows_n": len(rows)}


def _lhb_material(
    cfg: IntelConfig,
    db_path: Path,
    store: IntelStore | None,
    day: dt.date,
    now: dt.datetime,
) -> dict[str, Any]:
    kind, label = "lhb", "龙虎榜"
    docs, error = _document_visibility(db_path, kind, day)
    if docs is None:
        return _entry(kind, UNKNOWN, f"{label}文档表不可读: {error}")
    health: Mapping[str, Any] = {}
    if store is not None:
        try:
            for row in store.source_health_for(day):
                if row.get("source_id") == kind and row.get("run_kind") == "afterclose":
                    health = row
                    break
        except (OSError, sqlite3.Error, ValueError):
            health = {}
    parsed: list[dict[str, Any]] = []
    if docs and store is not None:
        try:
            parsed = store.lhb_rows(day)
        except (OSError, sqlite3.Error, ValueError) as exc:
            return _entry(kind, BLOCKED, f"{label}物料解析失败: {exc}")
    available_at: list[dt.datetime] = []
    for row in docs:
        stamp = _aware(row["ingested_at"])
        if stamp is None:
            return _entry(kind, BLOCKED, f"{label}物料可见时刻缺失或缺少时区")
        if stamp > now:
            return _entry(kind, BLOCKED, f"{label}物料可见时刻晚于决策时刻")
        available_at.append(stamp)
    if docs:
        if store is None:
            return _entry(kind, UNKNOWN, f"intel 库不可读，无法解析{label}物料")
        if not parsed:
            return _entry(kind, BLOCKED, f"{label}文档存在但无法解析出当日物料")
        if health and health.get("ok") not in (1, True):
            return _entry(kind, BLOCKED, f"{label}源健康为失败，物料不可消费")
        evidence: dict[str, Any] = {
            "documents_n": len(docs),
            "material_n": len(parsed),
            "available_at": max(available_at).isoformat(),
            "source_health": dict(health) if health else None,
        }
        seats = _lhb_seat_evidence(db_path, day)
        evidence["seats"] = seats
        if seats["status"] == BLOCKED:
            return _entry(kind, BLOCKED, f"龙虎榜席位物料损坏: {seats.get('reason')}")
        return _entry(kind, READY, f"同日{label}真实物料可用", **evidence)
    if health:
        if health.get("ok") not in (1, True):
            return _entry(kind, BLOCKED, f"{label}源健康为失败，且无当日物料")
        if health.get("silent_empty") in (1, True):
            return _entry(
                kind,
                READY,
                f"{label}源成功且显式声明零行（合法空物料）",
                documents_n=0,
                material_n=0,
                empty_policy="source_health.silent_empty",
                source_health=dict(health),
            )
        return _entry(kind, BLOCKED, f"{label}源成功但零行且未声明合法空物料")
    heartbeat = _heartbeat(cfg, "afterclose")
    if heartbeat is not None and heartbeat.get("date") == day.isoformat():
        if heartbeat.get("ok") is True and heartbeat.get("degraded") is False:
            return _entry(kind, BLOCKED, f"afterclose 心跳成功但{label}物料缺失")
        return _entry(kind, BLOCKED, f"afterclose 批未成功，{label}物料缺失")
    return _entry(kind, UNKNOWN, f"同日{label}物料尚未出现")


def _market_rows_material(
    batch: str,
    consumer: str,
    day: dt.date,
    pack: MarketInputPack,
    codes: list[str],
) -> dict[str, Any]:
    if not codes:
        return _entry("market_rows", UNKNOWN, "可投域为空，无法验证逐行物料")
    try:
        from my_trader_pkg.intel.pool_file_inputs import PoolFileInputs

        source = PoolFileInputs(pack, batch, codes, day)
    except ImportError as exc:
        return _entry("market_rows", UNKNOWN, f"运行环境缺依赖: {exc}")
    except (OSError, TypeError, ValueError, KeyError) as exc:
        return _entry("market_rows", BLOCKED, f"消费方逐行物料不可用: {exc}")
    requirement = get_batch_requirement(batch)
    required = set(requirement.required)
    datasets: dict[str, Any] = {}
    problems: list[str] = []
    stamp = day.strftime("%Y%m%d")
    last_by_symbol: dict[str, str] = {}
    for symbol, frame in source.frames.items():
        if symbol in source.stock_symbols and not frame.empty:
            last_by_symbol[symbol] = frame.index[-1].strftime("%Y%m%d")
    freshness = feed_freshness(Counter(last_by_symbol.values()), stamp, expected_n=len(codes))
    datasets["stock_daily"] = {
        "required": "stock_daily" in required,
        "frames_n": len(last_by_symbol),
        "freshness": {
            "ok": freshness["ok"],
            "feed_day": freshness["feed_day"],
            "fresh_n": freshness["fresh_n"],
            "sample_n": freshness["sample_n"],
            "coverage": freshness["coverage"],
        },
    }
    if not freshness["ok"]:
        problems.append(f"日线未覆盖业务日: {freshness['message']}")

    financial = source.financial
    history_n = sum(1 for item in financial.values() if item.get("history"))
    datasets["financial"] = {
        "required": "financial" in required,
        "lagged": "financial" in requirement.lagged,
        "as_of": getattr(source, "financial_evidence", None),
        "present": "financial" in source.rows,
        "consumed": "financial" in required or "financial" in CONSUMER_OPTIONAL_CONSUMED[consumer],
        "entries_n": len(financial),
        "codes_with_history_n": history_n,
    }
    # lagged 输入（lt/mt 财务）在 pack 层是 optional，但泳道运行时仍必需：缺当日财务时
    # 由 PoolFileInputs 显式沿用滞后封存件；仍为空说明实跑必然降级不出池（LM-02 口径统一）。
    if ("financial" in required or "financial" in requirement.lagged) and history_n == 0:
        problems.append("财务物料为空")

    calendar_rows = source.rows.get("calendar", [])
    calendar_day = [row for row in calendar_rows if _row_day(row.get("date")) == day]
    open_markets = {str(row.get("market")) for row in calendar_day if row.get("is_open") is True}
    future_calendar = any(
        (parsed := _row_day(row.get("date"))) is not None and parsed > day for row in calendar_rows
    )
    datasets["calendar"] = {
        "required": "calendar" in required,
        "day_rows_n": len(calendar_day),
        "open_markets": sorted(open_markets),
        "future_rows": future_calendar,
    }
    if future_calendar:
        problems.append("calendar 含业务日之后的不可见行")
    if open_markets != {"SH", "SZ"}:
        problems.append("calendar 缺少 SH/SZ 当日开市行")

    if "limit_pool" in source.rows:
        observations = [
            row for row in source.rows["limit_pool"] if row.get("record_type") == "observation"
        ]
        events = [row for row in source.rows["limit_pool"] if row.get("record_type") == "event"]
        day_observation = next(
            row for row in observations if row.get("biz_date") == day.isoformat()
        )
        datasets["limit_pool"] = {
            "required": "limit_pool" in required,
            "observations_n": len(observations),
            "events_n": len(events),
            "day_events_n": len(source.limit_events(day)),
            "unknown_n": day_observation.get("unknown_n"),
            "zero_conclusion": day_observation.get("zero_conclusion"),
        }
        if "limit_pool" in required and not observations:
            problems.append("涨停池缺少显式观察")
    elif "limit_pool" in required:
        problems.append("缺少 limit_pool 数据集")

    if "index_daily" in source.rows:
        index_frame = source.frames.get("000300.SH")
        index_day = (
            index_frame.index[-1].strftime("%Y%m%d")
            if index_frame is not None and not index_frame.empty
            else ""
        )
        datasets["index_daily"] = {
            "required": "index_daily" in required,
            "core_index": "000300.SH",
            "last_day": index_day,
        }
        if consumer in {"MS", "MT"} and index_day != stamp:
            problems.append("指数日线未覆盖业务日 (000300.SH)")
    elif "index_daily" in required:
        problems.append("缺少 index_daily 数据集")

    for name in ("sector_members", "instrument_detail"):
        rows = source.rows.get(name)
        if rows is None:
            datasets[name] = {"required": name in required, "present": False}
            if name in required:
                problems.append(f"缺少 {name} 数据集")
            continue
        symbols = {str(row.get("symbol") or "") for row in rows}
        datasets[name] = {
            "required": name in required,
            "present": True,
            "rows_n": len(rows),
            "empty_symbol_rows": sum(1 for symbol in symbols if not symbol),
        }
        if name in required and not rows:
            problems.append(f"{name} 数据集为空")
        if any(not symbol for symbol in symbols):
            problems.append(f"{name} 存在空证券身份行")

    if problems:
        return _entry(
            "market_rows",
            BLOCKED,
            "; ".join(problems),
            datasets=datasets,
        )
    return _entry(
        "market_rows",
        READY,
        "消费方逐行物料与字段可见性通过",
        datasets=datasets,
    )


def _pack_material(
    batch: str,
    consumer: str,
    day: dt.date,
    now: dt.datetime,
    pack: MarketInputPack,
    quality_store: QualityRunStore,
) -> dict[str, Any]:
    requirement = get_batch_requirement(batch)
    try:
        payload = pack.validate_for_batch(
            batch,
            verify_references=True,
            expected_business_day=day,
            expected_cutoff_id="afterclose",
        )
    except (OSError, TypeError, ValueError, KeyError) as exc:
        return _entry("pack", BLOCKED, f"行情 pack 未通过批次合同: {exc}")
    purpose = payload.get("purpose")
    if purpose not in {"production", "test"}:
        return _entry("pack", BLOCKED, f"行情 pack purpose 不受支持: {purpose!r}")
    created = _aware(payload.get("created_at"))
    as_of = _aware(payload.get("as_of"))
    expires = _aware(payload.get("expires_at"))
    if created is None or as_of is None or expires is None:
        return _entry("pack", BLOCKED, "行情 pack 时间身份缺失或缺少时区")
    if created > as_of or as_of > now:
        return _entry("pack", BLOCKED, "行情 pack 截面时间晚于决策时刻")
    if expires <= now or expires <= created:
        return _entry("pack", BLOCKED, "行情 pack 已过期或有效期非法")
    try:
        pack.validate_quality_for_batch(
            batch,
            quality_store=quality_store,
            verify_references=True,
            daily_snapshot_cadence=True,
            now=now,
            allow_warnings=False,
        )
    except (OSError, TypeError, ValueError, KeyError) as exc:
        return _entry("pack", BLOCKED, f"行情 pack 质量收据未通过: {exc}")
    datasets = payload.get("datasets", {})
    artifacts = payload.get("artifacts", {})
    included = [
        name
        for name in (*requirement.required, *requirement.optional)
        if name in datasets or name in artifacts
    ]
    dataset_evidence: dict[str, Any] = {}
    for name in included:
        item = datasets.get(name)
        if not isinstance(item, Mapping):
            item = artifacts.get(name)
        if not isinstance(item, Mapping):
            continue
        provenance = item.get("provenance")
        provenance = provenance if isinstance(provenance, Mapping) else {}
        quality = provenance.get("quality_evidence")
        quality = quality if isinstance(quality, Mapping) else item.get("quality_evidence")
        quality = quality if isinstance(quality, Mapping) else {}
        reference = item.get("reference")
        dataset_evidence[name] = {
            "required": name in requirement.required,
            "optional": name in requirement.optional,
            "consumed": name in requirement.required
            or name in CONSUMER_OPTIONAL_CONSUMED[consumer],
            "reference_sha256": reference.get("sha256") if isinstance(reference, Mapping) else None,
            "quality_run_id": quality.get("run_id"),
            "quality_dataset_hash": quality.get("dataset_hash"),
        }
    optional_included = [name for name in included if name in requirement.optional]
    optional_consumed = [
        name for name in optional_included if name in CONSUMER_OPTIONAL_CONSUMED[consumer]
    ]
    return _entry(
        "pack",
        READY,
        "行情 pack 批次合同与质量闸通过",
        pack_id=payload.get("pack_id"),
        pack_sha256=pack.pack_sha256,
        purpose=purpose,
        business_day=payload.get("business_day"),
        cutoff_id=payload.get("cutoff_id"),
        created_at=created.isoformat(),
        as_of=as_of.isoformat(),
        expires_at=expires.isoformat(),
        required=list(requirement.required),
        optional=list(requirement.optional),
        optional_included=optional_included,
        optional_consumed=optional_consumed,
        datasets=dataset_evidence,
        quality_store_root=str(quality_store.root),
    )


def read_consumer_inputs(
    batch: str,
    day: dt.date,
    now: dt.datetime,
    *,
    cfg: IntelConfig,
    pack: MarketInputPack,
) -> Mapping[str, Any]:
    """读取 MS/LT/MT 消费方真实输入物料并给出 READY/BLOCKED/UNKNOWN 证据。

    只读：不写质量、不启动任务、不修改任何状态。batch 是注册表批次名
    (ms_scan/lt_scan/mt_scan)；day 是行情日；now 是带时区的决策时刻。
    MT 可投域按下一交易日读取。pack 必须已由调度 caller 按发布收据钉住。
    """
    consumer = CONSUMER_BATCHES.get(batch)
    if consumer is None:
        raise ConsumerInputContractError(f"未登记的消费方批次: {batch!r}")
    if not isinstance(day, dt.date) or isinstance(day, dt.datetime):
        raise ConsumerInputContractError("day 必须是 datetime.date")
    if not isinstance(now, dt.datetime) or now.tzinfo is None or now.utcoffset() is None:
        raise ConsumerInputContractError("now 必须是带时区的 datetime")
    if not isinstance(pack, MarketInputPack):
        raise ConsumerInputContractError("pack 必须是 MarketInputPack")
    quality_store = _quality_store()
    current = as_cn(now)
    base: dict[str, Any] = {
        "schema_version": 1,
        "consumer": consumer,
        "batch": batch,
        "business_day": day.isoformat(),
        "decision_at": current.isoformat(),
        "required_materials": list(CONSUMER_MATERIALS[consumer]),
    }
    if current.date() != day:
        return {
            **base,
            "status": BLOCKED,
            "reason": f"拒绝跨业务日判定: now={current.date()}, day={day}",
            "blocked": ["decision_time"],
            "unknown": [],
            "materials": {},
        }
    materials: dict[str, Any] = {}
    materials["pack"] = _pack_material(batch, consumer, day, current, pack, quality_store)
    store, store_error = _open_store(cfg)
    try:
        try:
            universe_day = scheduled_mt_pool_day(day) if consumer == "MT" else day
        except MarketInputError as exc:
            materials["universe"] = _entry("universe", BLOCKED, str(exc))
            codes: list[str] = []
        else:
            if consumer == "MT":
                base["pool_day"] = universe_day.isoformat()
            materials["universe"], codes = _universe_material(store, universe_day, current)
        if consumer == "MS":
            materials["thermometer"] = _thermometer_material(cfg, day, current)
        if consumer == "MT":
            materials["lhb"] = _lhb_material(cfg, cfg.db_path, store, day, current)
        # 逐行物料要整读全市场行情（生产实测 9-13 分钟）。前置物料已 BLOCKED 时总结论
        # 必为 BLOCKED，再做逐行校验只会把派发器单线程主循环卡死（2026-11-24 16:28-18:23
        # 因温度计错日每轮重做该读取，整段停摆）；UNKNOWN 不短路，避免改变总状态。
        cheap_blocked = [name for name, item in materials.items() if item["status"] == BLOCKED]
        if cheap_blocked:
            materials["market_rows"] = _entry(
                "market_rows",
                UNKNOWN,
                f"前置物料已阻断（{', '.join(cheap_blocked)}），跳过逐行校验",
            )
        elif materials["pack"]["status"] == READY and codes:
            materials["market_rows"] = _market_rows_material(batch, consumer, day, pack, codes)
        else:
            materials["market_rows"] = _entry(
                "market_rows",
                UNKNOWN,
                "pack 或可投域未就绪，无法验证逐行物料",
            )
        if consumer == "MS":
            rows = materials["market_rows"]
            if rows["status"] == READY:
                limit = rows["evidence"]["datasets"]["limit_pool"]
                materials["zt_pool"] = _entry(
                    "zt_pool",
                    READY,
                    "固定包涨停池观察与事件通过业务校验",
                    material_n=limit["day_events_n"],
                    business_day=day.isoformat(),
                    pack_sha256=pack.pack_sha256,
                    source="limit_pool",
                    unknown_n=limit["unknown_n"],
                    zero_conclusion=limit["zero_conclusion"],
                )
            else:
                materials["zt_pool"] = _entry(
                    "zt_pool", rows["status"], "固定包涨停池尚未通过逐行校验"
                )
    finally:
        if store is not None:
            store.close()
    blocked = [name for name, item in materials.items() if item["status"] == BLOCKED]
    unknown = [name for name, item in materials.items() if item["status"] == UNKNOWN]
    if blocked:
        status = BLOCKED
        reason = "; ".join(f"{name}: {materials[name]['reason']}" for name in blocked)
    elif unknown:
        status = UNKNOWN
        reason = "; ".join(f"{name}: {materials[name]['reason']}" for name in unknown)
    else:
        status = READY
        reason = "三池消费方真实输入物料已就绪"
    if store_error and status != BLOCKED:
        base["store_error"] = store_error
    return {
        **base,
        "status": status,
        "reason": reason,
        "blocked": blocked,
        "unknown": unknown,
        "materials": materials,
    }


__all__ = [
    "BLOCKED",
    "CONSUMER_BATCHES",
    "CONSUMER_MATERIALS",
    "CONSUMER_OPTIONAL_CONSUMED",
    "ConsumerInputContractError",
    "READY",
    "UNKNOWN",
    "read_consumer_inputs",
]
