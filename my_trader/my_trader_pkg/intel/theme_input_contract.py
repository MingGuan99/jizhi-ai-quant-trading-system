"""题材强度的盘后来源完成事实与 SQLite 派生输入绑定。

质量账与不可变发布分别复用 QualityRunStore 和 collection_snapshot；本模块
只定义题材数据的内容、时间和来源合同，不把派生输入注册成行情 pack。
发布函数必须由真实来源写入完成点传入本轮 payload，不能用心跳或表行数代替。
"""

from __future__ import annotations

import json
from collections import Counter
import math
import uuid
import hashlib
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, time, timedelta
from functools import wraps
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.intel.market_data.collection_snapshot import (
    build_collection_snapshot,
    validate_collection_receipt,
)
from my_trader_pkg.intel.store import IntelStore
from my_trader_pkg.market.data_quality import QualityRunStore, ValidationResult

SCHEMA_VERSION = "theme-input.v1"
SOURCE_SCHEMA_VERSION = "theme-source-completion.v1"
# universe 在前交易日生成目标日快照，长假跨度由精确交易日合同约束。
# 此上限仅容纳日历既有 15 日搜索窗，不代替目标日和 cutoff 的精确匹配。
QUALITY_MAX_AGE_SECONDS = 16 * 24 * 60 * 60
#: 人工补跑（无派发身份）发布来源的 producer_run_id 前缀；派发调用的 invocation_id
#: 是 uuid4 hex，不含连字符，二者不会混淆。消费端据此降级，不冒充派发调用。
MANUAL_PRODUCER_PREFIX = "manual-"
_AFTERCLOSE_KEYS = (
    "ths_industry_summary",
    "ths_flow_concept",
    "ths_flow_industry",
    "ths_concept_summary",
)


def _consistent_read(function: Callable[..., dict[str, Any]]) -> Callable[..., dict[str, Any]]:
    @wraps(function)
    def wrapped(*args: Any, **kwargs: Any) -> dict[str, Any]:
        conn = kwargs["store"]._conn
        own_snapshot = not conn.in_transaction
        if own_snapshot:
            conn.execute("BEGIN")
        try:
            return function(*args, **kwargs)
        finally:
            if own_snapshot:
                conn.rollback()

    return wrapped


def _timestamp(value: datetime | str, field: str) -> datetime:
    parsed = datetime.fromisoformat(value) if isinstance(value, str) else value
    if not isinstance(parsed, datetime) or parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"{field} 必须带时区")
    return parsed.astimezone(CN_TZ)


def _window(day: date, started: datetime | str, completed: datetime | str) -> tuple[str, str]:
    begin = _timestamp(started, "started_at")
    end = _timestamp(completed, "completed_at")
    cutoff = datetime.combine(day, time(15), tzinfo=CN_TZ)
    if begin.date() != day or end.date() != day or not cutoff <= begin <= end:
        raise ValueError("source_completion_not_afterclose: 来源必须在同业务日收盘后执行完成")
    return begin.isoformat(), end.isoformat()


def _canonical_cell(value: Any) -> Any:
    """SQLite REAL 列写入 ``-0.0`` 读回为 ``0.0``；排序键是 JSON 哈希（"-0.0"≠"0.0"），
    不归一会让采集侧与库侧排序错位、判 ``collector_payload_mismatch``（审计 20261120 H2）。"""
    if isinstance(value, float) and value == 0.0:
        return 0.0
    return value


def _sorted_rows(rows: Sequence[Sequence[Any]]) -> list[list[Any]]:
    return sorted(
        [[_canonical_cell(value) for value in row] for row in rows],
        key=QualityRunStore.data_hash,
    )


def _cutoff_day(target: date, source: str, declared: date | None = None) -> date:
    from my_trader_pkg.market.trading_session import is_trading_day_strict, previous_trading_day

    if source not in {"afterclose", "universe"}:
        raise ValueError("不支持的题材来源")
    expected = previous_trading_day(target) if source == "universe" else target
    if (
        not is_trading_day_strict(target)
        or not is_trading_day_strict(expected)
        or (declared is not None and declared != expected)
    ):
        raise ValueError("theme_source_cutoff_mismatch_or_calendar_unavailable")
    return expected


def _source_rows(store: IntelStore, day: date, source: str) -> dict[str, list[list[Any]]]:
    """静态 SQL 投影与既有强度 reader 的实际数据面一致。"""
    conn = store._conn
    stamp = day.isoformat()
    if source == "universe":
        return _normalize_collected(
            "universe",
            {"universe_adv": [[row["code"], row["adv_20d"]] for row in store.universe_rows(day)]},
        )
    if source != "afterclose":
        raise ValueError("不支持的题材来源")
    industry = conn.execute(
        "SELECT board,chg,net_inflow,up_count,down_count,leader "
        "FROM ths_industry_summary WHERE d=?",
        (stamp,),
    ).fetchall()
    concept = conn.execute(
        "SELECT name,driver_event,leader,member_count FROM ths_concept_summary WHERE d=?",
        (stamp,),
    ).fetchall()
    flow = conn.execute(
        "SELECT kind,board,chg,net_inflow FROM ths_flow_summary WHERE d=?", (stamp,)
    ).fetchall()
    return {
        "ths_industry_summary": _sorted_rows(industry),
        "ths_concept_summary": _sorted_rows(concept),
        "ths_flow_concept": _sorted_rows(
            [list(row)[1:] for row in flow if row["kind"] == "concept"]
        ),
        "ths_flow_industry": _sorted_rows(
            [list(row)[1:] for row in flow if row["kind"] == "industry"]
        ),
    }


def _normalize_collected(
    source: str, collected: Mapping[str, Sequence[Sequence[Any]]]
) -> dict[str, list[list[Any]]]:
    expected = set(_AFTERCLOSE_KEYS) if source == "afterclose" else {"universe_adv"}
    if set(collected) != expected:
        raise ValueError("collector_payload_keys: 必须显式提供每个来源面，本轮失败面用空列表")
    result: dict[str, list[list[Any]]] = {}
    for key, rows in collected.items():
        if any(len(row) < 2 for row in rows):
            raise ValueError("collector_payload_shape: 来源行不满足合同")
        # 新上市等合法缺 ADV 的行不参与原算法，保留缺席而非填零。
        normalized = [list(row) for row in rows if key != "universe_adv" or row[1] is not None]
        positions = (
            (1,) if key == "universe_adv" else (() if key == "ths_concept_summary" else (1, 2))
        )
        width = {"universe_adv": 2, "ths_concept_summary": 4, "ths_industry_summary": 6}.get(key, 3)
        for row in normalized:
            if len(row) != width or not isinstance(row[0], str) or not row[0].strip():
                raise ValueError("collector_payload_shape: 来源行不满足合同")
            for index in positions:
                value = row[index]
                if isinstance(value, bool) or value is None or not math.isfinite(float(value)):
                    raise ValueError("collector_payload_nonfinite: 来源值缺失或非有限")
                row[index] = float(value)
                if key == "universe_adv" and row[index] < 0:
                    raise ValueError("universe_adv_negative")
        result[key] = _sorted_rows(normalized)
    return result


def _parse_quality(collected: Mapping[str, Sequence[Sequence[Any]]]) -> dict[str, dict[str, int]]:
    """各来源面解析层的重复处理计数（只取 duplicate / duplicate_conflict，无则为空）。"""
    from my_trader_pkg.intel.ths_fetch import DUPLICATE_CONFLICT_REASON, DUPLICATE_REASON

    quality: dict[str, dict[str, int]] = {}
    for key in sorted(collected):
        reasons = getattr(collected[key], "bad_reasons", None) or {}
        counts = {
            name: int(reasons[name])
            for name in (DUPLICATE_REASON, DUPLICATE_CONFLICT_REASON)
            if reasons.get(name)
        }
        if counts:
            quality[key] = counts
    return quality


def _mismatch_summary(
    actual: Mapping[str, list[list[Any]]], stored: Mapping[str, list[list[Any]]]
) -> dict[str, dict[str, Any]]:
    """失配差异摘要：每个不等的来源面给出两侧行数、重复键与仅一侧出现的键样例。"""
    summary: dict[str, dict[str, Any]] = {}
    for key in sorted(set(actual) | set(stored)):
        left = actual.get(key, [])
        right = stored.get(key, [])
        if left == right:
            continue
        left_keys = [str(row[0]) for row in left]
        right_keys = set(str(row[0]) for row in right)
        duplicated = sorted(name for name, n in Counter(left_keys).items() if n > 1)
        summary[key] = {
            "collected_n": len(left),
            "stored_n": len(right),
            "collected_duplicate_keys": duplicated[:5],
            "only_collected": sorted(set(left_keys) - right_keys)[:5],
            "only_stored": sorted(right_keys - set(left_keys))[:5],
            "value_diff_keys": sorted(
                {str(row[0]) for row in left if row not in right and str(row[0]) in right_keys}
            )[:5],
        }
    return summary


def _publish(
    root: Path | str,
    *,
    artifact_type: str,
    payload: Mapping[str, Any],
    day: date,
    producer_run_id: str,
    now: datetime,
    quality_store: QualityRunStore,
) -> dict[str, Any]:
    # 前置合同均已核实；质量决定与落盘仍只由既有质量消费闸负责。
    quality = quality_store.publish(
        ValidationResult(passed=True, total_checks=4, passed_checks=4),
        dataset_hash=QualityRunStore.data_hash(payload),
    )
    receipt = build_collection_snapshot(
        root,
        artifact_type=artifact_type,
        artifact_schema_version=1,
        producer_id="intel.theme-input",
        producer_run_id=producer_run_id,
        business_day=day,
        as_of=now,
        cutoff_id="afterclose",
        source_kind="artifact_store",
        payload=payload,
        quality_store=quality_store,
        quality_run_id=quality["run_id"],
    )
    # 固定路径只保存已发布引用；原不可变来源和质量收据始终保留。
    atomic_write_json(
        theme_publication_path(root, artifact_type=artifact_type, business_day=day),
        {
            "schema_version": "theme-input-publication.v1",
            "status": "PASS",
            "business_day": day.isoformat(),
            "cutoff_id": "afterclose",
            "artifact_type": artifact_type,
            "executable_set": ["intensity"] if artifact_type == "theme.intensity-input" else [],
            "target_path": receipt["receipt"]["path"],
            "receipt_sha256": receipt["receipt"]["sha256"],
        },
        durable=True,
    )
    return receipt


def theme_publication_path(root: Path | str, *, artifact_type: str, business_day: date) -> Path:
    """按精确目标日定位发布引用，无 latest 或目录扫描。"""
    if artifact_type not in {"theme.afterclose", "theme.universe", "theme.intensity-input"}:
        raise ValueError("theme_publication_type_invalid")
    return Path(root) / "published" / f"{artifact_type}-{business_day:%Y%m%d}.json"


def read_theme_publication(
    root: Path | str, *, artifact_type: str, business_day: date
) -> dict[str, Any]:
    """一次读取固定发布引用并校验其不可变 receipt 原始字节摘要。"""
    path = theme_publication_path(root, artifact_type=artifact_type, business_day=business_day)
    publication = json.loads(path.read_text(encoding="utf-8"))
    executable = ["intensity"] if artifact_type == "theme.intensity-input" else []
    if (
        not isinstance(publication, dict)
        or publication.get("schema_version") != "theme-input-publication.v1"
        or publication.get("status") != "PASS"
        or publication.get("business_day") != business_day.isoformat()
        or publication.get("artifact_type") != artifact_type
        or publication.get("cutoff_id") != "afterclose"
        or publication.get("executable_set") != executable
    ):
        raise ValueError("theme_publication_identity_mismatch")
    target = Path(publication["target_path"])
    return read_fixed_theme_receipt(target, publication["receipt_sha256"])


def read_fixed_theme_receipt(target: Path, digest: str) -> dict[str, Any]:
    """从同一份字节校验摘要并解析固定题材收据。"""
    if not target.is_absolute():
        raise ValueError("theme_publication_receipt_digest_mismatch: 路径必须为绝对路径")
    raw = target.read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("theme_publication_receipt_digest_mismatch: SHA256 不一致")
    receipt = json.loads(raw.decode("utf-8"))
    if not isinstance(receipt, dict):
        raise ValueError("theme_publication_receipt_invalid")
    return {**receipt, "receipt": {"path": str(target), "sha256": digest}}


@_consistent_read
def publish_theme_source(
    root: Path | str,
    *,
    source: str,
    store: IntelStore,
    business_day: date,
    producer_run_id: str,
    started_at: datetime,
    completed_at: datetime,
    collected: Mapping[str, Sequence[Sequence[Any]]],
    quality_store: QualityRunStore,
    upstream_quality: Mapping[str, Any] | None = None,
    source_cutoff_day: date | None = None,
) -> dict[str, Any]:
    """封存本轮实际采集/派生输出，拒绝同日旧行、计数冒充和盘前伪装。

    universe 的 upstream_quality 必须是该轮行情输入的真实 run_id/dataset_hash。
    THS 的 collected 必须直接取各次成功 fetch 的 upsert 参数；库中有额外旧行
    时拒绝发布，不修改原库、不用旧行拼成所谓完整批。
    """
    cutoff = _cutoff_day(business_day, source, source_cutoff_day)
    begin, end = _window(cutoff, started_at, completed_at)
    actual = _normalize_collected(source, collected)
    stored = _source_rows(store, business_day, source)
    parse_quality = _parse_quality(collected)
    if actual != stored:
        raise ValueError(
            "collector_payload_mismatch: SQLite 与本轮来源内容不一致 "
            + json.dumps(
                {"diff": _mismatch_summary(actual, stored), "parse_quality": parse_quality},
                ensure_ascii=False,
                sort_keys=True,
                allow_nan=False,
            )
        )
    required = ("universe_adv",) if source == "universe" else _AFTERCLOSE_KEYS[:3]
    if not any(actual[key] for key in required):
        raise ValueError("source_rows_missing: 来源无有效数据")
    upstream: dict[str, Any] = {}
    if source == "universe":
        if not isinstance(upstream_quality, Mapping):
            raise ValueError("universe_upstream_quality_missing")
        checked = quality_store.require(
            str(upstream_quality.get("run_id", "")),
            dataset_hash=str(upstream_quality.get("dataset_hash", "")),
            max_age_seconds=QUALITY_MAX_AGE_SECONDS,
        )
        upstream = {key: checked[key] for key in ("run_id", "dataset_hash", "status")}
    payload = {
        "schema_version": SOURCE_SCHEMA_VERSION,
        "source": source,
        "business_day": business_day.isoformat(),
        "producer_run_id": producer_run_id,
        "source_cutoff_day": cutoff.isoformat(),
        "target_snapshot_day": business_day.isoformat(),
        "started_at": begin,
        "completed_at": end,
        "rows": actual,
        "origin_source_ids": ["miniquote_xtdata_history"]
        if source == "universe"
        else ["ths_concept", "ths_flow"],
        "upstream_quality": upstream,
        # UP-N13：解析层对同次重复的处理计数随产物留痕（duplicate 折叠、duplicate_conflict 剔除）。
        "parse_quality": parse_quality,
    }
    return _publish(
        root,
        artifact_type=f"theme.{source}",
        payload=payload,
        day=business_day,
        producer_run_id=producer_run_id,
        now=completed_at,
        quality_store=quality_store,
    )


def _validate_source(
    receipt: Mapping[str, Any],
    *,
    source: str,
    store: IntelStore,
    day: date,
    now: datetime,
    quality_store: QualityRunStore,
) -> dict[str, Any]:
    checked = validate_collection_receipt(
        receipt, quality_store=quality_store, max_quality_age_seconds=QUALITY_MAX_AGE_SECONDS
    )
    payload = checked["payload"]
    if (
        not isinstance(payload, dict)
        or payload.get("schema_version") != SOURCE_SCHEMA_VERSION
        or payload.get("source") != source
        or payload.get("business_day") != day.isoformat()
        or checked["business_day"] != day.isoformat()
        or receipt.get("artifact_type") != f"theme.{source}"
        or receipt.get("cutoff_id") != "afterclose"
        or receipt.get("source_kind") != "artifact_store"
        or receipt.get("producer_id") != "intel.theme-input"
        or receipt.get("artifact_schema_version") != 1
        or receipt.get("producer_run_id") != payload.get("producer_run_id")
    ):
        raise ValueError("theme_source_identity_mismatch")
    cutoff = _cutoff_day(day, source, date.fromisoformat(payload["source_cutoff_day"]))
    if payload.get("target_snapshot_day") != day.isoformat():
        raise ValueError("theme_source_target_mismatch")
    _window(cutoff, payload["started_at"], payload["completed_at"])
    if _timestamp(receipt["as_of"], "as_of") != _timestamp(payload["completed_at"], "completed_at"):
        raise ValueError("theme_source_as_of_mismatch")
    if _timestamp(payload["completed_at"], "completed_at") > now:
        raise ValueError("theme_source_completion_future")
    if payload["rows"] != _source_rows(store, day, source):
        raise ValueError("theme_source_content_changed")
    if source == "universe":
        upstream = payload.get("upstream_quality", {})
        quality_store.require(
            upstream.get("run_id", ""),
            dataset_hash=upstream.get("dataset_hash", ""),
            max_age_seconds=QUALITY_MAX_AGE_SECONDS,
        )
    return payload


def manual_producer_run_id() -> str:
    """人工补跑发布来源的唯一身份生成入口（2026-11-24 审计 UP-06）。"""
    return f"{MANUAL_PRODUCER_PREFIX}{uuid.uuid4().hex}"


def source_producer_kind(payload: Mapping[str, Any]) -> str:
    """来源发布者身份：``manual`` = 人工补跑发布（降级接受），否则 ``scheduled``。"""
    run_id = payload.get("producer_run_id")
    return "manual" if str(run_id or "").startswith(MANUAL_PRODUCER_PREFIX) else "scheduled"


def _manual_sources(payloads: Mapping[str, Mapping[str, Any]]) -> list[str]:
    return sorted(name for name, item in payloads.items() if source_producer_kind(item) == "manual")


@_consistent_read
def inspect_published_theme_sources(
    root: Path | str,
    *,
    store: IntelStore,
    business_day: date,
    quality_store: QualityRunStore,
    now: datetime,
) -> dict[str, Any]:
    """在认领前只读两份业务日出版物与算法输入，沿用冻结时的源校验。"""
    current = _timestamp(now, "now")
    if current.date() != business_day:
        raise ValueError("theme_input_business_day_mismatch")
    sources: dict[str, Any] = {}
    payloads: dict[str, Mapping[str, Any]] = {}
    # 先核目标日 ADV；它的正常生产窗在前一交易日，之后到达的同日 THS 不能弥补。
    for source in ("universe", "afterclose"):
        artifact = f"theme.{source}"
        pointer = theme_publication_path(root, artifact_type=artifact, business_day=business_day)
        try:
            receipt = read_theme_publication(
                root, artifact_type=artifact, business_day=business_day
            )
        except FileNotFoundError as exc:
            if exc.filename != str(pointer):
                raise
            cutoff = _cutoff_day(business_day, source)
            return {
                "status": "blocked" if source == "universe" else "waiting",
                "reason": f"缺少 {cutoff} 生产的 {source} 来源发布证明（目标日 {business_day}）",
                "sources": sources,
            }
        payload = payloads[source] = _validate_source(
            receipt,
            source=source,
            store=store,
            day=business_day,
            now=current,
            quality_store=quality_store,
        )
        sources[source] = {
            "receipt": receipt["receipt"],
            "source_cutoff_day": payload["source_cutoff_day"],
            "target_snapshot_day": payload["target_snapshot_day"],
            "completed_at": payload["completed_at"],
            "producer_kind": source_producer_kind(payload),
        }
    return {
        "status": "ready",
        "sources": sources,
        "degraded_sources": _manual_sources(payloads),
        "inputs": _input_fingerprint(store, business_day),
    }


def _input_fingerprint(store: IntelStore, day: date) -> dict[str, Any]:
    """只绑定算法实际读取的字段，排除强度输出字段，重跑不自循环。"""
    conn = store._conn
    themes = conn.execute(
        "SELECT theme_id,name FROM themes WHERE status='active' ORDER BY theme_id"
    ).fetchall()
    if not themes:
        raise ValueError("theme_active_members_missing")
    aliases = conn.execute(
        "SELECT alias,theme_id,exact FROM theme_aliases ORDER BY alias"
    ).fetchall()
    from my_trader_pkg.intel.theme_intensity import _HEAT_WINDOW_DAYS

    events = conn.execute(
        "SELECT theme_id,created_at,verdict_json FROM events WHERE created_at>=? AND created_at<=? "
        "ORDER BY theme_id,created_at,verdict_json",
        ((day - timedelta(days=_HEAT_WINDOW_DAYS)).isoformat(), day.isoformat() + "T99"),
    ).fetchall()
    # 复用算法现有 <=D 的 as-of 口径；缺 D 切片不是前置失败，首次运行不自环。
    prior = store.chain_map_snapshot_asof(day)
    return {
        "themes": QualityRunStore.data_hash([list(row) for row in themes]),
        "aliases": QualityRunStore.data_hash([list(row) for row in aliases]),
        "events": QualityRunStore.data_hash([list(row) for row in events]),
        "prior_members": QualityRunStore.data_hash(prior),
        "purity_pending": not isinstance(prior, dict)
        or not isinstance(prior.get("members"), dict)
        or not prior["members"],
    }


@_consistent_read
def publish_theme_input(
    root: Path | str,
    *,
    store: IntelStore,
    business_day: date,
    producer_run_id: str,
    afterclose: Mapping[str, Any],
    universe: Mapping[str, Any],
    quality_store: QualityRunStore,
    now: datetime,
    binding_invocation_id: str | None = None,
) -> dict[str, Any]:
    """两上游来源闭合后发布强度输入；缺 prior 成员切片仅保留 purity_pending。"""
    current = _timestamp(now, "now")
    if current.date() != business_day:
        raise ValueError("theme_input_business_day_mismatch")
    checked: dict[str, Mapping[str, Any]] = {}
    for name, receipt in (("afterclose", afterclose), ("universe", universe)):
        checked[name] = _validate_source(
            receipt,
            source=name,
            store=store,
            day=business_day,
            now=current,
            quality_store=quality_store,
        )
    payload = {
        "schema_version": SCHEMA_VERSION,
        "business_day": business_day.isoformat(),
        "cutoff_id": "afterclose",
        "executable_set": ["intensity"],
        "sources": {"afterclose": dict(afterclose), "universe": dict(universe)},
        "inputs": _input_fingerprint(store, business_day),
        "binding_invocation_id": binding_invocation_id,
        "degraded_sources": _manual_sources(checked),
    }
    return _publish(
        root,
        artifact_type="theme.intensity-input",
        payload=payload,
        day=business_day,
        producer_run_id=producer_run_id,
        now=current,
        quality_store=quality_store,
    )


@_consistent_read
def freeze_published_theme_input(
    root: Path | str,
    *,
    store: IntelStore,
    business_day: date,
    invocation_id: str,
    quality_store: QualityRunStore,
    now: datetime,
) -> dict[str, Any]:
    """caller 在已核派发身份下冻结精确两源，每次重试生成新不可变版本。"""
    if not isinstance(invocation_id, str) or not invocation_id.strip():
        raise ValueError("theme_binding_invocation_missing")
    afterclose = read_theme_publication(
        root, artifact_type="theme.afterclose", business_day=business_day
    )
    universe = read_theme_publication(
        root, artifact_type="theme.universe", business_day=business_day
    )
    return publish_theme_input(
        root,
        store=store,
        business_day=business_day,
        producer_run_id=f"{invocation_id}-input-{uuid.uuid4().hex}",
        afterclose=afterclose,
        universe=universe,
        quality_store=quality_store,
        now=now,
        binding_invocation_id=invocation_id,
    )


def validate_frozen_theme_input(
    receipt: Mapping[str, Any],
    *,
    business_day: date,
    quality_store: QualityRunStore,
    now: datetime,
    expected_invocation_id: str | None = None,
) -> dict[str, Any]:
    """核验实际消费的不可变题材收据和其质量、日期及本轮调用绑定。"""
    current = _timestamp(now, "now")
    checked = validate_collection_receipt(
        receipt, quality_store=quality_store, max_quality_age_seconds=QUALITY_MAX_AGE_SECONDS
    )
    payload = checked["payload"]
    if (
        not isinstance(payload, dict)
        or payload.get("schema_version") != SCHEMA_VERSION
        or payload.get("business_day") != business_day.isoformat()
        or current.date() != business_day
        or checked["business_day"] != business_day.isoformat()
        or receipt.get("artifact_type") != "theme.intensity-input"
        or receipt.get("source_kind") != "artifact_store"
        or receipt.get("producer_id") != "intel.theme-input"
        or receipt.get("artifact_schema_version") != 1
        or payload.get("cutoff_id") != "afterclose"
        or payload.get("executable_set") != ["intensity"]
    ):
        raise ValueError("theme_input_business_day_or_contract_mismatch")
    published = _timestamp(receipt["as_of"], "as_of")
    if published.date() != business_day or published > current:
        raise ValueError("theme_input_publication_future_or_wrong_day")
    if (
        expected_invocation_id is not None
        and payload.get("binding_invocation_id") != expected_invocation_id
    ):
        raise ValueError("theme_binding_invocation_mismatch")
    return payload


@_consistent_read
def validate_theme_input(
    receipt: Mapping[str, Any],
    *,
    store: IntelStore,
    business_day: date,
    quality_store: QualityRunStore,
    now: datetime,
    expected_invocation_id: str | None = None,
) -> dict[str, Any]:
    """消费端重新读取原不可变收据、质量与 SQLite 内容，失败时不写强度。"""
    current = _timestamp(now, "now")
    payload = validate_frozen_theme_input(
        receipt,
        business_day=business_day,
        quality_store=quality_store,
        now=current,
        expected_invocation_id=expected_invocation_id,
    )
    checked = {
        source: _validate_source(
            payload["sources"][source],
            source=source,
            store=store,
            day=business_day,
            now=current,
            quality_store=quality_store,
        )
        for source in ("afterclose", "universe")
    }
    if payload.get("inputs") != _input_fingerprint(store, business_day):
        raise ValueError("theme_input_content_changed")
    # 降级以复验后的来源原件为准，调用方只读这里的计算值，不信冻结时的自报字段。
    return {**payload, "degraded_sources": _manual_sources(checked)}


def theme_intensity_output(
    store: IntelStore, day: date, theme_ids: Sequence[str]
) -> dict[str, Any]:
    """绑定本次确实写入的目标日行，排除其余同日残留行及 as-of 混入的旧日行。"""
    rows = store.query_rows(
        "SELECT date,theme_id,heat,fund_flow,trend,purity,composite,grade,meta,snapshot_at "
        "FROM theme_intensity WHERE date=? AND theme_id IN (SELECT value FROM json_each(?)) "
        "ORDER BY theme_id",
        (day.isoformat(), json.dumps(list(theme_ids), ensure_ascii=False, allow_nan=False)),
    )
    ids = sorted(theme_ids)
    if not ids or ids != [row["theme_id"] for row in rows]:
        raise ValueError("强度输出缺实际已写的同日行")
    times = [_timestamp(row["snapshot_at"], "snapshot_at") for row in rows]
    if any(instant.date() != day for instant in times):
        raise ValueError("强度输出写入时刻与业务日不符")
    return {
        "business_day": day.isoformat(),
        "theme_ids": ids,
        "rows_sha256": QualityRunStore.data_hash(rows),
        "first_snapshot_at": min(times).isoformat(),
        "last_snapshot_at": max(times).isoformat(),
    }
