"""股票池行情泳道的输入包解析与 fail-closed 边界。

``universe``、``st_scan`` 和 ``thermometer`` 的历史实现仍消费 xtdata 形状的
对象，不能把统一行情包的引用路径直接冒充成该对象。本模块只负责在泳道入口
验证输入包、生成可审计证据，并为明确声明了兼容适配器的数据提供受限的 JSON
行读取；未声明适配器时必须拒绝，避免静默回退到旧通道或空数据。
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
from collections.abc import Mapping, Set
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .errors import MarketInputError
from .pack import LANE_CUTOFF_IDS, MarketInputPack
from .provider import validate_production_input_source
from .registry import get_batch_requirement

# bc_validate（BC-12，2026-11-24 用户裁决）借用 bc_scan 需求：同包可执行性与 bc_scan
# 恒同，登记只给它增加授权，其余批次的包级 executable_set 不变（测试钉住）。
# lt_core（ARC-02b，2026-11-29）盘后只读消费 lt_scan 同日的统一行情包，故也登记为
# 包消费批次；其 required/optional 需求由 registry 的 REQUIREMENT_BORROWS 借用 lt_scan。
LANE_BATCHES = frozenset(
    {
        "universe",
        "st_scan",
        "thermometer",
        "lt_scan",
        "lt_core",
        "mt_scan",
        "ms_scan",
        "bc_scan",
        "bc_validate",
    }
)
JSON_ROWS_ADAPTER = "json_rows_v1"


def parse_input_timestamp(value: Any, field_name: str) -> dt.datetime:
    if not isinstance(value, str):
        raise MarketInputError(f"{field_name} 必须是 RFC3339 字符串")
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise MarketInputError(f"{field_name} 不是合法 RFC3339") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise MarketInputError(f"{field_name} 必须带时区")
    return parsed


def _now(value: dt.datetime | None) -> dt.datetime:
    current = value or dt.datetime.now(dt.UTC)
    if current.tzinfo is None or current.utcoffset() is None:
        raise MarketInputError("now 必须带时区")
    return current


@dataclass(frozen=True, slots=True)
class LaneInputResolution:
    """已验证的泳道输入包及稳定的审计证据。

    该对象有意不提供 xtdata 兼容对象。调用方必须明确选择后续适配器，未声明
    ``json_rows_v1`` 时由 :meth:`read_json_rows` fail-closed。
    """

    batch: str
    pack: MarketInputPack
    pack_sha256: str
    required: tuple[str, ...]
    optional: tuple[str, ...]
    evidence: Mapping[str, Any]

    def input_item(self, dataset: str) -> Mapping[str, Any]:
        """返回数据集或 artifact 的原始声明，不做隐式降级。"""

        payload = self.pack.payload
        datasets = payload["datasets"]
        artifacts = payload["artifacts"]
        if dataset in datasets:
            return datasets[dataset]
        if dataset in artifacts:
            return artifacts[dataset]
        raise MarketInputError(f"batch {self.batch} 缺少输入: {dataset}")

    def read_json_rows(self, dataset: str) -> list[dict[str, Any]]:
        """读取显式声明 ``json_rows_v1`` 的输入。

        旧泳道需要 DataFrame/xtdata API，不能猜测任意 JSON 的列语义；只有声明
        适配器且文件摘要已在解析阶段校验时才允许读取。
        """

        return read_input_json_rows(self.input_item(dataset), dataset, batch=self.batch)


def read_input_json_rows(
    item: Mapping[str, Any], dataset: str, *, batch: str
) -> list[dict[str, Any]]:
    """验证声明的适配器与原件字节，再解码 JSON 行。"""
    adapter = item.get("legacy_adapter")
    if adapter != JSON_ROWS_ADAPTER:
        raise MarketInputError(f"batch {batch} 输入 {dataset} 未声明兼容适配器 {JSON_ROWS_ADAPTER}")
    reference = item.get("reference")
    if not isinstance(reference, Mapping):
        raise MarketInputError(f"输入 {dataset}.reference 必须是对象")
    path = reference.get("path")
    if not isinstance(path, str) or not Path(path).is_absolute():
        raise MarketInputError(f"输入 {dataset}.reference.path 必须是绝对路径")
    try:
        digest = reference.get("sha256")
        raw = Path(path).read_bytes()
        if not isinstance(digest, str) or hashlib.sha256(raw).hexdigest() != digest.lower():
            raise MarketInputError(f"输入 {dataset} 的引用摘要不符或文件不存在")
        payload = json.loads(raw)
    except MarketInputError:
        raise
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MarketInputError(f"无法读取输入 {dataset} 的 JSON 行文件") from exc
    if not isinstance(payload, list) or any(not isinstance(row, Mapping) for row in payload):
        raise MarketInputError(f"输入 {dataset} 不是 JSON 对象行数组")
    return [dict(row) for row in payload]


def validate_limit_rows(
    rows: list[dict[str, Any]], biz_date: dt.date, stock_symbols: Set[str]
) -> tuple[dict[str, dict[str, Any]], dict[str, list[dict[str, Any]]]]:
    """校验 D/D-1 观察、请求域覆盖与涨停事件。"""
    from my_trader_pkg.intel.market_data_sync import FEED_COVERAGE_MIN
    from my_trader_pkg.market.trading_session import previous_trading_day

    days = {biz_date.isoformat(), previous_trading_day(biz_date).isoformat()}
    observations: dict[str, dict[str, Any]] = {}
    events: dict[tuple[str, str], dict[str, Any]] = {}
    for row in rows:
        day = row.get("biz_date")
        if not isinstance(day, str) or day not in days:
            raise MarketInputError("涨停池业务日不属于 D/D-1")
        if row.get("record_type") == "observation":
            checked = row.get("checked_symbols")
            if (
                day in observations
                or not isinstance(checked, list)
                or any(not isinstance(code, str) for code in checked)
            ):
                raise MarketInputError("涨停池观察范围缺失或重复")
            observations[day] = row
            if (
                stock_symbols
                and len(stock_symbols & set(checked)) / len(stock_symbols) < FEED_COVERAGE_MIN
            ):
                raise MarketInputError("涨停池观察范围未覆盖本次请求")
        elif row.get("record_type") == "event":
            symbol = row.get("symbol")
            if (
                not isinstance(symbol, str)
                or row.get("code") != symbol.split(".")[0]
                or (day, symbol) in events
            ):
                raise MarketInputError("涨停池事件身份非法或重复")
            for field in (
                "turnover",
                "seal_funds",
                "seal_amount",
                "circulation_mv",
                "float_mv",
                "seal_rate",
            ):
                value = row.get(field)
                if value is not None and (
                    isinstance(value, bool)
                    or not isinstance(value, (int, float))
                    or not math.isfinite(value)
                    or value < 0
                ):
                    raise MarketInputError(f"涨停池数值字段非法: {field}")
            for field in ("board_count", "blow_count", "break_times"):
                value = row.get(field)
                if value is not None and (type(value) is not int or value < 0):
                    raise MarketInputError(f"涨停池计数字段非法: {field}")
            for field in ("first_seal", "first_seal_time"):
                value = row.get(field)
                if value not in (None, ""):
                    if not isinstance(value, str):
                        raise MarketInputError(f"涨停时刻字段非法: {field}")
                    try:
                        dt.time.fromisoformat(value)
                    except ValueError as exc:
                        raise MarketInputError(f"涨停时刻字段非法: {field}") from exc
            events[day, symbol] = row
        else:
            raise MarketInputError("涨停池记录类型未知")
    if set(observations) != days:
        raise MarketInputError("涨停池缺少 D/D-1 显式观察，不能当零涨停")
    by_day: dict[str, list[dict[str, Any]]] = {day: [] for day in days}
    for (day, symbol), row in events.items():
        if symbol not in observations[day]["checked_symbols"]:
            raise MarketInputError("涨停池事件越出已观察范围")
        by_day[day].append(row)
    for day, row in observations.items():
        if row.get("limit_up_n") != len(by_day[day]):
            raise MarketInputError("涨停池事件数量与观察统计不一致")
    return observations, by_day


def resolve_lane_input(
    source: MarketInputPack | str | Path,
    batch: str,
    *,
    expected_sha256: str | None = None,
    verify_references: bool = True,
    now: dt.datetime | None = None,
    expected_business_day: dt.date | str | None = None,
    expected_cutoff_id: str | None = None,
    historical_date: dt.date | None = None,
) -> LaneInputResolution:
    """解析并校验三条泳道的输入包，失败时拒绝运行而非返回空结论。"""

    if batch not in LANE_BATCHES | {"preopen_brief"}:
        raise MarketInputError(f"泳道 {batch!r} 未开放 lane resolver")
    if isinstance(source, MarketInputPack):
        if expected_sha256 is not None and expected_sha256.lower() != source.pack_sha256:
            raise MarketInputError("pack 摘要不符")
        pack = source
        if verify_references:
            pack = MarketInputPack.from_dict(pack.as_dict(), verify_references=True)
    else:
        pack = MarketInputPack.read(
            source,
            expected_sha256=expected_sha256,
            verify_references=verify_references,
        )
    cutoff_id = expected_cutoff_id or LANE_CUTOFF_IDS.get(batch)
    payload = pack.validate_for_batch(
        batch,
        verify_references=verify_references,
        expected_business_day=expected_business_day,
        expected_cutoff_id=cutoff_id,
        historical_date=historical_date,
    )
    # 生产股票池泳道只消费 MiniQMT/xtdata 历史包。BigQMT RPC/HistoryPort
    # 只可用 ``validate_pack(..., allow_legacy_sources=True)`` 校验历史证据，
    # 生产 MarketInputPack 与这里的消费边界都必须明确阻断，
    # 防止执行桥被误接成行情 provider 或 fallback。
    requirement = get_batch_requirement(batch)
    for dataset in requirement.required:
        is_dataset = dataset in payload["datasets"]
        item = (payload["datasets"] if is_dataset else payload["artifacts"]).get(dataset)
        if not isinstance(item, Mapping):
            raise MarketInputError(f"batch {batch} 缺少 required 输入: {dataset}")
        try:
            validate_production_input_source(item, dataset=is_dataset)
        except Exception as exc:
            raise MarketInputError(
                f"{batch} 输入 {dataset} 禁止非 MiniQMT 行情来源: "
                f"provider={item.get('provider_id' if is_dataset else 'producer_id')!r}, "
                f"source_kind={item.get('source_kind')!r}"
            ) from exc
    created_at = parse_input_timestamp(payload["created_at"], "created_at")
    expires_at = parse_input_timestamp(payload["expires_at"], "expires_at")
    as_of = parse_input_timestamp(payload["as_of"], "as_of")
    if expires_at <= created_at:
        raise MarketInputError("pack expires_at 必须晚于 created_at")
    current = _now(now)
    if expires_at <= current:
        raise MarketInputError(f"pack 已过期: expires_at={payload['expires_at']}")
    if as_of > current:
        raise MarketInputError("pack as_of 不得晚于当前时间")

    return LaneInputResolution(
        batch=batch,
        pack=pack,
        pack_sha256=pack.pack_sha256,
        required=tuple(requirement.required),
        optional=tuple(requirement.optional),
        evidence=market_input_evidence(pack, batch),
    )


def market_input_evidence(pack: MarketInputPack, batch: str) -> dict[str, Any]:
    """从已校验包提取所需及已声明可选输入的统一血缘，不代替入口校验。"""

    payload = pack.payload
    requirement = get_batch_requirement(batch)
    required = tuple(requirement.required)
    optional = tuple(requirement.optional)
    input_names = required + tuple(
        name for name in optional if name in payload["datasets"] or name in payload["artifacts"]
    )
    producer_ids: set[str] = set()
    producer_run_ids: set[str] = set()
    quality_receipt_ids: set[str] = set()
    manifest_hashes: set[str] = set()
    evidence = {
        "batch": batch,
        "pack_id": payload["pack_id"],
        "pack_sha256": pack.pack_sha256,
        "business_day": payload["business_day"],
        "cutoff_id": payload["cutoff_id"],
        "as_of": payload["as_of"],
        "purpose": payload["purpose"],
        "inputs": {
            name: _input_evidence(
                payload,
                name,
                producer_ids=producer_ids,
                producer_run_ids=producer_run_ids,
                quality_receipt_ids=quality_receipt_ids,
                manifest_hashes=manifest_hashes,
            )
            for name in input_names
        },
    }
    evidence["lineage"] = {
        "producer_ids": sorted(producer_ids),
        "producer_run_ids": sorted(producer_run_ids),
        "quality_receipt_ids": sorted(quality_receipt_ids),
        "manifest_hashes": sorted(manifest_hashes),
    }
    return evidence


def _input_evidence(
    payload: Mapping[str, Any],
    name: str,
    *,
    producer_ids: set[str],
    producer_run_ids: set[str],
    quality_receipt_ids: set[str],
    manifest_hashes: set[str],
) -> dict[str, Any]:
    """保留 required 输入的 producer/quality/manifest/receipt 血缘。"""

    datasets = payload["datasets"]
    artifacts = payload["artifacts"]
    item = datasets[name] if name in datasets else artifacts[name]
    dataset = name in datasets
    provenance = item.get("provenance") if dataset else item
    provenance = provenance if isinstance(provenance, Mapping) else {}
    producer_id = str(item.get("provider_id" if dataset else "producer_id") or "")
    producer_run_id = str(provenance.get("producer_run_id") or item.get("producer_run_id") or "")
    quality_evidence = provenance.get("quality_evidence")
    collection_receipt = provenance.get("collection_receipt")
    manifest = (
        provenance.get("manifest")
        or provenance.get("manifest_ref")
        or item.get("manifest")
        or payload.get("manifest")
    )
    quality_receipt_id = ""
    if isinstance(quality_evidence, Mapping):
        quality_receipt_id = str(
            quality_evidence.get("receipt_id")
            or quality_evidence.get("quality_receipt_id")
            or quality_evidence.get("run_id")
            or ""
        )
    manifest_hash = ""
    if isinstance(manifest, Mapping):
        manifest_hash = str(manifest.get("manifest_hash") or manifest.get("sha256") or "")
    elif isinstance(manifest, str):
        manifest_hash = manifest.strip()
    if producer_id:
        producer_ids.add(producer_id)
    if producer_run_id:
        producer_run_ids.add(producer_run_id)
    if quality_receipt_id:
        quality_receipt_ids.add(quality_receipt_id)
    if manifest_hash:
        manifest_hashes.add(manifest_hash)
    return {
        "provider_id": item.get("provider_id") if dataset else None,
        "producer_id": producer_id,
        "source_kind": item.get("source_kind"),
        "producer_run_id": producer_run_id,
        "quality_status": (
            provenance.get("quality_status") if dataset else item.get("quality_status")
        ),
        "quality_evidence": quality_evidence,
        "quality_receipt_id": quality_receipt_id,
        "manifest": manifest,
        "manifest_hash": manifest_hash,
        "collection_receipt": collection_receipt,
    }


__all__ = [
    "parse_input_timestamp",
    "read_input_json_rows",
    "validate_limit_rows",
    "JSON_ROWS_ADAPTER",
    "LANE_BATCHES",
    "LaneInputResolution",
    "market_input_evidence",
    "resolve_lane_input",
]
