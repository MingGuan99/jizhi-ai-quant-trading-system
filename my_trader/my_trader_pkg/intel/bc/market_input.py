"""冰川行情包边界校验及生产、历史输入适配。"""

from __future__ import annotations

import datetime as dt
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any

from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.intel.market_data import MarketInputPack
from my_trader_pkg.intel.market_data.errors import MarketInputError
from my_trader_pkg.intel.market_data.lane_resolver import (
    parse_input_timestamp,
    read_input_json_rows,
    resolve_lane_input,
    validate_limit_rows,
)
from my_trader_pkg.intel.market_data.registry import get_batch_requirement

BC_REQUIRED_DATASETS = get_batch_requirement("bc_scan").required

_FORBIDDEN_SOURCE_PARTS = frozenset(
    {"bigqmt", "miniqmt", "xtquant", "xtdata_realtime", "lakehouse", "akshare"}
)
_READY_STATES = frozenset({"READY", "OK", "VALID", "PASS", "PROVEN", "HEALTHY"})
# 生产白名单不含 ``fake``（2026-11-24 审计 BC-19）：FakeProvider 只服务契约测试，
# 测试需要时 monkeypatch 本常量注入，不得回加到生产白名单。
_ALLOWED_SOURCES = frozenset({"miniquote_xtdata_history", "artifact_store"})


class BcMarketInputPackError(ValueError):
    """bc_scan required MarketInputPack 不可消费。"""


def _source_root(value: Any) -> str:
    return str(value or "").strip().lower().split("/", 1)[0]


def _validate_source_contract(payload: Mapping[str, Any]) -> None:
    datasets = payload.get("datasets", {})
    artifacts = payload.get("artifacts", {})
    if not isinstance(datasets, Mapping) or not isinstance(artifacts, Mapping):
        raise BcMarketInputPackError("bc_scan datasets/artifacts 必须是对象")
    seen: set[str] = set()
    for name, item in (*datasets.items(), *artifacts.items()):
        if not isinstance(item, Mapping):
            raise BcMarketInputPackError(f"bc 输入 {name} 必须是对象")
        is_dataset = name in BC_REQUIRED_DATASETS
        provider = item.get("provider_id") or item.get("producer_id")
        source = item.get("source_kind") or provider
        if is_dataset and not isinstance(item.get("source_kind"), str):
            raise BcMarketInputPackError(f"bc 输入 {name} 缺少 source_kind")
        provider_root = _source_root(provider)
        source_root = _source_root(source)
        if not provider_root or not source_root:
            raise BcMarketInputPackError(f"bc 输入 {name} 缺少 provider_id/source_kind")
        if source_root != "artifact_store" and provider_root != source_root:
            raise BcMarketInputPackError(
                f"bc 输入 {name} provider_id/source_kind 不一致: {provider!r} != {source!r}"
            )
        if source_root not in _ALLOWED_SOURCES:
            raise BcMarketInputPackError(f"bc_scan 来源不承担日频行情: {source!r}")
        seen.add(source_root)
        if is_dataset:
            evidence = item.get("capability_evidence")
            if not isinstance(evidence, Mapping) or not evidence:
                raise BcMarketInputPackError(f"bc 输入 {name}.capability_evidence 缺失")
    if not seen:
        raise BcMarketInputPackError("bc_scan 缺少 provider/source_kind 证据")


def _payload(pack: Any) -> Mapping[str, Any]:
    if isinstance(pack, Mapping):
        return pack
    value = getattr(pack, "payload", None)
    return value if isinstance(value, Mapping) else {}


def _field(value: Any, key: str, default: Any = None) -> Any:
    if isinstance(value, Mapping):
        return value.get(key, default)
    found = getattr(value, key, default)
    if found is not default:
        return found
    payload = getattr(value, "payload", None)
    if isinstance(payload, Mapping):
        return payload.get(key, default)
    return default


def _normalise_day(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, date):
        return value.isoformat()
    text = str(value).strip()
    if len(text) == 8 and text.isdigit():
        return f"{text[:4]}-{text[4:6]}-{text[6:]}"
    return text or None


def _simple_validate(payload: Mapping[str, Any], business_day: date) -> None:
    datasets = payload.get("datasets")
    if not isinstance(datasets, Mapping):
        raise BcMarketInputPackError("bc_scan 缺少 datasets")
    missing: list[str] = []
    invalid: list[str] = []
    for name in BC_REQUIRED_DATASETS:
        item = datasets.get(name)
        if item is None:
            missing.append(name)
            continue
        state = str(_field(item, "state", _field(item, "status", "READY"))).upper()
        if state not in _READY_STATES:
            invalid.append(f"{name}:state={state}")
        coverage = _field(item, "coverage_ratio", _field(item, "coverage"))
        if isinstance(coverage, Mapping):
            coverage = coverage.get("pct", coverage.get("ratio"))
        if coverage is not None:
            try:
                if float(coverage) <= 0:
                    invalid.append(f"{name}:coverage={coverage}")
            except (TypeError, ValueError):
                invalid.append(f"{name}:coverage={coverage!r}")
    pack_day = _normalise_day(
        payload.get("business_day", payload.get("biz_date", payload.get("date")))
    )
    if pack_day is not None and pack_day != business_day.isoformat():
        invalid.append(f"business_day={pack_day}")
    if missing or invalid:
        parts: list[str] = []
        if missing:
            parts.append("missing=" + ",".join(missing))
        if invalid:
            parts.append("invalid=" + ",".join(invalid))
        raise BcMarketInputPackError("bc_scan required 数据集不可消费: " + "; ".join(parts))


def validate_bc_market_input_pack(pack: Any, business_day: date) -> dict[str, Any]:
    """按 P0 bc_scan 合同校验 required 输入并返回血缘证据。"""

    if pack is None:
        raise BcMarketInputPackError("bc_scan 缺少 MarketInputPack")
    payload = _payload(pack)
    if not payload:
        raise BcMarketInputPackError("bc_scan MarketInputPack payload 不可读")
    if "schema_version" in payload:
        try:
            typed = (
                pack if isinstance(pack, MarketInputPack) else MarketInputPack.from_dict(payload)
            )
            resolution = resolve_lane_input(
                typed,
                "bc_scan",
                expected_business_day=business_day,
                historical_date=business_day if payload.get("purpose") == "backfill" else None,
            )
        except (OSError, TypeError, ValueError) as exc:
            raise BcMarketInputPackError(f"bc_scan required pack 校验失败: {exc}") from exc
        return dict(resolution.evidence)

    _simple_validate(payload, business_day)
    _validate_source_contract(payload)

    datasets = payload.get("datasets", {})
    artifacts = payload.get("artifacts", {})
    source_kinds = {
        str(item.get("source_kind") or "").lower()
        for item in datasets.values()
        if isinstance(item, Mapping) and item.get("source_kind")
    }
    source_kinds.update(
        str(item.get("source_kind") or "").lower()
        for item in artifacts.values()
        if isinstance(item, Mapping) and item.get("source_kind")
    )
    provider_ids = {
        str(item.get("provider_id") or item.get("producer_id") or "").strip().lower()
        for item in (*datasets.values(), *artifacts.values())
        if isinstance(item, Mapping)
    }
    for provider_id in sorted(provider_ids - {""}):
        if "bigqmt" in provider_id:
            raise BcMarketInputPackError(f"bc_scan provider 被禁止: {provider_id}")
    source_kind = str(payload.get("source_kind") or "").lower()
    all_sources = {source_kind, *source_kinds} - {""}
    for source in sorted(all_sources):
        if any(part in source for part in _FORBIDDEN_SOURCE_PARTS):
            raise BcMarketInputPackError(f"bc_scan 来源被禁止: {source}")
        if source not in _ALLOWED_SOURCES:
            raise BcMarketInputPackError(f"bc_scan 来源未登记: {source}")
    pack_day = _normalise_day(payload.get("business_day")) or business_day.isoformat()
    pack_sha = _field(pack, "pack_sha256", payload.get("pack_sha256", ""))
    return {
        "pack_id": str(payload.get("pack_id") or _field(pack, "pack_id", "")),
        "pack_sha256": str(pack_sha or ""),
        "business_day": pack_day,
        "source_kind": source_kind or (next(iter(source_kinds)) if len(source_kinds) == 1 else ""),
        "datasets": list(BC_REQUIRED_DATASETS),
    }


def pack_market_loader(pack: Any):
    """返回 pack/provider 提供的 bc 市场装载器，不提供时返回 None。"""

    from my_trader_pkg.intel.pool_file_inputs import file_loader

    if isinstance(pack, MarketInputPack):
        return file_loader(pack, "bc_scan")
    for name in ("market_loader", "load_market", "resolve_market", "load_bc_market"):
        fn = _field(pack, name)
        if callable(fn):
            return fn
    return None


#: 资料库文档逐标的提供的盘中字段。行业不在此列：R1（2026-12-03）起行业只取行情包
#: 申万一级映射，文档行业不再采用，因此不计「文档缺失字段」（缺口另由 bc_scan 的
#: 「行业源不可用」/``input_gaps`` 表达）。
_INTRADAY_FIELDS = {
    "break_times": "开板次数",
    "first_seal": "首封时间",
    "seal_amount": "封板金额",
}
_DAILY_UNKNOWN_FIELDS = (
    *_INTRADAY_FIELDS,
    "industry",
    "blow_count",
    "first_seal_time",
    "seal_funds",
    "seal_rate",
    "turnover",
    "circulation_mv",
    "float_mv",
)


def historical_limit_notes(
    upstream: dict[str, Any], *, independent_daily_n: int
) -> list[tuple[str, bool]]:
    """没有名单、已观察零涨停、字段未知分别留痕。"""
    notes = []
    for key, label in (("today", "当日"), ("previous", "前一交易日")):
        evidence = upstream["limit_pool"][key]
        day = evidence["business_day"]
        state = evidence["state"]
        conflicts = evidence.get("conflicting_document_codes") or []
        if conflicts:
            notes.append((f"{label}涨停文档与封存名单冲突: {day}（{len(conflicts)} 只）", True))
        if state == "unavailable":
            notes.append((f"{label}涨停池不可用: {day}（无资料库记录或封存观察）", True))
        elif state == "observed_empty":
            conflict = key == "today" and independent_daily_n > 0
            detail = f"与冰川 1d 复算 {independent_daily_n} 只不一致" if conflict else "观测范围内"
            notes.append((f"{label}封存涨停池记录零涨停: {day}（{detail}）", conflict))
        else:
            unknown = ", ".join(
                f"{_INTRADAY_FIELDS[field]} {count} 只"
                for field, count in evidence["unknown_field_rows_n"].items()
                if count
            )
            if unknown:
                notes.append((f"{label}涨停名单可用，盘中字段缺失: {day}（{unknown}）", True))
    return notes


def previous_limit_known(
    market: Mapping[str, Any],
    prev_rows: list[Any],
    prev_day: date,
    limit_history: Mapping[str, Any],
) -> bool:
    """前一交易日涨停名单是否已知：有行、行情包观察过该日，或封存观察为零涨停。

    未知时题材首日不可判（``None``），不得把「名单缺失」当成「前一日无同行业涨停」（C-02）。
    """
    return (
        bool(prev_rows)
        or prev_day.isoformat() in market.get("limit_pool_observed_days", [])
        or limit_history.get("previous", {}).get("state") == "observed_empty"
    )


def _validate_observation(row: dict[str, Any]) -> None:
    from my_trader_pkg.intel.market_data_sync import FEED_COVERAGE_MIN

    expected = row.get("expected_symbols")
    checked = row["checked_symbols"]
    if (
        not isinstance(expected, list)
        or not expected
        or any(
            not isinstance(symbol, str) or route_plain_to_xt_symbol(symbol.split(".")[0]) != symbol
            for symbol in expected
        )
    ):
        raise MarketInputError("历史涨停池应观察证券身份非法")
    expected_set = set(expected)
    checked_set = set(checked)
    if len(expected_set) != len(expected) or len(checked_set) != len(checked):
        raise MarketInputError("历史涨停池应观察或已观察证券重复")
    if checked_set - expected_set:
        raise MarketInputError("历史涨停池已观察证券越出应观察域")
    expected_n, observed_n = len(expected), len(checked)
    if (
        any(
            type(row.get(field)) is not int
            for field in ("expected_n", "observed_n", "unknown_n", "limit_up_n")
        )
        or row.get("expected_n") != expected_n
        or row.get("observed_n") != observed_n
        or row.get("unknown_n") != expected_n - observed_n
        or row.get("ratio") != observed_n / expected_n
        or observed_n / expected_n < FEED_COVERAGE_MIN
        or row.get("zero_conclusion") != "OBSERVED_SCOPE_ONLY"
    ):
        raise MarketInputError("历史涨停池观察数量或覆盖率不符")


@dataclass(frozen=True, slots=True)
class HistoricalLimitPool:
    """通过原件字节、交易日与观察时点核验的封存成员。"""

    observations: dict[str, dict[str, Any]]
    events: dict[str, list[dict[str, Any]]]
    provenance: dict[str, Any]

    @classmethod
    def read(
        cls, identity: dict[str, Any], day: dt.date, *, checked_at: dt.datetime
    ) -> HistoricalLimitPool:
        if "limit_pool" not in identity["datasets"]:
            return cls({}, {}, {})
        item = identity["limit_pool_dataset"]
        if not isinstance(item, dict):
            raise MarketInputError("历史涨停池数据集声明非法")
        rows = read_input_json_rows(item, "limit_pool", batch="bc_historical")
        capability = item.get("capability_evidence")
        source_sha = identity["stock_daily_sha256"]
        if (
            not isinstance(capability, dict)
            or capability.get("provider") != "local_1d"
            or capability.get("source_mode") != "fixed_historical_pack"
            or capability.get("historical_backfill") is not True
            or capability.get("source_reference_sha256") != source_sha
            or item.get("latest_data_day") != day.isoformat()
            or identity["cutoff_id"] != "afterclose"
        ):
            raise MarketInputError("历史涨停池来源、业务日或盘后身份不符")
        as_of = parse_input_timestamp(identity["as_of"], "历史涨停池封存 as_of")
        available = parse_input_timestamp(identity["historical_available_at"], "历史涨停池可用时点")
        observed = parse_input_timestamp(
            capability.get("source_observed_at"), "历史涨停池源观察时点"
        )
        if (
            not dt.datetime.combine(day, dt.time(15), tzinfo=CN_TZ)
            <= observed
            <= available
            <= as_of
            <= checked_at
            or observed
            != parse_input_timestamp(identity["source_observed_at"], "历史涨停池封存观察时点")
            or available
            != parse_input_timestamp(
                capability.get("historical_available_at"), "历史涨停池源可用时点"
            )
        ):
            raise MarketInputError("历史涨停池观察、可用或封存时点不符")
        observations, events = validate_limit_rows(rows, day, frozenset())
        for row in rows:
            if row.get("date") != row["biz_date"] or row.get("provider") != "local_1d":
                raise MarketInputError("历史涨停池行日期或来源不符")
            if row["record_type"] == "event" and any(
                row.get(field) not in (None, "") for field in _DAILY_UNKNOWN_FIELDS
            ):
                raise MarketInputError("历史日线涨停池包含无证据的盘中或行业字段")
        for key, row in observations.items():
            _validate_observation(row)
            start = row.get("window_start")
            if not isinstance(start, str):
                raise MarketInputError(f"历史涨停池 {key} 观察窗口起点非法")
            try:
                window_start = dt.date.fromisoformat(start)
            except ValueError as exc:
                raise MarketInputError(f"历史涨停池 {key} 观察窗口起点非法") from exc
            if (
                row.get("source_reference_sha256") != source_sha
                or parse_input_timestamp(row.get("source_observed_at"), "历史涨停池行观察时点")
                != observed
                or row.get("window_end") != day.isoformat()
                or window_start > dt.date.fromisoformat(min(observations))
            ):
                raise MarketInputError(f"历史涨停池 {key} 观察原件或窗口不符")
        return cls(
            observations,
            events,
            {
                "reference_sha256": item["reference"]["sha256"],
                "source_observed_at": observed.isoformat(),
                "pack_as_of": as_of.isoformat(),
                "historical_membership": capability.get("historical_membership", "UNKNOWN"),
            },
        )

    def sealed_event_codes(self, day: dt.date) -> set[str]:
        """封存成员独立于同码资料库文档提供的盘中属性。"""
        return {row["code"] for row in self.events.get(day.isoformat(), [])}

    def select(
        self, day: dt.date, requested_codes: list[str], documents: list[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        from my_trader_pkg.intel.market_data_sync import FEED_COVERAGE_MIN

        key = day.isoformat()
        if not self.observations:
            return _select_limit_rows(key, documents)
        observation = self.observations.get(key)
        if observation is None:
            raise MarketInputError(f"历史涨停池不覆盖业务日 {key}")
        requested = {route_plain_to_xt_symbol(code) for code in requested_codes}
        checked = set(observation["checked_symbols"])
        covered_n = len(requested & checked)
        if None in requested or (requested and covered_n / len(requested) < FEED_COVERAGE_MIN):
            raise MarketInputError(f"历史涨停池 {key} 观察范围未覆盖本次请求")
        events = self.events[key]
        sealed_codes = self.sealed_event_codes(day)
        conflicts = {
            row["code"]
            for row in documents
            if row["code"] not in sealed_codes and route_plain_to_xt_symbol(row["code"]) in checked
        }
        rows, evidence = _select_limit_rows(
            key, [row for row in documents if row["code"] not in conflicts], events=events
        )
        evidence.update(
            **self.provenance,
            document_rows_n=len(documents),
            conflicting_document_codes=sorted(conflicts),
            observed_symbols_n=observation["observed_n"],
            expected_symbols_n=observation["expected_n"],
            request_covered_n=covered_n,
            requested_n=len(requested),
            zero_conclusion=observation["zero_conclusion"],
        )
        return rows, evidence


def _select_limit_rows(
    day: str, documents: list[dict[str, Any]], *, events: list[dict[str, Any]] | None = None
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """逐标的保留资料库字段，只用封存日线补足缺席的成员。"""
    by_code = {row["code"]: row for row in documents}
    sealed_only = [row for row in events or [] if row["code"] not in by_code]
    rows = [*by_code.values(), *sealed_only]
    unknown_fields = {
        field: sum(row.get(field) in (None, "") for row in rows) for field in _INTRADAY_FIELDS
    }
    return rows, {
        "business_day": day,
        "state": "available"
        if rows
        else ("observed_empty" if events is not None else "unavailable"),
        "document_rows_n": len(documents),
        "sealed_event_rows_n": len(events) if events is not None else None,
        "sealed_only_rows_n": len(sealed_only),
        "unknown_field_rows_n": unknown_fields,
        "sources": [
            source
            for source, used in (
                ("sandbox_db_documents_zt_pool", bool(documents)),
                ("sealed_local_1d", events is not None),
            )
            if used
        ],
    }


def dispatch_limit_binding(
    pack: MarketInputPack, day: date, investable: list[str]
) -> dict[str, Any]:
    """派发前轻量探针的涨停行绑定（冰川池审计 A-03 步骤 4）：不装载全市场 K 线。

    按 R4 建议裁决（已由用户采纳）。与扫描写方 ``PoolFileInputs`` 同一解析闸
    （``resolve_lane_input`` 校验泳道合同与引用摘要，``read_json_rows`` 校验涨停池原件字节）
    和同一 ``validate_limit_rows``（D/D-1 显式观察、请求域覆盖、事件身份），请求域同为
    可投域 ∪ 涨停事件标的。返回当日涨停事件行（扫描成员）与计数，供调用方对文档计数。
    """
    if not isinstance(pack, MarketInputPack):
        raise BcMarketInputPackError("bc 派发探针需要已按发布收据读出的行情包")
    resolution = resolve_lane_input(pack, "bc_scan", expected_business_day=day)
    rows = resolution.read_json_rows("limit_pool")
    events = [row for row in rows if row.get("record_type") == "event"]
    codes = sorted(set(investable) | {str(row.get("code")) for row in events})
    symbols = {route_plain_to_xt_symbol(code) for code in codes}
    if None in symbols:
        raise BcMarketInputPackError("bc 派发探针请求域含无法解析的证券代码")
    validate_limit_rows(rows, day, {symbol for symbol in symbols if symbol is not None})
    today = [row for row in events if row.get("biz_date") == day.isoformat()]
    return {
        "pack_sha256": resolution.pack_sha256,
        "limit_rows": today,
        "limit_events_n": len(today),
    }


__all__ = [
    "BC_REQUIRED_DATASETS",
    "BcMarketInputPackError",
    "HistoricalLimitPool",
    "dispatch_limit_binding",
    "historical_limit_notes",
    "pack_market_loader",
    "previous_limit_known",
    "validate_bc_market_input_pack",
]
