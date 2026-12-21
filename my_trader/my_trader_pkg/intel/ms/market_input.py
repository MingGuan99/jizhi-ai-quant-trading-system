"""ms_scan 的统一行情输入校验与显式 pack 装载。

P1 只在批入口做边界收口：生产批必须收到经过 ``MarketDataProvider``
校验的 ``MarketInputPack``，缺失或失效时在任何池写入之前拒绝执行。
该模块不实现行情取数，也不提供湖仓或 xtquant 回退。
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import date
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.market_data.registry import get_batch_requirement

MS_REQUIRED_DATASETS = get_batch_requirement("ms_scan").required
_READY_STATES = frozenset({"READY", "OK", "VALID", "ready", "ok", "valid"})
_FORBIDDEN_SOURCES = frozenset(
    {
        "bigqmt",
        "miniqmt",
        "miniqmt_xtquant",
        "xtquant",
        "xtdata_realtime",
        "lakehouse",
        "akshare",
    }
)
_ALLOWED_SOURCES = frozenset({"miniquote_xtdata_history", "fake", "artifact_store"})


class MarketInputPackError(ValueError):
    """统一行情 pack 不满足 ms_scan required 合同。"""


def _source_root(value: Any) -> str:
    return str(value or "").strip().lower().split("/", 1)[0]


def _validate_source_contract(pack: Any, datasets: Mapping[str, Any]) -> None:
    top_source = _source_root(_field(pack, "source_kind", _field(pack, "provider", "")))
    seen: set[str] = set()
    for name, item in datasets.items():
        if not isinstance(item, Mapping):
            raise MarketInputPackError(f"MarketInputPack 输入 {name} 必须是对象")
        provider = item.get("provider_id") or item.get("producer_id")
        source = item.get("source_kind") or item.get("provider") or top_source
        if name in MS_REQUIRED_DATASETS and not isinstance(item.get("source_kind"), str):
            raise MarketInputPackError(f"MarketInputPack 输入 {name} 缺少 source_kind")
        provider_root = _source_root(provider)
        source_root = _source_root(source)
        if not provider_root or not source_root:
            raise MarketInputPackError(f"MarketInputPack 输入 {name} 缺少 provider_id/source_kind")
        if source_root != "artifact_store" and provider_root != source_root:
            raise MarketInputPackError(
                f"MarketInputPack 输入 {name} provider_id/source_kind 不一致: {provider!r} != {source!r}"
            )
        if source_root not in _ALLOWED_SOURCES:
            raise MarketInputPackError(f"MarketInputPack 来源不承担日频行情: {source!r}")
        evidence = item.get("capability_evidence")
        if name in MS_REQUIRED_DATASETS and (not isinstance(evidence, Mapping) or not evidence):
            raise MarketInputPackError(f"MarketInputPack 输入 {name}.capability_evidence 缺失")
        seen.add(source_root)
    if not seen and not top_source:
        raise MarketInputPackError("MarketInputPack 缺少 provider/source_kind 证据")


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


def _dataset_map(pack: Any) -> Mapping[str, Any]:
    datasets = _field(pack, "datasets")
    if isinstance(datasets, Mapping):
        return datasets
    data = _field(pack, "data")
    if isinstance(data, Mapping):
        return data
    return {}


def validate_ms_market_input_pack(pack: Any, business_day: date) -> dict[str, Any]:
    """校验 ms_scan required pack，并返回可写入 heartbeat 的证据摘要。

    兼容 dataclass、映射和 P0 实现的只读属性，避免在消费端重建第二套 pack
    结构。任何未知状态、来源或缺失数据集均 fail-closed。
    """

    if pack is None:
        raise MarketInputPackError("ms_scan 缺少 MarketInputPack")

    from my_trader_pkg.intel.market_data.pack import MarketInputPack

    if isinstance(pack, MarketInputPack):
        from my_trader_pkg.intel.market_data.lane_resolver import resolve_lane_input

        try:
            resolved = resolve_lane_input(pack, "ms_scan", expected_business_day=business_day)
        except (OSError, TypeError, ValueError) as exc:
            raise MarketInputPackError(f"ms_scan MarketInputPack 校验失败: {exc}") from exc
        return dict(resolved.evidence)

    state = _field(pack, "state", _field(pack, "status"))
    if state is not None and str(state) not in _READY_STATES:
        raise MarketInputPackError(f"MarketInputPack 状态不可消费: {state!r}")

    pack_day = _normalise_day(
        _field(pack, "business_day", _field(pack, "biz_date", _field(pack, "date")))
    )
    expected_day = business_day.isoformat()
    if pack_day is not None and pack_day != expected_day:
        raise MarketInputPackError(
            f"MarketInputPack 业务日不匹配: pack={pack_day}, expected={expected_day}"
        )

    source_kind = (
        str(_field(pack, "source_kind", _field(pack, "provider", "")) or "").strip().lower()
    )

    datasets = _dataset_map(pack)
    _validate_source_contract(pack, datasets)
    # P0 pack 的来源通常记录在每个 DatasetResult，而不是顶层。统一收集后
    # 执行同一白名单校验，避免通过空顶层 source_kind 绕过来源边界。
    dataset_sources = {
        str(_field(item, "source_kind", _field(item, "provider", "")) or "").strip().lower()
        for item in datasets.values()
    }
    dataset_sources.discard("")
    provider_sources = {
        str(_field(item, "provider_id", _field(item, "producer_id", "")) or "").strip().lower()
        for item in datasets.values()
    }
    for provider in sorted(provider_sources - {""}):
        if "bigqmt" in provider:
            raise MarketInputPackError(f"MarketInputPack provider 被禁止: {provider}")
    all_sources = {source_kind, *dataset_sources} - {""}
    for source in sorted(all_sources):
        if source in _FORBIDDEN_SOURCES or any(x in source for x in _FORBIDDEN_SOURCES):
            raise MarketInputPackError(f"MarketInputPack 来源被禁止: {source}")
        if source not in _ALLOWED_SOURCES:
            raise MarketInputPackError(f"MarketInputPack 来源未登记: {source}")
    missing: list[str] = []
    invalid: list[str] = []
    for name in MS_REQUIRED_DATASETS:
        item = datasets.get(name)
        if item is None:
            missing.append(name)
            continue
        item_state = _field(item, "state", _field(item, "status", "READY"))
        if str(item_state) not in _READY_STATES:
            invalid.append(f"{name}:{item_state}")
        coverage = _field(item, "coverage_ratio", _field(item, "coverage"))
        if coverage is not None:
            try:
                if isinstance(coverage, Mapping):
                    coverage = coverage.get("pct", coverage.get("ratio"))
                numeric_coverage = float(coverage)
                if numeric_coverage <= 0.0:
                    invalid.append(f"{name}:coverage={coverage}")
            except (TypeError, ValueError):
                invalid.append(f"{name}:coverage={coverage!r}")
    if missing or invalid:
        detail = []
        if missing:
            detail.append("missing=" + ",".join(missing))
        if invalid:
            detail.append("invalid=" + ",".join(invalid))
        raise MarketInputPackError("ms_scan required 数据集不可消费: " + "; ".join(detail))

    evidence = _field(pack, "evidence", {})
    if not isinstance(evidence, Mapping):
        evidence = {}
    result = {
        "pack_id": str(_field(pack, "pack_id", _field(pack, "id", "")) or ""),
        "pack_sha256": str(
            _field(pack, "pack_sha256", _field(pack, "sha256", _field(pack, "artifact_sha256", "")))
            or ""
        ),
        "source_kind": source_kind
        or str(evidence.get("source_kind") or "")
        or (next(iter(dataset_sources)) if len(dataset_sources) == 1 else ""),
        "business_day": expected_day,
        "datasets": list(MS_REQUIRED_DATASETS),
    }
    result.update({str(k): v for k, v in evidence.items()})
    return result


def load_market_input_pack(
    path: str | Path,
    *,
    expected_sha256: str = "",
    business_day: date,
) -> Any:
    """从显式文件加载 P0 ``MarketInputPack``，禁止隐式回退。

    P0 的实现可通过 ``load``/``read``/``from_file`` 任一类方法提供解析；若暂未
    安装该模块则直接报错，避免把普通 JSON 或 lakehouse 文件冒充生产 pack。
    """

    pack_path = Path(path)
    try:
        from my_trader_pkg.intel.market_data import MarketInputPack
    except ImportError as exc:  # pragma: no cover - P0 合入后由正常路径覆盖
        raise MarketInputPackError("MarketInputPack P0 模块不可用") from exc

    pack: Any = None
    digest_checked = not bool(expected_sha256)
    for method_name in ("read", "load", "from_file"):
        method = getattr(MarketInputPack, method_name, None)
        if callable(method):
            if expected_sha256 and method_name != "read":
                continue
            try:
                if method_name == "read":
                    pack = method(
                        pack_path,
                        expected_sha256=expected_sha256 or None,
                        verify_references=True,
                    )
                    digest_checked = True
                else:
                    pack = method(pack_path)
            except TypeError as exc:
                if expected_sha256:
                    raise MarketInputPackError(
                        "MarketInputPack.read 不支持规范化 JSON 摘要校验"
                    ) from exc
                pack = method(pack_path)
            break
    if pack is None:
        if expected_sha256 and not digest_checked:
            raise MarketInputPackError("MarketInputPack 未提供支持 expected_sha256 的 read 方法")
        try:
            raw = pack_path.read_bytes()
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise MarketInputPackError("MarketInputPack 解析失败") from exc
        ctor = getattr(MarketInputPack, "from_dict", None) or getattr(
            MarketInputPack, "from_mapping", None
        )
        if not callable(ctor):
            raise MarketInputPackError("MarketInputPack 未提供 load/read/from_file/from_mapping")
        pack = ctor(payload)
        if expected_sha256:
            actual_sha256 = str(
                _field(
                    pack,
                    "pack_sha256",
                    _field(pack, "sha256", _field(pack, "artifact_sha256", "")),
                )
                or ""
            )
            if not actual_sha256 or actual_sha256 != expected_sha256:
                raise MarketInputPackError("MarketInputPack 规范化 JSON 摘要不匹配")
    validate_ms_market_input_pack(pack, business_day)
    return pack


def pack_board_loader(pack: Any, *, file_source: Any = None):
    """返回 pack 提供的板序列装载器，未提供时返回 ``None``。

    文件包复用泳道的实际板序列装载器。批次已创建文件源时，由板序列、涨停事件与因子共用。
    """
    from my_trader_pkg.intel.market_data import MarketInputPack

    if isinstance(pack, MarketInputPack):
        from my_trader_pkg.intel.ms.market_loader import _default_board_loader
        from my_trader_pkg.intel.pool_file_inputs import PoolFileInputs

        def load(cfg, codes, business_day):
            source = file_source
            if source is None:
                source = PoolFileInputs(pack, "ms_scan", codes, business_day)
            return _default_board_loader(cfg, codes, business_day, xtdata=source)

        return load

    for name in ("board_loader", "load_board_series", "resolve_board_series"):
        fn = _field(pack, name)
        if callable(fn):
            return fn
    return None


def pack_factor_loader(pack: Any):
    """返回 pack 提供的因子装载器，未提供时返回 ``None``。"""

    for name in ("factor_loader", "load_factors", "resolve_factors"):
        fn = _field(pack, name)
        if callable(fn):
            return fn
    return None


__all__ = [
    "MS_REQUIRED_DATASETS",
    "MarketInputPackError",
    "load_market_input_pack",
    "pack_board_loader",
    "pack_factor_loader",
    "validate_ms_market_input_pack",
]
