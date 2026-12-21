"""lt_scan 的 MarketInputPack 边界。

lt_scan 只消费经过统一行情输入合同校验的生产 pack；本模块不负责取数，
也不允许在 pack 缺失或校验失败时回退到其它行情通道。
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.market_data import MarketInputPack
from my_trader_pkg.intel.market_data.errors import MarketInputError
from my_trader_pkg.intel.market_data.registry import get_batch_requirement


class MarketInputPackError(ValueError):
    """lt_scan 的统一行情输入包不满足 required 合同。"""


def validate_lt_market_input_pack(
    pack: Any,
    business_day: Any,
    historical_date: dt.date | None = None,
    *,
    batch: str = "lt_scan",
) -> dict[str, Any]:
    """校验 lt 泳道（默认 lt_scan）的 required 输入，并返回最小血缘摘要。

    ``historical_date`` 是显式历史日（``purpose=backfill`` 包必须与包
    ``business_day`` 同日）。缺省 ``None`` 时**不向** pack 校验器传该关键字，
    生产当日调用面（含测试替身）逐字不变；历史日由泳道批入口显式下传。
    ``batch`` 供同需求批次（``lt_core`` 借用 ``lt_scan``）复用同一校验，
    避免第二套数据需求或第二份读取实现。
    """

    if pack is None:
        raise MarketInputPackError(f"{batch} 缺少 MarketInputPack")
    validator = getattr(pack, "validate_for_batch", None)
    if not callable(validator):
        raise MarketInputPackError(f"{batch} 收到的对象不是 MarketInputPack")
    kwargs: dict[str, Any] = {"verify_references": True}
    if historical_date is not None:
        kwargs["historical_date"] = historical_date
    try:
        payload = validator(batch, **kwargs)
    except (MarketInputError, TypeError, ValueError) as exc:
        raise MarketInputPackError(f"{batch} MarketInputPack 校验失败: {exc}") from exc
    expected = business_day.isoformat()
    if not isinstance(payload, dict) or payload.get("business_day") != expected:
        actual = payload.get("business_day") if isinstance(payload, dict) else None
        raise MarketInputPackError(
            f"{batch} MarketInputPack 业务日不匹配: pack={actual!r}, expected={expected}"
        )
    datasets = payload.get("datasets")
    if not isinstance(datasets, dict):
        raise MarketInputPackError(f"{batch} MarketInputPack 缺少 datasets")
    scope = payload.get("expected_scope")
    scope = scope if isinstance(scope, dict) else {}
    requirement = get_batch_requirement(batch)
    return {
        "pack_id": str(payload.get("pack_id") or ""),
        "business_day": expected,
        # 实际入包输入：required + 已入包 optional；financial 缺席时由装载器显式声明滞后来源。
        "datasets": [
            name
            for name in (*requirement.required, *requirement.optional)
            if name in datasets or name in (payload.get("artifacts") or {})
        ],
        # 回补收据：用途/包种类/封包时点/日期锚点 + 规范载荷摘要，供心跳与审计归因。
        "purpose": str(payload.get("purpose") or ""),
        "pack_kind": str(scope.get("pack_kind") or ""),
        "as_of": str(payload.get("as_of") or ""),
        "pack_sha256": str(getattr(pack, "pack_sha256", "") or ""),
        "historical_date": historical_date.isoformat() if historical_date is not None else "",
    }


def load_lt_market_input_pack(
    path: str | Path,
    *,
    expected_sha256: str = "",
    business_day: Any,
    historical_date: dt.date | None = None,
    batch: str = "lt_scan",
) -> Any:
    """显式加载并校验 lt 泳道（默认 lt_scan）的 MarketInputPack；失败即抛错。"""

    pack_path = Path(path)
    try:
        pack = MarketInputPack.read(
            pack_path,
            expected_sha256=expected_sha256 or None,
            verify_references=True,
        )
    except (
        OSError,
        UnicodeDecodeError,
        json.JSONDecodeError,
        MarketInputError,
        TypeError,
        ValueError,
    ) as exc:
        raise MarketInputPackError(f"{batch} MarketInputPack 读取失败: {exc}") from exc
    validate_lt_market_input_pack(pack, business_day, historical_date=historical_date, batch=batch)
    return pack


def pack_factor_loader(pack: Any, historical_date: dt.date | None = None) -> Any:
    """返回 provider 绑定在 pack 上的因子装载器；无绑定时返回 None。"""

    from my_trader_pkg.intel.market_data import MarketInputPack
    from my_trader_pkg.intel.pool_file_inputs import file_loader

    if isinstance(pack, MarketInputPack):
        return file_loader(pack, "lt_scan", historical_date=historical_date)
    for name in ("factor_loader", "load_factors", "resolve_factors"):
        value = getattr(pack, name, None)
        if callable(value):
            return value
        payload = getattr(pack, "payload", None)
        if isinstance(payload, dict):
            value = payload.get(name)
            if callable(value):
                return value
    return None


__all__ = [
    "MarketInputPackError",
    "load_lt_market_input_pack",
    "pack_factor_loader",
    "validate_lt_market_input_pack",
]
