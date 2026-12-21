"""池读侧显式截止（as_of）的支持范围与解析，供成员页与目录共用。"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.pools_ui_registry import _NATIVE_POOL_SOURCES, _read_native_pool

__all__ = ["AS_OF_POOLS", "_NATIVE_POOL_SOURCES", "cutoff_for", "read_lt_core"]

# 原生发布池之外，lt.core 同样经 provider 按截止选版本（RD-N06）。
AS_OF_POOLS: frozenset[str] = frozenset(_NATIVE_POOL_SOURCES) | {"lt.core"}


def cutoff_for(pool_id: str, as_of: datetime | None) -> datetime | None:
    """仅支持截止的池透传显式 as_of，其余池返回 None。"""
    return as_of if pool_id in AS_OF_POOLS else None


def read_lt_core(
    cfg: IntelConfig, d: date, as_of: datetime
) -> tuple[tuple[dict[str, Any], ...], dict[str, Any]]:
    """lt.core 按请求截止读发布快照；有效期取配置，只读不写。"""
    return _read_native_pool(
        "lt.core", d, cfg.data_dir, as_of=as_of, validity_days=cfg.lt_core_validity_days
    )
