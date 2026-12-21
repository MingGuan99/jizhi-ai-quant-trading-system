"""因子信号读取查询面。

发布、停用与查询分开维护，避免发布器同时承担读取聚合逻辑。
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from .factor_signal_store import FactorCommit, resolve_factor_commit

DEFAULT_SIGNAL_ROOT = Path("data/signals/factors")

import pandas as pd


def _resolve_snapshot(signal_root: str | Path, factor_id: str) -> FactorCommit | None:
    """解析提交；保留发布器旧入口的替换点兼容性。"""
    from . import factor_signal_publisher as publisher

    resolver = getattr(publisher, "resolve_factor_commit", resolve_factor_commit)
    return resolver(signal_root, factor_id)


def load_factor_signal(
    factor_id: str,
    trade_date: str | pd.Timestamp,
    *,
    signal_root: str | Path = DEFAULT_SIGNAL_ROOT,
) -> pd.DataFrame:
    snapshot = _resolve_snapshot(signal_root, factor_id)
    if snapshot is None:
        return pd.DataFrame(
            columns=["instrument_id", "score", "score_raw", "rank", "score_norm", "industry"]
        )
    return snapshot.read(trade_date)


def top_n_from_signal(
    factor_id: str,
    trade_date: str | pd.Timestamp,
    n: int,
    *,
    signal_root: str | Path = DEFAULT_SIGNAL_ROOT,
) -> list[str]:
    df = load_factor_signal(factor_id, trade_date, signal_root=signal_root)
    if df.empty:
        return []
    return df.nsmallest(n, "rank")["instrument_id"].tolist()


def list_active_signals(
    *,
    signal_root: str | Path = DEFAULT_SIGNAL_ROOT,
) -> list[dict[str, Any]]:
    active_dir = Path(signal_root) / "active"
    if not active_dir.exists():
        return []
    signals = []
    for f in active_dir.glob("*.json"):
        factor_id = f.stem
        snapshot = _resolve_snapshot(signal_root, factor_id)
        if snapshot is None:
            continue
        # 列表的 active 事实同样要求内容完整；坏提交不得显示成正常活跃。
        for day in snapshot.metadata["dates"]:
            snapshot.read(day)
        signals.append(
            {
                "factor_id": factor_id,
                "active": True,
                "commit_id": snapshot.commit_id,
                "manifest_sha256": snapshot.manifest_sha256,
                "metadata": snapshot.metadata,
            }
        )
    return signals


__all__ = ["list_active_signals", "load_factor_signal", "top_n_from_signal"]
