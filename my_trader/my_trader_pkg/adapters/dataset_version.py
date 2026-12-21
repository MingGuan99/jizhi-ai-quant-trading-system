"""R5-15 (2026-09-20): 回测数据集版本钉住（dataset_version）.

裁决背景：lakehouse 仅 ``SCHEMA_VERSION=1``（schema 级），回测数据集/因子输入
无版本钉住——同一策略代码在不同数据快照上重跑，结果差异无法归因到「数据变了」。
本模块提供确定性数据集指纹：

``dataset_version = sha256(数据源 | 标的集 | 区间 | 采样指纹)[:16]``

- 同输入 → 同版本（可重跑比对）；输入任一变化 → 版本变化（可归因）；
- 采样指纹（bars 条数 + 首末 bar 时间戳 + close 和）不可得时降级为
  「源+标的+区间」标识并显式标注 ``fingerprint=degraded``；
- 与 GAP-01（Catalog/数据目录治理）边界：本模块只管「回测产物的数据版本标识」
  子维度，不接管目录级数据资产治理。
"""

from __future__ import annotations

import contextlib
import hashlib
from typing import Any, Iterable


def compute_bars_fingerprint(bars: Iterable[dict[str, Any]], *, sample_limit: int = 5000) -> str:
    """由 K 线序列计算轻量指纹：条数 + 首/末时间戳 + close 舍入和.

    确定性、对顺序敏感（bars 约定时间升序）；仅用于版本标识，不做数据校验。
    """
    count = 0
    first_t = None
    last_t = None
    close_sum = 0.0
    for b in bars:
        count += 1
        t = b.get("t")
        if first_t is None:
            first_t = t
        last_t = t
        with contextlib.suppress(TypeError, ValueError):
            close_sum += round(float(b.get("c", 0.0)), 4)
        if count >= sample_limit:
            break
    return f"n={count}|first={first_t}|last={last_t}|csum={close_sum:.4f}"


def compute_dataset_version(
    *,
    data_source: str,
    symbols: list[str] | tuple[str, ...],
    start_date: str,
    end_date: str,
    fingerprint: str | None = None,
) -> dict[str, Any]:
    """计算回测数据集版本标识.

    Parameters
    ----------
    data_source : str
        数据源标识（如 ``xtdata_local`` / ``lakehouse``）.
    symbols : list[str]
        标的集（排序后参与哈希，消除顺序噪声）.
    start_date / end_date : str
        回测区间（YYYY-MM-DD）.
    fingerprint : str | None
        数据采样指纹（``compute_bars_fingerprint`` 产出）；None 时降级并标注.

    Returns
    -------
    dict
        ``{"dataset_version": str, "fingerprint": "full"|"degraded",
           "data_source": ..., "symbols": [...], "start_date": ..., "end_date": ...}``
    """
    sorted_symbols = sorted(str(s) for s in symbols)
    if fingerprint:
        fp = fingerprint
        fp_status = "full"
    else:
        fp = "no-fingerprint"
        fp_status = "degraded"
    material = "|".join([data_source, ",".join(sorted_symbols), start_date, end_date, fp])
    version = hashlib.sha256(material.encode("utf-8")).hexdigest()[:16]
    return {
        "dataset_version": version,
        "fingerprint": fp_status,
        "data_source": data_source,
        "symbols": sorted_symbols,
        "start_date": start_date,
        "end_date": end_date,
    }
