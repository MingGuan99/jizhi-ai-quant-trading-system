"""打板泳道池文件：权威路径、业务哈希与初筛池文档（SPEC 20261218 §4.1、§5.2、§9 C1）.

首批注册五个池（§4.1、§14-17）：``lu.b1.scan`` / ``lu.b1.watch`` / ``lu.b1.core`` / ``lu.b2.scan`` /
``lu.b3.scan``；P1 只产出三个初筛池的日文件，深度池、核心池在 P2、P3 接线。九个池全部
``deployable=False``，不接任何下单路径。

文件落 ``IntelConfig.lu_dir``：``lu_{b1|b2|b3}_{scan|watch|core}_{YYYYMMDD}.json``。同日重跑内容不同
先归档旧版再替换（``pool_snapshot_immutability.CloseScanPublication``），内容相同不动文件。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
from pathlib import Path
from typing import Any

#: 首批注册的五个池（pool_id → (板位, 层)）；二板、三板的深度与核心池暂缓（§14-17）
LU_POOLS: dict[str, tuple[int, str]] = {
    "lu.b1.scan": (1, "scan"),
    "lu.b1.watch": (1, "watch"),
    "lu.b1.core": (1, "core"),
    "lu.b2.scan": (2, "scan"),
    "lu.b3.scan": (3, "scan"),
}
#: P1 实际产出内容的三个初筛池（板位 → pool_id）
SCAN_POOL_BY_TIER: dict[int, str] = {1: "lu.b1.scan", 2: "lu.b2.scan", 3: "lu.b3.scan"}
#: pool_admission_log 的层名（cohort._LAYERS 同步登记）
SCAN_LAYER_BY_TIER: dict[int, str] = {1: "lu_b1_scan", 2: "lu_b2_scan", 3: "lu_b3_scan"}

#: 初筛池条目随行字段（SPEC §5.2）；顺序即文档字段顺序
ENTRY_FIELDS = (
    "code",
    "name",
    "board_tier",
    "boards",
    "span_days",
    "has_gap",
    "subtype",
    "board_class",
    "shape",
    "close",
    "amount",
    "vol_ratio",
    "runup5",
    "runup20",
    "runup60",
    "dd60",
    "dd120",
    "height_zone",
    "height_flags",
    "height_reasons",
    "zt20_prior",
    "ipo_recent",
    "seal_first",
    "seal_break_times",
    "seal_amount",
    "turnover",
    "seal_source",
    "zt_reason",
    "origin",
)


def payload_hash(entries: list[Any]) -> str:
    """池文件 entries 的载荷哈希（幂等重跑一致）：仅业务载荷，不含运行期时间戳。

    与 st/ms/lt/mt/bc 同语义（归一排序 JSON 键）；各泳道自持一份是既定惯例（口径对照表 9），
    一致性钉在 ``tests/test_intel_pool_convergence_b1_20260913.py``。
    """
    canon = json.dumps(entries, ensure_ascii=False, sort_keys=True, allow_nan=False)
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def lu_pool_file_path(cfg: Any, pool_id: str, biz_date: _dt.date) -> Path:
    """权威池名 → 日文件路径（批与页面共用，禁散落拼路径）。"""
    if pool_id not in LU_POOLS:
        raise ValueError(f"打板泳道未注册的池: {pool_id!r}")
    stem = pool_id.replace(".", "_")
    return Path(cfg.lu_dir) / f"{stem}_{biz_date:%Y%m%d}.json"


def scan_entry(row: dict[str, Any]) -> dict[str, Any]:
    """板位表行 → 初筛池条目（随行字段 + 准入结论）。"""
    entry = {key: row.get(key) for key in ENTRY_FIELDS}
    reason = f"b{row['board_tier']}_{row['height_zone']}"
    entry["admitted"] = True
    entry["final"] = {"admitted": True, "reason": reason}
    return entry


def scan_document(
    pool_id: str,
    biz_date: _dt.date,
    rows: list[dict[str, Any]],
    *,
    generated_at: str,
    scan_id: str,
    degraded: list[str],
) -> dict[str, Any]:
    """初筛池日文档；``entries`` 按代码排序，``payload_hash`` 只覆盖 entries（重跑一致）。

    新泳道按字面三元组 ``(as_of, snapshot_id, payload_hash)`` 建（``pool_contract.md`` §1 C1、
    J-4）：``as_of`` 为信号日收盘时点（数据截止）；``snapshot_id`` = 相位 + 内容摘要前 16 位，
    同内容重跑得同一身份，内容变化即新身份（旧版由收盘扫描归档守卫留存）。
    """
    entries = [scan_entry(r) for r in sorted(rows, key=lambda r: str(r["code"]))]
    digest = payload_hash(entries)
    return {
        "pool_id": pool_id,
        "lane": "lu",
        "date": biz_date.isoformat(),
        "as_of": f"{biz_date.isoformat()}T15:00:00+08:00",
        "snapshot_id": f"close:{digest[:16]}",
        "generated_at": generated_at,
        "scan_id": scan_id,
        "deployable": False,
        "degraded": bool(degraded),
        "degraded_reasons": sorted(set(degraded)),
        "count": len(entries),
        "payload_hash": digest,
        "entries": entries,
    }


__all__ = [
    "ENTRY_FIELDS",
    "LU_POOLS",
    "SCAN_LAYER_BY_TIER",
    "SCAN_POOL_BY_TIER",
    "lu_pool_file_path",
    "payload_hash",
    "scan_document",
    "scan_entry",
]
