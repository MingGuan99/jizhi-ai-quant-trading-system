"""短线池显式历史回补产物面（路径 / 身份校验 / 读侧选择；2026-11-18）。

写入方 = ``st.historical_backfill``（显式 CLI，``pool_contract.md`` C1-a 受控例外）；
读取方 = ``pools_ui_members`` / ``pools_ui_catalog`` 的 st.scan 初筛层。本模块只放
两侧共用的**轻量**合同面（不 import 回补运行链，UI 读取不拉起沙箱/行情依赖）：

- 产物路径 ``st_primary_YYYYMMDD.historical.json``：与规范当日文件同目录**不同名**，
  规范文件永不被回补写入或冒名（C1）；
- 读侧选择：规范文件是有效结论时**永远**读规范文件；只有规范文件缺席、或是生产
  ``retract_guard=market_unavailable`` 的失败标记（数据源不可用、无结论）时，才回退读
  历史回补产物；
- 身份校验：业务日 / 合同标记 / run_id / 操作者与原因 / 来源 pack / 载荷哈希任一不符
  即 fail-closed（``st_historical_unverified`` + 不展示任何行）。

回补产物恒为 ``execution_blocked=true`` / ``promotion_eligible=false`` /
``run_kind=backfill``，只供页面与复盘查看缺日，不供 st_core / review / 晋级统计消费
（这些消费者只认规范文件与生产库）。
"""

from __future__ import annotations

import datetime as _dt
import json
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.historical_pool_artifacts import historical_identity_error
from my_trader_pkg.intel.st.pool_artifacts import st_pool_file_path

ST_HISTORICAL_SUFFIX = ".historical.json"
#: 读侧 node.note 机器标记（与 ``bc_historical_backfill`` 同套路，前端按值分支）
ST_HISTORICAL_NOTE = "st_historical_backfill"
ST_HISTORICAL_UNVERIFIED_NOTE = "st_historical_unverified"
ST_HISTORICAL_PURPOSE = "st_historical_backfill"


def st_historical_pool_file_path(cfg: Any, d: _dt.date) -> Path:
    """历史回补产物路径：规范 st.scan 日文件同目录、``.historical.json`` 后缀。"""
    canonical = st_pool_file_path(cfg, "st.scan", d)
    return canonical.with_name(f"{canonical.stem}{ST_HISTORICAL_SUFFIX}")


def is_failure_marker(payload: Any) -> bool:
    """生产 st_scan 数据源不可用时落的降级标记（无结论，非有效快照）。

    形态 = ``retract_guard == "market_unavailable"`` + ``degraded`` + 空 entries
    （见 ``st/pools.py`` 撤回守卫分支）。任一不符即不是失败标记。
    """
    return (
        isinstance(payload, dict)
        and payload.get("retract_guard") == "market_unavailable"
        and payload.get("degraded") is True
        and payload.get("entries") == []
    )


def canonical_state(cfg: Any, d: _dt.date) -> str:
    """规范当日文件状态：``missing`` / ``failure_marker`` / ``present``（含不可读）。

    不可读 / 损坏一律按 ``present`` 处理——无法证明它不是有效结论时不得旁路（C1）。
    """
    path = st_pool_file_path(cfg, "st.scan", d)
    if not path.exists():
        return "missing"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return "present"
    return "failure_marker" if is_failure_marker(payload) else "present"


def st_primary_read_path(cfg: Any, d: _dt.date) -> Path:
    """UI 读取 st.scan 日文件的路径选择（规范文件优先，缺日才回退历史回补）。"""
    if canonical_state(cfg, d) != "present":
        historical = st_historical_pool_file_path(cfg, d)
        if historical.exists():
            return historical
    return st_pool_file_path(cfg, "st.scan", d)


def st_historical_usable(d: _dt.date, payload: Any) -> bool:
    return historical_identity_error("st", d, payload) is None


def apply_historical_meta(d: _dt.date, meta: dict[str, Any]) -> bool:
    """读侧：历史回补产物通过校验 → 标注回补身份并返回 True；否则 fail-closed。"""
    payload = meta.get("payload")
    if (
        isinstance(payload, dict)
        and not meta.get("load_error")
        and st_historical_usable(d, payload)
    ):
        meta.update(
            historical_backfill=True,
            execution_blocked=True,
            promotion_eligible=False,
            run_id=payload.get("run_id"),
            source_pack=payload.get("source_pack"),
            historical_available_at=payload.get("historical_available_at"),
            note=ST_HISTORICAL_NOTE,
            degraded=bool(payload.get("degraded")),
        )
        return True
    meta.update(note=ST_HISTORICAL_UNVERIFIED_NOTE, degraded=True, empty=True)
    return False


def is_historical_document(meta: dict[str, Any]) -> bool:
    """读侧判定本次读到的是否历史回补产物（按文件名后缀，不信载荷自报）。"""
    return str(meta.get("source_path") or "").endswith(ST_HISTORICAL_SUFFIX)


__all__ = [
    "ST_HISTORICAL_NOTE",
    "ST_HISTORICAL_PURPOSE",
    "ST_HISTORICAL_SUFFIX",
    "ST_HISTORICAL_UNVERIFIED_NOTE",
    "apply_historical_meta",
    "canonical_state",
    "is_failure_marker",
    "is_historical_document",
    "st_historical_pool_file_path",
    "st_historical_usable",
    "st_primary_read_path",
]
