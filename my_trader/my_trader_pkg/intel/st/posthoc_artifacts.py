"""短线 ②观察池 / ③作战清单 **一次性事后补评**产物合同（2026-11-27 用户裁决 r125）。

写入方 = ``st.posthoc_review``（显式 CLI，``pool_contract.md`` C1-a 新例外，只补这一次）；
读取方 = ``pools_ui_members`` 的 st.watch / st.core 历史日分支。本模块只放两侧共用的
**轻量**合同面（路径 / 身份校验 / 常量），不 import 写入链，UI 读取不拉起供应商依赖。

隔离边界（下游拒收由路径与身份双重保证）：

- 产物住 ``st_pools/posthoc/``，文件名 ``posthoc_review_D.json`` / ``posthoc_core_D.json``：
  不在 ``reviews/``（``st_core`` / 二签只读 ``reviews/st_review_D.json``），不以
  ``st_core_`` / ``pool_`` 开头（``_retained_core`` 与就绪探测的 glob 均不命中），也不是
  ``load_universe("st_core")`` 的规范路径 ⇒ 交易、风控、次日池推导链**机械地**读不到；
- 载荷恒为 ``posthoc_review=true`` / ``provenance=st_posthoc_backfill`` /
  ``execution_blocked=true`` / ``promotion_eligible=false`` / ``conclusion_valid=false``，
  读侧任一不符即 fail-closed（``st_posthoc_unverified``，不展示任何行）；
- 页面只在**真实生产产物缺席**时回退读事后补评，并显式标注「事后补评，非当时结论」。
"""

from __future__ import annotations

import datetime as _dt
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.st.pool_artifacts import payload_hash

POSTHOC_DIRNAME = "posthoc"
POSTHOC_PROVENANCE = "st_posthoc_backfill"
POSTHOC_RULING = "r125"
#: 读侧 node.note 机器标记（前端按值出横幅）
POSTHOC_NOTE = "st_posthoc_review"
POSTHOC_UNVERIFIED_NOTE = "st_posthoc_unverified"
POSTHOC_LABEL = "事后补评，非当时结论"
#: 真实生产按日文件被读出时的标记（区别于常驻表当日成员）
DAILY_FILE_NOTE = "st_daily_file"
KIND_REVIEW = "st_review"
KIND_CORE = "st_core"
_KINDS = {KIND_REVIEW: "posthoc_review", KIND_CORE: "posthoc_core"}


def posthoc_dir(cfg: Any) -> Path:
    return Path(cfg.st_dir) / POSTHOC_DIRNAME


def posthoc_path(cfg: Any, kind: str, d: _dt.date) -> Path:
    """按日事后补评产物路径（kind = st_review / st_core）。"""
    return posthoc_dir(cfg) / f"{_KINDS[kind]}_{d:%Y%m%d}.json"


def closed_marker_path(cfg: Any) -> Path:
    """补完后关闭入口的标记文件：存在即拒绝任何新的事后补评。"""
    return posthoc_dir(cfg) / "CLOSED.json"


def real_review_path(cfg: Any, d: _dt.date) -> Path:
    """生产首签产物（``st.review`` 落盘的唯一路径）。"""
    return Path(cfg.st_dir) / "reviews" / f"st_review_{d:%Y%m%d}.json"


def posthoc_identity_error(kind: str, d: _dt.date, payload: Any) -> str | None:
    """事后补评身份校验；返回首个不符项（None = 通过）。任一不符读侧即 fail-closed。"""
    if not isinstance(payload, dict):
        return "载荷不是对象"
    expected: dict[str, Any] = {
        "kind": kind,
        "date": d.isoformat(),
        "posthoc_review": True,
        "provenance": POSTHOC_PROVENANCE,
        "ruling": POSTHOC_RULING,
        "execution_blocked": True,
        "promotion_eligible": False,
        "conclusion_valid": False,
        "formal_sample": False,
    }
    for key, value in expected.items():
        if payload.get(key) != value:
            return f"{key} 不符"
    as_of = payload.get("as_of")
    try:
        cutoff = _dt.datetime.fromisoformat(str(as_of))
    except ValueError:
        return "as_of 非法"
    if cutoff.tzinfo is None or cutoff.date() != d:
        return "as_of 未绑定目标业务日"
    posthoc = payload.get("posthoc")
    if not isinstance(posthoc, dict) or not all(
        isinstance(posthoc.get(key), str) and posthoc[key].strip()
        for key in ("operator", "reason", "computed_at", "run_id")
    ):
        return "缺 operator/reason/computed_at/run_id 留痕"
    inputs = payload.get("inputs")
    if not isinstance(inputs, list) or not inputs:
        return "缺输入清单"
    for item in inputs:
        if not isinstance(item, dict) or not isinstance(item.get("sha256"), str):
            return "输入清单缺 SHA"
        day = item.get("business_day")
        if isinstance(day, str) and day > d.isoformat():
            return "输入清单含晚于目标日的业务日"
    entries = payload.get("entries")
    if not isinstance(entries, list) or payload.get("payload_hash") != payload_hash(entries):
        return "payload_hash 与 entries 不一致"
    return None


def apply_posthoc_meta(kind: str, d: _dt.date, meta: dict[str, Any]) -> bool:
    """读侧：事后补评产物通过校验 → 标注身份并返回 True；否则 fail-closed。"""
    payload = meta.get("payload")
    if (
        isinstance(payload, dict)
        and not meta.get("load_error")
        and posthoc_identity_error(kind, d, payload) is None
    ):
        meta.update(
            posthoc_review=True,
            provenance=POSTHOC_PROVENANCE,
            posthoc_label=POSTHOC_LABEL,
            posthoc_as_of=payload.get("as_of"),
            execution_blocked=True,
            promotion_eligible=False,
            conclusion_valid=False,
            run_kind="posthoc",
            run_id=payload["posthoc"]["run_id"],
            note=POSTHOC_NOTE,
            read_only=True,
            degraded=True,
        )
        return True
    meta.update(note=POSTHOC_UNVERIFIED_NOTE, degraded=True, empty=True)
    return False


__all__ = [
    "DAILY_FILE_NOTE",
    "KIND_CORE",
    "KIND_REVIEW",
    "POSTHOC_DIRNAME",
    "POSTHOC_LABEL",
    "POSTHOC_NOTE",
    "POSTHOC_PROVENANCE",
    "POSTHOC_RULING",
    "POSTHOC_UNVERIFIED_NOTE",
    "apply_posthoc_meta",
    "closed_marker_path",
    "posthoc_dir",
    "posthoc_identity_error",
    "posthoc_path",
    "real_review_path",
]
