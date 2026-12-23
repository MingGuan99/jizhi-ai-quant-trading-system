"""观察池空态口径: 模型二签漏斗 (2026-12-07 用户裁决).

池页面在成员为 0 时, 不得再笼统显示「空池合法」; 必须说清是「复核无 fit」
「二签未运行」「二签 pending」还是「未产出」。本模块为 ms.watch 提供只读摘要,
catalog 只在成员为 0 时附带, 不改变任何写路径与判据。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from pathlib import Path
from typing import Any

logger = logging.getLogger("intel.pools_ui_sign_status")


def _review_day(path: Path) -> _dt.date | None:
    stem = path.stem
    if not stem.startswith("ms_review_"):
        return None
    raw = stem.removeprefix("ms_review_")
    try:
        return _dt.date(int(raw[:4]), int(raw[4:6]), int(raw[6:8]))
    except (ValueError, IndexError):
        logger.warning("ms 复核文件名日期非法: %s", path.name)
    return None


def _latest_review(reviews_dir: Path, day: _dt.date) -> tuple[_dt.date, dict[str, Any]] | None:
    picked: tuple[_dt.date, dict[str, Any]] | None = None
    for path in reviews_dir.glob("ms_review_*.json"):
        stamp = _review_day(path)
        if stamp is None or stamp > day:
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            logger.warning("ms 复核产物不可读: %s", path)
            continue
        if not isinstance(payload, dict):
            continue
        if picked is None or stamp > picked[0]:
            picked = (stamp, payload)
    return picked


def _receipt(reviews_dir: Path, stamp: _dt.date) -> dict[str, Any] | None:
    path = reviews_dir / f"ms_second_sign_{stamp:%Y%m%d}.json"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        logger.warning("ms 二签收据不可读: %s", path)
        payload = None
    return payload if isinstance(payload, dict) else None


def ms_watch_empty_reason(cfg: Any, day: _dt.date) -> dict[str, Any]:
    """ms.watch 成员为 0 时的可解释摘要 (只读; 缺产物如实标注)。"""
    reviews_dir = Path(cfg.ms_dir) / "reviews"
    picked = _latest_review(reviews_dir, day)
    if picked is None:
        return {
            "summary": "复核批未产出：观察池为空是「未产出」，不是「筛选后 0 只」",
            "review_date": None,
            "reviewed_n": 0,
            "fit_n": 0,
            "applied_n": 0,
            "pending_n": 0,
            "second_sign_ok": None,
        }
    stamp, review = picked
    entries = [e for e in (review.get("entries") or []) if isinstance(e, dict)]
    fit_n = 0
    for entry in entries:
        verdict = (entry.get("reviews") or {}).get("ms_review") or {}
        if verdict.get("fit") is True and verdict.get("failed") is False:
            fit_n += 1
    receipt = _receipt(reviews_dir, stamp) or {}
    applied_n = len(receipt.get("applied") or [])
    pending_n = sum(
        1
        for item in (receipt.get("decisions") or {}).values()
        if isinstance(item, dict) and item.get("decision") == "pending"
    )
    if fit_n == 0:
        summary = f"{stamp:%Y-%m-%d} 复核 {len(entries)} 只，无 fit 候选；观察池为空是筛选结果"
    else:
        summary = f"{stamp:%Y-%m-%d} 复核 fit {fit_n} 只；模型二签入池 {applied_n} 只"
        if receipt:
            summary += f"，待审 {pending_n} 只" if pending_n else ""
        else:
            summary += "（二签未运行）"
    return {
        "summary": summary,
        "review_date": stamp.isoformat(),
        "reviewed_n": len(entries),
        "fit_n": fit_n,
        "applied_n": applied_n,
        "pending_n": pending_n,
        "second_sign_ok": receipt.get("ok"),
    }


#: ms 深度复核批陈旧 (当日复核全部失败、无成功产物) 的节点标记; 前端与 bc 研究批陈旧同形展示
MS_REVIEW_STALE_NOTE = "ms_review_stale"
MS_REVIEW_STALE_SLA = "复核陈旧"


def _latest_day(paths: Any, prefix: str, day: _dt.date) -> str | None:
    """≤ ``day`` 的最大 ``YYYYMMDD`` 文件名戳 (8 位数字串字典序即日期序, 非日期名忽略)。"""
    cap = f"{day:%Y%m%d}"
    stems = [p.stem.removeprefix(prefix) for p in paths]
    return max((s for s in stems if len(s) == 8 and s.isdigit() and s <= cap), default=None)


def _iso(stamp: str) -> str:
    return f"{stamp[:4]}-{stamp[4:6]}-{stamp[6:]}"


def ms_review_stale_fields(cfg: Any, day: _dt.date) -> dict[str, Any]:
    """≤ ``day`` 最近一次 ms_review 若整批失败 (只有失败收据、无同日成功产物) → 陈旧标记字段。

    2026-12-17 实证: 评审模型 402 致 40 只复核全失败, 深度观察池未随初筛更新却仍显示「准时」,
    违反 ``pool_contract.md``「第一/第二签未产出须如实呈现」。部分失败日 (同日有成功产物)
    不算陈旧; 收据不可读按陈旧处理 (宁可提示, 不把未核实状态显示为准时)。只读, 不改任何池成员。
    """
    reviews_dir = Path(cfg.ms_dir) / "reviews"
    failed_day = _latest_day((reviews_dir / "failed").glob("*.json"), "", day)
    ok_day = _latest_day(reviews_dir.glob("ms_review_*.json"), "ms_review_", day)
    if failed_day is None or (ok_day is not None and ok_day >= failed_day):
        return {}
    try:
        receipt = json.loads(
            (reviews_dir / "failed" / f"{failed_day}.json").read_text(encoding="utf-8")
        )
    except (OSError, ValueError):
        logger.warning("ms 复核失败收据不可读: %s", failed_day)
        receipt = None
    if isinstance(receipt, dict) and not receipt.get("entries") and not receipt.get("pending"):
        return {}  # 无失败条目的残留收据 (非整批失败), 不冒充陈旧
    if not isinstance(receipt, dict):
        reason = "复核失败收据不可读"
    elif receipt.get("missing_key") is True:
        reason = "评审密钥不可用"
    elif receipt.get("pending") is True:
        reason = "复核发布未完成"
    else:
        reason = f"评审模型不可用或输出非法，{len(receipt['entries'])} 只复核全部失败"
    return {
        "degraded": True,
        "note": MS_REVIEW_STALE_NOTE,
        "sla_state": MS_REVIEW_STALE_SLA,
        "research_stale_biz_date": _iso(failed_day),
        "research_failure_reason": reason,
        "research_last_ok_biz_date": _iso(ok_day) if ok_day else None,
    }


def ms_resident_meta(
    cfg: Any, layer: str, rows: list[dict[str, Any]], day: _dt.date
) -> dict[str, Any]:
    """ms.watch/ms.core 当前视图 meta 补充: 复核过期计数 + (watch) 复核批陈旧标记。"""
    from my_trader_pkg.intel.pools_ui_composite import mark_review_overdue

    out: dict[str, Any] = {"review_overdue_n": mark_review_overdue(rows, day)}
    if layer == "watch" and (stale := ms_review_stale_fields(cfg, day)):
        entered = [str(r.get("entered_at") or "")[:10] for r in rows if r.get("entered_at")]
        out.update(stale, latest_entered_at=max(entered, default=None))
    return out


def ms_core_empty_reason(cfg: Any, day: _dt.date) -> dict[str, Any]:
    """ms.core 成员为 0 时的可解释摘要: 默认模型签署、人工签署备用 (2026-12-18 裁决), 不是「筛选后 0 只」。"""
    stale = ms_review_stale_fields(cfg, day)
    summary = (
        "核心池默认由模型签署入池、人工签署备用（连板型盘后日度建议批尾模型单签、"
        "次日 09:15 前可人工补签，趋势/事件型周五复核后模型签署、可人工补签）；"
        "当前无已签成员（模型未签、模型不可用或被机械闸拒，见签署收据）"
    )
    if stale:
        summary += (
            f"。注意：{stale['research_stale_biz_date']} 深度复核失败"
            f"（{stale['research_failure_reason']}），观察池未随初筛更新"
        )
    return {"summary": summary, "review_date": stale.get("research_stale_biz_date")}


def ms_watch_empty_node(node: dict[str, Any], cfg: Any, day: _dt.date) -> dict[str, Any]:
    """catalog 节点的 ms.watch/ms.core 空池解释 (只读; 非空池/非 ms 常驻层原样返回)."""
    if node.get("count") != 0:
        return node
    if node.get("pool_id") == "ms.watch":
        node["watch_empty_reason"] = ms_watch_empty_reason(cfg, day)
    elif node.get("pool_id") == "ms.core":
        node["watch_empty_reason"] = ms_core_empty_reason(cfg, day)
    return node


__all__ = [
    "MS_REVIEW_STALE_NOTE",
    "ms_core_empty_reason",
    "ms_resident_meta",
    "ms_review_stale_fields",
    "ms_watch_empty_node",
    "ms_watch_empty_reason",
]
