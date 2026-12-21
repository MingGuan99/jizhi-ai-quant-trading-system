"""中短线周复核的发布状态与独立故障收据。"""

from __future__ import annotations

from contextlib import AbstractContextManager
from datetime import date
import json
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.audit import exclusive_file_lock


UNREADABLE_REVIEW_RECEIPT = "review_failure_receipt_unreadable"


def ms_review_publication_lock(cfg: Any) -> AbstractContextManager[None]:
    """同库周复核发布与人工准入互斥，跨日密钥状态沿用这一把锁。"""
    db = Path(cfg.db_path).resolve()
    return exclusive_file_lock(db.with_name(f".{db.name}.ms-review.lock"), blocking=False)


def review_failure_path(cfg: Any, biz_date: date) -> Path:
    return Path(cfg.ms_dir) / "reviews" / "failed" / f"{biz_date:%Y%m%d}.json"


def _read_receipt_text(path: Path) -> str | None:
    """只把“收据不存在”记为缺席；其余读取错误原样上抛，由调用方失败闭合。"""
    text: str | None
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        text = None
    return text


def read_review_failure(path: Path, biz_date: date) -> dict[str, Any]:
    text = _read_receipt_text(path)
    if text is None:
        return {}
    state = json.loads(text)
    if (
        not isinstance(state, dict)
        or state.get("date") != biz_date.isoformat()
        or type(state.get("missing_key")) is not bool
        or type(state.get("pending")) is not bool
        or type(state.get("uncertain", False)) is not bool
    ):
        raise ValueError("周复核故障收据无法校验")
    for key in ("blocked_codes", "verified_codes"):
        codes = state.get(key, [])
        if not isinstance(codes, list) or any(not isinstance(code, str) for code in codes):
            raise ValueError("周复核故障收据代码表无法校验")
    return state


def _key_hold_path(cfg: Any) -> Path:
    return Path(cfg.ms_dir) / "reviews" / "failed" / "key_unavailable.json"


def _key_hold_since(path: Path) -> date | None:
    text = _read_receipt_text(path)
    if text is None:
        return None
    state = json.loads(text)
    if not isinstance(state, dict) or not isinstance(state.get("date"), str):
        raise ValueError("评审密钥故障收据无法校验")
    return date.fromisoformat(state["date"])


def update_review_key_hold(cfg: Any, biz_date: date, *, unavailable: bool) -> None:
    """由真实业务日的失败或有效评审刷新，避免换日和历史回补解除暂停。"""
    path = _key_hold_path(cfg)
    try:
        since = _key_hold_since(path)
    except ValueError:
        since = None
    if since is not None and since > biz_date:
        return
    if unavailable:
        atomic_write_json(path, {"date": (since or biz_date).isoformat()})
    else:
        path.unlink(missing_ok=True)


def review_hold_reason(cfg: Any, biz_date: date, *, code: str | None = None) -> str | None:
    """保留的有效复核只用于研究回溯，失败的尝试仍约束准入。"""
    try:
        state = read_review_failure(review_failure_path(cfg, biz_date), biz_date)
        key_hold_since = _key_hold_since(_key_hold_path(cfg))
    except (OSError, ValueError):
        return UNREADABLE_REVIEW_RECEIPT
    if state.get("pending") is True:
        return "review_publication_incomplete"
    if state.get("missing_key") is True or (key_hold_since and key_hold_since <= biz_date):
        return "review_key_unavailable"
    if code in state.get("blocked_codes", ()):
        return "review_attempt_failed"
    if state.get("uncertain") is True and code not in state.get("verified_codes", ()):
        return UNREADABLE_REVIEW_RECEIPT
    return None
