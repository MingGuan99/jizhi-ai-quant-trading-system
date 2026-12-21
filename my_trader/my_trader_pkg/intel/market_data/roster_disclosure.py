"""日线包证券名册的独立授权分母差集披露（UP-N04 方案 A，2026-11-29）。

当日官方沪深清单同时是覆盖率的分子和分母时，清单骤缩可以自证 100% 覆盖。
本模块把「上一份已发布并生效的行情包」的 ``expected_scope.symbols`` 当作独立
授权名册，与当日清单做差集并**只披露、只告警**：

- 覆盖率分母、既有检查项与发布结果完全不受影响（``expected_n`` 仍为当日清单数）；
- 消失/新增计数、样例（≤ :data:`SAMPLE_SIZE`）与完整差集 sha256 写进证据；
- 缺上一份名册或名册读不出时显式 ``roster_diff_unavailable``，不冒充零差集。

被回滚的 #11360 把无依据消失码判为失败；而生产里当日官方元信息只为当前名册采集，
被移除码的 ``get_instrument_detail`` 返回 ``{}``（当日 metadata 封存），真实退市
也会被判无依据而永久阻断发布。是否按规模拦截须用户裁决数值门槛（本批裁决：只披露）。
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

#: 证据里每类差集保留的样例码数；完整差集以计数与 sha256 留证。
SAMPLE_SIZE = 50
BASIS_PRIOR = "PRIOR_AUTHORIZED_ROSTER"
BASIS_UNAVAILABLE = "ROSTER_DIFF_UNAVAILABLE"
BASIS_UNREADABLE = "UNREADABLE"

#: 归档收据 stat 失败时的排序哨兵：按「最早」排最后，不影响主收据优先与可见候选次序。
_MTIME_UNKNOWN = float("-inf")


def _diff_digest(codes: Sequence[str]) -> str:
    """完整差集的稳定摘要（逐码换行拼接的 sha256），供盘后对账。"""
    return hashlib.sha256("\n".join(codes).encode("utf-8")).hexdigest()


def _unavailable(current_n: int, reason: str, **extra: Any) -> dict[str, Any]:
    """缺上一份名册时的显式披露形态：不得冒充「零差集」。"""
    return {
        "basis": BASIS_UNAVAILABLE,
        "roster_diff_unavailable": True,
        "reason": reason,
        "current_n": current_n,
        **extra,
    }


def _unreadable(path: Path, reason: str) -> dict[str, Any]:
    return {"basis": BASIS_UNREADABLE, "path": str(path), "reason": reason}


def _read_authorized_roster(receipt: Path, now: dt.datetime) -> dict[str, Any] | None:
    """从上一份已发布生效包的 ``expected_scope.symbols`` 取名册；读完即返。

    当日失败尝试会把 switch 覆盖成 BLOCKED 记录，原 PASS 收据已归档到
    ``market-input-pack-runs/*/publication-*.json``；故现行 switch 之后按归档时间
    倒序回退，避免一次被拒的尝试让下一次重试失去对照。
    """
    from . import publication as publication_module

    def _mtime(path: Path) -> float:
        try:
            stamp = path.stat().st_mtime
        except OSError as exc:
            logger.debug("[roster-diff] 归档收据 stat 失败，按最早排序: %s", exc)
            stamp = _MTIME_UNKNOWN
        return stamp

    archived = sorted(
        receipt.parent.glob("market-input-pack-runs/*/publication-*.json"),
        key=_mtime,
        reverse=True,
    )
    for path in (receipt, *archived):
        try:
            raw = path.read_bytes()
        except FileNotFoundError as exc:
            logger.debug("[roster-diff] 收据不存在，跳过该候选: %s", exc)
            continue
        except OSError as exc:
            return _unreadable(path, f"收据读取失败: {exc}")
        try:
            document = json.loads(raw)
        except ValueError as exc:
            return _unreadable(path, f"收据不是合法 JSON: {exc}")
        if not isinstance(document, Mapping):
            return _unreadable(path, "收据不是对象")
        if document.get("status") != "PASS":
            continue
        active = publication_module._read_active_publication(path, now)
        if active is None:
            return _unreadable(path, "PASS 收据核验不过（损坏、摘要不符或身份不一致）")
        scope = active.pack.payload.get("expected_scope")
        if not isinstance(scope, Mapping) or "symbols" not in scope:
            return None
        listed = scope.get("symbols")
        if (
            not isinstance(listed, list)
            or not listed
            or any(not isinstance(symbol, str) for symbol in listed)
            or len(set(listed)) != len(listed)
        ):
            return _unreadable(path, "包内证券名册畸形")
        return {
            "symbols": frozenset(listed),
            "business_day": active.receipt["business_day"],
            "pack_sha256": active.pack.pack_sha256,
        }
    return None


def load_authorized_roster(receipt: Path, now: dt.datetime) -> dict[str, Any] | None:
    """读取上一份授权名册；任何异常折成披露形态，永不让发布侧抛错。

    三态：名册字典（``PRIOR``）；``None``（确无上一份授权）；``UNREADABLE`` 字典。
    """
    try:
        return _read_authorized_roster(receipt, now)
    except Exception as exc:  # 披露路径不得阻断发布
        logger.warning("[roster-diff] 授权名册读取异常，仅披露: %s", exc)
        return _unreadable(receipt, f"{type(exc).__name__}: {exc}")


def disclose_roster_diff(
    current: Sequence[str],
    authorized: Mapping[str, Any] | None,
    market: Any,
    business_day: dt.date,
) -> dict[str, Any]:
    """独立授权分母差集证据：只披露、只告警，永不改分母/检查项/发布结果。

    独立分母 = 上一份已发布生效包的 ``expected_scope.symbols``，与当日清单同源的
    覆盖率分母相互独立。当日清单缩表时，消失/新增计数、样例与摘要写进覆盖率证据，
    并对「无可见退市日」的消失码发 WARNING；缺上一份名册或名册读不出时显式
    ``roster_diff_unavailable``，不冒充零差集。
    """
    current_n = len(current)
    if authorized is None:
        return _unavailable(current_n, "no_prior_authorized_roster")
    if authorized.get("basis") == BASIS_UNREADABLE:
        logger.warning(
            "[roster-diff] 上一份授权名册读不出（%s），仅披露不拦截: %s",
            authorized.get("path"),
            authorized.get("reason"),
        )
        return _unavailable(
            current_n,
            "authorized_roster_unreadable",
            prior_receipt_path=authorized.get("path"),
            detail=authorized.get("reason"),
        )
    prior_symbols = authorized.get("symbols")
    if not isinstance(prior_symbols, (frozenset, set, list, tuple)) or not prior_symbols:
        return _unavailable(current_n, "prior_authorized_roster_malformed")
    try:
        since = dt.date.fromisoformat(str(authorized["business_day"]))
    except (KeyError, ValueError) as exc:
        return _unavailable(current_n, "prior_authorized_roster_malformed", detail=str(exc))

    from .daily_aux_inputs import parse_expire_date

    prior = {str(symbol) for symbol in prior_symbols}
    now_set = set(current)
    removed = sorted(prior - now_set)
    added = sorted(now_set - prior)

    def delisting_visible(symbol: str) -> bool:
        expired: dt.date | None = None
        try:
            detail = market.get_instrument_detail(symbol) or {}
            raw = detail.get("ExpireDate") if isinstance(detail, Mapping) else None
            expired = parse_expire_date(symbol, raw)
        except Exception as exc:  # 披露路径不得阻断发布
            logger.debug("[roster-diff] %s 退市日读取失败，按不可见披露: %s", symbol, exc)
        return expired is not None and since <= expired <= business_day

    visible = [symbol for symbol in removed if delisting_visible(symbol)]
    unexplained = len(removed) - len(visible)
    evidence: dict[str, Any] = {
        "basis": BASIS_PRIOR,
        "roster_diff_unavailable": False,
        "reason": "roster_shrink_unexplained" if unexplained else None,
        "prior_business_day": authorized.get("business_day"),
        "prior_pack_sha256": authorized.get("pack_sha256"),
        "authorized_n": len(prior),
        "current_n": current_n,
        "removed_n": len(removed),
        "removed_sample": removed[:SAMPLE_SIZE],
        "removed_sha256": _diff_digest(removed),
        "removed_delisting_visible_n": len(visible),
        "removed_delisting_not_visible_n": unexplained,
        "added_n": len(added),
        "added_sample": added[:SAMPLE_SIZE],
        "added_sha256": _diff_digest(added),
        "roster_shrink_unexplained": unexplained > 0,
    }
    if unexplained:
        logger.warning(
            "[roster-diff] 当日名册较上一份授权（%s）消失 %d 码，其中 %d 码无可见退市日；"
            "removed_sha256=%s，仅披露、不改变发布结果",
            evidence["prior_business_day"],
            len(removed),
            unexplained,
            evidence["removed_sha256"],
        )
    elif removed or added:
        logger.info(
            "[roster-diff] 名册差集 removed=%d added=%d（均有可见依据或仅新增）；"
            "removed_sha256=%s added_sha256=%s",
            len(removed),
            len(added),
            evidence["removed_sha256"],
            evidence["added_sha256"],
        )
    return evidence
