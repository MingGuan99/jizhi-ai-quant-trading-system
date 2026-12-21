"""收盘扫描「库已提交、日文件未替换」的持久待发布与重启恢复 (ST-07, 2026-11-29)。

库存版本与规范日文件必须同版本: 同日 A 已有效, 本轮 B 库事务提交后日文件替换失败
会留下「库 B / 文件 A」失配 (读侧同次扫描闸拒读, 但失配本身无持久证据可重入)。

本模块在写库前把本轮**新版**持久暂存 (旧版由
``pool_snapshot_immutability.begin_close_scan_publication`` 负责); 发布失败后保留暂存
件与失败收据。重启/下一轮入口按库内已提交 ``scan_id`` 复核:

- 库已提交同 ``scan_id`` ⇒ 先归档当前旧版 (既有 ``__rNNN`` 槽保留) 再原子替换, 库/文件
  回到同版本;
- 库未提交该版 (事务回滚 / 已被更新版本取代) ⇒ 丢弃暂存件, 不凭空造新结论;
- 恢复本身失败 ⇒ 保留暂存件与原因, 供下轮再试。

暂存目录与 ``close_scan_versions`` 归档目录分开: 归档槽只放已退役版本, 待发布新版不得
被读侧或按日固定路径读取当作已发布产物。

2026-12-03 短线池深度审计 P1-3 起, 本模块同时承接「硬降级保留旧有效结论」的发布面
守卫 (``hard_degraded_guard``): 数据源/质量硬降级且当日已有可核验有效收盘结论时,
整轮不发布、只写故障收据 (``st_scan_failure_YYYYMMDD.json``), 旧版连归档槽都不触碰;
降级/不可用早退结果由 ``degraded_close_scan_result`` 统一装配 (心跳口径不分裂)。
"""

from __future__ import annotations

import json
import logging
import uuid
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.intel import pool_snapshot_immutability as psi

logger = logging.getLogger("intel.st.close_scan_recovery")

#: 待发布新版暂存子目录 (与规范文件同泳道目录下的独立子目录)。
_PENDING_DIR = "close_scan_pending"


def pending_dir(pool_path: Path) -> Path:
    """待发布新版暂存目录 (与规范文件同泳道目录下的独立子目录)。"""
    return pool_path.parent / _PENDING_DIR


def pending_files(pool_path: Path) -> list[Path]:
    """该规范文件对应的全部待发布新版 (按名排序; 正常至多 1 个)。"""
    folder = pending_dir(pool_path)
    return sorted(folder.glob(f"{pool_path.stem}.pending-*.json"))


def stage_pending(pool_path: Path, document: dict[str, Any]) -> Path:
    """写库前持久暂存本轮新版 (独占建名 + durable); 失败不吞, 让本轮不进入写库。"""
    folder = pending_dir(pool_path)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{pool_path.stem}.pending-{uuid.uuid4().hex}.json"
    atomic_write_json(path, document, durable=True, overwrite=False)
    return path


def discard_pending(path: Path) -> None:
    """清理已发布/已失效的暂存件 (幂等; 清理失败只留痕, 不影响发布结论)。"""
    try:
        path.unlink(missing_ok=True)
    except OSError:
        logger.warning("收盘扫描待发布新版清理失败 (无害孤儿): %s", path, exc_info=True)


def committed_scan_id(store: Any, day: Any) -> str | None:
    """库内该业务日已提交的收盘扫描身份 (``payload.scan_id``); 缺失/非法 ⇒ None。"""
    row = store.st_env_by_date(day.isoformat())
    payload = (row or {}).get("payload")
    scan_id = payload.get("scan_id") if isinstance(payload, dict) else None
    return scan_id if isinstance(scan_id, str) and scan_id.strip() else None


def _pending_identity(document: Any) -> str | None:
    if not isinstance(document, dict):
        return None
    scan_id = document.get("scan_id")
    if not isinstance(scan_id, str) or not scan_id.strip():
        return None
    if document.get("snapshot_id") != "close" or document.get("degraded") is not False:
        return None
    return scan_id


def _current_scan_id(pool_path: Path) -> str | None:
    try:
        document = json.loads(pool_path.read_bytes())
    except (OSError, ValueError) as exc:
        logger.debug("收盘扫描现有版本读取失败，按无身份处理: %s", exc)
        document = None
    scan_id = document.get("scan_id") if isinstance(document, dict) else None
    return scan_id if isinstance(scan_id, str) else None


def publish_scan_artifact(
    publish: Callable[[Path, dict[str, Any]], Any],
    pool_path: Path,
    document: dict[str, Any],
    *,
    pending: Path | None,
) -> None:
    """执行发布; 失败把待发布暂存件挂到异常供入口消息披露, 成功则清理暂存。"""
    try:
        publish(pool_path, document)
    except psi.CloseScanArchiveError as exc:
        if pending is not None:
            exc.recovery_path = pending
        raise
    if pending is not None:
        discard_pending(pending)


def recover_close_scan_pending(
    pool_path: Path,
    *,
    committed_scan_id: str | None,
    write: Callable[[Path, Any], None] | None = None,
) -> dict[str, Any]:
    """按库内已提交 ``scan_id`` 收口待发布新版; 返回逐件结果与汇总状态。

    只在「库已提交该版、规范文件尚是旧版/另一版」时执行归档+替换; 其余形态分别
    ``discarded`` (库未提交)、``already_published`` (写成功但未清理)、``invalid``
    (暂存件坏) 与 ``failed`` (恢复失败, 保留再试), 不把未知写成已恢复。
    """
    files = pending_files(pool_path)
    if not files:
        return {"status": "none", "pending_n": 0, "recovered_n": 0, "items": []}
    items: list[dict[str, Any]] = []
    for pending in files:
        try:
            document = json.loads(pending.read_bytes())
        except (OSError, ValueError):
            logger.warning("收盘扫描待发布新版不可读, 保留待人工核验: %s", pending, exc_info=True)
            items.append({"status": "invalid", "pending": str(pending)})
            continue
        scan_id = _pending_identity(document)
        if scan_id is None:
            logger.warning("收盘扫描待发布新版身份非法, 保留待人工核验: %s", pending)
            items.append({"status": "invalid", "pending": str(pending)})
            continue
        if committed_scan_id != scan_id:
            logger.info(
                "收盘扫描待发布新版未被库提交 (committed=%s, pending=%s), 丢弃: %s",
                committed_scan_id,
                scan_id,
                pending,
            )
            discard_pending(pending)
            items.append({"status": "discarded", "scan_id": scan_id})
            continue
        if _current_scan_id(pool_path) == scan_id:
            discard_pending(pending)
            items.append({"status": "already_published", "scan_id": scan_id})
            continue
        publication = psi.begin_close_scan_publication(pool_path)
        try:
            archived = publication.replace(pool_path, document, write=write)
        except psi.CloseScanArchiveError as exc:
            logger.warning("收盘扫描待发布新版恢复失败, 保留再试: %s", exc, exc_info=True)
            items.append({"status": "failed", "scan_id": scan_id, "error": str(exc)})
            continue
        finally:
            publication.discard()
        discard_pending(pending)
        items.append(
            {
                "status": "recovered",
                "scan_id": scan_id,
                "archived": str(archived) if archived is not None else None,
            }
        )
        logger.warning("收盘扫描已把库内已提交版本恢复到日文件 (ST-07): %s", scan_id)
    if any(item["status"] == "recovered" for item in items):
        status = "recovered"
    elif any(item["status"] == "failed" for item in items):
        status = "failed"
    elif any(item["status"] == "invalid" for item in items):
        status = "invalid"
    elif any(item["status"] == "discarded" for item in items):
        status = "discarded"
    else:
        status = "already_published"
    return {
        "status": status,
        "pending_n": len(files),
        "recovered_n": sum(1 for item in items if item["status"] == "recovered"),
        "items": items,
    }


def recover_before_scan(pool_path: Path, store: Any, day: Any) -> dict[str, Any]:
    """批入口在发布锁内调用: 按库内已提交 ``scan_id`` 收口上一轮半发布。"""
    result = recover_close_scan_pending(pool_path, committed_scan_id=committed_scan_id(store, day))
    if result["status"] not in ("none", "already_published"):
        logger.warning("收盘扫描待发布新版恢复 %s: %s", result["status"], result["items"])
    return result


# ---- P1-3 (2026-12-03 审计): 硬降级不撤回旧有效结论 + 故障收据 ----


def hard_degraded_guard(
    store: Any,
    cfg: Any,
    day: Any,
    *,
    pool_path: Path,
    degraded: bool,
    env_writable: bool,
    preopen: bool,
    scan_id: str,
    reasons: list[str],
) -> tuple[dict[str, Any] | None, Path | None, Any]:
    """硬降级保留旧有效结论判定 + 故障收据 + 旧版归档暂存 (P1-3, 2026-12-03)。

    返回 (保留的旧有效发布证明, 故障收据路径, 归档暂存 publication):
    - 当日已有可核验的有效收盘结论 → 本轮不发布 (publication=None), 只留故障收据;
    - 否则按原路径在退出扫描/写库前 begin 归档暂存 (RD-11(b))。
    """
    from my_trader_pkg.intel.st.pool_artifacts import (
        record_failed_close_scan,
        valid_close_publication,
    )

    kept = valid_close_publication(store, cfg, day) if (degraded and env_writable) else None
    receipt = record_failed_close_scan(
        cfg,
        day,
        scan_id=scan_id,
        reasons=reasons,
        unavailable=False,
        preserved_scan_id=(kept or {}).get("scan_id"),
        enabled=degraded and not preopen,
    )
    if preopen or kept is not None:
        return kept, receipt, None
    # RD-11(b): 旧版归档暂存必须在退出扫描/评分/准入写库之前完成。
    return None, receipt, psi.begin_close_scan_publication(pool_path)


def degraded_close_scan_result(
    *,
    ok: bool,
    message: str,
    base_stats: dict[str, Any],
    extra_stats: dict[str, Any],
) -> dict[str, Any]:
    """硬降级/数据源不可用收盘扫描的显式结果 (P1-3): 本轮未发布新结论。"""
    return {
        "ok": ok,
        "degraded": True,
        "blocked": True,
        "preserve_previous": True,
        "executable_set": [],
        "message": message,
        "stats": {**base_stats, **extra_stats},
    }
