"""板块 SDK 未排空记录（UP-V2-12）：跨入口阻断、解除与行情主批拒绝。

记录文件与行情单飞锁同目录；本模块只读/删该记录并探活记录里的宿主与子进程，
不做采集、不写池、不派发、不碰交易 API。所有取该单飞锁的入口在首个 SDK 调用前
经 ``sdk_quarantine_reason`` 核对；只有宿主与子进程均已退出才解除。
"""

from __future__ import annotations

import json
import logging
from datetime import date
from pathlib import Path
from typing import Any

from my_trader_pkg.common import singleflight

logger = logging.getLogger("intel.sector_quarantine")

# 未排空记录与行情单飞锁同目录; 所有取该锁的入口在首个 SDK 调用前核对。
_QUARANTINE_SUFFIX = ".sector-sdk-undrained.json"


def _quarantine_path(lock_path: Path) -> Path:
    return lock_path.with_name(lock_path.name + _QUARANTINE_SUFFIX)


def sdk_quarantine_reason(lock_path: Path) -> str:
    """返回阻断原因; 空串表示可调用 SDK。宿主与子进程均已退出 (Job 随宿主关闭回收) 才清除。"""
    path = _quarantine_path(lock_path)
    if not path.exists():
        return ""
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        return f"板块 SDK 未排空记录不可读，拒绝 SDK 调用: {exc}"
    try:
        record = json.loads(raw)
        holders = [
            (label, int(record[pid_key]), record.get(created_key))
            for label, pid_key, created_key in (
                ("宿主", "host_pid", "host_created"),
                ("子进程", "root_pid", "root_created"),
            )
            if label == "宿主" or record.get(pid_key) is not None
        ]
    except (ValueError, KeyError, TypeError):
        return f"板块 SDK 未排空记录损坏，需人工核实后清除 {path.name}"
    live = [
        label
        for label, pid, created in holders
        if singleflight.psutil_holder_alive(pid, created if isinstance(created, float) else None)
    ]
    if live:
        return f"板块 SDK 子树未证实退出（{'/'.join(live)}仍存活，记录 {path.name}）"
    try:
        path.unlink()
    except OSError as exc:
        return f"板块 SDK 未排空记录无法清除，拒绝 SDK 调用: {exc}"
    logger.warning("sector_sync: 宿主与板块子进程均已退出，清除未排空记录 %s", path.name)
    return ""


def quarantine_hold(lock_path: Path, bd: date) -> dict[str, Any] | None:
    """行情主批入口: 未排空记录在场时于首个 SDK 调用前拒绝, 财务状态显式可见。"""
    reason = sdk_quarantine_reason(lock_path)
    if not reason:
        return None
    logger.error("行情同步拒绝启动 SDK: %s", reason)
    return {
        "ok": False,
        "degraded": True,
        "message": f"行情同步拒绝启动 SDK: {reason}",
        "stats": {
            "biz_date": bd.isoformat(),
            "business_day": bd.isoformat(),
            "skipped": "sdk_quarantine",
            "sdk_quarantine": reason,
            "market_input_financial": {"status": "UNKNOWN", "error": reason},
        },
    }
