"""收盘回收的计划任务留痕。"""

from __future__ import annotations

import datetime as _dt
import logging
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.momentum_confirm.config import SERIES, McConfig

logger = logging.getLogger("intel.momentum_confirm.launcher")
_STOP_OK_REASONS = frozenset({"no_pid_file", "already_dead"})


def stop_result_ok(result: dict[str, Any]) -> bool:
    """判断收盘回收是否完成，避免失败被 CLI 恒报为成功。"""
    rows = result.get("stopped")
    if not isinstance(rows, list):
        return bool(rows == [])
    return all(
        isinstance(row, dict)
        and (
            row.get("reason") in _STOP_OK_REASONS
            or (row.get("reason") == "ok" and row.get("stopped") is True)
        )
        for row in rows
    )


def write_stop_artifacts(mc_cfg: McConfig, today: _dt.date, result: dict[str, Any]) -> bool:
    """写收盘回收心跳和逐户终态，供计划任务哨兵消费。"""
    rows = result.get("stopped")
    if not isinstance(rows, list):
        return stop_result_ok({"stopped": rows})
    now = _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat()
    by_account = {
        row.get("k"): row for row in rows if isinstance(row, dict) and isinstance(row.get("k"), int)
    }
    heartbeat = {
        "task": "mynautilustrader_mc_collect",
        "ts": now,
        "date": today.isoformat(),
        "ok": stop_result_ok(result),
        "accounts": rows,
    }
    try:
        atomic_write_json(mc_cfg.heartbeat_dir / "mc_collect.json", heartbeat)
        for k in SERIES:
            row = by_account.get(k) or {"k": k, "stopped": False, "reason": "missing_result"}
            atomic_write_json(
                mc_cfg.engine_dir_for(k) / f"stop_{today:%Y%m%d}.json",
                {
                    "task": "mynautilustrader_mc_collect",
                    "ts": now,
                    "date": today.isoformat(),
                    **row,
                },
            )
    except (OSError, TypeError, ValueError) as exc:
        logger.error("收盘回收留痕写入失败: %s", exc)
        return stop_result_ok({"stopped": None})
    return True


__all__ = ["stop_result_ok", "write_stop_artifacts"]
