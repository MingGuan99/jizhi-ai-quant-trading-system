"""盘前派发器启动自愈（2026-12-10 现场，用户裁决）。

反例：12-10 早上派发器任务被失败注册事务留成 ``Disabled``，07:20/08:20/08:30
三个盘前槽全部 ``missed``；等到 09:35 人工恢复时已越过 st_core 的 09:05 启动
截止，当日作战清单只能缺失。

本模块只做**一件事**：在交易日 06:30–09:00 的启动窗口内，发现

- 注册事务 journal 未终态（``pausing`` / ``partial_failed_stopped``），或
- 派发器物理任务 ``Disabled`` 且收据仍声明 ``dispatcher_enabled != false``
  （即禁用不是操作员意图），

就先调用既有 ``register_customer_tasks.py --recover-registration`` 恢复未终态
事务，再按物理名启用并拉起 ``mynautilustrader_project_scheduler``，让 08:30
的 st_core 仍能在 09:05 截止前被派发。

硬边界：

- **只碰派发器**：不启停任何业务任务；禁用意图（收据 ``dispatcher_enabled=false``）
  或任务状态不可判（``unknown``）一律不动；
- **窗口只到 09:00**：09:00 后启动不再自愈，避免盘中改动调度；
- **失败不阻断启动**：异常/恢复失败只留 receipt 并返回失败，调用方只记日志；
- 只读判定复用 ``common.windows_task_state``（``Settings.Enabled`` 唯一判据）。
"""

from __future__ import annotations

import json
import logging
import subprocess
import sys
from datetime import datetime, time
from pathlib import Path
from typing import Any, Callable, Mapping

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.common.windows_task_state import windows_task_availability

logger = logging.getLogger("my_trader_pkg.common.premarket_dispatcher_selfheal")

DISPATCHER_TASK = "mynautilustrader_project_scheduler"
JOURNAL_NAME = "project_scheduler_update.json"
RECEIPT_NAME = "project_scheduler_registration.json"
#: 未终态相位：只有这两态代表“事务没走完”，才允许自动恢复。
NON_TERMINAL_PHASES = frozenset({"pausing", "partial_failed_stopped"})
#: 启动自愈窗口（北京时间）：06:30 起、09:00 前；09:00 后不再动调度。
WINDOW_START = time(6, 30)
WINDOW_END = time(9, 0)
_RECOVER_TIMEOUT_S = 180.0
_SCHTASKS_TIMEOUT_S = 30.0

Runner = Callable[..., subprocess.CompletedProcess[str]]


def window_open(now: datetime) -> bool:
    """交易日 06:30 <= now < 09:00 才允许盘前自愈。"""
    from my_trader_pkg.market.trading_session import is_trading_day

    if not is_trading_day(now.date()):
        return False
    return WINDOW_START <= now.time() < WINDOW_END


def _read_json(path: Path) -> dict[str, Any] | None:
    if not path.is_file():
        return None
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning("自愈读取失败（按不可判处理）: %s", path, exc_info=True)
        raise RuntimeError(f"自愈读取失败: {path}") from exc
    return raw if isinstance(raw, dict) else {}


def _journal_phase(state_root: Path) -> str | None:
    journal = _read_json(state_root / JOURNAL_NAME)
    if not journal:
        return None
    phase = journal.get("phase")
    return str(phase) if isinstance(phase, str) and phase.strip() else None


def _dispatcher_intent_enabled(state_root: Path) -> bool:
    """收据声明派发器应启用（缺省 true；显式 false = 操作员意图，不覆盖）。"""
    receipt = _read_json(state_root / RECEIPT_NAME)
    if not receipt:
        return False
    return receipt.get("dispatcher_enabled", True) is not False


def _physical_name(state_root: Path) -> str:
    receipt = _read_json(state_root / RECEIPT_NAME) or {}
    names = receipt.get("windows_task_names")
    if isinstance(names, Mapping):
        value = names.get(DISPATCHER_TASK)
        if isinstance(value, str) and value.strip():
            return value
    return DISPATCHER_TASK


def _run_command(argv: list[str], runner: Runner) -> dict[str, Any]:
    try:
        result = runner(
            argv,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=_SCHTASKS_TIMEOUT_S,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return {"argv": argv, "ok": False, "rc": None, "detail": f"{type(exc).__name__}: {exc}"}
    detail = ((result.stdout or "") + (result.stderr or "")).strip()[:400]
    return {"argv": argv, "ok": result.returncode == 0, "rc": result.returncode, "detail": detail}


def _recover_journal(state_root: Path, runner: Runner) -> dict[str, Any]:
    script = Path(__file__).resolve().parents[2] / "scripts" / "register_customer_tasks.py"
    if not script.is_file():
        return {"ok": False, "detail": f"恢复入口不存在: {script}"}
    return _run_command(
        [
            sys.executable,
            str(script),
            "--recover-registration",
            "--state-root",
            str(state_root),
            "--timeout-sec",
            str(int(_RECOVER_TIMEOUT_S)),
        ],
        runner,
    )


def _write_receipt(state_root: Path, payload: dict[str, Any], now: datetime) -> Path:
    logs = state_root / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    path = logs / f"premarket_dispatcher_selfheal_{now:%Y%m%d_%H%M%S}.json"
    atomic_write_json(path, payload, durable=True)
    return path


def heal(
    state_root: Path | None = None,
    *,
    now: datetime | None = None,
    runner: Runner | None = None,
) -> dict[str, Any]:
    """执行一次盘前自愈；返回结构化结果（不抛异常，失败只留痕）。"""
    state_root = Path(state_root) if state_root is not None else _default_state_root()
    now = now or now_cn()
    runner = runner or subprocess.run
    result: dict[str, Any] = {
        "ok": True,
        "acted": False,
        "reason": "",
        "now": now.isoformat(),
        "state_root": str(state_root),
        "journal_phase": None,
        "availability_before": None,
        "availability_after": None,
        "actions": [],
    }
    if sys.platform != "win32":
        result.update(reason="not_windows", ok=True)
        return result
    if not window_open(now):
        result.update(reason="outside_premarket_window")
        return result
    physical = _physical_name(state_root)
    phase = _journal_phase(state_root)
    before = windows_task_availability(physical)
    intent = _dispatcher_intent_enabled(state_root)
    result.update(journal_phase=phase, availability_before=before, intent_enabled=intent)
    journal_pending = phase in NON_TERMINAL_PHASES
    if before == "unknown" and not journal_pending:
        result.update(reason="dispatcher_state_unknown", ok=False)
        return result
    if not journal_pending and (before != "disabled" or not intent):
        result.update(reason="no_selfheal_needed")
        return result
    if before == "missing":
        result.update(reason="dispatcher_missing_requires_registration", ok=False)
        return result

    if journal_pending and phase is not None:
        recover = _recover_journal(state_root, runner)
        result["actions"].append({"action": "recover_registration", **recover})
        if not recover.get("ok"):
            result.update(ok=False, reason="recover_registration_failed")
            result["receipt"] = str(_write_receipt(state_root, result, now))
            return result

    after_recover = windows_task_availability(physical)
    if after_recover == "disabled":
        changed = _run_command(["schtasks", "/Change", "/TN", physical, "/ENABLE"], runner)
        result["actions"].append({"action": "enable_dispatcher", **changed})
        if not changed.get("ok"):
            result.update(ok=False, reason="enable_dispatcher_failed")
            result["receipt"] = str(_write_receipt(state_root, result, now))
            return result
    started = _run_command(["schtasks", "/Run", "/TN", physical], runner)
    result["actions"].append({"action": "run_dispatcher", **started})
    final = windows_task_availability(physical)
    result.update(
        acted=True,
        availability_after=final,
        ok=bool(started.get("ok")),
        reason="dispatcher_restarted" if started.get("ok") else "run_dispatcher_failed",
    )
    result["receipt"] = str(_write_receipt(state_root, result, now))
    logger.warning("盘前派发器自愈: %s", result["reason"])
    return result


def run() -> None:
    """launcher 启动钩子：异常只留日志，绝不阻断终端启动。"""
    try:
        result = heal()
        if result.get("acted") or result.get("ok") is False:
            logger.warning(
                "[盘前自愈] reason=%s state_root=%s",
                result.get("reason"),
                result.get("state_root"),
            )
    except Exception:  # 自愈失败不得阻断交易终端启动
        logger.exception("[盘前自愈] 执行异常，忽略")


def _default_state_root() -> Path:
    from my_trader_pkg.common.runtime_paths import terminal_state_root

    return terminal_state_root()
