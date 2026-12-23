"""一致性度量周批任务注册 (Agent SPEC §13 L2, A3) — 周五盘后独立任务.

与 register_fullmarket_auction_task 同款: GBK bat + 基础 pythonw +
wscript 隐藏 + schtasks 周五 16:15。
用法: python scripts/register_consistency_batch_task.py [--unregister]
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

from register_common import write_task_file, action_only_command, bat_dir

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))
# bat 落点改道（R9-A-1）：安装态 _ROOT 在 Program Files 里**只读**，写 bat 必失败。
# 走 register_common.bat_dir()（缺省 = _ROOT/scripts/intel_tasks，开发机行为不变；
# 客户机由 MT_TASK_BAT_DIR 指到可写用户目录）。_VBS 只读执行、不写，故无需改道。
_TASKS_DIR = bat_dir(_ROOT)
_VBS = _ROOT / "scripts" / "run_hidden.vbs"
_TASK = "mynautilustrader_intel_consistency"
_START = "16:15"
_SCHTASKS_TIMEOUT = 30.0
_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)


def _bat_header() -> str:
    """公共 bat 头单源 (AR-02/R11): register_common.bat_head —— 修一处坑传导全部批。"""
    from register_common import bat_head

    return bat_head(_ROOT)


def _render(template: str, params: dict) -> str:
    """bat = 公共头 + 模板体 (模板体只留批自身命令与批注)。"""
    return _bat_header() + (template % params)


_BAT_TEMPLATE = """@echo off
rem intel consistency 任务 (自动生成, 勿手改; 重新生成: register_consistency_batch_task.py)
"%(pyw)s" "%(root)s\\scripts\\run_consistency_batch.py"
"""


def _pythonw() -> str:
    """同口径委托 register_common.pythonw (AR-02/R11 收敛单源; 事故史见该处)."""
    from register_common import pythonw

    return pythonw()


def _run_schtasks(args: list[str]) -> tuple[int, str]:
    try:
        with action_only_command(args) as command:
            r = subprocess.run(
                command,
                capture_output=True,
                timeout=_SCHTASKS_TIMEOUT,
                creationflags=_NO_WINDOW,
            )
    except (OSError, subprocess.SubprocessError) as exc:
        return 1, f"schtasks 调用失败/超时: {exc}"
    out = (r.stdout or b"").decode("gbk", errors="replace").strip()
    err = (r.stderr or b"").decode("gbk", errors="replace").strip()
    return r.returncode, (err or out)


def register() -> int:
    bat = _TASKS_DIR / "intel_consistency.bat"
    _TASKS_DIR.mkdir(parents=True, exist_ok=True)  # 干净 checkout 无此生成目录
    write_task_file(
        bat,
        _render(
            _BAT_TEMPLATE,
            {"root": str(_ROOT).replace("/", "\\"), "pyw": _pythonw().replace("/", "\\")},
        ),
        encoding="gbk",
        errors="replace",
    )
    print(f"写 bat: {bat}")
    cmd = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        _TASK,
        "/tr",
        f'"wscript.exe" "{_VBS}" "{bat}"',
        "/sc",
        "weekly",
        "/d",
        "FRI",
        "/st",
        _START,
    ]
    rc, msg = _run_schtasks(cmd)
    if rc != 0:
        print(f"[FAIL] {_TASK}: {msg}")
        return 1
    print(f"[OK] {_TASK} → 周五 {_START} (wscript 隐藏: {bat})")
    return 0


def unregister() -> int:
    rc, msg = _run_schtasks(["schtasks", "/delete", "/f", "/tn", _TASK])
    if rc != 0:
        print(f"[FAIL] unregister {_TASK}: {msg}")
        return 1
    print(f"[OK] 已删除 {_TASK}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--unregister", action="store_true")
    args = parser.parse_args(argv)
    from register_project_scheduler import run_with_refresh

    return run_with_refresh(unregister if args.unregister else register)


if __name__ == "__main__":
    sys.exit(main())
