"""全市场竞价快照任务注册 (Agent SPEC §13.5 时间旅行 #17 裁决上线).

生成 scripts/intel_tasks/intel_auction_full.bat (清代理 + PYTHONPATH +
基础 pythonw, 与 register_intel_scheduled_tasks 同款模板) 并 schtasks
注册 mynautilustrader_auction_full 工作日 09:24 提前准备，09:25:03 单次采集。
注册晚于当日触发点 → 当日不跑、次日生效 (schtasks 语义)。

用法: python scripts/register_fullmarket_auction_task.py [--unregister]
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

from register_common import write_task_file, bat_dir, register_weekday_task

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))
# bat 落点改道（R9-A-1）：安装态 _ROOT 在 Program Files 里**只读**，写 bat 必失败。
# 走 register_common.bat_dir()（缺省 = _ROOT/scripts/intel_tasks，开发机行为不变；
# 客户机由 MT_TASK_BAT_DIR 指到可写用户目录）。_VBS 只读执行、不写，故无需改道。
_TASKS_DIR = bat_dir(_ROOT)
_VBS = _ROOT / "scripts" / "run_hidden.vbs"
_TASK = "mynautilustrader_auction_full"
_START = "09:24"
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
rem intel auction_full 任务 (自动生成, 勿手改; 重新生成: register_fullmarket_auction_task.py)
"%(pyw)s" "%(root)s\\scripts\\fullmarket_auction_snapshot.py"
"""


def _pythonw() -> str:
    """同口径委托 register_common.pythonw (AR-02/R11 收敛单源; 事故史见该处)."""
    from register_common import pythonw

    return pythonw()


def _write_bat() -> Path:
    bat = _TASKS_DIR / "intel_auction_full.bat"
    write_task_file(
        bat,
        _render(
            _BAT_TEMPLATE,
            {
                "root": str(_ROOT).replace("/", "\\"),
                "pyw": _pythonw().replace("/", "\\"),
            },
        ),
        encoding="gbk",
        errors="replace",
    )
    print(f"写 bat: {bat}")
    return bat


def _run_schtasks(args: list[str]) -> tuple[int, str]:
    """schtasks 输出为 GBK (中文 Windows), text 模式按 UTF-8 解码会在
    后台读线程抛 UnicodeDecodeError —— bytes 采集 + gbk 容错解码。"""
    try:
        r = subprocess.run(
            args,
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
    bat = _write_bat()
    return register_weekday_task(_TASK, bat, _VBS, _START, run=_run_schtasks)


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
