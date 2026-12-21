"""intel 计划任务链子进程环境共享工具 (ebb / momentum_confirm launcher 共用).

24h 审计 20260825 修复收敛:
- ebb 子进程 PYTHONPATH 不自足 (mc 已修 ebb 未修, 08-25 早上 mc 链事故同型) ——
  脱离计划任务 bat (手动拉起 / Linux 无 bat) 时引擎子进程 import 期秒退;
- mc 侧 venv site-packages 探测只认 Windows 布局 (Lib/), Linux
  (lib/python3.x/) 静默不生效 —— 收敛为跨端单实现, 禁止两处漂移。
"""

from __future__ import annotations

import os
import sysconfig
from pathlib import Path

_MY_TRADER_ROOT = Path(__file__).resolve().parents[2]


def venv_site_dirs(venv_dir: Path) -> list[Path]:
    """venv 的 site-packages 目录 (存在才返回): Windows 与 Linux 布局都认.

    Windows: <venv>/Lib/site-packages
    Linux:   <venv>/lib/python3.x/site-packages (版本取 sysconfig, 兜底 glob)
    """
    out: list[Path] = []
    win = venv_dir / "Lib" / "site-packages"
    if win.is_dir():
        out.append(win)
    py = f"python{sysconfig.get_config_var('VERSION') or '3.12'}"
    nix = venv_dir / "lib" / py / "site-packages"
    if nix.is_dir() and nix not in out:
        out.append(nix)
    if not out:
        # 版本号漂移兜底 (venv 补丁号升级后 sysconfig 与目录名短暂不一致)
        for cand in sorted(venv_dir.glob("lib/python3.*/site-packages")):
            if cand.is_dir():
                out.append(cand)
    return out


def child_pythonpath(root: Path | None = None) -> str:
    """引擎子进程 PYTHONPATH: 仓库根 [+ venv site-packages].

    与计划任务 bat 同口径 (register_*_tasks 模板): bat 走基础 pythonw,
    子进程若只继承 sys.executable 而无 venv site, nautilus_trader/psutil
    等三方包全缺 (2026-08-25 实跑实证); xtquant 由 env_utils 按 .pth 自愈。
    """
    base = root or _MY_TRADER_ROOT
    return os.pathsep.join([str(base), *(str(p) for p in venv_site_dirs(base / ".venv"))])


__all__ = ["venv_site_dirs", "child_pythonpath"]
