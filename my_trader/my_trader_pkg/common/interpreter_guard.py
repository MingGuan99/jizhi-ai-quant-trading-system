"""入口解释器守卫 —— 校验当前进程是否运行在项目权威虚拟环境（my_trader/.venv）。

背景（2026-08 "xtquant 未安装"误报事故）
----------------------------------------
``web_monitor/run_server.py`` 曾被 uv 裸全局解释器启动（该环境没有 xtquant），
进程内 ``from xtquant import xtdata`` 失败 → 前端 MiniQMT 卡片误报
"xtquant 模块未安装"，而 xtquant 实际装在权威环境 ``my_trader/.venv``。
本模块在进程入口做 fail-fast 校验，防止再次用错解释器启动。

判定规则（兼容 worktree）
------------------------
不硬编码仓库绝对路径，以 ``sys.prefix`` 解析后形如
``<任意根>/my_trader/.venv`` 且含 ``pyvenv.cfg`` 为准 —— 主仓库
（如 ``F:\\mynautilustrader\\my_trader\\.venv``）与任意 git worktree
自带的 ``.venv`` 均可通过。

逃生口
------
环境变量 ``MT_ALLOW_NON_VENV=1`` 跳过校验（CI 嵌入式解释器 /
开发机临时环境等场景使用），跳过时打印 WARNING 留痕。
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

#: 逃生口环境变量名：置为真值时跳过解释器 venv 校验。
ALLOW_NON_VENV_ENV = "MT_ALLOW_NON_VENV"

_TRUTHY = frozenset({"1", "true", "yes", "on"})

# 与 my_trader/.python-version 对齐；文件读失败时仍钉此补丁号。
_PINNED_PYTHON: tuple[int, int, int] = (3, 13, 16)


def _running_python() -> tuple[int, int, int]:
    v = sys.version_info
    try:
        return int(v[0]), int(v[1]), int(v[2])
    except (IndexError, TypeError, ValueError):
        return (-1, -1, -1)


def _required_python() -> tuple[int, int, int]:
    ver_file = Path(__file__).resolve().parent.parent.parent / ".python-version"
    try:
        parts = ver_file.read_text(encoding="utf-8").strip().split(".")
        return int(parts[0]), int(parts[1]), int(parts[2])
    except (OSError, ValueError, IndexError):
        return _PINNED_PYTHON


def _allow_non_venv() -> bool:
    return os.environ.get(ALLOW_NON_VENV_ENV, "").strip().lower() in _TRUTHY


def is_project_venv(prefix: str | Path | None = None) -> bool:
    """判断给定解释器 prefix（默认 ``sys.prefix``）是否为项目权威 venv。

    通过条件（全部满足）：
    1. 目录名为 ``.venv``；
    2. 父目录名为 ``my_trader``；
    3. 目录下存在 ``pyvenv.cfg``（确认确为虚拟环境而非同名普通目录）。
    """
    try:
        p = Path(sys.prefix if prefix is None else str(prefix)).resolve()
    except (OSError, ValueError):
        return False
    if p.name != ".venv" or p.parent.name != "my_trader":
        return False
    return (p / "pyvenv.cfg").exists()


def ensure_project_venv_or_exit(entry_name: str, *, prefix: str | Path | None = None) -> None:
    """fail-fast 解释器校验：非项目权威 venv 时打印 FATAL 并 ``sys.exit(2)``。

    - 逃生口 ``MT_ALLOW_NON_VENV`` 置真值 → 打印 WARNING 后放行；
    - 校验通过 → 静默放行；
    - 校验不通过 → stderr 打印当前解释器与正确启动命令示例，退出码 2
      （与仓库其他 fail-closed 入口门控一致）。
    """
    if _allow_non_venv():
        print(
            f"[{entry_name}] WARNING: {ALLOW_NON_VENV_ENV} 已设置，跳过解释器 venv 校验（逃生口）",
            file=sys.stderr,
        )
        return
    if is_project_venv(prefix):
        # R3-T2-K-RELIAB-02: 路径对仍须钉补丁号，否则 3.12.10 等 ABI 错配会静默放行。
        running = _running_python()
        required = _required_python()
        if running != required:
            print(
                f"[{entry_name}] FATAL: 当前解释器补丁号不是项目锁定版本 "
                f"{required[0]}.{required[1]}.{required[2]}。\n"
                f"  当前版本: {running[0]}.{running[1]}.{running[2]}\n"
                f"  当前解释器: {sys.executable}\n"
                f"  若确需使用非锁定补丁（CI/调试），请设置 {ALLOW_NON_VENV_ENV}=1 跳过本校验。",
                file=sys.stderr,
            )
            sys.exit(2)
        return

    my_trader_root = (
        Path(__file__).resolve().parent.parent.parent
    )  # my_trader_pkg/common/ 上溯 my_trader/
    if sys.platform.startswith("win"):
        venv_python = my_trader_root / ".venv" / "Scripts" / "python.exe"
    else:
        venv_python = my_trader_root / ".venv" / "bin" / "python"
    print(
        f"[{entry_name}] FATAL: 当前解释器不是项目权威 venv (my_trader/.venv)。\n"
        f"  当前解释器: {sys.executable}\n"
        f"  当前 sys.prefix: {sys.prefix}\n"
        f"  正确启动示例: {venv_python} {entry_name}\n"
        f"  若确需使用非权威解释器（CI/调试），请设置 {ALLOW_NON_VENV_ENV}=1 跳过本校验。",
        file=sys.stderr,
    )
    sys.exit(2)
