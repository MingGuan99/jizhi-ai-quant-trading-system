"""web_monitor 进程统一的仓库根 sys.path 兜底。

只把 ``my_trader/``（含正式包 ``my_trader_pkg``）放进 path。
禁止再把包目录本身插入 path（会复活裸名 adapters/ipc）。
"""

from __future__ import annotations

import sys
from pathlib import Path

_TRADER_ROOT = Path(__file__).resolve().parent.parent


def ensure_repo_root_on_path() -> Path:
    """确保 ``my_trader/`` 在 ``sys.path`` 中（幂等）。"""
    root = str(_TRADER_ROOT)
    if root not in sys.path:
        sys.path.insert(0, root)
    return _TRADER_ROOT


__all__ = ["ensure_repo_root_on_path"]
