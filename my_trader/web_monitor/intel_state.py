"""Web 读侧 intel 落点的统一解析守卫。

路由读取显式数据目录；未配置时沿用开发树默认路径，并保持只读入口不创建目录。
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from my_trader_pkg.intel.config import IntelConfig

__all__ = ["resolve_intel_data_dir", "guarded_intel_config", "guarded_intel_db_path"]


def resolve_intel_data_dir(raw: str | Path) -> Path:
    """解析 Web 读侧数据目录。"""
    return Path(raw).expanduser()


def guarded_intel_config() -> IntelConfig:
    """``IntelConfig.from_env()`` 的统一入口。"""
    from dataclasses import replace

    from my_trader_pkg.intel.config import IntelConfig

    cfg = IntelConfig.from_env()
    resolved = resolve_intel_data_dir(cfg.data_dir)
    if resolved != cfg.data_dir:
        cfg = replace(cfg, data_dir=resolved)
    return cfg


def guarded_intel_db_path() -> Path:
    """只读路由的 intel 库路径（同 guarded_intel_config 守卫；不建目录/库）。

    P2-38：只读 GET 不得再经 IntelStore.__init__（ensure_schema/_migrate 写副作用 +
    30s busy timeout），也不得 ensure_dirs() —— 缺库时保持零副作用，由只读入口
    诚实降级；本 helper 是 **intel_themes / intel_st** 两个只读 router 取库路径的
    唯一入口。intel_morning 仍走 guarded_intel_config().db_path（P2-37 已落地，
    路径等价；本批不改它，避免无谓 churn）。
    """
    return guarded_intel_config().db_path
