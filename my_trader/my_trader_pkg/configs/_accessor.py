"""配置访问器 —— ``configs`` 子模块共享的全局配置获取入口.

I1 单源化 (2026-09-17): 原为 ``audit_config`` / ``execution_config`` /
``iceberg_config`` / ``ipc_config`` / ``kafka_config`` / ``market_data_config`` /
``risk_config`` **七处逐字重复**的私有 ``_get_config``。

它们都是同一个转发壳 —— 「函数体内延迟 import 顶层 ``get_config``」，用于
规避 `configs` 包 ``__init__`` 与子模块之间的循环导入。壳留在各子模块里
只会让同一语义散落七份，故收敛到本模块；子模块以
``from ._accessor import current_config as _get_config`` 取用，
**调用点与既有 monkeypatch 目标名 ``_get_config`` 均保持不变**。
"""

from __future__ import annotations

from typing import Any

__all__ = ["current_config"]


def current_config() -> Any:
    """返回全局配置实例。

    延迟到函数体内 import 顶层 ``get_config`` —— ``configs/__init__`` 会
    import 各子模块，子模块若在模块级反向 import 包顶层即构成循环。
    """
    from my_trader_pkg.configs import get_config as _gc

    return _gc()
