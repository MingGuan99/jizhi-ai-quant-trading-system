"""热配置向后兼容重导出模块.

``hot_config`` 核心逻辑已合并到 ``config_manager.HotConfigWatcher``，
本模块通过 ``_HotConfigModuleProxy`` 将 ``import hot_config`` 及所有
属性读写（含 mutable 内部状态）转发到底层 ``HotConfigWatcher`` 实例。

M-42 (2026-06-10): 审计建议移除 ``sys.modules[__name__]`` 代理模式
(影响 isinstance/type/mypy/coverage/pdb)。经查: (1) 生产代码无任何
``import hot_config`` 调用方(仅 configs/schema.py 以字符串路径引用),
全部直接走 ``configs.get_hot_watcher()`` 权威源; (2) 仅测试代码通过
``import hot_config`` 访问并需要读写内部属性; (3) Python 3.7 模块级
``__getattr__`` 不支持 ``__setattr__``,无法替代代理模式。因此保留
``sys.modules`` 代理,但仅服务于测试兼容,标记为技术债务待后续迁移。
"""

from __future__ import annotations

import sys
from typing import Any

# C-19 修复：使用 configs 权威源
from my_trader_pkg.configs import get_hot_watcher
from my_trader_pkg.configs import reset_hot_watcher as _reset_hot


class _HotConfigModuleProxy:
    """将 ``sys.modules['hot_config']`` 替换为 HotConfigWatcher 代理.

    M-42 (2026-06-10): 此代理保留是因为测试代码需要同时读写内部属性
    (_hot_dir / _configs / _subscribers 等) 并通过 _check_and_reload
    验证行为。生产代码已全部直接使用 ``configs.get_hot_watcher()``。
    Python 不支持模块级 ``__setattr__``, 故 ``sys.modules`` 替换是
    唯一正确方案。迁移计划: 逐步将测试改为使用 ``get_hot_watcher()``
    后移除此模块.
    """

    def __init__(self, instance: Any) -> None:
        object.__setattr__(self, "_instance", instance)

    def __getattr__(self, name: str) -> Any:
        if name == "_instance":
            raise AttributeError(name)
        return getattr(object.__getattribute__(self, "_instance"), name)

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(object.__getattribute__(self, "_instance"), name, value)

    def __delattr__(self, name: str) -> None:
        delattr(object.__getattribute__(self, "_instance"), name)


_watcher = get_hot_watcher()

reset_hot_watcher = _reset_hot

# __all__ 的 subscribe/get_config/get/start_watcher/stop_watcher 都是
# HotConfigWatcher 实例上的方法,通过 _HotConfigModuleProxy.__getattr__ 在运行时
# 代理出来。ruff 静态分析时看不到这些名字在 module scope 中定义,会误报 F822 —
# 这里整个 __all__ 块 ignore F822。
__all__ = [  # noqa: F822
    "get",
    "get_config",
    "start_watcher",
    "stop_watcher",
    "subscribe",
]

sys.modules[__name__] = _HotConfigModuleProxy(_watcher)  # type: ignore[assignment]
