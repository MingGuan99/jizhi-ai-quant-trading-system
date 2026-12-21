"""NautilusTrader 导入 fallback —— **冻结适配器专用垫片**.

本模块仅存于「华鑫 tora 冻结面」（``my_trader_pkg/adapters/huaxin/``）的最小
兼容依赖：

- ``my_trader_pkg/adapters/huaxin/_nautilus_imports.py``：``_FallbackBase``、
  ``_FallbackStr``
- ``my_trader_pkg/adapters/huaxin/factories.py``：``_resolve_live_factory_imports``
- ``my_trader_pkg/adapters/huaxin/order_events.py``：``_FallbackStr``

**非冻结侧已全部删除**：``nt_available()`` / ``nt_import_single()`` /
``DataFallback`` 等 1.231 双栈函数已随 rc7 单路径清理删除，本模块不再提供。
**禁止**任何非冻结代码 import 本模块（华鑫冻结面在 rc7 单通道下不受支持，
发行包已剔除华鑫）；``_resolve_live_factory_imports`` 仅做 rc7 公共类解析，
不存在 1.231 回退分支。
"""

from __future__ import annotations

from typing import Any


class _FallbackBase:
    """nautilus_trader 不可用时的极简 base fallback（仅冻结面静态占位）。"""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        pass

    def __str__(self) -> str:
        return ""

    def __repr__(self) -> str:
        return "Fallback()"


class _FallbackStr:
    """字符串语义 fallback（替代 NT 的 str-based identifiers，仅冻结面使用）.

    ``ClientOrderId`` / ``VenueOrderId`` / ``InstrumentId`` 等 NT 标识符类在
    fallback 时用本类替代，保留 ``from_str`` 工厂方法以兼容
    ``Identifier.from_str(s)`` 风格调用。
    """

    def __init__(self, value: str = "", *args: Any, **kwargs: Any) -> None:
        self._value = str(value)

    def __str__(self) -> str:
        return self._value

    def __repr__(self) -> str:
        return f"FallbackStr({self._value!r})"

    @classmethod
    def from_str(cls, s: str) -> Any:
        return cls(s)


def _resolve_live_factory_imports() -> tuple[Any, Any, Any, Any, bool]:
    """解析 rc7 Live Data/Exec 客户端配置与工厂基类（无 1.231 fallback 分支）.

    仅冻结面 ``huaxin/factories.py`` 使用：直接解析 rc7 公共类，导入失败即
    运行时损坏，按原异常上抛（不构造 ``object`` 替身让引擎带病启动）。

    Returns
    -------
    tuple
        (DataClientConfig, ExecutionClientConfig,
         DataClientFactory, ExecutionClientFactory, True)
    """
    from importlib import import_module

    nt_config = import_module("nautilus_trader.config")
    nt_clients = import_module("nautilus_trader.live.clients")
    return (
        nt_config.DataClientConfig,
        nt_config.ExecutionClientConfig,
        nt_clients.DataClientFactory,
        nt_clients.ExecutionClientFactory,
        True,
    )


__all__ = [
    "_FallbackBase",
    "_FallbackStr",
    "_resolve_live_factory_imports",
]
